// Copyright 2024-2026 Sekops Sarl
// Author: Bernard Gutermann <bernard.gutermann@sekops.ch>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvfs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// failingListingStore wraps a MetadataStore and fails selected listing
// methods, for fail-loud coverage of paths that must not treat a listing
// error as "no entries".
type failingListingStore struct {
	MetadataStore
	listSpacesErr   error
	listTrashErr    error
	listVersionsErr error
	listUploadsErr  error
}

func (f *failingListingStore) ListSpaces(filter func(*SpaceEntry) bool) ([]*SpaceEntry, error) {
	if f.listSpacesErr != nil {
		return nil, f.listSpacesErr
	}
	return f.MetadataStore.ListSpaces(filter)
}

func (f *failingListingStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	if f.listTrashErr != nil {
		return nil, f.listTrashErr
	}
	return f.MetadataStore.ListTrash(spaceID)
}

func (f *failingListingStore) ListVersionsBySpace(spaceID string) ([]*VersionEntry, error) {
	if f.listVersionsErr != nil {
		return nil, f.listVersionsErr
	}
	return f.MetadataStore.ListVersionsBySpace(spaceID)
}

func (f *failingListingStore) ListUploadsBySpace(spaceID string) ([]*UploadSession, int, error) {
	if f.listUploadsErr != nil {
		return nil, 0, f.listUploadsErr
	}
	return f.MetadataStore.ListUploadsBySpace(spaceID)
}

// testDriverWithStore mirrors testDriver but accepts any MetadataStore, so
// tests can interpose failure-injecting wrappers.
func testDriverWithStore(t testing.TB, store MetadataStore, blob *mockBlobStore) *kvfsDriver {
	t.Helper()
	log := zerolog.Nop()
	return &kvfsDriver{
		store:       store,
		blob:        blob,
		opts:        &Options{},
		log:         &log,
		uploadCache: newDiskUploadCache(t.TempDir()),
	}
}

// seedFullSpace lays out a space with a file, its blob, a version, a trash
// entry and a multipart upload session: one of every kind a teardown reaps.
func seedFullSpace(store *mockMetadataStore, blob *mockBlobStore, spaceID, rootID string) {
	setupSpaceWithFile(store, spaceID, rootID, "file-1", "a.txt")
	blob.blobs[BlobKey(spaceID, "old-blob")] = []byte("file data")
	store.versions = append(store.versions, &VersionEntry{Key: "v1", NodeID: "file-1", SpaceID: spaceID, BlobID: "ver-blob"})
	blob.blobs[BlobKey(spaceID, "ver-blob")] = []byte("old version")
	store.trash[spaceID+".t1"] = &TrashEntry{Key: "t1", SpaceID: spaceID, Node: NodeEntry{BlobID: "trash-blob", SpaceID: spaceID}}
	blob.blobs[BlobKey(spaceID, "trash-blob")] = []byte("trashed")
	store.uploads["u1"] = &UploadSession{ID: "u1", SpaceID: spaceID, BlobID: "up-blob", S3MultipartID: "mp-1"}
	blob.blobs[BlobKey(spaceID, "up-blob")] = []byte("uploading")
}

func TestDeleteSpaceContents_ListingErrorFailsLoudly(t *testing.T) {
	// Each teardown listing (trash, versions, uploads) failing must abort
	// DeleteStorageSpace with the cause surfaced and the space entry kept:
	// deleting the entry over an unverified listing would leak its blobs
	// and KV entries with no owner left to find them. Nothing may be
	// deleted before the listings either: a root deleted ahead of a failed
	// listing leaves a root-less entry that no retry or listing can see.
	cases := []struct {
		name   string
		inject func(f *failingListingStore, boom error)
	}{
		{"trash", func(f *failingListingStore, boom error) { f.listTrashErr = boom }},
		{"versions", func(f *failingListingStore, boom error) { f.listVersionsErr = boom }},
		{"uploads", func(f *failingListingStore, boom error) { f.listUploadsErr = boom }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			blob := newMockBlobStore()
			seedFullSpace(store, blob, "space-1", "root-1")
			before := countSpaceKeys(store, blob, "space-1")

			boom := errors.New(tc.name + " listing down")
			failing := &failingListingStore{MetadataStore: store}
			tc.inject(failing, boom)
			d := testDriverWithStore(t, failing, blob)

			err := d.DeleteStorageSpace(context.Background(), deleteSpaceRequest("space-1"))
			if err == nil {
				t.Fatal("teardown must fail when a listing fails")
			}
			if !errors.Is(err, boom) {
				t.Errorf("want the injected listing failure as cause, got: %v", err)
			}
			if _, _, gerr := store.GetSpace("space-1"); gerr != nil {
				t.Error("space entry must survive an aborted teardown")
			}
			if _, _, gerr := store.GetNode("space-1", "root-1"); gerr != nil {
				t.Errorf("root node must survive an aborted teardown, got: %v", gerr)
			}
			if _, _, gerr := store.GetNode("space-1", "file-1"); gerr != nil {
				t.Errorf("file node must survive an aborted teardown, got: %v", gerr)
			}
			if after := countSpaceKeys(store, blob, "space-1"); after != before {
				t.Errorf("aborted teardown left %d of %d keys/blobs: nothing may be deleted before the listings", after, before)
			}
		})
	}
}

// A teardown that failed on a listing must converge when retried with the
// listing healthy: the first attempt touched nothing, the second reaps all.
func TestDeleteStorageSpace_RetryAfterListingFailureConverges(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	seedFullSpace(store, blob, "space-1", "root-1")
	before := countSpaceKeys(store, blob, "space-1")

	failing := &failingListingStore{MetadataStore: store, listVersionsErr: errors.New("versions listing down")}
	d := testDriverWithStore(t, failing, blob)

	if err := d.DeleteStorageSpace(context.Background(), deleteSpaceRequest("space-1")); err == nil {
		t.Fatal("first teardown must fail on the listing")
	}
	if after := countSpaceKeys(store, blob, "space-1"); after != before {
		t.Fatalf("failed teardown left %d of %d keys/blobs, want all of them", after, before)
	}

	failing.listVersionsErr = nil
	if err := d.DeleteStorageSpace(context.Background(), deleteSpaceRequest("space-1")); err != nil {
		t.Fatalf("retried teardown: %v", err)
	}
	if _, _, err := store.GetSpace("space-1"); err == nil {
		t.Error("space entry must be gone after the retry")
	}
	if n := countSpaceKeys(store, blob, "space-1"); n != 0 {
		t.Errorf("retried teardown left %d keys/blobs, want 0", n)
	}
	if len(blob.abortCalled) != 1 || blob.abortCalled[0] != "mp-1" {
		t.Errorf("multipart aborts = %v, want [mp-1]", blob.abortCalled)
	}
}

// failingDeleteStore fails DeleteNode or DeleteChildren for one node id.
type failingDeleteStore struct {
	MetadataStore
	nodeID          string
	deleteNodeErr   error
	deleteChildrenE error
}

func (f *failingDeleteStore) DeleteNode(spaceID, nodeID string) error {
	if f.deleteNodeErr != nil && nodeID == f.nodeID {
		return f.deleteNodeErr
	}
	return f.MetadataStore.DeleteNode(spaceID, nodeID)
}

func (f *failingDeleteStore) DeleteChildren(spaceID, parentID string) error {
	if f.deleteChildrenE != nil && parentID == f.nodeID {
		return f.deleteChildrenE
	}
	return f.MetadataStore.DeleteChildren(spaceID, parentID)
}

// The root node is the last key of a teardown; a failure to delete it (or
// its children map) must surface so the space entry stays for a retry
// instead of being deleted over a root the store still holds.
func TestDeleteStorageSpace_RootDeleteErrorSurfaces(t *testing.T) {
	cases := []struct {
		name   string
		inject func(f *failingDeleteStore, boom error)
	}{
		{"node", func(f *failingDeleteStore, boom error) { f.deleteNodeErr = boom }},
		{"children", func(f *failingDeleteStore, boom error) { f.deleteChildrenE = boom }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			blob := newMockBlobStore()
			setupSpaceWithFile(store, "space-1", "root-1", "file-1", "a.txt")

			boom := errors.New("root " + tc.name + " delete down")
			failing := &failingDeleteStore{MetadataStore: store, nodeID: "root-1"}
			tc.inject(failing, boom)
			d := testDriverWithStore(t, failing, blob)

			err := d.DeleteStorageSpace(context.Background(), deleteSpaceRequest("space-1"))
			if err == nil {
				t.Fatal("teardown must fail when the root delete fails")
			}
			if !errors.Is(err, boom) {
				t.Errorf("want the root delete failure as cause, got: %v", err)
			}
			if _, _, gerr := store.GetSpace("space-1"); gerr != nil {
				t.Error("space entry must survive a failed root delete")
			}
		})
	}
}

// failingAbortBlob fails every multipart abort.
type failingAbortBlob struct {
	BlobStore
	err error
}

func (b *failingAbortBlob) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	return b.err
}

// A multipart abort failure is counted and the teardown goes on: the
// session and the space entry must still be gone afterwards.
func TestDeleteStorageSpace_MultipartAbortFailureDoesNotStopTeardown(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	seedFullSpace(store, blob, "space-1", "root-1")
	log := zerolog.Nop()
	d := &kvfsDriver{
		store:       store,
		blob:        &failingAbortBlob{BlobStore: blob, err: errors.New("abort down")},
		opts:        &Options{},
		log:         &log,
		uploadCache: newDiskUploadCache(t.TempDir()),
	}
	labels := map[string]string{"site": "space-teardown"}
	before := getCounterValue(t, "kvfs_multipart_abort_failures_total", labels)

	if err := d.DeleteStorageSpace(context.Background(), deleteSpaceRequest("space-1")); err != nil {
		t.Fatalf("teardown stopped by a multipart abort failure: %v", err)
	}
	if _, err := store.GetUpload("u1"); err != ErrNotFound {
		t.Errorf("upload session after teardown: err = %v, want ErrNotFound", err)
	}
	if _, _, err := store.GetSpace("space-1"); err == nil {
		t.Error("space entry must be gone after the teardown")
	}
	if d := getCounterValue(t, "kvfs_multipart_abort_failures_total", labels) - before; d != 1 {
		t.Errorf("abort-failure counter delta = %v, want 1", d)
	}
}

// seedTeardownSpace writes a space with one file into the real store the way
// tryCreateSpace lays it out: root node, file node, children map, then the
// space entry.
func seedTeardownSpace(t *testing.T, s *KVStore, spaceID, fileID string) {
	t.Helper()
	now := time.Now().UnixNano()
	root := &NodeEntry{ID: spaceID, SpaceID: spaceID, Name: "X", Type: NodeTypeDir, MimeType: "httpd/unix-directory", Owner: "o", MTime: now}
	if err := s.PutNode(root, 0); err != nil {
		t.Fatalf("PutNode root: %v", err)
	}
	file := &NodeEntry{ID: fileID, SpaceID: spaceID, ParentID: spaceID, Name: "a.txt", Type: NodeTypeFile, BlobID: "b1", Owner: "o", MTime: now}
	if err := s.PutNode(file, 0); err != nil {
		t.Fatalf("PutNode file: %v", err)
	}
	if err := s.PutChildren(spaceID, spaceID, ChildMap{"a.txt": fileID}, 0); err != nil {
		t.Fatalf("PutChildren: %v", err)
	}
	if err := s.PutSpace(&SpaceEntry{ID: spaceID, Type: "project", Owner: "o", Name: "X", RootID: spaceID, Quota: -1, MTime: now}, 0); err != nil {
		t.Fatalf("PutSpace: %v", err)
	}
}

// A session of ANOTHER space whose stored bytes no longer unmarshal must not
// block this space's teardown: upload keys carry no space, so the listing
// decodes every entry, and one undecodable entry used to fail it whole.
func TestDeleteStorageSpace_ForeignUndecodableSessionDoesNotBlock_RealStore(t *testing.T) {
	s := newTestKVStore(t)
	d := testDriverWithStore(t, s, newMockBlobStore())
	seedTeardownSpace(t, s, "sp-x", "f1")
	if _, err := s.uploads.Put("corrupt-sess", []byte{0x01}); err != nil {
		t.Fatalf("raw Put: %v", err)
	}

	if err := d.DeleteStorageSpace(context.Background(), deleteSpaceRequest("sp-x")); err != nil {
		t.Fatalf("teardown blocked by a foreign undecodable session: %v", err)
	}
	if _, _, err := s.GetSpace("sp-x"); err != ErrSpaceNotFound {
		t.Fatalf("space entry after teardown: err = %v, want ErrSpaceNotFound", err)
	}
	if _, _, err := s.GetNode("sp-x", "sp-x"); err != ErrNodeNotFound {
		t.Fatalf("root node after teardown: err = %v, want ErrNodeNotFound", err)
	}
	if _, _, err := s.GetNode("sp-x", "f1"); err != ErrNodeNotFound {
		t.Fatalf("file node after teardown: err = %v, want ErrNodeNotFound", err)
	}
	// The foreign entry is left to the age-gated corrupt reaper.
	entries, err := s.ListAllUploadEntries()
	if err != nil {
		t.Fatalf("ListAllUploadEntries: %v", err)
	}
	if len(entries) != 1 || entries[0].Key != "corrupt-sess" || entries[0].Session != nil {
		t.Fatalf("uploads bucket after teardown = %+v, want only the undecodable corrupt-sess", entries)
	}
}
