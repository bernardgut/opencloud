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

// Purge paths claim the trash entry (revision CAS) before destroying anything
// and the restore deletes it at the revision it read: exactly one side owns the
// entry, never the content.

package kvfs

import (
	"sync"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

// claimRaceStore scripts the claim outcome, standing in for a restore that
// won (ErrNotFound) or raced (ErrCASConflict) the entry's final revision.
type claimRaceStore struct {
	MetadataStore
	claimErr error
}

func (c *claimRaceStore) ClaimTrash(spaceID, key string) (*TrashEntry, error) {
	if c.claimErr != nil {
		return nil, c.claimErr
	}
	return c.MetadataStore.ClaimTrash(spaceID, key)
}

func trashedFileFixture(store *mockMetadataStore, blob *mockBlobStore) (spaceRef *provider.Reference, blobKey string) {
	setupSpaceEmpty(store, "s1", "root")
	node := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", Owner: "test-user-id"}
	store.trash["s1.t1"] = &TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", Node: node}
	blobKey = BlobKey("s1", "blob-f1")
	blob.blobs[blobKey] = []byte("trashed content")
	return &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}}, blobKey
}

// A restore completing between the trash listing and the per-item claim owns
// the entry; EmptyRecycle must skip that item's content entirely.
func TestEmptyRecycle_RestoreDuringEmptyKeepsRestoredFile(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileFixture(store, blob)
	d := testDriver(t, store, blob)
	d.store = &claimRaceStore{MetadataStore: store, claimErr: ErrNotFound}

	if err := d.EmptyRecycle(testContext(), ref); err != nil {
		t.Fatalf("EmptyRecycle: %v", err)
	}
	if _, ok := blob.blobs[blobKey]; !ok {
		t.Fatal("EmptyRecycle destroyed the blob of an item a concurrent restore had claimed")
	}
}

// A purge that loses the entry's revision aborts before destroying anything.
func TestPurgeRecycleItem_ClaimConflictAborts(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileFixture(store, blob)
	d := testDriver(t, store, blob)
	d.store = &claimRaceStore{MetadataStore: store, claimErr: ErrCASConflict}

	err := d.PurgeRecycleItem(testContext(), ref, "t1", "")
	if err == nil {
		t.Fatal("PurgeRecycleItem succeeded although the claim was lost")
	}
	if _, ok := err.(errtypes.Aborted); !ok {
		t.Fatalf("error = %v (%T), want errtypes.Aborted", err, err)
	}
	if _, ok := blob.blobs[blobKey]; !ok {
		t.Fatal("PurgeRecycleItem destroyed the blob after losing the claim")
	}
}

// The claim-first ordering must not cost the over-deep abort its
// retriability: the claimed entry is re-armed when the recursive delete
// refuses the tree.
func TestPurgeRecycleItem_OverDeepAbortRearmsEntry(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	setupSpaceEmpty(store, "s1", "root")
	// dir1/sub/subsub: directory descent two levels below the purge root,
	// over a depth bound of 1 (the bound counts directory descents).
	store.nodes["s1.dir1"] = &NodeEntry{ID: "dir1", SpaceID: "s1", ParentID: "root", Name: "dir1", Type: NodeTypeDir, Owner: "test-user-id"}
	store.nodes["s1.sub"] = &NodeEntry{ID: "sub", SpaceID: "s1", ParentID: "dir1", Name: "sub", Type: NodeTypeDir, Owner: "test-user-id"}
	store.nodes["s1.subsub"] = &NodeEntry{ID: "subsub", SpaceID: "s1", ParentID: "sub", Name: "subsub", Type: NodeTypeDir, Owner: "test-user-id"}
	store.children["s1.dir1"] = ChildMap{"sub": "sub"}
	store.children["s1.sub"] = ChildMap{"subsub": "subsub"}
	store.children["s1.subsub"] = ChildMap{}
	store.trash["s1.t-dir"] = &TrashEntry{Key: "t-dir", NodeID: "dir1", SpaceID: "s1", OriginalPath: "/dir1", Node: *store.nodes["s1.dir1"]}
	d := testDriver(t, store, blob)
	d.opts = &Options{MaxDeleteDepth: 1}
	ref := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}}

	err := d.PurgeRecycleItem(testContext(), ref, "t-dir", "")
	if err == nil {
		t.Fatal("PurgeRecycleItem succeeded across the delete-depth bound")
	}
	if _, ok := store.trash["s1.t-dir"]; !ok {
		t.Fatal("the over-deep abort left the trash entry claimed - the item is no longer restorable or retriable")
	}
}

// trashDeleteRaceStore scripts the restore's conditioned delete losing the
// entry's revision to a purge.
type trashDeleteRaceStore struct {
	MetadataStore
	deleteErr error
}

func (c *trashDeleteRaceStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	if c.deleteErr != nil {
		return c.deleteErr
	}
	return c.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// purgeUnderRestoreStore scripts a purge that marked the record and destroyed
// the item between the restore's link and its entry delete: the blob and the
// record are gone when the conditioned delete loses the entry's revision.
type purgeUnderRestoreStore struct {
	MetadataStore
	blob    *mockBlobStore
	blobKey string
}

func (c *purgeUnderRestoreStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	c.blob.mu.Lock()
	delete(c.blob.blobs, c.blobKey)
	c.blob.mu.Unlock()
	_ = c.MetadataStore.DeleteNode(spaceID, "f1")
	return ErrCASConflict
}

// A restore that loses the trash entry's revision to a purge that destroyed
// the item takes its name back: the parent no longer names the node and
// nothing of the node is left.
func TestRestoreRecycleItem_TrashConflictUndoesTheLink(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileFixture(store, blob)
	d := testDriver(t, store, blob)
	d.store = &purgeUnderRestoreStore{MetadataStore: store, blob: blob, blobKey: blobKey}

	if err := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil); err == nil {
		t.Fatal("RestoreRecycleItem succeeded although a purge claimed the entry underneath it")
	}
	children, _, _ := store.GetChildren("s1", "root")
	if id, ok := children["a.txt"]; ok {
		t.Errorf("parent still names a.txt -> %s after the lost restore", id)
	}
	if _, _, err := store.GetNode("s1", "f1"); err != ErrNodeNotFound {
		t.Errorf("node f1 after the lost restore: err %v, want ErrNodeNotFound", err)
	}
}

// The lost restore reports the item gone as a bare errtypes.NotFound, the type
// the DAV layer maps to 404.
func TestRestoreRecycleItem_ConflictReturnsBareNotFound(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileFixture(store, blob)
	d := testDriver(t, store, blob)
	d.store = &purgeUnderRestoreStore{MetadataStore: store, blob: blob, blobKey: blobKey}

	err := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
	if _, ok := err.(errtypes.NotFound); !ok {
		t.Fatalf("error = %v (%T), want bare errtypes.NotFound", err, err)
	}
}

// putNodeHook runs hook once, before the first write of nodeID.
type putNodeHook struct {
	MetadataStore
	once   sync.Once
	nodeID string
	hook   func()
}

func (h *putNodeHook) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == h.nodeID {
		h.once.Do(h.hook)
	}
	return h.MetadataStore.PutNode(n, expectedRev)
}

func seedSpaceOnStore(t *testing.T, s MetadataStore, spaceID, rootID string) {
	t.Helper()
	if err := s.PutSpace(&SpaceEntry{ID: spaceID, Type: "personal", Owner: "test-user-id", Name: "Test", RootID: rootID, Quota: -1}, 0); err != nil {
		t.Fatalf("PutSpace: %v", err)
	}
	if err := s.PutNode(&NodeEntry{ID: rootID, SpaceID: spaceID, Name: "root", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}, 0); err != nil {
		t.Fatalf("PutNode root: %v", err)
	}
	if err := s.PutChildren(spaceID, rootID, ChildMap{}, 0); err != nil {
		t.Fatalf("PutChildren root: %v", err)
	}
}

// trashedFileOnStore is trashedFileFixture for any MetadataStore.
func trashedFileOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore) (spaceRef *provider.Reference, blobKey string) {
	t.Helper()
	seedSpaceOnStore(t, s, "s1", "root")
	node := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutTrash(&TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", Node: node}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	blobKey = BlobKey("s1", "blob-f1")
	blob.mu.Lock()
	blob.blobs[blobKey] = []byte("trashed content")
	blob.mu.Unlock()
	return &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}}, blobKey
}

func hasBlob(blob *mockBlobStore, key string) bool {
	blob.mu.Lock()
	defer blob.mu.Unlock()
	_, ok := blob.blobs[key]
	return ok
}

// The restore has read the entry and is about to write the node when a purge,
// through a second driver on the same store, claims the entry and destroys the
// blob. The restore's delete then loses the revision, and the leader shows the
// restore's own record linked but the blob gone: it takes the name back and
// reports the item gone, so the file is never linked without its content.
func TestRestoreRecycleItem_LosesToConcurrentPurge_RealStore(t *testing.T) {
	for _, mode := range []string{"PurgeRecycleItem", "EmptyRecycle"} {
		t.Run(mode, func(t *testing.T) {
			s := newTestKVStore(t)
			blob := newMockBlobStore()
			ref, blobKey := trashedFileOnStore(t, s, blob)
			purger := testDriverWithStore(t, s, blob)
			var purgeErr error
			hooked := &putNodeHook{MetadataStore: s, nodeID: "f1", hook: func() {
				if mode == "PurgeRecycleItem" {
					purgeErr = purger.PurgeRecycleItem(testContext(), ref, "t1", "")
				} else {
					purgeErr = purger.EmptyRecycle(testContext(), ref)
				}
			}}
			restorer := testDriverWithStore(t, hooked, blob)
			restoreErr := restorer.RestoreRecycleItem(testContext(), ref, "t1", "", nil)

			children, _, _ := s.GetChildren("s1", "root")
			_, _, nerr := s.GetNode("s1", "f1")
			linked, live, kept := children["a.txt"] == "f1", nerr == nil, hasBlob(blob, blobKey)
			if purgeErr != nil {
				t.Fatalf("%s inside the restore window: %v", mode, purgeErr)
			}
			if restoreErr == nil {
				if !linked || !live || !kept {
					t.Fatalf("CONTENT LOSS: the restore reported success but linked=%v live=%v blob=%v", linked, live, kept)
				}
				return
			}
			if _, ok := restoreErr.(errtypes.NotFound); !ok {
				t.Fatalf("lost restore error = %v (%T), want bare errtypes.NotFound", restoreErr, restoreErr)
			}
			if linked || live || kept {
				t.Fatalf("lost restore left traces: linked=%v live=%v blob=%v", linked, live, kept)
			}
		})
	}
}

// A stale revision fails with the bare ErrCASConflict, the current one deletes,
// 0 is unconditional, and a conditioned delete of a gone entry is a conflict.
func TestDeleteTrash_RevisionConditioned(t *testing.T) {
	s := newTestKVStore(t)
	entry := &TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt"}
	if err := s.PutTrash(entry); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	_, stale, err := s.GetTrash("s1", "t1")
	if err != nil {
		t.Fatalf("GetTrash: %v", err)
	}
	if err := s.PutTrash(entry); err != nil {
		t.Fatalf("PutTrash again: %v", err)
	}
	_, current, err := s.GetTrash("s1", "t1")
	if err != nil || current == stale {
		t.Fatalf("GetTrash after a re-put: rev %d (was %d), err %v; want a moved revision", current, stale, err)
	}

	if err := s.DeleteTrash("s1", "t1", stale); err != ErrCASConflict {
		t.Fatalf("delete at the stale revision = %v, want bare ErrCASConflict", err)
	}
	if _, _, err := s.GetTrash("s1", "t1"); err != nil {
		t.Fatalf("entry after the refused delete: %v, want it kept", err)
	}
	if err := s.DeleteTrash("s1", "t1", current); err != nil {
		t.Fatalf("delete at the current revision: %v", err)
	}
	if _, _, err := s.GetTrash("s1", "t1"); err != ErrNotFound {
		t.Fatalf("entry after the delete: err %v, want ErrNotFound", err)
	}
	if err := s.DeleteTrash("s1", "t1", current); err != ErrCASConflict {
		t.Fatalf("conditioned delete of a gone entry = %v, want bare ErrCASConflict", err)
	}

	if err := s.PutTrash(entry); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	if err := s.DeleteTrash("s1", "t1", 0); err != nil {
		t.Fatalf("unconditional delete: %v", err)
	}
	if _, _, err := s.GetTrash("s1", "t1"); err != ErrNotFound {
		t.Fatalf("entry after the unconditional delete: err %v, want ErrNotFound", err)
	}
	if err := s.DeleteTrash("s1", "t1", 0); err != nil {
		t.Fatalf("unconditional delete of a gone entry: %v, want nil", err)
	}
}
