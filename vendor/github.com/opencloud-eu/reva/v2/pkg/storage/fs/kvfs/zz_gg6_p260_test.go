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

// An upload that finishes after its folder was trashed or purged: the commit must be refused with
// a class that ends the TUS session (a simple upload with a class its data handler answers as a
// client error), must not link the file under the trashed folder, must not recreate a purged
// folder's children key and must leave the space root size untouched. A folder restored before the
// commit, or one carrying a stale mark while its parent still lists it, takes the file as before.
// A delete that completes inside the commit, between the commit's reads and its link or between
// the delete's own trash entry and its mark, must leave the sizes consistent once both are done.

import (
	"context"
	stderrors "errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/opencloud-eu/reva/v2/pkg/storage"
	tusd "github.com/tus/tusd/v2/pkg/handler"
)

// lateCommitFixture holds root/{F/{a.txt, sub}, G/g.txt} in s1 with consistent sizes (F 100, G 50,
// root 150): the sibling under root keeps the root above F, so the clamp at zero cannot hide an
// under-count once F is trashed.
func lateCommitFixture(t *testing.T) (*kvfsDriver, *mockMetadataStore, *mockBlobStore) {
	t.Helper()
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	d := testDriver(t, store, blob)
	setupSpaceWithDir(store, "s1", "root", "F", "F", map[string]string{"a.txt": "fa"})
	store.nodes["s1.G"] = &NodeEntry{ID: "G", SpaceID: "s1", ParentID: "root", Name: "G", Type: NodeTypeDir, Size: 50, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	store.nodeRevs["s1.G"] = 1
	store.nodes["s1.g"] = &NodeEntry{ID: "g", SpaceID: "s1", ParentID: "G", Name: "g.txt", Type: NodeTypeFile, BlobID: "blob-g", BlobSize: 50, Size: 50, Owner: "test-user-id", MimeType: "text/plain"}
	store.nodeRevs["s1.g"] = 1
	store.children["s1.root"]["G"] = "G"
	store.children["s1.G"] = ChildMap{"g.txt": "g"}
	store.childRevs["s1.G"] = 1
	blob.blobs[BlobKey("s1", "blob-g")] = []byte(strings.Repeat("g", 50))
	store.nodes["s1.root"].Size = store.nodes["s1.F"].Size + 50
	store.nodes["s1.sub"] = &NodeEntry{ID: "sub", SpaceID: "s1", ParentID: "F", Name: "sub", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	store.nodeRevs["s1.sub"] = 1
	store.children["s1.F"]["sub"] = "sub"
	store.children["s1.sub"] = ChildMap{}
	store.childRevs["s1.sub"] = 1
	blob.blobs[BlobKey("s1", "blob-fa")] = []byte("a")
	return d, store, blob
}

// stagedUploadInto initiates a 5-byte TUS upload of ./F/sub/<name> and stages its whole body.
func stagedUploadInto(t *testing.T, d *kvfsDriver, name string) (kvfsUploadHandle, string) {
	t.Helper()
	ctx := testContext()
	res, err := d.InitiateUpload(ctx, pathRef("./F/sub/"+name), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	id, ok := res["tus"]
	if !ok {
		t.Fatalf("InitiateUpload returned no tus session: %v", res)
	}
	up, err := d.GetUpload(ctx, id)
	if err != nil {
		t.Fatalf("GetUpload: %v", err)
	}
	if _, err := up.WriteChunk(ctx, 0, strings.NewReader("fresh")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	return up, id
}

type kvfsUploadHandle interface {
	FinishUpload(ctx context.Context) error
}

func s1SpaceRef() *provider.Reference {
	return &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1"}}
}

// endsSessionWith reports whether err is the tusd error of the status the contract maps for the
// case; tusd.Error has no Unwrap, so a refusal that travelled wrapped or bare (answered 500) fails
// this on purpose. The session row gone is asserted separately.
func endsSessionWith(err error, status int) bool {
	var te tusd.Error
	return stderrors.As(err, &te) && te.HTTPResponse.StatusCode == status
}

// simpleStatusFor mirrors the status switch of the simple data handler
// (pkg/rhttp/datatx/manager/simple/simple.go), which switches on the bare error type: it reads a
// refusal's class as the status a simple PUT answers.
func simpleStatusFor(err error) int {
	switch err.(type) {
	case nil:
		return http.StatusOK
	case errtypes.PartialContent:
		return http.StatusPartialContent
	case errtypes.ChecksumMismatch:
		return errtypes.StatusChecksumMismatch
	case errtypes.NotFound:
		return http.StatusNotFound
	case errtypes.PermissionDenied:
		return http.StatusForbidden
	case errtypes.InvalidCredentials:
		return http.StatusUnauthorized
	case errtypes.InsufficientStorage:
		return http.StatusInsufficientStorage
	case errtypes.PreconditionFailed, errtypes.Aborted, errtypes.AlreadyExists:
		return http.StatusPreconditionFailed
	default:
		return http.StatusInternalServerError
	}
}

// strayNodes lists node ids beyond the given set.
func strayNodes(store *mockMetadataStore, keep ...string) []string {
	want := map[string]bool{}
	for _, id := range keep {
		want[id] = true
	}
	var stray []string
	all, _ := store.ListAllNodes()
	for _, n := range all {
		if !want[n.ID] {
			stray = append(stray, n.ID)
		}
	}
	return stray
}

func rootSize(store *mockMetadataStore) int64 {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.nodes["s1.root"].Size
}

// subtreeSize sums the file sizes below a folder through the store's children maps.
func subtreeSize(store *mockMetadataStore, spaceID, dirID string) int64 {
	var total int64
	for _, id := range childrenSnapshot(store)[spaceID+"."+dirID] {
		node, _, err := store.GetNode(spaceID, id)
		if err != nil {
			continue
		}
		if node.Type == NodeTypeDir {
			total += subtreeSize(store, spaceID, id)
		} else {
			total += node.Size
		}
	}
	return total
}

func hasSessionRow(store *mockMetadataStore, id string) bool {
	_, err := store.GetUpload(id)
	return err == nil
}

// A TUS commit whose parent folder was trashed after the session opened is refused with a
// session-ending class; nothing is linked under the trashed folder and the root size holds.
func TestFinishUpload_ParentTrashedAfterInitiate_RefusedAndDiscarded(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadInto(t, d, "new.txt")

	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}
	if !store.nodes["s1.F"].Trashed {
		t.Fatal("fixture: Delete did not mark F trashed")
	}
	before := rootSize(store)

	err := up.FinishUpload(ctx)

	linked := childrenSnapshot(store)["s1.sub"]["new.txt"] != ""
	stray := strayNodes(store, "root", "F", "sub", "fa", "G", "g")
	t.Logf("state: finishErr=%v endsSession=%v linked=%v stray=%d root=%d->%d sessionRow=%v",
		err, endsSessionWith(err, http.StatusNotFound), linked, len(stray), before, rootSize(store), hasSessionRow(store, id))

	if err == nil {
		t.Error("FinishUpload into the trashed F answered success")
	} else if !endsSessionWith(err, http.StatusNotFound) {
		t.Errorf("FinishUpload = %v (%T), want a session-ending 404 tusd error", err, err)
	}
	assertSessionDiscarded(t, d, store, id)
	if linked {
		t.Error("the late file is linked under the trashed sub")
	}
	if len(stray) != 0 {
		t.Errorf("stray nodes after the refused commit: %v", stray)
	}
	if got := rootSize(store); got != before {
		t.Errorf("root size %d, want %d (unchanged by a refused commit)", got, before)
	}
}

// A TUS commit whose parent folder was purged after the session opened is refused: no node lands
// under the missing parent, the purged folder's children key is not recreated, and the root size
// holds (today propagation already stops at the missing parent, so the size is unchanged either way).
func TestFinishUpload_ParentPurgedAfterInitiate_RefusedNoOrphan(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadInto(t, d, "new.txt")

	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}
	if err := d.PurgeRecycleItem(ctx, s1SpaceRef(), trashKeyOf(t, store, "F"), ""); err != nil {
		t.Fatalf("PurgeRecycleItem F: %v", err)
	}
	if _, ok := childrenSnapshot(store)["s1.sub"]; ok {
		t.Fatal("fixture: the purge left sub's children key")
	}
	if stray := strayNodes(store, "root", "G", "g"); len(stray) != 0 {
		t.Fatalf("fixture: the purge left nodes %v", stray)
	}
	before := rootSize(store)

	err := up.FinishUpload(ctx)

	_, keyRecreated := childrenSnapshot(store)["s1.sub"]
	stray := strayNodes(store, "root", "G", "g")
	t.Logf("state: finishErr=%v endsSession=%v childrenKeyRecreated=%v orphanNodes=%d root=%d->%d sessionRow=%v",
		err, endsSessionWith(err, http.StatusNotFound), keyRecreated, len(stray), before, rootSize(store), hasSessionRow(store, id))

	if err == nil {
		t.Error("FinishUpload into the purged F answered success")
	} else if !endsSessionWith(err, http.StatusNotFound) {
		t.Errorf("FinishUpload = %v (%T), want a session-ending 404 tusd error", err, err)
	}
	assertSessionDiscarded(t, d, store, id)
	if keyRecreated {
		t.Error("the commit recreated the purged sub's children key")
	}
	if len(stray) != 0 {
		t.Errorf("orphan nodes under the missing parent: %v", stray)
	}
	if got := rootSize(store); got != before {
		t.Errorf("root size %d, want %d", got, before)
	}
}

// onceUploadBlobStore runs a hook once before the first blob upload, inside the simple upload's blob
// phase where no parent lock is held.
type onceUploadBlobStore struct {
	BlobStore
	once     sync.Once
	onUpload func()
}

func (f *onceUploadBlobStore) Upload(ctx context.Context, key string, reader io.Reader, size int64) error {
	f.once.Do(f.onUpload)
	return f.BlobStore.Upload(ctx, key, reader, size)
}

// A simple upload whose parent folder is trashed between the resolve and the commit is refused
// with a class its data handler answers as a client error; nothing is linked under the trashed
// folder and the root size holds.
func TestUpload_ParentTrashedBetweenResolveAndCommit_Refused(t *testing.T) {
	d, store, blob := lateCommitFixture(t)
	ctx := testContext()
	var afterDelete int64
	d.blob = &onceUploadBlobStore{BlobStore: blob, onUpload: func() {
		if err := d.Delete(ctx, fRef()); err != nil {
			t.Errorf("Delete F during the blob phase: %v", err)
		}
		afterDelete = rootSize(store)
	}}

	_, err := d.Upload(ctx, storage.UploadRequest{Ref: pathRef("./F/sub/new.txt"), Body: io.NopCloser(strings.NewReader("fresh")), Length: 5}, nil)

	linked := childrenSnapshot(store)["s1.sub"]["new.txt"] != ""
	stray := strayNodes(store, "root", "F", "sub", "fa", "G", "g")
	status := simpleStatusFor(err)
	t.Logf("state: uploadErr=%v (%T) simpleStatus=%d linked=%v stray=%d trashedF=%v root=%d->%d",
		err, err, status, linked, len(stray), store.nodes["s1.F"].Trashed, afterDelete, rootSize(store))

	if err == nil {
		t.Error("Upload into the F trashed during the blob phase answered success")
	} else if status < 400 || status >= 500 {
		t.Errorf("Upload = %v (%T): the simple data handler answers %d, want a client error", err, err, status)
	}
	if linked {
		t.Error("the late file is linked under the trashed sub")
	}
	if len(stray) != 0 {
		t.Errorf("stray nodes after the refused commit: %v", stray)
	}
	if got := rootSize(store); got != afterDelete {
		t.Errorf("root size %d, want %d (unchanged by a refused commit)", got, afterDelete)
	}
}

// midDeleteStore runs a hook once right after Delete wrote its trash entry: the folder is still
// linked and not yet marked, the window a commit-time check cannot see.
type midDeleteStore struct {
	*mockMetadataStore
	once       sync.Once
	onPutTrash func()
}

func (s *midDeleteStore) PutTrash(e *TrashEntry) error {
	if err := s.mockMetadataStore.PutTrash(e); err != nil {
		return err
	}
	s.once.Do(s.onPutTrash)
	return nil
}

// A TUS commit that lands while Delete is between its trash entry and its unlink must not leave
// the root size drifted once the Delete completes: the folder and everything in it are trashed.
func TestFinishUpload_DuringPausedDelete_NoRootSizeDrift(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadInto(t, d, "new.txt")
	var finishErr error
	var inWindow struct{ linkedF, markedF bool }
	d.store = &midDeleteStore{mockMetadataStore: store, onPutTrash: func() {
		inWindow.linkedF = childrenSnapshot(store)["s1.root"]["F"] == "F"
		inWindow.markedF = store.nodes["s1.F"].Trashed
		finishErr = up.FinishUpload(ctx)
	}}
	rootBefore := rootSize(store)
	fBefore := store.nodes["s1.F"].Size

	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}

	linked := childrenSnapshot(store)["s1.sub"]["new.txt"] != ""
	t.Logf("state: window(linkedF=%v markedF=%v) finishErr=%v linkedUnderTrashedSub=%v F=%d->%d root=%d->%d sessionRow=%v",
		inWindow.linkedF, inWindow.markedF, finishErr, linked, fBefore, store.nodes["s1.F"].Size, rootBefore, rootSize(store), hasSessionRow(store, id))

	if !inWindow.linkedF || inWindow.markedF {
		t.Fatalf("fixture: the hook did not run in the mid-delete window (linkedF=%v markedF=%v)", inWindow.linkedF, inWindow.markedF)
	}
	if childrenSnapshot(store)["s1.root"]["F"] != "" || !store.nodes["s1.F"].Trashed {
		t.Fatal("fixture: Delete did not finish trashing F")
	}
	if got := rootSize(store); got != 50 {
		t.Errorf("root size %d after trashing F and all it holds, want the sibling's 50", got)
	}
}

// lateLinkStore runs a hook once right before the commit links the late file under its parent:
// every read a commit-time check could make has happened, the link has not.
type lateLinkStore struct {
	*mockMetadataStore
	once   sync.Once
	onLink func()
}

func (s *lateLinkStore) PutChildren(spaceID, parentID string, children ChildMap, rev uint64) error {
	if parentID == "sub" && children["new.txt"] != "" {
		s.once.Do(s.onLink)
	}
	return s.mockMetadataStore.PutChildren(spaceID, parentID, children, rev)
}

// A Delete of the folder that completes between the commit's reads and its link: once both are
// done the root counts nothing of the trashed folder and the folder's size matches what it holds,
// whether the late file was undone or left inside the trashed folder.
func TestFinishUpload_ParentTrashedBetweenCommitReadsAndLink_NoSizeDrift(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadInto(t, d, "new.txt")
	var deleted struct{ ran, unlinkedF, markedF bool }
	d.store = &lateLinkStore{mockMetadataStore: store, onLink: func() {
		deleted.ran = true
		if err := d.Delete(ctx, fRef()); err != nil {
			t.Errorf("Delete F before the link: %v", err)
		}
		deleted.unlinkedF = childrenSnapshot(store)["s1.root"]["F"] == ""
		deleted.markedF = store.nodes["s1.F"].Trashed
	}}
	rootBefore := rootSize(store)

	finishErr := up.FinishUpload(ctx)

	linked := childrenSnapshot(store)["s1.sub"]["new.txt"] != ""
	fSize := store.nodes["s1.F"].Size
	fHolds := subtreeSize(store, "s1", "F")
	t.Logf("state: delete(ran=%v unlinkedF=%v markedF=%v) finishErr=%v linkedUnderTrashedSub=%v F=%d holds=%d root=%d->%d sessionRow=%v",
		deleted.ran, deleted.unlinkedF, deleted.markedF, finishErr, linked, fSize, fHolds, rootBefore, rootSize(store), hasSessionRow(store, id))

	if !deleted.ran || !deleted.unlinkedF || !deleted.markedF {
		t.Fatalf("fixture: Delete did not complete before the link (ran=%v unlinkedF=%v markedF=%v)", deleted.ran, deleted.unlinkedF, deleted.markedF)
	}
	if got := rootSize(store); got != 50 {
		t.Errorf("root size %d after trashing F and all it holds, want the sibling's 50", got)
	}
	if fSize != fHolds {
		t.Errorf("trashed F has size %d but holds %d; a restore would count it wrong", fSize, fHolds)
	}
}

// Control pin: a commit whose parent folder is live, was trashed and restored before the commit, or
// carries a stale trashed mark while its parent still lists it, lands the file and settles the
// root size. Guards the repros against a fix that refuses every late commit, one that refuses
// after a restore, and one that reads the bare mark instead of confirming it against the listing.
func TestFinishUpload_ParentLiveOrRestored_CommitsAndSettlesRootSize(t *testing.T) {
	for _, tc := range []struct {
		name    string
		between func(t *testing.T, d *kvfsDriver, store *mockMetadataStore)
	}{
		{"live", func(*testing.T, *kvfsDriver, *mockMetadataStore) {}},
		{"restored", func(t *testing.T, d *kvfsDriver, store *mockMetadataStore) {
			ctx := testContext()
			if err := d.Delete(ctx, fRef()); err != nil {
				t.Fatalf("Delete F: %v", err)
			}
			if err := d.RestoreRecycleItem(ctx, s1SpaceRef(), trashKeyOf(t, store, "F"), "", nil); err != nil {
				t.Fatalf("restore F: %v", err)
			}
			if store.nodes["s1.F"].Trashed || childrenSnapshot(store)["s1.root"]["F"] != "F" {
				t.Fatal("fixture: F is not back in the tree")
			}
		}},
		{"stale_mark", func(t *testing.T, d *kvfsDriver, store *mockMetadataStore) {
			store.nodes["s1.F"].Trashed = true // stale: root still lists F
			if childrenSnapshot(store)["s1.root"]["F"] != "F" {
				t.Fatal("fixture: root does not list F")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, store, _ := lateCommitFixture(t)
			ctx := testContext()
			up, id := stagedUploadInto(t, d, "new.txt")
			tc.between(t, d, store)
			before := rootSize(store)

			if err := up.FinishUpload(ctx); err != nil {
				t.Fatalf("FinishUpload into the live F: %v", err)
			}
			newID := childrenSnapshot(store)["s1.sub"]["new.txt"]
			if newID == "" {
				t.Fatal("the file is not linked under sub")
			}
			if node, _, err := store.GetNode("s1", newID); err != nil || node.Size != 5 {
				t.Errorf("new.txt node = %v, %v; want a 5-byte file", node, err)
			}
			if got := rootSize(store); got != before+5 {
				t.Errorf("root size %d, want %d", got, before+5)
			}
			if hasSessionRow(store, id) {
				t.Error("the committed session's row survived")
			}
		})
	}
}

// Control pin: a simple upload whose parent folder is live lands the file and settles the root size.
func TestUpload_ParentLive_CommitsAndSettlesRootSize(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	before := rootSize(store)

	ri, err := d.Upload(testContext(), storage.UploadRequest{Ref: pathRef("./F/sub/new.txt"), Body: io.NopCloser(strings.NewReader("fresh")), Length: 5}, nil)
	if err != nil {
		t.Fatalf("Upload into the live F: %v", err)
	}
	if ri == nil || ri.Size != 5 {
		t.Errorf("Upload info = %v, want a 5-byte file", ri)
	}
	if childrenSnapshot(store)["s1.sub"]["new.txt"] == "" {
		t.Error("the file is not linked under sub")
	}
	if got := rootSize(store); got != before+5 {
		t.Errorf("root size %d, want %d", got, before+5)
	}
}
