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

// Pins for the late-commit guard (the overwrite path, a restore followed by
// a second delete, the refusal counter's labels), the simple refusal's
// sibling reap and the delete's size subtraction. Fixtures:
// zz_gg6_p260_test.go.

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"

	"github.com/opencloud-eu/reva/v2/pkg/storage"
)

// stagedUploadAt initiates a 5-byte TUS upload of the given path and stages its whole body.
func stagedUploadAt(t *testing.T, d *kvfsDriver, path string) (kvfsUploadHandle, string) {
	t.Helper()
	ctx := testContext()
	res, err := d.InitiateUpload(ctx, pathRef(path), 5, map[string]string{})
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

func refusedCount(t *testing.T, reason, protocol string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_upload_commit_refused_total", map[string]string{"reason": reason, "protocol": protocol})
}

// An overwrite of an existing file whose folder was trashed after the
// session opened is refused like a create: nothing changes under the trashed
// folder and the session is discarded.
func TestFinishUpload_OverwriteIntoTrashedFolder_Refused(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadAt(t, d, "./F/a.txt")
	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}
	before := rootSize(store)

	err := up.FinishUpload(ctx)

	fa, _, _ := store.GetNode("s1", "fa")
	t.Logf("state: err=%v endsSession=%v fa.blob=%q root=%d->%d", err, endsSessionWith(err, http.StatusNotFound), fa.BlobID, before, rootSize(store))
	if !endsSessionWith(err, http.StatusNotFound) {
		t.Errorf("FinishUpload = %v (%T), want a session-ending 404", err, err)
	}
	assertSessionDiscarded(t, d, store, id)
	if fa.BlobID != "blob-fa" || fa.Size != 100 {
		t.Errorf("the overwrite changed the file under the trashed folder: blob=%q size=%d", fa.BlobID, fa.Size)
	}
	if got := rootSize(store); got != before {
		t.Errorf("root size %d, want %d", got, before)
	}
}

// A folder trashed, restored and trashed again before the commit is a
// trashed folder: the commit is refused.
func TestFinishUpload_ParentRestoredThenTrashedAgain_Refused(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadInto(t, d, "new.txt")
	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}
	if err := d.RestoreRecycleItem(ctx, s1SpaceRef(), trashKeyOf(t, store, "F"), "", nil); err != nil {
		t.Fatalf("RestoreRecycleItem F: %v", err)
	}
	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F again: %v", err)
	}

	err := up.FinishUpload(ctx)

	linked := childrenSnapshot(store)["s1.sub"]["new.txt"] != ""
	if !endsSessionWith(err, http.StatusNotFound) || linked {
		t.Errorf("FinishUpload = %v linked=%v, want a session-ending 404 and nothing linked", err, linked)
	}
	assertSessionDiscarded(t, d, store, id)
}

// Every refusal is counted once under its reason and protocol.
func TestCommitRefused_CountedOncePerRefusalWithLabels(t *testing.T) {
	ctx := testContext()
	t.Run("tus-parent-trashed", func(t *testing.T) {
		d, _, _ := lateCommitFixture(t)
		up, _ := stagedUploadInto(t, d, "new.txt")
		if err := d.Delete(ctx, fRef()); err != nil {
			t.Fatalf("Delete F: %v", err)
		}
		before := refusedCount(t, "parent_trashed", "tus")
		if err := up.FinishUpload(ctx); err == nil {
			t.Fatal("FinishUpload answered success")
		}
		if d := refusedCount(t, "parent_trashed", "tus") - before; d != 1 {
			t.Errorf("counter delta = %v, want 1", d)
		}
	})
	t.Run("tus-parent-missing", func(t *testing.T) {
		d, store, _ := lateCommitFixture(t)
		up, _ := stagedUploadInto(t, d, "new.txt")
		if err := d.Delete(ctx, fRef()); err != nil {
			t.Fatalf("Delete F: %v", err)
		}
		if err := d.PurgeRecycleItem(ctx, s1SpaceRef(), trashKeyOf(t, store, "F"), ""); err != nil {
			t.Fatalf("PurgeRecycleItem F: %v", err)
		}
		before := refusedCount(t, "parent_missing", "tus")
		if err := up.FinishUpload(ctx); err == nil {
			t.Fatal("FinishUpload answered success")
		}
		if d := refusedCount(t, "parent_missing", "tus") - before; d != 1 {
			t.Errorf("counter delta = %v, want 1", d)
		}
	})
	t.Run("simple-parent-trashed", func(t *testing.T) {
		d, _, blob := lateCommitFixture(t)
		d.blob = &onceUploadBlobStore{BlobStore: blob, onUpload: func() {
			if err := d.Delete(ctx, fRef()); err != nil {
				t.Errorf("Delete F during the blob phase: %v", err)
			}
		}}
		before := refusedCount(t, "parent_trashed", "simple")
		_, err := d.Upload(ctx, storage.UploadRequest{Ref: pathRef("./F/sub/new.txt"), Body: io.NopCloser(strings.NewReader("fresh")), Length: 5}, nil)
		if err == nil {
			t.Fatal("Upload answered success")
		}
		if d := refusedCount(t, "parent_trashed", "simple") - before; d != 1 {
			t.Errorf("counter delta = %v, want 1", d)
		}
	})
}

// A simple PUT refused because its folder is gone reaps the TUS session
// minted beside it, like the other final refusals.
func TestUpload_RefusedNotFound_ReapsTheTUSSibling(t *testing.T) {
	d, store, blob := lateCommitFixture(t)
	ctx := testContext()
	res, err := d.InitiateUpload(ctx, pathRef("./F/sub/new.txt"), 5, map[string]string{})
	if err != nil || res["tus"] == "" || res["simple"] == "" {
		t.Fatalf("InitiateUpload: err=%v res=%v", err, res)
	}
	d.blob = &onceUploadBlobStore{BlobStore: blob, onUpload: func() {
		if err := d.Delete(ctx, fRef()); err != nil {
			t.Errorf("Delete F during the blob phase: %v", err)
		}
	}}

	err = commitSimpleID(ctx, t, d, res["simple"], "fresh")

	t.Logf("state: err=%v (%T) siblingRow=%v", err, err, hasSessionRow(store, res["tus"]))
	if simpleStatusFor(err) != http.StatusNotFound {
		t.Errorf("Upload = %v (%T), want NotFound", err, err)
	}
	if hasSessionRow(store, res["tus"]) {
		t.Error("the refused simple upload left its TUS sibling behind")
	}
}

// --- the delete's size subtraction ---

// A file moved out of the folder between the delete's read and its mark is
// subtracted once: the mark's own read says what the folder holds.
func TestDelete_FolderSizeReadAtTheMark_SubtractsWhatItHolds(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	d.store = &midDeleteStore{mockMetadataStore: store, onPutTrash: func() {
		src := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "fa"}}
		dst := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "G"}, Path: "./a.txt"}
		if err := d.Move(ctx, src, dst); err != nil {
			t.Errorf("Move a.txt out of F inside the delete's window: %v", err)
		}
	}}

	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}

	g, _, _ := store.GetNode("s1", "G")
	t.Logf("state: root=%d G=%d", rootSize(store), g.Size)
	if got := rootSize(store); got != 150 {
		t.Errorf("root size %d after trashing an emptied folder, want 150 (G holds the moved file)", got)
	}
}

// A mark that could not be written still subtracts the folder the unlink
// detached: the ancestors stop counting it, and a restore adds it back once.
func TestDelete_MarkCASFails_SubtractsTheDetachedSize(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	d.store = &nodeFaultStore{MetadataStore: store, nodeID: "F", failOnCall: 1, err: errStoreFault}

	if err := d.Delete(ctx, fRef()); err != nil {
		t.Fatalf("Delete F: %v (a failed mark is logged, not returned)", err)
	}

	f, _, _ := store.GetNode("s1", "F")
	t.Logf("state: root=%d F.trashed=%v", rootSize(store), f.Trashed)
	if f.Trashed {
		t.Fatal("fixture: the mark landed")
	}
	if got := rootSize(store); got != 50 {
		t.Errorf("root size %d after a failed mark, want 50 (the detached folder subtracted)", got)
	}

	d.store = store
	if err := d.RestoreRecycleItem(ctx, spaceRefS1(), "F", "", nil); err != nil {
		t.Fatalf("restore after the failed mark: %v", err)
	}
	if got := rootSize(store); got != 150 {
		t.Errorf("root size %d after the restore, want 150 (added back once)", got)
	}
}

// staleTrashViewStore answers the direct reads of one folder and its parent's
// listing as a replica trailing the folder's restore: the mark set, the name
// absent. The leader reads answer the stored state.
type staleTrashViewStore struct {
	MetadataStore
	folderID, parentID, name string
}

func (s *staleTrashViewStore) GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error) {
	n, rev, err := s.MetadataStore.GetNode(spaceID, nodeID)
	if err == nil && nodeID == s.folderID {
		cp := *n
		cp.Trashed = true
		return &cp, rev, nil
	}
	return n, rev, err
}

func (s *staleTrashViewStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	ch, rev, err := s.MetadataStore.GetChildren(spaceID, parentID)
	if err == nil && parentID == s.parentID {
		cp := ChildMap{}
		for k, v := range ch {
			if k != s.name {
				cp[k] = v
			}
		}
		return cp, rev, nil
	}
	return ch, rev, err
}

// A folder whose restore a replica has not applied yet (mark set, name absent
// on the direct reads) is live at the leader: the commit lands, nothing is
// discarded.
func TestFinishUpload_ParentRestoredOnTheLeader_ReplicaTrailing_Commits(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadAt(t, d, "./F/new.txt")
	d.store = &staleTrashViewStore{MetadataStore: store, folderID: "F", parentID: "root", name: "F"}
	before := refusedCount(t, "parent_trashed", "tus")

	err := up.FinishUpload(ctx)

	fch, _, _ := store.GetChildren("s1", "F")
	t.Logf("state: err=%v linked=%v refused delta=%v", err, fch["new.txt"] != "", refusedCount(t, "parent_trashed", "tus")-before)
	if err != nil {
		t.Fatalf("FinishUpload = %v, want the commit to land through the leader reads", err)
	}
	if fch["new.txt"] == "" {
		t.Error("the file is not linked under the live folder")
	}
	if hasUploadRow(store, id) {
		t.Error("the session row survived a successful commit")
	}
	if d := refusedCount(t, "parent_trashed", "tus") - before; d != 0 {
		t.Errorf("parent_trashed refusals delta = %v, want 0", d)
	}
}

// staleListingStore hides one name from the direct listing of one parent;
// the leader listing answers the stored map.
type staleListingStore struct {
	MetadataStore
	parentID, name string
}

func (s *staleListingStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	ch, rev, err := s.MetadataStore.GetChildren(spaceID, parentID)
	if err == nil && parentID == s.parentID {
		cp := ChildMap{}
		for k, v := range ch {
			if k != s.name {
				cp[k] = v
			}
		}
		return cp, rev, nil
	}
	return ch, rev, err
}

// A folder carrying a stale mark that the leader still lists under its parent
// is live: the direct walk's trashed verdict (mark set, name absent on a
// trailing replica) is overturned by the leader listing, the commit lands.
func TestFinishUpload_StaleMarkOnAListedFolder_ReplicaTrailing_Commits(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadAt(t, d, "./F/new.txt")
	store.mu.Lock()
	store.nodes["s1.F"].Trashed = true // stale: root still lists F
	store.mu.Unlock()
	d.store = &staleListingStore{MetadataStore: store, parentID: "root", name: "F"}
	before := refusedCount(t, "parent_trashed", "tus")

	err := up.FinishUpload(ctx)

	fch, _, _ := store.GetChildren("s1", "F")
	t.Logf("state: err=%v linked=%v refused delta=%v", err, fch["new.txt"] != "", refusedCount(t, "parent_trashed", "tus")-before)
	if err != nil {
		t.Fatalf("FinishUpload = %v, want the commit to land through the leader listing", err)
	}
	if fch["new.txt"] == "" || hasUploadRow(store, id) {
		t.Errorf("linked %v, session kept %v; want linked and the session gone", fch["new.txt"] != "", hasUploadRow(store, id))
	}
	if d := refusedCount(t, "parent_trashed", "tus") - before; d != 0 {
		t.Errorf("parent_trashed refusals delta = %v, want 0", d)
	}
}

// lateCommitBeforeFailedMarkStore grows the folder between the mark's read
// and its failing write: a commit that landed inside the delete's window.
type lateCommitBeforeFailedMarkStore struct {
	*mockMetadataStore
	grow int64
	once sync.Once
}

func (s *lateCommitBeforeFailedMarkStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "F" {
		fired := false
		s.once.Do(func() {
			fired = true
			s.mockMetadataStore.mu.Lock()
			s.mockMetadataStore.nodes["s1.F"].Size += s.grow
			s.mockMetadataStore.mu.Unlock()
		})
		if fired {
			return errStoreFault
		}
	}
	return s.mockMetadataStore.PutNode(n, expectedRev)
}

// A failed mark subtracts the size the leader holds, which a commit inside
// the delete's window grew past the mark's own read.
func TestDelete_MarkCASFails_SubtractsTheLeaderSize(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	d.store = &lateCommitBeforeFailedMarkStore{mockMetadataStore: store, grow: 10}

	if err := d.Delete(testContext(), fRef()); err != nil {
		t.Fatalf("Delete F: %v", err)
	}

	t.Logf("state: root=%d", rootSize(store))
	if got := rootSize(store); got != 40 {
		t.Errorf("root size %d after a failed mark, want 40 (the leader's 110 subtracted)", got)
	}
}

// leaderGoneStore answers the leader read of one node with absent while the
// direct read still holds it: a replica trailing a purge.
type leaderGoneStore struct {
	MetadataStore
	nodeID string
}

func (s *leaderGoneStore) GetNodeAtLeader(spaceID, nodeID string) (*NodeEntry, bool, error) {
	return s.GetNodeAuthoritative(spaceID, nodeID)
}

func (s *leaderGoneStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	if nodeID == s.nodeID {
		return nil, false, nil
	}
	return s.MetadataStore.GetNodeAuthoritative(spaceID, nodeID)
}

// A parent gone at the leader refuses parent_missing although a trailing
// replica still shows it: nothing lands under a purged folder.
func TestFinishUpload_ParentGoneAtTheLeader_ReplicaTrailing_Refused(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadAt(t, d, "./F/new.txt")
	store.mu.Lock()
	store.nodes["s1.F"].Trashed = true
	store.mu.Unlock()
	d.store = &leaderGoneStore{MetadataStore: &staleListingStore{MetadataStore: store, parentID: "root", name: "F"}, nodeID: "F"}
	before := refusedCount(t, "parent_missing", "tus")

	err := up.FinishUpload(ctx)

	fch, _, _ := store.GetChildren("s1", "F")
	t.Logf("state: err=%v linked=%v missing delta=%v", err, fch["new.txt"] != "", refusedCount(t, "parent_missing", "tus")-before)
	if !endsSessionWith(err, http.StatusNotFound) {
		t.Fatalf("FinishUpload = %v (%T), want a session-ending 404", err, err)
	}
	assertSessionDiscarded(t, d, store, id)
	if fch["new.txt"] != "" {
		t.Error("the file landed under a folder the leader says is gone")
	}
	if d := refusedCount(t, "parent_missing", "tus") - before; d != 1 {
		t.Errorf("parent_missing refusals delta = %v, want 1", d)
	}
}

// A stale mark on a folder whose name the leader maps to another node is a
// trashed folder: refused.
func TestFinishUpload_StaleMarkAndNameHeldByAnother_Refused(t *testing.T) {
	d, store, _ := lateCommitFixture(t)
	ctx := testContext()
	up, id := stagedUploadAt(t, d, "./F/new.txt")
	store.mu.Lock()
	store.nodes["s1.F"].Trashed = true
	store.children["s1.root"]["F"] = "other"
	store.mu.Unlock()
	before := refusedCount(t, "parent_trashed", "tus")

	err := up.FinishUpload(ctx)

	if !endsSessionWith(err, http.StatusNotFound) {
		t.Fatalf("FinishUpload = %v (%T), want a session-ending 404", err, err)
	}
	assertSessionDiscarded(t, d, store, id)
	if d := refusedCount(t, "parent_trashed", "tus") - before; d != 1 {
		t.Errorf("parent_trashed refusals delta = %v, want 1", d)
	}
}

// casConflictOnStore answers every write of one node with a CAS conflict: the propagation's
// retry loop exhausts on that ancestor and falls back to a read-only step up the chain.
type casConflictOnStore struct {
	*mockMetadataStore
	id string
}

func (s *casConflictOnStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == s.id {
		return ErrCASConflict
	}
	return s.mockMetadataStore.PutNode(n, expectedRev)
}

// A size delta that reaches a trashed ancestor stays there: the trashed folder keeps the size it
// holds for its restore, and the delete that trashed it settled the live tree above with the size
// it read at its mark, so the root never sees a change inside the trash. Live ancestors and a
// folder carrying a stale mark while its parent still lists it carry the delta to the root as
// before, and an exhausted write on the detached ancestor still ends the walk.
func TestPropagateTreeSize_StopsAtTheFirstTrashedAncestor(t *testing.T) {
	for _, tc := range []struct {
		name            string
		trashed, listed bool
		casFailOnA      bool
		wantA, wantRoot int64
		rootEtagMoves   bool
	}{
		{"detached trashed ancestor takes the delta and ends the walk", true, false, false, 65, 100, false},
		{"live ancestors carry the delta to the root", false, true, false, 65, 105, true},
		{"a stale mark on an ancestor its parent still lists carries the delta to the root", true, true, false, 65, 105, true},
		{"exhausted write on the detached trashed ancestor still ends the walk", true, false, true, 60, 100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			d := testDriver(t, store, newMockBlobStore())
			store.nodes["s1.root"] = &NodeEntry{ID: "root", SpaceID: "s1", Name: "root", Type: NodeTypeDir, Size: 100, ETag: "root-before", Owner: "test-user-id", MimeType: "httpd/unix-directory"}
			store.nodes["s1.A"] = &NodeEntry{ID: "A", SpaceID: "s1", ParentID: "root", Name: "A", Type: NodeTypeDir, Size: 60, Trashed: tc.trashed, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
			store.nodes["s1.B"] = &NodeEntry{ID: "B", SpaceID: "s1", ParentID: "A", Name: "B", Type: NodeTypeDir, Size: 10, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
			store.children["s1.root"] = ChildMap{}
			if tc.listed {
				store.children["s1.root"]["A"] = "A"
			}
			store.children["s1.A"] = ChildMap{"B": "B"}
			store.children["s1.B"] = ChildMap{}
			for _, id := range []string{"root", "A", "B"} {
				store.nodeRevs["s1."+id] = 1
				store.childRevs["s1."+id] = 1
			}
			if tc.casFailOnA {
				d.store = &casConflictOnStore{mockMetadataStore: store, id: "A"}
			}

			d.propagateTreeSize(testContext(), "s1", "B", 5)

			if got := store.nodes["s1.B"].Size; got != 15 {
				t.Errorf("B size = %d, want 15", got)
			}
			if got := store.nodes["s1.A"].Size; got != tc.wantA {
				t.Errorf("A size = %d, want %d", got, tc.wantA)
			}
			if got := store.nodes["s1.root"].Size; got != tc.wantRoot {
				t.Errorf("root size = %d, want %d", got, tc.wantRoot)
			}
			if moved := store.nodes["s1.root"].ETag != "root-before"; moved != tc.rootEtagMoves {
				t.Errorf("root etag moved = %v, want %v", moved, tc.rootEtagMoves)
			}
		})
	}
}
