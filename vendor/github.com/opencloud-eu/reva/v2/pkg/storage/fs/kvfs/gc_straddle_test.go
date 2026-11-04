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

// The blob-delete verdict under concurrent reference moves: the per-space
// write-stability gate and the sequence-proven listings together keep every
// live blob, whatever straddles the sweep.

package kvfs

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// --- end-to-end shape: full sweep vs in-place rewrite ---

// rewriteOnListStore fires one unrelated create plus one in-place rewrite the
// first time the sweep lists the space's nodes - the exact timing that made
// the count-terminated listing drop the rewritten node.
type rewriteOnListStore struct {
	*KVStore
	t     *testing.T
	space string
	once  sync.Once
	wg    sync.WaitGroup
}

func (r *rewriteOnListStore) ListNodesBySpace(spaceID string) ([]*NodeEntry, error) {
	if spaceID == r.space {
		r.once.Do(func() {
			r.wg.Add(1)
			go func() {
				defer r.wg.Done()
				time.Sleep(10 * time.Millisecond)
				raceNodePut(r.t, r.KVStore, r.space, "unrelated-new-file", "young-blob", "create")
				raceNodePut(r.t, r.KVStore, r.space, fmt.Sprintf("n%06d", 49999), fmt.Sprintf("b%06d", 49999), "renamed")
			}()
		})
	}
	return r.KVStore.ListNodesBySpace(spaceID)
}

// A full gc.Run with prod-shaped GCMinAge must not delete the >1h-old blob of
// a live file rewritten in place (rename/lock shape) while the sweep listed
// its space.
func TestGCSweep_KeepsLiveBlobRewrittenDuringListing(t *testing.T) {
	s := newTestKVStore(t)
	const n = 50000
	space := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	if err := s.PutSpace(&SpaceEntry{ID: space, Type: "project", Name: space, RootID: space}, 0); err != nil {
		t.Fatalf("PutSpace: %v", err)
	}
	for i := 0; i < n; i++ {
		raceNodePut(t, s, space, fmt.Sprintf("n%06d", i), fmt.Sprintf("b%06d", i), "seed")
	}
	target := BlobKey(space, fmt.Sprintf("b%06d", n-1))

	blob := newMockBlobStore()
	blob.blobTimes = map[string]time.Time{}
	old := time.Now().Add(-2 * time.Hour)
	for _, i := range []int{0, 1, n / 2, n - 1} {
		k := BlobKey(space, fmt.Sprintf("b%06d", i))
		blob.blobs[k] = []byte("live content")
		blob.blobTimes[k] = old
	}

	rs := &rewriteOnListStore{KVStore: s, t: t, space: space}
	l := zerolog.Nop()
	gc := newBlobGC(rs, blob, gcOpts(false), &l)
	res := gc.Run(context.Background())
	rs.wg.Wait()

	if _, stillThere := blob.blobs[target]; !stillThere {
		t.Fatalf("the rewritten live file's >1h blob was deleted (deleted=%d errors=%d)", res.BlobsDeleted, res.Errors)
	}
	if res.BlobsDeleted != 0 {
		t.Fatalf("sweep deleted %d blobs of a fully-live space", res.BlobsDeleted)
	}
	// The listing itself must deliver the rewritten node: a rescue or a
	// deferral would mean the gate caught what the listing dropped.
	if res.CandidatesRescued != 0 || res.CandidatesDeferred != 0 {
		t.Fatalf("rescued = %d, deferred = %d: the gate intervened for a node the listing should have delivered", res.CandidatesRescued, res.CandidatesDeferred)
	}
}

// --- deterministic straddle shapes against the scripted store ---

// straddleStore scripts what the gate sees: per-call SpaceRefSeqs answers and
// per-call nodes/trash listings, with hooks that mutate the backing mock at
// exact points between listings - the timing-free equivalent of a racing
// restore or delete.
type straddleStore struct {
	MetadataStore
	mu       sync.Mutex
	seqs     []RefSeqs
	seqIdx   int
	nodes    []func() ([]*NodeEntry, error)
	nodesIdx int
	trash    []func() ([]*TrashEntry, error)
	trashIdx int
}

func (s *straddleStore) SpaceRefSeqs(spaceID string) (RefSeqs, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seqIdx < len(s.seqs) {
		s.seqIdx++
		return s.seqs[s.seqIdx-1], nil
	}
	return s.seqs[len(s.seqs)-1], nil
}

func (s *straddleStore) ListNodesBySpace(spaceID string) ([]*NodeEntry, error) {
	s.mu.Lock()
	var fn func() ([]*NodeEntry, error)
	if s.nodesIdx < len(s.nodes) {
		fn = s.nodes[s.nodesIdx]
		s.nodesIdx++
	}
	s.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return s.MetadataStore.ListNodesBySpace(spaceID)
}

func (s *straddleStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	s.mu.Lock()
	var fn func() ([]*TrashEntry, error)
	if s.trashIdx < len(s.trash) {
		fn = s.trash[s.trashIdx]
		s.trashIdx++
	}
	s.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return s.MetadataStore.ListTrash(spaceID)
}

// A restore landing between the nodes and trash listings leaves its blob in
// neither set. The gate sees the moved sequences, rebuilds once, and
// the rebuild finds the restored node: the candidate is rescued.
func TestGCSweep_RestoreStraddle_KeepsRestoredBlob(t *testing.T) {
	mock := newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	blob := newMockBlobStore()
	blobKey := BlobKey("s1", "blob-restored")
	blob.blobs[blobKey] = []byte("restored content")
	blob.blobTimes = map[string]time.Time{blobKey: time.Now().Add(-2 * time.Hour)}

	restoredNode := &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-restored"}
	restore := func() {
		mock.mu.Lock()
		mock.nodes["s1.f1"] = restoredNode
		mock.nodeRevs["s1.f1"] = 1
		delete(mock.trash, "s1.t1")
		mock.mu.Unlock()
	}

	rootOnly := func() ([]*NodeEntry, error) {
		// The pre-restore listing: the restore completes right after it.
		mock.mu.Lock()
		root := mock.nodes["s1.root"]
		mock.mu.Unlock()
		restore()
		return []*NodeEntry{root}, nil
	}

	st := &straddleStore{
		MetadataStore: mock,
		seqs:          []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 2}, {Nodes: 2, Versions: 1, Trash: 2}},
		nodes:         []func() ([]*NodeEntry, error){rootOnly},
	}

	before := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", map[string]string{"prefix": "oc", "reason": "rebuild-caught"})
	gc := testGC(mock, blob, false)
	gc.store = st
	result := gc.Run(context.Background())
	after := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", map[string]string{"prefix": "oc", "reason": "rebuild-caught"})

	if _, ok := blob.blobs[blobKey]; !ok {
		t.Fatal("the restored file's blob was deleted across the restore straddle")
	}
	if result.CandidatesRescued != 1 || after-before != 1 {
		t.Fatalf("rescued = %d (counter delta %v), want 1 - the rebuild must catch the restored reference", result.CandidatesRescued, after-before)
	}
	if result.BlobsDeleted != 0 {
		t.Fatalf("deleted %d blobs, want 0", result.BlobsDeleted)
	}
}

// References still moving at the rebuilt verdict defer the space's deletes to
// the next sweep - the restore-then-delete double move that evades any fixed
// number of listing passes.
func TestGCSweep_DoubleMoveStraddle_Deferred(t *testing.T) {
	mock := newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	blob := newMockBlobStore()
	blobKey := BlobKey("s1", "blob-moved")
	blob.blobs[blobKey] = []byte("live content")
	blob.blobTimes = map[string]time.Time{blobKey: time.Now().Add(-2 * time.Hour)}

	rootOnly := func() ([]*NodeEntry, error) {
		mock.mu.Lock()
		root := mock.nodes["s1.root"]
		mock.mu.Unlock()
		return []*NodeEntry{root}, nil
	}
	empty := func() ([]*TrashEntry, error) { return nil, nil }

	st := &straddleStore{
		MetadataStore: mock,
		// Moved at the verdict, moved again after the rebuild.
		seqs:  []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 2}, {Nodes: 3, Versions: 1, Trash: 3}},
		nodes: []func() ([]*NodeEntry, error){rootOnly, rootOnly},
		trash: []func() ([]*TrashEntry, error){empty, empty},
	}

	before := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", map[string]string{"prefix": "oc", "reason": "write-conflict-deferred"})
	gc := testGC(mock, blob, false)
	gc.store = st
	result := gc.Run(context.Background())
	after := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", map[string]string{"prefix": "oc", "reason": "write-conflict-deferred"})

	if _, ok := blob.blobs[blobKey]; !ok {
		t.Fatal("a blob was deleted while its space's references kept moving")
	}
	if result.CandidatesDeferred != 1 || after-before != 1 {
		t.Fatalf("deferred = %d (counter delta %v), want 1", result.CandidatesDeferred, after-before)
	}
	if result.BlobsDeleted != 0 {
		t.Fatalf("deleted %d blobs, want 0", result.BlobsDeleted)
	}
}

// The safe direction, pinned: a delete-to-trash lands between the listings.
// The forward order (nodes before trash) plus the intent-record write order
// (trash entry before node removal) keeps the blob referenced in at least one
// pass - and a quiet gate lets genuinely orphaned blobs go.
func TestGCSweep_DeleteToTrashStraddle_KeepsBlob(t *testing.T) {
	mock := newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	blob := newMockBlobStore()
	blobKey := BlobKey("s1", "blob-del")
	blob.blobs[blobKey] = []byte("trashed content")
	blob.blobTimes = map[string]time.Time{blobKey: time.Now().Add(-2 * time.Hour)}

	liveNode := &NodeEntry{ID: "f2", SpaceID: "s1", ParentID: "root", Name: "b.txt", Type: NodeTypeFile, BlobID: "blob-del"}
	mock.nodes["s1.f2"] = liveNode
	mock.nodeRevs["s1.f2"] = 1

	deleteToTrash := func() {
		mock.mu.Lock()
		mock.trash["s1.t2"] = &TrashEntry{Key: "t2", NodeID: "f2", SpaceID: "s1", Node: *liveNode}
		delete(mock.nodes, "s1.f2")
		mock.mu.Unlock()
	}
	nodesThenDelete := func() ([]*NodeEntry, error) {
		mock.mu.Lock()
		out := []*NodeEntry{mock.nodes["s1.root"], mock.nodes["s1.f2"]}
		mock.mu.Unlock()
		deleteToTrash()
		return out, nil
	}

	st := &straddleStore{
		MetadataStore: mock,
		seqs:          []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 2}, {Nodes: 2, Versions: 1, Trash: 2}},
		nodes:         []func() ([]*NodeEntry, error){nodesThenDelete},
	}

	gc := testGC(mock, blob, false)
	gc.store = st
	result := gc.Run(context.Background())

	if _, ok := blob.blobs[blobKey]; !ok {
		t.Fatal("the delete-to-trash straddle lost the trashed file's blob")
	}
	if result.BlobsDeleted != 0 {
		t.Fatalf("deleted %d blobs, want 0", result.BlobsDeleted)
	}
}

// firstListingHookStore runs hook once, after whichever space listing (nodes
// or trash) the reference build asks for first.
type firstListingHookStore struct {
	*mockMetadataStore
	once sync.Once
	hook func()
}

func (s *firstListingHookStore) ListNodesBySpace(spaceID string) ([]*NodeEntry, error) {
	nodes, err := s.mockMetadataStore.ListNodesBySpace(spaceID)
	s.once.Do(s.hook)
	return nodes, err
}

func (s *firstListingHookStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	trash, err := s.mockMetadataStore.ListTrash(spaceID)
	s.once.Do(s.hook)
	return trash, err
}

// With the gate static (no sequence movement observed), the listing order
// alone keeps a file deleted to trash between the two listings referenced:
// the trash entry is written before the node is removed, so nodes-then-trash
// sees it in at least one of them, while trash-then-nodes would see it in
// neither.
func TestGCSweep_ListsNodesBeforeTrash(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceEmpty(store, "s1", "root")
	blob := newMockBlobStore()
	blobKey := BlobKey("s1", "blob-del")
	blob.blobs[blobKey] = []byte("trashed content")
	blob.blobTimes = map[string]time.Time{blobKey: time.Now().Add(-2 * time.Hour)}
	liveNode := &NodeEntry{ID: "f2", SpaceID: "s1", ParentID: "root", Name: "b.txt", Type: NodeTypeFile, BlobID: "blob-del"}
	store.nodes["s1.f2"] = liveNode
	store.nodeRevs["s1.f2"] = 1

	wrapped := &firstListingHookStore{mockMetadataStore: store, hook: func() {
		// The delete-to-trash: the trash entry lands, then the node goes.
		store.mu.Lock()
		store.trash["s1.t2"] = &TrashEntry{Key: "t2", NodeID: "f2", SpaceID: "s1", Node: *liveNode}
		delete(store.nodes, "s1.f2")
		store.mu.Unlock()
	}}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, blob, gcOpts(false), &log)
	result := gc.Run(context.Background())

	if _, ok := blob.blobs[blobKey]; !ok {
		t.Fatal("the blob of a file deleted to trash between the listings was deleted")
	}
	if result.BlobsDeleted != 0 {
		t.Fatalf("deleted %d blobs, want 0", result.BlobsDeleted)
	}
}
