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

// Pins for the children reconciler's keep rules, the move roll-forward and
// the orphan reapers on the mock store. Fixtures: zz_gg6_p229_test.go.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/rs/zerolog"
)

// halfMovedOnMock lays out root/{old-dir, new-dir} with victim pointing at
// new-dir while only old-dir lists it: a move whose link never landed.
func halfMovedOnMock(store *mockMetadataStore) {
	store.nodes["s1.root"] = &NodeEntry{ID: "root", SpaceID: "s1", Name: "root", Type: NodeTypeDir, Owner: "test-user-id"}
	store.nodeRevs["s1.root"] = 1
	store.children["s1.root"] = ChildMap{"old-dir": "old-dir", "new-dir": "new-dir"}
	store.childRevs["s1.root"] = 1
	for _, dir := range []string{"old-dir", "new-dir"} {
		store.nodes["s1."+dir] = &NodeEntry{ID: dir, SpaceID: "s1", ParentID: "root", Name: dir, Type: NodeTypeDir, Owner: "test-user-id"}
		store.nodeRevs["s1."+dir] = 1
		store.children["s1."+dir] = ChildMap{}
		store.childRevs["s1."+dir] = 1
	}
	store.nodes["s1.victim"] = &NodeEntry{ID: "victim", SpaceID: "s1", ParentID: "new-dir", Name: "file.txt", Type: NodeTypeFile, BlobID: "blob-victim", Size: 15, Owner: "test-user-id"}
	store.nodeRevs["s1.victim"] = 1
	store.children["s1.old-dir"] = ChildMap{"file.txt": "victim"}
}

// A node pointing at a parent that does not list it keeps its only listing.
func TestReconcileChildren_HalfMovedNode_StaysListed(t *testing.T) {
	store := newMockMetadataStore()
	halfMovedOnMock(store)
	gc := testGC(store, newMockBlobStore(), false)
	res := GCResult{}

	reconciled := gc.reconcileChildren(context.Background(), "s1", &res)

	old, _, _ := store.GetChildren("s1", "old-dir")
	if reconciled != 0 || old["file.txt"] != "victim" || res.ChildrenKept != 1 {
		t.Fatalf("reconciled=%d old-dir=%v kept=%d, want 0, the listing kept, 1", reconciled, old, res.ChildrenKept)
	}
}

// The destination name is held by another node: the victim's old listing and
// the occupant's listing both stay.
func TestReconcileChildren_CollisionHalfMove_KeepsVictimAndOccupant(t *testing.T) {
	store := newMockMetadataStore()
	halfMovedOnMock(store)
	store.nodes["s1.occupant"] = &NodeEntry{ID: "occupant", SpaceID: "s1", ParentID: "new-dir", Name: "file.txt", Type: NodeTypeFile, BlobID: "blob-occupant", Size: 3, Owner: "test-user-id"}
	store.nodeRevs["s1.occupant"] = 1
	store.children["s1.new-dir"] = ChildMap{"file.txt": "occupant"}
	gc := testGC(store, newMockBlobStore(), false)
	res := GCResult{}

	reconciled := gc.reconcileChildren(context.Background(), "s1", &res)

	old, _, _ := store.GetChildren("s1", "old-dir")
	nw, _, _ := store.GetChildren("s1", "new-dir")
	if reconciled != 0 || old["file.txt"] != "victim" || nw["file.txt"] != "occupant" || res.ChildrenKept != 1 {
		t.Fatalf("reconciled=%d old-dir=%v new-dir=%v kept=%d, want 0, both listings kept, 1", reconciled, old, nw, res.ChildrenKept)
	}
}

// A kept entry is counted under the instance's prefix and logged with the
// node id, so an operator can attribute it.
func TestReconcileChildren_KeepsUnlinkedNode_CountsAndLogs(t *testing.T) {
	store := newMockMetadataStore()
	halfMovedOnMock(store)
	prev := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	t.Cleanup(func() { zerolog.SetGlobalLevel(prev) })
	buf := &bytes.Buffer{}
	lg := zerolog.New(buf)
	opts := gcOpts(false)
	opts.BucketPrefix = fmt.Sprintf("kept-%d", time.Now().UnixNano())
	gc := newBlobGC(store, newMockBlobStore(), opts, &lg)
	labels := map[string]string{"prefix": opts.BucketPrefix, "reason": "unlinked-elsewhere"}
	before := getCounterValue(t, "kvfs_gc_children_kept_total", labels)
	res := GCResult{}

	if n := gc.reconcileChildren(context.Background(), "s1", &res); n != 0 {
		t.Fatalf("reconciled = %d, want 0", n)
	}
	if d := getCounterValue(t, "kvfs_gc_children_kept_total", labels) - before; d != 1 {
		t.Fatalf("kept counter delta = %v, want 1", d)
	}
	if res.ChildrenKept != 1 {
		t.Fatalf("ChildrenKept = %d, want 1", res.ChildrenKept)
	}
	if out := buf.String(); !strings.Contains(out, `"child_id":"victim"`) || !strings.Contains(out, "gc: kept children entry") {
		t.Fatalf("no kept line names the node:\n%s", out)
	}
}

// --- same-parent duplicate names ---

// Two names of one parent for one node: the name equal to the node's own
// Name survives, the other is removed.
func TestReconcileChildren_DuplicateNames_KeepsTheLeaderName(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "s1", "d")
	store.nodes["s1.A"] = &NodeEntry{ID: "A", SpaceID: "s1", ParentID: "d", Name: "renamed.txt", Type: NodeTypeFile, Owner: "test-user-id"}
	store.nodeRevs["s1.A"] = 1
	store.children["s1.d"] = ChildMap{"file.txt": "A", "renamed.txt": "A"}
	gc := testGC(store, newMockBlobStore(), false)
	res := GCResult{}

	n := gc.reconcileChildren(context.Background(), "s1", &res)

	cm, _, _ := store.GetChildren("s1", "d")
	if n != 1 || len(cm) != 1 || cm["renamed.txt"] != "A" || res.ChildrenKept != 0 {
		t.Fatalf("reconciled=%d children=%v kept=%d, want 1, {renamed.txt: A}, 0", n, cm, res.ChildrenKept)
	}
}

// Two names, neither the node's own: both are kept and counted, nothing is
// removed.
func TestReconcileChildren_DuplicateNamesNoneMatch_KeepsAllAndCounts(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "s1", "d")
	store.nodes["s1.A"] = &NodeEntry{ID: "A", SpaceID: "s1", ParentID: "d", Name: "z.txt", Type: NodeTypeFile, Owner: "test-user-id"}
	store.nodeRevs["s1.A"] = 1
	store.children["s1.d"] = ChildMap{"x.txt": "A", "y.txt": "A"}
	opts := gcOpts(false)
	opts.BucketPrefix = fmt.Sprintf("dup-%d", time.Now().UnixNano())
	log := zerolog.Nop()
	gc := newBlobGC(store, newMockBlobStore(), opts, &log)
	labels := map[string]string{"prefix": opts.BucketPrefix, "reason": "duplicate-unmatched"}
	before := getCounterValue(t, "kvfs_gc_children_kept_total", labels)
	res := GCResult{}

	n := gc.reconcileChildren(context.Background(), "s1", &res)

	cm, _, _ := store.GetChildren("s1", "d")
	delta := getCounterValue(t, "kvfs_gc_children_kept_total", labels) - before
	if n != 0 || len(cm) != 2 || res.ChildrenKept != 2 || delta != 2 {
		t.Fatalf("reconciled=%d children=%v kept=%d counter delta=%v, want 0, both names, 2, 2", n, cm, res.ChildrenKept, delta)
	}
}

// --- the move roll-forward ---

// confirmFailStore fails every leader child confirm of any store.
type confirmFailStore struct {
	MetadataStore
	err error
}

func (s *confirmFailStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	return "", false, s.err
}

func setSize(t *testing.T, s MetadataStore, nodeID string, size int64) {
	t.Helper()
	n, rev, err := s.GetNode(mvSpace, nodeID)
	if err != nil {
		t.Fatalf("GetNode %s: %v", nodeID, err)
	}
	n.Size = size
	if err := s.PutNode(n, rev); err != nil {
		t.Fatalf("PutNode %s: %v", nodeID, err)
	}
}

func sizeOf(t *testing.T, s MetadataStore, nodeID string) int64 {
	t.Helper()
	n, _, err := s.GetNode(mvSpace, nodeID)
	if err != nil {
		t.Fatalf("GetNode %s: %v", nodeID, err)
	}
	return n.Size
}

// The retry of a move whose link and revert both failed completes it through
// the client's path and moves the size from the parent that still listed the
// node to the one it names; a sibling keeps the root above the moved size so
// a clamp cannot hide an under-count.
func TestMove_RetryAfterHalfMove_CarriesTheSizeDelta(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	seedOccupant(t, s, "sib", mvRoot, "sib.txt")
	setSize(t, s, mvOldDir, 15)
	setSize(t, s, mvRoot, 18)
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil || node.ParentID != mvNewDir || sizeOf(t, s, mvOldDir) != 15 || sizeOf(t, s, mvNewDir) != 0 || sizeOf(t, s, mvRoot) != 18 {
		t.Fatalf("fixture did not reach the half-moved state: err=%v parent=%q old=%d new=%d root=%d", gerr, node.ParentID, sizeOf(t, s, mvOldDir), sizeOf(t, s, mvNewDir), sizeOf(t, s, mvRoot))
	}

	byPath := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}, Path: "./" + mvOldDir + "/file.txt"}
	if err := testDriverWithStore(t, s, blob).Move(testContext(), byPath, fx.newRef); err != nil {
		t.Fatalf("retried Move: %v", err)
	}
	node, _, gerr = s.GetNode(mvSpace, mvVictim)
	if gerr != nil || !linkedAtLeader(t, s, node) {
		t.Fatalf("the retry did not link the node under its parent: err=%v listings=%v", gerr, listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim))
	}
	if old, nw, root := sizeOf(t, s, mvOldDir), sizeOf(t, s, mvNewDir), sizeOf(t, s, mvRoot); old != 0 || nw != 15 || root != 18 {
		t.Errorf("sizes after the retry: old-dir=%d new-dir=%d root=%d, want 0 15 18", old, nw, root)
	}
}

// A move onto a name the node already carries, while the direct listing
// does not show it, needs the leader's listing to tell a no-op from a
// roll-forward: a failed read is returned and counted, nothing is written.
func TestMove_RetryConfirmFails_ReturnsErrorAndCounts(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "file.txt")
	d := testDriverWithStore(t, &confirmFailStore{MetadataStore: &hiddenNameStore{MetadataStore: store, parentID: "root", name: "file.txt"}, err: errStoreFault}, newMockBlobStore())
	before := getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil)

	err := d.Move(testContext(), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "f1"}},
		&provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./file.txt"})

	if err == nil || !errors.Is(err, errStoreFault) {
		t.Fatalf("Move: %v, want the confirm error", err)
	}
	if d := getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil) - before; d != 1 {
		t.Errorf("kvfs_move_link_confirm_failures_total grew by %v, want 1", d)
	}
	children, _, _ := store.GetChildren("s1", "root")
	node, _, _ := store.GetNode("s1", "f1")
	if children["file.txt"] != "f1" || node.ETag != "old-etag" {
		t.Errorf("a refused move wrote something: children=%v etag=%q", children, node.ETag)
	}
}

// --- the orphan reapers ---

// unlinkedFileOnMock lays out root/d with a live file n under d that no
// children map lists.
func unlinkedFileOnMock(t *testing.T, store *mockMetadataStore) {
	t.Helper()
	store.nodes["s1.root"] = &NodeEntry{ID: "root", SpaceID: "s1", Name: "root", Type: NodeTypeDir, Owner: "test-user-id"}
	store.nodeRevs["s1.root"] = 1
	store.children["s1.root"] = ChildMap{"d": "d"}
	store.childRevs["s1.root"] = 1
	seedDir(t, store, "s1", "d")
	store.nodes["s1.n"] = &NodeEntry{ID: "n", SpaceID: "s1", ParentID: "d", Name: "n.txt", Type: NodeTypeFile, BlobID: "blob-n", Size: 4, Owner: "test-user-id"}
	store.nodeRevs["s1.n"] = 1
}

func liveReaperOpts() *Options {
	o := gcOpts(false)
	o.GCOrphanReaperLive = true
	o.GCOrphanVersionReaperLive = true
	return o
}

func reaperGC(store *mockMetadataStore, opts *Options) *blobGC {
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	return newBlobGC(store, blob, opts, &log)
}

func orphanNodeCount(t *testing.T, gc *blobGC, action string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_gc_orphan_nodes_total", map[string]string{"prefix": gc.opts.BucketPrefix, "action": action})
}

// The first sweep only remembers an unlinked node; the second re-links it
// under its own parent and name, and never deletes it.
func TestOrphanReaper_FirstSweepNeverActs_SecondSweepRelinks(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	gc := reaperGC(store, liveReaperOpts())

	res1 := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res1)
	d1, _, _ := store.GetChildren("s1", "d")
	if res1.OrphanNodesSeen != 1 || res1.OrphanNodesWouldRelink != 0 || res1.OrphanNodesRelinked != 0 || d1["n.txt"] != "" {
		t.Fatalf("first sweep: seen=%d would=%d relinked=%d children=%v, want 1 0 0 and no link", res1.OrphanNodesSeen, res1.OrphanNodesWouldRelink, res1.OrphanNodesRelinked, d1)
	}
	res2 := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res2)
	d2, _, _ := store.GetChildren("s1", "d")
	_, _, nerr := store.GetNode("s1", "n")
	if res2.OrphanNodesRelinked != 1 || d2["n.txt"] != "n" || nerr != nil {
		t.Fatalf("second sweep: relinked=%d children=%v nodeErr=%v, want 1, the link, nil", res2.OrphanNodesRelinked, d2, nerr)
	}
}

// With the reaper in its default dry-run the second sweep only counts what
// it would re-link.
func TestOrphanReaper_DryRunDefault_WouldRelinkOnly(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	opts := gcOpts(false)
	opts.BucketPrefix = fmt.Sprintf("reap-%d", time.Now().UnixNano())
	gc := reaperGC(store, opts)
	labels := map[string]string{"prefix": opts.BucketPrefix, "action": "would_relink"}
	before := getCounterValue(t, "kvfs_gc_orphan_nodes_total", labels)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	_, _, nerr := store.GetNode("s1", "n")
	if res.OrphanNodesWouldRelink != 1 || res.OrphanNodesRelinked != 0 || d["n.txt"] != "" || nerr != nil {
		t.Fatalf("dry-run second sweep: would=%d relinked=%d children=%v nodeErr=%v, want 1 0, no link, the node present", res.OrphanNodesWouldRelink, res.OrphanNodesRelinked, d, nerr)
	}
	if delta := getCounterValue(t, "kvfs_gc_orphan_nodes_total", labels) - before; delta != 1 {
		t.Fatalf("would_relink counter delta = %v, want 1", delta)
	}
}

// Another node holds the name at the leader: the reaper counts name_taken
// and never overwrites the listing.
func TestOrphanReaper_NameTakenNeverOverwrites(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	store.nodes["s1.other"] = &NodeEntry{ID: "other", SpaceID: "s1", ParentID: "d", Name: "n.txt", Type: NodeTypeFile, Owner: "test-user-id"}
	store.nodeRevs["s1.other"] = 1
	store.children["s1.d"] = ChildMap{"n.txt": "other"}
	opts := liveReaperOpts()
	opts.BucketPrefix = fmt.Sprintf("taken-%d", time.Now().UnixNano())
	gc := reaperGC(store, opts)
	labels := map[string]string{"prefix": opts.BucketPrefix, "action": "name_taken"}
	before := getCounterValue(t, "kvfs_gc_orphan_nodes_total", labels)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if d["n.txt"] != "other" || res.OrphanNodesRelinked != 0 {
		t.Fatalf("children=%v relinked=%d, want the occupant kept and nothing re-linked", d, res.OrphanNodesRelinked)
	}
	if delta := getCounterValue(t, "kvfs_gc_orphan_nodes_total", labels) - before; delta != 1 {
		t.Fatalf("name_taken counter delta = %v, want 1", delta)
	}
}

// A node listed anywhere (the half-moved victim listed under its old parent)
// is not a candidate: the kept entry is its path into the tree.
func TestOrphanReaper_ListedElsewhereIsNotACandidate(t *testing.T) {
	store := newMockMetadataStore()
	halfMovedOnMock(store)
	gc := reaperGC(store, liveReaperOpts())

	for i := 0; i < 2; i++ {
		res := GCResult{}
		gc.reconcileOrphanNodes(context.Background(), "s1", &res)
		if res.OrphanNodesSeen != 0 || res.OrphanNodesRelinked != 0 || res.OrphanNodesWouldRelink != 0 {
			t.Fatalf("sweep %d: seen=%d would=%d relinked=%d, want 0 0 0", i+1, res.OrphanNodesSeen, res.OrphanNodesWouldRelink, res.OrphanNodesRelinked)
		}
	}
	nw, _, _ := store.GetChildren("s1", "new-dir")
	if len(nw) != 0 {
		t.Fatalf("new-dir=%v, want untouched", nw)
	}
}

// A fenced sweep reads nothing.
func TestOrphanReaper_FenceStopsBeforeListing(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	rec := &fenceReadRecorder{mockMetadataStore: store}
	log := zerolog.Nop()
	gc := newBlobGC(rec, newMockBlobStore(), liveReaperOpts(), &log)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	gc.reconcileOrphanNodes(ctx, "s1", &GCResult{})
	gc.reconcileOrphanVersions(ctx, "s1", &GCResult{})

	if rec.listNodes != 0 || rec.listTrash != 0 {
		t.Fatalf("listNodes=%d listTrash=%d after a fenced sweep, want 0 0", rec.listNodes, rec.listTrash)
	}
}

// orphanVersionOnMock writes one version entry for a file f1 that has no node.
func orphanVersionOnMock(t *testing.T, store *mockMetadataStore) {
	t.Helper()
	store.nodes["s1.root"] = &NodeEntry{ID: "root", SpaceID: "s1", Name: "root", Type: NodeTypeDir, Owner: "test-user-id"}
	store.nodeRevs["s1.root"] = 1
	store.children["s1.root"] = ChildMap{}
	store.childRevs["s1.root"] = 1
	if err := store.PutVersion(&VersionEntry{Key: "v1", NodeID: "f1", SpaceID: "s1", BlobID: "blob-f1-v1", BlobSize: 2, Size: 2}); err != nil {
		t.Fatalf("PutVersion: %v", err)
	}
}

// trashLeaderGoneStore answers every trash leader read with "absent".
type trashLeaderGoneStore struct {
	*mockMetadataStore
}

func (s *trashLeaderGoneStore) GetTrashAuthoritative(spaceID, key string) (*TrashEntry, bool, error) {
	return nil, false, nil
}

// A gone file's versions are spared while a trash entry naming the file is
// confirmed at the leader.
func TestOrphanVersionReaper_SparesTrashedFileVersion_AfterLeaderConfirm(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	store.trash["s1.t1"] = &TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", Node: NodeEntry{ID: "f1", SpaceID: "s1", Type: NodeTypeFile}}
	gc := reaperGC(store, liveReaperOpts())
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsSpared != 1 || res.OrphanVersionsWouldDelete != 0 || res.OrphanVersionsDeleted != 0 || len(versions) != 1 {
		t.Fatalf("spared=%d would=%d deleted=%d versions=%d, want 1 0 0 1", res.OrphanVersionsSpared, res.OrphanVersionsWouldDelete, res.OrphanVersionsDeleted, len(versions))
	}
}

// The listing alone spares nothing: the leader must confirm the trash entry.
func TestOrphanVersionReaper_SpareNeedsTheLeaderConfirm(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	store.trash["s1.t1"] = &TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", Node: NodeEntry{ID: "f1", SpaceID: "s1", Type: NodeTypeFile}}
	log := zerolog.Nop()
	gc := newBlobGC(&trashLeaderGoneStore{mockMetadataStore: store}, newMockBlobStore(), gcOpts(false), &log)
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	if res.OrphanVersionsSpared != 0 || res.OrphanVersionsWouldDelete != 1 {
		t.Fatalf("spared=%d would=%d, want 0 1", res.OrphanVersionsSpared, res.OrphanVersionsWouldDelete)
	}
}

// In the default dry-run an orphan version is counted and kept.
func TestOrphanVersionReaper_DryRunDefault_DeletesNothing(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	gc := reaperGC(store, gcOpts(false))
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsWouldDelete != 1 || res.OrphanVersionsDeleted != 0 || len(versions) != 1 {
		t.Fatalf("would=%d deleted=%d versions=%d, want 1 0 1", res.OrphanVersionsWouldDelete, res.OrphanVersionsDeleted, len(versions))
	}
}

// Live, the reaper deletes the orphan version entry.
func TestOrphanVersionReaper_Live_DeletesOrphanVersion(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	gc := reaperGC(store, liveReaperOpts())
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsDeleted != 1 || len(versions) != 0 {
		t.Fatalf("deleted=%d versions=%d, want 1 0", res.OrphanVersionsDeleted, len(versions))
	}
}

// A live file's versions are never candidates, live or not.
func TestOrphanVersionReaper_LiveNodeVersionsUntouched(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	store.nodes["s1.f1"] = &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "f.txt", Type: NodeTypeFile, Owner: "test-user-id"}
	store.nodeRevs["s1.f1"] = 1
	store.children["s1.root"] = ChildMap{"f.txt": "f1"}
	gc := reaperGC(store, liveReaperOpts())
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsDeleted+res.OrphanVersionsWouldDelete+res.OrphanVersionsSpared != 0 || len(versions) != 1 {
		t.Fatalf("counts=%d/%d/%d versions=%d, want nothing counted and the version kept", res.OrphanVersionsDeleted, res.OrphanVersionsWouldDelete, res.OrphanVersionsSpared, len(versions))
	}
}

// Every reconciler and reaper series of an instance exists at zero as soon as
// the GC is built: the two kept reasons, the six orphan-node actions and the
// three orphan-version actions.
func TestNewBlobGC_PreinitialisesReconcilerSeries(t *testing.T) {
	prefix := fmt.Sprintf("pre-%d", time.Now().UnixNano())
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	newBlobGC(newMockMetadataStore(), newMockBlobStore(), opts, &log)

	want := map[string][][2]string{
		"kvfs_gc_children_kept_total":   {{"reason", "unlinked-elsewhere"}, {"reason", "duplicate-unmatched"}},
		"kvfs_gc_orphan_nodes_total":    {{"action", "first_seen"}, {"action", "would_relink"}, {"action", "relinked"}, {"action", "name_taken"}, {"action", "in_trash"}, {"action", "blob_missing"}},
		"kvfs_gc_orphan_versions_total": {{"action", "would_delete"}, {"action", "deleted"}, {"action", "spared"}},
	}
	families := gatherKVFSMetrics(t)
	for name, series := range want {
		mf, ok := families[name]
		if !ok {
			t.Fatalf("%s not registered", name)
		}
		for _, lv := range series {
			m := findMetric(mf, map[string]string{"prefix": prefix, lv[0]: lv[1]})
			if m == nil {
				t.Fatalf("%s{prefix=%q, %s=%q} absent after newBlobGC", name, prefix, lv[0], lv[1])
			}
			if v := m.GetCounter().GetValue(); v != 0 {
				t.Fatalf("%s{prefix=%q, %s=%q} = %v at start, want 0", name, prefix, lv[0], lv[1], v)
			}
		}
	}
}

// An unlinked node a trash entry names is a delete that did not finish: the
// reaper leaves it to the purge and counts in_trash on every sweep.
func TestOrphanReaper_NodeInTrash_IsNotRelinked(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	store.trash["s1.n"] = &TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: NodeEntry{ID: "n", SpaceID: "s1", Type: NodeTypeFile}}
	gc := reaperGC(store, liveReaperOpts())
	before := orphanNodeCount(t, gc, "in_trash")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || res.OrphanNodesWouldRelink != 0 || d["n.txt"] != "" {
		t.Fatalf("relinked=%d would=%d children=%v, want 0 0 and no link", res.OrphanNodesRelinked, res.OrphanNodesWouldRelink, d)
	}
	if delta := orphanNodeCount(t, gc, "in_trash") - before; delta != 1 {
		t.Fatalf("in_trash delta = %v, want 1", delta)
	}
}

// The node-id trash key at the leader marks a delete the listing missed.
func TestOrphanReaper_NodeIdTrashKeyAtTheLeader_IsNotRelinked(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	gc := reaperGC(store, liveReaperOpts())
	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	store.trash["s1.n"] = &TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: NodeEntry{ID: "n", SpaceID: "s1", Type: NodeTypeFile}}
	gc.store = &listTrashEmptyStore{mockMetadataStore: store}

	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || d["n.txt"] != "" {
		t.Fatalf("relinked=%d children=%v, want 0 and no link", res.OrphanNodesRelinked, d)
	}
}

// listTrashEmptyStore lists no trash entries; the leader still answers them.
type listTrashEmptyStore struct{ *mockMetadataStore }

func (s *listTrashEmptyStore) ListTrash(spaceID string) ([]*TrashEntry, error) { return nil, nil }

// An unlinked file whose blob is gone is a failed upload's residue: the
// reaper leaves it and counts blob_missing.
func TestOrphanReaper_FileWithoutBlob_IsNotRelinked(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	gc := newBlobGC(store, newMockBlobStore(), liveReaperOpts(), &log)
	before := orphanNodeCount(t, gc, "blob_missing")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || res.OrphanNodesWouldRelink != 0 || d["n.txt"] != "" {
		t.Fatalf("relinked=%d would=%d children=%v, want 0 0 and no link", res.OrphanNodesRelinked, res.OrphanNodesWouldRelink, d)
	}
	if delta := orphanNodeCount(t, gc, "blob_missing") - before; delta != 1 {
		t.Fatalf("blob_missing delta = %v, want 1", delta)
	}
}

// restoreAfterTrashListingStore restores the file right after the reaper's
// trash listing: the node is written, the entry is gone.
type restoreAfterTrashListingStore struct {
	*mockMetadataStore
	once sync.Once
}

func (s *restoreAfterTrashListingStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	entries, err := s.mockMetadataStore.ListTrash(spaceID)
	s.once.Do(func() {
		s.mockMetadataStore.mu.Lock()
		defer s.mockMetadataStore.mu.Unlock()
		s.mockMetadataStore.nodes["s1.f1"] = &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "f1.txt", Type: NodeTypeFile, BlobID: "blob-f1", Owner: "test-user-id"}
		s.mockMetadataStore.nodeRevs["s1.f1"] = 1
	})
	return entries, err
}

// A restore that lands between the reaper's trash listing and its verdict is
// caught by the leader re-read of the node: the versions are spared.
func TestOrphanVersionReaper_RestoreInsideTheWindow_SparesTheVersions(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	log := zerolog.Nop()
	gc := newBlobGC(&restoreAfterTrashListingStore{mockMetadataStore: store}, newMockBlobStore(), liveReaperOpts(), &log)
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsDeleted != 0 || res.OrphanVersionsSpared != 1 || len(versions) != 1 {
		t.Fatalf("deleted=%d spared=%d versions=%d, want 0 1 1: the restored file keeps its history", res.OrphanVersionsDeleted, res.OrphanVersionsSpared, len(versions))
	}
}

// deleteAfterTrashListingStore writes a fresh delete's entry under the node-id
// key right after the reaper's trash listing.
type deleteAfterTrashListingStore struct {
	*mockMetadataStore
	once sync.Once
}

func (s *deleteAfterTrashListingStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	entries, err := s.mockMetadataStore.ListTrash(spaceID)
	s.once.Do(func() {
		_ = s.mockMetadataStore.PutTrash(&TrashEntry{Key: "f1", NodeID: "f1", SpaceID: "s1", Node: NodeEntry{ID: "f1", SpaceID: "s1", Type: NodeTypeFile}})
	})
	return entries, err
}

// A delete whose entry lands after the reaper's trash listing is caught by the
// leader read of the node-id key: the versions are spared.
func TestOrphanVersionReaper_DeleteInsideTheWindow_SparesTheVersions(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	log := zerolog.Nop()
	gc := newBlobGC(&deleteAfterTrashListingStore{mockMetadataStore: store}, newMockBlobStore(), liveReaperOpts(), &log)
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsDeleted != 0 || res.OrphanVersionsSpared != 1 || len(versions) != 1 {
		t.Fatalf("deleted=%d spared=%d versions=%d, want 0 1 1: a trashed file keeps its history", res.OrphanVersionsDeleted, res.OrphanVersionsSpared, len(versions))
	}
}

// A kept half-moved node (named for a target no listing holds, listed by its
// old name) moved to a third target by its path loses the listed name and
// carries its size from the listing parent, not from the parent it named.
func TestMove_HalfMovedNodeToAThirdTarget_RemovesTheListedNameAndMovesTheSize(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	seedOccupant(t, s, "sib", mvRoot, "sib.txt")
	setSize(t, s, mvOldDir, 15)
	setSize(t, s, mvRoot, 18)
	third := NodeEntry{ID: "third", SpaceID: mvSpace, ParentID: mvRoot, Name: "third", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutNode(&third, 0); err != nil {
		t.Fatalf("PutNode third: %v", err)
	}
	if err := s.PutChildren(mvSpace, "third", ChildMap{}, 0); err != nil {
		t.Fatalf("PutChildren third: %v", err)
	}
	linkChild(t, s, mvSpace, mvRoot, "third", "third")
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil || node.ParentID != mvNewDir {
		t.Fatalf("fixture did not reach the half-moved state: err=%v parent=%q", gerr, node.ParentID)
	}

	byPath := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}, Path: "./" + mvOldDir + "/file.txt"}
	toThird := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}, Path: "./third/moved.txt"}
	if err := testDriverWithStore(t, s, blob).Move(testContext(), byPath, toThird); err != nil {
		t.Fatalf("Move to the third target: %v", err)
	}

	l := listings(t, s, []string{mvOldDir, mvNewDir, "third"}, mvVictim)
	old, nw, th, root := sizeOf(t, s, mvOldDir), sizeOf(t, s, mvNewDir), sizeOf(t, s, "third"), sizeOf(t, s, mvRoot)
	t.Logf("listings=%v sizes old=%d new=%d third=%d root=%d", l, old, nw, th, root)
	if len(l) != 1 || l[0] != "third/moved.txt" {
		t.Errorf("listings of the node = %v, want only third/moved.txt", l)
	}
	if old != 0 || nw != 0 || th != 15 || root != 18 {
		t.Errorf("sizes old=%d new=%d third=%d root=%d, want 0 0 15 18", old, nw, th, root)
	}
}

// A roll-forward by an id-only reference links the node but cannot name the
// old listing: the skipped delta is counted.
func TestMove_RollForwardByIdReference_CountsTheSkippedDelta(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	setSize(t, s, mvOldDir, 15)
	setSize(t, s, mvRoot, 15)
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	before := getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)
	byID := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvVictim}}

	if err := testDriverWithStore(t, s, blob).Move(testContext(), byID, fx.newRef); err != nil {
		t.Fatalf("retried Move by id: %v", err)
	}

	node, _, _ := s.GetNode(mvSpace, mvVictim)
	if !linkedAtLeader(t, s, node) {
		t.Fatal("the retry did not link the node under its parent")
	}
	if d := getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil) - before; d != 1 {
		t.Errorf("skipped-delta counter delta = %v, want 1", d)
	}
}

// A legacy-key entry naming the node, absent under the node-id key at the
// leader, is seen through the listing: in_trash, nothing re-linked.
func TestOrphanReaper_LegacyKeyEntryNamesTheNode_IsNotRelinked(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	store.trash["s1.t-legacy"] = &TrashEntry{Key: "t-legacy", NodeID: "n", SpaceID: "s1", Node: NodeEntry{ID: "n", SpaceID: "s1", Type: NodeTypeFile}}
	gc := reaperGC(store, liveReaperOpts())
	before := orphanNodeCount(t, gc, "in_trash")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || d["n.txt"] != "" || orphanNodeCount(t, gc, "in_trash")-before != 1 {
		t.Fatalf("relinked=%d children=%v in_trash delta=%v, want 0, no link, 1", res.OrphanNodesRelinked, d, orphanNodeCount(t, gc, "in_trash")-before)
	}
}

// statErrBlobStore answers every Stat with a transient error.
type statErrBlobStore struct {
	BlobStore
	err error
}

func (b *statErrBlobStore) Stat(context.Context, string) (int64, error) { return 0, b.err }

// A blob stat that fails with a transient error keeps the node for the next
// sweep: counted as an error, never as blob_missing.
func TestOrphanReaper_BlobStatError_KeepsTheNodeForTheNextSweep(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	gc := newBlobGC(store, &statErrBlobStore{BlobStore: newMockBlobStore(), err: errStoreFault}, liveReaperOpts(), &log)
	before := orphanNodeCount(t, gc, "blob_missing")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.Errors != 1 || res.OrphanNodesRelinked != 0 || d["n.txt"] != "" || orphanNodeCount(t, gc, "blob_missing")-before != 0 {
		t.Fatalf("errors=%d relinked=%d children=%v blob_missing delta=%v, want 1, 0, no link, 0", res.Errors, res.OrphanNodesRelinked, d, orphanNodeCount(t, gc, "blob_missing")-before)
	}
	if _, kept := gc.orphanSeen["s1"]["n"]; !kept {
		t.Error("the node left the reaper's memory; the next sweep would start over")
	}
}

// deleteInsideReconfirmStore writes a fresh delete's node-id entry from inside
// the reaper's second leader read of the node: only the node-then-entry
// order of the re-reads sees it.
type deleteInsideReconfirmStore struct {
	*mockMetadataStore
	calls int
}

func (s *deleteInsideReconfirmStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	n, found, err := s.mockMetadataStore.GetNodeAuthoritative(spaceID, nodeID)
	if nodeID == "f1" {
		s.calls++
		if s.calls == 2 {
			_ = s.mockMetadataStore.PutTrash(&TrashEntry{Key: "f1", NodeID: "f1", SpaceID: "s1", Node: NodeEntry{ID: "f1", SpaceID: "s1", Type: NodeTypeFile}})
		}
	}
	return n, found, err
}

// The re-reads run node first, then the node-id entry: a delete whose entry
// lands right after the node re-read is still seen.
func TestOrphanVersionReaper_DeleteInsideTheReconfirm_SparesTheVersions(t *testing.T) {
	store := newMockMetadataStore()
	orphanVersionOnMock(t, store)
	log := zerolog.Nop()
	gc := newBlobGC(&deleteInsideReconfirmStore{mockMetadataStore: store}, newMockBlobStore(), liveReaperOpts(), &log)
	res := GCResult{}

	gc.reconcileOrphanVersions(context.Background(), "s1", &res)

	versions, _ := store.ListVersions("s1", "f1")
	if res.OrphanVersionsDeleted != 0 || res.OrphanVersionsSpared != 1 || len(versions) != 1 {
		t.Fatalf("deleted=%d spared=%d versions=%d, want 0 1 1", res.OrphanVersionsDeleted, res.OrphanVersionsSpared, len(versions))
	}
}

// deleteBeforeLinkStore marks the node trashed from inside the children write
// of the re-link: a delete by id that landed inside the reaper's window.
type deleteBeforeLinkStore struct {
	*mockMetadataStore
	once sync.Once
}

func (s *deleteBeforeLinkStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	err := s.mockMetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" {
		s.once.Do(func() {
			s.mockMetadataStore.mu.Lock()
			defer s.mockMetadataStore.mu.Unlock()
			s.mockMetadataStore.nodes["s1.n"].Trashed = true
			s.mockMetadataStore.trash["s1.n"] = &TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: *s.mockMetadataStore.nodes["s1.n"]}
		})
	}
	return err
}

// A delete that lands between the reaper's trash reads and its link is seen
// by the re-read after the link: the link is taken back, in_trash counted.
func TestOrphanReaper_DeleteInsideTheLinkWindow_LinkTakenBack(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	gc := newBlobGC(&deleteBeforeLinkStore{mockMetadataStore: store}, blob, liveReaperOpts(), &log)
	before := orphanNodeCount(t, gc, "in_trash")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || d["n.txt"] != "" || orphanNodeCount(t, gc, "in_trash")-before != 1 {
		t.Fatalf("relinked=%d children=%v in_trash delta=%v, want 0, no link, 1: the deleted node stayed linked", res.OrphanNodesRelinked, d, orphanNodeCount(t, gc, "in_trash")-before)
	}
}

// A half-move whose target name differs from the origin's, retried by path:
// the origin name the listing holds is removed, not the name the node carries.
func TestMove_HalfMovedNodeUnderAnotherName_RetryRemovesTheListedName(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	setSize(t, s, mvOldDir, 15)
	setSize(t, s, mvRoot, 15)
	renamed := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvNewDir}, Path: "./renamed.txt"}
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, renamed); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	node, _, _ := s.GetNode(mvSpace, mvVictim)
	if node.Name != "renamed.txt" {
		t.Fatalf("fixture: node name %q, want renamed.txt", node.Name)
	}

	byPath := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}, Path: "./" + mvOldDir + "/file.txt"}
	if err := testDriverWithStore(t, s, blob).Move(testContext(), byPath, renamed); err != nil {
		t.Fatalf("retried Move: %v", err)
	}

	l := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if len(l) != 1 || l[0] != mvNewDir+"/renamed.txt" || sizeOf(t, s, mvOldDir) != 0 || sizeOf(t, s, mvNewDir) != 15 {
		t.Errorf("listings=%v old=%d new=%d, want only the new name, 0 and 15", l, sizeOf(t, s, mvOldDir), sizeOf(t, s, mvNewDir))
	}
}

// hiddenNameStore hides one name from the direct listing of one parent.
type hiddenNameStore struct {
	MetadataStore
	parentID, name string
}

func (s *hiddenNameStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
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

// A direct listing that trails the link is corrected by the leader: the move
// runs from the node's own parent.
func TestMove_DirectListingTrails_LeaderNamesTheOrigin(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "file.txt")
	seedDir(t, store, "s1", "dst")
	linkChild(t, store, "s1", "root", "dst", "dst")
	d := testDriverWithStore(t, &hiddenNameStore{MetadataStore: store, parentID: "root", name: "file.txt"}, newMockBlobStore())
	before := getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "dst"}, Path: "./moved.txt"})

	rootCh, _, _ := store.GetChildren("s1", "root")
	dstCh, _, _ := store.GetChildren("s1", "dst")
	if err != nil || rootCh["file.txt"] != "" || dstCh["moved.txt"] != "f1" || getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before != 0 {
		t.Fatalf("err=%v rootLists=%v dstLists=%v skipped delta=%v; want the move completed from root and no skip", err, rootCh["file.txt"] != "", dstCh["moved.txt"] == "f1", getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before)
	}
}

// An origin confirm that fails refuses the move and counts it; nothing is
// written.
func TestMove_OriginConfirmFails_RefusesAndCounts(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "file.txt")
	seedDir(t, store, "s1", "dst")
	linkChild(t, store, "s1", "root", "dst", "dst")
	d := testDriverWithStore(t, &confirmFailStore{MetadataStore: &hiddenNameStore{MetadataStore: store, parentID: "root", name: "file.txt"}, err: errStoreFault}, newMockBlobStore())
	before := getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil)

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "dst"}, Path: "./moved.txt"})

	node, _, _ := store.GetNode("s1", "f1")
	dstCh, _, _ := store.GetChildren("s1", "dst")
	if err == nil || !strings.Contains(err.Error(), "origin confirm failed") || node.ParentID != "root" || dstCh["moved.txt"] != "" || getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil)-before != 1 {
		t.Fatalf("err=%v parent=%q dstLists=%v counter delta=%v; want the refusal, nothing written, 1", err, node.ParentID, dstCh["moved.txt"] != "", getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil)-before)
	}
}

// A same-parent rename retried by id after a half-done rename takes the
// listed name as the origin: one name in the folder, no skipped delta.
func TestMove_SameParentRenameRollForwardById_OneNameNoSkip(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "a.txt")
	store.mu.Lock()
	store.nodes["s1.f1"].Name = "b.txt" // the rename's node write landed, its link did not
	store.mu.Unlock()
	d := testDriverWithStore(t, store, newMockBlobStore())
	before := getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./b.txt"})

	rootCh, _, _ := store.GetChildren("s1", "root")
	if err != nil || rootCh["a.txt"] != "" || rootCh["b.txt"] != "f1" || getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before != 0 {
		t.Fatalf("err=%v a.txt=%q b.txt=%q skipped delta=%v; want one name and no skip", err, rootCh["a.txt"], rootCh["b.txt"], getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before)
	}
}

// A half-moved node moved by id to a third target: the origin the leader does
// not list moves no size, the skip is counted.
func TestMove_HalfMovedNodeByIdToAThirdTarget_SkipsAndCountsTheDelta(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	setSize(t, s, mvOldDir, 15)
	setSize(t, s, mvRoot, 15)
	third := NodeEntry{ID: "third", SpaceID: mvSpace, ParentID: mvRoot, Name: "third", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutNode(&third, 0); err != nil {
		t.Fatalf("PutNode third: %v", err)
	}
	if err := s.PutChildren(mvSpace, "third", ChildMap{}, 0); err != nil {
		t.Fatalf("PutChildren third: %v", err)
	}
	linkChild(t, s, mvSpace, mvRoot, "third", "third")
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	before := getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)
	byID := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvVictim}}
	toThird := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}, Path: "./third/moved.txt"}

	if err := testDriverWithStore(t, s, blob).Move(testContext(), byID, toThird); err != nil {
		t.Fatalf("Move by id: %v", err)
	}

	old, nw, th, root := sizeOf(t, s, mvOldDir), sizeOf(t, s, mvNewDir), sizeOf(t, s, "third"), sizeOf(t, s, mvRoot)
	if old != 15 || nw != 0 || th != 0 || root != 15 || getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before != 1 {
		t.Errorf("sizes old=%d new=%d third=%d root=%d skipped delta=%v; want 15 0 0 15 and 1 (nothing moved, the skip counted)", old, nw, th, root, getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before)
	}
}

// --- the take-back, the scanned origin, the diverged record ---

// childrenPutCounter counts the children writes the reaper makes.
type childrenPutCounter struct {
	MetadataStore
	puts int
}

func (s *childrenPutCounter) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	s.puts++
	return s.MetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
}

// A node in the trash is never written to its parent's map: the trash read
// precedes the link, so no write-then-take-back happens either.
func TestOrphanReaper_NodeInTrash_WritesNoLink(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	store.trash["s1.n"] = &TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: NodeEntry{ID: "n", SpaceID: "s1", Type: NodeTypeFile}}
	counting := &childrenPutCounter{MetadataStore: store}
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	gc := newBlobGC(counting, blob, liveReaperOpts(), &log)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})

	if counting.puts != 0 {
		t.Fatalf("children writes = %d, want 0: a node in the trash is not linked and taken back", counting.puts)
	}
}

// unlinkedFileOnStore seeds root/d and an unlinked file n (parent d) on any store.
func unlinkedFileOnStore(t *testing.T, s MetadataStore) {
	t.Helper()
	for _, n := range []*NodeEntry{
		{ID: "root", SpaceID: "s1", Name: "root", Type: NodeTypeDir, Owner: "test-user-id"},
		{ID: "d", SpaceID: "s1", ParentID: "root", Name: "d", Type: NodeTypeDir, Owner: "test-user-id"},
		{ID: "n", SpaceID: "s1", ParentID: "d", Name: "n.txt", Type: NodeTypeFile, BlobID: "blob-n", Size: 4, Owner: "test-user-id"},
	} {
		if err := s.PutNode(n, 0); err != nil {
			t.Fatalf("PutNode %s: %v", n.ID, err)
		}
	}
	if err := s.PutChildren("s1", "root", ChildMap{"d": "d"}, 0); err != nil {
		t.Fatalf("PutChildren root: %v", err)
	}
	if err := s.PutChildren("s1", "d", ChildMap{}, 0); err != nil {
		t.Fatalf("PutChildren d: %v", err)
	}
}

// deleteAfterLinkStore runs a delete of the node and an unrelated children
// write from inside the reaper's link write.
type deleteAfterLinkStore struct {
	MetadataStore
	once sync.Once
}

func (s *deleteAfterLinkStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	err := s.MetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" {
		s.once.Do(func() {
			_ = s.MetadataStore.PutTrash(&TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: NodeEntry{ID: "n", SpaceID: "s1", Type: NodeTypeFile}})
			_ = s.MetadataStore.PutChildren(spaceID, "other", ChildMap{"x": "y"}, 0)
		})
	}
	return err
}

// On the real store, with an unrelated children write between the link and
// the take-back (the bucket's sequence moves on), the take-back still lands:
// it writes at the revision it reads.
func TestOrphanReaper_DeleteInsideTheLinkWindow_TakenBackOnTheRealStore(t *testing.T) {
	s := newTestKVStore(t)
	unlinkedFileOnStore(t, s)
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	log := zerolog.Nop()
	gc := newBlobGC(&deleteAfterLinkStore{MetadataStore: s}, blob, liveReaperOpts(), &log)
	before := orphanNodeCount(t, gc, "in_trash")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := s.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || res.Errors != 0 || d["n.txt"] != "" || orphanNodeCount(t, gc, "in_trash")-before != 1 {
		t.Fatalf("relinked=%d errors=%d children=%v in_trash delta=%v, want 0 0, no link, 1", res.OrphanNodesRelinked, res.Errors, d, orphanNodeCount(t, gc, "in_trash")-before)
	}
}

// entryOnlyBeforeLinkStore writes the node-id entry (the node unmarked, as
// for a file) from inside the reaper's link write.
type entryOnlyBeforeLinkStore struct {
	*mockMetadataStore
	once sync.Once
}

func (s *entryOnlyBeforeLinkStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	err := s.mockMetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" {
		s.once.Do(func() {
			_ = s.mockMetadataStore.PutTrash(&TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: NodeEntry{ID: "n", SpaceID: "s1", Type: NodeTypeFile}})
		})
	}
	return err
}

// The entry alone, the node unmarked, is a delete in flight: the link is
// taken back.
func TestOrphanReaper_EntryOnlyInsideTheLinkWindow_LinkTakenBack(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	gc := newBlobGC(&entryOnlyBeforeLinkStore{mockMetadataStore: store}, blob, liveReaperOpts(), &log)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.OrphanNodesRelinked != 0 || d["n.txt"] != "" {
		t.Fatalf("relinked=%d children=%v, want 0 and no link", res.OrphanNodesRelinked, d)
	}
}

// rereadFailStore fails the trash leader read that follows the link (the
// second read of the node-id key).
type rereadFailStore struct {
	*mockMetadataStore
	calls int
}

func (s *rereadFailStore) GetTrashAuthoritative(spaceID, key string) (*TrashEntry, bool, error) {
	if key == "n" {
		s.calls++
		if s.calls == 2 {
			return nil, false, errStoreFault
		}
	}
	return s.mockMetadataStore.GetTrashAuthoritative(spaceID, key)
}

// A re-read the leader could not answer takes the link back too and keeps
// the node for the next sweep.
func TestOrphanReaper_RereadFails_LinkTakenBackAndRetried(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	gc := newBlobGC(&rereadFailStore{mockMetadataStore: store}, blob, liveReaperOpts(), &log)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	_, kept := gc.orphanSeen["s1"]["n"]
	if res.OrphanNodesRelinked != 0 || res.Errors != 1 || d["n.txt"] != "" || !kept {
		t.Fatalf("relinked=%d errors=%d children=%v kept=%v, want 0 1, no link, true", res.OrphanNodesRelinked, res.Errors, d, kept)
	}
}

// staleMapStore answers the direct listing of one parent with an outdated map.
type staleMapStore struct {
	MetadataStore
	parentID string
	stale    ChildMap
	served   bool
}

func (s *staleMapStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	ch, rev, err := s.MetadataStore.GetChildren(spaceID, parentID)
	if err == nil && parentID == s.parentID && !s.served {
		s.served = true
		cp := ChildMap{}
		for k, v := range s.stale {
			cp[k] = v
		}
		return cp, rev, nil
	}
	return ch, rev, err
}

// A direct listing that still shows an old name is not the origin: the
// scanned name is confirmed at the leader, which names the current one, so
// a rename back to the old name is written, not acknowledged as a no-op.
func TestMove_StaleDirectListingOldName_RenameBackIsWritten(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "x.txt")
	d := testDriverWithStore(t, &staleMapStore{MetadataStore: store, parentID: "root", stale: ChildMap{"a.txt": "f1"}}, newMockBlobStore())

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./a.txt"})

	rootCh, _, _ := store.GetChildren("s1", "root")
	node, _, _ := store.GetNode("s1", "f1")
	if err != nil || rootCh["a.txt"] != "f1" || rootCh["x.txt"] != "" || node.Name != "a.txt" {
		t.Fatalf("err=%v map=%v node.Name=%q; want the rename written at the leader", err, rootCh, node.Name)
	}
}

// A node record that names a target the listing already holds under its
// own name is mended by a move onto that name: one name, the record aligned.
func TestMove_DivergedRecordOntoTheListedName_IsMended(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "a.txt")
	store.mu.Lock()
	store.nodes["s1.f1"].Name = "b.txt"
	store.mu.Unlock()
	d := testDriverWithStore(t, store, newMockBlobStore())

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./a.txt"})

	rootCh, _, _ := store.GetChildren("s1", "root")
	node, _, _ := store.GetNode("s1", "f1")
	if err != nil || len(rootCh) != 1 || rootCh["a.txt"] != "f1" || node.Name != "a.txt" {
		t.Fatalf("err=%v map=%v node.Name=%q; want one name and the record mended", err, rootCh, node.Name)
	}
}

// A self path on the reference is an id-only reference: the roll-forward
// links the node instead of answering a no-op.
func TestMove_SelfPathReference_IsIdOnly(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	selfRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvVictim}, Path: "./"}

	if err := testDriverWithStore(t, s, blob).Move(testContext(), selfRef, fx.newRef); err != nil {
		t.Fatalf("Move by a self path: %v", err)
	}

	node, _, _ := s.GetNode(mvSpace, mvVictim)
	if !linkedAtLeader(t, s, node) {
		t.Fatal("the roll-forward did not link the node: the self path was taken as a listed origin")
	}
}

// A self path on a move to a third target is an id-only reference: the
// origin falls back unlisted, no size moves and the skip is counted.
func TestMove_SelfPathReferenceToAThirdTarget_SkipsTheDelta(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	setSize(t, s, mvOldDir, 15)
	setSize(t, s, mvRoot, 15)
	third := NodeEntry{ID: "third", SpaceID: mvSpace, ParentID: mvRoot, Name: "third", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutNode(&third, 0); err != nil {
		t.Fatalf("PutNode third: %v", err)
	}
	if err := s.PutChildren(mvSpace, "third", ChildMap{}, 0); err != nil {
		t.Fatalf("PutChildren third: %v", err)
	}
	linkChild(t, s, mvSpace, mvRoot, "third", "third")
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	before := getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)
	selfRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvVictim}, Path: "./"}
	toThird := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}, Path: "./third/moved.txt"}

	if err := testDriverWithStore(t, s, blob).Move(testContext(), selfRef, toThird); err != nil {
		t.Fatalf("Move by a self path: %v", err)
	}

	if th, nw := sizeOf(t, s, "third"), sizeOf(t, s, mvNewDir); th != 0 || nw != 0 || getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before != 1 {
		t.Errorf("third=%d new=%d skipped delta=%v; want 0 0 1 (an id-only reference moves no size)", th, nw, getCounterValue(t, "kvfs_move_size_delta_skipped_total", nil)-before)
	}
}

// trailingTakeBackStore deletes the node from inside the reaper's link write
// and answers the take-back's first direct read with the pre-link map.
type trailingTakeBackStore struct {
	*mockMetadataStore
	once     sync.Once
	linked   bool
	trailing int
}

func (s *trailingTakeBackStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	err := s.mockMetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" {
		s.once.Do(func() {
			s.linked = true
			s.mockMetadataStore.mu.Lock()
			defer s.mockMetadataStore.mu.Unlock()
			s.mockMetadataStore.nodes["s1.n"].Trashed = true
			s.mockMetadataStore.trash["s1.n"] = &TrashEntry{Key: "n", NodeID: "n", SpaceID: "s1", Node: *s.mockMetadataStore.nodes["s1.n"]}
		})
	}
	return err
}

func (s *trailingTakeBackStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	ch, rev, err := s.mockMetadataStore.GetChildren(spaceID, parentID)
	if err == nil && parentID == "d" && s.linked && s.trailing == 0 {
		s.trailing++
		cp := ChildMap{}
		for k, v := range ch {
			if k != "n.txt" {
				cp[k] = v
			}
		}
		return cp, rev, nil
	}
	return ch, rev, err
}

// A take-back whose first direct read trails the link asks the leader and
// retries: the link is still taken back.
func TestOrphanReaper_TakeBackDirectReadTrails_LeaderDecides(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	wrapped := &trailingTakeBackStore{mockMetadataStore: store}
	gc := newBlobGC(wrapped, blob, liveReaperOpts(), &log)
	before := orphanNodeCount(t, gc, "in_trash")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	d, _, _ := store.GetChildren("s1", "d")
	if res.Errors != 0 || d["n.txt"] != "" || wrapped.trailing != 1 || orphanNodeCount(t, gc, "in_trash")-before != 1 {
		t.Fatalf("errors=%d children=%v trailing reads=%d in_trash delta=%v, want 0, no link, 1, 1", res.Errors, d, wrapped.trailing, orphanNodeCount(t, gc, "in_trash")-before)
	}
}

// takeBackFailStore deletes the node from inside the reaper's link write and
// fails the take-back write.
type takeBackFailStore struct {
	*mockMetadataStore
	puts int
}

func (s *takeBackFailStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	if parentID == "d" {
		s.puts++
		if s.puts == 2 {
			return errStoreFault
		}
	}
	err := s.mockMetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" && s.puts == 1 {
		s.mockMetadataStore.mu.Lock()
		defer s.mockMetadataStore.mu.Unlock()
		s.mockMetadataStore.nodes["s1.n"].Trashed = true
	}
	return err
}

// A take-back write that fails is counted; the node leaves the reaper's
// memory, the link stays for the trash paths to judge.
func TestOrphanReaper_TakeBackWriteFails_Counted(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	gc := newBlobGC(&takeBackFailStore{mockMetadataStore: store}, blob, liveReaperOpts(), &log)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	_, kept := gc.orphanSeen["s1"]["n"]
	if res.Errors != 1 || res.OrphanNodesRelinked != 0 || kept {
		t.Fatalf("errors=%d relinked=%d kept=%v, want 1 0 false", res.Errors, res.OrphanNodesRelinked, kept)
	}
}

// --- the same-target write path, the take-back's two ends ---

// flipConfirmStore answers the first leader confirm of a name from the map and
// denies the second: the leader stopped listing the name between the origin
// read and the target confirm.
type flipConfirmStore struct {
	MetadataStore
	parentID, name string
	calls          int
}

func (s *flipConfirmStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	if parentID == s.parentID && name == s.name {
		s.calls++
		if s.calls >= 2 {
			return "", false, nil
		}
	}
	return s.MetadataStore.ConfirmChildAuthoritative(spaceID, parentID, name)
}

// A same-target move whose target the leader stopped listing and whose record
// names something else writes the record with the link instead of linking only.
func TestMove_SameTargetUnlistedAtTheLeader_RecordElsewhere_WritesTheRecord(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "a.txt")
	store.mu.Lock()
	store.nodes["s1.f1"].Name = "b.txt"
	store.mu.Unlock()
	d := testDriverWithStore(t, &flipConfirmStore{MetadataStore: store, parentID: "root", name: "a.txt"}, newMockBlobStore())

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./a.txt"})

	rootCh, _, _ := store.GetChildren("s1", "root")
	node, _, _ := store.GetNode("s1", "f1")
	if err != nil || rootCh["a.txt"] != "f1" || node.Name != "a.txt" {
		t.Fatalf("err=%v map=%v node.Name=%q; want the record written to the target and the link in place", err, rootCh, node.Name)
	}
}

// The same-target write path reverts a failed link to what the record held,
// not to the name the origin and the target share.
func TestMove_SameTargetWritePath_FailedLinkRevertsToThePriorRecord(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "a.txt")
	store.mu.Lock()
	store.nodes["s1.f1"].Name = "b.txt"
	store.mu.Unlock()
	d := testDriverWithStore(t, &flipConfirmStore{MetadataStore: store, parentID: "root", name: "a.txt"}, newMockBlobStore())
	d.moveLinkFailHook = func() error { return errStoreFault }

	err := d.Move(testContext(), nodeRefS1("f1"), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./a.txt"})

	node, _, _ := store.GetNode("s1", "f1")
	if err == nil || node.ParentID != "root" || node.Name != "b.txt" {
		t.Fatalf("err=%v node=(%s,%s); want the link failure returned and the record back at root/b.txt", err, node.ParentID, node.Name)
	}
}

// leaderUnlinkedTakeBackStore: after the reaper's link the direct read of the
// parent lacks the name and so does the leader (another actor took it back).
type leaderUnlinkedTakeBackStore struct {
	*mockMetadataStore
	once   sync.Once
	linked bool
	puts   int
}

func (s *leaderUnlinkedTakeBackStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	if parentID == "d" {
		s.puts++
	}
	err := s.mockMetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" {
		s.once.Do(func() {
			s.linked = true
			s.mockMetadataStore.mu.Lock()
			defer s.mockMetadataStore.mu.Unlock()
			s.mockMetadataStore.nodes["s1.n"].Trashed = true
		})
	}
	return err
}

func (s *leaderUnlinkedTakeBackStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	ch, rev, err := s.mockMetadataStore.GetChildren(spaceID, parentID)
	if err == nil && parentID == "d" && s.linked {
		delete(ch, "n.txt")
	}
	return ch, rev, err
}

func (s *leaderUnlinkedTakeBackStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	if s.linked && parentID == "d" && name == "n.txt" {
		return "", false, nil
	}
	return s.mockMetadataStore.ConfirmChildAuthoritative(spaceID, parentID, name)
}

// A take-back whose direct read lacks the name asks the leader; the leader not
// listing the node ends it without a write.
func TestOrphanReaper_TakeBackLeaderDoesNotList_EndsWithoutAWrite(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	wrapped := &leaderUnlinkedTakeBackStore{mockMetadataStore: store}
	gc := newBlobGC(wrapped, blob, liveReaperOpts(), &log)
	before := orphanNodeCount(t, gc, "in_trash")

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	if res.Errors != 0 || wrapped.puts != 1 || orphanNodeCount(t, gc, "in_trash")-before != 1 {
		t.Fatalf("errors=%d children writes=%d in_trash delta=%v, want 0, 1 (the link only), 1", res.Errors, wrapped.puts, orphanNodeCount(t, gc, "in_trash")-before)
	}
}

// trailingForeverStore: after the reaper's link every direct read of the
// parent lacks the name while the leader keeps listing it.
type trailingForeverStore struct {
	*mockMetadataStore
	once     sync.Once
	linked   bool
	trailing int
}

func (s *trailingForeverStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	err := s.mockMetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	if err == nil && parentID == "d" {
		s.once.Do(func() {
			s.linked = true
			s.mockMetadataStore.mu.Lock()
			defer s.mockMetadataStore.mu.Unlock()
			s.mockMetadataStore.nodes["s1.n"].Trashed = true
		})
	}
	return err
}

func (s *trailingForeverStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	ch, rev, err := s.mockMetadataStore.GetChildren(spaceID, parentID)
	if err == nil && parentID == "d" && s.linked {
		s.trailing++
		delete(ch, "n.txt")
	}
	return ch, rev, err
}

// A take-back whose direct reads trail the link through every round is
// counted as an error and the node leaves the reaper's memory; the link stays
// for the trash paths to judge.
func TestOrphanReaper_TakeBackTrailsEveryRound_CountedAndDropped(t *testing.T) {
	store := newMockMetadataStore()
	unlinkedFileOnMock(t, store)
	log := zerolog.Nop()
	blob := newMockBlobStore()
	blob.blobs[BlobKey("s1", "blob-n")] = []byte("data")
	wrapped := &trailingForeverStore{mockMetadataStore: store}
	gc := newBlobGC(wrapped, blob, liveReaperOpts(), &log)

	gc.reconcileOrphanNodes(context.Background(), "s1", &GCResult{})
	res := GCResult{}
	gc.reconcileOrphanNodes(context.Background(), "s1", &res)

	_, kept := gc.orphanSeen["s1"]["n"]
	d, _, _ := store.GetChildren("s1", "d")
	if res.Errors != 1 || wrapped.trailing != 5 || kept || d["n.txt"] != "n" {
		t.Fatalf("errors=%d trailing reads=%d kept=%v link=%q, want 1, 5, false, n", res.Errors, wrapped.trailing, kept, d["n.txt"])
	}
}

// A move onto the name the node carries and the direct listing shows needs the leader to tell a
// no-op from a write: a failed confirm there is returned and counted, nothing is written.
func TestMove_SameTargetConfirmFails_ReturnsErrorAndCounts(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "file.txt")
	d := testDriverWithStore(t, &confirmFailStore{MetadataStore: store, err: errStoreFault}, newMockBlobStore())
	before := getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil)

	err := d.Move(testContext(), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "f1"}},
		&provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./file.txt"})

	if err == nil || !errors.Is(err, errStoreFault) {
		t.Fatalf("Move: %v, want the confirm error", err)
	}
	if d := getCounterValue(t, "kvfs_move_link_confirm_failures_total", nil) - before; d != 1 {
		t.Errorf("kvfs_move_link_confirm_failures_total grew by %v, want 1", d)
	}
	children, _, _ := store.GetChildren("s1", "root")
	node, _, _ := store.GetNode("s1", "f1")
	if children["file.txt"] != "f1" || node.Name != "file.txt" {
		t.Errorf("map=%v node.Name=%q; want the listing and the record untouched", children, node.Name)
	}
}
