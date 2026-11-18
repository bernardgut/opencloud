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

// Pins of the trash hazards: one entry per node, the sweep's dedupe of
// same-node entries, the idempotent file restore, the purge-side leader
// predicate with its re-arm and skip counter, and the per-child parent
// guard. Fixtures: zz_gg6_p284_test.go; counters are read by name.

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/rs/zerolog"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

// --- wrappers ---

// claimHookStore runs hook once after a successful claim: the window between
// the claim and the leader read.
type claimHookStore struct {
	MetadataStore
	once sync.Once
	hook func()
}

func (s *claimHookStore) ClaimTrash(spaceID, key string) (*TrashEntry, error) {
	item, err := s.MetadataStore.ClaimTrash(spaceID, key)
	if err == nil {
		s.once.Do(s.hook)
	}
	return item, err
}

// confirmHookStore runs hook once after the leader confirmed a link: the
// window between the predicate's verdict and the re-arm.
type confirmHookStore struct {
	MetadataStore
	once sync.Once
	hook func()
}

func (s *confirmHookStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	id, ok, err := s.MetadataStore.ConfirmChildAuthoritative(spaceID, parentID, name)
	if err == nil && ok {
		s.once.Do(s.hook)
	}
	return id, ok, err
}

// leaderReadErrStore fails every authoritative node read of any store.
type leaderReadErrStore struct {
	MetadataStore
	err error
}

func (s *leaderReadErrStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	return nil, false, s.err
}

// --- fixtures and probes ---

const (
	reasonYoung           = "live-linked-young"
	reasonStale           = "live-linked-stale"
	reasonLeader          = "leader-error"
	reasonReparented      = "child-reparented"
	reasonRetrashed       = "re-trashed"
	reasonRestoreInFlight = "restore-in-flight"
)

func skipCount(t *testing.T, reason string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_trash_purge_skipped_total", map[string]string{"reason": reason})
}

func skipCountTotal(t *testing.T) float64 {
	t.Helper()
	var sum float64
	for _, r := range []string{reasonYoung, reasonStale, reasonLeader, reasonReparented, reasonRetrashed, reasonRestoreInFlight} {
		sum += skipCount(t, r)
	}
	return sum
}

func dedupedCount(t *testing.T) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_gc_trash_deduped_total", nil)
}

func captureTrashLog(t *testing.T, d *kvfsDriver) *bytes.Buffer {
	t.Helper()
	prev := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	t.Cleanup(func() { zerolog.SetGlobalLevel(prev) })
	buf := &bytes.Buffer{}
	lg := zerolog.New(buf)
	d.log = &lg
	return buf
}

func trashKeys(t *testing.T, s MetadataStore) []string {
	t.Helper()
	entries, err := s.ListTrash("s1")
	if err != nil {
		t.Fatalf("ListTrash: %v", err)
	}
	keys := make([]string, 0, len(entries))
	for _, e := range entries {
		keys = append(keys, e.Key)
	}
	sort.Strings(keys)
	return keys
}

func rootSizeOn(t *testing.T, s MetadataStore) int64 {
	t.Helper()
	root, _, err := s.GetNode("s1", "root")
	if err != nil {
		t.Fatalf("GetNode root: %v", err)
	}
	return root.Size
}

// putFileTrashEntry writes an entry for file f1 (node absent) under key with
// the given blob id and deletion time.
func putFileTrashEntry(t *testing.T, s MetadataStore, key, blobID string, deletionTime int64) {
	t.Helper()
	node := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: blobID, BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutTrash(&TrashEntry{Key: key, NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", DeletionTime: deletionTime, Node: node}); err != nil {
		t.Fatalf("PutTrash %s: %v", key, err)
	}
}

// halfRestoredFileOnStore leaves f1 the way a restore whose final entry delete
// failed does: linked under root, live, still listed under t1.
func halfRestoredFileOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore, deletionTime int64) (spaceRef *provider.Reference, blobKey string) {
	t.Helper()
	spaceRef, blobKey = liveFileOnStore(t, s, blob)
	node, _, err := s.GetNode("s1", "f1")
	if err != nil {
		t.Fatalf("GetNode f1: %v", err)
	}
	if err := s.PutTrash(&TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", DeletionTime: deletionTime, Node: *node}); err != nil {
		t.Fatalf("PutTrash t1: %v", err)
	}
	return spaceRef, blobKey
}

// cleanlyTrashedSecondFile adds f2: node gone, entry t2 listed, blob present.
func cleanlyTrashedSecondFile(t *testing.T, s MetadataStore, blob *mockBlobStore) (blobKey string) {
	t.Helper()
	node := NodeEntry{ID: "f2", SpaceID: "s1", ParentID: "root", Name: "b.txt", Type: NodeTypeFile, BlobID: "blob-f2", BlobSize: 7, Size: 7, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutTrash(&TrashEntry{Key: "t2", NodeID: "f2", SpaceID: "s1", OriginalPath: "/b.txt", DeletionTime: time.Now().Unix(), Node: node}); err != nil {
		t.Fatalf("PutTrash t2: %v", err)
	}
	blobKey = BlobKey("s1", "blob-f2")
	putBlob(blob, blobKey, "second!")
	return blobKey
}

// sweepOnce runs one sweep and fails the test if the lease was not acquired.
func sweepOnce(t *testing.T, s MetadataStore, blob *mockBlobStore) GCResult {
	t.Helper()
	res := runSweep(t, s, blob)
	if res.Duration == 0 {
		t.Fatalf("the sweep did not run (gc-sweep lease not acquired)")
	}
	return res
}

// --- one entry per node ---

// Deleting a node again after a delete that failed at the unlink overwrites
// the first entry: the trash key is the node id.
func TestDelete_TwiceOnOneNode_LeavesOneEntryUnderTheNodeIDKey(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	_, blobKey := liveFileOnStore(t, s, blob)
	s.children = &failingKV{KeyValue: s.children, updateFails: 1, err: errors.New("nats: timeout")}
	d := testDriverWithStore(t, s, blob)
	first := d.Delete(testContext(), nodeRefS1("f1"))
	second := d.Delete(testContext(), nodeRefS1("f1"))
	if first == nil || second != nil {
		t.Fatalf("fixture did not reach a half-done delete followed by a complete one: first=%v second=%v", first, second)
	}
	keys := trashKeys(t, s)
	_, _, nerr := s.GetNode("s1", "f1")
	t.Logf("trash keys=%v nodeLive=%v blob=%v", keys, nerr == nil, hasBlob(blob, blobKey))
	if len(keys) != 1 || keys[0] != "f1" {
		t.Errorf("trash keys = %v, want exactly [f1]", keys)
	}
	if nerr == nil || !hasBlob(blob, blobKey) {
		t.Errorf("node live=%v blob kept=%v, want gone and kept", nerr == nil, hasBlob(blob, blobKey))
	}
}

// --- the sweep's dedupe of legacy pairs ---

// Two entries under random keys for one gone file sharing one blob: the sweep
// keeps the newest deletion and counts the other.
func TestReconcileTrash_DedupesLegacyPairSharingNodeAndBlob(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	seedSpaceOnStore(t, s, "s1", "root")
	blobKey := BlobKey("s1", "blob-f1")
	putBlob(blob, blobKey, "trashed content")
	putFileTrashEntry(t, s, "t-old", "blob-f1", 1000)
	putFileTrashEntry(t, s, "t-new", "blob-f1", 2000)
	before := dedupedCount(t)
	res := sweepOnce(t, s, blob)
	keys := trashKeys(t, s)
	t.Logf("keys=%v deduped=%v errors=%d blob=%v", keys, dedupedCount(t)-before, res.Errors, hasBlob(blob, blobKey))
	if len(keys) != 1 || keys[0] != "t-new" {
		t.Errorf("trash keys = %v, want exactly [t-new] (the newest deletion survives)", keys)
	}
	if got := dedupedCount(t) - before; got != 1 {
		t.Errorf("kvfs_gc_trash_deduped_total grew by %v, want 1", got)
	}
	if !hasBlob(blob, blobKey) {
		t.Error("the surviving entry's blob was destroyed")
	}
}

// Same deletion second: the node-id key survives, else the smallest key.
func TestReconcileTrash_DedupeTieBreak_PrefersNodeIDKeyThenSmallestKey(t *testing.T) {
	cases := []struct {
		name string
		keys []string
		want string
	}{
		{"node-id-key-wins", []string{"zz-legacy", "f1"}, "f1"},
		{"smallest-key-wins", []string{"b-legacy", "a-legacy"}, "a-legacy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newMockMetadataStore()
			blob := newMockBlobStore()
			seedSpaceOnStore(t, s, "s1", "root")
			putBlob(blob, BlobKey("s1", "blob-f1"), "trashed content")
			for _, k := range tc.keys {
				putFileTrashEntry(t, s, k, "blob-f1", 1000)
			}
			sweepOnce(t, s, blob)
			keys := trashKeys(t, s)
			if len(keys) != 1 || keys[0] != tc.want {
				t.Errorf("trash keys = %v, want exactly [%s]", keys, tc.want)
			}
		})
	}
}

// Two entries for one node naming different blobs are two generations of
// content: both stay.
func TestReconcileTrash_KeepsPairWithDifferentBlobs(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	seedSpaceOnStore(t, s, "s1", "root")
	keyA, keyB := BlobKey("s1", "blob-a"), BlobKey("s1", "blob-b")
	putBlob(blob, keyA, "generation a")
	putBlob(blob, keyB, "generation b")
	putFileTrashEntry(t, s, "t-a", "blob-a", 1000)
	putFileTrashEntry(t, s, "t-b", "blob-b", 2000)
	before := dedupedCount(t)
	sweepOnce(t, s, blob)
	keys := trashKeys(t, s)
	if len(keys) != 2 || keys[0] != "t-a" || keys[1] != "t-b" {
		t.Errorf("trash keys = %v, want [t-a t-b] (both entries kept)", keys)
	}
	if !hasBlob(blob, keyA) || !hasBlob(blob, keyB) {
		t.Errorf("blobs kept: a=%v b=%v, want both", hasBlob(blob, keyA), hasBlob(blob, keyB))
	}
	if got := dedupedCount(t) - before; got != 0 {
		t.Errorf("kvfs_gc_trash_deduped_total grew by %v, want 0", got)
	}
}

// A folder left half restored or half deleted and then deleted again: the
// delete overwrites its own entry, the sweep reduces a legacy pair to one, a
// purge of the survivor destroys the subtree cleanly, and no restore answers
// success for a folder whose subtree a purge destroyed.
func TestFolderDeletedAgainAfterHalfDone_PurgeOneRestoreOther_KeepsSubtree(t *testing.T) {
	t.Run("after-a-half-done-restore", func(t *testing.T) {
		s := newTestKVStore(t)
		blob := newMockBlobStore()
		ref, blobKey := trashedFolderOnStore(t, s, blob)
		s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}
		d := testDriverWithStore(t, s, blob)
		first := d.RestoreRecycleItem(testContext(), ref, "tF", "", nil)
		second := d.Delete(testContext(), nodeRefS1("F"))
		assertFolderPairSurvivesPurgeOfTheOther(t, s, blob, ref, blobKey, first, second)
	})
	t.Run("after-a-half-done-delete", func(t *testing.T) {
		s := newTestKVStore(t)
		blob := newMockBlobStore()
		ref, blobKey := liveFolderOnStore(t, s, blob)
		s.children = &failingKV{KeyValue: s.children, updateFails: 1, err: errors.New("nats: timeout")}
		d := testDriverWithStore(t, s, blob)
		first := d.Delete(testContext(), nodeRefS1("F"))
		second := d.Delete(testContext(), nodeRefS1("F"))
		assertFolderPairSurvivesPurgeOfTheOther(t, s, blob, ref, blobKey, first, second)
	})
}

func assertFolderPairSurvivesPurgeOfTheOther(t *testing.T, s *KVStore, blob *mockBlobStore, ref *provider.Reference, blobKey string, firstErr, secondErr error) {
	t.Helper()
	entries, err := s.ListTrash("s1")
	if err != nil {
		t.Fatalf("ListTrash: %v", err)
	}
	sharing := 0
	for _, e := range entries {
		if e.NodeID == "F" && e.Node.Type == NodeTypeDir {
			sharing++
		}
	}
	linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	fNode, _, _ := s.GetNode("s1", "F")
	t.Logf("after deleting again: firstErr=%v secondErr=%v trashEntries=%d sharingNode=%d linked=%v live=%v marked=%v childrenMap=%v childNode=%v childBlob=%v",
		firstErr, secondErr, len(entries), sharing, linked, live, fNode != nil && fNode.Trashed, childrenKept, childLive, blobKept)
	if !(firstErr != nil && secondErr == nil && sharing >= 1 && !linked && live && childrenKept && childLive && blobKept) {
		t.Fatalf("fixture did not reach a trashed folder with its subtree alive and at least one entry")
	}
	if sharing == 1 {
		t.Logf("deleting again left a single entry for the folder: nothing is shared")
	}

	// Backdate the entries past the sweep cutoff so the sweep judges them by
	// the node's state, not by their age.
	for _, e := range entries {
		aged := *e
		aged.DeletionTime = 0
		if err := s.PutTrash(&aged); err != nil {
			t.Fatalf("PutTrash: %v", err)
		}
	}
	before := dedupedCount(t)
	res := sweepOnce(t, s, blob)
	entries, err = s.ListTrash("s1")
	if err != nil {
		t.Fatalf("ListTrash: %v", err)
	}
	deduped := dedupedCount(t) - before
	_, live, childrenKept, childLive, blobKept = folderState(s, blob, blobKey)
	t.Logf("after the sweep: trashReconciled=%d deduped=%v errors=%d trashEntries=%d live=%v childrenMap=%v childNode=%v childBlob=%v", res.TrashReconciled, deduped, res.Errors, len(entries), live, childrenKept, childLive, blobKept)
	if len(entries) == 0 {
		t.Fatalf("ORPHANED: the sweep removed every entry of a trashed folder whose subtree is alive")
	}
	if len(entries) != 1 {
		t.Errorf("after the sweep: %d entries, want exactly one (the delete overwrote its own entry or the sweep reduced the pair)", len(entries))
	}
	if deduped != float64(sharing-1) {
		t.Errorf("kvfs_gc_trash_deduped_total grew by %v, want %d", deduped, sharing-1)
	}
	if !(live && childrenKept && childLive && blobKept) {
		t.Fatalf("the sweep touched the subtree of a trashed folder")
	}

	// Purge the half-done entry when it is still listed (the legacy key in the
	// restore case), else the first listed one; then restore every other entry.
	purgeKey := entries[0].Key
	for _, e := range entries {
		if e.Key == "tF" {
			purgeKey = e.Key
		}
	}
	perr := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, purgeKey, "")
	_, live, childrenKept, childLive, blobKept = folderState(s, blob, blobKey)
	t.Logf("purge of one entry: err=%v live=%v childrenMap=%v childNode=%v childBlob=%v", perr, live, childrenKept, childLive, blobKept)
	if perr != nil {
		t.Errorf("purge of %s: %v, want success", purgeKey, perr)
	}
	if len(entries) == 1 {
		left, err := s.ListTrash("s1")
		if err != nil {
			t.Fatalf("ListTrash: %v", err)
		}
		path := "one entry from the start"
		if sharing > 1 {
			path = "the sweep reduced the pair"
		}
		t.Logf("single entry purged (%s): live=%v childrenMap=%v childNode=%v childBlob=%v trashEntries=%d", path, live, childrenKept, childLive, blobKept, len(left))
		if live || childrenKept || childLive || blobKept || len(left) != 0 {
			t.Errorf("the purge of the only entry did not complete cleanly")
		}
		return
	}
	for _, e := range entries {
		if e.Key == purgeKey {
			continue
		}
		rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, e.Key, "", nil)
		linked, live, childrenKept, childLive, blobKept = folderState(s, blob, blobKey)
		t.Logf("restore of the other entry: err=%v linked=%v live=%v childrenMap=%v childNode=%v childBlob=%v", rerr, linked, live, childrenKept, childLive, blobKept)
		if rerr == nil && linked && live && !(childLive && blobKept) {
			t.Errorf("CONTENT LOSS: the restore of the other entry answered success and linked the folder without its subtree")
		}
	}
}

// Two random-key entries for one trashed folder whose subtree is alive: the
// sweep leaves the newest, the subtree stays, and the survivor restores it.
func TestReconcileTrash_LegacyFolderPair_PresentButUnreachable_LeavesOne(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	snapshot := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutTrash(&TrashEntry{Key: "tF2", NodeID: "F", SpaceID: "s1", OriginalPath: "/F", DeletionTime: 1000, Node: snapshot}); err != nil {
		t.Fatalf("PutTrash tF2: %v", err)
	}
	before := dedupedCount(t)
	sweepOnce(t, s, blob)
	keys := trashKeys(t, s)
	_, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	t.Logf("after the sweep: keys=%v deduped=%v live=%v childrenMap=%v childNode=%v childBlob=%v", keys, dedupedCount(t)-before, live, childrenKept, childLive, blobKept)
	if len(keys) != 1 || keys[0] != "tF2" {
		t.Errorf("trash keys = %v, want exactly [tF2]", keys)
	}
	if got := dedupedCount(t) - before; got != 1 {
		t.Errorf("kvfs_gc_trash_deduped_total grew by %v, want 1", got)
	}
	if !(live && childrenKept && childLive && blobKept) {
		t.Fatalf("the sweep touched the subtree of a trashed folder")
	}
	rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF2", "", nil)
	linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	if rerr != nil || !linked || !live || !childrenKept || !childLive || !blobKept {
		t.Errorf("restore of the survivor: err=%v linked=%v live=%v childrenMap=%v childNode=%v childBlob=%v, want a complete folder", rerr, linked, live, childrenKept, childLive, blobKept)
	}
}

// --- the idempotent file restore ---

// A file restore whose final entry delete failed is retried: the retry
// completes, and the file's size is counted once in the root (50 + 15).
func TestFileRestore_RetryAfterHalfDone_CompletesAndAddsSizeOnce(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	sibling := NodeEntry{ID: "g1", SpaceID: "s1", ParentID: "root", Name: "g.txt", Type: NodeTypeFile, BlobID: "blob-g1", BlobSize: 50, Size: 50, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&sibling, 0); err != nil {
		t.Fatalf("PutNode g1: %v", err)
	}
	linkChild(t, s, "s1", "root", "g.txt", "g1")
	setNodeSize(t, s, "s1", "root", 50)
	putBlob(blob, BlobKey("s1", "blob-g1"), strings.Repeat("g", 50))
	s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}
	d := testDriverWithStore(t, s, blob)

	first := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("half-done attempt: err=%v linked=%v live=%v listed=%v blob=%v root=%d", first, linked, live, listed, kept, rootSizeOn(t, s))
	if first == nil || !linked || !live || !listed {
		t.Fatalf("fixture did not reach the half-done restore")
	}

	second := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
	linked, live, listed, kept = fileState(s, blob, "t1", blobKey)
	root := rootSizeOn(t, s)
	t.Logf("retry: err=%v linked=%v live=%v listed=%v blob=%v root=%d", second, linked, live, listed, kept, root)
	if second != nil {
		t.Errorf("retry: %v, want success", second)
	}
	if !linked || !live || listed || !kept {
		t.Errorf("after the retry: linked=%v live=%v listed=%v blob=%v, want linked, live, entry gone, blob kept", linked, live, listed, kept)
	}
	if root != 65 {
		t.Errorf("root size = %d after the retry, want 65 (the file counted once beside the sibling)", root)
	}
}

// --- the purge-side predicate, its re-arm and its counter ---

// Between the leader's verdict and the re-arm, a delete re-trashes the node
// under the same key with a newer snapshot: the re-arm yields to it.
func TestPurge_ClaimThenDeleteAgain_RearmKeepsTheNewerEntry(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := liveFileOnStore(t, s, blob)
	node, _, err := s.GetNode("s1", "f1")
	if err != nil {
		t.Fatalf("GetNode f1: %v", err)
	}
	if err := s.PutTrash(&TrashEntry{Key: "f1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", DeletionTime: time.Now().Unix(), Node: *node}); err != nil {
		t.Fatalf("PutTrash f1: %v", err)
	}
	setNodeSize(t, s, "s1", "f1", 99)
	other := testDriverWithStore(t, s, blob)
	hooked := &confirmHookStore{MetadataStore: s, hook: func() {
		if err := other.Delete(testContext(), nodeRefS1("f1")); err != nil {
			t.Errorf("Delete again: %v", err)
		}
	}}
	d := testDriverWithStore(t, hooked, blob)
	before := skipCount(t, reasonYoung)

	err = d.PurgeRecycleItem(testContext(), ref, "f1", "")
	entries, lerr := s.ListTrash("s1")
	if lerr != nil {
		t.Fatalf("ListTrash: %v", lerr)
	}
	_, _, nerr := s.GetNode("s1", "f1")
	t.Logf("purge: err=%v entries=%d nodeLive=%v blob=%v", err, len(entries), nerr == nil, hasBlob(blob, blobKey))
	if !isAborted(err) {
		t.Errorf("purge: %v (%T), want errtypes.Aborted", err, err)
	}
	if len(entries) != 1 || entries[0].Key != "f1" || entries[0].Node.Size != 99 {
		t.Errorf("entries = %d (key %q size %d), want one entry f1 carrying the newer snapshot (size 99)", len(entries), firstKey(entries), firstSize(entries))
	}
	if nerr == nil || !hasBlob(blob, blobKey) {
		t.Errorf("node live=%v blob kept=%v, want gone and kept", nerr == nil, hasBlob(blob, blobKey))
	}
	if got := skipCount(t, reasonYoung) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonYoung, got)
	}
}

func firstKey(entries []*TrashEntry) string {
	if len(entries) == 0 {
		return ""
	}
	return entries[0].Key
}

func firstSize(entries []*TrashEntry) int64 {
	if len(entries) == 0 {
		return -1
	}
	return entries[0].Node.Size
}

// A child listed in the purged folder's map but parented elsewhere (a move
// whose old-name removal failed) is skipped and counted; the folder itself
// is still destroyed.
func TestPurgeFolder_ReparentedChildIsSkippedAndCounted(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	g := NodeEntry{ID: "G", SpaceID: "s1", ParentID: "root", Name: "G", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutNode(&g, 0); err != nil {
		t.Fatalf("PutNode G: %v", err)
	}
	if err := s.PutChildren("s1", "G", ChildMap{"a.txt": "fa"}, 0); err != nil {
		t.Fatalf("PutChildren G: %v", err)
	}
	linkChild(t, s, "s1", "root", "G", "G")
	fa, rev, err := s.GetNode("s1", "fa")
	if err != nil {
		t.Fatalf("GetNode fa: %v", err)
	}
	fa.ParentID = "G"
	if err := s.PutNode(fa, rev); err != nil {
		t.Fatalf("PutNode fa: %v", err)
	}
	before := skipCount(t, reasonReparented)

	perr := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, "tF", "")
	_, _, ferr := s.GetNode("s1", "F")
	_, _, caerr := s.GetNode("s1", "fa")
	gch, _, _ := s.GetChildren("s1", "G")
	t.Logf("purge: err=%v folderLive=%v childLive=%v childBlob=%v listedUnderG=%v", perr, ferr == nil, caerr == nil, hasBlob(blob, blobKey), gch["a.txt"] == "fa")
	if perr != nil {
		t.Errorf("purge: %v, want success", perr)
	}
	if ferr == nil {
		t.Error("the purged folder's node is still live")
	}
	if _, rev, _ := s.GetChildren("s1", "F"); rev != 0 {
		t.Error("the purged folder's children map is still present")
	}
	if caerr != nil || !hasBlob(blob, blobKey) || gch["a.txt"] != "fa" {
		t.Errorf("re-parented child: live=%v blob=%v listedUnderG=%v, want all true", caerr == nil, hasBlob(blob, blobKey), gch["a.txt"] == "fa")
	}
	if got := skipCount(t, reasonReparented) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonReparented, got)
	}
}

// The skip counter carries exactly the six pinned reasons, each present
// from package init.
func TestTrashPurgeSkipped_LabelSetIsTheSixPinnedReasons(t *testing.T) {
	mf, ok := gatherKVFSMetrics(t)["kvfs_trash_purge_skipped_total"]
	if !ok {
		t.Fatal("kvfs_trash_purge_skipped_total is not registered")
	}
	var got []string
	for _, m := range mf.GetMetric() {
		for _, l := range m.GetLabel() {
			if l.GetName() == "reason" {
				got = append(got, l.GetValue())
			}
		}
	}
	sort.Strings(got)
	want := []string{reasonYoung, reasonStale, reasonLeader, reasonReparented, reasonRetrashed, reasonRestoreInFlight}
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("reason labels = %v, want %v", got, want)
	}
}

// A trashed folder whose node is alive but unlinked is destroyed by a purge
// with nothing skipped: being alive is not being linked.
func TestPurgeFolder_TrashedUnlinkedFolderStillPurges(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	before := skipCountTotal(t)
	perr := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, "tF", "")
	_, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	if perr != nil || live || childrenKept || childLive || blobKept {
		t.Errorf("purge: err=%v live=%v childrenMap=%v childNode=%v childBlob=%v, want a clean destruction", perr, live, childrenKept, childLive, blobKept)
	}
	if got := skipCountTotal(t) - before; got != 0 {
		t.Errorf("skip counters grew by %v, want 0", got)
	}
}

// A young entry whose node is live and linked at the leader: the purge
// answers Aborted, the entry is listed again, the content stays, the skip is
// counted and logged with the node id.
func TestPurgeRecycleItem_YoungLiveLinked_AbortsRearmsAndCounts(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := halfRestoredFileOnStore(t, s, blob, time.Now().Unix())
	d := testDriverWithStore(t, s, blob)
	logs := captureTrashLog(t, d)
	before := skipCount(t, reasonYoung)

	err := d.PurgeRecycleItem(testContext(), ref, "t1", "")
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("purge: err=%v linked=%v live=%v listed=%v blob=%v", err, linked, live, listed, kept)
	if !isAborted(err) {
		t.Errorf("purge: %v (%T), want errtypes.Aborted", err, err)
	}
	if !linked || !live || !listed || !kept {
		t.Errorf("linked=%v live=%v listed=%v blob=%v, want all true", linked, live, listed, kept)
	}
	if got := skipCount(t, reasonYoung) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonYoung, got)
	}
	if out := logs.String(); !strings.Contains(out, "skipped destruction of a claimed trash item") || !strings.Contains(out, `"node_id":"f1"`) {
		t.Errorf("log lacks the skip line with the node id:\n%s", out)
	}
}

// An empty skips the young live and linked item and destroys the rest.
func TestEmptyRecycle_YoungLiveLinked_SkipsAndCounts(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := halfRestoredFileOnStore(t, s, blob, time.Now().Unix())
	blobKey2 := cleanlyTrashedSecondFile(t, s, blob)
	before := skipCount(t, reasonYoung)

	err := testDriverWithStore(t, s, blob).EmptyRecycle(testContext(), ref)
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	_, _, t2err := s.GetTrash("s1", "t2")
	t.Logf("empty: err=%v f1: linked=%v live=%v listed=%v blob=%v; f2: listed=%v blob=%v", err, linked, live, listed, kept, t2err == nil, hasBlob(blob, blobKey2))
	if err != nil {
		t.Errorf("empty: %v, want success", err)
	}
	if !linked || !live || !listed || !kept {
		t.Errorf("f1: linked=%v live=%v listed=%v blob=%v, want all true", linked, live, listed, kept)
	}
	if t2err == nil || hasBlob(blob, blobKey2) {
		t.Errorf("f2: listed=%v blob=%v, want gone and gone", t2err == nil, hasBlob(blob, blobKey2))
	}
	if got := skipCount(t, reasonYoung) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonYoung, got)
	}
}

// An entry older than the minimum age whose node is live and linked is a
// restore that completed except for its entry delete: the purge drops the
// entry, keeps the content and counts the skip.
func TestPurgeRecycleItem_StaleLiveLinked_DropsEntryKeepsContent(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := halfRestoredFileOnStore(t, s, blob, 0)
	before := skipCount(t, reasonStale)

	err := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, "t1", "")
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("purge: err=%v linked=%v live=%v listed=%v blob=%v", err, linked, live, listed, kept)
	if err != nil {
		t.Errorf("purge: %v, want success", err)
	}
	if !linked || !live || listed || !kept {
		t.Errorf("linked=%v live=%v listed=%v blob=%v, want linked, live, entry gone, blob kept", linked, live, listed, kept)
	}
	if got := skipCount(t, reasonStale) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonStale, got)
	}
}

// The leader cannot be read: the purge re-arms the entry whatever its age,
// destroys nothing and returns the error.
func TestPurgeRecycleItem_LeaderReadError_RearmsAndReturnsError(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := halfRestoredFileOnStore(t, s, blob, 0)
	leaderErr := errors.New("nats: no responders")
	d := testDriverWithStore(t, &leaderReadErrStore{MetadataStore: s, err: leaderErr}, blob)
	before := skipCount(t, reasonLeader)

	err := d.PurgeRecycleItem(testContext(), ref, "t1", "")
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("purge: err=%v linked=%v live=%v listed=%v blob=%v", err, linked, live, listed, kept)
	if !errors.Is(err, leaderErr) {
		t.Errorf("purge: %v, want the leader read error", err)
	}
	if !linked || !live || !listed || !kept {
		t.Errorf("linked=%v live=%v listed=%v blob=%v, want all true", linked, live, listed, kept)
	}
	if got := skipCount(t, reasonLeader) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonLeader, got)
	}
}

// Between the claim and the leader read a delete completes and re-trashes
// the node under its id: that entry owns the content, the purge destroys
// nothing.
func TestPurgeRecycleItem_RetrashedAfterClaim_KeepsTheBlob(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := halfRestoredFileOnStore(t, s, blob, 0)
	other := testDriverWithStore(t, s, blob)
	hooked := &claimHookStore{MetadataStore: s, hook: func() {
		if err := other.Delete(testContext(), nodeRefS1("f1")); err != nil {
			t.Errorf("Delete again: %v", err)
		}
	}}
	d := testDriverWithStore(t, hooked, blob)
	before := skipCount(t, reasonRetrashed)

	err := d.PurgeRecycleItem(testContext(), ref, "t1", "")
	keys := trashKeys(t, s)
	_, _, nerr := s.GetNode("s1", "f1")
	t.Logf("purge: err=%v keys=%v nodeLive=%v blob=%v", err, keys, nerr == nil, hasBlob(blob, blobKey))
	if !isAborted(err) {
		t.Errorf("purge: %v (%T), want errtypes.Aborted", err, err)
	}
	if !hasBlob(blob, blobKey) {
		t.Error("the blob of a re-trashed node was destroyed")
	}
	if len(keys) != 1 || keys[0] != "f1" || nerr == nil {
		t.Errorf("keys=%v nodeLive=%v, want exactly [f1] and the node gone", keys, nerr == nil)
	}
	if got := skipCount(t, reasonRetrashed) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonRetrashed, got)
	}
}

// --- a sibling entry names the node ---

// listTrashErrStore fails every trash listing of any store.
type listTrashErrStore struct {
	MetadataStore
	err error
}

func (s *listTrashErrStore) ListTrash(spaceID string) ([]*TrashEntry, error) { return nil, s.err }

// legacyPairOnStore leaves file f1 with two entries: a random-key one from a
// restore whose entry delete failed long ago, and the node-id one of a later
// delete. The node is gone; both entries name the same blob.
func legacyPairOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore) (spaceRef *provider.Reference, blobKey string) {
	t.Helper()
	spaceRef, blobKey = halfRestoredFileOnStore(t, s, blob, 0)
	if err := testDriverWithStore(t, s, blob).Delete(testContext(), nodeRefS1("f1")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if keys := trashKeys(t, s); len(keys) != 2 {
		t.Fatalf("fixture did not reach two entries for one node: %v", keys)
	}
	return spaceRef, blobKey
}

// Two entries name one gone file: a purge of either leaves the blob for the
// other, which still restores the file with its content; an empty destroys
// the blob once both entries are gone.
func TestPurge_SiblingEntryNamesTheNode_KeepsTheContent(t *testing.T) {
	for _, purgeKey := range []string{"f1", "t1"} {
		t.Run("purge-"+purgeKey, func(t *testing.T) {
			s := newMockMetadataStore()
			blob := newMockBlobStore()
			ref, blobKey := legacyPairOnStore(t, s, blob)
			other := "t1"
			if purgeKey == "t1" {
				other = "f1"
			}
			before := skipCount(t, reasonRetrashed)
			d := testDriverWithStore(t, s, blob)
			perr := d.PurgeRecycleItem(testContext(), ref, purgeKey, "")
			keys := trashKeys(t, s)
			t.Logf("purge %s: err=%v keys=%v blob=%v", purgeKey, perr, keys, hasBlob(blob, blobKey))
			if !isAborted(perr) {
				t.Errorf("purge: %v (%T), want errtypes.Aborted", perr, perr)
			}
			if len(keys) != 1 || keys[0] != other || !hasBlob(blob, blobKey) {
				t.Fatalf("keys=%v blob=%v, want [%s] and the blob kept", keys, hasBlob(blob, blobKey), other)
			}
			if got := skipCount(t, reasonRetrashed) - before; got != 1 {
				t.Errorf("skip counter (%s) grew by %v, want 1", reasonRetrashed, got)
			}
			rerr := d.RestoreRecycleItem(testContext(), ref, other, "", nil)
			linked, live, listed, kept := fileState(s, blob, other, blobKey)
			t.Logf("restore %s: err=%v linked=%v live=%v listed=%v blob=%v", other, rerr, linked, live, listed, kept)
			if rerr != nil || !linked || !live || listed || !kept {
				t.Errorf("restore of the other entry: err=%v linked=%v live=%v listed=%v blob=%v, want a complete file", rerr, linked, live, listed, kept)
			}
		})
	}
	t.Run("empty", func(t *testing.T) {
		s := newMockMetadataStore()
		blob := newMockBlobStore()
		ref, blobKey := legacyPairOnStore(t, s, blob)
		err := testDriverWithStore(t, s, blob).EmptyRecycle(testContext(), ref)
		keys := trashKeys(t, s)
		if err != nil || len(keys) != 0 || hasBlob(blob, blobKey) {
			t.Errorf("empty: err=%v keys=%v blob=%v, want no entries and the blob gone", err, keys, hasBlob(blob, blobKey))
		}
	})
}

// Two entries name one trashed folder: a purge of the node-id entry leaves
// the subtree for the other entry, which restores the folder with it.
func TestPurgeFolder_SiblingEntryNamesTheNode_KeepsTheSubtree(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	snapshot := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutTrash(&TrashEntry{Key: "F", NodeID: "F", SpaceID: "s1", OriginalPath: "/F", DeletionTime: time.Now().Unix(), Node: snapshot}); err != nil {
		t.Fatalf("PutTrash F: %v", err)
	}
	before := skipCount(t, reasonRetrashed)
	d := testDriverWithStore(t, s, blob)

	perr := d.PurgeRecycleItem(testContext(), ref, "F", "")
	_, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	keys := trashKeys(t, s)
	t.Logf("purge F: err=%v keys=%v live=%v childrenMap=%v childNode=%v childBlob=%v", perr, keys, live, childrenKept, childLive, blobKept)
	if !isAborted(perr) {
		t.Errorf("purge: %v (%T), want errtypes.Aborted", perr, perr)
	}
	if !(live && childrenKept && childLive && blobKept) {
		t.Fatalf("the purge destroyed a subtree another entry still names")
	}
	if len(keys) != 1 || keys[0] != "tF" {
		t.Errorf("trash keys = %v, want exactly [tF]", keys)
	}
	if got := skipCount(t, reasonRetrashed) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonRetrashed, got)
	}
	rerr := d.RestoreRecycleItem(testContext(), ref, "tF", "", nil)
	linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	if rerr != nil || !linked || !live || !childrenKept || !childLive || !blobKept {
		t.Errorf("restore of the other entry: err=%v linked=%v live=%v childrenMap=%v childNode=%v childBlob=%v, want a complete folder", rerr, linked, live, childrenKept, childLive, blobKept)
	}
}

// The trash listing the verdict needs cannot be read: the purge re-arms the
// entry, destroys nothing and returns the error.
func TestPurgeRecycleItem_ListingError_RearmsAndReturnsError(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	listErr := errors.New("nats: timeout")
	d := testDriverWithStore(t, &listTrashErrStore{MetadataStore: s, err: listErr}, blob)
	before := skipCount(t, reasonLeader)

	err := d.PurgeRecycleItem(testContext(), ref, "t1", "")
	_, _, terr := s.GetTrash("s1", "t1")
	t.Logf("purge: err=%v listed=%v blob=%v", err, terr == nil, hasBlob(blob, blobKey))
	if !errors.Is(err, listErr) {
		t.Errorf("purge: %v, want the listing error", err)
	}
	if terr != nil || !hasBlob(blob, blobKey) {
		t.Errorf("listed=%v blob=%v, want the entry re-armed and the blob kept", terr == nil, hasBlob(blob, blobKey))
	}
	if got := skipCount(t, reasonLeader) - before; got != 1 {
		t.Errorf("skip counter (%s) grew by %v, want 1", reasonLeader, got)
	}
}

// --- version entries of destroyed files ---

func putVersionOf(t *testing.T, s MetadataStore, nodeID string) {
	t.Helper()
	if err := s.PutVersion(&VersionEntry{Key: "v1", NodeID: nodeID, SpaceID: "s1", BlobID: "blob-" + nodeID + "-v1", BlobSize: 2, Size: 2}); err != nil {
		t.Fatalf("PutVersion %s: %v", nodeID, err)
	}
}

func versionCount(t *testing.T, s MetadataStore, nodeID string) int {
	t.Helper()
	versions, err := s.ListVersions("s1", nodeID)
	if err != nil {
		t.Fatalf("ListVersions %s: %v", nodeID, err)
	}
	return len(versions)
}

// Purging a folder removes the version entries of every file below it; a
// live sibling's versions stay.
func TestPurgeFolder_DeletesVersionEntriesOfEveryFileChild(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := trashedFolderOnStore(t, s, blob)
	fb := NodeEntry{ID: "fb", SpaceID: "s1", ParentID: "F", Name: "b.txt", Type: NodeTypeFile, BlobID: "blob-fb", BlobSize: 3, Size: 3, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&fb, 0); err != nil {
		t.Fatalf("PutNode fb: %v", err)
	}
	linkChild(t, s, "s1", "F", "b.txt", "fb")
	g := NodeEntry{ID: "g1", SpaceID: "s1", ParentID: "root", Name: "g.txt", Type: NodeTypeFile, BlobID: "blob-g1", BlobSize: 4, Size: 4, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&g, 0); err != nil {
		t.Fatalf("PutNode g1: %v", err)
	}
	linkChild(t, s, "s1", "root", "g.txt", "g1")
	for _, n := range []string{"fa", "fb", "g1"} {
		putVersionOf(t, s, n)
	}

	if err := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, "tF", ""); err != nil {
		t.Fatalf("PurgeRecycleItem: %v", err)
	}
	if fa, fb, g1 := versionCount(t, s, "fa"), versionCount(t, s, "fb"), versionCount(t, s, "g1"); fa != 0 || fb != 0 || g1 != 1 {
		t.Errorf("version entries after the purge: fa=%d fb=%d g1=%d, want 0 0 1", fa, fb, g1)
	}
}

// A file whose content is empty carries no blob but may carry versions: a
// purge or an empty removes them too.
func TestPurge_EmptyContentFile_DeletesVersionEntries(t *testing.T) {
	for _, mode := range []string{"PurgeRecycleItem", "EmptyRecycle"} {
		t.Run(mode, func(t *testing.T) {
			s := newMockMetadataStore()
			blob := newMockBlobStore()
			seedSpaceOnStore(t, s, "s1", "root")
			node := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, Owner: "test-user-id", MimeType: "text/plain"}
			if err := s.PutTrash(&TrashEntry{Key: "f1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", Node: node}); err != nil {
				t.Fatalf("PutTrash: %v", err)
			}
			putVersionOf(t, s, "f1")
			if err := runPurge(testDriverWithStore(t, s, blob), spaceRefS1(), mode, "f1"); err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
			if n := versionCount(t, s, "f1"); n != 0 {
				t.Errorf("version entries after %s: %d, want 0", mode, n)
			}
		})
	}
}

// --- claimed items, re-armed entries, unlinked nodes ---

// staleChildParentStore answers the direct read of one child with its
// pre-move parent; the leader read answers the stored node.
type staleChildParentStore struct {
	MetadataStore
	childID, staleParent string
}

func (s *staleChildParentStore) GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error) {
	n, rev, err := s.MetadataStore.GetNode(spaceID, nodeID)
	if err == nil && nodeID == s.childID {
		cp := *n
		cp.ParentID = s.staleParent
		return &cp, rev, nil
	}
	return n, rev, err
}

// A child moved out of the purged folder is skipped even when the direct read
// still shows the old parent: the guard reads the child at the leader.
func TestPurgeFolder_ReparentedChild_StaleDirectRead_IsStillSkipped(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	g := NodeEntry{ID: "G", SpaceID: "s1", ParentID: "root", Name: "G", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutNode(&g, 0); err != nil {
		t.Fatalf("PutNode G: %v", err)
	}
	if err := s.PutChildren("s1", "G", ChildMap{"a.txt": "fa"}, 0); err != nil {
		t.Fatalf("PutChildren G: %v", err)
	}
	linkChild(t, s, "s1", "root", "G", "G")
	fa, rev, err := s.GetNode("s1", "fa")
	if err != nil {
		t.Fatalf("GetNode fa: %v", err)
	}
	fa.ParentID = "G"
	if err := s.PutNode(fa, rev); err != nil {
		t.Fatalf("PutNode fa: %v", err)
	}
	before := skipCount(t, reasonReparented)

	perr := testDriverWithStore(t, &staleChildParentStore{MetadataStore: s, childID: "fa", staleParent: "F"}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, _, caerr := s.GetNode("s1", "fa")
	t.Logf("purge: err=%v childLive=%v childBlob=%v skipped=%v", perr, caerr == nil, hasBlob(blob, blobKey), skipCount(t, reasonReparented)-before)
	if perr != nil {
		t.Errorf("purge: %v, want success", perr)
	}
	if caerr != nil || !hasBlob(blob, blobKey) {
		t.Errorf("CONTENT LOSS: the moved child (live=%v blob=%v) was destroyed on a stale direct read", caerr == nil, hasBlob(blob, blobKey))
	}
	if d := skipCount(t, reasonReparented) - before; d != 1 {
		t.Errorf("child-reparented delta = %v, want 1", d)
	}
}

// rearmOnTrashReadStore writes a fresh delete's entry under one key right
// after the sweep read its revision.
type rearmOnTrashReadStore struct {
	*mockMetadataStore
	key  string
	once sync.Once
}

func (s *rearmOnTrashReadStore) GetTrash(spaceID, key string) (*TrashEntry, uint64, error) {
	entry, rev, err := s.mockMetadataStore.GetTrash(spaceID, key)
	if err == nil && key == s.key {
		s.once.Do(func() {
			fresh := *entry
			fresh.DeletionTime = time.Now().Unix()
			_ = s.mockMetadataStore.PutTrash(&fresh)
		})
	}
	return entry, rev, err
}

// A stale entry re-armed by a fresh delete between the sweep's read and its
// delete keeps the fresh entry: the delete runs at the revision read.
func TestReconcileTrash_EntryReArmedMeanwhile_IsKept(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	halfRestoredFileOnStore(t, s, blob, 0)
	log := zerolog.Nop()
	gc := newBlobGC(&rearmOnTrashReadStore{mockMetadataStore: s, key: "t1"}, blob, gcOpts(false), &log)

	reconciled := gc.reconcileTrash(context.Background(), "s1", time.Now().Add(-time.Hour), &GCResult{})

	entry, _, err := s.GetTrash("s1", "t1")
	if err != nil {
		t.Fatalf("the re-armed entry was removed (reconciled=%d)", reconciled)
	}
	if entry.DeletionTime == 0 || reconciled != 0 {
		t.Fatalf("entry deletion time %d, reconciled %d; want the fresh entry kept and nothing reconciled", entry.DeletionTime, reconciled)
	}
}

// A duplicate entry re-armed by a fresh delete between the sweep's read and
// its delete keeps the fresh entry.
func TestDedupeTrash_LoserReArmedMeanwhile_IsKept(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	legacyPairOnStore(t, s, blob)
	log := zerolog.Nop()
	gc := newBlobGC(&rearmOnTrashReadStore{mockMetadataStore: s, key: "t1"}, blob, gcOpts(false), &log)
	res := GCResult{}

	gc.reconcileTrash(context.Background(), "s1", time.Now().Add(-time.Hour), &res)

	keys := trashKeys(t, s)
	if len(keys) != 2 || res.TrashDeduped != 0 {
		t.Fatalf("entries %v deduped %d; want both kept and nothing deduped", keys, res.TrashDeduped)
	}
}

// nodeDeleteFailStore fails the next DeleteNode of one node.
type nodeDeleteFailStore struct {
	MetadataStore
	nodeID string
	fails  int
}

func (s *nodeDeleteFailStore) DeleteNode(spaceID, nodeID string) error {
	if nodeID == s.nodeID && s.fails > 0 {
		s.fails--
		return errStoreFault
	}
	return s.MetadataStore.DeleteNode(spaceID, nodeID)
}

// A delete that died before removing the file's node leaves it unlinked; the
// purge or empty of its entry removes the node with the blob and the versions.
func TestPurge_HalfDoneDeleteLeftTheNode_PurgeRemovesIt(t *testing.T) {
	for _, mode := range []string{"PurgeRecycleItem", "EmptyRecycle"} {
		t.Run(mode, func(t *testing.T) {
			s := newMockMetadataStore()
			blob := newMockBlobStore()
			ref, blobKey := liveFileOnStore(t, s, blob)
			if err := testDriverWithStore(t, &nodeDeleteFailStore{MetadataStore: s, nodeID: "f1", fails: 1}, blob).Delete(testContext(), nodeRefS1("f1")); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if _, _, err := s.GetNode("s1", "f1"); err != nil {
				t.Fatal("fixture: the node was removed")
			}

			perr := runPurge(testDriverWithStore(t, s, blob), ref, mode, "f1")

			_, _, nerr := s.GetNode("s1", "f1")
			_, _, terr := s.GetTrash("s1", "f1")
			t.Logf("%s: err=%v nodeLive=%v blob=%v listed=%v", mode, perr, nerr == nil, hasBlob(blob, blobKey), terr == nil)
			if perr != nil || nerr == nil || hasBlob(blob, blobKey) || terr == nil {
				t.Fatalf("%s err=%v nodeLive=%v blob=%v listed=%v; want nil false false false", mode, perr, nerr == nil, hasBlob(blob, blobKey), terr == nil)
			}
		})
	}
}

// A retry of a file restore to another path while the node is live at its old
// one answers AlreadyExists: nothing moves, the entry stays.
func TestFileRestore_RetryToAnotherPath_RefusesAlreadyExists(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := halfRestoredFileOnStore(t, s, blob, time.Now().Unix())
	seedDir(t, s, "s1", "dir")
	linkChild(t, s, "s1", "root", "dir", "dir")
	restoreRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./dir/b.txt"}

	err := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "t1", "", restoreRef)

	dch, _, _ := s.GetChildren("s1", "dir")
	_, _, terr := s.GetTrash("s1", "t1")
	t.Logf("restore: err=%v (%T) linkedAtNewPath=%v entryListed=%v", err, err, dch["b.txt"] != "", terr == nil)
	if _, ok := err.(errtypes.IsAlreadyExists); !ok {
		t.Fatalf("restore = %v (%T), want AlreadyExists", err, err)
	}
	if dch["b.txt"] != "" || terr != nil {
		t.Errorf("link at the new path %v, entry listed %v; want none and listed", dch["b.txt"] != "", terr == nil)
	}
}

// rearmOnConfirmStore writes a fresh delete's entry under one key from inside
// the sweep's leader confirm of the node, before the revision read.
type rearmOnConfirmStore struct {
	*mockMetadataStore
	key  string
	once sync.Once
}

func (s *rearmOnConfirmStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	n, found, err := s.mockMetadataStore.GetNodeAuthoritative(spaceID, nodeID)
	s.once.Do(func() {
		if entry, _, gerr := s.mockMetadataStore.GetTrash(spaceID, s.key); gerr == nil {
			fresh := *entry
			fresh.DeletionTime = time.Now().Unix()
			_ = s.mockMetadataStore.PutTrash(&fresh)
		}
	})
	return n, found, err
}

// A fresh delete that re-armed the key before the sweep read its revision is
// seen by the deletion time: the fresh entry is kept.
func TestReconcileTrash_EntryReArmedBeforeTheRevisionRead_IsKept(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	halfRestoredFileOnStore(t, s, blob, 0)
	log := zerolog.Nop()
	gc := newBlobGC(&rearmOnConfirmStore{mockMetadataStore: s, key: "t1"}, blob, gcOpts(false), &log)

	reconciled := gc.reconcileTrash(context.Background(), "s1", time.Now().Add(-time.Hour), &GCResult{})

	entry, _, err := s.GetTrash("s1", "t1")
	if err != nil || entry.DeletionTime == 0 || reconciled != 0 {
		t.Fatalf("entry err=%v deletionTime=%v reconciled=%d; want the fresh entry kept and nothing reconciled", err, entry != nil && entry.DeletionTime != 0, reconciled)
	}
}

// A duplicate entry re-armed before the sweep read its revision is kept.
func TestDedupeTrash_LoserReArmedBeforeTheRevisionRead_IsKept(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	legacyPairOnStore(t, s, blob)
	log := zerolog.Nop()
	gc := newBlobGC(&rearmOnConfirmStore{mockMetadataStore: s, key: "t1"}, blob, gcOpts(false), &log)
	res := GCResult{}

	gc.reconcileTrash(context.Background(), "s1", time.Now().Add(-time.Hour), &res)

	if keys := trashKeys(t, s); len(keys) != 2 || res.TrashDeduped != 0 {
		t.Fatalf("entries %v deduped %d; want both kept and nothing deduped", keys, res.TrashDeduped)
	}
}

// childLeaderErrStore fails the leader read of one node.
type childLeaderErrStore struct {
	MetadataStore
	nodeID string
}

func (s *childLeaderErrStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	if nodeID == s.nodeID {
		return nil, false, errStoreFault
	}
	return s.MetadataStore.GetNodeAuthoritative(spaceID, nodeID)
}

// A child the leader could not answer for aborts the purge: the error is
// returned, the entry re-armed, the folder and the child untouched.
func TestPurgeFolder_ChildLeaderReadFails_AbortsAndRearms(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	before := skipCount(t, skipLeaderError)

	perr := testDriverWithStore(t, &childLeaderErrStore{MetadataStore: s, nodeID: "fa"}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, _, ferr := s.GetNode("s1", "F")
	_, frev, _ := s.GetChildren("s1", "F")
	_, _, caerr := s.GetNode("s1", "fa")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v folderLive=%v map=%v childLive=%v childBlob=%v listed=%v skipped=%v", perr, ferr == nil, frev != 0, caerr == nil, hasBlob(blob, blobKey), terr == nil, skipCount(t, skipLeaderError)-before)
	if perr == nil {
		t.Fatal("the purge answered success over a failed leader read")
	}
	if ferr != nil || frev == 0 || caerr != nil || !hasBlob(blob, blobKey) || terr != nil {
		t.Errorf("folder live=%v map=%v child live=%v blob=%v entry listed=%v; want everything kept and the entry re-armed", ferr == nil, frev != 0, caerr == nil, hasBlob(blob, blobKey), terr == nil)
	}
	if d := skipCount(t, skipLeaderError) - before; d != 1 {
		t.Errorf("leader-error delta = %v, want 1", d)
	}
	// The abort reverted the mark: the item stays restorable.
	if n, _, _ := s.GetNode("s1", "F"); n == nil || n.Purging {
		t.Errorf("record after the abort: purging=%v, want the mark reverted", n != nil && n.Purging)
	}
	if rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil); rerr != nil {
		t.Errorf("restore after the aborted purge: %v, want success", rerr)
	}
}

// A file restore retried after the node write landed but the link did not
// (a restore that died, or a delete that died before removing the node)
// links the node, counts the size once and drops the entry.
func TestFileRestore_RetryAfterTheNodeWriteOnly_Completes(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	unlinked := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&unlinked, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	rootBefore := rootSizeOn(t, s)

	err := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("restore: err=%v linked=%v live=%v listed=%v blob=%v root %d->%d", err, linked, live, listed, kept, rootBefore, rootSizeOn(t, s))
	if err != nil || !linked || !live || listed || !kept {
		t.Fatalf("restore err=%v linked=%v live=%v listed=%v blob=%v; want nil true true false true", err, linked, live, listed, kept)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 15 {
		t.Errorf("root size delta = %d, want 15 (counted once)", got)
	}
}

// --- a duplicate restore, an unlinked node elsewhere ---

// secondRestoreStore runs a second, complete restore of the item from inside
// the first restore's trash delete.
type secondRestoreStore struct {
	*mockMetadataStore
	blob *mockBlobStore
	t    *testing.T
	once sync.Once
}

func (s *secondRestoreStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	s.once.Do(func() {
		if err := testDriverWithStore(s.t, s.mockMetadataStore, s.blob).RestoreRecycleItem(testContext(), spaceRefS1(), key, "", nil); err != nil {
			s.t.Errorf("the second restore: %v", err)
		}
	})
	return s.mockMetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// A restore that loses its trash delete to a duplicate restore of the same
// item finds the node un-trashed, linked and with its content at the leader:
// the item is restored, it answers success, and the size was counted once (the
// second restore found the name in place).
func TestFileRestore_DuplicateRestoreLost_AnswersSuccessAndCountsOnce(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	rootBefore := rootSizeOn(t, s)

	err := testDriverWithStore(t, &secondRestoreStore{mockMetadataStore: s, blob: blob, t: t}, blob).RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("restore: err=%v linked=%v live=%v listed=%v blob=%v root %d->%d", err, linked, live, listed, kept, rootBefore, rootSizeOn(t, s))
	if err != nil || !linked || !live || listed || !kept {
		t.Fatalf("err=%v linked=%v live=%v listed=%v blob=%v; want success, the item restored once, the entry gone", err, linked, live, listed, kept)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 15 {
		t.Errorf("root size delta = %d, want 15 (counted once)", got)
	}
}

// A delete that died before removing the node, its original name taken
// since: a restore to another path refuses and the node stays where its
// record says (a restore to that path completes it); re-pointing it would
// race a restore that is linking it there.
func TestFileRestore_UnlinkedNodeElsewhere_RefusesAlreadyExists(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	unlinked := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&unlinked, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	seedDir(t, s, "s1", "dir")
	linkChild(t, s, "s1", "root", "dir", "dir")
	restoreRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}, Path: "./dir/b.txt"}

	err := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "t1", "", restoreRef)

	dch, _, _ := s.GetChildren("s1", "dir")
	node, _, _ := s.GetNode("s1", "f1")
	_, _, terr := s.GetTrash("s1", "t1")
	if _, ok := err.(errtypes.AlreadyExists); !ok || dch["b.txt"] != "" || node == nil || node.ParentID != "root" || node.Name != "a.txt" || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) dir map=%v node=%+v listed=%v blob=%v; want AlreadyExists, the node untouched at root/a.txt, the entry listed", err, err, dch, node, terr == nil, hasBlob(blob, blobKey))
	}
}

// --- the purge's mark: the record is marked before any destruction ---

// markRecord marks a record the way a purge does.
func markRecord(t *testing.T, s MetadataStore, nodeID string) {
	t.Helper()
	n, rev, err := s.GetNode("s1", nodeID)
	if err != nil {
		t.Fatalf("GetNode %s: %v", nodeID, err)
	}
	n.Trashed, n.Purging = true, true
	if err := s.PutNode(n, rev); err != nil {
		t.Fatalf("PutNode %s: %v", nodeID, err)
	}
}

// youngEntry dates an entry now, inside the GC minimum age.
func youngEntry(t *testing.T, s MetadataStore, key string) {
	t.Helper()
	item, _, err := s.GetTrash("s1", key)
	if err != nil {
		t.Fatalf("GetTrash %s: %v", key, err)
	}
	cp := *item
	cp.DeletionTime = time.Now().Unix()
	if err := s.PutTrash(&cp); err != nil {
		t.Fatalf("PutTrash %s: %v", key, err)
	}
}

// markObserverStore attempts a restore's record write at a revision read before
// the purge when the destruction first reads the folder's children, and keeps
// the answer.
type markObserverStore struct {
	MetadataStore
	once sync.Once
	rev  uint64
	got  error
}

func (s *markObserverStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	if parentID == "F" {
		s.once.Do(func() {
			n := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
			s.got = s.MetadataStore.PutNode(&n, s.rev)
		})
	}
	return s.MetadataStore.GetChildren(spaceID, parentID)
}

// The purge marks the folder's record before destroying: a restore's record
// write at the revision it read before the purge fails its CAS instead of
// landing under the destruction.
func TestPurgeFolder_MarksTheRecordBeforeDestroying_RestoreWriteFails(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	_, rev, err := s.GetNode("s1", "F")
	if err != nil {
		t.Fatalf("GetNode F: %v", err)
	}
	obs := &markObserverStore{MetadataStore: s, rev: rev}

	perr := testDriverWithStore(t, obs, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, live, _, _, kept := folderState(s, blob, blobKey)
	t.Logf("purge: err=%v restoreWrite=%v folderLive=%v blob=%v", perr, obs.got, live, kept)
	if perr != nil || live || kept {
		t.Fatalf("purge err=%v live=%v blob=%v; want the folder destroyed", perr, live, kept)
	}
	if !errors.Is(obs.got, ErrCASConflict) {
		t.Errorf("a restore's record write at the pre-purge revision = %v, want ErrCASConflict (the mark bumped the record)", obs.got)
	}
}

// tombstoneObserverStore attempts a restore's create of the file's record when
// the destruction first lists the file's versions, and keeps the answer.
type tombstoneObserverStore struct {
	MetadataStore
	once sync.Once
	got  error
}

func (s *tombstoneObserverStore) ListVersions(spaceID, nodeID string) ([]*VersionEntry, error) {
	if nodeID == "f1" {
		s.once.Do(func() {
			n := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
			s.got = s.MetadataStore.PutNode(&n, 0)
		})
	}
	return s.MetadataStore.ListVersions(spaceID, nodeID)
}

// A file's record went with its delete, so the purge creates it marked before
// destroying the blob: a restore's create of the record fails, and the record
// goes with the blob.
func TestPurgeFile_CreatesAMarkedRecordBeforeDestroying_RestoreCreateFails(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	obs := &tombstoneObserverStore{MetadataStore: s}

	perr := testDriverWithStore(t, obs, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("purge: err=%v restoreCreate=%v linked=%v live=%v listed=%v blob=%v", perr, obs.got, linked, live, listed, kept)
	if perr != nil || linked || live || listed || kept {
		t.Fatalf("purge err=%v linked=%v live=%v listed=%v blob=%v; want the file destroyed and no record left", perr, linked, live, listed, kept)
	}
	if !errors.Is(obs.got, ErrCASConflict) {
		t.Errorf("a restore's record create during the purge = %v, want ErrCASConflict (the marked record was in place)", obs.got)
	}
}

// A folder record a purge marked is the purge's: the restore answers NotFound
// and links nothing.
func TestFolderRestore_RecordMarkedByAPurge_RefusesNotFound(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	markRecord(t, s, "F")

	err := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	linked, live, _, _, kept := folderState(s, blob, blobKey)
	_, _, terr := s.GetTrash("s1", "tF")
	if !isNotFound(err) || linked || !live || !kept || terr != nil {
		t.Fatalf("err=%v linked=%v live=%v blob=%v listed=%v; want NotFound, nothing linked, the entry listed", err, linked, live, kept, terr == nil)
	}
}

// A file record a purge created marked is the purge's: the restore answers
// NotFound, links nothing and leaves the record to the purge.
func TestFileRestore_RecordMarkedByAPurge_RefusesNotFound(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	tomb := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain", Trashed: true, Purging: true}
	if err := s.PutNode(&tomb, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}

	err := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	n, _, _ := s.GetNode("s1", "f1")
	if !isNotFound(err) || linked || !live || !listed || !kept || n == nil || !n.Purging {
		t.Fatalf("err=%v linked=%v live=%v listed=%v blob=%v marked=%v; want NotFound and the marked record untouched", err, linked, live, listed, kept, n != nil && n.Purging)
	}
}

// A folder record another restore already un-trashed at another path is that
// restore's: a restore to the original path answers AlreadyExists and links
// nothing, so the item is never in the tree twice with one link for a later
// purge to destroy.
func TestFolderRestore_RecordRestoredAtAnotherPath_RefusesAlreadyExists(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	seedDir(t, s, "s1", "dir")
	linkChild(t, s, "s1", "root", "dir", "dir")
	n, rev, err := s.GetNode("s1", "F")
	if err != nil {
		t.Fatalf("GetNode F: %v", err)
	}
	n.ParentID, n.Name, n.Trashed = "dir", "F2", false
	if err := s.PutNode(n, rev); err != nil {
		t.Fatalf("PutNode F: %v", err)
	}
	linkChild(t, s, "s1", "dir", "F2", "F")

	err = testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	rch, _, _ := s.GetChildren("s1", "root")
	dch, _, _ := s.GetChildren("s1", "dir")
	_, _, terr := s.GetTrash("s1", "tF")
	if _, ok := err.(errtypes.AlreadyExists); !ok || rch["F"] != "" || dch["F2"] != "F" || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) root map=%v dir map=%v listed=%v; want AlreadyExists, the node linked only at dir/F2, the entry listed", err, err, rch, dch, terr == nil)
	}
}

// recordAppearsStore writes a restore's record of the file right before the
// purge's marked create, so the create meets a record that appeared since the
// leader read.
type recordAppearsStore struct {
	MetadataStore
	once sync.Once
}

func (s *recordAppearsStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "f1" && n.Purging && expectedRev == 0 {
		s.once.Do(func() {
			r := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
			_ = s.MetadataStore.PutNode(&r, 0)
		})
	}
	return s.MetadataStore.PutNode(n, expectedRev)
}

// A file record that appeared between the leader read and the purge's marked
// create is a restore's: the purge yields, re-arms the entry, counts
// restore-in-flight and destroys nothing.
func TestPurgeFile_RecordAppearedBeforeTheMark_YieldsToTheRestore(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	before := skipCount(t, reasonRestoreInFlight)

	perr := testDriverWithStore(t, &recordAppearsStore{MetadataStore: s}, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	_, live, listed, kept := fileState(s, blob, "t1", blobKey)
	n, _, _ := s.GetNode("s1", "f1")
	t.Logf("purge: err=%v live=%v listed=%v blob=%v marked=%v skipped=%v", perr, live, listed, kept, n != nil && n.Purging, skipCount(t, reasonRestoreInFlight)-before)
	if _, ok := perr.(errtypes.Aborted); !ok || !live || !listed || !kept || n == nil || n.Purging {
		t.Fatalf("err=%v (%T) live=%v listed=%v blob=%v marked=%v; want Aborted, the record and blob kept unmarked, the entry re-armed", perr, perr, live, listed, kept, n != nil && n.Purging)
	}
	if d := skipCount(t, reasonRestoreInFlight) - before; d != 1 {
		t.Errorf("restore-in-flight delta = %v, want 1", d)
	}
}

// restoreLandsStore completes a folder restore (record un-trashed at the
// original path, linked under root) right before the purge's mark write.
type restoreLandsStore struct {
	MetadataStore
	t    *testing.T
	once sync.Once
}

func (s *restoreLandsStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "F" && n.Purging {
		s.once.Do(func() {
			live, rev, err := s.MetadataStore.GetNode("s1", "F")
			if err != nil {
				s.t.Errorf("GetNode F: %v", err)
				return
			}
			live.Trashed = false
			if err := s.MetadataStore.PutNode(live, rev); err != nil {
				s.t.Errorf("PutNode F: %v", err)
			}
			linkChild(s.t, s.MetadataStore, "s1", "root", "F", "F")
		})
	}
	return s.MetadataStore.PutNode(n, expectedRev)
}

// A restore whose record write and link land between the purge's leader read
// and its mark owns the item: the mark's CAS retries onto the un-trashed
// record, the read after the mark sees the link, the mark is reverted, the
// young entry re-armed and nothing destroyed.
func TestPurgeFolder_RestoreLandsBeforeTheMark_YieldsAndKeepsTheContent(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	youngEntry(t, s, "tF")
	before := skipCount(t, reasonYoung)

	perr := testDriverWithStore(t, &restoreLandsStore{MetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	linked, live, childrenKept, childLive, kept := folderState(s, blob, blobKey)
	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v linked=%v live=%v children=%v child=%v blob=%v marked=%v trashed=%v listed=%v young=%v", perr, linked, live, childrenKept, childLive, kept, n != nil && n.Purging, n != nil && n.Trashed, terr == nil, skipCount(t, reasonYoung)-before)
	if _, ok := perr.(errtypes.Aborted); !ok || !linked || !live || !childrenKept || !childLive || !kept || terr != nil {
		t.Fatalf("err=%v (%T) linked=%v live=%v children=%v child=%v blob=%v listed=%v; want Aborted, everything kept, the entry re-armed", perr, perr, linked, live, childrenKept, childLive, kept, terr == nil)
	}
	if n.Purging || n.Trashed {
		t.Errorf("record after the yield: purging=%v trashed=%v, want the mark reverted and the record un-trashed", n.Purging, n.Trashed)
	}
	if d := skipCount(t, reasonYoung) - before; d != 1 {
		t.Errorf("live-linked-young delta = %v, want 1", d)
	}
}

// --- the lost entry delete, decided at the leader ---

// purgeRearmStore scripts a purge that claimed the entry, found the item live
// and re-armed it before the restore's conditioned delete: the delete loses
// the revision to the re-armed entry.
type purgeRearmStore struct {
	MetadataStore
	once sync.Once
}

func (s *purgeRearmStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	raced := false
	s.once.Do(func() {
		item, _, err := s.MetadataStore.GetTrash(spaceID, key)
		if err != nil {
			return
		}
		cp := *item
		_ = s.MetadataStore.DeleteTrash(spaceID, key, 0)
		_ = s.MetadataStore.CreateTrash(&cp)
		raced = true
	})
	if raced {
		return ErrCASConflict
	}
	return s.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// A restore whose entry delete lost its revision to a purge's re-arm (the
// purge found the item live and linked) is complete: it answers success and
// drops the re-armed entry.
func TestFileRestore_LostDeleteToAPurgeRearm_SucceedsAndDropsTheEntry(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	rootBefore := rootSizeOn(t, s)

	err := testDriverWithStore(t, &purgeRearmStore{MetadataStore: s}, blob).RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("restore: err=%v linked=%v live=%v listed=%v blob=%v root %d->%d", err, linked, live, listed, kept, rootBefore, rootSizeOn(t, s))
	if err != nil || !linked || !live || listed || !kept {
		t.Fatalf("err=%v linked=%v live=%v listed=%v blob=%v; want success, the item restored and the re-armed entry gone", err, linked, live, listed, kept)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 15 {
		t.Errorf("root size delta = %d, want 15", got)
	}
}

// deleteAgainStore scripts another restore winning the entry and the item
// being deleted again before this restore's conditioned delete: the name
// gone, the record gone, the size the delete detached subtracted, a newer
// entry listed under the same key.
type deleteAgainStore struct {
	MetadataStore
	t    *testing.T
	once sync.Once
}

func (s *deleteAgainStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	raced := false
	s.once.Do(func() {
		children, rev, _ := s.MetadataStore.GetChildren("s1", "root")
		delete(children, "a.txt")
		if err := s.MetadataStore.PutChildren("s1", "root", children, rev); err != nil {
			s.t.Errorf("PutChildren root: %v", err)
		}
		_ = s.MetadataStore.DeleteNode("s1", "f1")
		setNodeSize(s.t, s.MetadataStore, "s1", "root", rootSizeOn(s.t, s.MetadataStore)-15)
		item, _, err := s.MetadataStore.GetTrash(spaceID, key)
		if err != nil {
			s.t.Errorf("GetTrash: %v", err)
			return
		}
		newer := *item
		newer.DeletionTime = item.DeletionTime + 1
		_ = s.MetadataStore.PutTrash(&newer)
		raced = true
	})
	if raced {
		return ErrCASConflict
	}
	return s.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// A restore whose entry delete lost its revision to a newer delete of the
// restored item takes nothing back and subtracts nothing (the delete did
// both) and leaves the newer entry.
func TestFileRestore_LostDeleteToADeleteAgain_SubtractsNothingAndKeepsTheNewerEntry(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	setNodeSize(t, s, "s1", "root", 50) // a sibling's size: a double subtraction would show below the clamp at zero
	rootBefore := rootSizeOn(t, s)

	err := testDriverWithStore(t, &deleteAgainStore{MetadataStore: s, t: t}, blob).RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	entry, _, _ := s.GetTrash("s1", "t1")
	t.Logf("restore: err=%v linked=%v live=%v listed=%v blob=%v root %d->%d", err, linked, live, listed, kept, rootBefore, rootSizeOn(t, s))
	if !isNotFound(err) || linked || live || !listed || !kept || entry == nil || entry.DeletionTime != 1 {
		t.Fatalf("err=%v linked=%v live=%v listed=%v blob=%v entry=%+v; want NotFound and the newer entry kept", err, linked, live, listed, kept, entry)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 0 {
		t.Errorf("root size delta = %d, want 0 (the delete subtracted what the restore added)", got)
	}
}

// purgeMarkStore scripts a purge that marked the folder's record after the
// restore's write and before the restore's conditioned delete.
type purgeMarkStore struct {
	MetadataStore
	t    *testing.T
	once sync.Once
}

func (s *purgeMarkStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	raced := false
	s.once.Do(func() {
		markRecord(s.t, s.MetadataStore, "F")
		raced = true
	})
	if raced {
		return ErrCASConflict
	}
	return s.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// A folder restore whose entry delete lost its revision to a purge that marked
// the record takes its name back with the size it added and leaves the record
// to the purge.
func TestFolderRestore_LostDeleteToAPurgeMark_TakesTheNameBack(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := trashedFolderOnStore(t, s, blob)
	rootBefore := rootSizeOn(t, s)

	err := testDriverWithStore(t, &purgeMarkStore{MetadataStore: s, t: t}, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	rch, _, _ := s.GetChildren("s1", "root")
	n, _, _ := s.GetNode("s1", "F")
	if !isNotFound(err) || rch["F"] != "" || n == nil || !n.Purging || n.ETag == "" {
		t.Fatalf("err=%v root map=%v marked=%v etag=%q; want NotFound, the name taken back, the purge's mark kept and the record as the restore wrote it (no undo)", err, rch, n != nil && n.Purging, n.ETag)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 0 {
		t.Errorf("root size delta = %d, want 0 (the link's size taken back)", got)
	}
}

// dropOwnTrashEntry removes the entry a purge re-armed and only that one: a
// newer delete's entry under the same key has another deletion time.
func TestDropOwnTrashEntry_LeavesANewerEntry(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	trashedFileOnStore(t, s, blob)
	d := testDriverWithStore(t, s, blob)
	item, _, err := s.GetTrash("s1", "t1")
	if err != nil {
		t.Fatalf("GetTrash: %v", err)
	}
	own := *item
	newer := *item
	newer.DeletionTime = item.DeletionTime + 1
	if err := s.PutTrash(&newer); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}

	d.dropOwnTrashEntry("s1", "t1", &own)
	if _, _, err := s.GetTrash("s1", "t1"); err != nil {
		t.Fatalf("the newer entry was dropped: %v", err)
	}
	d.dropOwnTrashEntry("s1", "t1", &newer)
	if _, _, err := s.GetTrash("s1", "t1"); err == nil {
		t.Fatal("the own entry was not dropped")
	}
}

// --- the mark's edges: a vanished record, a landed write that errored, a late delete-again ---

// vanishingRecordStore: the first mark write of the file's record finds the record gone (a
// restore's undo removed it), and a restore's create is attempted once the destruction begins.
type vanishingRecordStore struct {
	MetadataStore
	gone, create sync.Once
	got          error
}

func (s *vanishingRecordStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "f1" && n.Purging && expectedRev != 0 {
		s.gone.Do(func() { _ = s.MetadataStore.DeleteNode("s1", "f1") })
	}
	return s.MetadataStore.PutNode(n, expectedRev)
}

func (s *vanishingRecordStore) ListVersions(spaceID, nodeID string) ([]*VersionEntry, error) {
	if nodeID == "f1" {
		s.create.Do(func() {
			r := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
			s.got = s.MetadataStore.PutNode(&r, 0)
		})
	}
	return s.MetadataStore.ListVersions(spaceID, nodeID)
}

// A record that went between the leader read and the mark is created marked instead: the
// destruction never runs without a marked record, so a restore's create still fails.
func TestPurgeFile_RecordVanishedBeforeTheMark_CreatesTheMarkedRecord(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	left := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&left, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	obs := &vanishingRecordStore{MetadataStore: s}

	perr := testDriverWithStore(t, obs, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	_, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("purge: err=%v restoreCreate=%v live=%v listed=%v blob=%v", perr, obs.got, live, listed, kept)
	if perr != nil || live || listed || kept {
		t.Fatalf("purge err=%v live=%v listed=%v blob=%v; want the file destroyed", perr, live, listed, kept)
	}
	if !errors.Is(obs.got, ErrCASConflict) {
		t.Errorf("a restore's create during the purge = %v, want ErrCASConflict (a marked record was in place)", obs.got)
	}
}

// landedMarkErrStore passes the mark write through and answers an error once.
type landedMarkErrStore struct {
	MetadataStore
	once sync.Once
}

func (s *landedMarkErrStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.MetadataStore.PutNode(n, expectedRev)
	if err == nil && n.ID == "F" && n.Purging {
		fired := false
		s.once.Do(func() { fired = true })
		if fired {
			return errStoreFault
		}
	}
	return err
}

// A mark write that answered an error but landed is reverted: the re-armed item stays
// restorable.
func TestPurgeFolder_MarkWriteErrorThatLanded_IsReverted(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)

	perr := testDriverWithStore(t, &landedMarkErrStore{MetadataStore: s}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v marked=%v trashed=%v listed=%v blob=%v", perr, n != nil && n.Purging, n != nil && n.Trashed, terr == nil, hasBlob(blob, blobKey))
	if perr == nil || n == nil || n.Purging || !n.Trashed || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v marked=%v listed=%v blob=%v; want the error, the mark reverted, the entry re-armed, the content kept", perr, n != nil && n.Purging, terr == nil, hasBlob(blob, blobKey))
	}
	if rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil); rerr != nil {
		t.Errorf("restore after the failed purge: %v, want success", rerr)
	}
}

// blobRefObserverStore reads the file's record when the destruction begins.
type blobRefObserverStore struct {
	MetadataStore
	once sync.Once
	rec  *NodeEntry
}

func (s *blobRefObserverStore) ListVersions(spaceID, nodeID string) ([]*VersionEntry, error) {
	if nodeID == "f1" {
		s.once.Do(func() { s.rec, _, _ = s.MetadataStore.GetNode("s1", "f1") })
	}
	return s.MetadataStore.ListVersions(spaceID, nodeID)
}

// The record a file purge creates keeps the blob reference: the claim took the entry, the only
// other one, so the sweep never sees the blob unreferenced while the guard still decides.
func TestPurgeFile_MarkedRecordKeepsTheBlobReference(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := trashedFileOnStore(t, s, blob)
	obs := &blobRefObserverStore{MetadataStore: s}

	perr := testDriverWithStore(t, obs, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	if perr != nil || obs.rec == nil || !obs.rec.Purging || obs.rec.BlobID != "blob-f1" || obs.rec.BlobSize != 15 {
		t.Fatalf("err=%v record during the destruction=%+v; want a marked record that still names the blob", perr, obs.rec)
	}
}

// restoreLandsThenStepsBackStore: a folder restore's write and link land right before the
// purge's mark, and the restore takes its name back as soon as the mark is read.
type restoreLandsThenStepsBackStore struct {
	*mockMetadataStore
	t      *testing.T
	landed sync.Once
	marked bool
	back   sync.Once
}

func (s *restoreLandsThenStepsBackStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "F" && n.Purging {
		s.landed.Do(func() {
			live, rev, err := s.mockMetadataStore.GetNode("s1", "F")
			if err != nil {
				s.t.Errorf("GetNode F: %v", err)
				return
			}
			live.Trashed = false
			if err := s.mockMetadataStore.PutNode(live, rev); err != nil {
				s.t.Errorf("PutNode F: %v", err)
			}
			linkChild(s.t, s.mockMetadataStore, "s1", "root", "F", "F")
		})
	}
	err := s.mockMetadataStore.PutNode(n, expectedRev)
	if err == nil && n.ID == "F" && n.Purging {
		s.marked = true
	}
	return err
}

func (s *restoreLandsThenStepsBackStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	if s.marked && parentID == "root" && name == "F" {
		fired := false
		s.back.Do(func() { fired = true })
		if fired {
			// The purge's read after the mark sees the link; the restore then reads the mark
			// and takes its name back.
			s.mockMetadataStore.mu.Lock()
			delete(s.mockMetadataStore.children["s1.root"], "F")
			s.mockMetadataStore.mu.Unlock()
			return "F", true, nil
		}
	}
	return s.mockMetadataStore.ConfirmChildAuthoritative(spaceID, parentID, name)
}

// A yield to a restore that then took its name back on reading the mark leaves the item in the
// trash: the record unmarked and trashed, the entry re-armed even past the GC minimum age.
func TestPurgeFolder_YieldAfterTheRestoreTookItsNameBack_RearmsAndTrashes(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	before := skipCount(t, reasonRestoreInFlight)

	perr := testDriverWithStore(t, &restoreLandsThenStepsBackStore{mockMetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	linked, live, childrenKept, childLive, kept := folderState(s, blob, blobKey)
	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v linked=%v live=%v children=%v child=%v blob=%v marked=%v trashed=%v listed=%v skipped=%v", perr, linked, live, childrenKept, childLive, kept, n != nil && n.Purging, n != nil && n.Trashed, terr == nil, skipCount(t, reasonRestoreInFlight)-before)
	if _, ok := perr.(errtypes.Aborted); !ok || linked || !live || !childrenKept || !childLive || !kept || terr != nil {
		t.Fatalf("err=%v (%T) linked=%v live=%v children=%v child=%v blob=%v listed=%v; want Aborted, the content kept unlinked, the entry re-armed", perr, perr, linked, live, childrenKept, childLive, kept, terr == nil)
	}
	if n.Purging || !n.Trashed {
		t.Errorf("record after the yield: purging=%v trashed=%v, want the mark reverted and the record trashed", n.Purging, n.Trashed)
	}
	if d := skipCount(t, reasonRestoreInFlight) - before; d != 1 {
		t.Errorf("restore-in-flight delta = %v, want 1", d)
	}
}

// deleteAgainBeforeTheMarkStore: a newer delete's entry appears under the node id right before
// the purge's marked create.
type deleteAgainBeforeTheMarkStore struct {
	MetadataStore
	once sync.Once
}

func (s *deleteAgainBeforeTheMarkStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "f1" && n.Purging && expectedRev == 0 {
		s.once.Do(func() {
			node := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
			_ = s.MetadataStore.PutTrash(&TrashEntry{Key: "f1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", DeletionTime: time.Now().Unix(), Node: node})
		})
	}
	return s.MetadataStore.PutNode(n, expectedRev)
}

// A delete-again whose entry lands between the claim and the mark is seen after the mark: the
// purge reverts its mark, counts re-trashed and keeps the blob the newer entry names.
func TestPurgeFile_DeleteAgainBeforeTheMark_KeepsTheNewerEntrysBlob(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	before := skipCount(t, reasonRetrashed)

	perr := testDriverWithStore(t, &deleteAgainBeforeTheMarkStore{MetadataStore: s}, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	_, _, nerr := s.GetNode("s1", "f1")
	_, _, terr := s.GetTrash("s1", "f1")
	t.Logf("purge: err=%v record=%v newer entry=%v blob=%v retrashed=%v", perr, nerr == nil, terr == nil, hasBlob(blob, blobKey), skipCount(t, reasonRetrashed)-before)
	if _, ok := perr.(errtypes.Aborted); !ok || nerr == nil || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) record=%v newer entry=%v blob=%v; want Aborted, the marked record removed, the newer entry and its blob kept", perr, perr, nerr == nil, terr == nil, hasBlob(blob, blobKey))
	}
	if d := skipCount(t, reasonRetrashed) - before; d != 1 {
		t.Errorf("re-trashed delta = %v, want 1", d)
	}
}

// --- the settlement's edges: a temporary mark, a fresh record, a failed blob read ---

// temporaryMarkStore: the restore's conditioned delete loses to a purge that marked the record;
// the settlement's first leader read still sees the mark, the purge's revert lands before the
// next.
type temporaryMarkStore struct {
	MetadataStore
	t    *testing.T
	once sync.Once
}

func (s *temporaryMarkStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	raced := false
	s.once.Do(func() {
		markRecord(s.t, s.MetadataStore, "F")
		raced = true
	})
	if raced {
		return ErrCASConflict
	}
	return s.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

func (s *temporaryMarkStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	n, found, err := s.MetadataStore.GetNodeAuthoritative(spaceID, nodeID)
	if nodeID == "F" && found && n.Purging {
		// Answer the marked record this once; the purge's revert lands right after.
		rec, rev, gerr := s.MetadataStore.GetNode("s1", "F")
		if gerr == nil {
			rec.Purging, rec.Trashed = false, false
			_ = s.MetadataStore.PutNode(rec, rev)
		}
	}
	return n, found, err
}

// A settlement that reads a purging mark waits it out: a purge that finds the item linked after
// its mark reverts the mark, and the restore then answers success.
func TestFolderRestore_LostDeleteSeesATemporaryMark_WaitsForTheYield(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)

	err := testDriverWithStore(t, &temporaryMarkStore{MetadataStore: s, t: t}, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	linked, live, _, _, kept := folderState(s, blob, blobKey)
	n, _, _ := s.GetNode("s1", "F")
	if err != nil || !linked || !live || !kept || n.Trashed || n.Purging {
		t.Fatalf("err=%v linked=%v live=%v blob=%v trashed=%v marked=%v; want success with the item linked and un-trashed", err, linked, live, kept, n.Trashed, n.Purging)
	}
}

// A duplicate restore of an old-format entry takes the fresh record over (a new etag); the loser
// sees a record that is no longer its own and leaves the winner's item in place.
func TestFolderRestore_OldFormatDuplicate_LoserKeepsTheWinnersRecord(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	seedSpaceOnStore(t, s, "s1", "root")
	snapshot := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutTrash(&TrashEntry{Key: "tF", NodeID: "F", SpaceID: "s1", OriginalPath: "/F", Node: snapshot}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}

	err := testDriverWithStore(t, &secondRestoreStore{mockMetadataStore: s, blob: blob, t: t}, blob).RestoreRecycleItem(testContext(), spaceRefS1(), "tF", "", nil)

	rch, _, _ := s.GetChildren("s1", "root")
	n, _, nerr := s.GetNode("s1", "F")
	_, mrev, _ := s.GetChildren("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	if err != nil || rch["F"] != "F" || nerr != nil || n.Trashed || mrev == 0 || terr == nil {
		t.Fatalf("err=%v map=%v record=%v trashed=%v children map=%v listed=%v; want success, the folder linked with its record and map, the entry gone", err, rch, nerr == nil, n != nil && n.Trashed, mrev != 0, terr == nil)
	}
}

// purgedBeforeTheReadStore: the restore's first record read finds the folder gone, a purge
// having completed between the entry read and the record read.
type purgedBeforeTheReadStore struct {
	MetadataStore
	once sync.Once
}

func (s *purgedBeforeTheReadStore) GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error) {
	if nodeID == "F" {
		s.once.Do(func() {
			_ = s.MetadataStore.DeleteNode("s1", "F")
			_ = s.MetadataStore.DeleteChildren("s1", "F")
			_, _ = s.MetadataStore.ClaimTrash("s1", "tF")
		})
	}
	return s.MetadataStore.GetNode(spaceID, nodeID)
}

// A folder whose purge completed between the entry read and the record read is recreated fresh
// and empty by the restore; the lost entry delete then undoes that record: nothing is left and
// the restore answers NotFound instead of success with an empty folder.
func TestFolderRestore_PurgeCompletedBeforeTheRead_AnswersNotFoundAndLeavesNothing(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := trashedFolderOnStore(t, s, blob)

	err := testDriverWithStore(t, &purgedBeforeTheReadStore{MetadataStore: s}, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	rch, _, _ := s.GetChildren("s1", "root")
	_, _, nerr := s.GetNode("s1", "F")
	_, mrev, _ := s.GetChildren("s1", "F")
	if !isNotFound(err) || rch["F"] != "" || nerr == nil || mrev != 0 {
		t.Fatalf("err=%v map=%v record=%v children map=%v; want NotFound and nothing left of the folder", err, rch, nerr == nil, mrev != 0)
	}
}

// statErrBlob answers every Stat with one error.
type statErrBlob struct {
	BlobStore
	err error
}

func (b *statErrBlob) Stat(ctx context.Context, key string) (int64, error) { return 0, b.err }

// A blob read that fails decides nothing: the settlement returns the error and leaves the link,
// the record and the size for the retry.
func TestFileRestore_LostDelete_BlobReadFails_ReturnsTheErrorAndKeepsTheItem(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	rootBefore := rootSizeOn(t, s)
	d := testDriverWithStore(t, &purgeRearmStore{MetadataStore: s}, blob)
	d.blob = &statErrBlob{BlobStore: blob, err: errStoreFault}

	err := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	t.Logf("restore: err=%v linked=%v live=%v listed=%v blob=%v root %d->%d", err, linked, live, listed, kept, rootBefore, rootSizeOn(t, s))
	if err == nil || isNotFound(err) || !linked || !live || !listed || !kept {
		t.Fatalf("err=%v linked=%v live=%v listed=%v blob=%v; want the read error, the item linked and live, the re-armed entry kept", err, linked, live, listed, kept)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 15 {
		t.Errorf("root size delta = %d, want 15 (nothing taken back)", got)
	}
}

// A trashed mark on a folder its own parent lists at the leader is stale: a restore to another
// path refuses, so the item is never linked twice.
func TestFolderRestore_StaleMarkOnALinkedFolderElsewhere_RefusesAlreadyExists(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	seedDir(t, s, "s1", "dir")
	linkChild(t, s, "s1", "root", "dir", "dir")
	n, rev, err := s.GetNode("s1", "F")
	if err != nil {
		t.Fatalf("GetNode F: %v", err)
	}
	n.ParentID, n.Name = "dir", "F2"
	if err := s.PutNode(n, rev); err != nil {
		t.Fatalf("PutNode F: %v", err)
	}
	linkChild(t, s, "s1", "dir", "F2", "F")

	err = testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	rch, _, _ := s.GetChildren("s1", "root")
	dch, _, _ := s.GetChildren("s1", "dir")
	_, _, terr := s.GetTrash("s1", "tF")
	if _, ok := err.(errtypes.AlreadyExists); !ok || rch["F"] != "" || dch["F2"] != "F" || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) root map=%v dir map=%v listed=%v; want AlreadyExists, the node linked only at dir/F2, the entry listed", err, err, rch, dch, terr == nil)
	}
}

// dropOwnTrashEntry tells a re-delete within the same second from the re-armed entry by the
// nanosecond stamp.
func TestDropOwnTrashEntry_LeavesAReDeleteInTheSameSecond(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	trashedFileOnStore(t, s, blob)
	d := testDriverWithStore(t, s, blob)
	item, _, err := s.GetTrash("s1", "t1")
	if err != nil {
		t.Fatalf("GetTrash: %v", err)
	}
	own := *item
	own.DeletedAtNanos = 1
	redelete := *item
	redelete.DeletedAtNanos = 2
	if err := s.PutTrash(&redelete); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}

	d.dropOwnTrashEntry("s1", "t1", &own)
	if _, _, err := s.GetTrash("s1", "t1"); err != nil {
		t.Fatalf("the re-delete's entry was dropped: %v", err)
	}
	d.dropOwnTrashEntry("s1", "t1", &redelete)
	if _, _, err := s.GetTrash("s1", "t1"); err == nil {
		t.Fatal("the own entry was not dropped")
	}
}

// Delete stamps the entry with nanoseconds, so two deletes of one node within a second differ.
func TestDelete_StampsTheEntryWithNanos(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	liveFileOnStore(t, s, blob)
	d := testDriverWithStore(t, s, blob)

	if err := d.Delete(testContext(), nodeRefS1("f1")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	entry, _, err := s.GetTrash("s1", "f1")
	if err != nil || entry.DeletedAtNanos == 0 || entry.DeletedAtNanos/1e9 != entry.DeletionTime {
		t.Fatalf("entry=%+v err=%v; want a nanosecond stamp in the deletion second", entry, err)
	}
}

// --- the mark and its revert read the leader; an abort leaves the record trashed ---

// staleRecordStore serves the folder's record from a view taken right before the mark to every
// direct read, as a replica trailing the mark would, while leader reads stay current; the mark's
// write also lets a newer delete's entry appear under the node id.
type staleRecordStore struct {
	MetadataStore
	once  sync.Once
	stale *NodeEntry
	rev   uint64
}

func (s *staleRecordStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "F" && n.Purging {
		s.once.Do(func() {
			s.stale, s.rev, _ = s.MetadataStore.GetNode("s1", "F")
			_ = s.MetadataStore.PutTrash(&TrashEntry{Key: "F", NodeID: "F", SpaceID: "s1", OriginalPath: "/F", DeletionTime: time.Now().Unix(), Node: *s.stale})
		})
	}
	return s.MetadataStore.PutNode(n, expectedRev)
}

func (s *staleRecordStore) GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error) {
	if nodeID == "F" && s.stale != nil {
		cp := *s.stale
		return &cp, s.rev, nil
	}
	return s.MetadataStore.GetNode(spaceID, nodeID)
}

// The revert of a mark decides at the leader: a replica still showing the record unmarked does
// not keep the mark in place, so the re-trashed item stays restorable.
func TestPurgeFolder_RevertReadsTheLeader_StaleReplicaKeepsNoMark(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)

	perr := testDriverWithStore(t, &staleRecordStore{MetadataStore: s}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "F")
	t.Logf("purge: err=%v marked=%v newer entry=%v blob=%v", perr, n != nil && n.Purging, terr == nil, hasBlob(blob, blobKey))
	if _, ok := perr.(errtypes.Aborted); !ok || n == nil || n.Purging || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) marked=%v newer entry=%v blob=%v; want Aborted, the mark reverted at the leader, the newer entry and content kept", perr, perr, n != nil && n.Purging, terr == nil, hasBlob(blob, blobKey))
	}
}

// staleRevisionViewStore serves every direct read of the folder's record at a revision the
// leader never held (a replica trailing a prior write) and attempts a restore's record write at
// the pre-purge revision when the destruction begins.
type staleRevisionViewStore struct {
	MetadataStore
	once sync.Once
	rev  uint64
	got  error
}

func (s *staleRevisionViewStore) GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error) {
	n, rev, err := s.MetadataStore.GetNode(spaceID, nodeID)
	if err == nil && nodeID == "F" {
		rev += 1000
	}
	return n, rev, err
}

func (s *staleRevisionViewStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	if parentID == "F" {
		s.once.Do(func() {
			n := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
			s.got = s.MetadataStore.PutNode(&n, s.rev)
		})
	}
	return s.MetadataStore.GetChildren(spaceID, parentID)
}

// The mark decides at the leader: a replica serving a stale revision does not make the mark's
// write fail its CAS, so the purge marks and destroys and a restore's record write at the
// pre-purge revision still fails.
func TestPurgeFolder_MarkReadsTheLeader_StaleReplicaRevision_StillMarks(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	_, rev, err := s.GetNode("s1", "F")
	if err != nil {
		t.Fatalf("GetNode F: %v", err)
	}
	obs := &staleRevisionViewStore{MetadataStore: s, rev: rev}

	perr := testDriverWithStore(t, obs, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, live, _, _, kept := folderState(s, blob, blobKey)
	t.Logf("purge: err=%v restoreWrite=%v folderLive=%v blob=%v", perr, obs.got, live, kept)
	if perr != nil || live || kept {
		t.Fatalf("purge err=%v live=%v blob=%v; want the folder destroyed", perr, live, kept)
	}
	if !errors.Is(obs.got, ErrCASConflict) {
		t.Errorf("a restore's record write at the pre-purge revision = %v, want ErrCASConflict (the mark was written at the leader)", obs.got)
	}
}

// revertReadFailsStore: a folder restore lands before the mark, and the leader read inside the
// mark's revert fails.
type revertReadFailsStore struct {
	*mockMetadataStore
	t        *testing.T
	landed   sync.Once
	marked   bool
	confirms int
}

func (s *revertReadFailsStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.ID == "F" && n.Purging {
		s.landed.Do(func() {
			live, rev, err := s.mockMetadataStore.GetNode("s1", "F")
			if err != nil {
				s.t.Errorf("GetNode F: %v", err)
				return
			}
			live.Trashed = false
			if err := s.mockMetadataStore.PutNode(live, rev); err != nil {
				s.t.Errorf("PutNode F: %v", err)
			}
			linkChild(s.t, s.mockMetadataStore, "s1", "root", "F", "F")
		})
	}
	err := s.mockMetadataStore.PutNode(n, expectedRev)
	if err == nil && n.ID == "F" && n.Purging {
		s.marked = true
	}
	return err
}

func (s *revertReadFailsStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	if s.marked && parentID == "root" && name == "F" {
		s.confirms++
		if s.confirms == 2 {
			return "", false, errStoreFault
		}
	}
	return s.mockMetadataStore.ConfirmChildAuthoritative(spaceID, parentID, name)
}

// A yield whose revert cannot read the leader re-arms with the read error, keeps the trashed
// state the mark read and leaves the restored folder linked and un-trashed.
func TestPurgeFolder_YieldWithAFailedLeaderRead_RearmsWithTheError(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	before := skipCount(t, reasonLeader)

	perr := testDriverWithStore(t, &revertReadFailsStore{mockMetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	linked, live, _, _, kept := folderState(s, blob, blobKey)
	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v linked=%v live=%v blob=%v marked=%v trashed=%v listed=%v leader-error=%v", perr, linked, live, kept, n != nil && n.Purging, n != nil && n.Trashed, terr == nil, skipCount(t, reasonLeader)-before)
	if perr == nil || isNotFound(perr) || !linked || !live || !kept || terr != nil || n.Purging || n.Trashed {
		t.Fatalf("err=%v linked=%v live=%v blob=%v listed=%v marked=%v trashed=%v; want the read error, the entry re-armed, the folder linked and un-trashed", perr, linked, live, kept, terr == nil, n.Purging, n.Trashed)
	}
	if _, ok := perr.(errtypes.Aborted); ok {
		t.Errorf("err=%v is Aborted, want the leader read error", perr)
	}
	if d := skipCount(t, reasonLeader) - before; d != 1 {
		t.Errorf("leader-error delta = %v, want 1", d)
	}
}

// landedMarkErrReadFailsStore passes the mark write through, answers an error, and fails every
// leader read of the record for a while.
type landedMarkErrReadFailsStore struct {
	MetadataStore
	once  sync.Once
	fails int
}

func (s *landedMarkErrReadFailsStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.MetadataStore.PutNode(n, expectedRev)
	if err == nil && n.ID == "F" && n.Purging {
		fired := false
		s.once.Do(func() { fired = true })
		if fired {
			s.fails = 5
			return errStoreFault
		}
	}
	return err
}

func (s *landedMarkErrReadFailsStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	if nodeID == "F" && s.fails > 0 {
		s.fails--
		return nil, false, errStoreFault
	}
	return s.MetadataStore.GetNodeAuthoritative(spaceID, nodeID)
}

// A mark write that answered an error is reverted even when the leader read that would confirm
// it fails too: the revert writes only where the leader shows the mark.
func TestPurgeFolder_MarkWriteErrorAndLeaderReadFails_StillReverts(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := trashedFolderOnStore(t, s, blob)

	perr := testDriverWithStore(t, &landedMarkErrReadFailsStore{MetadataStore: s}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	if perr == nil || n == nil || n.Purging || terr != nil {
		t.Fatalf("err=%v marked=%v listed=%v; want the error, the mark reverted, the entry re-armed", perr, n != nil && n.Purging, terr == nil)
	}
	if rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil); rerr != nil {
		t.Errorf("restore after the failed purge: %v, want success", rerr)
	}
}

// abortingPurgeStore hides the restore's link from the purge's two guard reads (before and after
// the mark) and shows it to any later read, and fails the child's leader read, so the purge
// marks, starts destroying and aborts with the link visible to its revert.
type abortingPurgeStore struct {
	MetadataStore
	confirms int
}

func (s *abortingPurgeStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	if parentID == "root" && name == "F" {
		s.confirms++
		if s.confirms <= 2 {
			return "", false, nil
		}
	}
	return s.MetadataStore.ConfirmChildAuthoritative(spaceID, parentID, name)
}

func (s *abortingPurgeStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	if nodeID == "fa" {
		return nil, false, errStoreFault
	}
	return s.MetadataStore.GetNodeAuthoritative(spaceID, nodeID)
}

// purgeAbortsUnderRestoreStore runs a purge that marks after the restore's write, misses the
// restore's link, starts destroying and aborts, right before the restore's conditioned delete.
type purgeAbortsUnderRestoreStore struct {
	*mockMetadataStore
	blob *mockBlobStore
	t    *testing.T
	once sync.Once
}

func (s *purgeAbortsUnderRestoreStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	raced := false
	s.once.Do(func() {
		if err := testDriverWithStore(s.t, &abortingPurgeStore{MetadataStore: s.mockMetadataStore}, s.blob).PurgeRecycleItem(testContext(), spaceRefS1(), key, ""); err == nil {
			s.t.Errorf("the purge inside the restore window answered success")
		}
		raced = true
	})
	if raced {
		return ErrCASConflict
	}
	return s.mockMetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// A purge that marked the folder after the restore's write, began destroying and aborted leaves
// the record trashed whatever the link: the restore's settlement takes its name back and answers
// NotFound instead of reporting a half-destroyed folder restored.
func TestFolderRestore_LostDeleteToAnAbortedPurge_TakesTheNameBack(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, _ := trashedFolderOnStore(t, s, blob)
	rootBefore := rootSizeOn(t, s)

	err := testDriverWithStore(t, &purgeAbortsUnderRestoreStore{mockMetadataStore: s, blob: blob, t: t}, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)

	rch, _, _ := s.GetChildren("s1", "root")
	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("restore: err=%v root map=%v trashed=%v marked=%v listed=%v root %d->%d", err, rch, n != nil && n.Trashed, n != nil && n.Purging, terr == nil, rootBefore, rootSizeOn(t, s))
	if !isNotFound(err) || rch["F"] != "" || n == nil || !n.Trashed || n.Purging || terr != nil {
		t.Fatalf("err=%v root map=%v trashed=%v marked=%v listed=%v; want NotFound, the name taken back, the record trashed and unmarked, the entry re-armed", err, rch, n != nil && n.Trashed, n != nil && n.Purging, terr == nil)
	}
	if got := rootSizeOn(t, s) - rootBefore; got != 0 {
		t.Errorf("root size delta = %d, want 0", got)
	}
}

// statFlakyBlob fails the first Stat calls, then answers from the store.
type statFlakyBlob struct {
	BlobStore
	fails int
}

func (b *statFlakyBlob) Stat(ctx context.Context, key string) (int64, error) {
	if b.fails > 0 {
		b.fails--
		return 0, errStoreFault
	}
	return b.BlobStore.Stat(ctx, key)
}

// A blob read that fails once is retried: the settlement still answers success.
func TestFileRestore_LostDelete_BlobReadFailsOnce_RetriesAndSucceeds(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	d := testDriverWithStore(t, &purgeRearmStore{MetadataStore: s}, blob)
	d.blob = &statFlakyBlob{BlobStore: blob, fails: 1}

	err := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)

	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	if err != nil || !linked || !live || listed || !kept {
		t.Fatalf("err=%v linked=%v live=%v listed=%v blob=%v; want success after the retried read", err, linked, live, listed, kept)
	}
}

// --- the mark's owner: a second purge re-marks, the first purge's revert leaves it ---

// remarkedUnderStore: once the purge's mark is written, the next leader read of the node-id entry
// finds a newer delete's entry and a mark re-written by another purge.
type remarkedUnderStore struct {
	MetadataStore
	t      *testing.T
	marked bool
	once   sync.Once
}

func (s *remarkedUnderStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.MetadataStore.PutNode(n, expectedRev)
	if err == nil && n.Purging && n.PurgeToken != "other" {
		s.marked = true
	}
	return err
}

func (s *remarkedUnderStore) GetTrashAuthoritative(spaceID, key string) (*TrashEntry, bool, error) {
	if s.marked {
		s.once.Do(func() {
			rec, rev, err := s.MetadataStore.GetNode("s1", key)
			if err != nil {
				s.t.Errorf("GetNode %s: %v", key, err)
				return
			}
			rec.Purging, rec.Trashed, rec.PurgeToken = true, true, "other"
			if err := s.MetadataStore.PutNode(rec, rev); err != nil {
				s.t.Errorf("re-mark %s: %v", key, err)
			}
			snapshot := *rec
			snapshot.Purging, snapshot.PurgeToken, snapshot.Trashed = false, "", false
			_ = s.MetadataStore.PutTrash(&TrashEntry{Key: key, NodeID: key, SpaceID: "s1", OriginalPath: "/" + key, DeletionTime: time.Now().Unix(), Node: snapshot})
		})
	}
	return s.MetadataStore.GetTrashAuthoritative(spaceID, key)
}

// A second purge that re-marked the folder's record owns the mark: the first purge's revert on
// its re-trashed yield leaves the mark and the token in place.
func TestPurgeFolder_RemarkedByAnotherPurge_TheRevertLeavesTheMark(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)

	perr := testDriverWithStore(t, &remarkedUnderStore{MetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "F")
	tok := ""
	if n != nil {
		tok = n.PurgeToken
	}
	t.Logf("purge: err=%v marked=%v token=%q newer entry=%v blob=%v", perr, n != nil && n.Purging, tok, terr == nil, hasBlob(blob, blobKey))
	if _, ok := perr.(errtypes.Aborted); !ok || n == nil || !n.Purging || tok != "other" || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) marked=%v token=%q newer entry=%v; want Aborted and the other purge's mark untouched", perr, perr, n != nil && n.Purging, tok, terr == nil)
	}
}

// A second purge that re-marked the created record owns it: the first purge's revert leaves the
// record in place instead of removing it.
func TestPurgeFile_CreatedRecordRemarkedByAnotherPurge_TheRevertLeavesIt(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)

	perr := testDriverWithStore(t, &remarkedUnderStore{MetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	n, _, _ := s.GetNode("s1", "f1")
	_, _, terr := s.GetTrash("s1", "f1")
	tok := ""
	if n != nil {
		tok = n.PurgeToken
	}
	t.Logf("purge: err=%v record=%v token=%q newer entry=%v blob=%v", perr, n != nil, tok, terr == nil, hasBlob(blob, blobKey))
	if _, ok := perr.(errtypes.Aborted); !ok || n == nil || !n.Purging || n.PurgeToken != "other" || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) record=%v newer entry=%v blob=%v; want Aborted and the other purge's created record untouched", perr, perr, n != nil, terr == nil, hasBlob(blob, blobKey))
	}
}

// tokenObserverStore reads the folder's record when the destruction begins.
type tokenObserverStore struct {
	MetadataStore
	once sync.Once
	rec  *NodeEntry
}

func (s *tokenObserverStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	if parentID == "F" {
		s.once.Do(func() { s.rec, _, _ = s.MetadataStore.GetNode("s1", "F") })
	}
	return s.MetadataStore.GetChildren(spaceID, parentID)
}

// A record another purge left marked (it crashed between its mark and its revert) is re-marked
// with this purge's own token and the destruction resumes.
func TestPurgeFolder_RecordAlreadyMarked_RemarksWithItsOwnTokenAndDestroys(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	n, rev, err := s.GetNode("s1", "F")
	if err != nil {
		t.Fatalf("GetNode F: %v", err)
	}
	n.Purging, n.PurgeToken = true, "stale"
	if err := s.PutNode(n, rev); err != nil {
		t.Fatalf("PutNode F: %v", err)
	}
	obs := &tokenObserverStore{MetadataStore: s}

	perr := testDriverWithStore(t, obs, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, live, _, _, kept := folderState(s, blob, blobKey)
	tok := ""
	if obs.rec != nil {
		tok = obs.rec.PurgeToken
	}
	t.Logf("purge: err=%v live=%v blob=%v token during destruction=%q", perr, live, kept, tok)
	if perr != nil || live || kept || obs.rec == nil || !obs.rec.Purging || tok == "stale" || tok == "" {
		t.Fatalf("err=%v live=%v blob=%v record during destruction=%+v; want the folder destroyed under this purge's own token", perr, live, kept, obs.rec)
	}
}

// remarkOnChildReadStore re-marks the folder's record with another purge's token at the first
// leader read of its child and fails that read, so the destruction aborts under a mark it no
// longer holds.
type remarkOnChildReadStore struct {
	MetadataStore
	t    *testing.T
	once sync.Once
}

func (s *remarkOnChildReadStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	if nodeID == "fa" {
		fired := false
		s.once.Do(func() {
			rec, rev, err := s.MetadataStore.GetNode("s1", "F")
			if err != nil {
				s.t.Errorf("GetNode F: %v", err)
				return
			}
			rec.PurgeToken = "other"
			if err := s.MetadataStore.PutNode(rec, rev); err != nil {
				s.t.Errorf("re-mark F: %v", err)
			}
			fired = true
		})
		if fired {
			return nil, false, errStoreFault
		}
	}
	return s.MetadataStore.GetNodeAuthoritative(spaceID, nodeID)
}

// An aborted destruction reverts its own mark only: a record another purge re-marked meanwhile
// keeps that purge's mark and token.
func TestPurgeFolder_AbortAfterARemark_LeavesTheOtherPurgesMark(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)

	perr := testDriverWithStore(t, &remarkOnChildReadStore{MetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	n, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	tok := ""
	if n != nil {
		tok = n.PurgeToken
	}
	t.Logf("purge: err=%v marked=%v token=%q listed=%v blob=%v", perr, n != nil && n.Purging, tok, terr == nil, hasBlob(blob, blobKey))
	if perr == nil || n == nil || !n.Purging || tok != "other" || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v marked=%v token=%q listed=%v; want the abort error, the other purge's mark untouched, the entry re-armed", perr, n != nil && n.Purging, tok, terr == nil)
	}
}

// newerEntryOnMarkStore writes a newer delete's entry under the node id right after the purge's
// mark write, so the post-mark re-trashed check yields.
type newerEntryOnMarkStore struct {
	MetadataStore
	once sync.Once
}

func (s *newerEntryOnMarkStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.MetadataStore.PutNode(n, expectedRev)
	if err == nil && n.ID == "f1" && n.Purging && n.PurgeToken != "stale" {
		s.once.Do(func() {
			snapshot := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
			_ = s.MetadataStore.PutTrash(&TrashEntry{Key: "f1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", DeletionTime: time.Now().Unix(), Node: snapshot})
		})
	}
	return err
}

// A record another purge created and left marked is re-marked by this purge; its yield then
// removes the record instead of leaving it behind unmarked and unlinked.
func TestPurgeFile_OvertakenCreatedRecord_TheRevertRemovesIt(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	left := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain", Trashed: true, Purging: true, PurgeToken: "stale", PurgeCreated: true}
	if err := s.PutNode(&left, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}

	perr := testDriverWithStore(t, &newerEntryOnMarkStore{MetadataStore: s}, blob).PurgeRecycleItem(testContext(), ref, "t1", "")

	_, _, nerr := s.GetNode("s1", "f1")
	_, _, terr := s.GetTrash("s1", "f1")
	t.Logf("purge: err=%v record=%v newer entry=%v blob=%v", perr, nerr == nil, terr == nil, hasBlob(blob, blobKey))
	if _, ok := perr.(errtypes.Aborted); !ok || nerr == nil || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) record=%v newer entry=%v blob=%v; want Aborted, the purge-created record removed, the newer entry and its blob kept", perr, perr, nerr == nil, terr == nil, hasBlob(blob, blobKey))
	}
}

// flaggedFolderRecord replaces the folder's record with one a purge created and left marked.
func flaggedFolderRecord(t *testing.T, s MetadataStore) {
	t.Helper()
	if err := s.DeleteNode("s1", "F"); err != nil {
		t.Fatalf("DeleteNode F: %v", err)
	}
	rec := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory", Trashed: true, Purging: true, PurgeToken: "stale", PurgeCreated: true}
	if err := s.PutNode(&rec, 0); err != nil {
		t.Fatalf("PutNode F: %v", err)
	}
}

// linkOnMarkStore links the folder under root right after the purge's mark write, as a stalled
// restore's link landing would.
type linkOnMarkStore struct {
	MetadataStore
	t    *testing.T
	once sync.Once
}

func (s *linkOnMarkStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.MetadataStore.PutNode(n, expectedRev)
	if err == nil && n.ID == "F" && n.Purging && n.PurgeToken != "stale" {
		s.once.Do(func() { linkChild(s.t, s.MetadataStore, "s1", "root", "F", "F") })
	}
	return err
}

// A purge-created record this purge re-marked, linked meanwhile, is removed by the yield and the
// item is not read as live: the entry is re-armed even past the GC minimum age.
func TestPurgeFolder_RemarkedCreatedRecordLinkedMeanwhile_RearmsAfterRemoving(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	flaggedFolderRecord(t, s)
	before := skipCount(t, reasonRestoreInFlight)

	perr := testDriverWithStore(t, &linkOnMarkStore{MetadataStore: s, t: t}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, _, nerr := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v record=%v listed=%v blob=%v restore-in-flight=%v", perr, nerr == nil, terr == nil, hasBlob(blob, blobKey), skipCount(t, reasonRestoreInFlight)-before)
	if _, ok := perr.(errtypes.Aborted); !ok || nerr == nil || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v (%T) record=%v listed=%v blob=%v; want Aborted, the created record removed, the entry re-armed, the content kept", perr, perr, nerr == nil, terr == nil, hasBlob(blob, blobKey))
	}
	if d := skipCount(t, reasonRestoreInFlight) - before; d != 1 {
		t.Errorf("restore-in-flight delta = %v, want 1", d)
	}
}

// An aborted destruction of a purge-created record this purge re-marked removes the record
// instead of leaving it trashed; the entry is re-armed and the child kept.
func TestPurgeFolder_AbortOnACreatedRecord_RemovesIt(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	flaggedFolderRecord(t, s)

	perr := testDriverWithStore(t, &childLeaderErrStore{MetadataStore: s, nodeID: "fa"}, blob).PurgeRecycleItem(testContext(), ref, "tF", "")

	_, _, nerr := s.GetNode("s1", "F")
	_, _, cerr := s.GetNode("s1", "fa")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("purge: err=%v record=%v child=%v listed=%v blob=%v", perr, nerr == nil, cerr == nil, terr == nil, hasBlob(blob, blobKey))
	if perr == nil || nerr == nil || cerr != nil || terr != nil || !hasBlob(blob, blobKey) {
		t.Fatalf("err=%v record=%v child=%v listed=%v blob=%v; want the abort error, the created record removed, the child and entry kept", perr, nerr == nil, cerr == nil, terr == nil, hasBlob(blob, blobKey))
	}
}
