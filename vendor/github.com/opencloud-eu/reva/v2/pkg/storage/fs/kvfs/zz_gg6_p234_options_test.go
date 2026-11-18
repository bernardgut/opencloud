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

// Pins for the version write's refusals on every path, the restore under the
// retry loop and the restore onto a copied blob. Fixtures:
// zz_gg6_p234_test.go and versions_test.go.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

func refusals(t *testing.T, op, reason string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_version_write_refusals_total", map[string]string{"op": op, "reason": reason})
}

// A TUS commit whose snapshot fails answers the 500 class, discards the
// session and leaves the head where it was.
func TestFinishUpload_SnapshotFailure_Answers500AndDiscardsTheSession(t *testing.T) {
	d, store, _ := newVersionFixture(t, 0)
	d.store = &failingStore{mockMetadataStore: store, failPutVersion: true}
	before := refusals(t, "overwrite", "snapshot-failed")
	up, id := stagedTUSUpload(t, d, "file.txt")

	err := up.FinishUpload(testContext())

	assertTUSRefusal(t, err, http.StatusInternalServerError)
	assertSessionDiscarded(t, d, store, id)
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if d := refusals(t, "overwrite", "snapshot-failed") - before; d != 1 {
		t.Errorf("refusals delta = %v, want 1", d)
	}
}

// A simple PUT whose snapshot fails is refused and its stored blob is rolled
// back.
func TestUpload_SnapshotFailure_RefusesAndRollsBackTheBlob(t *testing.T) {
	d, store, blob := newVersionFixture(t, 0)
	d.store = &failingStore{mockMetadataStore: store, failPutVersion: true}
	deletesBefore := len(blob.deleteCalled)

	err := overwriteFile(d, "fresh")

	var snap errSnapshotFailed
	if !errors.As(err, &snap) {
		t.Fatalf("overwrite = %v (%T), want the snapshot refusal", err, err)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if n := len(blob.deleteCalled) - deletesBefore; n != 1 {
		t.Errorf("blob deletes = %d, want the one rollback of the new blob", n)
	}
}

// A restore whose snapshot of the current head fails is refused and counted;
// the head and the blob set are unchanged.
func TestRestoreRevision_SnapshotFailure_RefusesAndCounts(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	d.store = &failingStore{mockMetadataStore: store, failPutVersion: true}
	before := refusals(t, "restore", "snapshot-failed")
	blobsBefore := len(blob.blobs)

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	var snap errSnapshotFailed
	if !errors.As(err, &snap) {
		t.Fatalf("restore = %v (%T), want the snapshot refusal", err, err)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if d := refusals(t, "restore", "snapshot-failed") - before; d != 1 {
		t.Errorf("refusals delta = %v, want 1", d)
	}
	if len(blob.blobs) != blobsBefore {
		t.Errorf("blob set changed by a refused restore: %d -> %d", blobsBefore, len(blob.blobs))
	}
}

// --- the restore under the retry loop ---

// A racing writer of the same size: the size delta comes from the head the
// attempt read, so the root is unchanged.
func TestRestoreRevision_SameSizeRacer_LeavesTheRootSizeUnchanged(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	store.nodes["s1.g"] = &NodeEntry{ID: "g", SpaceID: "s1", ParentID: "root", Name: "g.txt", Type: NodeTypeFile, BlobID: "blob-g", BlobSize: 50, Size: 50, Owner: "test-user-id"}
	store.nodeRevs["s1.g"] = 1
	store.children["s1.root"]["g.txt"] = "g"
	store.nodes["s1.root"].Size = 150
	d.store = &racingWriterStore{mockMetadataStore: store, blob: blob}

	if err := d.RestoreRevision(testContext(), f1Ref(), "vA"); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := readHead(t, d); got != "older" {
		t.Errorf("head holds %q, want the restored content", got)
	}
	if root := store.nodes["s1.root"].Size; root != 150 {
		t.Errorf("root size = %d after a same-size racer, want 150 unchanged", root)
	}
}

// An empty head is content: the restore keeps it as a version entry whose
// blob is empty, and that entry reads back empty.
func TestRestoreRevision_OverAnEmptyHead_KeepsTheEmptyContentAsAVersion(t *testing.T) {
	d, store, _ := versionFixtureWithEntry(t)
	head := store.nodes["s1.f1"]
	head.BlobID, head.BlobSize, head.Size, head.Checksum = "", 0, 0, emptyChecksum

	if err := d.RestoreRevision(testContext(), f1Ref(), "vA"); err != nil {
		t.Fatalf("restore: %v", err)
	}
	var emptyKeys []string
	for _, v := range versionEntries(t, store) {
		if v.BlobID == "" {
			emptyKeys = append(emptyKeys, v.Key)
		}
	}
	if len(emptyKeys) != 1 {
		t.Fatalf("empty version entries = %d, want 1", len(emptyKeys))
	}
	_, rc, err := d.DownloadRevision(testContext(), f1Ref(), emptyKeys[0], nil)
	if err != nil {
		t.Fatalf("DownloadRevision of the empty entry: %v", err)
	}
	defer rc.Close()
	if b, err := io.ReadAll(rc); err != nil || len(b) != 0 {
		t.Errorf("the empty entry reads %q (err %v), want empty", b, err)
	}
}

// lockingWriterStore locks the node between the restore's attempts: the
// first head write sets a lock on the stored node and conflicts.
type lockingWriterStore struct {
	*mockMetadataStore
	once sync.Once
}

func (s *lockingWriterStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	conflicted := false
	if n.SpaceID == "s1" && n.ID == "f1" {
		s.once.Do(func() {
			head, rev, err := s.mockMetadataStore.GetNode("s1", "f1")
			if err != nil {
				panic(err)
			}
			head.Lock = &LockEntry{LockID: "lock-1"}
			if err := s.mockMetadataStore.PutNode(head, rev); err != nil {
				panic(err)
			}
			conflicted = true
		})
	}
	if conflicted {
		return ErrCASConflict
	}
	return s.mockMetadataStore.PutNode(n, expectedRev)
}

// A node locked between attempts is refused with Locked and keeps its lock.
func TestRestoreRevision_LockedBetweenAttempts_RefusesLockedAndKeepsTheLock(t *testing.T) {
	d, store, _ := versionFixtureWithEntry(t)
	d.store = &lockingWriterStore{mockMetadataStore: store}

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if _, ok := err.(errtypes.IsLocked); !ok {
		t.Fatalf("restore = %v (%T), want Locked", err, err)
	}
	head, _, _ := store.GetNode("s1", "f1")
	if head.BlobID != "old-blob" || head.Lock == nil || head.Lock.LockID != "lock-1" {
		t.Errorf("head blob=%q lock=%+v, want the unchanged head still locked", head.BlobID, head.Lock)
	}
}

// Exhaustion of the retry loop, after every attempt of the budget, is the
// named 500-class error; nothing moves.
func TestRestoreRevision_CASExhaustion_RefusesWithTheExhaustionError(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	d.opts.MaxCASRetries = 3
	store.casFailsLeft = 3
	blobsBefore := len(blob.blobs)

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if !errors.Is(err, errRestoreExhausted) {
		t.Fatalf("restore = %v, want the exhaustion error", err)
	}
	if store.casFailsLeft != 0 {
		t.Errorf("conflicts left unmet = %d, want 0: every attempt of the budget is made before the exhaustion answer", store.casFailsLeft)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if len(blob.blobs) != blobsBefore {
		t.Errorf("blob set changed by a refused restore: %d -> %d", blobsBefore, len(blob.blobs))
	}
}

// The entry trimmed between the lookup and the head switch: the restore
// refuses NotFound, counts entry-gone and moves nothing.
func TestRestoreRevision_EntryTrimmedBeforeTheHeadWrite_RefusesNotFound(t *testing.T) {
	d, store, _ := versionFixtureWithEntry(t)
	d.store = &restoreHooks{MetadataStore: store, afterVersionRead: func() { _ = store.DeleteVersion("s1", "f1", "vA") }}
	before := refusals(t, "restore", "entry-gone")

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if !isNotFound(err) {
		t.Fatalf("restore = %v (%T), want NotFound", err, err)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if d := refusals(t, "restore", "entry-gone") - before; d != 1 {
		t.Errorf("refusals delta = %v, want 1", d)
	}
}

// --- the restore onto a copied blob ---

// copyHooks runs a hook once after the first copy and can fail every copy;
// it wraps any BlobStore and records the destinations it minted.
type copyHooks struct {
	BlobStore
	once      sync.Once
	afterCopy func(src, dst string)
	copyErr   error
	copies    []string
}

func (h *copyHooks) Copy(ctx context.Context, src, dst string) error {
	if h.copyErr != nil {
		return h.copyErr
	}
	err := h.BlobStore.Copy(ctx, src, dst)
	if err == nil {
		h.copies = append(h.copies, dst)
	}
	if h.afterCopy != nil {
		h.once.Do(func() { h.afterCopy(src, dst) })
	}
	return err
}

// nodeErrStore fails every head write of s1/f1 with a store error.
type nodeErrStore struct {
	*mockMetadataStore
}

func (s *nodeErrStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.SpaceID == "s1" && n.ID == "f1" {
		return errors.New("injected head write failure")
	}
	return s.mockMetadataStore.PutNode(n, expectedRev)
}

// landedButErroredStore writes the head and then answers a store error: the
// shape of a write whose answer was lost.
type landedButErroredStore struct {
	*mockMetadataStore
}

func (s *landedButErroredStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.mockMetadataStore.PutNode(n, expectedRev)
	if n.SpaceID == "s1" && n.ID == "f1" && err == nil {
		return errors.New("injected lost answer")
	}
	return err
}

func blobKeys(blob *mockBlobStore) map[string]bool {
	blob.mu.Lock()
	defer blob.mu.Unlock()
	keys := map[string]bool{}
	for k := range blob.blobs {
		keys[k] = true
	}
	return keys
}

// The restored head names a fresh copy of the version's blob; the entry
// keeps its own blob.
func TestRestoreRevision_HeadNamesACopyOfTheVersionsBlob(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)

	if err := d.RestoreRevision(testContext(), f1Ref(), "vA"); err != nil {
		t.Fatalf("restore: %v", err)
	}

	head, _, _ := store.GetNode("s1", "f1")
	if head.BlobID == "a-blob" || head.BlobID == "old-blob" || head.BlobID == "" {
		t.Fatalf("head blob = %q, want a fresh copy", head.BlobID)
	}
	if got := readHead(t, d); got != "older" {
		t.Errorf("head holds %q, want the restored content", got)
	}
	entry, err := store.GetVersion("s1", "f1", "vA")
	if err != nil || entry.BlobID != "a-blob" || entry.Size != 5 || entry.ETag != "a-etag" {
		t.Errorf("entry vA = %+v (%v), want its own blob and metadata unchanged", entry, err)
	}
	if !hasBlob(blob, BlobKey("s1", "a-blob")) {
		t.Error("the version's own blob was removed")
	}
}

// A version whose blob is gone refuses NotFound, moves nothing and counts
// entry-gone.
func TestRestoreRevision_DeletedSource_RefusesNotFoundAndMovesNothing(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	blob.mu.Lock()
	delete(blob.blobs, BlobKey("s1", "a-blob"))
	blob.mu.Unlock()
	before := refusals(t, "restore", "entry-gone")
	keysBefore := blobKeys(blob)

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if !isNotFound(err) {
		t.Fatalf("restore = %v (%T), want NotFound", err, err)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if len(blobKeys(blob)) != len(keysBefore) {
		t.Errorf("blob set changed by a refused restore")
	}
	if d := refusals(t, "restore", "entry-gone") - before; d != 1 {
		t.Errorf("refusals delta = %v, want 1", d)
	}
}

// The entry trimmed right after the copy: the restore refuses NotFound and
// discards the copy it minted.
func TestRestoreRevision_EntryTrimmedAfterTheCopy_RefusesNotFoundAndLeavesNoBlob(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	keysBefore := blobKeys(blob)
	hooks := &copyHooks{BlobStore: blob, afterCopy: func(string, string) { _ = store.DeleteVersion("s1", "f1", "vA") }}
	d.blob = hooks

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if !isNotFound(err) {
		t.Fatalf("restore = %v (%T), want NotFound", err, err)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if len(hooks.copies) != 1 {
		t.Fatalf("copies minted = %d, want 1", len(hooks.copies))
	}
	if got := blobKeys(blob); len(got) != len(keysBefore) || got[hooks.copies[0]] {
		t.Errorf("the minted copy was not discarded: blobs %v", got)
	}
}

// A head write that fails after the copy leaves one young unreferenced blob
// that the sweep keeps inside the minimum age and removes past it.
func TestRestoreRevision_CrashAfterTheCopy_LeavesOneYoungBlobTheSweepReclaims(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	keysBefore := blobKeys(blob)
	d.store = &nodeErrStore{mockMetadataStore: store}

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if err == nil {
		t.Fatal("restore succeeded although the head write failed")
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	var extra []string
	for k := range blobKeys(blob) {
		if !keysBefore[k] {
			extra = append(extra, k)
		}
	}
	if len(extra) != 1 {
		t.Fatalf("blobs beyond the fixture = %v, want exactly the minted copy", extra)
	}
	gc := testGC(store, blob, false)
	ageAllBlobs(blob, time.Now())
	if r := gc.Run(context.Background()); r.BlobsDeleted != 0 || !hasBlob(blob, extra[0]) {
		t.Fatalf("a sweep inside the minimum age deleted %d blob(s), the minted copy kept=%v", r.BlobsDeleted, hasBlob(blob, extra[0]))
	}
	ageAllBlobs(blob, time.Now().Add(-2*time.Hour))
	if r := gc.Run(context.Background()); r.BlobsDeleted != 1 || hasBlob(blob, extra[0]) {
		t.Fatalf("a sweep past the minimum age deleted %d blob(s), the minted copy kept=%v; want exactly it", r.BlobsDeleted, hasBlob(blob, extra[0]))
	}
}

// A head write whose answer was lost may have landed: the minted blob is
// kept, and here the stored head names it.
func TestRestoreRevision_HeadWriteAnsweredErrorButLanded_KeepsTheMintedBlob(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	d.store = &landedButErroredStore{mockMetadataStore: store}

	err := d.RestoreRevision(testContext(), f1Ref(), "vA")

	if err == nil {
		t.Fatal("restore answered success over a lost answer")
	}
	head, _, _ := store.GetNode("s1", "f1")
	if head.BlobID == "old-blob" || !hasBlob(blob, BlobKey("s1", head.BlobID)) {
		t.Errorf("head blob %q present=%v, want the landed head naming a kept blob", head.BlobID, hasBlob(blob, BlobKey("s1", head.BlobID)))
	}
}

// At the cap the restore leaves exactly the cap's entries: the restored
// entry stays, the oldest beyond it goes.
func TestRestoreRevision_AtTheCap_LeavesExactlyMaxVersionsEntries(t *testing.T) {
	d, store, blob := newVersionFixture(t, 3)
	for _, c := range []string{"c0", "c1", "c2"} {
		mustOverwrite(t, d, c)
	}
	if err := d.RestoreRevision(testContext(), f1Ref(), versionKeyFor(t, store, blob, "original")); err != nil {
		t.Fatalf("restore: %v", err)
	}
	versions, _ := store.ListVersions("s1", "f1")
	if len(versions) != 3 {
		t.Fatalf("version entries = %d, want 3", len(versions))
	}
	got := versionContents(t, store, blob)
	for _, want := range []string{"original", "c1", "c2"} {
		if !got[want] {
			t.Errorf("version contents %v lack %q", got, want)
		}
	}
	if readHead(t, d) != "original" {
		t.Errorf("head holds %q, want original", readHead(t, d))
	}
	assertReferencedBlobsExist(t, store, blob)
}

// A locked head is refused before the key is looked up: an unknown key on a
// locked node answers Locked, not NotFound.
func TestRestoreRevision_LockedNodeRefusesBeforeTheLookup(t *testing.T) {
	d, store, _ := versionFixtureWithEntry(t)
	store.nodes["s1.f1"].Lock = &LockEntry{LockID: "lock-1"}

	err := d.RestoreRevision(testContext(), f1Ref(), "no-such-key")

	if _, ok := err.(errtypes.IsLocked); !ok {
		t.Fatalf("restore = %v (%T), want Locked before the lookup", err, err)
	}
}

// replicaMissStore answers every direct version read with NotFound; the
// leader read answers from the store.
type replicaMissStore struct{ MetadataStore }

func (s *replicaMissStore) GetVersion(spaceID, nodeID, key string) (*VersionEntry, error) {
	return nil, ErrNotFound
}

// A version missing from a direct read but present at the leader is
// restored, not refused.
func TestRestoreRevision_EntryMissingOnTheReplica_ConfirmedAtTheLeader(t *testing.T) {
	d, store, _ := versionFixtureWithEntry(t)
	d.store = &replicaMissStore{MetadataStore: store}

	if err := d.RestoreRevision(testContext(), f1Ref(), "vA"); err != nil {
		t.Fatalf("restore = %v, want success through the leader read", err)
	}
	if got := readHead(t, d); got != "older" {
		t.Errorf("head holds %q, want the restored content", got)
	}
}
