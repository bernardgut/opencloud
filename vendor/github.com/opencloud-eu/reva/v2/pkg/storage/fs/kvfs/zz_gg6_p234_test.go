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

// Version history is the user's undo, so it must survive a failed version write and a restore
// that races a trim: the replaced content stays reachable as the head or as a version entry,
// the sweep never deletes a blob the head names, and a restore that meets a concurrent writer
// lands under the retry loop instead of failing. Every test asserts that invariant; the pins
// show the fixture, the sweep and the refusal path work today.

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// restoreHooks runs one hook after the first version-entry read and one before the first head
// write of s1/f1, so a concurrent trim and sweep can be placed inside a restore's window. It
// wraps any MetadataStore, the mock and the real one alike.
type restoreHooks struct {
	MetadataStore
	readOnce, writeOnce sync.Once
	afterVersionRead    func()
	beforeHeadWrite     func()
}

func (h *restoreHooks) GetVersion(spaceID, nodeID, key string) (*VersionEntry, error) {
	v, err := h.MetadataStore.GetVersion(spaceID, nodeID, key)
	if h.afterVersionRead != nil {
		h.readOnce.Do(h.afterVersionRead)
	}
	return v, err
}

func (h *restoreHooks) PutNode(n *NodeEntry, expectedRev uint64) error {
	if n.SpaceID == "s1" && n.ID == "f1" && h.beforeHeadWrite != nil {
		h.writeOnce.Do(h.beforeHeadWrite)
	}
	return h.MetadataStore.PutNode(n, expectedRev)
}

// sweepPastCutoff ages every unstamped blob past the GC minimum age and runs one sweep. A planted
// unreferenced blob must be deleted by it, which proves the delete verdict ran: a sweep that
// deletes nothing is a harness failure, never a verdict.
func sweepPastCutoff(t *testing.T, gc *blobGC, blob *mockBlobStore) GCResult {
	t.Helper()
	strayKey := BlobKey("s1", "stray-blob")
	blob.mu.Lock()
	blob.blobs[strayKey] = []byte("unreferenced")
	blob.mu.Unlock()
	ageUnstampedBlobs(blob, time.Now().Add(-2*time.Hour))
	res := gc.Run(context.Background())
	if hasBlob(blob, strayKey) {
		t.Fatalf("harness: the sweep kept the unreferenced control blob (deleted=%d errors=%d)", res.BlobsDeleted, res.Errors)
	}
	return res
}

// ageUnstampedBlobs ages every blob the store never stamped; a blob stamped during the test (a
// copy minted inside a restore) keeps its real age, as it would on S3.
func ageUnstampedBlobs(blob *mockBlobStore, at time.Time) {
	blob.mu.Lock()
	defer blob.mu.Unlock()
	if blob.blobTimes == nil {
		blob.blobTimes = map[string]time.Time{}
	}
	for k := range blob.blobs {
		if blob.blobTimes[k].IsZero() {
			blob.blobTimes[k] = at
		}
	}
}

// reachableAs reports whether blobID is the head of s1/f1 or held by one of its version entries.
func reachableAs(t *testing.T, s MetadataStore, blobID string) (asHead, asVersion bool) {
	t.Helper()
	n, _, err := s.GetNode("s1", "f1")
	if err != nil {
		t.Fatalf("GetNode f1: %v", err)
	}
	for _, v := range versionEntries(t, s) {
		if v.BlobID == blobID {
			asVersion = true
		}
	}
	return n.BlobID == blobID, asVersion
}

func versionEntries(t *testing.T, s MetadataStore) []*VersionEntry {
	t.Helper()
	versions, err := s.ListVersions("s1", "f1")
	if err != nil {
		t.Fatalf("ListVersions f1: %v", err)
	}
	return versions
}

func versionBlobs(t *testing.T, s MetadataStore) []string {
	t.Helper()
	var out []string
	for _, v := range versionEntries(t, s) {
		out = append(out, v.BlobID)
	}
	return out
}

// versionFixtureWithEntry is newVersionFixture (head old-blob) plus version vA of s1/f1
// holding blob a-blob.
func versionFixtureWithEntry(t *testing.T) (*kvfsDriver, *mockMetadataStore, *mockBlobStore) {
	t.Helper()
	d, store, blob := newVersionFixture(t, 0)
	store.versions = append(store.versions, &VersionEntry{Key: "vA", NodeID: "f1", SpaceID: "s1", BlobID: "a-blob", BlobSize: 5, Size: 5, MTime: 500, ETag: "a-etag"})
	blob.blobs[BlobKey("s1", "a-blob")] = []byte("older")
	return d, store, blob
}

// ---------- control pins (pass today) ----------

// With a working version write the replaced content is kept as a version and the sweep keeps
// its blob while deleting the unreferenced control blob.
func TestOverwrite_SnapshotKept_ReplacedContentSurvivesSweep(t *testing.T) {
	d, store, blob := newVersionFixture(t, 0)
	if err := overwriteFile(d, "fresh"); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	res := sweepPastCutoff(t, testGC(store, blob, false), blob)
	asHead, asVersion := reachableAs(t, store, "old-blob")
	oldKey := BlobKey("s1", "old-blob")
	t.Logf("replaced content: head=%v version=%v blob present=%v | sweep deleted=%d", asHead, asVersion, hasBlob(blob, oldKey), res.BlobsDeleted)
	if !asVersion {
		t.Errorf("the replaced content was not kept as a version")
	}
	if !hasBlob(blob, oldKey) {
		t.Errorf("the sweep deleted a blob a version entry names")
	}
}

// An empty save whose version write fails is refused and the head keeps the old content: the
// refusal path empty saves rely on today, reached through the public upload entry point so the
// pin names no commit parameter.
func TestEmptySave_SnapshotFailure_RefusesAndKeepsHead(t *testing.T) {
	d, store, _ := newVersionFixture(t, 0)
	d.store = &failingStore{mockMetadataStore: store, failPutVersion: true}
	_, err := d.InitiateUpload(testContext(), pathRef("./file.txt"), 0, map[string]string{})
	head, _, _ := store.GetNode("s1", "f1")
	t.Logf("empty save err=%v | head blob=%q | versions=%v", err, head.BlobID, versionBlobs(t, store))
	if err == nil {
		t.Errorf("the empty save succeeded although its snapshot failed")
	}
	if head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
}

// Without a concurrent writer the restore lands, keeps the previous head as a version and
// leaves the restored entry listed.
func TestRestoreRevision_NoRace_Commits(t *testing.T) {
	d, store, _ := versionFixtureWithEntry(t)
	err := d.RestoreRevision(testContext(), f1Ref(), "vA")
	head, _, _ := store.GetNode("s1", "f1")
	_, oldKept := reachableAs(t, store, "old-blob")
	_, restoredListed := reachableAs(t, store, "a-blob")
	t.Logf("RestoreRevision err=%v | head blob=%q | versions=%v", err, head.BlobID, versionBlobs(t, store))
	if err != nil {
		t.Errorf("RestoreRevision: %v", err)
	}
	if got := readHead(t, d); got != "older" {
		t.Errorf("head holds %q, want the restored content", got)
	}
	if !oldKept || !restoredListed {
		t.Errorf("history after the restore: previous head kept=%v restored entry listed=%v", oldKept, restoredListed)
	}
}

// ---------- swallowed version write ----------

// An overwrite whose version write fails must not drop the replaced content from history: the
// commit is refused (the head stays) or the entry lands; either way the sweep keeps the blob.
func TestOverwrite_SnapshotFailure_ReplacedContentSurvivesSweep(t *testing.T) {
	oldKey := BlobKey("s1", "old-blob")
	for _, mode := range []string{"simple", "tus"} {
		t.Run(mode, func(t *testing.T) {
			d, store, blob := newVersionFixture(t, 0)
			d.store = &failingStore{mockMetadataStore: store, failPutVersion: true}
			var err error
			switch mode {
			case "simple":
				err = overwriteFile(d, "fresh")
			case "tus":
				up, id := stagedTUSUpload(t, d, "file.txt")
				err = up.FinishUpload(testContext())
				// A refused snapshot is the contract's 500 class and ends the session.
				assertTUSRefusal(t, err, http.StatusInternalServerError)
				assertSessionDiscarded(t, d, store, id)
			}
			head, _, _ := store.GetNode("s1", "f1")
			res := sweepPastCutoff(t, testGC(store, blob, false), blob)
			asHead, asVersion := reachableAs(t, store, "old-blob")
			t.Logf("commit err=%v | head blob=%q | replaced content: head=%v version=%v blob present=%v | sweep deleted=%d",
				err, head.BlobID, asHead, asVersion, hasBlob(blob, oldKey), res.BlobsDeleted)
			if !asHead && !asVersion {
				t.Errorf("HISTORY LOSS: after a failed version write the replaced content is neither the head nor a version entry")
			}
			if !hasBlob(blob, oldKey) {
				t.Errorf("CONTENT LOSS: the sweep deleted the replaced content's blob")
			}
		})
	}
}

// A version restore whose snapshot of the current head fails must not drop that head from
// history: the restore is refused or the entry lands; either way the sweep keeps the blob.
func TestRestoreRevision_SnapshotFailure_ReplacedContentSurvivesSweep(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	d.store = &failingStore{mockMetadataStore: store, failPutVersion: true}
	err := d.RestoreRevision(testContext(), f1Ref(), "vA")
	head, _, _ := store.GetNode("s1", "f1")
	res := sweepPastCutoff(t, testGC(store, blob, false), blob)
	asHead, asVersion := reachableAs(t, store, "old-blob")
	oldKey := BlobKey("s1", "old-blob")
	t.Logf("RestoreRevision err=%v | head blob=%q | replaced content: head=%v version=%v blob present=%v | sweep deleted=%d",
		err, head.BlobID, asHead, asVersion, hasBlob(blob, oldKey), res.BlobsDeleted)
	if !asHead && !asVersion {
		t.Errorf("HISTORY LOSS: after a failed version write the replaced head is neither the head nor a version entry")
	}
	if !hasBlob(blob, oldKey) {
		t.Errorf("CONTENT LOSS: the sweep deleted the replaced head's blob")
	}
}

// ---------- single head write of the restore ----------

// A restore that meets a concurrent writer at its head write lands under the retry loop: the
// restored content becomes the head and the writer's content is kept as a version.
func TestRestoreRevision_RacingWriter_Commits(t *testing.T) {
	d, store, blob := versionFixtureWithEntry(t)
	d.store = &racingWriterStore{mockMetadataStore: store, blob: blob}
	err := d.RestoreRevision(testContext(), f1Ref(), "vA")
	head, _, _ := store.GetNode("s1", "f1")
	_, racerKept := reachableAs(t, store, "racer-blob")
	_, oldKept := reachableAs(t, store, "old-blob")
	t.Logf("RestoreRevision err=%v | head blob=%q | versions=%v", err, head.BlobID, versionBlobs(t, store))
	if err != nil {
		t.Errorf("the restore failed on one conflicting head write: %v", err)
	}
	if got := readHead(t, d); got != "older" {
		t.Errorf("head holds %q, want the restored content", got)
	}
	if !racerKept {
		t.Errorf("the racing writer's content is not kept as a version")
	}
	if !oldKept {
		t.Errorf("the previous head is not kept as a version")
	}
}

// ---------- restore racing a trim and a quiet sweep ----------

// The restore has read version X; a concurrent trim drops X's entry and a whole quiet sweep
// runs before the restore writes the head (after the version read, or right before the head
// write). The head must never name a deleted blob.
func TestRestoreRevision_TrimAndSweepInsideWindow_HeadBlobSurvives(t *testing.T) {
	for _, window := range []string{"after-version-read", "before-head-write"} {
		t.Run(window, func(t *testing.T) {
			d, store, blob := newVersionFixture(t, 0)
			store.versions = append(store.versions, &VersionEntry{Key: "vX", NodeID: "f1", SpaceID: "s1", BlobID: "x-blob", Size: 7, MTime: 500})
			xKey := BlobKey("s1", "x-blob")
			blob.blobs[xKey] = []byte("version")
			var res GCResult
			trimAndSweep := func() {
				_ = store.DeleteVersion("s1", "f1", "vX") // a concurrent trim
				res = sweepPastCutoff(t, testGC(store, blob, false), blob)
			}
			hooks := &restoreHooks{MetadataStore: store}
			if window == "after-version-read" {
				hooks.afterVersionRead = trimAndSweep
			} else {
				hooks.beforeHeadWrite = trimAndSweep
			}
			d.store = hooks
			err := d.RestoreRevision(testContext(), f1Ref(), "vX")
			n, _, _ := store.GetNode("s1", "f1")
			t.Logf("RestoreRevision err=%v | head blob=%q present=%v | x-blob present=%v | sweep deleted=%d rescued=%d deferred=%d",
				err, n.BlobID, hasBlob(blob, BlobKey("s1", n.BlobID)), hasBlob(blob, xKey), res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred)
			if !hasBlob(blob, BlobKey("s1", n.BlobID)) {
				t.Errorf("LIVE CONTENT LOSS: the head names blob %q, which the sweep deleted inside the restore's window", n.BlobID)
			}
		})
	}
}

// Real-store twin over an embedded nats-server: the sweep's write-stability gate reads real
// sequences, and the trim's write precedes the gate's first capture.
func TestRestoreRevision_TrimAndSweepInsideWindow_HeadBlobSurvives_RealStore(t *testing.T) {
	for _, window := range []string{"after-version-read", "before-head-write"} {
		t.Run(window, func(t *testing.T) {
			s := newTestKVStore(t)
			blob := newMockBlobStore()
			seedSpaceOnStore(t, s, "s1", "root")
			if err := s.PutNode(&NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "file.txt", Type: NodeTypeFile,
				BlobID: "old-blob", BlobSize: 8, Size: 8, MTime: 1000, ETag: "old-etag", Owner: "test-user-id", MimeType: "text/plain"}, 0); err != nil {
				t.Fatalf("PutNode f1: %v", err)
			}
			_, rev, err := s.GetChildren("s1", "root")
			if err != nil {
				t.Fatalf("GetChildren root: %v", err)
			}
			if err := s.PutChildren("s1", "root", ChildMap{"file.txt": "f1"}, rev); err != nil {
				t.Fatalf("PutChildren root: %v", err)
			}
			if err := s.PutVersion(&VersionEntry{Key: "vX", NodeID: "f1", SpaceID: "s1", BlobID: "x-blob", Size: 7, MTime: 500}); err != nil {
				t.Fatalf("PutVersion vX: %v", err)
			}
			xKey := BlobKey("s1", "x-blob")
			blob.blobs[BlobKey("s1", "old-blob")] = []byte("original")
			blob.blobs[xKey] = []byte("version")

			log := zerolog.Nop()
			var res GCResult
			trimAndSweep := func() {
				if err := s.DeleteVersion("s1", "f1", "vX"); err != nil { // a concurrent trim
					t.Fatalf("DeleteVersion vX: %v", err)
				}
				res = sweepPastCutoff(t, newBlobGC(s, blob, gcOpts(false), &log), blob)
			}
			hooks := &restoreHooks{MetadataStore: s}
			if window == "after-version-read" {
				hooks.afterVersionRead = trimAndSweep
			} else {
				hooks.beforeHeadWrite = trimAndSweep
			}
			d := testDriverWithStore(t, hooks, blob)
			restoreErr := d.RestoreRevision(testContext(), f1Ref(), "vX")
			n, _, err := s.GetNode("s1", "f1")
			if err != nil {
				t.Fatalf("GetNode f1: %v", err)
			}
			t.Logf("RestoreRevision err=%v | head blob=%q present=%v | x-blob present=%v | sweep deleted=%d rescued=%d deferred=%d errors=%d",
				restoreErr, n.BlobID, hasBlob(blob, BlobKey("s1", n.BlobID)), hasBlob(blob, xKey), res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred, res.Errors)
			if !hasBlob(blob, BlobKey("s1", n.BlobID)) {
				t.Errorf("LIVE CONTENT LOSS: the head names blob %q, which the sweep deleted inside the restore's window", n.BlobID)
			}
		})
	}
}
