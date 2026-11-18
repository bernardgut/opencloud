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

// The terminal-error contract of a failed TUS commit, pinned through the real tusd handler: every
// failure class discards the session and its staged bytes, answers its own status, rolls a stored
// blob back, returns the in-flight gauge and is counted by class; a discard that fails is loud (the
// session stays, the gauge stays, the warning and the counter are the detector); a quota refusal
// discards too. The log lines are asserted on a captured logger.

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// failDeleteStore fails the session row delete; every other call reaches the mock.
type failDeleteStore struct {
	*mockMetadataStore
	err error
}

func (s *failDeleteStore) DeleteUpload(uploadID string) error { return s.err }

// failDropCache fails the staging drop; every other call reaches the wrapped cache.
type failDropCache struct {
	UploadCache
	err error
}

func (c *failDropCache) Drop(sessionID string) error { return c.err }

// readerFailCache fails the staged-body read, the shape of a staging file that vanished between
// the resume probe and the commit; every other call reaches the wrapped cache.
type readerFailCache struct {
	UploadCache
	err error
}

func (c *readerFailCache) Reader(sessionID string) (io.ReadCloser, error) { return nil, c.err }

// captureDriverLog points a driver at a buffer logger at info level and returns the buffer.
func captureDriverLog(t *testing.T, d *kvfsDriver) *bytes.Buffer {
	t.Helper()
	prev := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.InfoLevel)
	t.Cleanup(func() { zerolog.SetGlobalLevel(prev) })
	buf := &bytes.Buffer{}
	lg := zerolog.New(buf)
	d.log = &lg
	return buf
}

func captureRigLog(t *testing.T, r *tusRig) *bytes.Buffer { return captureDriverLog(t, r.d) }

func inFlightTUS(t *testing.T) float64 {
	t.Helper()
	UploadInFlight.WithLabelValues("tus")
	return getGaugeValue(t, "kvfs_upload_in_flight", map[string]string{"protocol": "tus"})
}

// A failed commit discards the session: the completing PATCH answers the class's status, the
// client's resume HEAD answers 404, the row and the staged bytes are gone, a stored blob is rolled
// back unless a store error left the head's reference in doubt, the in-flight gauge is back at
// its value before the session and the failure is counted by class; the kept-session warning
// never fires, the discard line does.
func TestTUSHandler_FailedCommit_DiscardsSession_HeadAnswers404(t *testing.T) {
	const body = "fresh"
	classes := []struct {
		name          string
		class         string
		inject        func(r *tusRig)
		wantStatus    int
		wantRollbacks int  // blob deletes: one where a blob was stored before the fault
		wantBlobLeft  bool // the stored blob stays for the sweep: the write may have landed
	}{
		{"s3", "blob_upload", func(r *tusRig) {
			r.store.mu.Lock()
			r.d.blob = &faultBlobStore{BlobStore: r.blob, uploadErr: errors.New("s3: slow down")}
			r.store.mu.Unlock()
		}, http.StatusInternalServerError, 0, false},
		{"cas", "cas_exhausted", func(r *tusRig) {
			r.store.mu.Lock()
			r.store.childCASFailsLeft = 3
			r.store.mu.Unlock()
		}, http.StatusInternalServerError, 1, false},
		{"quota", "quota", func(r *tusRig) {
			r.store.mu.Lock()
			r.store.spaces["s1"].Quota = 1
			r.store.nodes["s1.root"].Size = 1
			r.store.mu.Unlock()
		}, http.StatusInsufficientStorage, 1, false},
		{"store", "store", func(r *tusRig) {
			r.store.mu.Lock()
			r.store.putNodeErr = errors.New("nats: timeout")
			r.store.mu.Unlock()
		}, http.StatusInternalServerError, 0, true},
	}
	for _, c := range classes {
		t.Run(c.name, func(t *testing.T) {
			r := newTUSRig(t)
			buf := captureRigLog(t, r)
			labels := map[string]string{"class": c.class}
			gaugeBefore := inFlightTUS(t)
			id, blobKey := r.initiate("big.txt", int64(len(body)))
			c.inject(r)
			countBefore := getCounterValue(t, "kvfs_tus_commit_failures_total", labels)

			finalStatus, _ := r.patch(id, 0, []byte(body))
			_, isLinked := r.linked("big.txt")
			headStatus, headOffset := r.head(id)
			logs := buf.String()
			t.Logf("state: completing PATCH %d; HEAD %d Upload-Offset %q; node linked %v; session kept %v; staged %d; blob rollbacks %d; gauge %v->%v; counter delta %v",
				finalStatus, headStatus, headOffset, isLinked, r.sessionKept(id), r.staged(id), r.rollbacks(), gaugeBefore, inFlightTUS(t), getCounterValue(t, "kvfs_tus_commit_failures_total", labels)-countBefore)

			if finalStatus != c.wantStatus {
				t.Errorf("completing PATCH = %d, want %d", finalStatus, c.wantStatus)
			}
			if isLinked {
				t.Error("the node is linked after the failed commit")
			}
			if headStatus != http.StatusNotFound {
				t.Errorf("HEAD after the failed commit = %d, want 404", headStatus)
			}
			if r.sessionKept(id) || r.staged(id) != 0 {
				t.Errorf("session kept %v, staged %d; want the session and its bytes gone", r.sessionKept(id), r.staged(id))
			}
			if left := r.blobBytes(blobKey); (left != nil) != c.wantBlobLeft {
				t.Errorf("blob left under the session's key: %v, want %v", left != nil, c.wantBlobLeft)
			}
			if got := r.rollbacks(); got != c.wantRollbacks {
				t.Errorf("blob rollbacks = %d, want %d", got, c.wantRollbacks)
			}
			if got := inFlightTUS(t); got != gaugeBefore {
				t.Errorf("in-flight gauge = %v after the discard, want %v (its value before the session)", got, gaugeBefore)
			}
			if got := getCounterValue(t, "kvfs_tus_commit_failures_total", labels) - countBefore; got != 1 {
				t.Errorf("kvfs_tus_commit_failures_total{class=%q} delta = %v, want 1", c.class, got)
			}
			if strings.Contains(logs, "discard failed, session kept") {
				t.Error("the kept-session warning fired on a discarded session")
			}
			if !strings.Contains(logs, "kvfs: FinishUpload failed - session discarded") {
				t.Error("the discard line is missing from the log")
			}
		})
	}
}

// A staged body that cannot be read at the commit is the staging class: 500, discarded, counted.
func TestTUSHandler_FailedCommit_StagingUnreadable_DiscardsSession(t *testing.T) {
	r := newTUSRig(t)
	labels := map[string]string{"class": "staging"}
	gaugeBefore := inFlightTUS(t)
	id, _ := r.initiate("big.txt", 5)
	r.store.mu.Lock()
	r.d.uploadCache = &readerFailCache{UploadCache: r.d.uploadCache, err: errors.New("staging file vanished")}
	r.store.mu.Unlock()
	countBefore := getCounterValue(t, "kvfs_tus_commit_failures_total", labels)

	finalStatus, _ := r.patch(id, 0, []byte("fresh"))
	headStatus, _ := r.head(id)
	t.Logf("state: completing PATCH %d; HEAD %d; session kept %v; gauge %v->%v", finalStatus, headStatus, r.sessionKept(id), gaugeBefore, inFlightTUS(t))
	if finalStatus != http.StatusInternalServerError {
		t.Errorf("completing PATCH = %d, want 500", finalStatus)
	}
	if headStatus != http.StatusNotFound || r.sessionKept(id) {
		t.Errorf("HEAD %d, session kept %v; want 404 and the session gone", headStatus, r.sessionKept(id))
	}
	if got := inFlightTUS(t); got != gaugeBefore {
		t.Errorf("in-flight gauge = %v, want %v", got, gaugeBefore)
	}
	if got := getCounterValue(t, "kvfs_tus_commit_failures_total", labels) - countBefore; got != 1 {
		t.Errorf("kvfs_tus_commit_failures_total{class=staging} delta = %v, want 1", got)
	}
}

// A failed commit whose discard fails is loud, never reported as a discard: when the row delete
// fails the session and its bytes stay (the resume HEAD still reads complete: the one state the
// contract cannot clear, left to the warning, the counter and the alert) and the gauge stays; when
// only the staging drop fails the row is gone and the staged bytes stay. Both are counted.
func TestTUSHandler_FailedCommit_DiscardFails_LoudAndCounted(t *testing.T) {
	cases := []struct {
		name       string
		inject     func(r *tusRig)
		wantKept   bool // the session row survives
		wantStaged int64
		wantHead   int
		wantGauge  float64 // relative to the value before the session
	}{
		{"row-delete-fails", func(r *tusRig) {
			r.d.store = &failDeleteStore{mockMetadataStore: r.store, err: errors.New("nats: timeout")}
		}, true, 5, http.StatusOK, 1},
		{"drop-fails", func(r *tusRig) {
			r.d.uploadCache = &failDropCache{UploadCache: r.d.uploadCache, err: errors.New("disk: read-only")}
		}, false, 5, http.StatusNotFound, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newTUSRig(t)
			buf := captureRigLog(t, r)
			labels := map[string]string{"class": "store"}
			gaugeBefore := inFlightTUS(t)
			id, _ := r.initiate("big.txt", 5)
			r.store.mu.Lock()
			r.store.putNodeErr = errors.New("nats: timeout")
			c.inject(r)
			r.store.mu.Unlock()
			failBefore := getCounterValue(t, "kvfs_tus_commit_failures_total", labels)
			discardBefore := getCounterValue(t, "kvfs_tus_discard_failures_total", labels)

			finalStatus, _ := r.patch(id, 0, []byte("fresh"))
			headStatus, headOffset := r.head(id)
			logs := buf.String()
			t.Logf("state: completing PATCH %d; HEAD %d Upload-Offset %q; session kept %v; staged %d; gauge %v->%v; failures delta %v; discard failures delta %v",
				finalStatus, headStatus, headOffset, r.sessionKept(id), r.staged(id), gaugeBefore, inFlightTUS(t),
				getCounterValue(t, "kvfs_tus_commit_failures_total", labels)-failBefore, getCounterValue(t, "kvfs_tus_discard_failures_total", labels)-discardBefore)

			if finalStatus != http.StatusInternalServerError {
				t.Errorf("completing PATCH = %d, want 500", finalStatus)
			}
			if r.sessionKept(id) != c.wantKept || r.staged(id) != c.wantStaged {
				t.Errorf("session kept %v, staged %d; want kept %v, staged %d", r.sessionKept(id), r.staged(id), c.wantKept, c.wantStaged)
			}
			if headStatus != c.wantHead {
				t.Errorf("HEAD after the failed discard = %d, want %d", headStatus, c.wantHead)
			}
			if got := inFlightTUS(t); got != gaugeBefore+c.wantGauge {
				t.Errorf("in-flight gauge = %v, want %v", got, gaugeBefore+c.wantGauge)
			}
			if got := getCounterValue(t, "kvfs_tus_commit_failures_total", labels) - failBefore; got != 1 {
				t.Errorf("kvfs_tus_commit_failures_total{class=store} delta = %v, want 1", got)
			}
			if got := getCounterValue(t, "kvfs_tus_discard_failures_total", labels) - discardBefore; got != 1 {
				t.Errorf("kvfs_tus_discard_failures_total{class=store} delta = %v, want 1", got)
			}
			if !strings.Contains(logs, "kvfs: FinishUpload failed - discard failed, session kept") {
				t.Error("the loud discard-failure warning is missing from the log")
			}
			if strings.Contains(logs, "kvfs: FinishUpload failed - session discarded") {
				t.Error("a failed discard was logged as a discard")
			}
		})
	}
}

// A quota refusal discards the session like every other failure: the row and the staged bytes are
// gone, the stored blob is deleted once and the gauge is back where it was before the session.
func TestFinishUpload_Quota507DiscardsTheSession(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	gaugeBefore := inFlightTUS(t)
	up, id := stagedTUSUpload(t, d, "new.txt")
	store.mu.Lock()
	store.spaces["s1"].Quota = 1
	store.nodes["s1.root"].Size = 1
	store.mu.Unlock()

	err := up.FinishUpload(testContext())
	t.Logf("state: err=%v; session kept %v; blob deletes %d; gauge %v->%v", err, hasUploadRow(store, id), len(blob.deleteCalled), gaugeBefore, inFlightTUS(t))
	assertTUSRefusal(t, err, http.StatusInsufficientStorage)
	assertSessionDiscarded(t, d, store, id)
	if len(blob.deleteCalled) != 1 {
		t.Errorf("blob deletes = %d, want the one rollback", len(blob.deleteCalled))
	}
	if got := inFlightTUS(t); got != gaugeBefore {
		t.Errorf("in-flight gauge = %v after the refusal, want %v", got, gaugeBefore)
	}
}

func hasUploadRow(store *mockMetadataStore, id string) bool {
	_, err := store.GetUpload(id)
	return err == nil
}

// A legacy multipart session whose completion fails is discarded like every
// other failed commit: row gone, multipart aborted, gauge down, the commit
// failure counted under its class, the discard logged.
func TestFinishUpload_LegacyMultipartFailureDiscardsTheSession(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	blob.completeErr = io.ErrUnexpectedEOF
	d := testDriver(t, store, blob)
	setupSpaceEmpty(store, "space-1", "parent-1")
	session := makeSession("space-1", "parent-1", "test.txt")
	session.Offset = 1024
	session.Parts = []PartInfo{{PartNumber: 1, ETag: "etag1", Size: 1024}}
	store.uploads[session.ID] = session
	UploadInFlight.WithLabelValues("tus").Add(1)
	gaugeBefore := inFlightTUS(t)
	countBefore := getCounterValue(t, "kvfs_tus_commit_failures_total", map[string]string{"class": "legacy"})
	logs := captureDriverLog(t, d)

	err := (&kvfsUpload{session: session, driver: d}).FinishUpload(testContext())
	_, rowErr := store.GetUpload(session.ID)
	t.Logf("state: err=%v row=%v aborts=%v gauge %v->%v", err, rowErr, blob.abortCalled, gaugeBefore, inFlightTUS(t))
	assertTUSRefusal(t, err, http.StatusInternalServerError)
	if !errors.Is(rowErr, ErrNotFound) {
		t.Errorf("session row after the failure: err=%v, want gone", rowErr)
	}
	if len(blob.abortCalled) != 1 || blob.abortCalled[0] != session.S3MultipartID {
		t.Errorf("multipart aborts = %v, want exactly [%s]", blob.abortCalled, session.S3MultipartID)
	}
	if got := inFlightTUS(t); got != gaugeBefore-1 {
		t.Errorf("in-flight gauge = %v after the discard, want %v", got, gaugeBefore-1)
	}
	if got := getCounterValue(t, "kvfs_tus_commit_failures_total", map[string]string{"class": "legacy"}) - countBefore; got != 1 {
		t.Errorf("kvfs_tus_commit_failures_total{class=legacy} grew by %v, want 1", got)
	}
	if out := logs.String(); !strings.Contains(out, "kvfs: FinishUpload failed - session discarded") || strings.Contains(out, "discard failed") {
		t.Errorf("log does not record a clean discard:\n%s", out)
	}
}

// The refusal classes of the discard-failure counter exist at zero before
// any refusal, as the commit classes do.
func TestTUSDiscardFailures_RefusalClassesExistAtZero(t *testing.T) {
	mf, ok := gatherKVFSMetrics(t)["kvfs_tus_discard_failures_total"]
	if !ok {
		t.Fatal("kvfs_tus_discard_failures_total not gathered")
	}
	for _, class := range []string{"locked", "precondition", "not_found", "permission"} {
		if findMetric(mf, map[string]string{"class": class}) == nil {
			t.Errorf("no series for class %q before any refusal", class)
		}
	}
}

// A store error after the head write landed leaves the blob the head names:
// the client gets the 500, the file keeps readable content.
func TestUpload_StoreErrorAfterTheHeadLanded_KeepsTheHeadsBlob(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	res, err := d.InitiateUpload(testContext(), pathRef("./file.txt"), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	d.store = &landedButErroredStore{mockMetadataStore: store}

	err = commitSimpleID(testContext(), t, d, res["simple"], "fresh")

	head := store.nodes["s1.f1"]
	t.Logf("state: err=%v head.blob=%q blobPresent=%v deletes=%d", err, head.BlobID, hasBlob(blob, BlobKey("s1", head.BlobID)), len(blob.deleteCalled))
	if err == nil {
		t.Fatal("the commit answered success over a store error")
	}
	if head.BlobID == "old-blob" {
		t.Fatal("fixture: the head write did not land")
	}
	if !hasBlob(blob, BlobKey("s1", head.BlobID)) {
		t.Error("CONTENT LOSS: the blob the landed head names was rolled back")
	}
}

// landedCreateStore writes a fresh file node and then answers an error: a
// create whose answer was lost.
type landedCreateStore struct {
	*mockMetadataStore
}

func (s *landedCreateStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	err := s.mockMetadataStore.PutNode(n, expectedRev)
	if err == nil && expectedRev == 0 && n.Type == NodeTypeFile {
		return errors.New("injected lost answer")
	}
	return err
}

// A create whose node write landed but answered an error keeps the blob (the
// write may still land) and removes the node it landed; nothing is linked and
// the client sees the error.
func TestUpload_CreateStoreErrorThatLanded_KeepsTheBlob(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	res, err := d.InitiateUpload(testContext(), pathRef("./new.txt"), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	nodesBefore := len(store.nodes)
	d.store = &landedCreateStore{mockMetadataStore: store}

	err = commitSimpleID(testContext(), t, d, res["simple"], "fresh")

	rootCh, _, _ := store.GetChildren("s1", "root")
	t.Logf("state: err=%v linked=%v deletes=%d nodes %d->%d", err, rootCh["new.txt"] != "", len(blob.deleteCalled), nodesBefore, len(store.nodes))
	if err == nil || rootCh["new.txt"] != "" || len(blob.deleteCalled) != 0 || len(store.nodes) != nodesBefore {
		t.Fatalf("err=%v linked=%v deletes=%d nodes %d->%d; want an error, nothing linked, the blob kept and the landed node removed", err, rootCh["new.txt"] != "", len(blob.deleteCalled), nodesBefore, len(store.nodes))
	}
}

// An overwrite whose head write answered a store error keeps the blob for
// the sweep whether or not the write landed: the write may still land.
func TestUpload_StoreErrorThatDidNotLand_KeepsTheBlobForTheSweep(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	res, err := d.InitiateUpload(testContext(), pathRef("./file.txt"), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	setPutNodeErr(store, errors.New("kv store unavailable"))

	err = commitSimpleID(testContext(), t, d, res["simple"], "fresh")

	head := store.nodes["s1.f1"]
	if err == nil || head.BlobID != "old-blob" || len(blob.deleteCalled) != 0 {
		t.Fatalf("err=%v head=%q deletes=%d; want an error, the old head and no rollback", err, head.BlobID, len(blob.deleteCalled))
	}
}

// removalFailStore fails the removal of the node a landed create left.
type removalFailStore struct {
	*landedCreateStore
}

func (s *removalFailStore) DeleteNode(spaceID, nodeID string) error { return errStoreFault }

// A landed create whose node removal fails still answers the store error with
// the blob kept; the node stays for the reaper and nothing is linked.
func TestUpload_CreateStoreErrorThatLanded_RemovalFails_KeepsTheBlobAndTheNode(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	res, err := d.InitiateUpload(testContext(), pathRef("./new.txt"), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	nodesBefore := len(store.nodes)
	d.store = &removalFailStore{landedCreateStore: &landedCreateStore{mockMetadataStore: store}}

	err = commitSimpleID(testContext(), t, d, res["simple"], "fresh")

	rootCh, _, _ := store.GetChildren("s1", "root")
	t.Logf("state: err=%v linked=%v deletes=%d nodes %d->%d", err, rootCh["new.txt"] != "", len(blob.deleteCalled), nodesBefore, len(store.nodes))
	if err == nil || !strings.Contains(err.Error(), "injected lost answer") || rootCh["new.txt"] != "" || len(blob.deleteCalled) != 0 || len(store.nodes) != nodesBefore+1 {
		t.Fatalf("err=%v linked=%v deletes=%d nodes %d->%d; want the create's error, nothing linked, the blob kept, the node left for the reaper", err, rootCh["new.txt"] != "", len(blob.deleteCalled), nodesBefore, len(store.nodes))
	}
}
