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

// Upload session reaping: honest reap counts over failed deletes and aborts,
// the abort give-up bound, and the per-call-site abort failure counters.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// --- expired-upload reaping is honest about failures ---

type failingDeleteUploadStore struct {
	MetadataStore
	err error
}

func (f *failingDeleteUploadStore) DeleteUpload(uploadID string) error { return f.err }

func TestCleanExpiredUploads_DeleteFailureCountsErrorNotCleaned(t *testing.T) {
	mock := newMockMetadataStore()
	blob := newMockBlobStore()
	gc := testGC(mock, blob, false)
	gc.store = &failingDeleteUploadStore{MetadataStore: mock, err: errors.New("kv write refused")}

	entries := []*UploadEntry{{
		Key:     "sess-dead",
		Created: time.Now().Add(-48 * time.Hour),
		Session: &UploadSession{ID: "sess-dead", Expires: time.Now().Add(-time.Hour).Unix()},
	}}
	var result GCResult
	gc.cleanExpiredUploads(context.Background(), entries, &result)

	if result.ExpiredUploadsCleaned != 0 {
		t.Fatalf("cleaned = %d on a failed DeleteUpload, want 0 - a wedged delete path must not read as successful reaping", result.ExpiredUploadsCleaned)
	}
	if result.Errors != 1 {
		t.Fatalf("errors = %d, want 1", result.Errors)
	}
}

type failingAbortBlobStore struct {
	BlobStore
	err error
}

func (f *failingAbortBlobStore) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	return f.err
}

func TestCleanExpiredUploads_AbortFailureKeepsSession(t *testing.T) {
	mock := newMockMetadataStore()
	mock.uploads["sess-mp"] = &UploadSession{ID: "sess-mp", SpaceID: "s1", BlobID: "b1", S3MultipartID: "mp-1", Expires: time.Now().Add(-time.Hour).Unix()}
	blob := newMockBlobStore()
	gc := testGC(mock, blob, false)
	gc.blob = &failingAbortBlobStore{BlobStore: blob, err: errors.New("s3 unreachable")}

	entries := []*UploadEntry{{
		Key:     "sess-mp",
		Created: time.Now().Add(-48 * time.Hour),
		Session: mock.uploads["sess-mp"],
	}}
	var result GCResult
	gc.cleanExpiredUploads(context.Background(), entries, &result)

	if _, ok := mock.uploads["sess-mp"]; !ok {
		t.Fatal("the session was reaped although its multipart abort failed - the S3 parts would be orphaned invisibly")
	}
	if result.ExpiredUploadsCleaned != 0 || result.Errors != 1 {
		t.Fatalf("cleaned=%d errors=%d, want 0/1", result.ExpiredUploadsCleaned, result.Errors)
	}
}

// --- the abort give-up bound ---

// expiredMultipartSession stores a session with live multipart parts that
// expired expiredFor ago and returns its entry as the reaper lists it.
func expiredMultipartSession(store *mockMetadataStore, expiredFor time.Duration) *UploadEntry {
	s := &UploadSession{ID: "sess-mp", SpaceID: "s1", BlobID: "b1", S3MultipartID: "mp-1",
		Expires: time.Now().Add(-expiredFor).Unix()}
	store.uploads[s.ID] = s
	return &UploadEntry{Key: s.ID, Created: time.Now().Add(-expiredFor - uploadSessionTTL), Session: s}
}

// withAbortGiveUp shrinks the give-up bound for one test.
func withAbortGiveUp(t *testing.T, bound time.Duration) {
	t.Helper()
	prev := uploadAbortGiveUp
	uploadAbortGiveUp = bound
	t.Cleanup(func() { uploadAbortGiveUp = prev })
}

// abortFailures reads the per-site abort failure counter.
func abortFailures(t *testing.T, site string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_multipart_abort_failures_total", map[string]string{"site": site})
}

func TestCleanExpiredUploads_ConvergesOnNoSuchUpload(t *testing.T) {
	store := newMockMetadataStore()
	e := expiredMultipartSession(store, time.Hour)
	gc := testGC(store, newMockBlobStore(), false)
	st := &abortStub{status: 404, body: s3ErrorBody("NoSuchUpload")}
	gc.blob = newAbortStubStore(t, st)

	var result GCResult
	gc.cleanExpiredUploads(context.Background(), []*UploadEntry{e}, &result)

	if _, kept := store.uploads[e.Key]; kept {
		t.Fatal("session kept although its multipart upload is already gone")
	}
	if result.ExpiredUploadsCleaned != 1 || result.UploadSessionsAbandoned != 0 || result.Errors != 0 {
		t.Fatalf("cleaned=%d abandoned=%d errors=%d, want 1/0/0", result.ExpiredUploadsCleaned, result.UploadSessionsAbandoned, result.Errors)
	}
}

// Inside the give-up bound a failed abort keeps the session and counts at
// the expired-reaper site; the bound itself decides, not the first failure.
func TestCleanExpiredUploads_AbortFailureKeptInsideGiveUp(t *testing.T) {
	store := newMockMetadataStore()
	e := expiredMultipartSession(store, uploadAbortGiveUp-time.Hour)
	blob := newMockBlobStore()
	gc := testGC(store, blob, false)
	gc.blob = &failingAbortBlobStore{BlobStore: blob, err: errors.New("s3 unreachable")}

	reaperBefore := abortFailures(t, "expired-reaper")
	ghostBefore := abortFailures(t, "ghost-reap")
	abandonedBefore := getCounterValue(t, "kvfs_gc_upload_sessions_abandoned_total", nil)

	var result GCResult
	gc.cleanExpiredUploads(context.Background(), []*UploadEntry{e}, &result)

	if _, kept := store.uploads[e.Key]; !kept {
		t.Fatal("session dropped inside the give-up bound: the parts would be orphaned without a retry")
	}
	if result.ExpiredUploadsCleaned != 0 || result.UploadSessionsAbandoned != 0 || result.Errors != 1 {
		t.Fatalf("cleaned=%d abandoned=%d errors=%d, want 0/0/1", result.ExpiredUploadsCleaned, result.UploadSessionsAbandoned, result.Errors)
	}
	if d := abortFailures(t, "expired-reaper") - reaperBefore; d != 1 {
		t.Fatalf("abort failures{site=expired-reaper} delta = %v, want 1", d)
	}
	if d := abortFailures(t, "ghost-reap") - ghostBefore; d != 0 {
		t.Fatalf("abort failures{site=ghost-reap} delta = %v, want 0", d)
	}
	if d := getCounterValue(t, "kvfs_gc_upload_sessions_abandoned_total", nil) - abandonedBefore; d != 0 {
		t.Fatalf("abandoned delta = %v, want 0", d)
	}

	// The same session is past a shorter bound: the variable gates the drop.
	withAbortGiveUp(t, 30*time.Minute)
	result = GCResult{}
	gc.cleanExpiredUploads(context.Background(), []*UploadEntry{e}, &result)
	if _, kept := store.uploads[e.Key]; kept {
		t.Fatal("session kept past the shortened give-up bound")
	}
	if result.UploadSessionsAbandoned != 1 {
		t.Fatalf("abandoned = %d past the bound, want 1", result.UploadSessionsAbandoned)
	}
}

// Past the give-up bound every permanent abort refusal drops the session on
// the first reap: abandoned once, one error, the session gone from then on.
func TestCleanExpiredUploads_AbandonsAfterGiveUp(t *testing.T) {
	for _, tc := range abortStatusCases {
		if tc.aborted {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			expiredMultipartSession(store, 25*time.Hour)
			gc := testGC(store, newMockBlobStore(), false)
			st := &abortStub{status: tc.status, body: tc.body}
			gc.blob = newAbortStubStore(t, st)
			abandonedBefore := getCounterValue(t, "kvfs_gc_upload_sessions_abandoned_total", nil)

			var result GCResult
			const sweeps = 5
			for i := 0; i < sweeps; i++ {
				entries, err := store.ListAllUploadEntries()
				if err != nil {
					t.Fatalf("ListAllUploadEntries: %v", err)
				}
				gc.cleanExpiredUploads(context.Background(), entries, &result)
			}
			if _, kept := store.uploads["sess-mp"]; kept {
				t.Fatalf("session kept after %d sweeps past the give-up bound (%d abort attempts)", sweeps, st.deletes.Load())
			}
			if result.ExpiredUploadsCleaned != 0 || result.UploadSessionsAbandoned != 1 || result.Errors != 1 {
				t.Fatalf("cleaned=%d abandoned=%d errors=%d, want 0/1/1", result.ExpiredUploadsCleaned, result.UploadSessionsAbandoned, result.Errors)
			}
			if d := getCounterValue(t, "kvfs_gc_upload_sessions_abandoned_total", nil) - abandonedBefore; d != 1 {
				t.Fatalf("abandoned counter delta = %v, want 1", d)
			}
		})
	}
}

// A session without an Expires stamp ages from its revision's Created stamp
// plus the TTL, so the give-up bound applies to it the same way; a corrupt
// entry carries no multipart id and never reaches an abort.
func TestCleanExpiredUploads_NoExpiryUsesCreatedPlusTTL(t *testing.T) {
	created := time.Now().Add(-uploadSessionTTL - 25*time.Hour)
	if got := sessionExpiry(&UploadEntry{Key: "k", Created: created, Session: &UploadSession{ID: "k"}}); !got.Equal(created.Add(uploadSessionTTL)) {
		t.Fatalf("sessionExpiry(no Expires) = %v, want Created+TTL %v", got, created.Add(uploadSessionTTL))
	}
	if got := sessionExpiry(&UploadEntry{Key: "k", Created: created}); !got.Equal(created.Add(uploadSessionTTL)) {
		t.Fatalf("sessionExpiry(corrupt) = %v, want Created+TTL %v", got, created.Add(uploadSessionTTL))
	}
	stamped := time.Now().Add(-time.Hour).Unix()
	if got := sessionExpiry(&UploadEntry{Key: "k", Created: created, Session: &UploadSession{ID: "k", Expires: stamped}}); got.Unix() != stamped {
		t.Fatalf("sessionExpiry(Expires set) = %v, want the Expires stamp", got)
	}

	for _, tc := range []struct {
		name       string
		expiredFor time.Duration
		wantKept   bool
	}{
		{"inside the bound", time.Hour, true},
		{"past the bound", 25 * time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			s := &UploadSession{ID: "no-expiry", SpaceID: "s1", BlobID: "b1", S3MultipartID: "mp-1"}
			store.uploads[s.ID] = s
			store.uploadCreated[s.ID] = time.Now().Add(-uploadSessionTTL - tc.expiredFor)
			blob := newMockBlobStore()
			gc := testGC(store, blob, false)
			gc.blob = &failingAbortBlobStore{BlobStore: blob, err: errors.New("s3 unreachable")}

			entries, err := store.ListAllUploadEntries()
			if err != nil {
				t.Fatalf("ListAllUploadEntries: %v", err)
			}
			var result GCResult
			gc.cleanExpiredUploads(context.Background(), entries, &result)
			_, kept := store.uploads[s.ID]
			if kept != tc.wantKept {
				t.Fatalf("kept=%v, want %v (expired for %v by Created+TTL)", kept, tc.wantKept, tc.expiredFor)
			}
			if wantAbandoned := map[bool]int{true: 0, false: 1}[tc.wantKept]; result.UploadSessionsAbandoned != wantAbandoned {
				t.Fatalf("abandoned = %d, want %d", result.UploadSessionsAbandoned, wantAbandoned)
			}
		})
	}

	// Corrupt past the bound: reaped as corrupt, no abort attempted.
	store := newMockMetadataStore()
	store.corruptUploads["corrupt-1"] = time.Now().Add(-uploadSessionTTL - 25*time.Hour)
	blob := newMockBlobStore()
	gc := testGC(store, blob, false)
	gc.blob = &failingAbortBlobStore{BlobStore: blob, err: errors.New("must not be called")}
	entries, err := store.ListAllUploadEntries()
	if err != nil {
		t.Fatalf("ListAllUploadEntries: %v", err)
	}
	var result GCResult
	gc.cleanExpiredUploads(context.Background(), entries, &result)
	if result.CorruptUploadsReaped != 1 || result.UploadSessionsAbandoned != 0 || result.Errors != 0 {
		t.Fatalf("corrupt=%d abandoned=%d errors=%d, want 1/0/0", result.CorruptUploadsReaped, result.UploadSessionsAbandoned, result.Errors)
	}
}

// --- call-site counters ---

// The ghost reap drops the session over a failed abort (the space is gone)
// and counts the failure at its own site, not the reaper's.
func TestReapGhostSpace_CountsFailedAbort(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	gc := testGC(store, blob, false)
	gc.blob = &failingAbortBlobStore{BlobStore: blob, err: errors.New("s3 unreachable")}
	store.uploads["ghost-sess"] = &UploadSession{ID: "ghost-sess", SpaceID: "ghost-sp", BlobID: "b1", S3MultipartID: "mp-1"}

	ghostBefore := abortFailures(t, "ghost-reap")
	reaperBefore := abortFailures(t, "expired-reaper")
	res := &GCResult{}
	gc.reapGhostSpace(context.Background(), "ghost-sp", time.Now().Add(-time.Hour), res)

	if _, kept := store.uploads["ghost-sess"]; kept {
		t.Fatal("ghost reap kept the session of a space that no longer exists")
	}
	if res.ResidueKeysDeleted != 1 {
		t.Fatalf("ResidueKeysDeleted = %d, want 1", res.ResidueKeysDeleted)
	}
	if d := abortFailures(t, "ghost-reap") - ghostBefore; d != 1 {
		t.Fatalf("abort failures{site=ghost-reap} delta = %v, want 1", d)
	}
	if d := abortFailures(t, "expired-reaper") - reaperBefore; d != 0 {
		t.Fatalf("abort failures{site=expired-reaper} delta = %v, want 0", d)
	}
}

// Every abort call site has its series from construction, so a site that
// never failed scrapes as 0 rather than absent.
func TestMultipartAbortFailures_SitesPreInitialised(t *testing.T) {
	testGC(newMockMetadataStore(), newMockBlobStore(), false)
	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics["kvfs_multipart_abort_failures_total"]
	if !ok {
		t.Fatal("kvfs_multipart_abort_failures_total not registered")
	}
	for _, site := range []string{"expired-reaper", "ghost-reap", "space-teardown"} {
		if findMetric(mf, map[string]string{"site": site}) == nil {
			t.Errorf("series {site=%q} absent after newBlobGC", site)
		}
	}
}

// --- the between-sweeps reap tick ---

// orderRecordingStore records the order of the uploads-bucket calls a tick makes.
type orderRecordingStore struct {
	*mockMetadataStore
	mu    sync.Mutex
	calls []string
}

func (s *orderRecordingStore) record(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
}

func (s *orderRecordingStore) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

func (s *orderRecordingStore) PurgeDeletedUploads() error {
	s.record("purge")
	return s.mockMetadataStore.PurgeDeletedUploads()
}

func (s *orderRecordingStore) ListAllUploadEntries() ([]*UploadEntry, error) {
	s.record("list")
	return s.mockMetadataStore.ListAllUploadEntries()
}

func (s *orderRecordingStore) DeleteUpload(uploadID string) error {
	s.record("delete:" + uploadID)
	return s.mockMetadataStore.DeleteUpload(uploadID)
}

// reapRuns reads the tick outcome counter for the test prefix.
func reapRuns(t *testing.T, outcome string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_gc_upload_reap_runs_total", map[string]string{"prefix": "oc", "outcome": outcome})
}

// A tick compacts the tombstones first and reaps from the listing that
// follows, under the sweep lease, and releases the lease when done.
func TestReapUploadsTick_CompactsThenReaps(t *testing.T) {
	store := newMockMetadataStore()
	store.uploads["expired-1"] = &UploadSession{ID: "expired-1", SpaceID: "s1", BlobID: "b1", Expires: time.Now().Add(-time.Hour).Unix()}
	store.uploads["live-1"] = &UploadSession{ID: "live-1", SpaceID: "s1", BlobID: "b2", Expires: time.Now().Add(uploadSessionTTL).Unix()}
	rec := &orderRecordingStore{mockMetadataStore: store}
	log := zerolog.Nop()
	gc := newBlobGC(rec, newMockBlobStore(), gcOpts(false), &log)
	okBefore := reapRuns(t, "ok")

	result := gc.reapUploadsTick(context.Background())

	want := []string{"purge", "list", "delete:expired-1"}
	got := rec.recorded()
	if len(got) != len(want) {
		t.Fatalf("uploads-bucket calls = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("uploads-bucket calls = %v, want %v (compaction must precede the listing)", got, want)
		}
	}
	if _, kept := store.uploads["live-1"]; !kept {
		t.Fatal("live session reaped by the tick")
	}
	if result.ExpiredUploadsCleaned != 1 || result.Errors != 0 {
		t.Fatalf("cleaned=%d errors=%d, want 1/0", result.ExpiredUploadsCleaned, result.Errors)
	}
	if d := reapRuns(t, "ok") - okBefore; d != 1 {
		t.Fatalf("reap runs{outcome=ok} delta = %v, want 1", d)
	}
	if h := lockHolder(store, "gc-sweep"); h != "" {
		t.Fatalf("sweep lease still held by %q after the tick", h)
	}
}

// A tick that finds the sweep lease held does nothing and counts lock_held.
func TestReapUploadsTick_SkipsWhenLockHeld(t *testing.T) {
	store := newMockMetadataStore()
	store.uploads["expired-1"] = &UploadSession{ID: "expired-1", SpaceID: "s1", BlobID: "b1", Expires: time.Now().Add(-time.Hour).Unix()}
	store.setLock("gc-sweep", "other-pod", time.Hour)
	gc := testGC(store, newMockBlobStore(), false)
	heldBefore := reapRuns(t, "lock_held")
	okBefore := reapRuns(t, "ok")

	result := gc.reapUploadsTick(context.Background())

	if _, kept := store.uploads["expired-1"]; !kept {
		t.Fatal("the tick reaped under a lease another pod holds")
	}
	if store.purgeDeletedUploadsCalls != 0 {
		t.Fatalf("purge calls = %d under a held lease, want 0", store.purgeDeletedUploadsCalls)
	}
	if result != (GCResult{}) {
		t.Fatalf("result = %+v under a held lease, want zero", result)
	}
	if d := reapRuns(t, "lock_held") - heldBefore; d != 1 {
		t.Fatalf("reap runs{outcome=lock_held} delta = %v, want 1", d)
	}
	if d := reapRuns(t, "ok") - okBefore; d != 0 {
		t.Fatalf("reap runs{outcome=ok} delta = %v, want 0", d)
	}
	if h := lockHolder(store, "gc-sweep"); h != "other-pod" {
		t.Fatalf("other pod's lease mangled: holder=%q", h)
	}
}

// The tick is not a sweep: it observes no run duration, scans and deletes
// no blobs, and still reaps the expired session.
func TestReapUploadsTick_DoesNotObserveRunDuration(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	setupSpaceEmpty(store, "space-1", "root-1")
	orphanKey := BlobKey("space-1", "orphan-blob")
	blob.blobs[orphanKey] = []byte("x")
	blob.blobTimes = map[string]time.Time{orphanKey: time.Now().Add(-48 * time.Hour)}
	store.uploads["expired-1"] = &UploadSession{ID: "expired-1", SpaceID: "space-1", BlobID: "b1", Expires: time.Now().Add(-time.Hour).Unix()}
	gc := testGC(store, blob, false)

	runsBefore := getHistogramCount(t, "kvfs_gc_run_duration_seconds", nil)
	scannedBefore := getCounterValue(t, "kvfs_gc_blobs_scanned_total", nil)
	deletedBefore := getCounterValue(t, "kvfs_gc_blobs_deleted_total", nil)

	result := gc.reapUploadsTick(context.Background())

	if result.ExpiredUploadsCleaned != 1 {
		t.Fatalf("cleaned = %d, want 1", result.ExpiredUploadsCleaned)
	}
	if result.BlobsScanned != 0 || result.BlobsDeleted != 0 || result.Duration != 0 {
		t.Fatalf("scanned=%d deleted=%d duration=%v, want 0/0/0: the tick is not a sweep", result.BlobsScanned, result.BlobsDeleted, result.Duration)
	}
	if d := getHistogramCount(t, "kvfs_gc_run_duration_seconds", nil) - runsBefore; d != 0 {
		t.Fatalf("run duration observations delta = %d, want 0", d)
	}
	if d := getCounterValue(t, "kvfs_gc_blobs_scanned_total", nil) - scannedBefore; d != 0 {
		t.Fatalf("blobs scanned delta = %v, want 0", d)
	}
	if d := getCounterValue(t, "kvfs_gc_blobs_deleted_total", nil) - deletedBefore; d != 0 {
		t.Fatalf("blobs deleted delta = %v, want 0", d)
	}
	if _, ok := blob.blobs[orphanKey]; !ok {
		t.Fatal("the tick deleted an orphan blob; only the sweep's gated verdict may")
	}
}

// Every tick outcome has its series from construction.
func TestReapUploadsTick_OutcomesPreInitialised(t *testing.T) {
	testGC(newMockMetadataStore(), newMockBlobStore(), false)
	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics["kvfs_gc_upload_reap_runs_total"]
	if !ok {
		t.Fatal("kvfs_gc_upload_reap_runs_total not registered")
	}
	for _, outcome := range []string{"ok", "lock_held", "error"} {
		if findMetric(mf, map[string]string{"prefix": "oc", "outcome": outcome}) == nil {
			t.Errorf("series {prefix=oc,outcome=%q} absent after newBlobGC", outcome)
		}
	}
}

// --- the interval tick retries a held lease ---

// acquireCountingStore counts sweep-lease attempts and stamps the first success.
type acquireCountingStore struct {
	*mockMetadataStore
	mu       sync.Mutex
	attempts int
	acquired time.Time
}

func (s *acquireCountingStore) TryAcquireLock(key, holder string, ttl time.Duration) (bool, error) {
	ok, err := s.mockMetadataStore.TryAcquireLock(key, holder, ttl)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	if ok && s.acquired.IsZero() {
		s.acquired = time.Now()
	}
	return ok, err
}

func (s *acquireCountingStore) snapshot() (int, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts, s.acquired
}

// An interval tick that finds the lease held retries within the retry budget
// instead of waiting a whole interval: with a 1 s interval and the lease
// released at 1.2 s, the sweep runs well before the 2 s tick.
func TestGCLoop_DailyTickRetriesOnContention(t *testing.T) {
	store := newMockMetadataStore()
	counting := &acquireCountingStore{mockMetadataStore: store}
	withShortGCTimings(t, 500*time.Millisecond, 50*time.Millisecond)
	opts := gcOpts(false)
	opts.GCInterval = "1s"
	opts.GCUploadReapInterval = "0"
	log := zerolog.Nop()
	gc := newBlobGC(counting, newMockBlobStore(), opts, &log)
	gc.holderID = "new-pod"

	start := time.Now()
	store.setLock("gc-sweep", "other-pod", 1200*time.Millisecond)

	done := make(chan struct{})
	var stopOnce sync.Once
	stop := func() { stopOnce.Do(func() { close(gc.stopCh) }) }
	t.Cleanup(func() {
		stop()
		<-done
	})
	go func() {
		gc.loop()
		close(done)
	}()

	deadline := time.After(1700 * time.Millisecond)
	for {
		attempts, acquired := counting.snapshot()
		if !acquired.IsZero() {
			stop()
			<-done
			waited := acquired.Sub(start)
			t.Logf("lease taken after %v and %d attempts", waited, attempts)
			if waited < 1100*time.Millisecond {
				t.Fatalf("lease taken after %v while the other pod still held it", waited)
			}
			if attempts < 3 {
				t.Fatalf("attempts = %d before the lease was taken, want at least 3 (the tick, then retries)", attempts)
			}
			return
		}
		select {
		case <-deadline:
			attempts, _ := counting.snapshot()
			t.Fatalf("no sweep within 1.7 s of the first tick finding the lease held (%d attempts): the interval tick did not retry", attempts)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
