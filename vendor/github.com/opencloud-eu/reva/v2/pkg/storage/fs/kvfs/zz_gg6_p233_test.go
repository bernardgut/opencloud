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

// The blob-delete gate reports a rescue and a deferral, but a rebuild that
// rescues nothing leaves no trace and no per-space verdict window is
// exported, so a live sweep whose window a write storm exercised without a
// straddle looks exactly like a quiet one. The tests here show what each
// observable proves, and which conditions a live storm must meet before its
// kept counter can move at all.

package kvfs

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// --- helpers ---

// metricSnapshot keys every kvfs series by name and labels and reads its
// moving quantity: the counter or gauge value, or the sample count of a
// histogram or summary (the nil-safe getters read 0 for the other kinds).
func metricSnapshot(t *testing.T) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for name, mf := range gatherKVFSMetrics(t) {
		for _, m := range mf.GetMetric() {
			parts := []string{name}
			var labels []string
			for _, lp := range m.GetLabel() {
				labels = append(labels, lp.GetName()+"="+lp.GetValue())
			}
			sort.Strings(labels)
			key := strings.Join(append(parts, labels...), ",")
			out[key] = m.GetCounter().GetValue() + m.GetGauge().GetValue() +
				float64(m.GetHistogram().GetSampleCount()) + float64(m.GetSummary().GetSampleCount())
		}
	}
	return out
}

// movedSeries lists the series whose moving quantity changed between two
// snapshots, new series included.
func movedSeries(before, after map[string]float64) []string {
	var moved []string
	for k, v := range after {
		if b, ok := before[k]; !ok || b != v {
			moved = append(moved, k)
		}
	}
	sort.Strings(moved)
	return moved
}

// seriesOnlyIn returns the entries of a that b lacks.
func seriesOnlyIn(a, b []string) []string {
	set := map[string]bool{}
	for _, k := range b {
		set[k] = true
	}
	var out []string
	for _, k := range a {
		if !set[k] {
			out = append(out, k)
		}
	}
	return out
}

// histogramCountOrZero reads a histogram's sample count and reports 0 for an
// absent family or series, so a missing metric fails the assertion that
// names it instead of the helper.
func histogramCountOrZero(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	mf, ok := gatherKVFSMetrics(t)[name]
	if !ok {
		return 0
	}
	m := findMetric(mf, labels)
	if m == nil {
		return 0
	}
	return m.GetHistogram().GetSampleCount()
}

// captureCountingStore counts the gate's sequence captures.
type captureCountingStore struct {
	MetadataStore
	mu       sync.Mutex
	captures int
}

func (c *captureCountingStore) SpaceRefSeqs(spaceID string) (RefSeqs, error) {
	c.mu.Lock()
	c.captures++
	c.mu.Unlock()
	return c.MetadataStore.SpaceRefSeqs(spaceID)
}

func (c *captureCountingStore) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.captures
}

// plantedOrphanFixture is a space holding one unreferenced blob older than
// the cutoff: the planted-orphan shape that makes the gate reach its
// re-check.
func plantedOrphanFixture() (*mockMetadataStore, *mockBlobStore, string) {
	mock := newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	blob := newMockBlobStore()
	key := BlobKey("s1", "planted")
	blob.blobs[key] = []byte("unreferenced")
	blob.blobTimes = map[string]time.Time{key: time.Now().Add(-2 * time.Hour)}
	return mock, blob, key
}

// restoreStraddleFixture is a trashed file whose restore (node written, entry
// removed) lands right after the first nodes listing, so the first build
// holds its blob in neither set. The listing hook returns the pre-restore
// view. blobAge sets how old the file's blob is.
func restoreStraddleFixture(blobAge time.Duration) (mock *mockMetadataStore, blob *mockBlobStore, key string, nodesHook func() ([]*NodeEntry, error)) {
	mock = newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	blob = newMockBlobStore()
	key = BlobKey("s1", "blob-restored")
	blob.blobs[key] = []byte("restored content")
	blob.blobTimes = map[string]time.Time{key: time.Now().Add(-blobAge)}
	node := &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-restored"}
	mock.trash["s1.t1"] = &TrashEntry{Key: "t1", NodeID: "f1", SpaceID: "s1", OriginalPath: "/a.txt", Node: *node}
	mock.trashRevs["s1.t1"] = 1
	nodesHook = func() ([]*NodeEntry, error) {
		mock.mu.Lock()
		root := mock.nodes["s1.root"]
		mock.nodes["s1.f1"] = node
		mock.nodeRevs["s1.f1"] = 1
		delete(mock.trash, "s1.t1")
		mock.mu.Unlock()
		return []*NodeEntry{root}, nil
	}
	return mock, blob, key, nodesHook
}

func keptDelta(t *testing.T, prefix, reason string, before float64) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", map[string]string{"prefix": prefix, "reason": reason}) - before
}

func keptNow(t *testing.T, prefix, reason string) float64 {
	t.Helper()
	return getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", map[string]string{"prefix": prefix, "reason": reason})
}

func uniquePrefix(tag string) string {
	return fmt.Sprintf("%s-%d", tag, time.Now().UnixNano())
}

// --- the gap: an exercised window that rescues nothing is invisible ---

// A sweep whose verdict window a reference write exercised (the captures
// differ, the gate rebuilds, the rebuild rescues nothing) must leave some
// trace that a quiet sweep over the same space does not: a result field, a
// counter or a histogram. Without one, a live storm that overlapped the
// window without straddling it reads exactly like a storm that missed it.
func TestGCSweep_RebuildThatRescuesNothing_LeavesAnObservableTrace(t *testing.T) {
	prefix := uniquePrefix("trace")
	run := func(moved bool) (GCResult, []string) {
		mock, blob, _ := plantedOrphanFixture()
		seqs := []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 1, Versions: 1, Trash: 1}}
		if moved {
			// One benign write into the nodes subset between the capture and
			// the re-check; quiet again after the rebuild.
			seqs = []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}}
		}
		st := &straddleStore{MetadataStore: mock, seqs: seqs}
		opts := gcOpts(false)
		opts.BucketPrefix = prefix
		log := zerolog.Nop()
		gc := newBlobGC(st, blob, opts, &log)
		before := metricSnapshot(t)
		res := gc.Run(context.Background())
		after := metricSnapshot(t)
		return res, movedSeries(before, after)
	}

	quiet, quietMoved := run(false)
	rebuilt, rebuiltMoved := run(true)

	// Fixture guards: both sweeps delete the orphan, the rebuild rescued
	// nothing and the second re-check saw no further write.
	if quiet.BlobsDeleted != 1 || rebuilt.BlobsDeleted != 1 {
		t.Fatalf("fixture: deleted quiet=%d rebuilt=%d, want 1 and 1", quiet.BlobsDeleted, rebuilt.BlobsDeleted)
	}
	if rebuilt.CandidatesRescued != 0 || rebuilt.CandidatesDeferred != 0 {
		t.Fatalf("fixture: rebuilt sweep rescued=%d deferred=%d, want 0 and 0", rebuilt.CandidatesRescued, rebuilt.CandidatesDeferred)
	}

	quiet.Duration, rebuilt.Duration = 0, 0
	resultDiffers := quiet != rebuilt
	extra := seriesOnlyIn(rebuiltMoved, quietMoved)
	t.Logf("rebuilt sweep: deleted=%d rescued=%d deferred=%d | result differs from the quiet sweep=%v | series moved in the quiet sweep=%v | moved only in the rebuilt sweep=%v",
		rebuilt.BlobsDeleted, rebuilt.CandidatesRescued, rebuilt.CandidatesDeferred, resultDiffers, quietMoved, extra)
	if !resultDiffers && len(extra) == 0 {
		t.Fatalf("UNOBSERVABLE WINDOW: the sweep rebuilt its reference set after a moved capture and left no trace a quiet sweep lacks")
	}
}

// --- the rebuild counter: one series per outcome ---

// Every rebuild is counted by outcome under the instance's prefix: empty
// when it rescued nothing, rescued when it found a live reference; the kept
// counter keeps its meaning (a rescue still counts rebuild-caught).
func TestGCSweep_ReferenceRebuilds_CountedByOutcome(t *testing.T) {
	const metric = "kvfs_gc_reference_rebuilds_total"
	rebuilds := func(prefix, outcome string) float64 {
		return getCounterValue(t, metric, map[string]string{"prefix": prefix, "outcome": outcome})
	}

	t.Run("empty", func(t *testing.T) {
		prefix := uniquePrefix("rb-empty")
		mock, blob, _ := plantedOrphanFixture()
		st := &straddleStore{MetadataStore: mock, seqs: []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}}}
		opts := gcOpts(false)
		opts.BucketPrefix = prefix
		log := zerolog.Nop()
		gc := newBlobGC(st, blob, opts, &log)
		_, present := gatherKVFSMetrics(t)[metric]
		emptyBefore, rescuedBefore := rebuilds(prefix, "empty"), rebuilds(prefix, "rescued")
		res := gc.Run(context.Background())
		emptyDelta, rescuedDelta := rebuilds(prefix, "empty")-emptyBefore, rebuilds(prefix, "rescued")-rescuedBefore
		t.Logf("sweep: deleted=%d rescued=%d deferred=%d | %s registered=%v | delta empty=%v rescued=%v",
			res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred, metric, present, emptyDelta, rescuedDelta)
		if res.BlobsDeleted != 1 || res.CandidatesRescued != 0 {
			t.Fatalf("fixture: deleted=%d rescued=%d, want 1 and 0", res.BlobsDeleted, res.CandidatesRescued)
		}
		if emptyDelta != 1 || rescuedDelta != 0 {
			t.Fatalf("UNCOUNTED REBUILD: %s{outcome=empty} delta = %v (want 1), {outcome=rescued} delta = %v (want 0)", metric, emptyDelta, rescuedDelta)
		}
	})

	t.Run("rescued", func(t *testing.T) {
		prefix := uniquePrefix("rb-rescued")
		mock, blob, key, nodesHook := restoreStraddleFixture(2 * time.Hour)
		st := &straddleStore{
			MetadataStore: mock,
			seqs:          []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 2}, {Nodes: 2, Versions: 1, Trash: 2}},
			nodes:         []func() ([]*NodeEntry, error){nodesHook},
		}
		opts := gcOpts(false)
		opts.BucketPrefix = prefix
		log := zerolog.Nop()
		gc := newBlobGC(st, blob, opts, &log)
		keptBefore := keptNow(t, prefix, "rebuild-caught")
		emptyBefore, rescuedBefore := rebuilds(prefix, "empty"), rebuilds(prefix, "rescued")
		res := gc.Run(context.Background())
		kept := keptDelta(t, prefix, "rebuild-caught", keptBefore)
		emptyDelta, rescuedDelta := rebuilds(prefix, "empty")-emptyBefore, rebuilds(prefix, "rescued")-rescuedBefore
		_, blobKept := blob.blobs[key]
		t.Logf("sweep: deleted=%d rescued=%d deferred=%d blob kept=%v | kept{rebuild-caught} delta=%v | %s delta rescued=%v empty=%v",
			res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred, blobKept, kept, metric, rescuedDelta, emptyDelta)
		if !blobKept || res.CandidatesRescued != 1 || kept != 1 {
			t.Fatalf("fixture: blob kept=%v rescued=%d kept delta=%v, want true, 1, 1", blobKept, res.CandidatesRescued, kept)
		}
		if rescuedDelta != 1 || emptyDelta != 0 {
			t.Fatalf("UNCOUNTED REBUILD: %s{outcome=rescued} delta = %v (want 1), {outcome=empty} delta = %v (want 0)", metric, rescuedDelta, emptyDelta)
		}
	})
}

// --- the verdict window: observed per space that reached the re-check ---

// A space whose verdict reaches the re-check contributes one observation of
// its window (first capture to last) under the instance's prefix; a fully
// referenced space, which never re-checks, contributes none.
func TestGCSweep_VerdictWindow_ObservedWhenTheRecheckRuns(t *testing.T) {
	const metric = "kvfs_gc_verdict_window_seconds"
	prefix := uniquePrefix("window")
	labels := map[string]string{"prefix": prefix}
	log := zerolog.Nop()

	mock, blob, _ := plantedOrphanFixture()
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	gc := newBlobGC(mock, blob, opts, &log)
	before := histogramCountOrZero(t, metric, labels)
	res := gc.Run(context.Background())
	withCandidate := histogramCountOrZero(t, metric, labels) - before

	full := newMockMetadataStore()
	setupSpaceEmpty(full, "s1", "root")
	full.nodes["s1.f1"] = &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-live"}
	full.nodeRevs["s1.f1"] = 1
	fullBlob := newMockBlobStore()
	fullBlob.blobs[BlobKey("s1", "blob-live")] = []byte("live")
	fullBlob.blobTimes = map[string]time.Time{BlobKey("s1", "blob-live"): time.Now().Add(-2 * time.Hour)}
	gc2 := newBlobGC(full, fullBlob, opts, &log)
	before = histogramCountOrZero(t, metric, labels)
	res2 := gc2.Run(context.Background())
	withoutCandidate := histogramCountOrZero(t, metric, labels) - before

	_, present := gatherKVFSMetrics(t)[metric]
	t.Logf("candidate sweep: deleted=%d | fully referenced sweep: deleted=%d | %s registered=%v | observations with candidate=%d without=%d",
		res.BlobsDeleted, res2.BlobsDeleted, metric, present, withCandidate, withoutCandidate)
	if res.BlobsDeleted != 1 || res2.BlobsDeleted != 0 {
		t.Fatalf("fixture: deleted candidate=%d full=%d, want 1 and 0", res.BlobsDeleted, res2.BlobsDeleted)
	}
	if withCandidate != 1 || withoutCandidate != 0 {
		t.Fatalf("UNOBSERVED WINDOW: %s{prefix} observations: with a candidate %d (want 1), without %d (want 0)", metric, withCandidate, withoutCandidate)
	}
}

// --- pins: what a live kept reading can and cannot mean ---

// With no delete candidate the gate captures once and returns before any
// re-check, however many reference writes land: a storm over a fully
// referenced space cannot move either kept series.
func TestGCSweep_NoCandidate_GateCapturesOnce_KeptCannotMove(t *testing.T) {
	prefix := uniquePrefix("nocand")
	mock := newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	mock.nodes["s1.f1"] = &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-live"}
	mock.nodeRevs["s1.f1"] = 1
	blob := newMockBlobStore()
	key := BlobKey("s1", "blob-live")
	blob.blobs[key] = []byte("live content")
	blob.blobTimes = map[string]time.Time{key: time.Now().Add(-2 * time.Hour)}
	// Sequences that move on every read: a storm writing throughout.
	st := &straddleStore{MetadataStore: mock, seqs: []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 2, Trash: 2}, {Nodes: 3, Versions: 3, Trash: 3}, {Nodes: 4, Versions: 4, Trash: 4}}}
	cs := &captureCountingStore{MetadataStore: st}
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	gc := newBlobGC(cs, blob, opts, &log)
	caughtBefore, deferredBefore := keptNow(t, prefix, "rebuild-caught"), keptNow(t, prefix, "write-conflict-deferred")

	res := gc.Run(context.Background())

	caught, deferred := keptDelta(t, prefix, "rebuild-caught", caughtBefore), keptDelta(t, prefix, "write-conflict-deferred", deferredBefore)
	_, blobKept := blob.blobs[key]
	t.Logf("captures=%d deleted=%d rescued=%d deferred=%d blob kept=%v | kept delta rebuild-caught=%v write-conflict-deferred=%v",
		cs.count(), res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred, blobKept, caught, deferred)
	if !blobKept || res.BlobsDeleted != 0 {
		t.Fatalf("a fully referenced space lost a blob: kept=%v deleted=%d", blobKept, res.BlobsDeleted)
	}
	if cs.count() != 1 {
		t.Fatalf("captures = %d, want 1: the gate re-checked a space that had no candidate", cs.count())
	}
	if caught != 0 || deferred != 0 {
		t.Fatalf("kept moved without a candidate: rebuild-caught %v, write-conflict-deferred %v", caught, deferred)
	}
}

// write-conflict-deferred counts a benign write at both checks: the deferred
// candidate was unreferenced throughout and goes on the next quiet sweep. A
// deferred reading proves that writes overlapped the verdict, not that a
// live reference was ever at risk.
func TestGCSweep_DeferredCountsABenignWrite_NotOnlyAStraddle(t *testing.T) {
	prefix := uniquePrefix("benign")
	mock, blob, key := plantedOrphanFixture()
	// Moved at the re-check, moved again after the rebuild, then quiet.
	st := &straddleStore{MetadataStore: mock, seqs: []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}, {Nodes: 3, Versions: 1, Trash: 1}}}
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	gc := newBlobGC(st, blob, opts, &log)
	caughtBefore, deferredBefore := keptNow(t, prefix, "rebuild-caught"), keptNow(t, prefix, "write-conflict-deferred")

	stormy := gc.Run(context.Background())
	caught, deferred := keptDelta(t, prefix, "rebuild-caught", caughtBefore), keptDelta(t, prefix, "write-conflict-deferred", deferredBefore)
	_, keptAfterStorm := blob.blobs[key]
	quiet := gc.Run(context.Background())
	_, keptAfterQuiet := blob.blobs[key]
	t.Logf("storm sweep: deleted=%d rescued=%d deferred=%d blob kept=%v | kept delta rebuild-caught=%v write-conflict-deferred=%v | quiet sweep: deleted=%d blob kept=%v",
		stormy.BlobsDeleted, stormy.CandidatesRescued, stormy.CandidatesDeferred, keptAfterStorm, caught, deferred, quiet.BlobsDeleted, keptAfterQuiet)
	if stormy.CandidatesDeferred != 1 || deferred != 1 || stormy.BlobsDeleted != 0 || !keptAfterStorm {
		t.Fatalf("storm sweep: deferred=%d (counter delta %v) deleted=%d kept=%v, want 1, 1, 0, true", stormy.CandidatesDeferred, deferred, stormy.BlobsDeleted, keptAfterStorm)
	}
	if caught != 0 || stormy.CandidatesRescued != 0 {
		t.Fatalf("a benign write counted as a caught straddle: rescued=%d rebuild-caught delta=%v", stormy.CandidatesRescued, caught)
	}
	if quiet.BlobsDeleted != 1 || keptAfterQuiet {
		t.Fatalf("quiet sweep: deleted=%d blob kept=%v, want 1 and false: the deferred candidate was a real orphan", quiet.BlobsDeleted, keptAfterQuiet)
	}
}

// Control pin: a restore of a file with an old blob that lands between the
// nodes and trash listings is the one live shape that moves rebuild-caught,
// and the gate keeps its blob. A gate that no longer rescues fails here.
func TestGCSweep_RestoreStraddle_RebuildCaught_IsTheCaughtStraddleSignal(t *testing.T) {
	prefix := uniquePrefix("straddle")
	mock, blob, key, nodesHook := restoreStraddleFixture(2 * time.Hour)
	st := &straddleStore{
		MetadataStore: mock,
		seqs:          []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 2}, {Nodes: 2, Versions: 1, Trash: 2}},
		nodes:         []func() ([]*NodeEntry, error){nodesHook},
	}
	cs := &captureCountingStore{MetadataStore: st}
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	gc := newBlobGC(cs, blob, opts, &log)
	caughtBefore, deferredBefore := keptNow(t, prefix, "rebuild-caught"), keptNow(t, prefix, "write-conflict-deferred")

	res := gc.Run(context.Background())

	caught, deferred := keptDelta(t, prefix, "rebuild-caught", caughtBefore), keptDelta(t, prefix, "write-conflict-deferred", deferredBefore)
	_, blobKept := blob.blobs[key]
	t.Logf("captures=%d deleted=%d rescued=%d deferred=%d blob kept=%v | kept delta rebuild-caught=%v write-conflict-deferred=%v",
		cs.count(), res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred, blobKept, caught, deferred)
	if !blobKept || res.BlobsDeleted != 0 {
		t.Fatalf("CONTENT LOSS: the restored file's blob was deleted across the straddle (deleted=%d)", res.BlobsDeleted)
	}
	if res.CandidatesRescued != 1 || caught != 1 || deferred != 0 {
		t.Fatalf("rescued=%d rebuild-caught delta=%v write-conflict-deferred delta=%v, want 1, 1, 0", res.CandidatesRescued, caught, deferred)
	}
	if cs.count() != 2 {
		t.Fatalf("captures = %d, want 2 (capture, re-check): a rebuild that rescues every candidate returns before a third capture", cs.count())
	}
}

// The same straddle over a file whose blob is younger than the cutoff never
// produces a candidate: the blob is safe by age, the gate captures once and
// kept stays at zero. A storm over files uploaded less than the minimum age
// before the sweep is blind.
func TestGCSweep_RestoreStraddle_YoungBlob_NeverACandidate(t *testing.T) {
	prefix := uniquePrefix("young")
	mock, blob, key, nodesHook := restoreStraddleFixture(10 * time.Minute)
	st := &straddleStore{
		MetadataStore: mock,
		seqs:          []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 2}, {Nodes: 2, Versions: 1, Trash: 2}},
		nodes:         []func() ([]*NodeEntry, error){nodesHook},
	}
	cs := &captureCountingStore{MetadataStore: st}
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	gc := newBlobGC(cs, blob, opts, &log)
	caughtBefore, deferredBefore := keptNow(t, prefix, "rebuild-caught"), keptNow(t, prefix, "write-conflict-deferred")

	res := gc.Run(context.Background())

	caught, deferred := keptDelta(t, prefix, "rebuild-caught", caughtBefore), keptDelta(t, prefix, "write-conflict-deferred", deferredBefore)
	_, blobKept := blob.blobs[key]
	t.Logf("captures=%d deleted=%d rescued=%d deferred=%d blob kept=%v | kept delta rebuild-caught=%v write-conflict-deferred=%v",
		cs.count(), res.BlobsDeleted, res.CandidatesRescued, res.CandidatesDeferred, blobKept, caught, deferred)
	if !blobKept || res.BlobsDeleted != 0 {
		t.Fatalf("CONTENT LOSS: a young restored blob was deleted (deleted=%d)", res.BlobsDeleted)
	}
	if cs.count() != 1 || res.CandidatesRescued != 0 || caught != 0 || deferred != 0 {
		t.Fatalf("captures=%d rescued=%d rebuild-caught delta=%v write-conflict-deferred delta=%v, want 1, 0, 0, 0: a young blob is never a candidate, so the straddle is invisible to kept", cs.count(), res.CandidatesRescued, caught, deferred)
	}
}
