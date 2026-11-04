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

// Run-level GC observability: reconciler failures reach the run result, the
// gate's kept counter carries the instance prefix and exists from start, and
// a completed run adds its scanned count.

package kvfs

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
)

// listingDeadlineError produces the error a listing returns when its drain
// deadline passes without proof: a watcher that never delivers.
func listingDeadlineError(t *testing.T, bucket string) error {
	t.Helper()
	w := scriptedWatcher(nil, false)
	proof := listingProof{lastSeq: func() (uint64, error) { return 0, nil }, deadline: 10 * time.Millisecond}
	err := consumeListing(w, bucket, proof, func(nats.KeyValueEntry) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "did not prove completeness") {
		t.Fatalf("consumeListing without deliveries = %v, want the deadline error", err)
	}
	return err
}

// trashListTimeoutStore fails the second trash listing of a run with a
// listing-deadline error: the first serves the blob verdict, the second is
// reconcileTrash's.
type trashListTimeoutStore struct {
	*mockMetadataStore
	err   error
	calls int32
}

func (s *trashListTimeoutStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	if atomic.AddInt32(&s.calls, 1) == 2 {
		return nil, s.err
	}
	return s.mockMetadataStore.ListTrash(spaceID)
}

// A reconciler listing that hits the drain deadline counts on the run and on
// GCErrors; the sweep still completes.
func TestGCRun_CountsReconcilerListingTimeout(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceEmpty(store, "s1", "root")
	wrapped := &trashListTimeoutStore{mockMetadataStore: store, err: listingDeadlineError(t, "t-trash")}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, newMockBlobStore(), gcOpts(false), &log)

	errsBefore := getCounterValue(t, "kvfs_gc_errors_total", nil)
	res := gc.Run(context.Background())

	if res.Duration == 0 {
		t.Fatal("the sweep did not complete")
	}
	if res.Errors != 1 {
		t.Fatalf("result.Errors = %d, want 1: the timed-out reconciler listing must reach the run", res.Errors)
	}
	if d := getCounterValue(t, "kvfs_gc_errors_total", nil) - errsBefore; d != 1 {
		t.Fatalf("gc_errors delta = %v, want 1", d)
	}
	if res.TrashReconciled != 0 {
		t.Fatalf("TrashReconciled = %d after a failed trash listing, want 0", res.TrashReconciled)
	}
}

// Both kept series exist at zero for the instance's prefix as soon as the GC
// is built, so a scrape distinguishes "never intervened" from "not exported".
func TestNewBlobGC_PreinitialisesKeptSeries(t *testing.T) {
	prefix := fmt.Sprintf("pre-%d", time.Now().UnixNano())
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	newBlobGC(newMockMetadataStore(), newMockBlobStore(), opts, &log)

	mf, ok := gatherKVFSMetrics(t)["kvfs_gc_delete_candidates_kept_total"]
	if !ok {
		t.Fatal("kvfs_gc_delete_candidates_kept_total not registered")
	}
	for _, reason := range []string{"rebuild-caught", "write-conflict-deferred"} {
		m := findMetric(mf, map[string]string{"prefix": prefix, "reason": reason})
		if m == nil {
			t.Fatalf("series {prefix=%q, reason=%q} absent after newBlobGC", prefix, reason)
		}
		if v := m.GetCounter().GetValue(); v != 0 {
			t.Fatalf("series {prefix=%q, reason=%q} = %v at start, want 0", prefix, reason, v)
		}
	}
}

// The gate's kept counter is labelled with the instance's bucket prefix: a
// rescue on one instance moves that instance's series only.
func TestGCCandidatesKept_LabelledByPrefix(t *testing.T) {
	prefix := fmt.Sprintf("lbl-%d", time.Now().UnixNano())
	mock := newMockMetadataStore()
	setupSpaceEmpty(mock, "s1", "root")
	blob := newMockBlobStore()
	blobKey := BlobKey("s1", "blob-restored")
	blob.blobs[blobKey] = []byte("restored content")
	blob.blobTimes = map[string]time.Time{blobKey: time.Now().Add(-2 * time.Hour)}

	restoredNode := &NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-restored"}
	rootOnly := func() ([]*NodeEntry, error) {
		mock.mu.Lock()
		root := mock.nodes["s1.root"]
		mock.nodes["s1.f1"] = restoredNode
		mock.nodeRevs["s1.f1"] = 1
		mock.mu.Unlock()
		return []*NodeEntry{root}, nil
	}
	st := &straddleStore{
		MetadataStore: mock,
		seqs:          []RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}},
		nodes:         []func() ([]*NodeEntry, error){rootOnly},
	}
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	gc := newBlobGC(st, blob, opts, &log)

	mine := map[string]string{"prefix": prefix, "reason": "rebuild-caught"}
	other := map[string]string{"prefix": "oc", "reason": "rebuild-caught"}
	before, otherBefore := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", mine), getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", other)
	res := gc.Run(context.Background())

	if res.CandidatesRescued != 1 {
		t.Fatalf("rescued = %d, want 1", res.CandidatesRescued)
	}
	if d := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", mine) - before; d != 1 {
		t.Fatalf("kept{prefix=%q} delta = %v, want 1: the rescue must land on the instance's series", prefix, d)
	}
	if d := getCounterValue(t, "kvfs_gc_delete_candidates_kept_total", other) - otherBefore; d != 0 {
		t.Fatalf("kept{prefix=oc} delta = %v, want 0: another instance's series moved", d)
	}
}

// A completed run adds its scanned count to the per-run counter, beside the
// run duration observation; the per-blob counter keeps moving during the run.
func TestGCRun_AddsScannedAtCompletion(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceEmpty(store, "s1", "root")
	blob := newMockBlobStore()
	blob.blobTimes = map[string]time.Time{}
	for i := 0; i < 3; i++ {
		k := BlobKey("s1", fmt.Sprintf("young-%d", i))
		blob.blobs[k] = []byte("x")
		blob.blobTimes[k] = time.Now()
	}
	gc := testGC(store, blob, false)

	runBefore := getCounterValue(t, "kvfs_gc_run_blobs_scanned_total", nil)
	blobBefore := getCounterValue(t, "kvfs_gc_blobs_scanned_total", nil)
	res := gc.Run(context.Background())

	if res.BlobsScanned != 3 {
		t.Fatalf("BlobsScanned = %d, want 3", res.BlobsScanned)
	}
	if d := getCounterValue(t, "kvfs_gc_run_blobs_scanned_total", nil) - runBefore; d != 3 {
		t.Fatalf("run-level scanned delta = %v, want 3 (the run's BlobsScanned)", d)
	}
	if d := getCounterValue(t, "kvfs_gc_blobs_scanned_total", nil) - blobBefore; d != 3 {
		t.Fatalf("per-blob scanned delta = %v, want 3", d)
	}
}
