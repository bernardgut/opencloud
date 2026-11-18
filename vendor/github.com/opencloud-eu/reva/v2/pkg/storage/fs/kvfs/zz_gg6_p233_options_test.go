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

// Pins on the gate's observability: the rebuild outcomes and both verdict
// histograms exist per instance from the start and measure their own
// intervals.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// The rebuild outcomes and both verdict histograms of an instance exist at
// zero as soon as the GC is built.
func TestNewBlobGC_PreinitialisesGateWindowSeries(t *testing.T) {
	prefix := fmt.Sprintf("gate-%d", time.Now().UnixNano())
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	newBlobGC(newMockMetadataStore(), newMockBlobStore(), opts, &log)

	families := gatherKVFSMetrics(t)
	mf, ok := families["kvfs_gc_reference_rebuilds_total"]
	if !ok {
		t.Fatal("kvfs_gc_reference_rebuilds_total not registered")
	}
	for _, outcome := range []string{"rescued", "empty"} {
		m := findMetric(mf, map[string]string{"prefix": prefix, "outcome": outcome})
		if m == nil {
			t.Fatalf("kvfs_gc_reference_rebuilds_total{prefix=%q, outcome=%q} absent after newBlobGC", prefix, outcome)
		}
		if v := m.GetCounter().GetValue(); v != 0 {
			t.Fatalf("kvfs_gc_reference_rebuilds_total{prefix=%q, outcome=%q} = %v at start, want 0", prefix, outcome, v)
		}
	}
	for _, name := range []string{"kvfs_gc_verdict_window_seconds", "kvfs_gc_verdict_gap_seconds"} {
		mf, ok := families[name]
		if !ok {
			t.Fatalf("%s not registered", name)
		}
		m := findMetric(mf, map[string]string{"prefix": prefix})
		if m == nil {
			t.Fatalf("%s{prefix=%q} absent after newBlobGC", name, prefix)
		}
		if c := m.GetHistogram().GetSampleCount(); c != 0 {
			t.Fatalf("%s{prefix=%q} = %d observations at start, want 0", name, prefix, c)
		}
	}
}

// timedListingStore delays the versions listing, which sits inside the gap,
// and the trash listing, which sits inside the window only.
type timedListingStore struct {
	MetadataStore
	versionsDelay time.Duration
	trashDelay    time.Duration
}

func (s *timedListingStore) ListVersionsBySpace(spaceID string) ([]*VersionEntry, error) {
	time.Sleep(s.versionsDelay)
	return s.MetadataStore.ListVersionsBySpace(spaceID)
}

func (s *timedListingStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	time.Sleep(s.trashDelay)
	return s.MetadataStore.ListTrash(spaceID)
}

// histogramSingleObservation returns the one observation of a fresh series.
func histogramSingleObservation(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	mf, ok := gatherKVFSMetrics(t)[name]
	if !ok {
		t.Fatalf("%s not registered", name)
	}
	m := findMetric(mf, labels)
	if m == nil {
		t.Fatalf("%s%v absent", name, labels)
	}
	if c := m.GetHistogram().GetSampleCount(); c != 1 {
		t.Fatalf("%s%v observations = %d, want 1", name, labels, c)
	}
	return m.GetHistogram().GetSampleSum()
}

// The gap runs from the end of the nodes listing to the start of the trash
// listing: a delay in the versions listing lands inside it, a delay in the
// trash listing does not. The window spans both.
func TestGCSweep_VerdictHistograms_MeasureTheirOwnIntervals(t *testing.T) {
	prefix := uniquePrefix("interval")
	labels := map[string]string{"prefix": prefix}
	mock, blob, _ := plantedOrphanFixture()
	st := &timedListingStore{MetadataStore: mock, versionsDelay: 60 * time.Millisecond, trashDelay: 200 * time.Millisecond}
	opts := gcOpts(false)
	opts.BucketPrefix = prefix
	log := zerolog.Nop()
	gc := newBlobGC(st, blob, opts, &log)

	res := gc.Run(context.Background())

	if res.BlobsDeleted != 1 {
		t.Fatalf("fixture: deleted=%d, want 1", res.BlobsDeleted)
	}
	gap := histogramSingleObservation(t, "kvfs_gc_verdict_gap_seconds", labels)
	window := histogramSingleObservation(t, "kvfs_gc_verdict_window_seconds", labels)
	t.Logf("gap=%.3fs window=%.3fs", gap, window)
	if gap < 0.06 || gap >= 0.15 {
		t.Errorf("gap = %.3fs, want the versions delay alone: in [0.06, 0.15)", gap)
	}
	if window < 0.26 {
		t.Errorf("window = %.3fs, want at least both delays (0.26s)", window)
	}
}

// The sweep result counts the gate's rebuilds, whatever they found.
func TestGCSweep_ResultCountsReferenceRebuilds(t *testing.T) {
	run := func(seqs []RefSeqs) GCResult {
		mock, blob, _ := plantedOrphanFixture()
		st := &straddleStore{MetadataStore: mock, seqs: seqs}
		opts := gcOpts(false)
		opts.BucketPrefix = uniquePrefix("result")
		log := zerolog.Nop()
		return newBlobGC(st, blob, opts, &log).Run(context.Background())
	}
	quiet := run([]RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 1, Versions: 1, Trash: 1}})
	rebuilt := run([]RefSeqs{{Nodes: 1, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}, {Nodes: 2, Versions: 1, Trash: 1}})

	if quiet.BlobsDeleted != 1 || rebuilt.BlobsDeleted != 1 {
		t.Fatalf("fixture: deleted quiet=%d rebuilt=%d, want 1 and 1", quiet.BlobsDeleted, rebuilt.BlobsDeleted)
	}
	if quiet.ReferenceRebuilds != 0 || rebuilt.ReferenceRebuilds != 1 {
		t.Fatalf("reference rebuilds: quiet=%d rebuilt=%d, want 0 and 1", quiet.ReferenceRebuilds, rebuilt.ReferenceRebuilds)
	}
}
