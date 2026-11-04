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

import (
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("read counter: %v", err)
	}
	return m.GetCounter().GetValue()
}

// A zero-pending delivery below the leader's sequence is counted once per
// listing, however many such deliveries the lagging replica reports.
func TestListing_FollowerBehindCountedOncePerListing(t *testing.T) {
	counter := ListingFollowerBehind.WithLabelValues("follower-test")
	before := counterValue(t, counter)
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 0),
		spaceEntry(t, "s2", 2, 0),
		spaceEntry(t, "s3", 5, 0),
	}, false)
	proof, _ := countingProof(5)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "follower-test", proof)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("listed %d entries, want 3", len(got))
	}
	if d := counterValue(t, counter) - before; d != 1 {
		t.Fatalf("follower-behind delta = %v, want 1", d)
	}
}

// A listing ending at a covered leader read counts nothing.
func TestListing_FollowerBehindNotCountedWhenCovered(t *testing.T) {
	counter := ListingFollowerBehind.WithLabelValues("follower-covered")
	before := counterValue(t, counter)
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		spaceEntry(t, "s2", 2, 0),
	}, false)
	proof, _ := countingProof(2)
	if _, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "follower-covered", proof); err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if d := counterValue(t, counter) - before; d != 0 {
		t.Fatalf("follower-behind delta = %v, want 0", d)
	}
}

// Every bucket's listing counters exist at zero as soon as the store is
// open, so a scrape before the first listing already carries the series.
func TestNewKVStore_PreinitialisesListingSeries(t *testing.T) {
	// Its own bucket prefix: the shared "t" buckets carry counts from other
	// tests, and only fresh series prove the zero comes from NewKVStore.
	_, url := embeddedNATSWithURL(t)
	s, err := NewKVStore(&Options{NATSNodes: []string{url}, BucketPrefix: "preinit"}, nil)
	if err != nil {
		t.Fatalf("NewKVStore: %v", err)
	}
	t.Cleanup(s.Close)
	metrics := gatherKVFSMetrics(t)
	for _, kv := range []nats.KeyValue{s.nodes, s.children, s.spaces, s.trash, s.uploads, s.versions, s.locks} {
		for _, name := range []string{"kvfs_kv_listing_follower_behind_total", "kvfs_kv_listing_entries_after_marker_total"} {
			mf, ok := metrics[name]
			if !ok {
				t.Fatalf("%s not gathered", name)
			}
			m := findMetric(mf, map[string]string{"bucket": kv.Bucket()})
			if m == nil {
				t.Fatalf("%s has no series for bucket %s after NewKVStore", name, kv.Bucket())
			}
			if v := m.GetCounter().GetValue(); v != 0 {
				t.Fatalf("%s{bucket=%s} = %v after NewKVStore, want 0", name, kv.Bucket(), v)
			}
		}
	}
}
