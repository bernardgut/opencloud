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

// Wildcard listing at production scale: more than a million subjects in the
// nodes bucket, timed through the production listing path against the
// server named by KVFS_BENCH_NATS_URL (skipped otherwise). Seeding is
// idempotent, so a second run measures without reseeding.

import (
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	benchPerSpace      = 1000
	benchSpaces        = 1050
	benchCompareSpaces = 900
	benchListings      = 20
	benchConcurrent    = 10
	benchSeedBatch     = 2000
)

func benchSpace(i int) string { return fmt.Sprintf("bs%05d", i) }

// TestBench_WildcardListingAbove1MSubjects times one space's listing, its
// reference-sequence read and ten concurrent listings in a bucket holding
// 1,050,000 node keys; KVFS_BENCH_COMPARE=1 repeats the phase in a second
// bucket of 900,000 keys.
func TestBench_WildcardListingAbove1MSubjects(t *testing.T) {
	url := os.Getenv("KVFS_BENCH_NATS_URL")
	if url == "" {
		t.Skip("KVFS_BENCH_NATS_URL unset")
	}
	benchListingPhase(t, url, "bench1m", benchSpaces)
	if os.Getenv("KVFS_BENCH_COMPARE") == "1" {
		benchListingPhase(t, url, "bench900k", benchCompareSpaces)
	}
}

func benchListingPhase(t *testing.T, url, prefix string, spaces int) {
	t.Helper()
	s, err := NewKVStore(&Options{NATSNodes: []string{url}, BucketPrefix: prefix}, nil)
	if err != nil {
		t.Fatalf("NewKVStore: %v", err)
	}
	defer s.Close()
	bucket := s.nodes.Bucket()
	stream := "KV_" + bucket
	want := uint64(spaces) * benchPerSpace
	subjects, _, _ := benchStreamState(t, s.js, stream)
	if subjects < want {
		start := time.Now()
		benchSeed(t, s, bucket, spaces)
		t.Logf("%s: seeded %d spaces x %d keys in %s", prefix, spaces, benchPerSpace, time.Since(start).Round(time.Second))
	}
	subjects, msgs, bytes := benchStreamState(t, s.js, stream)
	t.Logf("%s: STREAM.INFO subjects=%d messages=%d bytes=%d", prefix, subjects, msgs, bytes)
	if subjects < want {
		t.Fatalf("%s: %d subjects after seeding, want at least %d", prefix, subjects, want)
	}

	space := benchSpace(spaces / 2)
	listing := make([]time.Duration, 0, benchListings)
	for i := 0; i < benchListings; i++ {
		d, err := benchListing(s, space)
		if err != nil {
			t.Fatalf("listing %d: %v", i, err)
		}
		listing = append(listing, d)
	}
	refs := make([]time.Duration, 0, benchListings)
	for i := 0; i < benchListings; i++ {
		start := time.Now()
		if _, err := s.SpaceRefSeqs(space); err != nil {
			t.Fatalf("SpaceRefSeqs: %v", err)
		}
		refs = append(refs, time.Since(start))
	}
	concurrent := make([]time.Duration, benchConcurrent)
	var failed atomic.Int32
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < benchConcurrent; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			d, err := benchListing(s, benchSpace((i*97)%spaces))
			concurrent[i] = d
			if err != nil {
				failed.Add(1)
				t.Errorf("concurrent listing %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	wall := time.Since(start)
	lp50, lp95, lmax := benchPercentiles(listing)
	rp50, _, rmax := benchPercentiles(refs)
	_, _, cmax := benchPercentiles(concurrent)
	t.Logf("%s: SUMMARY subjects=%d listing_x%d p50=%s p95=%s max=%s refseqs_x%d p50=%s max=%s concurrent_x%d wall=%s slowest=%s listing_timeout=%s",
		prefix, subjects, benchListings, lp50, lp95, lmax, benchListings, rp50, rmax, benchConcurrent, wall, cmax, s.listingTimeout)
	if failed.Load() > 0 {
		t.Fatalf("%d of %d concurrent listings failed", failed.Load(), benchConcurrent)
	}
}

// benchListing times one production listing of a space; an error means it
// did not complete with every key inside the store's listing timeout.
func benchListing(s *KVStore, space string) (time.Duration, error) {
	start := time.Now()
	nodes, err := s.ListNodesBySpace(space)
	d := time.Since(start)
	if err != nil {
		return d, err
	}
	if len(nodes) != benchPerSpace {
		return d, fmt.Errorf("listed %d nodes of %s, want %d", len(nodes), space, benchPerSpace)
	}
	if d >= s.listingTimeout {
		return d, fmt.Errorf("listing of %s took %s, at or over the listing timeout %s", space, d, s.listingTimeout)
	}
	return d, nil
}

func benchPercentiles(ds []time.Duration) (p50, p95, max time.Duration) {
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return sorted[len(sorted)/2], sorted[len(sorted)*95/100], sorted[len(sorted)-1]
}

func benchStreamState(t *testing.T, js nats.JetStreamContext, stream string) (subjects, msgs, bytes uint64) {
	t.Helper()
	si, err := js.StreamInfo(stream)
	if err != nil {
		t.Fatalf("stream info %s: %v", stream, err)
	}
	return si.State.NumSubjects, si.State.Msgs, si.State.Bytes
}

// benchSeed writes spaces x benchPerSpace node entries as async publishes on
// the bucket's subjects in bounded batches; nothing is kept for the whole
// set, and a failed acknowledgement fails the seeding.
func benchSeed(t *testing.T, s *KVStore, bucket string, spaces int) {
	t.Helper()
	var failed atomic.Int64
	js, err := s.conn.JetStream(nats.PublishAsyncMaxPending(benchSeedBatch),
		nats.PublishAsyncErrHandler(func(_ nats.JetStream, _ *nats.Msg, _ error) { failed.Add(1) }))
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	pre := "$KV." + bucket + "."
	pending := 0
	flush := func() {
		select {
		case <-js.PublishAsyncComplete():
		case <-time.After(2 * time.Minute):
			t.Fatalf("seed batch did not complete")
		}
		pending = 0
	}
	for sp := 0; sp < spaces; sp++ {
		space := benchSpace(sp)
		for i := 0; i < benchPerSpace; i++ {
			id := fmt.Sprintf("n%06d", i)
			raw, err := msgpack.Marshal(&NodeEntry{ID: id, SpaceID: space, ParentID: space, Name: id, Type: NodeTypeFile, BlobID: "blob-" + id})
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if _, err := js.PublishAsync(pre+nodeKey(space, id), raw); err != nil {
				t.Fatalf("publish %s/%s: %v", space, id, err)
			}
			if pending++; pending == benchSeedBatch {
				flush()
			}
		}
	}
	flush()
	if n := failed.Load(); n > 0 {
		t.Fatalf("%d seed publishes failed", n)
	}
}
