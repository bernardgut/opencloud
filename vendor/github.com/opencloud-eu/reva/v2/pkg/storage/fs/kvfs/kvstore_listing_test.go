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
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/pkg/errors"
	"github.com/vmihailenco/msgpack/v5"
)

// fakeKVEntry is a scripted KeyValueEntry: revision, delta and operation
// drive the completeness conditions under test.
type fakeKVEntry struct {
	key   string
	value []byte
	rev   uint64
	delta uint64
	op    nats.KeyValueOp
}

func (e *fakeKVEntry) Bucket() string             { return "fake" }
func (e *fakeKVEntry) Key() string                { return e.key }
func (e *fakeKVEntry) Value() []byte              { return e.value }
func (e *fakeKVEntry) Revision() uint64           { return e.rev }
func (e *fakeKVEntry) Created() time.Time         { return time.Unix(0, 0) }
func (e *fakeKVEntry) Delta() uint64              { return e.delta }
func (e *fakeKVEntry) Operation() nats.KeyValueOp { return e.op }

// fakeKeyWatcher replays a scripted updates channel and error channel.
type fakeKeyWatcher struct {
	updates chan nats.KeyValueEntry
	errs    chan error
}

func (w *fakeKeyWatcher) Context() context.Context           { return context.Background() }
func (w *fakeKeyWatcher) Updates() <-chan nats.KeyValueEntry { return w.updates }
func (w *fakeKeyWatcher) Stop() error                        { return nil }
func (w *fakeKeyWatcher) Error() <-chan error                { return w.errs }

// fakeWatchKV hands the scripted watcher to WatchAll and Watch.
type fakeWatchKV struct {
	nats.KeyValue
	w nats.KeyWatcher
}

func (kv *fakeWatchKV) Bucket() string { return "fake" }

func (kv *fakeWatchKV) WatchAll(opts ...nats.WatchOpt) (nats.KeyWatcher, error) {
	return kv.w, nil
}

func (kv *fakeWatchKV) Watch(keys string, opts ...nats.WatchOpt) (nats.KeyWatcher, error) {
	return kv.w, nil
}

func mustMarshalSpace(t *testing.T, id string) []byte {
	t.Helper()
	raw, err := msgpack.Marshal(&SpaceEntry{ID: id})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}

func spaceEntry(t *testing.T, id string, rev, delta uint64) *fakeKVEntry {
	t.Helper()
	return &fakeKVEntry{key: id, value: mustMarshalSpace(t, id), rev: rev, delta: delta, op: nats.KeyValuePut}
}

// scriptedWatcher queues the given entries (nil = the count marker),
// optionally closing the updates channel, and queues errs on the error
// channel.
func scriptedWatcher(entries []nats.KeyValueEntry, closeUpdates bool, errs ...error) *fakeKeyWatcher {
	w := &fakeKeyWatcher{
		updates: make(chan nats.KeyValueEntry, len(entries)+1),
		errs:    make(chan error, len(errs)+1),
	}
	for _, e := range entries {
		w.updates <- e
	}
	if closeUpdates {
		close(w.updates)
	}
	for _, err := range errs {
		w.errs <- err
	}
	return w
}

// seqProof scripts the leader sequence reads; deadline generous for unit
// scale. Successive calls return successive values, repeating the last.
func seqProof(seqs ...uint64) listingProof {
	i := 0
	return listingProof{
		lastSeq: func() (uint64, error) {
			if i < len(seqs)-1 {
				i++
				return seqs[i-1], nil
			}
			return seqs[len(seqs)-1], nil
		},
		deadline: 2 * time.Second,
	}
}

// countingProof scripts the leader sequence reads like seqProof and counts
// them: every completion needs exactly the reads its proof requires.
func countingProof(seqs ...uint64) (listingProof, *int) {
	n := 0
	p := seqProof(seqs...)
	inner := p.lastSeq
	p.lastSeq = func() (uint64, error) {
		n++
		return inner()
	}
	return p, &n
}

// nats.go sends the end-of-listing marker AND queues ErrKeyWatcherTimeout
// when its init timer fires: the marker alone must not read as a complete
// listing.
func TestListAll_FailsOnWatcherTimeout(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		nil,
	}, false, nats.ErrKeyWatcherTimeout)
	_, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(9))
	if err == nil {
		t.Fatal("listAll returned nil error on a timed-out listing, want a loud failure")
	}
	if !strings.Contains(err.Error(), "watcher error") {
		t.Fatalf("error %q does not name the watcher error", err)
	}
}

// A dead subscription closes the updates channel before completeness is
// proven; the truncated result must not read as success.
func TestListAll_FailsOnClosedWithoutMarker(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
	}, true)
	close(w.errs)
	_, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(9))
	if err == nil {
		t.Fatal("listAll returned nil error on a listing closed without proven completeness")
	}
	if !strings.Contains(err.Error(), "closed before completeness") {
		t.Fatalf("error %q does not name the unproven close", err)
	}
}

// A corrupt entry must fail the listing with its bucket and key, never be
// silently skipped: GC verdicts treat absence from a listing as residue.
func TestListAll_FailsOnCorruptEntry(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		&fakeKVEntry{key: "bad-key", value: []byte("\x01not-msgpack"), rev: 1, delta: 1, op: nats.KeyValuePut},
		nil,
	}, false)
	_, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(9))
	if err == nil {
		t.Fatal("listAll returned nil error on a corrupt entry")
	}
	if !strings.Contains(err.Error(), "bad-key") || !strings.Contains(err.Error(), "spaces") {
		t.Fatalf("error %q does not name the corrupt key and bucket", err)
	}
}

func TestListByPrefix_FailsOnWatcherTimeout(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{nil}, false, nats.ErrKeyWatcherTimeout)
	_, err := listByPrefix[NodeEntry](&fakeWatchKV{w: w}, "nodes", "sp1.", seqProof(9))
	if err == nil {
		t.Fatal("listByPrefix returned nil error on a timed-out listing")
	}
}

// The same corrupt-entry contract holds for prefixed listings.
func TestListByPrefix_FailsOnCorruptEntry(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		&fakeKVEntry{key: "sp1.bad", value: []byte("\x01not-msgpack"), rev: 1, delta: 1, op: nats.KeyValuePut},
		nil,
	}, false)
	_, err := listByPrefix[NodeEntry](&fakeWatchKV{w: w}, "nodes", "sp1.", seqProof(9))
	if err == nil {
		t.Fatal("listByPrefix returned nil error on a corrupt entry")
	}
	if !strings.Contains(err.Error(), "sp1.bad") {
		t.Fatalf("error %q does not name the corrupt key", err)
	}
}

// a prefixed listing closed before completeness must fail
// like listAll does.
func TestListByPrefix_FailsOnClosedWithoutProof(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		&fakeKVEntry{key: "sp1.a", value: mustMarshalNode(t, "a"), rev: 1, delta: 1, op: nats.KeyValuePut},
	}, true)
	close(w.errs)
	_, err := listByPrefix[NodeEntry](&fakeWatchKV{w: w}, "nodes", "sp1.", seqProof(9))
	if err == nil {
		t.Fatal("listByPrefix returned nil error on a listing closed without proven completeness")
	}
}

// The quiet-path end: the last delivery reports nothing pending, so the
// listing is complete with no leader read at all.
// A zero-pending delivery ends the listing only through one leader read
// that delivery already covers: the consumer's own count is a hint, the
// leader's sequence is the proof.
func TestListing_CompletesOnZeroDelta(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		spaceEntry(t, "s2", 2, 0),
	}, false)
	proof, reads := countingProof(2)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("listed %d entries, want 2", len(got))
	}
	if *reads != 1 {
		t.Fatalf("leader reads = %d, want exactly 1: a zero-pending delivery must be confirmed at the leader, once", *reads)
	}
}

// The consumer reports nothing pending while the leader's last subset
// sequence lies above everything delivered: the consumer sits on a lagging
// replica, and the listing must not end there.
func TestListing_ZeroDeltaBelowLeaderTargetNeverCompletes(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		spaceEntry(t, "s2", 2, 0),
	}, false)
	proof, reads := countingProof(5)
	proof.deadline = 300 * time.Millisecond
	_, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err == nil {
		t.Fatal("listAll returned nil error on a zero-pending delivery below the leader's sequence")
	}
	if !strings.Contains(err.Error(), "did not prove completeness") {
		t.Fatalf("error %q does not name the deadline", err)
	}
	if *reads < 1 {
		t.Fatal("no leader read performed: the zero-pending delivery was trusted blindly")
	}
}

// The lagging replica catches up: the entries above the first zero-pending
// delivery still arrive and the listing carries them.
func TestListing_ZeroDeltaBelowLeaderTargetWaitsForTail(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		spaceEntry(t, "s2", 2, 0),
		spaceEntry(t, "s3", 5, 0),
	}, false)
	proof, _ := countingProof(5)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("listed %d entries, want 3: the tail behind a zero-pending delivery was dropped", len(got))
	}
}

// The target read first names a sequence that never arrives (its message
// was deleted or compacted after the read); the idle re-read settles on
// the subset's real tail instead of running into the drain deadline.
func TestListing_IdleRereadSettlesAMovedTarget(t *testing.T) {
	for name, entries := range map[string][]nats.KeyValueEntry{
		"zero-delta": {spaceEntry(t, "s1", 1, 1), spaceEntry(t, "s2", 3, 0)},
		"marker":     {spaceEntry(t, "s1", 1, 1), nil, spaceEntry(t, "s2", 3, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			w := scriptedWatcher(entries, false)
			proof, reads := countingProof(5, 3)
			proof.deadline = 5 * time.Second
			start := time.Now()
			got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
			if err != nil {
				t.Fatalf("listAll: %v", err)
			}
			if len(got) != 2 {
				t.Fatalf("listed %d entries, want 2", len(got))
			}
			if *reads != 2 {
				t.Fatalf("leader reads = %d, want 2: one that named the moved target and one idle re-read", *reads)
			}
			// Half the idle recheck interval: completion cannot predate it.
			if time.Since(start) < 500*time.Millisecond {
				t.Fatalf("completed in %s, before the idle recheck could run", time.Since(start))
			}
		})
	}
}

// Every reached target is re-read until a fresh read is covered: a drain
// that keeps crossing targets written during it waits for the last one.
func TestListing_RetargetsUntilFixedPoint(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 9),
		nil,
		spaceEntry(t, "s2", 3, 9),
		spaceEntry(t, "s3", 5, 9),
		spaceEntry(t, "s4", 7, 9),
	}, false)
	proof, reads := countingProof(3, 5, 7)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("listed %d entries, want 4: the drain stopped at a stale target", len(got))
	}
	if *reads != 4 {
		t.Fatalf("leader reads = %d, want 4 (marker, one per reached target, one fresh read confirming the last)", *reads)
	}
}

// THE SHAPE: the count marker arrives while a rewritten entry is still
// undelivered. A marker-terminated listing misses it; this one must not.
func TestListing_MarkerAloneDoesNotEnd(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		nil, // count marker: s2's rewrite is still behind it
		spaceEntry(t, "s2", 3, 0),
	}, false)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(3))
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("listed %d entries, want 2 - the entry behind the count marker was dropped", len(got))
	}
}

// The marker may legitimately end a listing when delivery already reached
// the leader's last subset sequence.
func TestListing_MarkerEndsAtLeaderSequence(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 4, 7),
		nil,
	}, false)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(4))
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("listed %d entries, want 1", len(got))
	}
}

// Reaching the first target re-reads the leader: a rewrite during the
// drain lands above the first target and must still be waited for.
func TestListing_RetargetsOnceAtFirstTarget(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 9),
		nil,
		spaceEntry(t, "s2", 3, 9),
		spaceEntry(t, "s3", 5, 9),
	}, false)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(3, 5))
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("listed %d entries, want 3", len(got))
	}
}

// A tombstone can carry the only proof the drain is complete, and removes
// its key's earlier capture: the listing reflects the state at completion.
func TestListing_TombstoneCompletesAndRemoves(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 2),
		spaceEntry(t, "s2", 2, 1),
		&fakeKVEntry{key: "s1", rev: 3, delta: 0, op: nats.KeyValueDelete},
	}, false)
	proof, reads := countingProof(3)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 1 || got[0].ID != "s2" {
		t.Fatalf("listed %+v, want exactly s2 - the deleted key's capture must be dropped", got)
	}
	if *reads != 1 {
		t.Fatalf("leader reads = %d, want exactly 1", *reads)
	}
}

// A key rewritten mid-drain is delivered again; the listing keeps one entry
// carrying the last revision.
func TestListing_RewriteReplacesEarlierCapture(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
		&fakeKVEntry{key: "s1", value: mustMarshalSpace(t, "s1-v2"), rev: 3, delta: 0, op: nats.KeyValuePut},
	}, false)
	proof, reads := countingProof(3)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 1 || got[0].ID != "s1-v2" {
		t.Fatalf("listed %+v, want one entry with the last revision's value", got)
	}
	if *reads != 1 {
		t.Fatalf("leader reads = %d, want exactly 1", *reads)
	}
}

// Nothing proves completeness and nothing more arrives: the drain deadline
// fails the listing loudly instead of pinning the caller.
func TestListing_DeadlineFailsLoudly(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		spaceEntry(t, "s1", 1, 1),
	}, false)
	proof := listingProof{lastSeq: func() (uint64, error) { return 9, nil }, deadline: 50 * time.Millisecond}
	_, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err == nil {
		t.Fatal("listAll returned nil error on an unprovable listing, want a deadline failure")
	}
	if !strings.Contains(err.Error(), "did not prove completeness") {
		t.Fatalf("error %q does not name the deadline", err)
	}
}

// A failed leader sequence read fails the listing: completeness cannot be
// proven without the target.
func TestListing_LeaderSequenceErrorFailsLoudly(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{nil}, false)
	proof := listingProof{lastSeq: func() (uint64, error) { return 0, errors.New("no stream leader") }, deadline: 2 * time.Second}
	_, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", proof)
	if err == nil {
		t.Fatal("listAll returned nil error when the leader sequence read failed")
	}
	if !strings.Contains(err.Error(), "leader sequence") {
		t.Fatalf("error %q does not name the leader sequence read", err)
	}
}

// Empty subset: the marker with no deliveries and a zero leader sequence is
// a genuinely empty listing.
func TestListing_EmptySubsetSucceeds(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{nil}, false)
	got, err := listAll[SpaceEntry](&fakeWatchKV{w: w}, "spaces", seqProof(0))
	if err != nil {
		t.Fatalf("listAll: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("listed %d entries, want 0", len(got))
	}
}

// The uploads walk shares the completeness core and the tolerance contract:
// a corrupt session surfaces as Session == nil, never fails the walk. The
// store has no JetStream context, so the scripted entry carries Delta 1:
// the walk never asks the leader before the watcher error ends it.
func TestListAllUploadEntries_FailsOnWatcherTimeout(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		&fakeKVEntry{key: "sess-1", value: []byte("\x01corrupt-is-tolerated"), rev: 1, delta: 1, op: nats.KeyValuePut},
	}, false, nats.ErrKeyWatcherTimeout)
	s := &KVStore{uploads: &fakeWatchKV{w: w}, listingTimeout: 2 * time.Second}
	_, err := s.ListAllUploadEntries()
	if err == nil {
		t.Fatal("ListAllUploadEntries returned nil error on a timed-out listing")
	}
}

// A watcher closed before completeness is proven fails the uploads walk like
// every other listing: the entries delivered so far are not the bucket.
func TestListAllUploadEntries_FailsOnClosedWithoutProof(t *testing.T) {
	w := scriptedWatcher([]nats.KeyValueEntry{
		&fakeKVEntry{key: "sess-1", value: []byte("\x01x"), rev: 1, delta: 1, op: nats.KeyValuePut},
	}, true)
	close(w.errs)
	s := &KVStore{uploads: &fakeWatchKV{w: w}, listingTimeout: 2 * time.Second}
	got, err := s.ListAllUploadEntries()
	if err == nil {
		t.Fatalf("ListAllUploadEntries = (%d entries, nil) on a listing closed without proven completeness", len(got))
	}
	if !strings.Contains(err.Error(), "closed before completeness") {
		t.Fatalf("error %q does not name the unproven close", err)
	}
}

func mustMarshalNode(t *testing.T, id string) []byte {
	t.Helper()
	raw, err := msgpack.Marshal(&NodeEntry{ID: id})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}
