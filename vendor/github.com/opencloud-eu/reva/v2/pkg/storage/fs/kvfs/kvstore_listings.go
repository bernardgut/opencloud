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

// KV listing primitives: watcher streams that end only when delivery covers
// a fresh leader read of the subset's last sequence, never on nats.go's
// count-based end marker (which a concurrent in-place rewrite satisfies
// early) and never on the consumer's own zero-pending report alone (its
// replica may lag the leader).

package kvfs

import (
	"time"

	"github.com/nats-io/nats.go"
	"github.com/pkg/errors"
	"github.com/vmihailenco/msgpack/v5"
)

// listingProof supplies what a listing needs to prove completeness beyond
// the count marker: a leader read of the watched subset's last sequence and
// an overall drain deadline (nats.go's own timer only bounds inter-message
// gaps and surfaces as a watcher error).
type listingProof struct {
	lastSeq  func() (uint64, error)
	deadline time.Duration
}

// listingIdleRecheck bounds how long a listing waits without a delivery
// before re-reading the leader: a subset tail deleted or compacted after
// the read never arrives, and the fresh read settles the target instead of
// the drain deadline. A variable so unit tests can shorten it.
var listingIdleRecheck = time.Second

// consumeListing drains one watcher, feeding every live revision to handle
// (tombstones are tracked for sequence progress and forwarded so callers can
// drop earlier captures of a key deleted mid-drain). It returns nil only
// when delivery covers a leader read of the subset's last sequence taken
// after the last delivery: ordered delivery is strictly sequence-ascending
// and a displaced message's replacement sits above everything delivered so
// far, so a covered fresh target proves nothing at or below it was lost.
//
// The leader is read when the count marker arrives, when an entry reports
// nothing pending while no target is known (Delta is the consumer's own
// replica's pending count; an R1 ordered consumer may sit on a lagging
// follower, so a zero alone proves nothing and a zero below the leader's
// sequence is counted as follower-behind), whenever delivery reaches a
// target read before the last delivery, and after listingIdleRecheck
// without a delivery. Everything else (a watcher error, a closed channel,
// the drain deadline) fails loudly: callers take destructive or
// user-visible verdicts from these results, so a listing that cannot prove
// completeness must never read as success.
func consumeListing(watcher nats.KeyWatcher, bucket string, proof listingProof, handle func(nats.KeyValueEntry) error) error {
	deadline := time.NewTimer(proof.deadline)
	defer deadline.Stop()
	idle := time.NewTimer(listingIdleRecheck)
	defer idle.Stop()

	errCh := watcher.Error()
	var (
		maxSeq     uint64
		target     uint64
		haveTarget bool
		fresh      bool // the target was read after the last delivery
		sawMarker  bool
		behind     bool
	)
	// covered reads the leader unless the target already postdates the last
	// delivery, then reports whether delivery reached it.
	covered := func() (bool, error) {
		if !fresh {
			t, err := proof.lastSeq()
			if err != nil {
				return false, errors.Wrapf(err, "kvfs: listing %s failed to read the leader sequence", bucket)
			}
			target, haveTarget, fresh = t, true, true
		}
		return maxSeq >= target, nil
	}
	resetIdle := func() {
		if !idle.Stop() {
			select {
			case <-idle.C:
			default:
			}
		}
		idle.Reset(listingIdleRecheck)
	}
	for {
		select {
		case err, ok := <-errCh:
			if !ok {
				errCh = nil // clean completion closes the channel; keep draining updates
				continue
			}
			return errors.Wrapf(err, "kvfs: listing %s ended on a watcher error", bucket)
		case <-deadline.C:
			return errors.Errorf("kvfs: listing %s did not prove completeness within %s", bucket, proof.deadline)
		case <-idle.C:
			// Nothing arrived for a while: the target may have moved
			// (a tail deleted or compacted after the read) or the replay
			// is slow; only a fresh read tells.
			fresh = false
			done, err := covered()
			if err != nil {
				return err
			}
			if done {
				return nil
			}
			resetIdle()
		case entry, ok := <-watcher.Updates():
			if !ok {
				return errors.Errorf("kvfs: listing %s closed before completeness was proven", bucket)
			}
			resetIdle()
			if entry == nil {
				// The count marker: initial replay looked done to nats.go,
				// never an end condition on its own.
				if sawMarker {
					continue
				}
				sawMarker = true
				done, err := covered()
				if err != nil {
					return err
				}
				if done {
					return nil
				}
				continue
			}
			if sawMarker {
				// Each of these is an entry a marker-terminated listing
				// would have missed.
				ListingEntriesAfterMarker.WithLabelValues(bucket).Inc()
			}
			if entry.Revision() > maxSeq {
				maxSeq = entry.Revision()
			}
			fresh = false
			if err := handle(entry); err != nil {
				return err
			}
			switch {
			case haveTarget && maxSeq >= target:
				// Reached a target read before this delivery: re-read
				// until a fresh read is covered (the fixed point).
				done, err := covered()
				if err != nil {
					return err
				}
				if done {
					return nil
				}
			case entry.Delta() == 0:
				if !haveTarget {
					done, err := covered()
					if err != nil {
						return err
					}
					if done {
						return nil
					}
				}
				if !behind {
					behind = true
					ListingFollowerBehind.WithLabelValues(bucket).Inc()
				}
			}
		}
	}
}

// decodedListing accumulates typed entries with last-revision-wins dedup:
// a key rewritten mid-drain is delivered again and replaces its earlier
// capture; a key deleted mid-drain is removed.
type decodedListing[T any] struct {
	bucket string
	index  map[string]int
	result []*T
}

func (l *decodedListing[T]) handle(entry nats.KeyValueEntry) error {
	key := entry.Key()
	if op := entry.Operation(); op == nats.KeyValueDelete || op == nats.KeyValuePurge {
		if i, ok := l.index[key]; ok {
			l.result[i] = nil
		}
		return nil
	}
	var v T
	if err := msgpack.Unmarshal(entry.Value(), &v); err != nil {
		return errors.Wrapf(err, "kvfs: corrupt entry %s in %s", key, l.bucket)
	}
	if i, ok := l.index[key]; ok {
		l.result[i] = &v
		return nil
	}
	if l.index == nil {
		l.index = make(map[string]int)
	}
	l.index[key] = len(l.result)
	l.result = append(l.result, &v)
	return nil
}

func (l *decodedListing[T]) entries() []*T {
	out := l.result[:0]
	for _, e := range l.result {
		if e != nil {
			out = append(out, e)
		}
	}
	return out
}

// listAll returns every live entry in the bucket. Watches without
// IgnoreDeletes: a tombstone can carry the only proof the drain is complete.
func listAll[T any](kv nats.KeyValue, bucket string, proof listingProof) ([]*T, error) {
	watcher, err := kv.WatchAll()
	if err != nil {
		if err == nats.ErrNoKeysFound {
			return nil, nil
		}
		return nil, errors.Wrapf(err, "kvfs: failed to watch all %s", bucket)
	}
	defer watcher.Stop()

	l := &decodedListing[T]{bucket: bucket}
	if err := consumeListing(watcher, bucket, proof, l.handle); err != nil {
		return nil, err
	}
	return l.entries(), nil
}

func listByPrefix[T any](kv nats.KeyValue, bucket, prefix string, proof listingProof) ([]*T, error) {
	watcher, err := kv.Watch(prefix + ">")
	if err != nil {
		return nil, errors.Wrapf(err, "kvfs: failed to watch %s with prefix %s", bucket, prefix)
	}
	defer watcher.Stop()

	l := &decodedListing[T]{bucket: bucket}
	if err := consumeListing(watcher, bucket, proof, l.handle); err != nil {
		return nil, err
	}
	return l.entries(), nil
}

// listingProofFor wires a listing's completeness machinery: the leader read
// of the watched subset's last sequence ($JS.API.STREAM.MSG.GET with a
// wildcard last_by_subj - leader-answered like every authoritative read) and
// the configured drain deadline.
func (s *KVStore) listingProofFor(kv nats.KeyValue, prefix string) listingProof {
	return listingProof{
		lastSeq:  func() (uint64, error) { return s.subsetLastSeq(kv, prefix) },
		deadline: s.listingTimeout,
	}
}

// subsetLastSeq reads the last stream sequence of one key subset at the
// leader. ErrMsgNotFound means the subset is empty (sequence 0); a tombstone
// as the subset's last message still carries the sequence a complete drain
// must reach.
func (s *KVStore) subsetLastSeq(kv nats.KeyValue, prefix string) (uint64, error) {
	bucket := kv.Bucket()
	start := time.Now()
	msg, err := s.js.GetLastMsg("KV_"+bucket, "$KV."+bucket+"."+prefix+">", nats.MaxWait(s.authReadTimeout))
	KVAuthoritativeReadDuration.WithLabelValues(bucket).Observe(time.Since(start).Seconds())
	if err != nil {
		if errors.Is(err, nats.ErrMsgNotFound) {
			return 0, nil
		}
		KVAuthoritativeReads.WithLabelValues(bucket, "error").Inc()
		return 0, errors.Wrapf(err, "kvfs: leader sequence read of %s/%s> failed", bucket, prefix)
	}
	return msg.Sequence, nil
}

// RefSeqs is one space's blob-reference write state: the leader's last
// sequence in each reference subset. Equal captures bracket a write-quiet
// window, so a delete verdict formed inside it cannot have raced a
// reference move.
type RefSeqs struct {
	Nodes, Versions, Trash uint64
}

// SpaceRefSeqs reads the space's reference-subset sequences at the leader.
// Uploads are excluded: the sweep reads sessions once up front, a session is
// deleted only after its node commit, and a session created later stages a
// blob younger than the age cutoff.
func (s *KVStore) SpaceRefSeqs(spaceID string) (RefSeqs, error) {
	var r RefSeqs
	var err error
	prefix := spaceID + "."
	if r.Nodes, err = s.subsetLastSeq(s.nodes, prefix); err != nil {
		return r, err
	}
	if r.Versions, err = s.subsetLastSeq(s.versions, prefix); err != nil {
		return r, err
	}
	if r.Trash, err = s.subsetLastSeq(s.trash, prefix); err != nil {
		return r, err
	}
	return r, nil
}
