//go:build kvfscluster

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

// Statistical replica-lag runs on the three-node rig: thousands of listings
// and sweeps under write load with the listing's consumer on a follower for
// most of them. Built only with the kvfscluster tag; minutes per test.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/rs/zerolog"
)

const (
	clusterLoadBigWorkers = 2
	clusterLoadKVWorkers  = 4
)

// Every listing under load must carry every key the leader acknowledged
// before it started, whichever replica served its consumer; a loud error is
// not a miss.
func TestListNodesBySpace_FollowerPlacedZeroDeltaIsComplete(t *testing.T) {
	const wantFollower, maxListings, seedPerSpace = 2000, 6000, 5
	c := startEmbeddedNATSCluster(t, "lag-list")
	s, js := clusterKVStore(t, c, "fl")
	bucket := s.nodes.Bucket()
	space := func(i int) string { return fmt.Sprintf("sp%05d", i) }
	seedNodeSpaces(t, s.nodes, maxListings, seedPerSpace, space)
	waitReplicasCurrent(t, js, "KV_"+bucket)
	stop := clusterWriteLoad(t, c, js, clusterLoadBigWorkers, clusterLoadKVWorkers, bucket)
	time.Sleep(500 * time.Millisecond)

	pkv := &placementKV{KeyValue: s.nodes, js: js}
	s.nodes = pkv
	behindLabel := map[string]string{"bucket": bucket}
	behindBefore := getCounterValue(t, "kvfs_kv_listing_follower_behind_total", behindLabel)
	var tally placementTally
	listings, misses, loud := 0, 0, 0
	var examples []string
	start := time.Now()
	for i := 0; i < maxListings && tally.follower < wantFollower; i++ {
		sp := space(i)
		kid := fmt.Sprintf("k%05d", i)
		rev := putNodeRaw(t, s.nodes, sp, kid, "kb-"+kid)
		nodes, err := s.ListNodesBySpace(sp)
		place := firstPlacement(pkv.take())
		tally.add(place)
		listings++
		if err != nil {
			loud++
			continue
		}
		missing := ""
		if !hasNodeID(nodes, kid) {
			missing = kid
		}
		for j := 0; j < seedPerSpace && missing == ""; j++ {
			if id := fmt.Sprintf("seed%02d", j); !hasNodeID(nodes, id) {
				missing = id
			}
		}
		if missing != "" {
			misses++
			if len(examples) < 8 {
				examples = append(examples, fmt.Sprintf("space=%s missing=%s key_rev=%d listed=%d placement=%s", sp, missing, rev, len(nodes), place))
			}
		}
	}
	elapsed := time.Since(start)
	bigN, kvN := stop()
	behind := getCounterValue(t, "kvfs_kv_listing_follower_behind_total", behindLabel) - behindBefore
	t.Logf("SUMMARY listings=%d follower_placed=%d leader_placed=%d unknown=%d silent_misses=%d loud_errors=%d follower_behind_counter=%.0f big_msgs=%d kv_msgs=%d elapsed=%s nats-server=%s",
		listings, tally.follower, tally.leader, tally.unknown, misses, loud, behind, bigN, kvN, elapsed.Round(time.Millisecond), server.VERSION)
	for _, ex := range examples {
		t.Logf("MISS %s", ex)
	}
	if tally.unknown > 0 {
		t.Fatalf("%d listings with unknown consumer placement", tally.unknown)
	}
	if tally.follower < wantFollower {
		t.Fatalf("%d follower-placed listings in %d, want at least %d", tally.follower, listings, wantFollower)
	}
	if misses > 0 {
		t.Fatalf("%d of %d listings silently missed an acknowledged key", misses, listings)
	}
}

// A restore (node put, then trash delete, both acknowledged) straddling the
// sweep's listings never costs the restored file its blob, whichever
// replica served the listings.
func TestGCSweep_RestoreStraddleUnderReplicaLag(t *testing.T) {
	const trials, filesPerSpace = 1000, 5
	c := startEmbeddedNATSCluster(t, "lag-restore")
	s, js := clusterKVStore(t, c, "fr")
	pn := &placementKV{KeyValue: s.nodes, js: js}
	pv := &placementKV{KeyValue: s.versions, js: js}
	pt := &placementKV{KeyValue: s.trash, js: js}
	s.nodes, s.versions, s.trash = pn, pv, pt

	blob := newMockBlobStore()
	blob.blobTimes = map[string]time.Time{}
	old := time.Now().Add(-2 * time.Hour)
	addBlob := func(space, id, content string) {
		k := BlobKey(space, id)
		blob.blobs[k] = []byte(content)
		blob.blobTimes[k] = old
	}
	xNode := func(space string) *NodeEntry {
		return &NodeEntry{ID: "x", SpaceID: space, ParentID: space, Name: "x.txt", Type: NodeTypeFile, BlobID: "bx-" + space}
	}
	space := func(i int) string { return fmt.Sprintf("gs%05d", i) }
	for i := 0; i < trials; i++ {
		sp := space(i)
		if err := s.PutNode(&NodeEntry{ID: sp, SpaceID: sp, Name: sp, Type: NodeTypeDir}, 0); err != nil {
			t.Fatalf("root: %v", err)
		}
		for f := 0; f < filesPerSpace; f++ {
			id := fmt.Sprintf("f%02d", f)
			b := fmt.Sprintf("bf-%s-%02d", sp, f)
			if err := s.PutNode(&NodeEntry{ID: id, SpaceID: sp, ParentID: sp, Name: id, Type: NodeTypeFile, BlobID: b}, 0); err != nil {
				t.Fatalf("file: %v", err)
			}
			addBlob(sp, b, "live")
		}
		// x is created, then deleted to trash: trash entry before node removal.
		x := xNode(sp)
		if err := s.PutNode(x, 0); err != nil {
			t.Fatalf("x: %v", err)
		}
		if err := s.PutTrash(&TrashEntry{Key: "t1", NodeID: "x", SpaceID: sp, DeletionTime: old.Unix(), Node: *x}); err != nil {
			t.Fatalf("trash: %v", err)
		}
		if err := s.DeleteNode(sp, "x"); err != nil {
			t.Fatalf("delete node: %v", err)
		}
		addBlob(sp, x.BlobID, "restored content")
	}
	waitReplicasCurrent(t, js, "KV_"+pn.Bucket(), "KV_"+pv.Bucket(), "KV_"+pt.Bucket())
	stop := clusterWriteLoad(t, c, js, clusterLoadBigWorkers, clusterLoadKVWorkers, pn.Bucket())
	time.Sleep(500 * time.Millisecond)

	l := zerolog.Nop()
	gc := newBlobGC(s, blob, gcOpts(false), &l)
	var tally placementTally
	lost, rescued, deferred, errs := 0, 0, 0, 0
	var examples []string
	start := time.Now()
	for i := 0; i < trials; i++ {
		sp := space(i)
		// The restore's write order for a file: node put, then the trash
		// tombstone (written through the bucket: the same leader write a
		// conditioned DeleteTrash lands).
		if err := s.PutNode(xNode(sp), 0); err != nil {
			t.Fatalf("restore put: %v", err)
		}
		if err := s.trash.Delete(trashKey(sp, "t1")); err != nil {
			t.Fatalf("restore trash delete: %v", err)
		}
		var res GCResult
		gc.sweepSpaceBlobs(context.Background(), sp, nil, time.Now().Add(-time.Hour), &res)
		nh, vh, th := pn.take(), pv.take(), pt.take()
		tally.add(firstPlacement(nh))
		rescued += res.CandidatesRescued
		deferred += res.CandidatesDeferred
		errs += res.Errors
		blob.mu.Lock()
		_, still := blob.blobs[BlobKey(sp, "bx-"+sp)]
		blob.mu.Unlock()
		if !still {
			lost++
			if len(examples) < 8 {
				examples = append(examples, fmt.Sprintf("space=%s deleted=%d nodes=%v versions=%v trash=%v", sp, res.BlobsDeleted, nh, vh, th))
			}
		}
	}
	elapsed := time.Since(start)
	bigN, kvN := stop()
	t.Logf("SUMMARY trials=%d nodes_follower_placed=%d nodes_leader_placed=%d unknown=%d restored_blob_deleted=%d rescued=%d deferred=%d errors=%d big_msgs=%d kv_msgs=%d elapsed=%s nats-server=%s",
		trials, tally.follower, tally.leader, tally.unknown, lost, rescued, deferred, errs, bigN, kvN, elapsed.Round(time.Millisecond), server.VERSION)
	for _, ex := range examples {
		t.Logf("LOST %s", ex)
	}
	if tally.unknown > 0 {
		t.Fatalf("%d sweeps with unknown consumer placement", tally.unknown)
	}
	if lost > 0 {
		t.Fatalf("%d of %d restores lost the restored file's blob to the sweep", lost, trials)
	}
}

// The other two cross-bucket transitions under lag, pinned: a delete to
// trash (trash entry written before the node is removed) and an in-place
// overwrite (version entry written before the node update) never cost the
// moved blob. Older entries keep the later-listed bucket's subset
// non-empty, so a lagging follower there has something to be behind on.
func TestGCSweep_DeleteToTrashAndOverwriteUnderReplicaLag(t *testing.T) {
	const trialsEach = 300
	c := startEmbeddedNATSCluster(t, "lag-moves")
	s, js := clusterKVStore(t, c, "fm")
	pn := &placementKV{KeyValue: s.nodes, js: js}
	pv := &placementKV{KeyValue: s.versions, js: js}
	pt := &placementKV{KeyValue: s.trash, js: js}
	s.nodes, s.versions, s.trash = pn, pv, pt

	blob := newMockBlobStore()
	blob.blobTimes = map[string]time.Time{}
	old := time.Now().Add(-2 * time.Hour)
	addBlob := func(space, id string, at time.Time) {
		k := BlobKey(space, id)
		blob.blobs[k] = []byte("c")
		blob.blobTimes[k] = at
	}
	xNode := func(space, blobID string) *NodeEntry {
		return &NodeEntry{ID: "x", SpaceID: space, ParentID: space, Name: "x.txt", Type: NodeTypeFile, BlobID: blobID}
	}
	space := func(i int) string { return fmt.Sprintf("cs%05d", i) }
	xRev := make(map[string]uint64, 2*trialsEach)
	for i := 0; i < 2*trialsEach; i++ {
		sp := space(i)
		if err := s.PutNode(&NodeEntry{ID: sp, SpaceID: sp, Name: sp, Type: NodeTypeDir}, 0); err != nil {
			t.Fatalf("root: %v", err)
		}
		if err := s.PutNode(xNode(sp, "bx-"+sp), 0); err != nil {
			t.Fatalf("x: %v", err)
		}
		_, rev, err := s.GetNode(sp, "x")
		if err != nil {
			t.Fatalf("get x: %v", err)
		}
		xRev[sp] = rev
		addBlob(sp, "bx-"+sp, old)
		for j := 0; j < 3; j++ {
			o := NodeEntry{ID: fmt.Sprintf("o%d", j), SpaceID: sp, ParentID: sp, Name: fmt.Sprintf("o%d", j), Type: NodeTypeFile, BlobID: fmt.Sprintf("bo-%s-%d", sp, j)}
			if err := s.PutTrash(&TrashEntry{Key: fmt.Sprintf("ot%d", j), NodeID: o.ID, SpaceID: sp, DeletionTime: old.Unix(), Node: o}); err != nil {
				t.Fatalf("old trash: %v", err)
			}
			addBlob(sp, o.BlobID, old)
			by := fmt.Sprintf("by-%s-%d", sp, j)
			if err := s.PutVersion(&VersionEntry{Key: fmt.Sprintf("v%d", j), NodeID: "y", SpaceID: sp, BlobID: by}); err != nil {
				t.Fatalf("old version: %v", err)
			}
			addBlob(sp, by, old)
		}
	}
	waitReplicasCurrent(t, js, "KV_"+pn.Bucket(), "KV_"+pv.Bucket(), "KV_"+pt.Bucket())
	stop := clusterWriteLoad(t, c, js, clusterLoadBigWorkers, clusterLoadKVWorkers, pn.Bucket())
	time.Sleep(500 * time.Millisecond)

	l := zerolog.Nop()
	gc := newBlobGC(s, blob, gcOpts(false), &l)
	type row struct {
		tally                           placementTally
		trials, lost, rescued, deferred int
		errs                            int
	}
	var dtt, ovw row
	var examples []string
	start := time.Now()
	for i := 0; i < 2*trialsEach; i++ {
		sp := space(i)
		r := &dtt
		if i%2 == 0 {
			// Delete to trash: trash entry first, then the node removal.
			if err := s.PutTrash(&TrashEntry{Key: "tx", NodeID: "x", SpaceID: sp, DeletionTime: time.Now().Unix(), Node: *xNode(sp, "bx-"+sp)}); err != nil {
				t.Fatalf("trash x: %v", err)
			}
			if err := s.DeleteNode(sp, "x"); err != nil {
				t.Fatalf("delete x: %v", err)
			}
		} else {
			// Overwrite: version entry for the old blob first, then the node update.
			r = &ovw
			if err := s.PutVersion(&VersionEntry{Key: "vx", NodeID: "x", SpaceID: sp, BlobID: "bx-" + sp}); err != nil {
				t.Fatalf("version x: %v", err)
			}
			if err := s.PutNode(xNode(sp, "bnew-"+sp), xRev[sp]); err != nil {
				t.Fatalf("update x: %v", err)
			}
			addBlob(sp, "bnew-"+sp, time.Now())
		}
		var res GCResult
		gc.sweepSpaceBlobs(context.Background(), sp, nil, time.Now().Add(-time.Hour), &res)
		nh, vh, th := pn.take(), pv.take(), pt.take()
		if r == &dtt {
			r.tally.add(firstPlacement(th))
		} else {
			r.tally.add(firstPlacement(vh))
		}
		r.trials++
		r.rescued += res.CandidatesRescued
		r.deferred += res.CandidatesDeferred
		r.errs += res.Errors
		blob.mu.Lock()
		_, still := blob.blobs[BlobKey(sp, "bx-"+sp)]
		blob.mu.Unlock()
		if !still {
			r.lost++
			if len(examples) < 8 {
				examples = append(examples, fmt.Sprintf("space=%s deleted=%d nodes=%v versions=%v trash=%v", sp, res.BlobsDeleted, nh, vh, th))
			}
		}
	}
	elapsed := time.Since(start)
	bigN, kvN := stop()
	t.Logf("SUMMARY trials_each=%d delete_to_trash(trash_follower=%d trash_leader=%d unknown=%d old_blob_deleted=%d rescued=%d deferred=%d errors=%d) overwrite(versions_follower=%d versions_leader=%d unknown=%d old_blob_deleted=%d rescued=%d deferred=%d errors=%d) big_msgs=%d kv_msgs=%d elapsed=%s nats-server=%s",
		trialsEach, dtt.tally.follower, dtt.tally.leader, dtt.tally.unknown, dtt.lost, dtt.rescued, dtt.deferred, dtt.errs,
		ovw.tally.follower, ovw.tally.leader, ovw.tally.unknown, ovw.lost, ovw.rescued, ovw.deferred, ovw.errs,
		bigN, kvN, elapsed.Round(time.Millisecond), server.VERSION)
	for _, ex := range examples {
		t.Logf("LOST %s", ex)
	}
	if n := dtt.tally.unknown + ovw.tally.unknown; n > 0 {
		t.Fatalf("%d sweeps with unknown consumer placement", n)
	}
	if dtt.lost > 0 || ovw.lost > 0 {
		t.Fatalf("old blob deleted in %d delete-to-trash and %d overwrite trials of %d each", dtt.lost, ovw.lost, trialsEach)
	}
}
