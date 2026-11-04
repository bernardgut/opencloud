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

// Residue sweep tests: ghost age checks over a tolerant upload listing, and
// the root-less space detector and repair.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// A foreign session whose stored bytes no longer unmarshal belongs to no
// space: the ghost age check must ignore it instead of failing, which would
// skip every ghost reap while the entry lives.
func TestGhostResidueYoung_IgnoresForeignUndecodableSession_RealStore(t *testing.T) {
	s := newTestKVStore(t)
	if _, err := s.uploads.Put("corrupt-sess", []byte{0x01}); err != nil {
		t.Fatalf("raw Put: %v", err)
	}
	log := zerolog.Nop()
	gc := newBlobGC(s, newMockBlobStore(), gcOpts(false), &log)

	young, err := gc.ghostResidueYoung("ghost-sp", time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("ghost age check failed on a foreign undecodable session: %v", err)
	}
	if young {
		t.Fatal("an undecodable session attributed to no space counted as young ghost residue")
	}
}

// --- root-less space detector and repair ---

// wiredTestGC builds the GC through the driver wiring, so reapSpace is the
// production teardown path (deleteSpaceContents + DeleteSpace).
func wiredTestGC(t *testing.T, store *mockMetadataStore, blob *mockBlobStore, dryRun bool) *blobGC {
	t.Helper()
	log := zerolog.Nop()
	d := &kvfsDriver{store: store, blob: blob, opts: gcOpts(dryRun), log: &log, uploadCache: newDiskUploadCache(t.TempDir())}
	d.wireGC()
	return d.gc
}

// seedRootlessSpace lays out a space whose teardown died after the root
// delete: the entry, a trash entry and an upload session remain, the root
// node is gone. mtime stamps the entry.
func seedRootlessSpace(store *mockMetadataStore, spaceID, rootID string, mtime time.Time) {
	setupSpaceEmpty(store, spaceID, rootID)
	store.spaces[spaceID].MTime = mtime.UnixNano()
	store.trash[spaceID+".t1"] = &TrashEntry{Key: "t1", SpaceID: spaceID, Node: NodeEntry{SpaceID: spaceID}}
	store.uploads[spaceID+"-u1"] = &UploadSession{ID: spaceID + "-u1", SpaceID: spaceID}
	delete(store.nodes, spaceID+"."+rootID)
	delete(store.nodeRevs, spaceID+"."+rootID)
}

// A listed space whose root node is gone is counted and logged; a healthy
// space is not. A young entry is reported only, never repaired.
func TestGCSweep_CountsRootlessSpaces(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	setupSpaceEmpty(store, "ok-sp", "ok-root")
	seedRootlessSpace(store, "rl-sp", "rl-root", time.Now())
	gc := wiredTestGC(t, store, blob, false)

	before := getCounterValue(t, "kvfs_gc_rootless_spaces_total", nil)
	res := gc.Run(context.Background())

	if res.RootlessSpaces != 1 {
		t.Fatalf("RootlessSpaces = %d, want 1", res.RootlessSpaces)
	}
	if res.RootlessSpacesRepaired != 0 {
		t.Fatalf("RootlessSpacesRepaired = %d for a young entry, want 0", res.RootlessSpacesRepaired)
	}
	if d := getCounterValue(t, "kvfs_gc_rootless_spaces_total", nil) - before; d != 1 {
		t.Fatalf("rootless counter delta = %v, want 1", d)
	}
	if _, _, err := store.GetSpace("rl-sp"); err != nil {
		t.Fatal("a young root-less entry was removed before the cutoff")
	}
	if _, _, err := store.GetSpace("ok-sp"); err != nil {
		t.Fatal("a healthy space was removed")
	}
	if res.Errors != 0 {
		t.Fatalf("Errors = %d, want 0", res.Errors)
	}
}

// A root the direct read misses but the leader holds is a lagging replica,
// not a root-less space: the detector must neither count nor repair it.
func TestGCSweep_RootlessDetectorIsLeaderConfirmed_RealStore(t *testing.T) {
	s := newTestKVStore(t)
	seedTeardownSpace(t, s, "sp-l", "f1")
	s.nodes = &lagKV{KeyValue: s.nodes, misses: 1}
	log := zerolog.Nop()
	opts := gcOpts(false)
	opts.GCMinAge = "0s"
	gc := newBlobGC(s, newMockBlobStore(), opts, &log)
	gc.reapSpace = func(ctx context.Context, spaceID, rootID string) error {
		t.Errorf("repair attempted on live space %s", spaceID)
		return nil
	}
	lagLabels := map[string]string{"bucket": "t-nodes", "outcome": "lag_caught"}
	lagBefore := getCounterValue(t, "kvfs_kv_authoritative_reads_total", lagLabels)
	rootlessBefore := getCounterValue(t, "kvfs_gc_rootless_spaces_total", nil)

	res := gc.Run(context.Background())

	if res.RootlessSpaces != 0 {
		t.Fatalf("RootlessSpaces = %d on a lagging direct read, want 0", res.RootlessSpaces)
	}
	if d := getCounterValue(t, "kvfs_gc_rootless_spaces_total", nil) - rootlessBefore; d != 0 {
		t.Fatalf("rootless counter delta = %v, want 0", d)
	}
	if d := getCounterValue(t, "kvfs_kv_authoritative_reads_total", lagLabels) - lagBefore; d != 1 {
		t.Fatalf("lag_caught delta for t-nodes = %v, want 1 (the miss was not confirmed at the leader)", d)
	}
	if _, _, err := s.GetSpace("sp-l"); err != nil {
		t.Fatalf("live space entry after the sweep: %v", err)
	}
	if _, _, err := s.GetNode("sp-l", "sp-l"); err != nil {
		t.Fatalf("live root after the sweep: %v", err)
	}
}

// Once the entry is older than the cutoff the sweep completes the teardown
// through the production path; a young entry waits, and a dry run reports.
func TestGCSweep_RepairsRootlessSpaceOlderThanCutoff(t *testing.T) {
	t.Run("old entry repaired", func(t *testing.T) {
		store := newMockMetadataStore()
		blob := newMockBlobStore()
		seedRootlessSpace(store, "rl-sp", "rl-root", time.Now().Add(-2*time.Hour))
		gc := wiredTestGC(t, store, blob, false)

		before := getCounterValue(t, "kvfs_gc_rootless_spaces_repaired_total", nil)
		res := gc.Run(context.Background())

		if res.RootlessSpaces != 1 || res.RootlessSpacesRepaired != 1 {
			t.Fatalf("RootlessSpaces/Repaired = %d/%d, want 1/1", res.RootlessSpaces, res.RootlessSpacesRepaired)
		}
		if d := getCounterValue(t, "kvfs_gc_rootless_spaces_repaired_total", nil) - before; d != 1 {
			t.Fatalf("repaired counter delta = %v, want 1", d)
		}
		if _, _, err := store.GetSpace("rl-sp"); err == nil {
			t.Fatal("root-less entry survived the repair")
		}
		if n := countSpaceKeys(store, blob, "rl-sp"); n != 0 {
			t.Fatalf("repair left %d keys/blobs, want 0", n)
		}
		if res.Errors != 0 {
			t.Fatalf("Errors = %d, want 0", res.Errors)
		}
	})
	t.Run("young entry kept", func(t *testing.T) {
		store := newMockMetadataStore()
		blob := newMockBlobStore()
		seedRootlessSpace(store, "rl-sp", "rl-root", time.Now())
		gc := wiredTestGC(t, store, blob, false)

		res := gc.Run(context.Background())

		if res.RootlessSpaces != 1 || res.RootlessSpacesRepaired != 0 {
			t.Fatalf("RootlessSpaces/Repaired = %d/%d, want 1/0", res.RootlessSpaces, res.RootlessSpacesRepaired)
		}
		if _, _, err := store.GetSpace("rl-sp"); err != nil {
			t.Fatal("a young root-less entry was repaired before the cutoff")
		}
		if n := countSpaceKeys(store, blob, "rl-sp"); n == 0 {
			t.Fatal("a young root-less space lost its remaining keys")
		}
	})
	t.Run("dry run reports", func(t *testing.T) {
		store := newMockMetadataStore()
		blob := newMockBlobStore()
		seedRootlessSpace(store, "rl-sp", "rl-root", time.Now().Add(-2*time.Hour))
		gc := wiredTestGC(t, store, blob, true)
		before := countSpaceKeys(store, blob, "rl-sp")

		res := gc.Run(context.Background())

		if res.RootlessSpaces != 1 || res.RootlessSpacesRepaired != 0 {
			t.Fatalf("RootlessSpaces/Repaired = %d/%d, want 1/0", res.RootlessSpaces, res.RootlessSpacesRepaired)
		}
		if res.WouldDelete != 1 {
			t.Fatalf("WouldDelete = %d, want 1", res.WouldDelete)
		}
		if _, _, err := store.GetSpace("rl-sp"); err != nil {
			t.Fatal("dry run removed the root-less entry")
		}
		if after := countSpaceKeys(store, blob, "rl-sp"); after != before {
			t.Fatalf("dry run left %d of %d keys/blobs, want all", after, before)
		}
	})
}

// A failed repair is counted as a sweep error and leaves the entry for the
// next sweep.
func TestGCSweep_RootlessRepairErrorCounted(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	seedRootlessSpace(store, "rl-sp", "rl-root", time.Now().Add(-2*time.Hour))
	gc := wiredTestGC(t, store, blob, false)
	gc.reapSpace = func(ctx context.Context, spaceID, rootID string) error {
		return errors.New("reap down")
	}

	errsBefore := getCounterValue(t, "kvfs_gc_errors_total", nil)
	res := gc.Run(context.Background())

	if res.RootlessSpaces != 1 || res.RootlessSpacesRepaired != 0 {
		t.Fatalf("RootlessSpaces/Repaired = %d/%d, want 1/0", res.RootlessSpaces, res.RootlessSpacesRepaired)
	}
	if res.Errors != 1 {
		t.Fatalf("Errors = %d, want 1", res.Errors)
	}
	if d := getCounterValue(t, "kvfs_gc_errors_total", nil) - errsBefore; d != 1 {
		t.Fatalf("gc_errors delta = %v, want 1", d)
	}
	if _, _, err := store.GetSpace("rl-sp"); err != nil {
		t.Fatal("entry removed although the repair failed")
	}
}
