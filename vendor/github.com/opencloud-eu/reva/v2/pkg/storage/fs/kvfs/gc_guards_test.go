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

// Guards on sweep behaviour that no assertion pinned before: the wired
// reapSpace tears contents down, a failed uploads listing aborts the sweep,
// a failed ghost age check skips the reap, and the gate's capture covers
// every reference subset.

package kvfs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// The wired reapSpace must tear down the space's contents through
// deleteSpaceContents, not only remove its entry.
func TestWireGC_ReapSpaceDeletesContents(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	setupSpaceWithFile(store, "space-1", "root-1", "file-1", "a.txt")
	blob.blobs[BlobKey("space-1", "old-blob")] = []byte("content")
	log := zerolog.Nop()
	d := &kvfsDriver{store: store, blob: blob, opts: gcOpts(false), log: &log, uploadCache: &dropRecordingCache{}}
	d.wireGC()

	if err := d.gc.reapSpace(context.Background(), "space-1", "root-1"); err != nil {
		t.Fatalf("reapSpace: %v", err)
	}
	if _, _, err := store.GetNode("space-1", "file-1"); err == nil {
		t.Fatal("reapSpace removed the space entry but left its file node")
	}
	if _, ok := blob.blobs[BlobKey("space-1", "old-blob")]; ok {
		t.Fatal("reapSpace left the file's blob")
	}
	if _, _, err := store.GetSpace("space-1"); err == nil {
		t.Fatal("reapSpace left the space entry")
	}
}

// uploadListErrStore fails the raw uploads walk the sweep starts with.
type uploadListErrStore struct {
	*mockMetadataStore
	err error
}

func (s *uploadListErrStore) ListAllUploadEntries() ([]*UploadEntry, error) {
	return nil, s.err
}

// Without the upload references the blob verdict is unsound: a failed
// uploads listing aborts the sweep before any delete, counted as an error.
func TestGCRun_AbortsWhenUploadListingFails(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceEmpty(store, "s1", "root")
	blob := newMockBlobStore()
	orphan := BlobKey("s1", "orphan-old")
	blob.blobs[orphan] = []byte("x")
	blob.blobTimes = map[string]time.Time{orphan: time.Now().Add(-48 * time.Hour)}
	log := zerolog.Nop()
	gc := newBlobGC(&uploadListErrStore{mockMetadataStore: store, err: errors.New("uploads listing down")}, blob, gcOpts(false), &log)

	res := gc.Run(context.Background())

	if res.Errors < 1 {
		t.Fatalf("result.Errors = %d, want >= 1", res.Errors)
	}
	if res.BlobsDeleted != 0 {
		t.Fatalf("BlobsDeleted = %d after a failed uploads listing, want 0", res.BlobsDeleted)
	}
	if _, ok := blob.blobs[orphan]; !ok {
		t.Fatal("the sweep deleted a blob without the upload references")
	}
}

// versionsListErrStore fails the versions listing the ghost age check walks.
type versionsListErrStore struct {
	*mockMetadataStore
	err error
}

func (s *versionsListErrStore) ListVersionsBySpace(spaceID string) ([]*VersionEntry, error) {
	return nil, s.err
}

// A ghost whose residue age cannot be established is skipped with the error
// counted, never reaped.
func TestReapGhostSpace_AgeCheckErrorSkipsReap(t *testing.T) {
	store := newMockMetadataStore()
	if err := store.PutNode(&NodeEntry{ID: "n-g", SpaceID: "gs", ParentID: "root", Name: "g", Type: NodeTypeFile, MTime: time.Now().Add(-48 * time.Hour).UnixNano()}, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	log := zerolog.Nop()
	gc := newBlobGC(&versionsListErrStore{mockMetadataStore: store, err: errors.New("versions listing down")}, newMockBlobStore(), gcOpts(false), &log)

	errsBefore := getCounterValue(t, "kvfs_gc_errors_total", nil)
	res := &GCResult{}
	gc.reapGhostSpace(context.Background(), "gs", time.Now().Add(-time.Hour), res)

	if _, _, err := store.GetNode("gs", "n-g"); err != nil {
		t.Fatalf("ghost reaped although its residue age check failed (ResidueKeysDeleted=%d)", res.ResidueKeysDeleted)
	}
	if res.ResidueKeysDeleted != 0 || res.Errors != 1 {
		t.Fatalf("ResidueKeysDeleted = %d, Errors = %d, want 0 and 1", res.ResidueKeysDeleted, res.Errors)
	}
	if d := getCounterValue(t, "kvfs_gc_errors_total", nil) - errsBefore; d != 1 {
		t.Fatalf("gc_errors delta = %v, want 1", d)
	}
}

// The gate's capture moves with every reference subset of the space (nodes,
// versions, trash) and with nothing written to another space: the leader's
// wildcard last-by-subject read scopes to the space prefix.
func TestSpaceRefSeqs_TracksEverySubset(t *testing.T) {
	s := newTestKVStore(t)
	seqs := func() RefSeqs {
		r, err := s.SpaceRefSeqs("sp")
		if err != nil {
			t.Fatalf("SpaceRefSeqs: %v", err)
		}
		return r
	}
	start := seqs()
	if start != (RefSeqs{}) {
		t.Fatalf("empty space seqs = %+v, want zero", start)
	}

	if err := s.PutNode(&NodeEntry{ID: "n1", SpaceID: "sp", ParentID: "sp", Name: "a", Type: NodeTypeFile}, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	afterNode := seqs()
	if afterNode.Nodes <= start.Nodes || afterNode.Versions != start.Versions || afterNode.Trash != start.Trash {
		t.Fatalf("after a node write: %+v (before %+v), want only Nodes moved", afterNode, start)
	}

	if err := s.PutVersion(&VersionEntry{SpaceID: "sp", NodeID: "n1", Key: "v1", BlobID: "b-v1"}); err != nil {
		t.Fatalf("PutVersion: %v", err)
	}
	afterVersion := seqs()
	if afterVersion.Versions <= afterNode.Versions || afterVersion.Nodes != afterNode.Nodes || afterVersion.Trash != afterNode.Trash {
		t.Fatalf("after a version write: %+v (before %+v), want only Versions moved", afterVersion, afterNode)
	}

	if err := s.PutTrash(&TrashEntry{SpaceID: "sp", Key: "tk", NodeID: "n1", Node: NodeEntry{ID: "n1", BlobID: "b-t"}}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	afterTrash := seqs()
	if afterTrash.Trash <= afterVersion.Trash || afterTrash.Nodes != afterVersion.Nodes || afterTrash.Versions != afterVersion.Versions {
		t.Fatalf("after a trash write: %+v (before %+v), want only Trash moved", afterTrash, afterVersion)
	}

	if err := s.PutNode(&NodeEntry{ID: "n2", SpaceID: "other", ParentID: "other", Name: "b", Type: NodeTypeFile}, 0); err != nil {
		t.Fatalf("PutNode other: %v", err)
	}
	if err := s.PutVersion(&VersionEntry{SpaceID: "other", NodeID: "n2", Key: "v1"}); err != nil {
		t.Fatalf("PutVersion other: %v", err)
	}
	if got := seqs(); got != afterTrash {
		t.Fatalf("another space's writes moved sp's capture: %+v -> %+v", afterTrash, got)
	}
}
