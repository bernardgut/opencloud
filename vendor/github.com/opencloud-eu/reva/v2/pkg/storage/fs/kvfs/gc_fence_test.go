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

// Sweep-fence behaviour of the GC reconcilers: a lost lease stops a pass
// before its listings (top fence) and between repairs (in-loop fence).

package kvfs

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// fenceReadRecorder counts a reconciler's listing reads: a fenced pass must
// not start them - on the real store each is a full watch drain with a
// leader proof.
type fenceReadRecorder struct {
	*mockMetadataStore
	listNodes int
	listTrash int
}

func (s *fenceReadRecorder) ListNodesBySpace(spaceID string) ([]*NodeEntry, error) {
	s.listNodes++
	return s.mockMetadataStore.ListNodesBySpace(spaceID)
}

func (s *fenceReadRecorder) ListTrash(spaceID string) ([]*TrashEntry, error) {
	s.listTrash++
	return s.mockMetadataStore.ListTrash(spaceID)
}

// The top fence stops a fenced children pass before any work: no listing
// read, no repair.
func TestReconcileChildren_FenceStopsBeforeListing(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-f1")
	addChild(t, store, "sp", "dir-f1", "gone.txt", "n-gone") // repairable residue
	rec := &fenceReadRecorder{mockMetadataStore: store}
	log := zerolog.Nop()
	gc := newBlobGC(rec, newMockBlobStore(), gcOpts(false), &log)

	fenced, cancel := context.WithCancel(context.Background())
	cancel()
	if n := gc.reconcileChildren(fenced, "sp", &GCResult{}); n != 0 {
		t.Fatalf("reconciled = %d after the fence, want 0", n)
	}
	if rec.listNodes != 0 {
		t.Fatalf("ListNodesBySpace calls = %d: a fenced children pass still started its listing", rec.listNodes)
	}
	cm, _, _ := store.GetChildren("sp", "dir-f1")
	if _, ok := cm["gone.txt"]; !ok {
		t.Fatal("a fenced children pass removed an entry")
	}
}

// The top fence stops a fenced trash pass before any work: no node, children
// or trash listing, no repair.
func TestReconcileTrash_FenceStopsBeforeListing(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-f2")
	if err := store.PutNode(&NodeEntry{ID: "n-f2", SpaceID: "sp", ParentID: "dir-f2", Name: "f2.txt", Type: NodeTypeFile}, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	addChild(t, store, "sp", "dir-f2", "f2.txt", "n-f2")
	// Repairable residue: live, reachable, past the age cutoff.
	if err := store.PutTrash(&TrashEntry{SpaceID: "sp", Key: "tk-f2", NodeID: "n-f2", Node: NodeEntry{ID: "n-f2", Type: NodeTypeFile}, DeletionTime: time.Now().Add(-2 * time.Hour).Unix()}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	rec := &fenceReadRecorder{mockMetadataStore: store}
	log := zerolog.Nop()
	gc := newBlobGC(rec, newMockBlobStore(), gcOpts(false), &log)

	fenced, cancel := context.WithCancel(context.Background())
	cancel()
	if n := gc.reconcileTrash(fenced, "sp", time.Now().Add(-time.Hour), &GCResult{}); n != 0 {
		t.Fatalf("reconciled = %d after the fence, want 0", n)
	}
	if rec.listNodes != 0 || rec.listTrash != 0 {
		t.Fatalf("listing calls after the fence: nodes=%d trash=%d, want 0/0", rec.listNodes, rec.listTrash)
	}
	if _, _, err := store.GetTrash("sp", "tk-f2"); err != nil {
		t.Fatalf("a fenced trash pass removed an entry: %v", err)
	}
}

// Losing the lease mid-pass stops the children loop at the next parent: the
// repair in flight completes, later residue stays untouched.
func TestReconcileChildren_FenceStopsMidLoop(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-a")
	seedDir(t, store, "sp", "dir-b")
	addChild(t, store, "sp", "dir-a", "gone-a.txt", "n-gone-a")
	addChild(t, store, "sp", "dir-b", "gone-b.txt", "n-gone-b")
	ctx, cancel := context.WithCancel(context.Background())
	wrapped := &leaderHookStore{mockMetadataStore: store, hook: cancel}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, newMockBlobStore(), gcOpts(false), &log)

	if n := gc.reconcileChildren(ctx, "sp", &GCResult{}); n != 1 {
		t.Fatalf("reconciled = %d, want 1: the fence must stop the loop after the repair in flight", n)
	}
	remaining := 0
	for _, dir := range []string{"dir-a", "dir-b"} {
		cm, _, _ := store.GetChildren("sp", dir)
		remaining += len(cm)
	}
	if remaining != 1 {
		t.Fatalf("dangling entries remaining = %d, want 1: the loop kept repairing after the fence", remaining)
	}
}

// Losing the lease mid-pass stops the trash loop at the next entry.
func TestReconcileTrash_FenceStopsMidLoop(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-m")
	for _, id := range []string{"n-1", "n-2"} {
		if err := store.PutNode(&NodeEntry{ID: id, SpaceID: "sp", ParentID: "dir-m", Name: id + ".txt", Type: NodeTypeFile}, 0); err != nil {
			t.Fatalf("PutNode: %v", err)
		}
		addChild(t, store, "sp", "dir-m", id+".txt", id)
		if err := store.PutTrash(&TrashEntry{SpaceID: "sp", Key: "tk-" + id, NodeID: id, Node: NodeEntry{ID: id, Type: NodeTypeFile}, DeletionTime: time.Now().Add(-2 * time.Hour).Unix()}); err != nil {
			t.Fatalf("PutTrash: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	wrapped := &leaderHookStore{mockMetadataStore: store, hook: cancel}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, newMockBlobStore(), gcOpts(false), &log)

	if n := gc.reconcileTrash(ctx, "sp", time.Now().Add(-time.Hour), &GCResult{}); n != 1 {
		t.Fatalf("reconciled = %d, want 1: the fence must stop the loop after the repair in flight", n)
	}
	left, err := store.ListTrash("sp")
	if err != nil {
		t.Fatalf("ListTrash: %v", err)
	}
	if len(left) != 1 {
		t.Fatalf("trash entries remaining = %d, want 1: the loop kept repairing after the fence", len(left))
	}
}
