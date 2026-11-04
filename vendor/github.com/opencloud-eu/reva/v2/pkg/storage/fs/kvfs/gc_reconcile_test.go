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

// Reconciler leader-confirm behaviour: a failed or refuted confirm proves
// nothing, so it must never produce a removal.

package kvfs

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// leaderNodeErrStore fails every authoritative node read: the leader is
// unreachable while replica listings still answer.
type leaderNodeErrStore struct {
	*mockMetadataStore
	err error
}

func (s *leaderNodeErrStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	return nil, false, s.err
}

// leaderHookStore runs hook once, before the first authoritative node read:
// the seam where a racing write (or a fence test's cancel) lands between a
// reconciler's snapshots and its leader confirm.
type leaderHookStore struct {
	*mockMetadataStore
	once sync.Once
	hook func()
}

func (s *leaderHookStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	s.once.Do(s.hook)
	return s.mockMetadataStore.GetNodeAuthoritative(spaceID, nodeID)
}

// A failed leader confirm proves nothing: the children entry must survive the
// cycle and the error must be counted.
func TestReconcileChildren_LeaderConfirmErrorKeepsEntry(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-c")
	addChild(t, store, "sp", "dir-c", "gone.txt", "n-gone") // dangling candidate
	wrapped := &leaderNodeErrStore{mockMetadataStore: store, err: errors.New("no stream leader")}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, newMockBlobStore(), gcOpts(false), &log)

	errsBefore := getCounterValue(t, "kvfs_gc_errors_total", nil)
	if n := gc.reconcileChildren(context.Background(), "sp", &GCResult{}); n != 0 {
		t.Fatalf("reconciled = %d on a failed leader confirm, want 0", n)
	}
	cm, _, err := store.GetChildren("sp", "dir-c")
	if err != nil {
		t.Fatalf("GetChildren: %v", err)
	}
	if cm["gone.txt"] != "n-gone" {
		t.Fatalf("children = %v: the entry was removed on a failed leader confirm", cm)
	}
	if d := getCounterValue(t, "kvfs_gc_errors_total", nil) - errsBefore; d != 1 {
		t.Fatalf("gc_errors delta = %v, want 1", d)
	}
}

// A delete racing the sweep unlinks the name before it removes the node: the
// leader then shows the node live but unreachable, and the trash entry must
// survive - only leader-confirmed reachability makes it stale.
func TestReconcileTrash_KeepsEntryUnlinkedAtLeader(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-u")
	if err := store.PutNode(&NodeEntry{ID: "n-u", SpaceID: "sp", ParentID: "dir-u", Name: "u.txt", Type: NodeTypeFile}, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	addChild(t, store, "sp", "dir-u", "u.txt", "n-u")
	if err := store.PutTrash(&TrashEntry{SpaceID: "sp", Key: "tk-u", NodeID: "n-u", Node: NodeEntry{ID: "n-u", Type: NodeTypeFile}, DeletionTime: time.Now().Add(-2 * time.Hour).Unix()}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	wrapped := &leaderHookStore{mockMetadataStore: store, hook: func() {
		// The racing delete's unlink: the node stays live until its removal.
		cm, rev, _ := store.GetChildren("sp", "dir-u")
		delete(cm, "u.txt")
		if err := store.PutChildren("sp", "dir-u", cm, rev); err != nil {
			t.Errorf("hook PutChildren: %v", err)
		}
	}}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, newMockBlobStore(), gcOpts(false), &log)

	if n := gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), &GCResult{}); n != 0 {
		t.Fatalf("reconciled = %d, want 0: the node is unreachable at the leader", n)
	}
	if _, _, err := store.GetTrash("sp", "tk-u"); err != nil {
		t.Fatalf("the trash entry of a node unlinked at the leader was removed: %v", err)
	}
}

// After a delete-then-recreate, a NEW node occupies the trashed node's old
// (parent, name); leader reachability of the name alone is not reachability
// of THIS node, so the old node's trash entry must survive.
func TestReconcileTrash_KeepsEntryWhenNameReoccupied(t *testing.T) {
	store := newMockMetadataStore()
	seedDir(t, store, "sp", "dir-r")
	if err := store.PutNode(&NodeEntry{ID: "n-old", SpaceID: "sp", ParentID: "dir-r", Name: "r.txt", Type: NodeTypeFile}, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	addChild(t, store, "sp", "dir-r", "r.txt", "n-old")
	if err := store.PutTrash(&TrashEntry{SpaceID: "sp", Key: "tk-r", NodeID: "n-old", Node: NodeEntry{ID: "n-old", Type: NodeTypeFile}, DeletionTime: time.Now().Add(-2 * time.Hour).Unix()}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
	wrapped := &leaderHookStore{mockMetadataStore: store, hook: func() {
		// The racing recreate: a new node takes the (parent, name) slot while
		// the old node's removal is still in flight.
		if err := store.PutNode(&NodeEntry{ID: "n-new", SpaceID: "sp", ParentID: "dir-r", Name: "r.txt", Type: NodeTypeFile}, 0); err != nil {
			t.Errorf("hook PutNode: %v", err)
		}
		cm, rev, _ := store.GetChildren("sp", "dir-r")
		cm["r.txt"] = "n-new"
		if err := store.PutChildren("sp", "dir-r", cm, rev); err != nil {
			t.Errorf("hook PutChildren: %v", err)
		}
	}}
	log := zerolog.Nop()
	gc := newBlobGC(wrapped, newMockBlobStore(), gcOpts(false), &log)

	if n := gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), &GCResult{}); n != 0 {
		t.Fatalf("reconciled = %d, want 0: a different node holds the name at the leader", n)
	}
	if _, _, err := store.GetTrash("sp", "tk-r"); err != nil {
		t.Fatalf("the trash entry was removed although a different node holds its name: %v", err)
	}
}
