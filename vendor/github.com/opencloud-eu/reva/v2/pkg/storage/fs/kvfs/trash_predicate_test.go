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

// The leader predicate the purge paths and the trash reconciler share, the create-only trash
// write it re-arms with, and the skip counter's series.

import (
	"errors"
	"testing"
)

type leaderFailStore struct {
	*mockMetadataStore
	err error
}

func (s *leaderFailStore) GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error) {
	return nil, false, s.err
}

func TestConfirmTrashNodeAtLeader_StatesOfATrashedNode(t *testing.T) {
	store := newMockMetadataStore()
	setupSpaceWithFile(store, "s1", "root", "f1", "a.txt")
	store.nodes["s1.F"] = &NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Trashed: true, Owner: "test-user-id"}
	store.nodeRevs["s1.F"] = 1

	node, linked, err := confirmTrashNodeAtLeader(store, "s1", "gone")
	if node != nil || linked || err != nil {
		t.Errorf("gone node: node=%v linked=%v err=%v, want nil false nil", node, linked, err)
	}
	node, linked, err = confirmTrashNodeAtLeader(store, "s1", "F")
	if node == nil || linked || err != nil {
		t.Errorf("present but unlisted folder: node=%v linked=%v err=%v, want the node, false, nil", node != nil, linked, err)
	}
	node, linked, err = confirmTrashNodeAtLeader(store, "s1", "f1")
	if node == nil || !linked || err != nil {
		t.Errorf("linked file: node=%v linked=%v err=%v, want the node, true, nil", node != nil, linked, err)
	}
	fail := &leaderFailStore{mockMetadataStore: store, err: errors.New("nats: timeout")}
	if _, _, err := confirmTrashNodeAtLeader(fail, "s1", "f1"); err == nil {
		t.Error("a failed leader read must surface as an error, never as a verdict")
	}
}

// Every skip reason exists at zero from package init: a quiet pod scrapes the series.
func TestTrashPurgeSkipped_SeriesExistAtZeroFromInit(t *testing.T) {
	mf, ok := gatherKVFSMetrics(t)["kvfs_trash_purge_skipped_total"]
	if !ok {
		t.Fatal("kvfs_trash_purge_skipped_total is not registered")
	}
	for _, r := range trashPurgeSkipReasons {
		if findMetric(mf, map[string]string{"reason": r}) == nil {
			t.Errorf("reason %q has no series before any skip", r)
		}
	}
}

// The mock's create-only trash write conflicts on an existing key, like the real store's Create.
func TestMockCreateTrash_ConflictsOnExistingKey(t *testing.T) {
	store := newMockMetadataStore()
	e := &TrashEntry{Key: "k", NodeID: "n", SpaceID: "s1"}
	if err := store.CreateTrash(e); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := store.CreateTrash(e); err != ErrCASConflict {
		t.Errorf("second create = %v, want ErrCASConflict", err)
	}
	if _, found, err := store.GetTrashAuthoritative("s1", "k"); !found || err != nil {
		t.Errorf("GetTrashAuthoritative after create = found %v err %v, want true nil", found, err)
	}
}

// On the real store a create-only write conflicts on a live key and lands over a claim's tombstone:
// the re-arm after a claim works and a fresher entry is never overwritten.
func TestKVStore_CreateTrash_ConflictsOnLiveKeyAndLandsOverATombstone(t *testing.T) {
	s := newTestKVStore(t)
	e := &TrashEntry{Key: "n1", NodeID: "n1", SpaceID: "s1", Node: NodeEntry{Size: 1}}
	if err := s.CreateTrash(e); err != nil {
		t.Fatalf("create: %v", err)
	}
	fresher := &TrashEntry{Key: "n1", NodeID: "n1", SpaceID: "s1", Node: NodeEntry{Size: 2}}
	if err := s.CreateTrash(fresher); err != ErrCASConflict {
		t.Fatalf("create over a live key = %v, want ErrCASConflict", err)
	}
	got, _, err := s.GetTrash("s1", "n1")
	if err != nil || got.Node.Size != 1 {
		t.Fatalf("the live entry changed: size %d err %v, want 1 nil", got.Node.Size, err)
	}
	if _, err := s.ClaimTrash("s1", "n1"); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if _, found, err := s.GetTrashAuthoritative("s1", "n1"); found || err != nil {
		t.Fatalf("GetTrashAuthoritative after the claim = found %v err %v, want false nil", found, err)
	}
	if err := s.CreateTrash(e); err != nil {
		t.Fatalf("re-arm over the tombstone: %v", err)
	}
	if _, found, _ := s.GetTrashAuthoritative("s1", "n1"); !found {
		t.Error("the re-armed entry is not readable at the leader")
	}
}
