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

// Reconciler error accounting: every listing, read, write and leader-confirm
// failure reaches the run's Errors and the GCErrors counter.

package kvfs

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// failingReconcileStore fails one store call the reconcilers depend on.
type failingReconcileStore struct {
	*mockMetadataStore
	listNodesErr   error
	listTrashErr   error
	getChildrenErr error
	deleteTrashErr error
}

func (s *failingReconcileStore) ListNodesBySpace(spaceID string) ([]*NodeEntry, error) {
	if s.listNodesErr != nil {
		return nil, s.listNodesErr
	}
	return s.mockMetadataStore.ListNodesBySpace(spaceID)
}

func (s *failingReconcileStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	if s.listTrashErr != nil {
		return nil, s.listTrashErr
	}
	return s.mockMetadataStore.ListTrash(spaceID)
}

func (s *failingReconcileStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	if s.getChildrenErr != nil {
		return nil, 0, s.getChildrenErr
	}
	return s.mockMetadataStore.GetChildren(spaceID, parentID)
}

func (s *failingReconcileStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	if s.deleteTrashErr != nil {
		return s.deleteTrashErr
	}
	return s.mockMetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// leaderChildErrStore fails every authoritative children confirm.
type leaderChildErrStore struct {
	*mockMetadataStore
	err error
}

func (s *leaderChildErrStore) ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error) {
	return "", false, s.err
}

// seedDanglingChild seeds one directory with an entry whose node does not
// exist: a children repair candidate.
func seedDanglingChild(t *testing.T, store *mockMetadataStore) {
	t.Helper()
	seedDir(t, store, "sp", "dir-e")
	addChild(t, store, "sp", "dir-e", "gone.txt", "n-gone")
}

// seedStaleTrash seeds one live, reachable node past the age cutoff with a
// trash entry still pointing at it: a trash repair candidate.
func seedStaleTrash(t *testing.T, store *mockMetadataStore) {
	t.Helper()
	seedDir(t, store, "sp", "dir-e")
	if err := store.PutNode(&NodeEntry{ID: "n-e", SpaceID: "sp", ParentID: "dir-e", Name: "e.txt", Type: NodeTypeFile}, 0); err != nil {
		t.Fatalf("PutNode: %v", err)
	}
	addChild(t, store, "sp", "dir-e", "e.txt", "n-e")
	if err := store.PutTrash(&TrashEntry{SpaceID: "sp", Key: "tk-e", NodeID: "n-e", Node: NodeEntry{ID: "n-e", Type: NodeTypeFile}, DeletionTime: time.Now().Add(-2 * time.Hour).Unix()}); err != nil {
		t.Fatalf("PutTrash: %v", err)
	}
}

// Each store failure a reconciler can hit is counted exactly once on the run
// and on GCErrors, and the entry it concerned survives the cycle.
func TestReconcilers_CountListingFailures(t *testing.T) {
	boom := errors.New("kv listing down")
	cases := []struct {
		name  string
		seed  func(*testing.T, *mockMetadataStore)
		wrap  func(*mockMetadataStore) MetadataStore
		run   func(*blobGC, *GCResult) int
		check func(*testing.T, *mockMetadataStore)
	}{
		{
			name: "children/list-nodes",
			seed: seedDanglingChild,
			wrap: func(m *mockMetadataStore) MetadataStore {
				return &failingReconcileStore{mockMetadataStore: m, listNodesErr: boom}
			},
			run: func(gc *blobGC, r *GCResult) int { return gc.reconcileChildren(context.Background(), "sp", r) },
		},
		{
			name: "children/get-children",
			seed: seedDanglingChild,
			wrap: func(m *mockMetadataStore) MetadataStore {
				return &failingReconcileStore{mockMetadataStore: m, getChildrenErr: boom}
			},
			run: func(gc *blobGC, r *GCResult) int { return gc.reconcileChildren(context.Background(), "sp", r) },
		},
		{
			name: "children/put-children",
			seed: func(t *testing.T, m *mockMetadataStore) {
				seedDanglingChild(t, m)
				m.putChildrenErr = boom
			},
			wrap: func(m *mockMetadataStore) MetadataStore { return m },
			run:  func(gc *blobGC, r *GCResult) int { return gc.reconcileChildren(context.Background(), "sp", r) },
		},
		{
			name: "trash/list-nodes",
			seed: seedStaleTrash,
			wrap: func(m *mockMetadataStore) MetadataStore {
				return &failingReconcileStore{mockMetadataStore: m, listNodesErr: boom}
			},
			run: func(gc *blobGC, r *GCResult) int {
				return gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), r)
			},
		},
		{
			name: "trash/get-children",
			seed: seedStaleTrash,
			wrap: func(m *mockMetadataStore) MetadataStore {
				return &failingReconcileStore{mockMetadataStore: m, getChildrenErr: boom}
			},
			run: func(gc *blobGC, r *GCResult) int {
				return gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), r)
			},
		},
		{
			name: "trash/list-trash",
			seed: seedStaleTrash,
			wrap: func(m *mockMetadataStore) MetadataStore {
				return &failingReconcileStore{mockMetadataStore: m, listTrashErr: boom}
			},
			run: func(gc *blobGC, r *GCResult) int {
				return gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), r)
			},
		},
		{
			name: "trash/delete-trash",
			seed: seedStaleTrash,
			wrap: func(m *mockMetadataStore) MetadataStore {
				return &failingReconcileStore{mockMetadataStore: m, deleteTrashErr: boom}
			},
			run: func(gc *blobGC, r *GCResult) int {
				return gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), r)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			tc.seed(t, store)
			log := zerolog.Nop()
			gc := newBlobGC(tc.wrap(store), newMockBlobStore(), gcOpts(false), &log)

			errsBefore := getCounterValue(t, "kvfs_gc_errors_total", nil)
			result := &GCResult{}
			tc.run(gc, result)

			if result.Errors != 1 {
				t.Fatalf("result.Errors = %d, want 1: the failure must reach the run", result.Errors)
			}
			if d := getCounterValue(t, "kvfs_gc_errors_total", nil) - errsBefore; d != 1 {
				t.Fatalf("gc_errors delta = %v, want 1", d)
			}
			// The entry the failed step concerned is still there.
			if cm, _, _ := store.GetChildren("sp", "dir-e"); len(cm) != 1 {
				t.Fatalf("children of dir-e = %v after a failed step, want the seeded entry kept", cm)
			}
			if _, _, err := store.GetTrash("sp", "tk-e"); err != nil && strings.HasPrefix(tc.name, "trash/") {
				t.Fatalf("trash entry removed after a failed step: %v", err)
			}
		})
	}
}

// A failed leader confirm (node or reachability) is counted on the run, not
// only on GCErrors, so a sweep whose confirms fail does not read as clean.
func TestReconcilers_CountLeaderConfirmFailures(t *testing.T) {
	boom := errors.New("no stream leader")
	cases := []struct {
		name string
		seed func(*testing.T, *mockMetadataStore)
		wrap func(*mockMetadataStore) MetadataStore
		run  func(*blobGC, *GCResult) int
	}{
		{
			name: "children/node-confirm",
			seed: seedDanglingChild,
			wrap: func(m *mockMetadataStore) MetadataStore { return &leaderNodeErrStore{mockMetadataStore: m, err: boom} },
			run:  func(gc *blobGC, r *GCResult) int { return gc.reconcileChildren(context.Background(), "sp", r) },
		},
		{
			name: "trash/node-confirm",
			seed: seedStaleTrash,
			wrap: func(m *mockMetadataStore) MetadataStore { return &leaderNodeErrStore{mockMetadataStore: m, err: boom} },
			run: func(gc *blobGC, r *GCResult) int {
				return gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), r)
			},
		},
		{
			name: "trash/reachability-confirm",
			seed: seedStaleTrash,
			wrap: func(m *mockMetadataStore) MetadataStore { return &leaderChildErrStore{mockMetadataStore: m, err: boom} },
			run: func(gc *blobGC, r *GCResult) int {
				return gc.reconcileTrash(context.Background(), "sp", time.Now().Add(-time.Hour), r)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockMetadataStore()
			tc.seed(t, store)
			log := zerolog.Nop()
			gc := newBlobGC(tc.wrap(store), newMockBlobStore(), gcOpts(false), &log)

			errsBefore := getCounterValue(t, "kvfs_gc_errors_total", nil)
			result := &GCResult{}
			if n := tc.run(gc, result); n != 0 {
				t.Fatalf("reconciled = %d on a failed leader confirm, want 0", n)
			}
			if result.Errors != 1 {
				t.Fatalf("result.Errors = %d, want 1: a failed confirm must reach the run", result.Errors)
			}
			if d := getCounterValue(t, "kvfs_gc_errors_total", nil) - errsBefore; d != 1 {
				t.Fatalf("gc_errors delta = %v, want 1", d)
			}
		})
	}
}
