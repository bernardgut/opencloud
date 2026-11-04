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

// A listing must stay complete while entries are rewritten in place as it
// streams.

package kvfs

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

// raceNodePut writes a padded file node; the ~1 KB pad keeps a 50 000-entry
// listing well past the push consumer's flow-control window, so the racing
// writes land while the tail is still undelivered.
func raceNodePut(t *testing.T, s *KVStore, space, id, blob, tag string) {
	t.Helper()
	pad := string(make([]byte, 1000))
	e := &NodeEntry{ID: id, SpaceID: space, ParentID: "root", Name: id, Type: NodeTypeFile, BlobID: blob, MimeType: tag + pad}
	raw, err := msgpack.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if _, err := s.nodes.Put(nodeKey(space, id), raw); err != nil {
		t.Fatalf("seed put: %v", err)
	}
}

// One unrelated create plus one in-place rewrite (same key, same BlobID - a
// rename/lock/metadata shape) of a node the listing has not delivered yet:
// the count-based end marker then fires before the rewritten node arrives.
// A complete listing carries every seeded node regardless of timing.
func TestListNodesBySpace_CompleteUnderInPlaceRewrite(t *testing.T) {
	s := newTestKVStore(t)
	const n = 50000
	for trial := 0; trial < 3; trial++ {
		space := fmt.Sprintf("race%d", trial)
		for i := 0; i < n; i++ {
			raceNodePut(t, s, space, fmt.Sprintf("n%06d", i), fmt.Sprintf("b%06d", i), "seed")
		}
		target := fmt.Sprintf("n%06d", n-1)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond)
			raceNodePut(t, s, space, "new-file", "new-blob", "create")
			raceNodePut(t, s, space, target, fmt.Sprintf("b%06d", n-1), "renamed")
		}()
		nodes, err := s.ListNodesBySpace(space)
		wg.Wait()
		if err != nil {
			t.Fatalf("trial %d: ListNodesBySpace: %v", trial, err)
		}
		seen := make(map[string]bool, len(nodes))
		for _, nd := range nodes {
			if seen[nd.ID] {
				t.Fatalf("trial %d: node %s listed twice", trial, nd.ID)
			}
			seen[nd.ID] = true
		}
		missing := 0
		for i := 0; i < n; i++ {
			if !seen[fmt.Sprintf("n%06d", i)] {
				missing++
			}
		}
		if missing > 0 {
			t.Fatalf("trial %d: %d seeded live nodes omitted from a nil-error listing (listed %d; rewritten target present=%v)",
				trial, missing, len(nodes), seen[target])
		}
	}
}
