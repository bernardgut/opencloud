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
	stderrors "errors"
	"fmt"
	"sync"
	"testing"
)

// staleChildrenStore serves a scripted stale children map (with its stale
// revision) for the first staleLeft GetChildren calls, simulating a lagging
// replica read: a write carrying the stale revision must CAS-conflict against
// the backing mock's current revision. All other operations hit the mock.
type staleChildrenStore struct {
	*mockMetadataStore

	mu        sync.Mutex
	staleLeft int
	staleMap  ChildMap
	staleRev  uint64
}

func (s *staleChildrenStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	s.mu.Lock()
	if s.staleLeft > 0 {
		s.staleLeft--
		cp := make(ChildMap, len(s.staleMap))
		for k, v := range s.staleMap {
			cp[k] = v
		}
		rev := s.staleRev
		s.mu.Unlock()
		return cp, rev, nil
	}
	s.mu.Unlock()
	return s.mockMetadataStore.GetChildren(spaceID, parentID)
}

// TestApplyChildIntentCollisionAborts proves an add whose name is already
// mapped to a different id aborts with errChildExists before any write.
func TestApplyChildIntentCollisionAborts(t *testing.T) {
	store := newMockMetadataStore()
	d := testDriver(t, store, newMockBlobStore())

	setupSpaceWithFile(store, "s1", "root", "node-old", "doc.txt")
	revBefore := store.childRevs["s1.root"]

	_, err := d.applyChildIntent("s1", "root", map[string]string{"doc.txt": "node-new"}, nil)
	var exists errChildExists
	if !stderrors.As(err, &exists) {
		t.Fatalf("err = %v, want errChildExists", err)
	}
	if exists.Name != "doc.txt" || exists.ExistingID != "node-old" {
		t.Errorf("sentinel = %+v, want {doc.txt node-old}", exists)
	}

	children, rev, _ := store.GetChildren("s1", "root")
	if children["doc.txt"] != "node-old" {
		t.Errorf("children[doc.txt] = %q, want untouched %q", children["doc.txt"], "node-old")
	}
	if rev != revBefore {
		t.Errorf("children revision moved %d -> %d, want no write on abort", revBefore, rev)
	}
}

// TestApplyChildIntentSameIDIdempotent proves re-adding the identical
// name -> id mapping stays a success.
func TestApplyChildIntentSameIDIdempotent(t *testing.T) {
	store := newMockMetadataStore()
	d := testDriver(t, store, newMockBlobStore())

	setupSpaceWithFile(store, "s1", "root", "node-old", "doc.txt")

	children, err := d.applyChildIntent("s1", "root", map[string]string{"doc.txt": "node-old"}, nil)
	if err != nil {
		t.Fatalf("same-id add: %v", err)
	}
	if children["doc.txt"] != "node-old" {
		t.Errorf("children[doc.txt] = %q, want %q", children["doc.txt"], "node-old")
	}
}

// TestApplyChildIntentRemoveOnlyUnchanged proves removes keep their
// unconditional semantics: present names are dropped, absent names are a no-op.
func TestApplyChildIntentRemoveOnlyUnchanged(t *testing.T) {
	store := newMockMetadataStore()
	d := testDriver(t, store, newMockBlobStore())

	setupSpaceWithFile(store, "s1", "root", "node-old", "doc.txt")

	children, err := d.applyChildIntent("s1", "root", nil, []string{"doc.txt", "absent.txt"})
	if err != nil {
		t.Fatalf("remove intent: %v", err)
	}
	if _, ok := children["doc.txt"]; ok {
		t.Error("doc.txt still present after remove intent")
	}
}

// commitStaleParams is the fixed commit used by the stale-probe tests.
func commitStaleParams() commitFileParams {
	return commitFileParams{
		SpaceID:  "s1",
		ParentID: "root",
		Name:     "doc.txt",
		BlobID:   "new-blob",
		Size:     300,
		Checksum: "sha1:newsum",
		MimeType: "text/plain",
		OwnerID:  "test-user-id",
	}
}

// assertOverwriteOutcome checks the contract after a stale-probe
// commit: the name still maps to the incumbent node, the replaced content
// survives as a version, the head carries the new content, and the create
// path's provisional node is gone.
func assertOverwriteOutcome(t *testing.T, store *mockMetadataStore, nodeID string) {
	t.Helper()

	if nodeID != "node-old" {
		t.Errorf("nodeID = %q, want the existing id %q (overwrite, not replace)", nodeID, "node-old")
	}

	children, _, _ := store.GetChildren("s1", "root")
	if got := children["doc.txt"]; got != "node-old" {
		t.Errorf("children[doc.txt] = %q, want %q - the listing silently replaced the incumbent", got, "node-old")
	}

	versions, _ := store.ListVersions("s1", "node-old")
	if len(versions) != 1 {
		t.Fatalf("versions = %d, want 1 snapshot of the replaced content", len(versions))
	}
	if versions[0].BlobID != "old-blob" || versions[0].Size != 100 {
		t.Errorf("version = {blob %q size %d}, want the replaced head {old-blob 100}", versions[0].BlobID, versions[0].Size)
	}

	node, _, err := store.GetNode("s1", "node-old")
	if err != nil {
		t.Fatalf("GetNode(node-old): %v", err)
	}
	if node.BlobID != "new-blob" || node.Size != 300 || node.Checksum != "sha1:newsum" {
		t.Errorf("head = {blob %q size %d sum %q}, want the committed content", node.BlobID, node.Size, node.Checksum)
	}

	all, _ := store.ListAllNodes()
	for _, n := range all {
		if n.ID != "root" && n.ID != "node-old" {
			t.Errorf("stray node %q (name %q): the create-path node must not survive", n.ID, n.Name)
		}
	}
}

// TestCommitFileNodeStaleChildrenCollisionReroutesToOverwrite drives the full
// stale-probe race: the children probe AND the first CAS read miss the
// existing entry, so commitFileNode takes the create path; the stale write
// CAS-conflicts, the retry's re-read surfaces the incumbent and the commit
// must land as an overwrite - version kept, no orphan, name still mapped to
// the existing node.
func TestCommitFileNodeStaleChildrenCollisionReroutesToOverwrite(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	d := testDriver(t, store, blob)

	setupSpaceWithFile(store, "s1", "root", "node-old", "doc.txt")
	// Head revision above the stale one, so the stale write must conflict.
	store.childRevs["s1.root"] = 7

	// Stale view: empty directory at an older revision, served to the probe
	// and to the intent's first CAS read.
	d.store = &staleChildrenStore{
		mockMetadataStore: store,
		staleLeft:         2,
		staleMap:          ChildMap{},
		staleRev:          1,
	}

	nodeID, err := d.commitFileNode(testContext(), commitStaleParams())
	if err != nil {
		t.Fatalf("commitFileNode: %v", err)
	}
	assertOverwriteOutcome(t, store, nodeID)
}

// TestCommitFileNodeStaleProbeOnlyReroutesToOverwrite is the shorter race:
// only the probe is stale, so the intent's first read already sees the
// incumbent and the collision reroutes without a CAS conflict.
func TestCommitFileNodeStaleProbeOnlyReroutesToOverwrite(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	d := testDriver(t, store, blob)

	setupSpaceWithFile(store, "s1", "root", "node-old", "doc.txt")

	d.store = &staleChildrenStore{
		mockMetadataStore: store,
		staleLeft:         1,
		staleMap:          ChildMap{},
		staleRev:          1,
	}

	nodeID, err := d.commitFileNode(testContext(), commitStaleParams())
	if err != nil {
		t.Fatalf("commitFileNode: %v", err)
	}
	assertOverwriteOutcome(t, store, nodeID)
}

// The store-level half of the collision contract: a rev-0 create conflict
// surfaces as ErrCASConflict and never merges server-side - a merge under a
// children-key-level replica lag would silently replace a child below
// applyChildIntent's check. The caller's CAS loop re-reads and adjudicates.
func TestPutChildrenCreateConflictSurfacesNeverMerges(t *testing.T) {
	s := newTestKVStore(t)
	if err := s.PutChildren("sp", "parent", ChildMap{"a.txt": "node-old"}, 0); err != nil {
		t.Fatalf("seed PutChildren: %v", err)
	}
	for name, m := range map[string]ChildMap{
		"colliding name": {"a.txt": "node-new"},
		"same id":        {"a.txt": "node-old"},
		"disjoint add":   {"b.txt": "node-b"},
	} {
		if err := s.PutChildren("sp", "parent", m, 0); err != ErrCASConflict {
			t.Fatalf("%s at rev 0 = %v, want ErrCASConflict", name, err)
		}
	}
	children, rev, err := s.GetChildren("sp", "parent")
	if err != nil {
		t.Fatalf("GetChildren: %v", err)
	}
	if len(children) != 1 || children["a.txt"] != "node-old" {
		t.Fatalf("children = %v, want only the incumbent", children)
	}
	// The adjudicated path: re-read with the real revision succeeds.
	children["b.txt"] = "node-b"
	if err := s.PutChildren("sp", "parent", children, rev); err != nil {
		t.Fatalf("CAS update after re-read: %v", err)
	}
}

// probeBarrierStore lets the first n GetChildren reads return together: every concurrent
// commit's probe sees the name absent, so all take the create path.
type probeBarrierStore struct {
	MetadataStore

	mu      sync.Mutex
	n       int
	arrived int
	release chan struct{}
}

func (b *probeBarrierStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	b.mu.Lock()
	first := b.arrived < b.n
	if first {
		b.arrived++
	}
	last := first && b.arrived == b.n
	b.mu.Unlock()
	cm, rev, err := b.MetadataStore.GetChildren(spaceID, parentID)
	if first {
		if last {
			close(b.release)
		}
		<-b.release
	}
	return cm, rev, err
}

// seedRealSpace puts a space with an empty root into a real store.
func seedRealSpace(t *testing.T, s MetadataStore, spaceID, rootID string) {
	t.Helper()
	if err := s.PutSpace(&SpaceEntry{ID: spaceID, Type: "personal", Owner: "test-user-id", Name: "Test", RootID: rootID, Quota: -1}, 0); err != nil {
		t.Fatalf("PutSpace: %v", err)
	}
	if err := s.PutNode(&NodeEntry{ID: rootID, SpaceID: spaceID, Name: "root", Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}, 0); err != nil {
		t.Fatalf("PutNode root: %v", err)
	}
	if err := s.PutChildren(spaceID, rootID, ChildMap{}, 0); err != nil {
		t.Fatalf("PutChildren root: %v", err)
	}
}

// TestCommitFileNode_ConcurrentSameNameCreates_RealStore drives n writers, each through its
// own driver (no shared in-process parent lock, like separate pods), whose probes all see the
// name absent: one wins the create, the others collide and reroute to an overwrite of it, so
// exactly one node survives under the name, every writer's content is reachable as the head
// or a version, and no node is left out of the listing.
func TestCommitFileNode_ConcurrentSameNameCreates_RealStore(t *testing.T) {
	for _, n := range []int{2, 5} {
		t.Run(fmt.Sprintf("writers=%d", n), func(t *testing.T) {
			s := newTestKVStore(t)
			seedRealSpace(t, s, "s1", "root")
			blob := newMockBlobStore()
			bar := &probeBarrierStore{MetadataStore: s, n: n, release: make(chan struct{})}
			ids := make([]string, n)
			errs := make([]error, n)
			var wg sync.WaitGroup
			for i := 0; i < n; i++ {
				d := testDriverWithStore(t, bar, blob)
				wg.Add(1)
				go func(i int, d *kvfsDriver) {
					defer wg.Done()
					ids[i], errs[i] = d.commitFileNode(testContext(), commitFileParams{
						SpaceID: "s1", ParentID: "root", Name: "doc.txt",
						BlobID: fmt.Sprintf("blob-%d", i), Size: int64(100 + i),
						Checksum: fmt.Sprintf("sha1:%040d", i), MimeType: "text/plain", OwnerID: "test-user-id",
					})
				}(i, d)
			}
			wg.Wait()

			children, _, err := s.GetChildren("s1", "root")
			if err != nil {
				t.Fatalf("GetChildren: %v", err)
			}
			head := children["doc.txt"]
			if len(children) != 1 || head == "" {
				t.Errorf("children = %v, want only doc.txt", children)
			}
			nodes, err := s.ListNodesBySpace("s1")
			if err != nil {
				t.Fatalf("ListNodesBySpace: %v", err)
			}
			var files []string
			for _, nd := range nodes {
				if nd.Type == NodeTypeFile {
					files = append(files, nd.ID)
				}
			}
			if len(files) != 1 || files[0] != head {
				t.Errorf("file nodes = %v, want only the head %q (the rest are out of the listing)", files, head)
			}

			reachable := map[string]bool{}
			if node, _, err := s.GetNode("s1", head); err == nil {
				reachable[node.BlobID] = true
			}
			versions, _ := s.ListVersions("s1", head)
			for _, v := range versions {
				reachable[v.BlobID] = true
			}
			for i := 0; i < n; i++ {
				if errs[i] != nil {
					t.Errorf("writer %d: %v, want the collision resolved as an overwrite", i, errs[i])
					continue
				}
				if ids[i] != head {
					t.Errorf("writer %d reported node %q, but doc.txt maps to %q", i, ids[i], head)
				}
				if blobID := fmt.Sprintf("blob-%d", i); !reachable[blobID] {
					t.Errorf("writer %d's content %q is neither the head nor a version", i, blobID)
				}
			}
			t.Logf("writers=%d head=%q versions=%d", n, head, len(versions))
		})
	}
}
