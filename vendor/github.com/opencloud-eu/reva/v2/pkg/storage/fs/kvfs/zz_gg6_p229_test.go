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

// Two invariants on the real store: a node that Move touched stays listed under
// some parent through every store fault and sweep interleaving, and a purged file
// leaves no version entries behind. Test-local wrappers inject the store faults.

package kvfs

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/rs/zerolog"
)

const (
	mvSpace  = "s1"
	mvRoot   = "root"
	mvOldDir = "old-dir"
	mvNewDir = "new-dir"
	mvVictim = "victim"
	mvBlob   = "blob-victim"
)

// errStoreFault is a non-CAS store error, so the driver's retry loops return
// it at once. The wrappers make the faulted write not land; a real NATS timeout
// may have landed (the both-parents shape, which the sweep repairs).
var errStoreFault = errors.New("store: write not applied")

// childrenFaultStore fails PutChildren for one parent: the first skip calls pass,
// the next fails calls return err. before runs once, ahead of the first call that
// is not skipped, so a test can interleave work between a read and its write.
type childrenFaultStore struct {
	MetadataStore
	parentID string
	before   func()
	skip     int
	fails    int
	err      error

	mu    sync.Mutex
	once  sync.Once
	calls int
}

func (c *childrenFaultStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	if parentID != c.parentID {
		return c.MetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	}
	c.mu.Lock()
	c.calls++
	call := c.calls
	c.mu.Unlock()
	if call <= c.skip {
		return c.MetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
	}
	if c.before != nil {
		c.once.Do(c.before)
	}
	if call-c.skip <= c.fails {
		return c.err
	}
	return c.MetadataStore.PutChildren(spaceID, parentID, children, expectedRev)
}

// nodeFaultStore fails the Nth PutNode of one node (Move's revert is the 2nd).
type nodeFaultStore struct {
	MetadataStore
	nodeID     string
	failOnCall int
	err        error

	mu    sync.Mutex
	calls int
}

func (n *nodeFaultStore) PutNode(e *NodeEntry, expectedRev uint64) error {
	if e.ID != n.nodeID {
		return n.MetadataStore.PutNode(e, expectedRev)
	}
	n.mu.Lock()
	n.calls++
	call := n.calls
	n.mu.Unlock()
	if call == n.failOnCall {
		return n.err
	}
	return n.MetadataStore.PutNode(e, expectedRev)
}

type moveFixture struct {
	oldRef  *provider.Reference
	newRef  *provider.Reference
	blobKey string
}

// seedTwoDirsWithFile lays out root/{old-dir/file.txt, new-dir} with the file's blob present.
func seedTwoDirsWithFile(t *testing.T, s MetadataStore, blob *mockBlobStore) moveFixture {
	t.Helper()
	seedSpaceOnStore(t, s, mvSpace, mvRoot)
	for _, dir := range []string{mvOldDir, mvNewDir} {
		if err := s.PutNode(&NodeEntry{ID: dir, SpaceID: mvSpace, ParentID: mvRoot, Name: dir, Type: NodeTypeDir, Owner: "test-user-id", MimeType: "httpd/unix-directory"}, 0); err != nil {
			t.Fatalf("PutNode %s: %v", dir, err)
		}
		if err := s.PutChildren(mvSpace, dir, ChildMap{}, 0); err != nil {
			t.Fatalf("PutChildren %s: %v", dir, err)
		}
	}
	rootChildren, rev, err := s.GetChildren(mvSpace, mvRoot)
	if err != nil {
		t.Fatalf("GetChildren root: %v", err)
	}
	rootChildren[mvOldDir] = mvOldDir
	rootChildren[mvNewDir] = mvNewDir
	if err := s.PutChildren(mvSpace, mvRoot, rootChildren, rev); err != nil {
		t.Fatalf("PutChildren root: %v", err)
	}
	if err := s.PutNode(&NodeEntry{ID: mvVictim, SpaceID: mvSpace, ParentID: mvOldDir, Name: "file.txt", Type: NodeTypeFile, BlobID: mvBlob, BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}, 0); err != nil {
		t.Fatalf("PutNode victim: %v", err)
	}
	oldChildren, rev, err := s.GetChildren(mvSpace, mvOldDir)
	if err != nil {
		t.Fatalf("GetChildren old-dir: %v", err)
	}
	oldChildren["file.txt"] = mvVictim
	if err := s.PutChildren(mvSpace, mvOldDir, oldChildren, rev); err != nil {
		t.Fatalf("PutChildren old-dir: %v", err)
	}
	blobKey := BlobKey(mvSpace, mvBlob)
	blob.mu.Lock()
	blob.blobs[blobKey] = []byte("content to move")
	blob.mu.Unlock()
	return moveFixture{
		oldRef:  &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvVictim}},
		newRef:  &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvNewDir}, Path: "./file.txt"},
		blobKey: blobKey,
	}
}

// listings returns every parent/name under which nodeID is listed in the given parents' maps.
func listings(t *testing.T, s MetadataStore, parents []string, nodeID string) []string {
	t.Helper()
	var out []string
	for _, p := range parents {
		children, _, err := s.GetChildren(mvSpace, p)
		if err != nil {
			t.Fatalf("GetChildren %s: %v", p, err)
		}
		for name, id := range children {
			if id == nodeID {
				out = append(out, p+"/"+name)
			}
		}
	}
	sort.Strings(out)
	return out
}

// linkedAtLeader reports whether the node's own ParentID lists it under its own Name at the stream leader.
func linkedAtLeader(t *testing.T, s MetadataStore, node *NodeEntry) bool {
	t.Helper()
	id, found, err := s.ConfirmChildAuthoritative(node.SpaceID, node.ParentID, node.Name)
	if err != nil {
		t.Fatalf("ConfirmChildAuthoritative: %v", err)
	}
	return found && id == node.ID
}

// runMoveSweep runs one full GC sweep on the raw store and fails the test if the
// sweep did not run (a lease not acquired would make every verdict vacuous).
func runMoveSweep(t *testing.T, s MetadataStore, blob *mockBlobStore) GCResult {
	t.Helper()
	log := zerolog.Nop()
	res := newBlobGC(s, blob, gcOpts(false), &log).Run(context.Background())
	if res.Duration == 0 {
		t.Fatalf("the sweep did not run (gc-sweep lease not acquired)")
	}
	return res
}

func captureLog(d *kvfsDriver) *bytes.Buffer {
	buf := &bytes.Buffer{}
	lg := zerolog.New(buf)
	d.log = &lg
	return buf
}

// The link write fails and the revert fails too: the node points at new-dir
// while only old-dir lists it. The next sweep must keep the file listed.
func TestMove_LinkAndRevertFail_SweepKeepsTheNodeReachable(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	d := testDriverWithStore(t, faulty, blob)
	logBuf := captureLog(d)

	err := d.Move(testContext(), fx.oldRef, fx.newRef)
	if err == nil {
		t.Fatal("Move reported success although the link write failed")
	}
	if !strings.Contains(logBuf.String(), "Move: failed to revert node metadata") {
		t.Errorf("the failed revert was not logged with the detector text; log: %s", logBuf.String())
	}
	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("GetNode after Move: %v", gerr)
	}
	before := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if node.ParentID != mvNewDir || len(before) != 1 || before[0] != mvOldDir+"/file.txt" {
		t.Fatalf("fixture did not reach the half-moved state: ParentID=%q listings=%v", node.ParentID, before)
	}

	res := runMoveSweep(t, s, blob)

	node, _, gerr = s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("the node itself vanished in the sweep: %v", gerr)
	}
	after := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if len(after) == 0 {
		t.Fatalf("FILE LEFT THE TREE: the sweep removed the node's only listing (children_reconciled=%d); node ParentID=%q linked at leader=%v: unreachable, blob kept=%v",
			res.ChildrenReconciled, node.ParentID, linkedAtLeader(t, s, node), hasBlob(blob, fx.blobKey))
	}
}

// A sweep runs after Move wrote the node's new parent and before the link
// landed; the link then fails and the revert succeeds. The file must stay listed.
func TestMove_SweepBetweenNodeWriteAndLink_NodeStaysReachable(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	var sweep GCResult
	faulty := &childrenFaultStore{
		MetadataStore: s,
		parentID:      mvNewDir,
		before:        func() { sweep = runMoveSweep(t, s, blob) },
		fails:         1,
		err:           errStoreFault,
	}
	d := testDriverWithStore(t, faulty, blob)
	logBuf := captureLog(d)

	err := d.Move(testContext(), fx.oldRef, fx.newRef)
	if err == nil {
		t.Fatal("Move reported success although the link write failed")
	}
	if sweep.Duration == 0 {
		t.Fatal("the sweep hook never ran: the link write was not reached")
	}
	if strings.Contains(logBuf.String(), "Move: failed to revert") {
		t.Fatalf("fixture: the revert was meant to succeed; log: %s", logBuf.String())
	}
	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("GetNode after Move: %v", gerr)
	}
	if node.ParentID != mvOldDir || node.Name != "file.txt" {
		t.Fatalf("fixture: the revert did not restore the old parent and name: ParentID=%q Name=%q", node.ParentID, node.Name)
	}
	after := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if len(after) == 0 {
		t.Fatalf("FILE LEFT THE TREE: the sweep between the node write and the link removed the old listing (children_reconciled=%d); the link then failed and the revert pointed the node back at %q, which no longer lists it; linked at leader=%v, blob kept=%v",
			sweep.ChildrenReconciled, node.ParentID, linkedAtLeader(t, s, node), hasBlob(blob, fx.blobKey))
	}
}

// Control pin: the link landed and only the old-name removal failed, so both
// parents list the node. The sweep drops the old entry and the node stays
// linked under its new parent. This is the crash point the mock test already
// covers, on the real store.
func TestMove_CrashAfterLink_BothParents_SweepRepairs_RealStore(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	faulty := &childrenFaultStore{MetadataStore: s, parentID: mvOldDir, fails: 1, err: errStoreFault}
	d := testDriverWithStore(t, faulty, blob)
	logBuf := captureLog(d)

	if err := d.Move(testContext(), fx.oldRef, fx.newRef); err != nil {
		t.Fatalf("Move: %v (a failed old-name removal is logged, not returned)", err)
	}
	if !strings.Contains(logBuf.String(), "Move: failed to remove from old parent") {
		t.Errorf("the failed old-name removal was not logged with the detector text; log: %s", logBuf.String())
	}
	before := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if len(before) != 2 {
		t.Fatalf("fixture did not reach the both-parents state: listings=%v", before)
	}

	res := runMoveSweep(t, s, blob)

	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("GetNode after the sweep: %v", gerr)
	}
	after := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if res.ChildrenReconciled != 1 || len(after) != 1 || after[0] != mvNewDir+"/file.txt" || !linkedAtLeader(t, s, node) {
		t.Fatalf("the both-parents residue was not repaired: children_reconciled=%d listings=%v ParentID=%q", res.ChildrenReconciled, after, node.ParentID)
	}
	if !hasBlob(blob, fx.blobKey) {
		t.Fatal("the sweep deleted the blob of a linked, live node")
	}
}

// A same-parent rename whose old-name removal fails lists the node twice under
// one parent. After the sweep exactly one name must map to the node.
func TestMove_RenameUnlinkFails_SweepRepairsTheDuplicateName(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	renameRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvOldDir}, Path: "./renamed.txt"}
	// The 1st PutChildren on old-dir adds the new name; the 2nd removes the old one and fails.
	faulty := &childrenFaultStore{MetadataStore: s, parentID: mvOldDir, skip: 1, fails: 1, err: errStoreFault}
	d := testDriverWithStore(t, faulty, blob)
	logBuf := captureLog(d)

	if err := d.Move(testContext(), fx.oldRef, renameRef); err != nil {
		t.Fatalf("Move: %v (a failed old-name removal is logged, not returned)", err)
	}
	if !strings.Contains(logBuf.String(), "Move: failed to remove from old parent") {
		t.Errorf("the failed old-name removal was not logged with the detector text; log: %s", logBuf.String())
	}
	before := listings(t, s, []string{mvOldDir}, mvVictim)
	if len(before) != 2 {
		t.Fatalf("fixture did not reach the duplicate-name state: listings=%v", before)
	}

	res := runMoveSweep(t, s, blob)

	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("GetNode after the sweep: %v", gerr)
	}
	after := listings(t, s, []string{mvOldDir}, mvVictim)
	if len(after) != 1 || after[0] != mvOldDir+"/"+node.Name {
		t.Fatalf("DUPLICATE OR WRONG SURVIVOR: after a rename whose old-name removal failed the node must be listed exactly once under its parent and under its own name %q, got listings=%v (children_reconciled=%d); the old-parent log text promises a repair that never comes",
			node.Name, after, res.ChildrenReconciled)
	}
}

// seedLiveFileWithVersion links a file under root with its head blob and one
// version entry whose blob is present; it returns both blob keys.
func seedLiveFileWithVersion(t *testing.T, s MetadataStore, blob *mockBlobStore, nodeID, name string) (headKey, versionKey string) {
	t.Helper()
	headBlob, versionBlob := "blob-"+nodeID, "blob-"+nodeID+"-v1"
	if err := s.PutNode(&NodeEntry{ID: nodeID, SpaceID: mvSpace, ParentID: mvRoot, Name: name, Type: NodeTypeFile, BlobID: headBlob, BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}, 0); err != nil {
		t.Fatalf("PutNode %s: %v", nodeID, err)
	}
	children, rev, err := s.GetChildren(mvSpace, mvRoot)
	if err != nil {
		t.Fatalf("GetChildren root: %v", err)
	}
	children[name] = nodeID
	if err := s.PutChildren(mvSpace, mvRoot, children, rev); err != nil {
		t.Fatalf("PutChildren root: %v", err)
	}
	if err := s.PutVersion(&VersionEntry{Key: "v1", NodeID: nodeID, SpaceID: mvSpace, BlobID: versionBlob, BlobSize: 11, Size: 11}); err != nil {
		t.Fatalf("PutVersion %s: %v", nodeID, err)
	}
	headKey, versionKey = BlobKey(mvSpace, headBlob), BlobKey(mvSpace, versionBlob)
	blob.mu.Lock()
	blob.blobs[headKey] = []byte("current content")
	blob.blobs[versionKey] = []byte("old content")
	blob.mu.Unlock()
	return headKey, versionKey
}

// purgeTrashed deletes the file and purges it through the named path.
func purgeTrashed(t *testing.T, d *kvfsDriver, s MetadataStore, mode, nodeID string) {
	t.Helper()
	spaceRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: mvRoot}}
	if err := d.Delete(testContext(), &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: mvSpace, OpaqueId: nodeID}}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	trash, err := s.ListTrash(mvSpace)
	if err != nil || len(trash) != 1 {
		t.Fatalf("ListTrash after Delete: %d entries, err=%v", len(trash), err)
	}
	switch mode {
	case "PurgeRecycleItem":
		err = d.PurgeRecycleItem(testContext(), spaceRef, trash[0].Key, "")
	case "EmptyRecycle":
		err = d.EmptyRecycle(testContext(), spaceRef)
	default:
		t.Fatalf("unknown purge mode %q", mode)
	}
	if err != nil {
		t.Fatalf("%s: %v", mode, err)
	}
}

// Purging a file with versions must leave no version entries behind, and the
// version blob must not outlive the next sweep.
func TestPurgeRecycleItem_FileWithVersions_LeavesNoVersionEntries(t *testing.T) {
	for _, mode := range []string{"PurgeRecycleItem", "EmptyRecycle"} {
		t.Run(mode, func(t *testing.T) {
			s := newTestKVStore(t)
			blob := newMockBlobStore()
			seedSpaceOnStore(t, s, mvSpace, mvRoot)
			headKey, versionKey := seedLiveFileWithVersion(t, s, blob, "f1", "a.txt")
			d := testDriverWithStore(t, s, blob)

			purgeTrashed(t, d, s, mode, "f1")

			if hasBlob(blob, headKey) {
				t.Fatalf("fixture: %s did not delete the head blob", mode)
			}
			versions, err := s.ListVersions(mvSpace, "f1")
			if err != nil {
				t.Fatalf("ListVersions: %v", err)
			}
			if len(versions) != 0 {
				t.Errorf("VERSION LEAK: %d version entry(ies) of the purged file remain after %s", len(versions), mode)
			}
			res := runMoveSweep(t, s, blob)
			if hasBlob(blob, versionKey) {
				t.Errorf("VERSION BLOB LEAK: the purged file's version blob survived the sweep after %s (blobs deleted=%d; the leaked entries still reference it)", mode, res.BlobsDeleted)
			}
		})
	}
}

// Control pin: purging one file leaves a live sibling's version entry and blob
// untouched through the next sweep. A version cleanup that reaps by space
// instead of by node would fail here.
func TestPurgeRecycleItem_LiveSiblingKeepsItsVersions(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	seedSpaceOnStore(t, s, mvSpace, mvRoot)
	seedLiveFileWithVersion(t, s, blob, "f1", "a.txt")
	siblingHead, siblingVersion := seedLiveFileWithVersion(t, s, blob, "f2", "b.txt")
	d := testDriverWithStore(t, s, blob)

	purgeTrashed(t, d, s, "PurgeRecycleItem", "f1")
	runMoveSweep(t, s, blob)

	versions, err := s.ListVersions(mvSpace, "f2")
	if err != nil {
		t.Fatalf("ListVersions f2: %v", err)
	}
	if len(versions) != 1 || !hasBlob(blob, siblingVersion) || !hasBlob(blob, siblingHead) {
		t.Fatalf("the purge or the sweep touched the live sibling: versions=%d version blob=%v head blob=%v", len(versions), hasBlob(blob, siblingVersion), hasBlob(blob, siblingHead))
	}
	node, _, gerr := s.GetNode(mvSpace, "f2")
	if gerr != nil || !linkedAtLeader(t, s, node) {
		t.Fatalf("the live sibling is no longer linked: err=%v", gerr)
	}
}

// After the link and the revert both failed, the client's retry of the same
// Move must complete it: the node ends up linked under the new parent and, once
// a sweep has dropped the old name, listed there only. Today the retry sees
// ParentID and Name already equal to the target and returns success without
// writing anything.
func TestMove_RetryAfterLinkAndRevertFail_CompletesTheMove(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	faulty := &nodeFaultStore{
		MetadataStore: &childrenFaultStore{MetadataStore: s, parentID: mvNewDir, fails: 1, err: errStoreFault},
		nodeID:        mvVictim,
		failOnCall:    2,
		err:           errStoreFault,
	}
	if err := testDriverWithStore(t, faulty, blob).Move(testContext(), fx.oldRef, fx.newRef); err == nil {
		t.Fatal("fixture: the first Move was meant to fail at the link")
	}
	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil || node.ParentID != mvNewDir {
		t.Fatalf("fixture did not reach the half-moved state: err=%v node=%+v", gerr, node)
	}

	// The retry runs over a healthy store.
	if err := testDriverWithStore(t, s, blob).Move(testContext(), fx.oldRef, fx.newRef); err != nil {
		t.Fatalf("retried Move: %v", err)
	}

	node, _, gerr = s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("GetNode after the retry: %v", gerr)
	}
	if !linkedAtLeader(t, s, node) {
		t.Fatalf("RETRY IS A NO-OP: the retried Move reported success but left the node unlisted under its ParentID=%q (listings %v); the next sweep removes the remaining listing",
			node.ParentID, listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim))
	}
	// The old name is a listing the retry cannot know about: the sweep drops it.
	res := runMoveSweep(t, s, blob)
	after := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if len(after) != 1 || after[0] != mvNewDir+"/file.txt" {
		t.Fatalf("after the retry and a sweep the node must be listed once, under the new parent: listings=%v children_reconciled=%d", after, res.ChildrenReconciled)
	}
}

// seedOccupant links another file node under parent with the given name.
func seedOccupant(t *testing.T, s MetadataStore, nodeID, parent, name string) {
	t.Helper()
	if err := s.PutNode(&NodeEntry{ID: nodeID, SpaceID: mvSpace, ParentID: parent, Name: name, Type: NodeTypeFile, BlobID: "blob-" + nodeID, BlobSize: 3, Size: 3, Owner: "test-user-id", MimeType: "text/plain"}, 0); err != nil {
		t.Fatalf("PutNode %s: %v", nodeID, err)
	}
	children, rev, err := s.GetChildren(mvSpace, parent)
	if err != nil {
		t.Fatalf("GetChildren %s: %v", parent, err)
	}
	children[name] = nodeID
	if err := s.PutChildren(mvSpace, parent, children, rev); err != nil {
		t.Fatalf("PutChildren %s: %v", parent, err)
	}
}

// The destination name is already taken (a racing create), so the link is
// refused before any write; the revert then fails. No fault touched the link.
// The node points at new-dir while only old-dir lists it, and the next sweep
// must keep the file listed.
func TestMove_CollisionAndRevertFail_SweepKeepsTheNodeReachable(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	fx := seedTwoDirsWithFile(t, s, blob)
	seedOccupant(t, s, "occupant", mvNewDir, "file.txt")
	faulty := &nodeFaultStore{MetadataStore: s, nodeID: mvVictim, failOnCall: 2, err: errStoreFault}
	d := testDriverWithStore(t, faulty, blob)
	logBuf := captureLog(d)

	err := d.Move(testContext(), fx.oldRef, fx.newRef)
	if err == nil {
		t.Fatal("Move reported success although the destination name is taken")
	}
	if _, ok := err.(errtypes.IsAlreadyExists); !ok {
		t.Fatalf("fixture: the taken name should surface as AlreadyExists, got %T: %v", err, err)
	}
	if !strings.Contains(logBuf.String(), "Move: failed to revert node metadata") {
		t.Errorf("the failed revert was not logged with the detector text; log: %s", logBuf.String())
	}
	node, _, gerr := s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("GetNode after Move: %v", gerr)
	}
	before := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if node.ParentID != mvNewDir || len(before) != 1 || before[0] != mvOldDir+"/file.txt" {
		t.Fatalf("fixture did not reach the half-moved state: ParentID=%q listings=%v", node.ParentID, before)
	}

	res := runMoveSweep(t, s, blob)

	node, _, gerr = s.GetNode(mvSpace, mvVictim)
	if gerr != nil {
		t.Fatalf("the node itself vanished in the sweep: %v", gerr)
	}
	if occ := listings(t, s, []string{mvNewDir}, "occupant"); len(occ) != 1 {
		t.Errorf("the occupant lost its listing: %v", occ)
	}
	after := listings(t, s, []string{mvOldDir, mvNewDir}, mvVictim)
	if len(after) == 0 {
		t.Fatalf("FILE LEFT THE TREE: after a refused link and a failed revert, the sweep removed the node's only listing (children_reconciled=%d); node ParentID=%q linked at leader=%v: unreachable, blob kept=%v",
			res.ChildrenReconciled, node.ParentID, linkedAtLeader(t, s, node), hasBlob(blob, fx.blobKey))
	}
}
