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

// The purge paths claim the trash entry and confirm the node at the leader
// before destroying anything: a restore or delete left half done (node
// linked, entry listed) keeps its blob and subtree through the next purge or
// empty-recycle, and a half done restore's retry counts its size once. Every
// test here runs on the real store (embedded NATS).

package kvfs

import (
	"context"
	"errors"
	"sync"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
)

// --- fault seams (all usable over *KVStore) ---

// transportFailDeleteTrash fails the first DeleteTrash with a transport-class
// error, above the store.
type transportFailDeleteTrash struct {
	MetadataStore
	mu    sync.Mutex
	fired bool
}

func (s *transportFailDeleteTrash) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	s.mu.Lock()
	fired := s.fired
	s.fired = true
	s.mu.Unlock()
	if !fired {
		return errors.New("nats: timeout")
	}
	return s.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// failingKV fails the next deleteFails Delete and updateFails Update calls of
// one bucket with err, below the store: the wrapped error the store returns is
// the non-CAS branch every caller takes on a NATS transport failure.
type failingKV struct {
	nats.KeyValue
	mu          sync.Mutex
	deleteFails int
	updateFails int
	err         error
}

func (f *failingKV) Delete(key string, opts ...nats.DeleteOpt) error {
	f.mu.Lock()
	if f.deleteFails > 0 {
		f.deleteFails--
		f.mu.Unlock()
		return f.err
	}
	f.mu.Unlock()
	return f.KeyValue.Delete(key, opts...)
}

func (f *failingKV) Update(key string, value []byte, last uint64) (uint64, error) {
	f.mu.Lock()
	if f.updateFails > 0 {
		f.updateFails--
		f.mu.Unlock()
		return 0, f.err
	}
	f.mu.Unlock()
	return f.KeyValue.Update(key, value, last)
}

// haltAtDeleteTrashStore parks the first DeleteTrash until released and then
// fails it without deleting: the shape of a process that dies right after the
// link, as seen by everything else running against the same store.
type haltAtDeleteTrashStore struct {
	MetadataStore
	mu      sync.Mutex
	fired   bool
	reached chan struct{}
	release chan struct{}
}

func (s *haltAtDeleteTrashStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	s.mu.Lock()
	first := !s.fired
	s.fired = true
	s.mu.Unlock()
	if first {
		close(s.reached)
		<-s.release
		return errors.New("nats: timeout")
	}
	return s.MetadataStore.DeleteTrash(spaceID, key, expectedRev)
}

// trashHookStore runs hook once, right after the first successful PutTrash:
// the window in which Delete has written its intent record but not yet
// unlinked the node.
type trashHookStore struct {
	MetadataStore
	once sync.Once
	hook func(*TrashEntry)
}

func (s *trashHookStore) PutTrash(t *TrashEntry) error {
	if err := s.MetadataStore.PutTrash(t); err != nil {
		return err
	}
	s.once.Do(func() { s.hook(t) })
	return nil
}

// --- fixtures ---

func spaceRefS1() *provider.Reference {
	return &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "root"}}
}

func nodeRefS1(nodeID string) *provider.Reference {
	return &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: nodeID}}
}

func putBlob(blob *mockBlobStore, key, content string) {
	blob.mu.Lock()
	blob.blobs[key] = []byte(content)
	blob.mu.Unlock()
}

func linkChild(t *testing.T, s MetadataStore, spaceID, parentID, name, childID string) {
	t.Helper()
	children, rev, err := s.GetChildren(spaceID, parentID)
	if err != nil {
		t.Fatalf("GetChildren %s: %v", parentID, err)
	}
	children[name] = childID
	if err := s.PutChildren(spaceID, parentID, children, rev); err != nil {
		t.Fatalf("PutChildren %s: %v", parentID, err)
	}
}

func setNodeSize(t *testing.T, s MetadataStore, spaceID, nodeID string, size int64) {
	t.Helper()
	n, rev, err := s.GetNode(spaceID, nodeID)
	if err != nil {
		t.Fatalf("GetNode %s: %v", nodeID, err)
	}
	n.Size = size
	if err := s.PutNode(n, rev); err != nil {
		t.Fatalf("PutNode %s: %v", nodeID, err)
	}
}

// liveFileOnStore links file f1 (15 bytes, blob present) under root, root
// sized accordingly: the starting point of the Delete hazards.
func liveFileOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore) (spaceRef *provider.Reference, blobKey string) {
	t.Helper()
	seedSpaceOnStore(t, s, "s1", "root")
	node := NodeEntry{ID: "f1", SpaceID: "s1", ParentID: "root", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-f1", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&node, 0); err != nil {
		t.Fatalf("PutNode f1: %v", err)
	}
	linkChild(t, s, "s1", "root", "a.txt", "f1")
	setNodeSize(t, s, "s1", "root", 15)
	blobKey = BlobKey("s1", "blob-f1")
	putBlob(blob, blobKey, "live content!!!")
	return spaceRefS1(), blobKey
}

// folderSubtreeOnStore writes folder F with child a.txt (fa, 15 bytes, blob
// present) and F sized 15; the caller links or trashes F.
func folderSubtreeOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore, trashed bool) (blobKey string) {
	t.Helper()
	folder := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory", Trashed: trashed}
	if err := s.PutNode(&folder, 0); err != nil {
		t.Fatalf("PutNode F: %v", err)
	}
	if err := s.PutChildren("s1", "F", ChildMap{"a.txt": "fa"}, 0); err != nil {
		t.Fatalf("PutChildren F: %v", err)
	}
	child := NodeEntry{ID: "fa", SpaceID: "s1", ParentID: "F", Name: "a.txt", Type: NodeTypeFile, BlobID: "blob-fa", BlobSize: 15, Size: 15, Owner: "test-user-id", MimeType: "text/plain"}
	if err := s.PutNode(&child, 0); err != nil {
		t.Fatalf("PutNode fa: %v", err)
	}
	blobKey = BlobKey("s1", "blob-fa")
	putBlob(blob, blobKey, "folder content!")
	return blobKey
}

// trashedFolderOnStore leaves folder F the way Delete does: unlinked from
// root, marked, its subtree alive in KV, one trash entry tF. Root size 0.
func trashedFolderOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore) (spaceRef *provider.Reference, blobKey string) {
	t.Helper()
	seedSpaceOnStore(t, s, "s1", "root")
	blobKey = folderSubtreeOnStore(t, s, blob, true)
	snapshot := NodeEntry{ID: "F", SpaceID: "s1", ParentID: "root", Name: "F", Type: NodeTypeDir, Size: 15, Owner: "test-user-id", MimeType: "httpd/unix-directory"}
	if err := s.PutTrash(&TrashEntry{Key: "tF", NodeID: "F", SpaceID: "s1", OriginalPath: "/F", Node: snapshot}); err != nil {
		t.Fatalf("PutTrash tF: %v", err)
	}
	return spaceRefS1(), blobKey
}

// liveFolderOnStore links folder F (child fa with its blob) under root, root
// sized 15.
func liveFolderOnStore(t *testing.T, s MetadataStore, blob *mockBlobStore) (spaceRef *provider.Reference, blobKey string) {
	t.Helper()
	seedSpaceOnStore(t, s, "s1", "root")
	blobKey = folderSubtreeOnStore(t, s, blob, false)
	linkChild(t, s, "s1", "root", "F", "F")
	setNodeSize(t, s, "s1", "root", 15)
	return spaceRefS1(), blobKey
}

// --- state probes ---

// fileState reports whether f1 is linked under root as a.txt, live in the
// nodes bucket, listed in the trash under key, and whether its blob exists.
func fileState(s MetadataStore, blob *mockBlobStore, key, blobKey string) (linked, live, listed, kept bool) {
	children, _, _ := s.GetChildren("s1", "root")
	_, _, nerr := s.GetNode("s1", "f1")
	_, _, terr := s.GetTrash("s1", key)
	return children["a.txt"] == "f1", nerr == nil, terr == nil, hasBlob(blob, blobKey)
}

// folderState reports whether F is linked under root, live, still has its
// children map and its child node, and whether the child's blob exists.
func folderState(s MetadataStore, blob *mockBlobStore, blobKey string) (linked, live, childrenKept, childLive, blobKept bool) {
	children, _, _ := s.GetChildren("s1", "root")
	_, _, nerr := s.GetNode("s1", "F")
	_, rev, _ := s.GetChildren("s1", "F")
	_, _, cerr := s.GetNode("s1", "fa")
	return children["F"] == "F", nerr == nil, rev > 0, cerr == nil, hasBlob(blob, blobKey)
}

func runPurge(d *kvfsDriver, ref *provider.Reference, mode, key string) error {
	if mode == "EmptyRecycle" {
		return d.EmptyRecycle(testContext(), ref)
	}
	return d.PurgeRecycleItem(testContext(), ref, key, "")
}

func runSweep(t *testing.T, s MetadataStore, blob *mockBlobStore) GCResult {
	t.Helper()
	log := zerolog.Nop()
	return newBlobGC(s, blob, gcOpts(false), &log).Run(context.Background())
}

// --- control pin ---

// A cleanly trashed file (entry listed, node gone, name free) loses its blob
// to a purge or an empty: destruction itself must keep working.
func TestPurge_CleanlyTrashedFile_DeletesBlob_RealStore(t *testing.T) {
	for _, mode := range []string{"PurgeRecycleItem", "EmptyRecycle"} {
		t.Run(mode, func(t *testing.T) {
			s := newTestKVStore(t)
			blob := newMockBlobStore()
			ref, blobKey := trashedFileOnStore(t, s, blob)
			if err := runPurge(testDriverWithStore(t, s, blob), ref, mode, "t1"); err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
			linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
			t.Logf("after %s: linked=%v live=%v trashEntryListed=%v blob=%v", mode, linked, live, listed, kept)
			if kept {
				t.Errorf("%s left the purged file's blob in place", mode)
			}
			if listed {
				t.Errorf("%s left the trash entry listed", mode)
			}
		})
	}
}

// --- a half done file restore, then a purge or an empty ---

// A restore whose final trash delete fails (above or below the store) or
// whose process dies after the link leaves the file linked and live with its
// entry still listed. A purge or an empty must not destroy that file's blob.
func TestPurgeAfterHalfDoneRestore_File_KeepsLinkedBlob(t *testing.T) {
	type fault struct {
		name string
		arm  func(s *KVStore) (restoreStore MetadataStore, halt *haltAtDeleteTrashStore)
	}
	faults := []fault{
		{"transport-error-above-the-store", func(s *KVStore) (MetadataStore, *haltAtDeleteTrashStore) {
			return &transportFailDeleteTrash{MetadataStore: s}, nil
		}},
		{"transport-error-in-the-trash-bucket", func(s *KVStore) (MetadataStore, *haltAtDeleteTrashStore) {
			s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}
			return s, nil
		}},
		{"process-death-after-the-link", func(s *KVStore) (MetadataStore, *haltAtDeleteTrashStore) {
			h := &haltAtDeleteTrashStore{MetadataStore: s, reached: make(chan struct{}), release: make(chan struct{})}
			return h, h
		}},
	}
	for _, f := range faults {
		for _, mode := range []string{"PurgeRecycleItem", "EmptyRecycle"} {
			t.Run(f.name+"/"+mode, func(t *testing.T) {
				s := newTestKVStore(t)
				blob := newMockBlobStore()
				ref, blobKey := trashedFileOnStore(t, s, blob)
				restoreStore, halt := f.arm(s)
				restorer := testDriverWithStore(t, restoreStore, blob)

				var rerr error
				var wg sync.WaitGroup
				var releaseOnce sync.Once
				if halt != nil {
					wg.Add(1)
					go func() {
						defer wg.Done()
						rerr = restorer.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
					}()
					t.Cleanup(func() { releaseOnce.Do(func() { close(halt.release) }); wg.Wait() })
					<-halt.reached
				} else {
					rerr = restorer.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
				}

				linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
				if halt != nil {
					t.Logf("after the half done restore (process parked in DeleteTrash): linked=%v live=%v trashEntryListed=%v blob=%v", linked, live, listed, kept)
				} else {
					t.Logf("after the half done restore: restoreErr=%v linked=%v live=%v trashEntryListed=%v blob=%v", rerr, linked, live, listed, kept)
				}
				if !(linked && live && listed && kept) {
					t.Fatalf("fixture did not reach the half done state")
				}

				perr := runPurge(testDriverWithStore(t, s, blob), ref, mode, "t1")
				linked, live, listed, kept = fileState(s, blob, "t1", blobKey)
				t.Logf("after %s: err=%v linked=%v live=%v trashEntryListed=%v blob=%v", mode, perr, linked, live, listed, kept)
				if linked && (!live || !kept) {
					t.Errorf("CONTENT LOSS: a linked, live file lost its blob to %s after a half done restore", mode)
				}

				if halt != nil {
					releaseOnce.Do(func() { close(halt.release) })
					wg.Wait()
					t.Logf("parked restore returned: err=%v", rerr)
				}
			})
		}
	}
}

// --- a half done folder restore, then a purge ---

// A folder restore whose final trash delete fails leaves the folder linked,
// unmarked and live with its entry still listed. A purge must not destroy
// that folder's node, children map, child nodes or child blobs.
func TestPurgeAfterHalfDoneRestore_Folder_KeepsLinkedSubtree(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}

	rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "tF", "", nil)
	linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	fNode, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	t.Logf("after the half done restore: restoreErr=%v linked=%v live=%v marked=%v trashEntryListed=%v childrenMap=%v childNode=%v childBlob=%v",
		rerr, linked, live, fNode != nil && fNode.Trashed, terr == nil, childrenKept, childLive, blobKept)
	if !(rerr != nil && linked && live && terr == nil && childrenKept && childLive && blobKept) {
		t.Fatalf("fixture did not reach the half done state")
	}

	perr := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, "tF", "")
	linked, live, childrenKept, childLive, blobKept = folderState(s, blob, blobKey)
	t.Logf("after PurgeRecycleItem: err=%v linked=%v live=%v childrenMap=%v childNode=%v childBlob=%v", perr, linked, live, childrenKept, childLive, blobKept)
	if !linked {
		t.Fatalf("the purge unlinked the folder from root; the paths under test never touch root's map")
	}
	if !live {
		t.Errorf("CONTENT LOSS: the linked folder's node is gone")
	}
	if !childrenKept {
		t.Errorf("CONTENT LOSS: the linked folder's children map is gone")
	}
	if !childLive {
		t.Errorf("CONTENT LOSS: the linked folder's child node is gone")
	}
	if !blobKept {
		t.Errorf("CONTENT LOSS: the linked folder's child lost its blob")
	}
}

// PIN: a folder restore retried after its trash delete failed re-reads the
// live node and completes, adding the size exactly once.
func TestFolderRestore_RetryAfterHalfDone_Completes(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	ref, blobKey := trashedFolderOnStore(t, s, blob)
	s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}
	d := testDriverWithStore(t, s, blob)

	first := d.RestoreRecycleItem(testContext(), ref, "tF", "", nil)
	if first == nil {
		t.Fatalf("the first restore completed although its trash delete was armed to fail")
	}
	retry := d.RestoreRecycleItem(testContext(), ref, "tF", "", nil)
	linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	fNode, _, _ := s.GetNode("s1", "F")
	_, _, terr := s.GetTrash("s1", "tF")
	root, _, _ := s.GetNode("s1", "root")
	t.Logf("after the retry: firstErr=%v retryErr=%v linked=%v live=%v marked=%v trashEntryListed=%v childrenMap=%v childNode=%v childBlob=%v root.Size=%d",
		first, retry, linked, live, fNode != nil && fNode.Trashed, terr == nil, childrenKept, childLive, blobKept, root.Size)
	if retry != nil {
		t.Fatalf("retry: %v", retry)
	}
	if terr != ErrNotFound {
		t.Errorf("trash entry after the completed retry: err=%v, want gone", terr)
	}
	if !(linked && live && childrenKept && childLive && blobKept) || fNode.Trashed {
		t.Errorf("the restored folder is not fully live and linked")
	}
	if root.Size != 15 {
		t.Errorf("root.Size = %d, want 15 (the folder's size added exactly once)", root.Size)
	}
}

// --- the size of a half done restore ---

// A file restore that fails after the link has linked a 15 byte file under
// root; root's size must count it, both right away and after the sweep has
// dropped the stale entry.
func TestHalfDoneRestore_RootSizeCountsTheRestoredFile(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}

	rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, "t1", "", nil)
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	root, _, _ := s.GetNode("s1", "root")
	t.Logf("after the half done restore: restoreErr=%v linked=%v live=%v trashEntryListed=%v blob=%v root.Size=%d", rerr, linked, live, listed, kept, root.Size)
	if !(rerr != nil && linked && live && listed && kept) {
		t.Fatalf("fixture did not reach the half done state")
	}
	if root.Size != 15 {
		t.Errorf("SIZE DRIFT: root.Size = %d right after the half done restore, want 15 (the linked file's size)", root.Size)
	}

	// The entry's deletion time (zero) is older than the sweep cutoff, so the
	// sweep sees the node live and reachable and drops the stale entry.
	res := runSweep(t, s, blob)
	linked, live, listed, kept = fileState(s, blob, "t1", blobKey)
	root, _, _ = s.GetNode("s1", "root")
	t.Logf("after the sweep: trashReconciled=%d errors=%d linked=%v live=%v trashEntryListed=%v blob=%v root.Size=%d", res.TrashReconciled, res.Errors, linked, live, listed, kept, root.Size)
	if res.TrashReconciled != 1 || listed {
		t.Errorf("the sweep did not drop the stale entry (reconciled=%d listed=%v)", res.TrashReconciled, listed)
	}
	if !(linked && live && kept) {
		t.Errorf("the sweep changed the restored file (linked=%v live=%v blob=%v)", linked, live, kept)
	}
	if root.Size != 15 {
		t.Errorf("SIZE DRIFT: root.Size = %d after the sweep's repair, want 15", root.Size)
	}
}

// --- a half done delete, then a purge ---

// Delete writes the trash entry before it unlinks the node. When the unlink
// fails with a transport error the file stays linked and live while its entry
// is listed. A purge must not destroy that file's blob.
func TestPurgeAfterHalfDoneDelete_KeepsLinkedBlob(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	ref, blobKey := liveFileOnStore(t, s, blob)
	s.children = &failingKV{KeyValue: s.children, updateFails: 1, err: errors.New("nats: timeout")}

	derr := testDriverWithStore(t, s, blob).Delete(testContext(), nodeRefS1("f1"))
	entries, lerr := s.ListTrash("s1")
	if lerr != nil {
		t.Fatalf("ListTrash: %v", lerr)
	}
	key := ""
	if len(entries) == 1 {
		key = entries[0].Key
	}
	linked, live, listed, kept := fileState(s, blob, key, blobKey)
	t.Logf("after the half done delete: deleteErr=%v trashEntries=%d linked=%v live=%v trashEntryListed=%v blob=%v", derr, len(entries), linked, live, listed, kept)
	if !(derr != nil && len(entries) == 1 && linked && live && listed && kept) {
		t.Fatalf("fixture did not reach the half done state")
	}

	perr := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, key, "")
	linked, live, listed, kept = fileState(s, blob, key, blobKey)
	t.Logf("after PurgeRecycleItem: err=%v linked=%v live=%v trashEntryListed=%v blob=%v", perr, linked, live, listed, kept)
	if linked && (!live || !kept) {
		t.Errorf("CONTENT LOSS: a linked, live file lost its blob to PurgeRecycleItem after a half done delete")
	}
}

// --- deleting again after a half done restore or delete ---

// A Delete writes its trash entry under the node id, so deleting a file again
// after a half done restore or delete leaves one entry for the node; a legacy
// random key would make a pair sharing one node id and one blob. The sweep
// keeps an entry for the gone node. Purging one entry and then restoring any
// other must not produce a linked, live file without its blob.
func TestDeleteAgainAfterHalfDone_SharedBlobSurvivesPurgeOfTheOtherEntry(t *testing.T) {
	t.Run("after-a-half-done-delete", func(t *testing.T) {
		s := newTestKVStore(t)
		blob := newMockBlobStore()
		ref, blobKey := liveFileOnStore(t, s, blob)
		s.children = &failingKV{KeyValue: s.children, updateFails: 1, err: errors.New("nats: timeout")}
		d := testDriverWithStore(t, s, blob)
		first := d.Delete(testContext(), nodeRefS1("f1"))
		second := d.Delete(testContext(), nodeRefS1("f1"))
		assertSharedBlobSurvives(t, s, blob, ref, blobKey, first, second)
	})
	t.Run("after-a-half-done-restore", func(t *testing.T) {
		s := newTestKVStore(t)
		blob := newMockBlobStore()
		ref, blobKey := trashedFileOnStore(t, s, blob)
		s.trash = &failingKV{KeyValue: s.trash, deleteFails: 1, err: errors.New("nats: timeout")}
		d := testDriverWithStore(t, s, blob)
		first := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
		second := d.Delete(testContext(), nodeRefS1("f1"))
		assertSharedBlobSurvives(t, s, blob, ref, blobKey, first, second)
	})
}

func assertSharedBlobSurvives(t *testing.T, s *KVStore, blob *mockBlobStore, ref *provider.Reference, blobKey string, firstErr, secondErr error) {
	t.Helper()
	entries, err := s.ListTrash("s1")
	if err != nil {
		t.Fatalf("ListTrash: %v", err)
	}
	sharing := 0
	for _, e := range entries {
		if e.NodeID == "f1" && e.Node.BlobID == "blob-f1" {
			sharing++
		}
	}
	_, _, nerr := s.GetNode("s1", "f1")
	t.Logf("after deleting again: firstErr=%v secondErr=%v trashEntries=%d sharingNodeAndBlob=%d nodeLive=%v blob=%v",
		firstErr, secondErr, len(entries), sharing, nerr == nil, hasBlob(blob, blobKey))
	if !(firstErr != nil && secondErr == nil && sharing >= 1 && nerr != nil) {
		t.Fatalf("fixture did not reach a trashed node with at least one entry")
	}
	if sharing == 1 {
		t.Logf("deleting again left a single entry for the node: nothing is shared")
	}

	// Backdate the entries past the sweep cutoff so the sweep judges them by
	// the node's state, not by their age.
	for _, e := range entries {
		aged := *e
		aged.DeletionTime = 0
		if err := s.PutTrash(&aged); err != nil {
			t.Fatalf("PutTrash: %v", err)
		}
	}
	res := runSweep(t, s, blob)
	entries, err = s.ListTrash("s1")
	if err != nil {
		t.Fatalf("ListTrash: %v", err)
	}
	t.Logf("after the sweep: trashReconciled=%d errors=%d trashEntries=%d blob=%v", res.TrashReconciled, res.Errors, len(entries), hasBlob(blob, blobKey))
	if len(entries) == 0 {
		t.Fatalf("ORPHANED: the sweep removed every entry of a node that is gone; its blob is unreferenced")
	}

	// Purge the first listed entry, then try to restore every other one: a
	// restore that succeeds must bring back a file with its blob. With a
	// single entry left (a dedupe landed) that purge must be a clean one:
	// blob gone, nothing listed.
	purgeKey := entries[0].Key
	perr := testDriverWithStore(t, s, blob).PurgeRecycleItem(testContext(), ref, purgeKey, "")
	t.Logf("purge of one entry: err=%v blob=%v", perr, hasBlob(blob, blobKey))
	if len(entries) == 1 {
		left, err := s.ListTrash("s1")
		if err != nil {
			t.Fatalf("ListTrash: %v", err)
		}
		t.Logf("single entry purged: err=%v blob=%v trashEntries=%d", perr, hasBlob(blob, blobKey), len(left))
		if perr != nil || hasBlob(blob, blobKey) || len(left) != 0 {
			t.Errorf("the purge of the only entry did not complete cleanly (err=%v blob=%v trashEntries=%d)", perr, hasBlob(blob, blobKey), len(left))
		}
		return
	}
	for _, e := range entries[1:] {
		rerr := testDriverWithStore(t, s, blob).RestoreRecycleItem(testContext(), ref, e.Key, "", nil)
		linked, live, listed, kept := fileState(s, blob, e.Key, blobKey)
		t.Logf("restore of the other entry: err=%v linked=%v live=%v trashEntryListed=%v blob=%v", rerr, linked, live, listed, kept)
		if rerr == nil && linked && (!live || !kept) {
			t.Errorf("CONTENT LOSS: the restore of the other entry linked a live file whose blob the purge destroyed")
		}
	}
}

// --- a purge during a paused delete (pin for the young-entry rule) ---

// Delete has written its intent record but not yet unlinked the folder when a
// purge claims the entry. Without a liveness guard the purge destroys the
// subtree and Delete then completes, so the end state equals a delete followed
// by a purge, which is not a defect by itself. The test pins the rule a
// purge-side liveness predicate needs: a live, linked node behind a young
// entry keeps its subtree, and the folder stays linked (purge aborted, entry
// re-armed) or listed. Dropping the young entry instead would orphan the
// subtree the moment Delete unlinks it; the ORPHANED check below catches that.
func TestPurgeDuringPausedDelete_KeepsLinkedSubtree(t *testing.T) {
	s := newTestKVStore(t)
	blob := newMockBlobStore()
	ref, blobKey := liveFolderOnStore(t, s, blob)
	purger := testDriverWithStore(t, s, blob)

	var purgeErr error
	purged := false
	hooked := &trashHookStore{MetadataStore: s, hook: func(e *TrashEntry) {
		purged = true
		linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
		t.Logf("at the purge's claim (inside Delete's trash write): linked=%v live=%v childrenMap=%v childNode=%v childBlob=%v", linked, live, childrenKept, childLive, blobKept)
		purgeErr = purger.PurgeRecycleItem(testContext(), ref, e.Key, "")
	}}
	derr := testDriverWithStore(t, hooked, blob).Delete(testContext(), fRef())

	linked, live, childrenKept, childLive, blobKept := folderState(s, blob, blobKey)
	entries, lerr := s.ListTrash("s1")
	if lerr != nil {
		t.Fatalf("ListTrash: %v", lerr)
	}
	t.Logf("delete: err=%v; purge inside its trash write: ran=%v err=%v; after: linked=%v live=%v childrenMap=%v childNode=%v childBlob=%v trashEntries=%d",
		derr, purged, purgeErr, linked, live, childrenKept, childLive, blobKept, len(entries))
	if !purged {
		t.Fatalf("the purge hook never ran")
	}
	if !blobKept {
		t.Errorf("CONTENT LOSS: the purge destroyed the blob of a child whose folder was live and linked when it claimed the entry")
	}
	if !live || !childrenKept || !childLive {
		t.Errorf("CONTENT LOSS: the live folder's subtree is gone (node=%v childrenMap=%v childNode=%v)", live, childrenKept, childLive)
	}
	if live && !linked && len(entries) == 0 {
		t.Errorf("ORPHANED: the folder's node survives but is neither linked under root nor listed in the trash")
	}
}
