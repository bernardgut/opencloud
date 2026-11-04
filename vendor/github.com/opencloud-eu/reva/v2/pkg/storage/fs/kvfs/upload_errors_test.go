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
	"strings"
	"testing"

	tusd "github.com/tus/tusd/v2/pkg/handler"
)

// staleRootProbe serves an empty children map for the next n reads, like a lagging replica or
// a concurrent create racing the commit: the commit takes the create path, its intent collides
// with the incumbent and the commit reroutes to the overwrite path.
func staleRootProbe(store *mockMetadataStore, n int) *staleChildrenStore {
	return &staleChildrenStore{mockMetadataStore: store, staleLeft: n, staleMap: ChildMap{}, staleRev: 1}
}

// stagedTUSUpload initiates a 5-byte TUS upload of ./name and stages its whole body.
func stagedTUSUpload(t *testing.T, d *kvfsDriver, name string) (tusd.Upload, string) {
	t.Helper()
	ctx := testContext()
	res, err := d.InitiateUpload(ctx, pathRef("./"+name), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	up, err := d.GetUpload(ctx, res["tus"])
	if err != nil {
		t.Fatalf("GetUpload: %v", err)
	}
	if _, err := up.WriteChunk(ctx, 0, strings.NewReader("fresh")); err != nil {
		t.Fatalf("WriteChunk: %v", err)
	}
	return up, res["tus"]
}

// addMockFolder puts a folder named name under parentID, as a concurrent MKCOL would.
func addMockFolder(store *mockMetadataStore, spaceID, parentID, nodeID, name string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.nodes[spaceID+"."+nodeID] = &NodeEntry{
		ID: nodeID, SpaceID: spaceID, ParentID: parentID, Name: name, Type: NodeTypeDir,
		ETag: nodeID + "-etag", MTime: 500, Owner: "test-user-id", MimeType: "httpd/unix-directory",
	}
	store.nodeRevs[spaceID+"."+nodeID] = 1
	store.children[spaceID+"."+parentID][name] = nodeID
	store.children[spaceID+"."+nodeID] = ChildMap{}
	store.childRevs[spaceID+"."+nodeID] = 1
}

// assertTUSRefusal checks err is the tusd error of the given status; tusd answers 500 for
// any other error type.
func assertTUSRefusal(t *testing.T, err error, status int) {
	t.Helper()
	var te tusd.Error
	if !stderrors.As(err, &te) || te.HTTPResponse.StatusCode != status {
		t.Errorf("FinishUpload = %v (%T), want a %d tusd error", err, err, status)
	}
}

// assertSessionDiscarded checks the session row and its staged bytes are gone.
func assertSessionDiscarded(t *testing.T, d *kvfsDriver, store *mockMetadataStore, id string) {
	t.Helper()
	if _, err := store.GetUpload(id); err != ErrNotFound {
		t.Errorf("the session survived a terminal refusal (err %v)", err)
	}
	if rc, err := d.uploadCache.Reader(id); err == nil {
		rc.Close()
		t.Error("the staged bytes survived a terminal refusal")
	}
}

// assertOnlyNodes checks the mock holds no node besides the given ids: the create path's
// provisional node must not survive a refused reroute.
func assertOnlyNodes(t *testing.T, store *mockMetadataStore, ids ...string) {
	t.Helper()
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	all, _ := store.ListAllNodes()
	for _, n := range all {
		if !want[n.ID] {
			t.Errorf("stray node %q (name %q)", n.ID, n.Name)
		}
	}
}

// A TUS commit onto a locked incumbent answers 423 and discards the session on the reroute path
// as it does on the probe path.
func TestFinishUpload_RerouteKeepsLockedClass(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	up, id := stagedTUSUpload(t, d, "file.txt")
	lockFile(store, "lock-123")
	// The quota read and the probe both miss file.txt.
	d.store = staleRootProbe(store, 2)

	err := up.FinishUpload(testContext())
	assertTUSRefusal(t, err, 423)
	assertSessionDiscarded(t, d, store, id)
	if got := string(blob.blobs[BlobKey("s1", store.nodes["s1.f1"].BlobID)]); got != "original" {
		t.Errorf("head = %q, want original", got)
	}
	assertOnlyNodes(t, store, "root", "f1", "sub")
}

// A file commit whose name a folder holds keeps PreconditionFailed through the reroute: the
// simple data handler switches on the error's type, and a wrapped refusal answers 500, not 412.
func TestCommitFileNode_RerouteKeepsPreconditionClass(t *testing.T) {
	d, store, _, _ := emptySaveFixture(t)
	d.store = staleRootProbe(store, 1)
	p := commitStaleParams()
	p.Name = "sub"

	_, err := d.commitFileNode(testContext(), p)
	if !isPreconditionFailed(err) {
		t.Errorf("commitFileNode onto a folder name = %v (%T), want PreconditionFailed", err, err)
	}
	if children, _, _ := store.GetChildren("s1", "root"); children["sub"] != "sub" {
		t.Errorf("children[sub] = %q, want the folder", children["sub"])
	}
	assertOnlyNodes(t, store, "root", "f1", "sub")
}

// An If-Match mismatch keeps Aborted through the reroute, so the simple PUT answers 412.
func TestCommitFileNode_RerouteKeepsIfMatchAbortedClass(t *testing.T) {
	d, store, _, _ := emptySaveFixture(t)
	d.store = staleRootProbe(store, 1)
	p := commitStaleParams()
	p.Name = "file.txt"
	p.IfMatchEtag = "stale-etag"

	_, err := d.commitFileNode(testContext(), p)
	if !isAborted(err) {
		t.Errorf("commitFileNode with a stale If-Match = %v (%T), want Aborted", err, err)
	}
	if node, _, _ := store.GetNode("s1", "f1"); node.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the incumbent's old-blob", node.BlobID)
	}
	assertOnlyNodes(t, store, "root", "f1", "sub")
}

// A TUS commit whose target became a folder after initiation answers 412 and discards the
// session, on the probe path and on the reroute path.
func TestFinishUpload_FolderTargetAnswers412(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("staleProbe=%v", stale), func(t *testing.T) {
			d, store, _, _ := emptySaveFixture(t)
			up, id := stagedTUSUpload(t, d, "newdoc")
			addMockFolder(store, "s1", "root", "newdoc-id", "newdoc")
			if stale {
				d.store = staleRootProbe(store, 2)
			}

			err := up.FinishUpload(testContext())
			assertTUSRefusal(t, err, 412)
			assertSessionDiscarded(t, d, store, id)
			if children, _, _ := store.GetChildren("s1", "root"); children["newdoc"] != "newdoc-id" {
				t.Errorf("children[newdoc] = %q, want the folder", children["newdoc"])
			}
			assertOnlyNodes(t, store, "root", "f1", "sub", "newdoc-id")
		})
	}
}
