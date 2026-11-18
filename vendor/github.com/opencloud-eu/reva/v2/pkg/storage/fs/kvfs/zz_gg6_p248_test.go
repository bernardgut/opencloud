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

// The TUS data store behind the real tusd handler over httptest, routed as the dataprovider
// routes the TUS manager: a failed commit must never leave a session the client's resume probe
// reads as complete; a kept session re-commits from its staged bytes; the cache appends blindly.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	tusd "github.com/tus/tusd/v2/pkg/handler"
)

// faultBlobStore fails Upload with uploadErr; every other call reaches the wrapped store.
type faultBlobStore struct {
	BlobStore
	uploadErr error
}

func (f *faultBlobStore) Upload(ctx context.Context, key string, reader io.Reader, size int64) error {
	if f.uploadErr != nil {
		return f.uploadErr
	}
	return f.BlobStore.Upload(ctx, key, reader, size)
}

// tusRig is a kvfs driver behind the real tusd handler, served over httptest. The protocol
// prefix is stripped before the handler sees the path, as the dataprovider shifts it off, so
// tusd reads the bare session id; HEAD goes to HeadFile and PATCH to PatchFile as in reva's
// TUS data manager.
type tusRig struct {
	t     *testing.T
	d     *kvfsDriver
	store *mockMetadataStore
	blob  *mockBlobStore
	srv   *httptest.Server
}

func newTUSRig(t *testing.T) *tusRig {
	t.Helper()
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	d := testDriver(t, store, blob)
	// Three attempts keep the CAS class under a second; the default bound backs off up to 1 s per attempt.
	d.opts.MaxCASRetries = 3
	setupSpaceEmpty(store, "s1", "root")

	composer := tusd.NewStoreComposer()
	d.UseIn(composer)
	h, err := tusd.NewUnroutedHandler(tusd.Config{StoreComposer: composer, BasePath: "/data/"})
	if err != nil {
		t.Fatalf("NewUnroutedHandler: %v", err)
	}
	route := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			h.HeadFile(w, r)
		case http.MethodPatch:
			h.PatchFile(w, r)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	srv := httptest.NewServer(http.StripPrefix("/data", h.Middleware(route)))
	t.Cleanup(srv.Close)
	return &tusRig{t: t, d: d, store: store, blob: blob, srv: srv}
}

// initiate opens a TUS session for ./name of size bytes under the space root, as the CS3
// InitiateUpload does, and returns the session id and the blob key the commit will use.
func (r *tusRig) initiate(name string, size int64) (string, string) {
	r.t.Helper()
	res, err := r.d.InitiateUpload(testContext(), pathRef("./"+name), size, map[string]string{})
	if err != nil {
		r.t.Fatalf("InitiateUpload: %v", err)
	}
	id := res["tus"]
	if id == "" {
		r.t.Fatalf("InitiateUpload offered no tus session: %v", res)
	}
	sess, err := r.store.GetUpload(id)
	if err != nil {
		r.t.Fatalf("GetUpload after initiate: %v", err)
	}
	return id, BlobKey(sess.SpaceID, sess.BlobID)
}

// request sends one TUS request for the session and returns the status and the Upload-Offset
// answered. HEAD carries no Tus-Resumable header, as the desktop client's resume probe does
// not; tusd skips the version check for HEAD.
func (r *tusRig) request(method, id string, offset int64, body []byte) (int, string) {
	r.t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, r.srv.URL+"/data/"+id, reader)
	if err != nil {
		r.t.Fatalf("NewRequest: %v", err)
	}
	if method == http.MethodPatch {
		req.Header.Set("Tus-Resumable", "1.0.0")
		req.Header.Set("Content-Type", "application/offset+octet-stream")
		req.Header.Set("Upload-Offset", strconv.FormatInt(offset, 10))
	}
	resp, err := r.srv.Client().Do(req)
	if err != nil {
		r.t.Fatalf("%s: %v", method, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, resp.Header.Get("Upload-Offset")
}

func (r *tusRig) head(id string) (int, string) {
	return r.request(http.MethodHead, id, 0, nil)
}

// patch sends body at offset; a nil body is sent as an empty PATCH with Content-Length 0.
func (r *tusRig) patch(id string, offset int64, body []byte) (int, string) {
	if body == nil {
		body = []byte{}
	}
	return r.request(http.MethodPatch, id, offset, body)
}

func (r *tusRig) linked(name string) (string, bool) {
	children, _, _ := r.store.GetChildren("s1", "root")
	id, ok := children[name]
	return id, ok && id != ""
}

func (r *tusRig) sessionKept(id string) bool {
	_, err := r.store.GetUpload(id)
	return err == nil
}

func (r *tusRig) staged(id string) int64 {
	n, _ := r.d.uploadCache.Size(id)
	return n
}

// nodeCount is the number of node entries in the store; the space root is one of them.
func (r *tusRig) nodeCount() int {
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	return len(r.store.nodes)
}

func (r *tusRig) rollbacks() int {
	r.blob.mu.Lock()
	defer r.blob.mu.Unlock()
	return len(r.blob.deleteCalled)
}

// blobBytes returns the stored blob under key, or nil when no blob is stored.
func (r *tusRig) blobBytes(key string) []byte {
	r.blob.mu.Lock()
	defer r.blob.mu.Unlock()
	b, ok := r.blob.blobs[key]
	if !ok {
		return nil
	}
	return append([]byte(nil), b...)
}

// An upload whose commit fails on the data path must never be told it is complete. After the
// failed commit, the client's resume probe (HEAD) may not answer 200 with the offset at the
// size while no node holds the content, and a PATCH at the size may not answer 204 without
// the content linked. One subtest per failure class that reaches the commit today: the blob
// upload, CAS exhaustion of the children intent, quota and a store fault.
func TestTUSHandler_FailedCommit_SessionNeverLooksComplete(t *testing.T) {
	const body = "fresh"
	exhausted := map[string]string{"operation": "upload"}
	classes := []struct {
		name          string
		inject        func(r *tusRig)
		wantStatus    int     // the completing PATCH's answer for the class
		wantExhausted float64 // CAS loops that gave up during the commit
		wantBlobLeft  bool    // the stored blob stays for the sweep: the write may have landed
	}{
		// The blob swap is published under the store lock the handler takes in GetUpload. The
		// mock fails at once; the production client retries and logs each round trip first.
		{"s3", func(r *tusRig) {
			r.store.mu.Lock()
			r.d.blob = &faultBlobStore{BlobStore: r.blob, uploadErr: errors.New("s3: slow down")}
			r.store.mu.Unlock()
		}, http.StatusInternalServerError, 0, false},
		// The children-intent loop is the exhaustion seat a live store reaches; node creation
		// retries only on a fresh-UUID collision.
		{"cas", func(r *tusRig) {
			r.store.mu.Lock()
			r.store.childCASFailsLeft = 3
			r.store.mu.Unlock()
		}, http.StatusInternalServerError, 1, false},
		// The space filled up between initiate, which checks the quota too, and the commit.
		{"quota", func(r *tusRig) {
			r.store.mu.Lock()
			r.store.spaces["s1"].Quota = 1
			r.store.nodes["s1.root"].Size = 1
			r.store.mu.Unlock()
		}, http.StatusInsufficientStorage, 0, false},
		{"store", func(r *tusRig) {
			r.store.mu.Lock()
			r.store.putNodeErr = errors.New("nats: timeout")
			r.store.mu.Unlock()
		}, http.StatusInternalServerError, 0, true},
	}
	for _, c := range classes {
		t.Run(c.name, func(t *testing.T) {
			r := newTUSRig(t)
			id, blobKey := r.initiate("big.txt", int64(len(body)))
			// The fault lands between initiate and the completing PATCH, as a concurrent
			// writer, a quota change or an outage would.
			c.inject(r)
			before := getCounterValue(t, "kvfs_cas_exhausted_total", exhausted)

			finalStatus, finalOffset := r.patch(id, 0, []byte(body))
			nodeID, isLinked := r.linked("big.txt")
			if finalStatus == http.StatusNoContent {
				// A commit that landed despite the fault is a pass only with the content linked.
				node, _, err := r.store.GetNode("s1", nodeID)
				if !isLinked || err != nil || node.Size != int64(len(body)) || string(r.blobBytes(BlobKey("s1", node.BlobID))) != body {
					t.Fatalf("SILENT LOSS: the completing PATCH answered 204 while no node holds the content (linked %v)", isLinked)
				}
				return
			}
			if isLinked {
				t.Fatalf("fixture: the node is linked after the %s fault although the PATCH answered %d", c.name, finalStatus)
			}
			if finalStatus != c.wantStatus {
				t.Errorf("completing PATCH = %d, want %d", finalStatus, c.wantStatus)
			}
			if got := getCounterValue(t, "kvfs_cas_exhausted_total", exhausted) - before; got != c.wantExhausted {
				t.Errorf("CAS loops exhausted during the commit = %v, want %v", got, c.wantExhausted)
			}
			if left := r.blobBytes(blobKey); (left != nil) != c.wantBlobLeft {
				t.Errorf("blob left under the session's key after the failed commit: %v, want %v", left != nil, c.wantBlobLeft)
			}

			// What the client's next run does with its journaled upload URL.
			headStatus, headOffset := r.head(id)
			resumeStatus, resumeOffset := r.patch(id, int64(len(body)), nil)
			_, isLinked = r.linked("big.txt")
			t.Logf("state: completing PATCH %d (Upload-Offset %q); HEAD %d Upload-Offset %q; PATCH at the size %d Upload-Offset %q; node linked %v; session kept %v; staged %d; nodes %d; blob rollbacks %d",
				finalStatus, finalOffset, headStatus, headOffset, resumeStatus, resumeOffset, isLinked, r.sessionKept(id), r.staged(id), r.nodeCount(), r.rollbacks())

			// The client reads HEAD 200 with the offset at the size as finished and never sends
			// another PATCH; this is the condition it acts on.
			if headStatus == http.StatusOK && headOffset == strconv.Itoa(len(body)) && !isLinked {
				t.Errorf("SILENT LOSS: HEAD 200 with Upload-Offset %s tells the client the upload is complete while no node holds the content", headOffset)
			}
			// tusd answers a PATCH at the size without asking the store.
			if resumeStatus == http.StatusNoContent && !isLinked {
				t.Errorf("SILENT LOSS: the PATCH at the size answers 204 while no node holds the content")
			}
		})
	}
}

// Control pin: a committed upload answers 204 with the node linked and leaves no session
// behind, so the client's HEAD answers 404.
func TestTUSHandler_CommittedUpload_HeadAnswers404(t *testing.T) {
	r := newTUSRig(t)
	id, _ := r.initiate("big.txt", 5)

	status, offset := r.patch(id, 0, []byte("fresh"))
	if status != http.StatusNoContent || offset != "5" {
		t.Fatalf("completing PATCH = %d Upload-Offset %q, want 204 and 5", status, offset)
	}
	nodeID, ok := r.linked("big.txt")
	if !ok {
		t.Fatal("the node is not linked after a committed upload")
	}
	node, _, err := r.store.GetNode("s1", nodeID)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if got := r.blobBytes(BlobKey("s1", node.BlobID)); node.Size != 5 || string(got) != "fresh" {
		t.Errorf("committed node.Size %d, blob %q, want 5 and \"fresh\"", node.Size, got)
	}

	headStatus, headOffset := r.head(id)
	t.Logf("state: HEAD %d Upload-Offset %q; session kept %v; staged %d; node linked %v", headStatus, headOffset, r.sessionKept(id), r.staged(id), ok)
	if headStatus != http.StatusNotFound {
		t.Errorf("HEAD after the commit = %d, want 404", headStatus)
	}
	if r.sessionKept(id) || r.staged(id) != 0 {
		t.Error("the session or its staged bytes survived the commit")
	}
}

// A session discarded by a failed commit has nothing to re-commit: the handler answers 404 to the
// resume probe, the store answers not found, and a commit driven at the dead session from its id
// links no node and stores no blob.
func TestTUSHandler_DiscardedSession_HasNothingToReCommit(t *testing.T) {
	r := newTUSRig(t)
	id, blobKey := r.initiate("big.txt", 5)
	sess, err := r.store.GetUpload(id)
	if err != nil {
		t.Fatalf("GetUpload after initiate: %v", err)
	}
	r.store.mu.Lock()
	r.store.putNodeErr = errors.New("nats: timeout")
	r.store.mu.Unlock()

	if status, _ := r.patch(id, 0, []byte("fresh")); status == http.StatusNoContent {
		t.Fatal("fixture: the completing PATCH answered 204; the store fault did not fire")
	}
	r.store.mu.Lock()
	r.store.putNodeErr = nil
	r.store.mu.Unlock()
	nodesBefore := r.nodeCount()
	blobBefore := r.blobBytes(blobKey) != nil // the store fault leaves the blob for the sweep

	headStatus, _ := r.head(id)
	_, getErr := r.d.GetUpload(context.Background(), id)
	dead := &kvfsUpload{session: &UploadSession{ID: id, SpaceID: "s1", ParentID: "root", Filename: "big.txt", Size: 5, Offset: 5, BlobID: sess.BlobID, OwnerID: "test-user-id"}, driver: r.d}
	finishErr := dead.FinishUpload(context.Background())
	_, isLinked := r.linked("big.txt")
	t.Logf("state: HEAD %d; GetUpload err=%v; FinishUpload on the dead id err=%v; session kept %v; staged %d; node linked %v; nodes %d->%d; blob under the key %v",
		headStatus, getErr, finishErr, r.sessionKept(id), r.staged(id), isLinked, nodesBefore, r.nodeCount(), r.blobBytes(blobKey) != nil)
	if headStatus != http.StatusNotFound {
		t.Errorf("HEAD after the failed commit = %d, want 404", headStatus)
	}
	if !errors.Is(getErr, tusd.ErrNotFound) {
		t.Errorf("GetUpload after the failed commit = %v, want tusd.ErrNotFound", getErr)
	}
	if finishErr == nil || isLinked || r.nodeCount() != nodesBefore || (r.blobBytes(blobKey) != nil) != blobBefore {
		t.Errorf("a commit at the dead id landed something: err=%v linked=%v nodes %d->%d blob %v->%v", finishErr, isLinked, nodesBefore, r.nodeCount(), blobBefore, r.blobBytes(blobKey) != nil)
	}
}

// Control pin: a chunk re-sent below the staged offset is refused by tusd and never appended,
// and the staging cache itself appends whatever it is given regardless of the offset. Any
// resume design that reports an offset below the staged size must change the cache or
// WriteChunk first, or the re-sent bytes land twice.
func TestTUSHandler_PatchBelowStagedOffset_RefusedNotAppended(t *testing.T) {
	r := newTUSRig(t)
	id, _ := r.initiate("big.txt", 5)
	if status, _ := r.patch(id, 0, []byte("fre")); status != http.StatusNoContent {
		t.Fatalf("fixture: the first chunk answered %d", status)
	}

	status, offset := r.patch(id, 0, []byte("fre"))
	staged := r.staged(id)
	t.Logf("state: chunk re-sent at offset 0 over 3 staged bytes: PATCH %d Upload-Offset %q; staged %d", status, offset, staged)
	if status != http.StatusConflict || staged != 3 {
		t.Errorf("a chunk re-sent below the staged offset must be refused with 409 and never appended: got %d, staged %d", status, staged)
	}

	// The cache contract behind the refusal's importance: Append at a stale offset appends.
	if _, err := r.d.uploadCache.Append(id, 0, strings.NewReader("fre")); err != nil {
		t.Fatalf("uploadCache.Append: %v", err)
	}
	size, err := r.d.uploadCache.Size(id)
	if err != nil {
		t.Fatalf("uploadCache.Size: %v", err)
	}
	rc, err := r.d.uploadCache.Reader(id)
	if err != nil {
		t.Fatalf("uploadCache.Reader: %v", err)
	}
	all, _ := io.ReadAll(rc)
	rc.Close()
	t.Logf("state: direct Append at offset 0 over 3 staged bytes: staged size %d, body %q", size, all)
	if size != 6 || string(all) != "frefre" {
		t.Errorf("the staging cache is append-only regardless of the offset: got size %d, body %q, want 6 and \"frefre\"", size, all)
	}
}
