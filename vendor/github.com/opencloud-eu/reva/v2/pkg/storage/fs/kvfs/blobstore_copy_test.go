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

// The S3 copy against a fake endpoint: the request names the destination
// under the instance prefix and the source in the copy header; a missing
// source is ErrNotFound, any other refusal stays an error.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// copyStub records every PUT carrying a copy source and answers it with one
// fixed status and body; every other request succeeds.
type copyStub struct {
	status int
	body   string

	mu      sync.Mutex
	paths   []string
	sources []string
}

func (s *copyStub) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if src := r.Header.Get("X-Amz-Copy-Source"); r.Method == http.MethodPut && src != "" {
			s.mu.Lock()
			s.paths = append(s.paths, r.URL.Path)
			s.sources = append(s.sources, src)
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(s.status)
			_, _ = io.WriteString(w, s.body)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

const copyResultBody = `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag></CopyObjectResult>`

func newCopyStubStore(t *testing.T, st *copyStub) *S3Blobstore {
	t.Helper()
	srv := httptest.NewServer(st.handler())
	t.Cleanup(srv.Close)
	bs, err := NewS3Blobstore(srv.URL, "test", "bucket", "ak", "sk", "t", nil)
	if err != nil {
		t.Fatalf("NewS3Blobstore: %v", err)
	}
	return bs
}

func TestS3Copy_NamesTheDestinationAndTheSourceUnderThePrefix(t *testing.T) {
	st := &copyStub{status: http.StatusOK, body: copyResultBody}
	bs := newCopyStubStore(t, st)

	if err := bs.Copy(context.Background(), "s1/src", "s1/dst"); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.paths) != 1 || st.paths[0] != "/bucket/t/s1/dst" {
		t.Errorf("copy request paths = %v, want [/bucket/t/s1/dst]", st.paths)
	}
	if len(st.sources) != 1 || !strings.HasSuffix(st.sources[0], "bucket/t/s1/src") {
		t.Errorf("copy sources = %v, want the source under the prefix", st.sources)
	}
}

func TestS3Copy_MissingSourceIsNotFound(t *testing.T) {
	st := &copyStub{status: http.StatusNotFound, body: s3ErrorBody("NoSuchKey")}
	bs := newCopyStubStore(t, st)

	err := bs.Copy(context.Background(), "s1/src", "s1/dst")

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Copy of a missing source = %v, want ErrNotFound", err)
	}
}

func TestS3Copy_OtherRefusalsStayErrors(t *testing.T) {
	st := &copyStub{status: http.StatusForbidden, body: s3ErrorBody("AccessDenied")}
	bs := newCopyStubStore(t, st)

	err := bs.Copy(context.Background(), "s1/src", "s1/dst")

	if err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("Copy refused with AccessDenied = %v, want an error that is not ErrNotFound", err)
	}
}

// statStub answers HEAD with one status and size; every other request succeeds.
type statStub struct {
	status int
	size   int
}

func (s *statStub) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			if s.status == http.StatusOK {
				w.Header().Set("Content-Length", strconv.Itoa(s.size))
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
			}
			w.WriteHeader(s.status)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func TestS3Stat_ReportsTheSize(t *testing.T) {
	srv := httptest.NewServer((&statStub{status: http.StatusOK, size: 5}).handler())
	t.Cleanup(srv.Close)
	bs, err := NewS3Blobstore(srv.URL, "test", "bucket", "ak", "sk", "t", nil)
	if err != nil {
		t.Fatalf("NewS3Blobstore: %v", err)
	}

	size, err := bs.Stat(context.Background(), "s1/blob")

	if err != nil || size != 5 {
		t.Fatalf("Stat = %d, %v; want 5, nil", size, err)
	}
}

func TestS3Stat_MissingBlobIsNotFound(t *testing.T) {
	srv := httptest.NewServer((&statStub{status: http.StatusNotFound}).handler())
	t.Cleanup(srv.Close)
	bs, err := NewS3Blobstore(srv.URL, "test", "bucket", "ak", "sk", "t", nil)
	if err != nil {
		t.Fatalf("NewS3Blobstore: %v", err)
	}

	_, err = bs.Stat(context.Background(), "s1/blob")

	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Stat of a missing blob = %v, want ErrNotFound", err)
	}
}
