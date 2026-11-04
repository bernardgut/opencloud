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

// The multipart abort status matrix against a stub S3 endpoint: an upload
// already gone (NoSuchUpload) is the aborted state and converges; every other
// refusal stays an error so the reaper retries it or gives up on its bound.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// abortStub answers every multipart abort (DELETE with an uploadId query)
// with one fixed status and body and counts the attempts; every other
// request succeeds.
type abortStub struct {
	status  int
	body    string
	deletes atomic.Int32
}

func (s *abortStub) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Query().Has("uploadId") {
			s.deletes.Add(1)
			if s.body != "" {
				w.Header().Set("Content-Type", "application/xml")
			}
			w.WriteHeader(s.status)
			_, _ = io.WriteString(w, s.body)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// s3ErrorBody is the smallest S3 error document minio-go decodes to the code.
func s3ErrorBody(code string) string {
	return `<?xml version="1.0" encoding="UTF-8"?><Error><Code>` + code +
		`</Code><Message>m</Message><Key>t/s1/b1</Key><BucketName>bucket</BucketName><Resource>/bucket/t/s1/b1</Resource><RequestId>r</RequestId><HostId>h</HostId></Error>`
}

// newAbortStubStore serves st over httptest and returns a blobstore aimed at it.
func newAbortStubStore(t *testing.T, st *abortStub) *S3Blobstore {
	t.Helper()
	srv := httptest.NewServer(st.handler())
	t.Cleanup(srv.Close)
	bs, err := NewS3Blobstore(srv.URL, "test", "bucket", "ak", "sk", "t", nil)
	if err != nil {
		t.Fatalf("NewS3Blobstore: %v", err)
	}
	return bs
}

// abortStatusCases is the abort answer matrix shared with the reaper tests:
// only a clean 204 and NoSuchUpload count as aborted.
var abortStatusCases = []struct {
	name    string
	status  int
	body    string
	aborted bool
}{
	{"204 aborted", http.StatusNoContent, "", true},
	{"404 NoSuchUpload", http.StatusNotFound, s3ErrorBody("NoSuchUpload"), true},
	{"403 AccessDenied", http.StatusForbidden, s3ErrorBody("AccessDenied"), false},
	{"404 NoSuchBucket", http.StatusNotFound, s3ErrorBody("NoSuchBucket"), false},
	{"404 empty body", http.StatusNotFound, "", false},
}

func TestAbortMultipartUpload_StatusMatrix(t *testing.T) {
	for _, tc := range abortStatusCases {
		t.Run(tc.name, func(t *testing.T) {
			st := &abortStub{status: tc.status, body: tc.body}
			bs := newAbortStubStore(t, st)
			err := bs.AbortMultipartUpload(context.Background(), "s1/b1", "mp-1")
			t.Logf("%s: err=%v after %d DELETE attempts", tc.name, err, st.deletes.Load())
			if st.deletes.Load() == 0 {
				t.Fatal("the stub saw no abort request")
			}
			if tc.aborted && err != nil {
				t.Fatalf("want the abort to converge, got %v", err)
			}
			if !tc.aborted && err == nil {
				t.Fatal("want an error, got nil: the reaper would drop the session over live parts")
			}
		})
	}
}
