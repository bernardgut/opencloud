// Copyright 2018-2021 CERN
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
//
// In applying this license, CERN does not waive the privileges and immunities
// granted to it by virtue of its status as an Intergovernmental Organization
// or submit itself to any jurisdiction.

package simple

// The PUT handler's answer per refusal class of the storage's Upload: a
// lock is 423, the other classes keep their statuses.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/rs/zerolog"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/opencloud-eu/reva/v2/pkg/storage"
)

// refusingFS answers every upload with one error.
type refusingFS struct {
	storage.FS
	err error
}

func (f refusingFS) Upload(context.Context, storage.UploadRequest, storage.UploadFinishedFunc) (*provider.ResourceInfo, error) {
	return nil, f.err
}

func putStatus(t *testing.T, err error) int {
	t.Helper()
	log := zerolog.Nop()
	m, nerr := New(map[string]interface{}{}, nil, &log)
	if nerr != nil {
		t.Fatalf("New: %v", nerr)
	}
	h, herr := m.Handler(refusingFS{err: err})
	if herr != nil {
		t.Fatalf("Handler: %v", herr)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/upload-id", strings.NewReader("body")))
	return rec.Code
}

func TestPUT_LockedUploadAnswers423(t *testing.T) {
	if got := putStatus(t, errtypes.Locked("lock-1")); got != http.StatusLocked {
		t.Fatalf("status = %d, want %d", got, http.StatusLocked)
	}
}

func TestPUT_RefusalClassesKeepTheirStatuses(t *testing.T) {
	for _, c := range []struct {
		err  error
		want int
	}{
		{errtypes.NotFound("x"), http.StatusNotFound},
		{errtypes.PermissionDenied("x"), http.StatusForbidden},
		{errtypes.PreconditionFailed("x"), http.StatusPreconditionFailed},
		{errtypes.InsufficientStorage("x"), http.StatusInsufficientStorage},
		{errtypes.InternalError("x"), http.StatusInternalServerError},
	} {
		if got := putStatus(t, c.err); got != c.want {
			t.Errorf("%T: status = %d, want %d", c.err, got, c.want)
		}
	}
}
