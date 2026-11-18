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

// A simple PUT onto a locked incumbent, through the real data handler and
// the driver: the answer is 423 and the head stays as it was.

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/opencloud-eu/reva/v2/pkg/rhttp/datatx/manager/simple"
)

func TestSimplePUT_LockedIncumbent_Answers423AndKeepsTheHead(t *testing.T) {
	d, store, blob, _ := emptySaveFixture(t)
	res, err := d.InitiateUpload(testContext(), pathRef("./file.txt"), 5, map[string]string{})
	if err != nil {
		t.Fatalf("InitiateUpload: %v", err)
	}
	lockFile(store, "lock-123")
	log := zerolog.Nop()
	m, err := simple.New(map[string]interface{}{}, nil, &log)
	if err != nil {
		t.Fatalf("simple.New: %v", err)
	}
	h, err := m.Handler(d)
	if err != nil {
		t.Fatalf("Handler: %v", err)
	}
	req := httptest.NewRequest(http.MethodPut, transportSimpleID(t, res["simple"]), strings.NewReader("fresh"))
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req.WithContext(testContext()))

	if rec.Code != http.StatusLocked {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusLocked)
	}
	if got := string(blob.blobs[BlobKey("s1", store.nodes["s1.f1"].BlobID)]); got != "original" {
		t.Errorf("head = %q, want original", got)
	}
}
