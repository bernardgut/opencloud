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

// Tests for the per-space upload listing against the real store: upload keys
// carry no space, so attribution decodes every entry, and an entry that does
// not decode must be counted and skipped rather than fail the listing.

import (
	"testing"
)

func TestListUploadsBySpace_SkipsUndecodable_RealStore(t *testing.T) {
	s := newTestKVStore(t)
	if err := s.PutUpload(&UploadSession{ID: "sess-s1", SpaceID: "s1"}); err != nil {
		t.Fatalf("PutUpload s1: %v", err)
	}
	if err := s.PutUpload(&UploadSession{ID: "sess-s2", SpaceID: "s2"}); err != nil {
		t.Fatalf("PutUpload s2: %v", err)
	}
	// A session whose stored bytes no longer unmarshal, under its own key.
	if _, err := s.uploads.Put("corrupt-sess", []byte{0x01}); err != nil {
		t.Fatalf("raw Put: %v", err)
	}

	labels := map[string]string{"bucket": "t-uploads"}
	before := getCounterValue(t, "kvfs_kv_uploads_undecodable_skipped_total", labels)

	got, undecodable, err := s.ListUploadsBySpace("s1")
	if err != nil {
		t.Fatalf("ListUploadsBySpace failed on a foreign undecodable entry: %v", err)
	}
	if len(got) != 1 || got[0].ID != "sess-s1" {
		t.Fatalf("ListUploadsBySpace(s1) = %+v, want only sess-s1", got)
	}
	if undecodable != 1 {
		t.Fatalf("undecodable = %d, want 1", undecodable)
	}
	if d := getCounterValue(t, "kvfs_kv_uploads_undecodable_skipped_total", labels) - before; d != 1 {
		t.Fatalf("undecodable-skipped counter delta = %v, want 1", d)
	}

	// The skipped entry stays in the bucket for the age-gated corrupt reaper.
	entries, err := s.ListAllUploadEntries()
	if err != nil {
		t.Fatalf("ListAllUploadEntries: %v", err)
	}
	corrupt := 0
	for _, e := range entries {
		if e.Key == "corrupt-sess" && e.Session == nil {
			corrupt++
		}
	}
	if corrupt != 1 {
		t.Fatalf("raw listing shows %d undecodable corrupt-sess entries, want 1", corrupt)
	}
}
