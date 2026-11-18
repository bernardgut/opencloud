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

// The restore's trash-delete seam leaves the half-done shape once; the retry
// completes and counts the size once.

import (
	"errors"
	"testing"
)

func TestRestore_TrashDeleteSeam_FailsOnceThenCompletes(t *testing.T) {
	s := newMockMetadataStore()
	blob := newMockBlobStore()
	ref, blobKey := trashedFileOnStore(t, s, blob)
	d := testDriverWithStore(t, s, blob)
	fired := false
	d.trashDeleteFailHook = func() error {
		if fired {
			return nil
		}
		fired = true
		return errors.New("injected trash delete failure")
	}

	first := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
	linked, live, listed, kept := fileState(s, blob, "t1", blobKey)
	root := rootSizeOn(t, s)
	t.Logf("seam fired: err=%v linked=%v live=%v listed=%v blob=%v root=%d", first, linked, live, listed, kept, root)
	if first == nil || !linked || !live || !listed || !kept || root != 15 {
		t.Fatalf("the seam did not leave the half-done shape")
	}

	second := d.RestoreRecycleItem(testContext(), ref, "t1", "", nil)
	linked, live, listed, kept = fileState(s, blob, "t1", blobKey)
	root = rootSizeOn(t, s)
	if second != nil || !linked || !live || listed || !kept || root != 15 {
		t.Errorf("retry: err=%v linked=%v live=%v listed=%v blob=%v root=%d, want a complete restore with the size counted once", second, linked, live, listed, kept, root)
	}
}
