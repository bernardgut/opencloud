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

// The move seams leave the half-moved shape once (node naming the target,
// listed only under the old parent); the retry over the same driver completes
// the move.

import (
	"errors"
	"strings"
	"testing"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
)

func TestMove_InjectedLinkAndRevertFailure_LeavesTheHalfMovedState(t *testing.T) {
	store := newMockMetadataStore()
	setupTwoFolders(store)
	d := testDriver(t, store, newMockBlobStore())
	linkFired, revertFired := false, false
	d.moveLinkFailHook = func() error {
		if linkFired {
			return nil
		}
		linkFired = true
		return errors.New("injected link failure")
	}
	d.moveRevertFailHook = func() error {
		if revertFired {
			return nil
		}
		revertFired = true
		return errors.New("injected revert failure")
	}
	logs := captureDriverLog(t, d)
	ctx := testContextWithUser("test-user-id", nil)
	oldRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "f1"}}
	newRef := &provider.Reference{ResourceId: &provider.ResourceId{SpaceId: "s1", OpaqueId: "db"}, Path: "./file.txt"}

	err := d.Move(ctx, oldRef, newRef)
	node, _, _ := store.GetNode("s1", "f1")
	da, _, _ := store.GetChildren("s1", "da")
	db, _, _ := store.GetChildren("s1", "db")
	t.Logf("first move: err=%v parent=%q da=%v db=%v", err, node.ParentID, da, db)
	if err == nil || !strings.Contains(logs.String(), "Move: failed to revert node metadata") {
		t.Fatalf("the seams did not fail the link and the revert: err=%v log=%s", err, logs.String())
	}
	if node.ParentID != "db" || da["file.txt"] != "f1" || db["file.txt"] != "" {
		t.Fatalf("not the half-moved shape: parent=%q da=%v db=%v", node.ParentID, da, db)
	}

	if err := d.Move(ctx, oldRef, newRef); err != nil {
		t.Fatalf("retried move: %v", err)
	}
	node, _, _ = store.GetNode("s1", "f1")
	db, _, _ = store.GetChildren("s1", "db")
	if node.ParentID != "db" || db["file.txt"] != "f1" {
		t.Fatalf("the retry did not complete the move: parent=%q db=%v", node.ParentID, db)
	}
}
