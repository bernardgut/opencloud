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

// A restore whose final trash delete lost its revision is settled by the leader's view of the
// node, never by a blind step-back: the entry went to a duplicate restore, to a purge that found
// the item live and re-armed the entry, or to a purge that marked the record before destroying.

import (
	"context"
	"time"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/pkg/errors"
)

// lostRestore is the state of a restore whose entry delete lost its revision.
type lostRestore struct {
	spaceID, key, parentID, name, nodeID string
	size                                 int64
	item                                 *TrashEntry
	undo                                 func() error
	// fresh is a record this attempt created where the store held none, freshETag the etag it
	// wrote: a record still carrying it is this attempt's alone, one rewritten since is another
	// restore's.
	fresh     bool
	freshETag string
}

// settleLostTrashDelete answers success when the node is unmarked, un-trashed and linked at the
// leader with its content present and the record is not this attempt's own fresh one: a
// duplicate restore completed the item, or a purge's guard found it live and re-armed the entry
// (dropped here while it is this item's). Anything else is a purge that marked the record before
// destroying, a newer delete that re-trashed the node, or a fresh record whose entry was the
// item's only truth: the name is taken back while it maps to the node, with the size the link
// added, and a record only this attempt could have written goes.
func (d *kvfsDriver) settleLostTrashDelete(ctx context.Context, r lostRestore) error {
	leaderNode, linked, err := d.leaderViewAfterMark(r.spaceID, r.nodeID)
	if err != nil {
		return err
	}
	own := r.fresh && leaderNode != nil && leaderNode.ETag == r.freshETag
	restored := !own && leaderNode != nil && linked && !leaderNode.Trashed && !leaderNode.Purging
	if restored && r.item.Node.Type != NodeTypeDir && r.item.Node.BlobID != "" {
		// A file's record is this restore's own create, so a purge that completed before it
		// left no mark; the blob tells. A failed Stat decides nothing: the error goes back.
		present, perr := d.blobPresent(ctx, r.spaceID, r.item.Node.BlobID)
		if perr != nil {
			return perr
		}
		restored = present
	}
	if restored {
		d.dropOwnTrashEntry(r.spaceID, r.key, r.item)
		return nil
	}
	tookBack := false
	if uerr := d.updateChildrenWithCASCheck(r.spaceID, r.parentID, func(children ChildMap) error {
		if children[r.name] == r.nodeID {
			delete(children, r.name)
			tookBack = true
		}
		return nil
	}); uerr != nil {
		d.log.Error().Err(uerr).Str("space_id", r.spaceID).Str("node_id", r.nodeID).Msg("RestoreRecycleItem: failed to take the name back after losing the trash entry")
	}
	if tookBack {
		d.propagateTreeSize(ctx, r.spaceID, r.parentID, -r.size)
	}
	// A folder's record is a purge's, a newer delete's or gone; a file's is this restore's
	// create (a found one has a no-op undo); a fresh one still carrying this attempt's etag is
	// its own.
	if own || r.item.Node.Type != NodeTypeDir {
		if uerr := r.undo(); uerr != nil && errors.Cause(uerr) != ErrNodeNotFound {
			d.log.Error().Err(uerr).Str("space_id", r.spaceID).Str("node_id", r.nodeID).Msg("RestoreRecycleItem: failed to revert the node write after losing the trash entry")
		}
	}
	return errtypes.NotFound(r.key)
}

// leaderViewAfterMark reads the node at the leader. A purging mark is re-read a few times: a
// purge that finds the item linked after its mark reverts the mark after a leader read and one
// conditioned write, one that destroys keeps it until the record goes or stays trashed after an
// abort.
func (d *kvfsDriver) leaderViewAfterMark(spaceID, nodeID string) (*NodeEntry, bool, error) {
	for attempt := 0; ; attempt++ {
		node, linked, err := confirmTrashNodeAtLeader(d.store, spaceID, nodeID)
		if err != nil || node == nil || !node.Purging || attempt >= 4 {
			return node, linked, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// dropOwnTrashEntry removes the entry a purge re-armed after finding the restored item live, and
// only that one: a newer delete's entry under the same key carries another deletion stamp.
func (d *kvfsDriver) dropOwnTrashEntry(spaceID, key string, item *TrashEntry) {
	entry, rev, err := d.store.GetTrash(spaceID, key)
	if err != nil || entry.NodeID != item.NodeID || entry.DeletionTime != item.DeletionTime || entry.DeletedAtNanos != item.DeletedAtNanos {
		return
	}
	if err := d.store.DeleteTrash(spaceID, key, rev); err != nil && errors.Cause(err) != ErrCASConflict && errors.Cause(err) != ErrNotFound {
		d.log.Warn().Err(err).Str("space_id", spaceID).Str("trash_key", key).Msg("RestoreRecycleItem: failed to drop the re-armed entry of a restored item; the sweep drops it")
	}
}

// blobPresent reports whether the store holds the blob; an error other than a confirmed absence
// is retried a few times, then returned.
func (d *kvfsDriver) blobPresent(ctx context.Context, spaceID, blobID string) (bool, error) {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(20 * time.Millisecond)
		}
		_, err = d.blob.Stat(ctx, BlobKey(spaceID, blobID))
		switch {
		case err == nil:
			return true, nil
		case errors.Cause(err) == ErrNotFound:
			return false, nil
		}
	}
	return false, err
}
