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
	"context"
	"path/filepath"
	"time"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	types "github.com/cs3org/go-cs3apis/cs3/types/v1beta1"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/pkg/errors"
)

func (d *kvfsDriver) ListRecycle(ctx context.Context, ref *provider.Reference, key, relativePath string) ([]*provider.RecycleItem, error) {
	spaceID, err := d.checkRecyclePermission(ctx, ref, func(rp *provider.ResourcePermissions) bool { return rp.ListRecycle })
	if err != nil {
		return nil, err
	}

	if key != "" {
		t, _, err := d.store.GetTrash(spaceID, key)
		if err != nil {
			if err == ErrNotFound {
				return nil, errtypes.NotFound(key)
			}
			return nil, err
		}
		return []*provider.RecycleItem{d.trashToRecycleItem(spaceID, t)}, nil
	}

	trashItems, err := d.store.ListTrash(spaceID)
	if err != nil {
		return nil, err
	}

	result := make([]*provider.RecycleItem, 0, len(trashItems))
	for _, t := range trashItems {
		result = append(result, d.trashToRecycleItem(spaceID, t))
	}
	return result, nil
}

func (d *kvfsDriver) trashToRecycleItem(spaceID string, t *TrashEntry) *provider.RecycleItem {
	itemType := provider.ResourceType_RESOURCE_TYPE_FILE
	if t.Node.Type == NodeTypeDir {
		itemType = provider.ResourceType_RESOURCE_TYPE_CONTAINER
	}
	// ocdav's trashbin PROPFIND derives `<oc:trashbin-original-filename>`
	// and `<oc:trashbin-original-location>` from `Ref.Path`
	// (path.Base + TrimPrefix("/")). If we leave Path empty the client
	// sees "." for the filename which (a) confuses any UI showing the
	// trash listing and (b) makes the spec-compliant "MOVE from trash"
	// restore protocol impossible because the client has no idea what
	// the file was called. Populate Path from TrashEntry.OriginalPath
	// which the Delete handler captures.
	ref := &provider.Reference{
		ResourceId: &provider.ResourceId{SpaceId: spaceID, OpaqueId: t.NodeID},
	}
	if t.OriginalPath != "" {
		// CS3 references use leading-slash relative paths.
		if t.OriginalPath[0] != '/' {
			ref.Path = "/" + t.OriginalPath
		} else {
			ref.Path = t.OriginalPath
		}
	} else if t.Node.Name != "" {
		ref.Path = "/" + t.Node.Name
	}
	return &provider.RecycleItem{
		Key:  t.Key,
		Ref:  ref,
		Type: itemType,
		DeletionTime: &types.Timestamp{
			Seconds: uint64(t.DeletionTime),
		},
		Size: uint64(t.Node.Size),
	}
}

func (d *kvfsDriver) RestoreRecycleItem(ctx context.Context, ref *provider.Reference, key, relativePath string, restoreRef *provider.Reference) error {
	spaceID, err := d.checkRecyclePermission(ctx, ref, func(rp *provider.ResourcePermissions) bool { return rp.RestoreRecycleItem })
	if err != nil {
		return err
	}

	// The revision read here conditions the final DeleteTrash: a purge that claims the
	// entry in between owns the content.
	trashItem, trashRev, err := d.store.GetTrash(spaceID, key)
	if err != nil {
		if err == ErrNotFound {
			return errtypes.NotFound(key)
		}
		return err
	}

	// Determine restore location
	restorePath := trashItem.OriginalPath
	if restoreRef != nil && restoreRef.Path != "" {
		restorePath = restoreRef.Path
	}

	parentPath := filepath.Dir(restorePath)
	parentID, err := d.resolvePathToNodeID(ctx, spaceID, parentPath)
	if err != nil {
		return errors.Wrap(err, "kvfs: restore parent not found")
	}

	// Detached commit context - three NATS bucket touches (PutNode +
	// updateChildren + DeleteTrash) must run to completion; otherwise
	// "node both restored AND in trash" leaks. See [kvfsDriver.commitPhase].
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	now := time.Now().UnixNano()
	restoreName := filepath.Base(restorePath)
	// A name that maps to another node is refused before any write; the parent update re-checks it.
	if children, _, err := d.store.GetChildren(spaceID, parentID); err == nil {
		if id, ok := children[restoreName]; ok && id != trashItem.NodeID {
			return errtypes.AlreadyExists(restoreName)
		}
	}
	var restoredNodeID string
	var restoredSize int64
	var undo func() error // reverts the node write
	// A retry after a half-done restore finds the node already linked; the link below then
	// writes nothing and the size is not added again.
	var alreadyLinked, linkCreated bool

	// A file keeps its date and etag from the trash snapshot, so clients that kept a copy
	// download nothing; a live directory keeps its date and gets a fresh etag, so clients list
	// it again. Locks are dropped, as decomposedfs drops them on delete.
	// fresh is a record this attempt created where the store held none (an old-format entry, or a
	// folder whose record a completed purge removed), freshETag the etag it wrote.
	var fresh bool
	var freshETag string
	if trashItem.Node.Type == NodeTypeDir {
		if _, _, gerr := d.store.GetNode(spaceID, trashItem.NodeID); gerr == nil {
			// The record is re-read on every attempt: a purge that marked it owns the
			// content, a restore that un-trashed it at another path owns the node, and
			// un-trashed at this path it is this restore retried.
			var trashed, written NodeEntry
			err := d.putNodeWithCASCheck(spaceID, trashItem.NodeID, func(n *NodeEntry) error {
				if n.Purging {
					return errtypes.NotFound(key)
				}
				if n.ParentID != parentID || n.Name != restoreName {
					// Un-trashed, the record is another restore's. Trashed, the mark may be
					// stale on a folder back in the tree: one its own parent lists at the
					// leader is refused the same way.
					if !n.Trashed {
						return errtypes.AlreadyExists("kvfs: the item is already restored at another path")
					}
					holder, listed, cerr := d.store.ConfirmChildAuthoritative(spaceID, n.ParentID, n.Name)
					if cerr != nil {
						return cerr
					}
					if listed && holder == n.ID {
						return errtypes.AlreadyExists("kvfs: the item is already restored at another path")
					}
				}
				trashed = *n
				n.ParentID, n.Name, n.ETag, n.Lock, n.Trashed = parentID, restoreName, calculateEtag(n.ID, now), nil, false
				written = *n
				return nil
			})
			switch {
			case err == nil:
			case errors.Cause(err) == ErrNodeNotFound:
				return errtypes.NotFound(key)
			case errors.Cause(err) == ErrCASConflict:
				return errors.Wrap(err, "kvfs: failed to update restored directory node")
			default:
				return err
			}
			undo = func() error {
				return d.putNodeWithCAS(spaceID, trashed.ID, func(n *NodeEntry) {
					n.ParentID, n.Name, n.ETag, n.Trashed = trashed.ParentID, trashed.Name, trashed.ETag, trashed.Trashed
				})
			}
			restoredNodeID = written.ID
			restoredSize = written.Size
		} else {
			// Old trash entries lost the subtree: the directory comes back empty, with a fresh
			// date and etag and no size.
			restoredNode := trashItem.Node
			restoredNode.ParentID = parentID
			restoredNode.Name = restoreName
			restoredNode.MTime = now
			restoredNode.ETag = calculateEtag(restoredNode.ID, now)
			restoredNode.Size = 0
			restoredNode.Lock = nil
			restoredNode.Trashed = false
			if err := d.store.PutNode(&restoredNode, 0); err != nil {
				if errors.Cause(err) == ErrCASConflict {
					return errtypes.Aborted("kvfs: a record of the item appeared underneath the restore")
				}
				return err
			}
			fresh, freshETag = true, restoredNode.ETag
			createdChildren := true
			if err := d.store.PutChildren(spaceID, restoredNode.ID, ChildMap{}, 0); err != nil {
				createdChildren = false
				d.log.Warn().Err(err).Str("node_id", restoredNode.ID).Msg("RestoreRecycleItem: failed to create children map for old-format directory")
			}
			undo = func() error {
				if createdChildren {
					if err := d.store.DeleteChildren(spaceID, restoredNode.ID); err != nil {
						return err
					}
				}
				return d.store.DeleteNode(spaceID, restoredNode.ID)
			}
			restoredNodeID = restoredNode.ID
			restoredSize = restoredNode.Size
		}
	} else {
		restoredNode := trashItem.Node
		restoredNode.ParentID = parentID
		restoredNode.Name = restoreName
		restoredNode.Lock = nil
		switch err := d.store.PutNode(&restoredNode, 0); {
		case err == nil:
			undo = func() error { return d.store.DeleteNode(spaceID, restoredNode.ID) }
		case errors.Cause(err) == ErrCASConflict:
			// The node exists: a retry after a half-done restore, a delete that died before
			// removing the node, or a purge's mark. The node predates this attempt, so
			// nothing of it is this attempt's to undo; at this path the link below completes
			// the restore unless it is already there, a mark or another path refuses.
			leaderNode, linked, lerr := confirmTrashNodeAtLeader(d.store, spaceID, restoredNode.ID)
			if lerr != nil {
				return lerr
			}
			if leaderNode == nil || leaderNode.Purging || leaderNode.Trashed {
				return errtypes.NotFound(key)
			}
			if leaderNode.ParentID != parentID || leaderNode.Name != restoreName {
				return errtypes.AlreadyExists("kvfs: the item is already restored at another path")
			}
			alreadyLinked = linked
			restoredNode.Size = leaderNode.Size
			undo = func() error { return nil }
		default:
			return err
		}
		restoredNodeID = restoredNode.ID
		restoredSize = restoredNode.Size
	}

	if !alreadyLinked {
		if err := d.updateChildrenWithCASCheck(spaceID, parentID, func(children ChildMap) error {
			id, ok := children[restoreName]
			if ok && id != restoredNodeID {
				return errtypes.AlreadyExists(restoreName)
			}
			linkCreated = !ok
			children[restoreName] = restoredNodeID
			return nil
		}); err != nil {
			if uerr := undo(); uerr != nil {
				d.log.Error().Err(uerr).Str("space_id", spaceID).Str("node_id", restoredNodeID).Msg("RestoreRecycleItem: failed to revert the node write")
			}
			return err
		}
		// The size counts as soon as the file is in the tree and only when this link put it
		// there: a retry that finds the name in place adds nothing.
		if linkCreated {
			d.propagateTreeSize(commitCtx, spaceID, parentID, restoredSize)
		}
	}

	// The entry goes last. A crash between the link above and this delete leaves the item
	// restored with its entry listed: a purge then finds the node live and linked at the
	// leader and destroys nothing, and the reconciler drops the entry past the GC cutoff.
	if hook := d.trashDeleteFailHook; hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	if err := d.store.DeleteTrash(spaceID, key, trashRev); err != nil {
		if errors.Cause(err) != ErrCASConflict && errors.Cause(err) != ErrNotFound {
			return err
		}
		return d.settleLostTrashDelete(commitCtx, lostRestore{spaceID: spaceID, key: key, parentID: parentID, name: restoreName,
			nodeID: restoredNodeID, size: restoredSize, item: trashItem, undo: undo, fresh: fresh, freshETag: freshETag})
	}

	return nil
}

func (d *kvfsDriver) PurgeRecycleItem(ctx context.Context, ref *provider.Reference, key, relativePath string) error {
	spaceID, err := d.checkRecyclePermission(ctx, ref, func(rp *provider.ResourcePermissions) bool { return rp.PurgeRecycle })
	if err != nil {
		return err
	}

	// WARNING: the claim must precede any destruction - a concurrent restore
	// wins or loses the trash entry's revision, never races a half-destroyed
	// item. A crash after the claim leaves a marked record (its blob stays
	// referenced) and a folder's subtree to the reconciler and fsck, not a
	// restorable-but-broken item.
	trashItem, err := d.store.ClaimTrash(spaceID, key)
	if err != nil {
		if err == ErrNotFound {
			return errtypes.NotFound(key)
		}
		if errors.Cause(err) == ErrCASConflict {
			return errtypes.Aborted("kvfs: the trash item changed underneath the purge")
		}
		return err
	}
	// Destroy only what nothing references: a live and linked node (a half-done restore or
	// delete) keeps its content, a young one keeps its entry too, and so does a node that another
	// listed entry still names.
	others, err := d.store.ListTrash(spaceID)
	if err != nil {
		d.rearmTrash("PurgeRecycleItem", trashItem)
		return d.countSkip("PurgeRecycleItem", trashItem, skipLeaderError, err).err
	}
	unmark, skip := d.guardClaimedTrash("PurgeRecycleItem", trashItem, listingOf(others))
	if skip != nil {
		if skip.err != nil {
			return skip.err
		}
		if skip.reason == skipLiveLinkedStale {
			return nil
		}
		return errtypes.Aborted("kvfs: the trash item is live and linked or was re-trashed; nothing was purged")
	}

	// Detached commit context - partial purge (some blobs deleted in S3, some
	// nodes still in NATS) leaves an inconsistent half-state and the operator-
	// invoked re-purge is the only recovery. See [kvfsDriver.commitPhase].
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	if trashItem.Node.Type == NodeTypeDir {
		// Directories: nodes and children maps are still alive in KV.
		// Recursively delete all descendants, their blobs, and versions.
		if err := d.recursiveDeleteNodesAndBlobs(commitCtx, spaceID, trashItem.NodeID, 0); err != nil {
			// Re-arm create-only: an over-deep abort stays restorable and retriable; siblings
			// destroyed before the abort stay named in the folder's map until the retry
			// removes it; a newer delete's entry under the same key wins.
			unmark()
			d.rearmTrash("PurgeRecycleItem", trashItem)
			return err
		}
		d.store.DeleteNode(spaceID, trashItem.NodeID)
		d.store.DeleteChildren(spaceID, trashItem.NodeID)
	} else {
		d.purgeVersionEntries(spaceID, trashItem.NodeID)
		if trashItem.Node.BlobID != "" {
			d.blob.Delete(commitCtx, BlobKey(spaceID, trashItem.Node.BlobID))
		}
		// The marked record goes last: the one a delete left behind, or the one the mark created.
		d.store.DeleteNode(spaceID, trashItem.NodeID)
	}

	return nil
}

func (d *kvfsDriver) EmptyRecycle(ctx context.Context, ref *provider.Reference) error {
	spaceID, err := d.checkRecyclePermission(ctx, ref, func(rp *provider.ResourcePermissions) bool { return rp.PurgeRecycle })
	if err != nil {
		return err
	}

	trashItems, err := d.store.ListTrash(spaceID)
	if err != nil {
		return err
	}

	// Detached commit context for the full sweep - partial empties leave
	// half-purged trash that requires re-running EmptyRecycle to clean up.
	// Same rationale as PurgeRecycleItem. See [kvfsDriver.commitPhase].
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	// Entries not yet claimed by this empty still name their nodes; one a restore claimed keeps
	// naming its node until the restore completes.
	listed := listingOf(trashItems)
	for _, t := range trashItems {
		// Claim before destroying: an item restored since the listing (or
		// mid-loop) keeps its content - the restore owns the entry's final
		// revision, the empty skips it.
		item, err := d.store.ClaimTrash(spaceID, t.Key)
		if err != nil {
			if err == ErrNotFound || errors.Cause(err) == ErrCASConflict {
				continue
			}
			return err
		}
		delete(listed, t.Key)
		// A live and linked node keeps its content; a leader read that failed aborts the
		// empty like any other store error.
		unmark, skip := d.guardClaimedTrash("EmptyRecycle", item, listed)
		if skip != nil {
			if skip.err != nil {
				return skip.err
			}
			continue
		}
		if item.Node.Type == NodeTypeDir {
			// Abort the whole empty on the first over-deep item: loud
			// and retriable (after raising the bound) beats silently
			// leaving some items behind. Already-purged items are gone;
			// this item is re-armed, the rest stay in the trash untouched.
			if err := d.recursiveDeleteNodesAndBlobs(commitCtx, spaceID, item.NodeID, 0); err != nil {
				unmark()
				d.rearmTrash("EmptyRecycle", item)
				return err
			}
			d.store.DeleteNode(spaceID, item.NodeID)
			d.store.DeleteChildren(spaceID, item.NodeID)
		} else {
			d.purgeVersionEntries(spaceID, item.NodeID)
			if item.Node.BlobID != "" {
				d.blob.Delete(commitCtx, BlobKey(spaceID, item.Node.BlobID))
			}
			d.store.DeleteNode(spaceID, item.NodeID)
		}
	}

	return nil
}

// checkRecyclePermission loads the space root node and checks a recycle-bin
// permission flag. Returns the spaceID on success.
func (d *kvfsDriver) checkRecyclePermission(ctx context.Context, ref *provider.Reference, check func(*provider.ResourcePermissions) bool) (string, error) {
	spaceID := ref.GetResourceId().GetSpaceId()
	if spaceID == "" {
		return "", errtypes.BadRequest("missing space ID")
	}

	space, _, err := d.store.GetSpace(spaceID)
	if err != nil {
		return "", err
	}
	rootNode, _, err := d.store.GetNode(spaceID, space.RootID)
	if err != nil {
		return "", err
	}
	rp := d.assemblePermissions(ctx, spaceID, rootNode)
	if !check(rp) {
		return "", errtypes.PermissionDenied(spaceID)
	}

	return spaceID, nil
}
