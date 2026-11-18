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
	"fmt"
	"github.com/pkg/errors"
	"time"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

// propagateTreeSize walks ancestors starting at nodeID up to the space root,
// updating Size (by delta) plus MTime and ETag on every node along the way.
//
// Refreshing MTime + ETag on each ancestor is mandatory for OpenCloud sync
// clients to detect deep changes: clients poll the space root's etag and
// descend from there. If only the direct parent's etag changes, clients miss
// any change deeper than one level. See opencloud-eu/reva#625 for the upstream
// review that surfaced this.
//
// The size delta may be zero (e.g. same-folder rename); we still walk because
// mtime + etag still need to bubble.
//
// Best-effort: an ancestor CAS that exhausts retries bumps
// `kvfs_tree_size_drift_total` and the walk continues so the rest of the chain
// stays fresh. The walk ends at the first trashed ancestor its parent no longer
// lists: a change inside the trash never reaches the live tree.
func (d *kvfsDriver) propagateTreeSize(ctx context.Context, spaceID, nodeID string, delta int64) {
	currentID := nodeID
	const maxDepth = 100
	for depth := 0; depth < maxDepth; depth++ {
		nextID, ok := d.propagateOneAncestor(spaceID, currentID, delta)
		if !ok {
			// Inner loop exhausted; drift was already recorded. Walk up via
			// a non-mutating GetNode so the rest of the chain still gets a
			// chance to be propagated.
			node, _, err := d.store.GetNode(spaceID, currentID)
			if err != nil || node.ParentID == "" || (node.Trashed && !d.listedAtLeader(spaceID, node)) {
				return
			}
			currentID = node.ParentID
			continue
		}
		if nextID == "" {
			return
		}
		currentID = nextID
	}
}

// propagateOneAncestor runs a single CAS-retry loop for one ancestor in
// the propagation chain, serialised by the per-node mutex so concurrent
// commits to the same parent don't thrash each other. Returns the next
// ancestor's ID (or "" if at the space root) and true on success, or
// "" and false on CAS exhaustion / hard error (drift counter
// incremented by this function).
func (d *kvfsDriver) propagateOneAncestor(spaceID, nodeID string, delta int64) (string, bool) {
	unlock := d.lockParent(spaceID, nodeID)
	defer unlock()

	var nextID string
	var getErr bool
	err := d.casRetryLoop("tree_propagation", func() error {
		node, rev, gerr := d.store.GetNode(spaceID, nodeID)
		if gerr != nil {
			getErr = true
			return gerr
		}
		now := time.Now().UnixNano()
		if delta != 0 {
			node.Size += delta
			if node.Size < 0 {
				node.Size = 0
			}
		}
		node.MTime = now
		node.ETag = calculateEtag(node.ID, now)
		if perr := d.store.PutNode(node, rev); perr != nil {
			return perr
		}
		// A trashed ancestor its parent no longer lists ends the walk: the detached folder keeps
		// the size it holds for its restore, and the delete that detached it settled the live tree
		// above with the size it read at its mark. A mark on a folder the leader still lists is
		// stale: that folder is part of the live tree.
		if node.Trashed && !d.listedAtLeader(spaceID, node) {
			nextID = ""
		} else {
			nextID = node.ParentID
		}
		return nil
	})
	switch {
	case err == nil:
		return nextID, true
	case getErr:
		// GetNode failed: byte-identical with the pre-refactor path - no drift
		// counter and no exhaustion counter (CASExhausted only fires when the
		// loop exhausts on CAS conflicts, which a GetNode error short-circuits).
		return "", false
	case err == ErrCASConflict:
		// CAS retries exhausted. casRetryLoop has already incremented
		// CASExhausted{tree_propagation}; we add the drift counter + the warn
		// the pre-refactor path logged here.
		TreeSizeDrift.Inc()
		d.log.Warn().Str("node_id", nodeID).Int64("delta", delta).Msg("tree propagation CAS retries exhausted")
		return "", false
	default:
		// PutNode hard error.
		TreeSizeDrift.Inc()
		d.log.Warn().Err(err).Str("node_id", nodeID).Int64("delta", delta).Msg("tree propagation failed")
		return "", false
	}
}

// listedAtLeader reports whether the node's parent lists it under its name at the leader. A
// failed read counts as not listed: a marked ancestor then ends the walk.
func (d *kvfsDriver) listedAtLeader(spaceID string, node *NodeEntry) bool {
	if node.ParentID == "" {
		return false
	}
	holder, listed, err := d.store.ConfirmChildAuthoritative(spaceID, node.ParentID, node.Name)
	return err == nil && listed && holder == node.ID
}

// recursiveDeleteNodesAndBlobs removes all descendant nodes and their S3
// blobs. depth is the current nesting level below the delete root (external
// callers pass 0); descending past the configured MaxDeleteDepth aborts
// with a BadRequest so a pathological tree can never threaten the runtime
// stack (recursion frames are bounded by the configured depth, constant
// per deployment). A depth violation and a failed leader read of a child
// propagate as errors; per-item store and blob failures stay best-effort.
//
// Deletion is bottom-up and best-effort per item. A depth abort returns before
// the folder's own node and map are removed, so the item stays listed and the
// purge is retriable after raising the bound; siblings processed before the
// abort are gone while their names stay in the folder's map until the retry
// removes it. A child listed here whose own parent is another folder (a move
// whose old-name removal failed) is skipped and counted: its content is not
// this folder's to destroy. A child the leader could not answer for aborts
// the purge the same way, so nothing is left behind a destroyed folder.
func (d *kvfsDriver) recursiveDeleteNodesAndBlobs(ctx context.Context, spaceID, nodeID string, depth int) error {
	if max := resolveMaxDeleteDepth(d.opts); depth > max {
		return errtypes.BadRequest(fmt.Sprintf("kvfs: recursive delete exceeds max depth %d", max))
	}
	children, _, err := d.store.GetChildren(spaceID, nodeID)
	if err != nil {
		return nil
	}
	for _, childID := range children {
		// The child's parent is read at the leader: a replica that trails a
		// move would hand a moved child to the destruction below.
		child, found, err := d.store.GetNodeAuthoritative(spaceID, childID)
		if err != nil {
			// The purge aborts before the folder's own node and map go: the
			// callers re-arm the entry and the purge is retried whole.
			TrashPurgeSkipped.WithLabelValues(skipLeaderError).Inc()
			return errors.Wrapf(err, "kvfs: leader read of child %s failed; the purge is retried", childID)
		}
		if !found {
			continue
		}
		if child.ParentID != nodeID {
			TrashPurgeSkipped.WithLabelValues(skipChildReparented).Inc()
			d.log.Warn().Str("space_id", spaceID).Str("parent_id", nodeID).Str("node_id", childID).Msg("recursiveDeleteNodesAndBlobs: skipped a child listed here but parented elsewhere")
			continue
		}
		if child.Type == NodeTypeDir {
			if err := d.recursiveDeleteNodesAndBlobs(ctx, spaceID, childID, depth+1); err != nil {
				return err
			}
		} else {
			d.purgeVersionEntries(spaceID, childID)
			if child.BlobID != "" {
				d.blob.Delete(ctx, BlobKey(spaceID, child.BlobID))
			}
		}
		d.store.DeleteNode(spaceID, childID)
		d.store.DeleteChildren(spaceID, childID)
	}
	return nil
}

// purgeVersionEntries removes the version entries of a file whose content is
// being destroyed. The version blobs stay for the sweep, which stops
// protecting them once no entry names them.
func (d *kvfsDriver) purgeVersionEntries(spaceID, nodeID string) {
	versions, err := d.store.ListVersions(spaceID, nodeID)
	if err != nil {
		d.log.Warn().Err(err).Str("space_id", spaceID).Str("node_id", nodeID).Msg("purge: failed to list the version entries")
		return
	}
	for _, v := range versions {
		if err := d.store.DeleteVersion(spaceID, nodeID, v.Key); err != nil {
			d.log.Warn().Err(err).Str("space_id", spaceID).Str("node_id", nodeID).Str("version_key", v.Key).Msg("purge: failed to delete a version entry")
		}
	}
}
