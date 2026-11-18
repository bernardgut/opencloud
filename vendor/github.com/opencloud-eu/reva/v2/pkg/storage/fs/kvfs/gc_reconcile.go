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

// GC metadata reconcilers: crash-residue repair whose destructive verdicts
// are confirmed at the stream leader (see README section 9.1). Every listing,
// leader-confirm or write failure is counted on the run and in GCErrors.

package kvfs

import (
	"context"
	"sort"
	"time"

	"github.com/pkg/errors"
)

// reconcileChildren walks the children maps of one space and repairs the
// residue an interrupted Move (move.go: node, add to the new parent, remove
// from the old one) or an incomplete delete leaves behind: an entry naming a
// node that is gone is removed (dangling); an entry naming a node whose own
// ParentID is another directory is removed only when that parent lists the
// node under its own Name at the leader (stale), otherwise it is the node's
// only path into the tree and is kept and counted; two names of one parent
// for one node keep the name equal to the node's own Name, and when none
// matches both are kept and counted. Listings only nominate candidates; every
// verdict is confirmed at the stream leader. A kept entry is completed by the
// client's retry of the move or by the relink tool. Honors the GC dry-run flag.
func (gc *blobGC) reconcileChildren(ctx context.Context, spaceID string, result *GCResult) int {
	if ctx.Err() != nil {
		return 0 // sweep lease lost: no destructive repair without the fence
	}
	nodes, err := gc.store.ListNodesBySpace(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileChildren: list nodes failed; skipping the space this cycle", "space_id", spaceID)
		return 0
	}

	// Candidate screen: nodeID -> ParentID as the listing saw it. The listing
	// may be a replica's stale view, so it only nominates candidates; every
	// removal verdict is confirmed at the leader below.
	truth := make(map[string]string, len(nodes))
	parents := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		truth[n.ID] = n.ParentID
		if n.Type == NodeTypeDir {
			parents[n.ID] = struct{}{}
		}
	}

	reconciled := 0
	for parentID := range parents {
		if ctx.Err() != nil {
			return reconciled // fenced mid-repair
		}
		children, rev, err := gc.store.GetChildren(spaceID, parentID)
		if err != nil {
			gc.countError(result, err, "gc: reconcileChildren: children read failed; skipping the parent this cycle", "parent_id", parentID)
			continue
		}
		dirty := false
		// Same-parent duplicates: two names of this parent for one node, the
		// residue of a rename whose old-name removal failed. The leader node's
		// own Name decides the survivor; the per-entry loop below never removes
		// an entry whose node the leader reports under this parent.
		names := make(map[string][]string)
		for name, childID := range children {
			names[childID] = append(names[childID], name)
		}
		handled := make(map[string]struct{})
		for childID, dup := range names {
			if len(dup) < 2 {
				continue
			}
			if ctx.Err() != nil {
				return reconciled
			}
			node, found, err := gc.store.GetNodeAuthoritative(spaceID, childID)
			if err != nil {
				gc.countError(result, err, "gc: reconcileChildren: leader confirm failed; keeping the duplicate names this cycle", "child_id", childID)
				for _, n := range dup {
					handled[n] = struct{}{}
				}
				continue
			}
			if !found || node.ParentID != parentID {
				continue // dangling or stale: the per-entry rule decides each name
			}
			sort.Strings(dup)
			survivorListed := false
			for _, n := range dup {
				if n == node.Name {
					survivorListed = true
				}
			}
			if !survivorListed {
				// Removing names none of which the node carries would delist the
				// node, the very loss this pass repairs: keep all and count.
				for _, n := range dup {
					gc.keepChildrenEntry(result, spaceID, parentID, childID, n, node, "duplicate-unmatched")
					handled[n] = struct{}{}
				}
				continue
			}
			for _, n := range dup {
				handled[n] = struct{}{}
				if n == node.Name {
					continue
				}
				if gc.opts.GCDryRun {
					gc.log.Info().Str("space_id", spaceID).Str("parent_id", parentID).Str("child_id", childID).Str("name", n).Str("reason", "duplicate").Str("node_name", node.Name).Msg("gc: would remove stray children entry (dry-run)")
					reconciled++
					GCChildrenReconciled.Inc()
					continue
				}
				delete(children, n)
				dirty = true
				reconciled++
				GCChildrenReconciled.Inc()
				gc.log.Info().Str("space_id", spaceID).Str("parent_id", parentID).Str("child_id", childID).Str("name", n).Str("reason", "duplicate").Str("node_name", node.Name).Msg("gc: removed stray children entry")
			}
		}
		for name, childID := range children {
			if _, ok := handled[name]; ok {
				continue
			}
			actual, exists := truth[childID]
			if exists && actual == parentID {
				continue
			}
			// A create or move that landed after the listing is replica lag,
			// not residue: only the leader can confirm the removal premise.
			node, found, err := gc.store.GetNodeAuthoritative(spaceID, childID)
			if err != nil {
				gc.countError(result, err, "gc: reconcileChildren: leader confirm failed; keeping the entry this cycle", "child_id", childID)
				continue
			}
			if found && node.ParentID == parentID {
				continue // lag caught: the entry is live
			}
			// Leader-confirmed: dangling (no node) or stale (node belongs
			// elsewhere). An absent node is genuine residue without an age
			// guard: commits write the node before its children entry, and
			// deletes unlink before removing the node.
			reason := "dangling"
			actualParent := ""
			if found {
				// Stale only when the node's own parent lists it at the leader:
				// otherwise this entry is the node's only path into the tree.
				ownID, ownListed, err := gc.store.ConfirmChildAuthoritative(spaceID, node.ParentID, node.Name)
				if err != nil {
					gc.countError(result, err, "gc: reconcileChildren: leader link confirm failed; keeping the entry this cycle", "child_id", childID)
					continue
				}
				if !ownListed || ownID != childID {
					gc.keepChildrenEntry(result, spaceID, parentID, childID, name, node, "unlinked-elsewhere")
					continue
				}
				reason = "stale"
				actualParent = node.ParentID
			}
			if gc.opts.GCDryRun {
				gc.log.Info().
					Str("space_id", spaceID).
					Str("parent_id", parentID).
					Str("child_id", childID).
					Str("name", name).
					Str("reason", reason).
					Str("actual_parent", actualParent).
					Msg("gc: would remove stray children entry (dry-run)")
				reconciled++
				GCChildrenReconciled.Inc()
				continue
			}
			delete(children, name)
			dirty = true
			reconciled++
			GCChildrenReconciled.Inc()
			gc.log.Info().
				Str("space_id", spaceID).
				Str("parent_id", parentID).
				Str("child_id", childID).
				Str("name", name).
				Str("reason", reason).
				Str("actual_parent", actualParent).
				Msg("gc: removed stray children entry")
		}
		if dirty {
			if err := gc.store.PutChildren(spaceID, parentID, children, rev); err != nil {
				gc.countError(result, err, "gc: reconcileChildren: PutChildren failed; skipping this parent for the cycle", "parent_id", parentID)
			}
		}
	}

	return reconciled
}

// reconcileTrash walks oc-trash for a single space and removes any trash
// entry whose referenced node is already live AND reachable in the tree.
// This catches the RestoreRecycleItem crash mode: PutNode + updateChildren
// succeeded but DeleteTrash did not, leaving the node both restored AND
// in trash.
//
// KVFS keeps directory nodes alive in oc-nodes even while trashed (for
// subtree restorability). A trashed directory has a node entry but is NOT
// listed in any parent's children map. A restored directory IS reachable.
// The reachability check distinguishes the two cases.
//
// Resolution: the node is live and reachable; the trash entry is stale.
// Honors the GC dry-run flag.
func (gc *blobGC) reconcileTrash(ctx context.Context, spaceID string, cutoff time.Time, result *GCResult) int {
	if ctx.Err() != nil {
		return 0 // sweep lease lost: no destructive repair without the fence
	}
	nodes, err := gc.store.ListNodesBySpace(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileTrash: list nodes failed; skipping the space this cycle", "space_id", spaceID)
		return 0
	}

	liveNodes := make(map[string]*NodeEntry, len(nodes))
	for _, n := range nodes {
		liveNodes[n.ID] = n
	}

	// Build the set of node IDs reachable from some parent's children map.
	reachable := make(map[string]struct{})
	for _, n := range nodes {
		if n.Type != NodeTypeDir {
			continue
		}
		children, _, err := gc.store.GetChildren(spaceID, n.ID)
		if err != nil {
			// An unread map leaves its children unreachable here, so their
			// trash entries stay; the leader confirm never runs for them.
			gc.countError(result, err, "gc: reconcileTrash: children read failed; its entries are kept this cycle", "parent_id", n.ID)
			continue
		}
		for _, childID := range children {
			reachable[childID] = struct{}{}
		}
	}

	trash, err := gc.store.ListTrash(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileTrash: list trash failed; skipping the space this cycle", "space_id", spaceID)
		return 0
	}
	trash = gc.dedupeTrash(ctx, spaceID, trash, cutoff, result)

	reconciled := 0
	for _, t := range trash {
		if ctx.Err() != nil {
			return reconciled // fenced mid-repair
		}
		// Mid-delete window: Delete writes the trash entry before it unlinks
		// and removes the node, so a fresh entry's node is live and reachable
		// even at the leader. Entries younger than the sweep cutoff wait.
		if time.Unix(t.DeletionTime, 0).After(cutoff) {
			continue
		}
		node, isLive := liveNodes[t.NodeID]
		if !isLive {
			continue
		}
		if _, ok := reachable[t.NodeID]; !ok {
			continue
		}
		// Candidate from possibly stale views: confirm liveness and
		// reachability at the leader before removing the entry (the
		// predicate the purge paths apply after their claim).
		leaderNode, liveLinked, err := confirmTrashNodeAtLeader(gc.store, spaceID, t.NodeID)
		if err != nil {
			gc.countError(result, err, "gc: reconcileTrash: leader confirm failed; keeping the entry this cycle", "node_id", t.NodeID)
			continue
		}
		if !liveLinked {
			continue // gone (the delete completed) or unlisted at the leader: legitimate trash
		}
		node = leaderNode
		// Node is live AND reachable at the leader - trash entry is stale.
		if gc.opts.GCDryRun {
			gc.log.Info().
				Str("space_id", spaceID).
				Str("trash_key", t.Key).
				Str("node_id", t.NodeID).
				Str("parent_id", node.ParentID).
				Msg("gc: would remove stale trash entry (node is live and reachable) (dry-run)")
			reconciled++
			GCTrashReconciled.Inc()
			continue
		}
		// Deleted at the revision read now: the key is the node id, so a delete
		// that re-armed it meanwhile wins the conflict and keeps its entry.
		fresh, rev, gerr := gc.store.GetTrash(spaceID, t.Key)
		if gerr != nil {
			if errors.Cause(gerr) != ErrNotFound {
				gc.countError(result, gerr, "gc: reconcileTrash: trash read failed; skipping this entry", "trash_key", t.Key)
			}
			continue
		}
		if fresh.DeletionTime != t.DeletionTime || time.Unix(fresh.DeletionTime, 0).After(cutoff) {
			gc.log.Info().Str("space_id", spaceID).Str("trash_key", t.Key).Msg("gc: trash entry re-armed since the listing; kept")
			continue
		}
		if err := gc.store.DeleteTrash(spaceID, t.Key, rev); err != nil {
			if errors.Cause(err) == ErrCASConflict {
				gc.log.Info().Str("space_id", spaceID).Str("trash_key", t.Key).Msg("gc: trash entry re-armed meanwhile; kept")
				continue
			}
			gc.countError(result, err, "gc: reconcileTrash: DeleteTrash failed; skipping this entry", "trash_key", t.Key)
			continue
		}
		reconciled++
		GCTrashReconciled.Inc()
		gc.log.Info().
			Str("space_id", spaceID).
			Str("trash_key", t.Key).
			Str("node_id", t.NodeID).
			Str("parent_id", node.ParentID).
			Msg("gc: removed stale trash entry (node already restored)")
	}

	return reconciled
}

// countError records one reconciler failure: a warning with its context, the
// GCErrors counter and the run's Errors. A failed step proves nothing, so the
// caller keeps the entry or skips the scope for the cycle.
func (gc *blobGC) countError(result *GCResult, err error, msg, key, value string) {
	gc.log.Warn().Err(err).Str(key, value).Msg(msg)
	GCErrors.Inc()
	result.Errors++
}

// keepChildrenEntry records an entry the sweep leaves in place: the counter,
// the run and one line per entry carrying the node id, so an operator can
// attribute it (the relink runbook starts from this line).
func (gc *blobGC) keepChildrenEntry(result *GCResult, spaceID, parentID, childID, name string, node *NodeEntry, reason string) {
	GCChildrenKept.WithLabelValues(gc.opts.BucketPrefix, reason).Inc()
	result.ChildrenKept++
	gc.log.Info().
		Str("space_id", spaceID).
		Str("parent_id", parentID).
		Str("child_id", childID).
		Str("name", name).
		Str("node_parent", node.ParentID).
		Str("node_name", node.Name).
		Str("reason", reason).
		Msg("gc: kept children entry (the node is listed nowhere under its own parent)")
}
