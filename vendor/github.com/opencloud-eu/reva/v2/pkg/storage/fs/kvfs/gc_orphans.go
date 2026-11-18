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

// GC orphan reapers: live nodes no children map lists (re-linked under their
// own parent on the second consecutive sweep that finds them, unless a trash
// entry names them or their blob is gone) and version entries whose file is
// gone and not in the trash (deleted). Both start in dry-run. Not to be
// confused with identity-orphan spaces (gc.go).

import (
	"context"
	"errors"
	"time"
)

// The label sets of the two reaper counters.
var (
	orphanNodeActions    = []string{"first_seen", "would_relink", "relinked", "name_taken", "in_trash", "blob_missing"}
	orphanVersionActions = []string{"would_delete", "deleted", "spared"}
)

// reconcileOrphanNodes finds live nodes whose parent is a live directory and
// which no children map lists. A node seen unlinked on this process's
// previous sweep is re-linked under its own ParentID and Name once the leader
// confirms the node, the parent and that the name is free; it is never
// deleted. A node a trash entry names is a delete that did not finish and is
// left to the purge; a file whose blob is gone is a failed upload's residue
// and is left alone. The memory is per process: two pods alternating the
// lease each need two sweeps, and a restart only delays the re-link. A
// directory whose map could not be read makes the whole space wait for the
// next sweep.
func (gc *blobGC) reconcileOrphanNodes(ctx context.Context, spaceID string, result *GCResult) {
	if ctx.Err() != nil {
		return
	}
	nodes, err := gc.store.ListNodesBySpace(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: list nodes failed; skipping the space this cycle", "space_id", spaceID)
		return
	}
	byID := make(map[string]*NodeEntry, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	listed := make(map[string]struct{})
	for _, n := range nodes {
		if n.Type != NodeTypeDir || n.Trashed {
			continue
		}
		children, _, err := gc.store.GetChildren(spaceID, n.ID)
		if err != nil {
			gc.countError(result, err, "gc: reconcileOrphanNodes: children read failed; skipping the space this cycle", "parent_id", n.ID)
			return
		}
		for _, id := range children {
			listed[id] = struct{}{}
		}
	}
	trash, err := gc.store.ListTrash(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: list trash failed; skipping the space this cycle", "space_id", spaceID)
		return
	}
	named := make(map[string]struct{}, len(trash))
	for _, t := range trash {
		named[t.NodeID] = struct{}{}
	}
	prev := gc.orphanSeen[spaceID]
	next := make(map[string]struct{})
	for _, n := range nodes {
		if ctx.Err() != nil {
			break
		}
		if n.ParentID == "" || n.Trashed {
			continue
		}
		parent, ok := byID[n.ParentID]
		if !ok || parent.Type != NodeTypeDir || parent.Trashed {
			continue
		}
		if _, ok := listed[n.ID]; ok {
			continue
		}
		next[n.ID] = struct{}{}
		if _, seen := prev[n.ID]; !seen {
			gc.countOrphanNode(result, "first_seen")
			gc.log.Info().Str("space_id", spaceID).Str("node_id", n.ID).Str("parent_id", n.ParentID).Str("name", n.Name).Msg("gc: unlinked node seen; the re-link waits for the next sweep")
			continue
		}
		gc.relinkOrphanNode(ctx, spaceID, n.ID, result, next, named)
	}
	gc.orphanSeen[spaceID] = next
}

// relinkOrphanNode re-links one node seen unlinked on two consecutive sweeps
// once the leader confirms the node, its parent and that the name is free; a
// taken name is counted and never overwritten. A node named by a listed
// trash entry or by the node-id trash key at the leader is in the trash
// (counted, left to the purge); a file whose blob is gone is counted and
// left alone. Dry-run only counts.
func (gc *blobGC) relinkOrphanNode(ctx context.Context, spaceID, nodeID string, result *GCResult, next map[string]struct{}, named map[string]struct{}) {
	leader, found, err := gc.store.GetNodeAuthoritative(spaceID, nodeID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: leader confirm failed; keeping the node for the next sweep", "node_id", nodeID)
		return
	}
	if !found || leader.Trashed || leader.ParentID == "" {
		delete(next, nodeID)
		return
	}
	if leader.Type != NodeTypeDir && leader.BlobID != "" {
		if _, err := gc.blob.Stat(ctx, BlobKey(spaceID, leader.BlobID)); err != nil {
			if !errors.Is(err, ErrNotFound) {
				gc.countError(result, err, "gc: reconcileOrphanNodes: blob stat failed; keeping the node for the next sweep", "node_id", nodeID)
				return
			}
			gc.countOrphanNode(result, "blob_missing")
			gc.log.Warn().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Msg("gc: unlinked file's blob is gone; nothing re-linked")
			return
		}
	}
	// The trash reads sit right before the link: a listed entry or the
	// node-id key at the leader is a delete that did not finish.
	inTrash := false
	if _, listed := named[nodeID]; listed {
		inTrash = true
	} else if _, found, err := gc.store.GetTrashAuthoritative(spaceID, nodeID); err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: trash leader read failed; keeping the node for the next sweep", "node_id", nodeID)
		return
	} else if found {
		inTrash = true
	}
	if inTrash {
		gc.countOrphanNode(result, "in_trash")
		gc.log.Info().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Msg("gc: unlinked node is in the trash; a purge finishes its delete, nothing re-linked")
		return
	}
	parent, found, err := gc.store.GetNodeAuthoritative(spaceID, leader.ParentID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: leader parent read failed; keeping the node for the next sweep", "node_id", nodeID)
		return
	}
	if !found || parent.Type != NodeTypeDir || parent.Trashed {
		delete(next, nodeID)
		return
	}
	holderID, listed, err := gc.store.ConfirmChildAuthoritative(spaceID, leader.ParentID, leader.Name)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: leader link confirm failed; keeping the node for the next sweep", "node_id", nodeID)
		return
	}
	if listed && holderID == nodeID {
		delete(next, nodeID) // linked meanwhile
		return
	}
	if listed {
		gc.countOrphanNode(result, "name_taken")
		gc.log.Warn().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Str("holder_id", holderID).Msg("gc: unlinked node's name is held by another node; nothing re-linked")
		return
	}
	if gc.opts.OrphanReaperDryRun() {
		gc.countOrphanNode(result, "would_relink")
		gc.log.Info().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Msg("gc: would re-link unlinked node (dry-run)")
		return
	}
	children, rev, err := gc.store.GetChildren(spaceID, leader.ParentID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: children read failed before the re-link", "parent_id", leader.ParentID)
		return
	}
	if holder, taken := children[leader.Name]; taken && holder != nodeID {
		gc.countOrphanNode(result, "name_taken")
		gc.log.Warn().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Str("holder_id", holder).Msg("gc: unlinked node's name is held by another node; nothing re-linked")
		return
	}
	children[leader.Name] = nodeID
	if err := gc.store.PutChildren(spaceID, leader.ParentID, children, rev); err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: children write failed; the re-link is retried next sweep", "parent_id", leader.ParentID)
		return
	}
	// A delete that landed between the trash reads and the link marked the
	// node or wrote its entry: the link is taken back, as it is when the
	// re-read could not answer (a live orphan stays in memory and is re-linked
	// on the next sweep).
	overtaken, unknown := gc.relinkOvertaken(spaceID, nodeID, result)
	if overtaken || unknown {
		if err := gc.unlinkRelink(spaceID, leader.ParentID, leader.Name, nodeID); err != nil {
			gc.countError(result, err, "gc: reconcileOrphanNodes: could not take back a re-link", "node_id", nodeID)
			delete(next, nodeID)
			return
		}
		if overtaken {
			gc.countOrphanNode(result, "in_trash")
			gc.log.Warn().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Msg("gc: re-link taken back; the node was deleted meanwhile")
		} else {
			gc.log.Info().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Msg("gc: re-link taken back; the leader could not answer, retried next sweep")
		}
		return
	}
	gc.countOrphanNode(result, "relinked")
	delete(next, nodeID)
	gc.log.Info().Str("space_id", spaceID).Str("node_id", nodeID).Str("parent_id", leader.ParentID).Str("name", leader.Name).Msg("gc: re-linked unlinked node under its own parent")
}

// relinkOvertaken reports a delete that landed after the trash reads (the
// node is marked or gone at the leader, or its node-id entry exists) and
// whether the leader could not answer.
func (gc *blobGC) relinkOvertaken(spaceID, nodeID string, result *GCResult) (overtaken, unknown bool) {
	node, found, err := gc.store.GetNodeAuthoritative(spaceID, nodeID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: leader re-read after the re-link failed", "node_id", nodeID)
		return false, true
	}
	if !found || node.Trashed {
		return true, false
	}
	_, entry, err := gc.store.GetTrashAuthoritative(spaceID, nodeID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanNodes: trash re-read after the re-link failed", "node_id", nodeID)
		return false, true
	}
	return entry, false
}

// unlinkRelink removes the name the reaper just linked while it still maps
// to the node, at the revision read right before each write. A direct read
// that does not show the name may trail the reaper's own link: the leader
// decides, and a trailing read is retried.
func (gc *blobGC) unlinkRelink(spaceID, parentID, name, nodeID string) error {
	err := errors.New("kvfs: the take-back's reads kept trailing the link")
	for attempt := 0; attempt < 5; attempt++ {
		children, rev, gerr := gc.store.GetChildren(spaceID, parentID)
		if gerr != nil {
			return gerr
		}
		if children[name] != nodeID {
			holder, listed, cerr := gc.store.ConfirmChildAuthoritative(spaceID, parentID, name)
			if cerr != nil {
				return cerr
			}
			if !listed || holder != nodeID {
				return nil
			}
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if err = gc.store.PutChildren(spaceID, parentID, withoutChild(children, name, nodeID), rev); err == nil {
			return nil
		}
		if !errors.Is(err, ErrCASConflict) {
			return err
		}
	}
	return err
}

// withoutChild copies a children map without one name, when that name maps to the node.
func withoutChild(children ChildMap, name, nodeID string) ChildMap {
	out := make(ChildMap, len(children))
	for k, v := range children {
		if k == name && v == nodeID {
			continue
		}
		out[k] = v
	}
	return out
}

func (gc *blobGC) countOrphanNode(result *GCResult, action string) {
	GCOrphanNodes.WithLabelValues(gc.opts.BucketPrefix, action).Inc()
	switch action {
	case "first_seen":
		result.OrphanNodesSeen++
	case "would_relink":
		result.OrphanNodesWouldRelink++
	case "relinked":
		result.OrphanNodesRelinked++
	}
}

// reconcileOrphanVersions deletes version entries whose file is gone at the
// leader and whose node no trash entry names at the leader, both read again
// right before the verdict; the version blob is left to the next sweep's
// reference set. Dry-run only counts.
func (gc *blobGC) reconcileOrphanVersions(ctx context.Context, spaceID string, result *GCResult) {
	if ctx.Err() != nil {
		return
	}
	versions, err := gc.store.ListVersionsBySpace(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanVersions: list versions failed; skipping the space this cycle", "space_id", spaceID)
		return
	}
	nodes, err := gc.store.ListNodesBySpace(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanVersions: list nodes failed; skipping the space this cycle", "space_id", spaceID)
		return
	}
	live := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		live[n.ID] = struct{}{}
	}
	var candidates []*VersionEntry
	for _, v := range versions {
		if ctx.Err() != nil {
			return
		}
		if _, ok := live[v.NodeID]; ok {
			continue
		}
		_, found, err := gc.store.GetNodeAuthoritative(spaceID, v.NodeID)
		if err != nil {
			gc.countError(result, err, "gc: reconcileOrphanVersions: leader confirm failed; keeping the version this cycle", "node_id", v.NodeID)
			continue
		}
		if found {
			continue // listing lag: the node exists
		}
		candidates = append(candidates, v)
	}
	if len(candidates) == 0 {
		return
	}
	// One trash listing after the node confirms: a delete that removed its
	// node before the confirm had written its entry before that, so the
	// listing carries it; a delete whose entry lands after this listing still
	// had its node at the confirm.
	trash, err := gc.store.ListTrash(spaceID)
	if err != nil {
		gc.countError(result, err, "gc: reconcileOrphanVersions: list trash failed; keeping the versions this cycle", "space_id", spaceID)
		return
	}
	byNode := make(map[string][]*TrashEntry)
	for _, t := range trash {
		byNode[t.NodeID] = append(byNode[t.NodeID], t)
	}
	for _, v := range candidates {
		if ctx.Err() != nil {
			return
		}
		spared, unknown := false, false
		for _, t := range byNode[v.NodeID] {
			_, found, err := gc.store.GetTrashAuthoritative(spaceID, t.Key)
			if err != nil {
				gc.countError(result, err, "gc: reconcileOrphanVersions: trash leader read failed; keeping the version this cycle", "node_id", v.NodeID)
				unknown = true
				break
			}
			if found {
				spared = true
				break
			}
		}
		if unknown {
			continue
		}
		if !spared {
			// Read again at the leader in the order a restore cannot satisfy: it
			// writes the node before its entry goes, so a node still absent after
			// the entry check stayed gone; a fresh delete's entry sits under the
			// node-id key.
			_, nodeBack, err := gc.store.GetNodeAuthoritative(spaceID, v.NodeID)
			if err != nil {
				gc.countError(result, err, "gc: reconcileOrphanVersions: leader re-read failed; keeping the version this cycle", "node_id", v.NodeID)
				continue
			}
			_, entryBack, err := gc.store.GetTrashAuthoritative(spaceID, v.NodeID)
			if err != nil {
				gc.countError(result, err, "gc: reconcileOrphanVersions: trash leader read failed; keeping the version this cycle", "node_id", v.NodeID)
				continue
			}
			spared = nodeBack || entryBack
		}
		if spared {
			gc.countOrphanVersion(result, "spared")
			continue
		}
		if gc.opts.OrphanVersionReaperDryRun() {
			gc.countOrphanVersion(result, "would_delete")
			gc.log.Info().Str("space_id", spaceID).Str("node_id", v.NodeID).Str("version_key", v.Key).Msg("gc: would delete orphan version (dry-run)")
			continue
		}
		if err := gc.store.DeleteVersion(spaceID, v.NodeID, v.Key); err != nil {
			gc.countError(result, err, "gc: reconcileOrphanVersions: version delete failed", "node_id", v.NodeID)
			continue
		}
		gc.countOrphanVersion(result, "deleted")
		gc.log.Info().Str("space_id", spaceID).Str("node_id", v.NodeID).Str("version_key", v.Key).Msg("gc: deleted orphan version")
	}
}

func (gc *blobGC) countOrphanVersion(result *GCResult, action string) {
	GCOrphanVersions.WithLabelValues(gc.opts.BucketPrefix, action).Inc()
	switch action {
	case "would_delete":
		result.OrphanVersionsWouldDelete++
	case "deleted":
		result.OrphanVersionsDeleted++
	case "spared":
		result.OrphanVersionsSpared++
	}
}
