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
	"path"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/pkg/errors"

	ctxpkg "github.com/opencloud-eu/reva/v2/pkg/ctx"
	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/opencloud-eu/reva/v2/pkg/events"
)

// defaultMoveLinkFailHook and defaultMoveRevertFailHook seed the move seams
// in New. Nil unless a test harness sets them before driver construction.
var defaultMoveLinkFailHook, defaultMoveRevertFailHook func() error

// Move changes the path of a resource.
func (d *kvfsDriver) Move(ctx context.Context, oldRef, newRef *provider.Reference) error {
	// Phase 1: Validate (read-only, no mutations)

	if err := d.refuseTrashed(oldRef); err != nil {
		return err
	}
	spaceID, nodeID, node, _, err := d.resolveAndAuthorize(ctx, oldRef, func(rp *provider.ResourcePermissions) bool { return rp.Move })
	if err != nil {
		return err
	}

	if node.ParentID == "" {
		return errtypes.BadRequest("cannot move space root")
	}

	if err := d.checkNodeLock(ctx, node); err != nil {
		return err
	}

	oldParentID, oldName, originListed, err := d.moveOrigin(ctx, oldRef, spaceID, node)
	if err != nil {
		return err
	}

	destSpaceID, destParentNode, newName, err := d.resolveParent(ctx, newRef)
	if err != nil {
		return err
	}
	newParentID := destParentNode.ID

	if destSpaceID != spaceID {
		return errtypes.BadRequest("cross-space move is not supported")
	}
	sameTarget := newParentID == oldParentID && newName == oldName
	linkOnly := false
	if sameTarget {
		// The target is the origin: a move onto its own name when the leader
		// lists it there (a node record that names something else is mended
		// by the write below), else the retry of a move whose link never
		// landed.
		if originListed {
			listedID, listed, err := d.store.ConfirmChildAuthoritative(spaceID, newParentID, newName)
			if err != nil {
				MoveLinkConfirmFailures.Inc()
				return errors.Wrap(err, "kvfs: Move: link confirm failed")
			}
			if listed && listedID == nodeID {
				if node.ParentID == newParentID && node.Name == newName {
					return nil
				}
			} else {
				// The leader does not list the target: a link completes the move;
				// a record that names something else is written as well.
				originListed = false
				linkOnly = node.ParentID == newParentID && node.Name == newName
			}
		} else {
			linkOnly = true
		}
	}

	drp := d.assemblePermissions(ctx, spaceID, destParentNode)
	if node.Type == NodeTypeDir {
		if !drp.CreateContainer {
			if drp.Stat {
				return errtypes.PermissionDenied(newRef.String())
			}
			return errtypes.NotFound(newRef.String())
		}
	} else {
		if !drp.InitiateFileUpload {
			if drp.Stat {
				return errtypes.PermissionDenied(newRef.String())
			}
			return errtypes.NotFound(newRef.String())
		}
	}

	// Phase 2: Mutate. Order: node, add to the new parent, remove from the old
	// one. A crash or a failed write between the steps leaves the node pointing
	// at the new parent while an old listing still names it; the sweep removes
	// a listing only once the node's own parent lists it at the leader, so the
	// node stays reachable until this move is retried or completed.
	//
	// Detached commit context so client/gateway cancellation between the
	// three CAS steps can't leave the node in both parents. See
	// [kvfsDriver.commitPhase] for the contract.
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	// The node keeps its date and etag: its content is unchanged, and the parents' propagation
	// below is what tells clients about the move. A roll-forward skips the write: the node
	// already names the target. The record's prior names serve a failed link's revert.
	var prior NodeEntry
	if !linkOnly {
		if err := d.putNodeWithCAS(spaceID, nodeID, func(n *NodeEntry) {
			prior = *n
			n.ParentID = newParentID
			n.Name = newName
		}); err != nil {
			return err
		}
	}

	if err := d.updateChildrenWithCASCheck(spaceID, newParentID, func(children ChildMap) error {
		if hook := d.moveLinkFailHook; hook != nil {
			if err := hook(); err != nil {
				return err
			}
		}
		if existing, ok := children[newName]; ok && existing != nodeID {
			return errtypes.AlreadyExists(newName)
		}
		children[newName] = nodeID
		return nil
	}); err != nil {
		// A roll-forward has nothing to revert; a written record goes back to what it held.
		if !linkOnly {
			revertErr := d.putNodeWithCASCheck(spaceID, nodeID, func(n *NodeEntry) error {
				if hook := d.moveRevertFailHook; hook != nil {
					if err := hook(); err != nil {
						return err
					}
				}
				n.ParentID = prior.ParentID
				n.Name = prior.Name
				return nil
			})
			if revertErr != nil {
				d.log.Error().Err(revertErr).
					Str("space_id", spaceID).Str("node_id", nodeID).
					Msg("Move: failed to revert node metadata after children update failure")
			}
		}
		return err
	}

	// An origin the leader does not list has no name to remove: the listing
	// the failed move left behind is the sweep's to drop. The target's own
	// name is never removed.
	if originListed && !sameTarget {
		if err := d.updateChildrenWithCAS(spaceID, oldParentID, func(children ChildMap) {
			if children[oldName] == nodeID { // another node may have taken the name since
				delete(children, oldName)
			}
		}); err != nil {
			d.log.Warn().Err(err).
				Str("space_id", spaceID).Str("node_id", nodeID).
				Str("old_parent", oldParentID).Str("old_name", oldName).
				Msg("Move: failed to remove from old parent (listed twice; the sweep drops the entry the node's own parent and name do not cover)")
		}
	}

	// Phase 3: Propagate
	//
	// propagateTreeSize walks ancestors updating Size + MTime + ETag at every
	// level, which is what OpenCloud sync clients need to detect deep changes.
	// For same-parent rename, delta is zero but we still propagate so the
	// rename bubbles up to the space root as an etag change.

	switch {
	case !originListed:
		// The parent that holds the size is unknown (an id-only reference
		// named none, or the leader contradicted the direct listing): the
		// delta is skipped and counted rather than half applied, which would
		// over-count the root.
		MoveSizeDeltaSkipped.Inc()
		d.log.Warn().Str("space_id", spaceID).Str("node_id", nodeID).Str("old_parent", oldParentID).Msg("Move: the origin is not listed; a size delta the old listing holds was not moved")
		d.propagateTreeSize(commitCtx, spaceID, newParentID, 0)
	case newParentID == oldParentID:
		d.propagateTreeSize(commitCtx, spaceID, oldParentID, 0)
	default:
		d.propagateTreeSize(commitCtx, spaceID, oldParentID, -node.Size)
		d.propagateTreeSize(commitCtx, spaceID, newParentID, node.Size)
	}

	executant, _ := ctxpkg.ContextGetUser(ctx)
	d.publishEvent(commitCtx, func() interface{} {
		if executant == nil {
			return nil
		}
		return events.ItemMoved{
			SpaceOwner:   executant.Id,
			Executant:    executant.Id,
			Ref:          spaceRef(spaceID, nodeID),
			Owner:        executant.Id,
			OldReference: oldRef,
			Timestamp:    nowTimestamp(),
		}
	})

	return nil
}

// moveOrigin names the parent that lists the node and the name it holds
// there, and whether that listing was seen. The node's own parent is the
// origin while it lists the node: under its own name on a direct read, or
// under any name the leader confirms; a node a failed move left naming a
// target no listing holds is listed where the client's path resolves, the
// only listing a path reference can name. An id-only reference falls back
// to the node's own parent with listed false: no name to remove, no size to
// move from it.
func (d *kvfsDriver) moveOrigin(ctx context.Context, oldRef *provider.Reference, spaceID string, node *NodeEntry) (parentID, name string, listed bool, err error) {
	if children, _, err := d.store.GetChildren(spaceID, node.ParentID); err == nil {
		if children[node.Name] == node.ID {
			return node.ParentID, node.Name, true, nil
		}
		for heldName, id := range children {
			if id != node.ID || heldName == node.Name {
				continue
			}
			holder, ok, cerr := d.store.ConfirmChildAuthoritative(spaceID, node.ParentID, heldName)
			if cerr != nil {
				MoveLinkConfirmFailures.Inc()
				return "", "", false, errors.Wrap(cerr, "kvfs: Move: origin confirm failed")
			}
			if ok && holder == node.ID {
				return node.ParentID, heldName, true, nil
			}
		}
	}
	holder, listedAtLeader, err := d.store.ConfirmChildAuthoritative(spaceID, node.ParentID, node.Name)
	if err != nil {
		MoveLinkConfirmFailures.Inc()
		return "", "", false, errors.Wrap(err, "kvfs: Move: origin confirm failed")
	}
	if listedAtLeader && holder == node.ID {
		return node.ParentID, node.Name, true, nil
	}
	if path.Clean("/"+oldRef.GetPath()) == "/" {
		return node.ParentID, node.Name, false, nil
	}
	_, listingParent, pathName, err := d.resolveParent(ctx, oldRef)
	if err != nil {
		return "", "", false, err
	}
	return listingParent.ID, pathName, true, nil
}
