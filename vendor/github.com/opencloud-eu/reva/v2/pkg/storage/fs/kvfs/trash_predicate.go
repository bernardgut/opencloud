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

// Destruction of trashed content is decided at the stream leader after the claim: a purge or an
// empty-recycle destroys a blob, a node or a children map only when the entry's node is not live
// and linked in the tree and no newer entry owns the node, and only after it marked the node's
// record under CAS with its own token (created marked for a file, whose record went with its
// delete), so a restore's record write and the destruction never interleave and a purge's revert
// never touches a mark another purge holds. The purge paths, the file restore's retry
// and the trash reconciler share the liveness predicate.

import (
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
)

// Reasons a purge or an empty-recycle left a claimed item undestroyed: the label set of
// kvfs_trash_purge_skipped_total.
const (
	skipLiveLinkedYoung = "live-linked-young"
	skipLiveLinkedStale = "live-linked-stale"
	skipLeaderError     = "leader-error"
	skipChildReparented = "child-reparented"
	skipRetrashed       = "re-trashed"
	skipRestoreInFlight = "restore-in-flight"
)

var trashPurgeSkipReasons = []string{skipLiveLinkedYoung, skipLiveLinkedStale, skipLeaderError, skipChildReparented, skipRetrashed, skipRestoreInFlight}

// errRecordAppeared reports a file record created by a restore between the leader read and the
// purge's mark.
var errRecordAppeared = errors.New("kvfs: a restore wrote the record under the purge")

// errPurgeCreated reports, from a revert's CAS closure, a record a purge created: it is removed,
// not un-marked.
var errPurgeCreated = errors.New("kvfs: the record was created by a purge")

// confirmTrashNodeAtLeader reports whether a trash entry's node is live and linked at the
// leader: present by GetNodeAuthoritative and listed under its own ParentID and Name by
// ConfirmChildAuthoritative. The node is returned when it exists, linked or not.
func confirmTrashNodeAtLeader(store MetadataStore, spaceID, nodeID string) (*NodeEntry, bool, error) {
	node, found, err := store.GetNodeAuthoritative(spaceID, nodeID)
	if err != nil || !found {
		return nil, false, err
	}
	childID, listed, err := store.ConfirmChildAuthoritative(spaceID, node.ParentID, node.Name)
	if err != nil {
		return node, false, err
	}
	return node, listed && childID == nodeID, nil
}

// purgeSkip is the outcome of a guard that left a claimed item undestroyed; err is set only for
// a leader read that failed.
type purgeSkip struct {
	reason string
	err    error
}

// guardClaimedTrash runs between the claim and any destruction; listed holds the space's other
// trash entries. A nil skip means destroy: the node's record is marked, and unmark reverts the
// mark when the destruction aborts, leaving the record trashed. Otherwise the entry was re-armed
// where the rule says so (young, an unreadable leader, a restore in flight) and the skip was
// counted and logged with the node id. A live and linked node older than the GC minimum age is
// a restore that completed except for its entry delete: the claim already dropped that entry.
func (d *kvfsDriver) guardClaimedTrash(op string, item *TrashEntry, listed trashListing) (unmark func(), skip *purgeSkip) {
	leaderNode, liveLinked, err := confirmTrashNodeAtLeader(d.store, item.SpaceID, item.NodeID)
	if err != nil {
		d.rearmTrash(op, item)
		return nil, d.countSkip(op, item, skipLeaderError, err)
	}
	if liveLinked {
		return nil, d.liveLinkedSkip(op, item)
	}
	// Before the mark, so the common re-trashed item is never marked.
	if skip := d.retrashedSkip(op, item, listed, nil); skip != nil {
		return nil, skip
	}
	mark, merr := d.markForPurge(item, leaderNode)
	switch {
	case merr == nil:
	case merr == errRecordAppeared:
		d.rearmTrash(op, item)
		return nil, d.countSkip(op, item, skipRestoreInFlight, nil)
	default:
		d.rearmTrash(op, item)
		return nil, d.countSkip(op, item, skipLeaderError, merr)
	}
	// With the mark in place no restore makes the node live again, so the leader's view is
	// final: a link a restore landed before the mark, or a newer delete's entry under the node
	// id (restored and deleted again before the mark), each owns the content.
	_, linkedNow, cerr := confirmTrashNodeAtLeader(d.store, item.SpaceID, item.NodeID)
	if cerr != nil {
		mark.revert()
		d.rearmTrash(op, item)
		return nil, d.countSkip(op, item, skipLeaderError, cerr)
	}
	if linkedNow {
		linked, rerr := mark.revert()
		if rerr != nil {
			d.rearmTrash(op, item)
			return nil, d.countSkip(op, item, skipLeaderError, rerr)
		}
		if linked {
			return nil, d.liveLinkedSkip(op, item)
		}
		// The restore read the mark and took its name back: the item is in the trash again.
		d.rearmTrash(op, item)
		return nil, d.countSkip(op, item, skipRestoreInFlight, nil)
	}
	if skip := d.retrashedSkip(op, item, listed, mark); skip != nil {
		return nil, skip
	}
	return func() { mark.revertAfterAbort() }, nil
}

// retrashedSkip keeps content a newer delete re-trashed under the node id since the claim or an
// older entry under another key still names; a mark already written is reverted.
func (d *kvfsDriver) retrashedSkip(op string, item *TrashEntry, listed trashListing, mark *purgeMark) *purgeSkip {
	_, found, gerr := d.store.GetTrashAuthoritative(item.SpaceID, item.NodeID)
	if gerr != nil {
		if mark != nil {
			mark.revert()
		}
		d.rearmTrash(op, item)
		return d.countSkip(op, item, skipLeaderError, gerr)
	}
	if found || listed.namesNode(item) {
		if mark != nil {
			mark.revert()
		}
		return d.countSkip(op, item, skipRetrashed, nil)
	}
	return nil
}

// liveLinkedSkip keeps a live and linked item: a young entry is re-armed, a stale one was a
// completed restore's leftover that the claim finished.
func (d *kvfsDriver) liveLinkedSkip(op string, item *TrashEntry) *purgeSkip {
	cutoff := time.Now().Add(-d.opts.GCMinAgeDuration())
	if time.Unix(item.DeletionTime, 0).After(cutoff) {
		d.rearmTrash(op, item)
		return d.countSkip(op, item, skipLiveLinkedYoung, nil)
	}
	return d.countSkip(op, item, skipLiveLinkedStale, nil)
}

// purgeMark is a record one purge marked for destruction, named by its token; created so marked
// when the store held none.
type purgeMark struct {
	d          *kvfsDriver
	item       *TrashEntry
	token      string
	created    bool
	wasTrashed bool
}

// markForPurge marks the item's record purging and trashed under a leader-read CAS with this
// purge's token (a record another purge marked is re-marked: that purge crashed, or is about to
// yield and its revert then leaves the record alone), or creates it so marked when the store
// holds none (a file's record went with its delete; a record the leader read may have gone
// since): a restore's record write then fails its CAS or its create and reads the mark.
// errRecordAppeared reports a record created since the leader read. A write that answered an
// error is reverted where it landed.
func (d *kvfsDriver) markForPurge(item *TrashEntry, leaderNode *NodeEntry) (*purgeMark, error) {
	token := uuid.New().String()
	if leaderNode != nil {
		m := &purgeMark{d: d, item: item, token: token, wasTrashed: leaderNode.Trashed}
		err := d.putNodeAtLeaderCAS(item.SpaceID, item.NodeID, func(n *NodeEntry) error {
			if !n.Purging {
				m.wasTrashed = n.Trashed
			}
			n.Trashed, n.Purging, n.PurgeToken = true, true, token
			return nil
		})
		switch {
		case err == nil:
			return m, nil
		case errors.Cause(err) == ErrNodeNotFound:
		default:
			return nil, d.revertFailedMark(m, err)
		}
	}
	// The created record keeps the blob reference from the mark until the destruction or the
	// revert; the blob is unreferenced for the reads between the claim and the mark and, on a
	// yield, between the revert and the re-arm: a few reads each, as the claim always left.
	tombstone := item.Node
	tombstone.ID, tombstone.SpaceID, tombstone.Lock = item.NodeID, item.SpaceID, nil
	tombstone.Trashed, tombstone.Purging, tombstone.PurgeToken, tombstone.PurgeCreated = true, true, token, true
	m := &purgeMark{d: d, item: item, token: token, created: true}
	switch err := d.store.PutNode(&tombstone, 0); {
	case err == nil:
		return m, nil
	case errors.Cause(err) == ErrCASConflict:
		return nil, errRecordAppeared
	default:
		return nil, d.revertFailedMark(m, err)
	}
}

// revertFailedMark undoes a mark write that answered an error but landed, so the re-armed item
// stays restorable; the error goes back for the caller's skip. A marked record is reverted
// unconditionally (the revert writes only where the leader shows this purge's mark); a created
// one is removed when a leader read, retried while it fails, finds it carrying this token.
func (d *kvfsDriver) revertFailedMark(m *purgeMark, err error) error {
	if !m.created {
		m.revert()
		return err
	}
	for attempt := 0; attempt < 3; attempt++ {
		node, found, lerr := d.store.GetNodeAuthoritative(m.item.SpaceID, m.item.NodeID)
		if lerr == nil {
			if found && node.Purging && node.PurgeToken == m.token {
				m.revert()
			}
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
	d.log.Error().Err(err).Str("space_id", m.item.SpaceID).Str("node_id", m.item.NodeID).Msg("purge: the marked record could not be read back after a failed create; the item stays unrestorable until a purge completes")
	return err
}

// revert undoes this purge's mark after a yield or a failed write; a mark another purge holds by
// now is left alone. A record a purge created goes (this purge's own, or one it re-marked); a marked folder loses the mark and stays trashed
// unless its own parent lists it at the leader (a restore that read the mark took its name back
// and expects the item in the trash); a marked file is un-trashed (a file's record is never
// trashed otherwise). It reports whether the node is linked at the leader afterwards; a failed
// leader read leaves a folder's trashed state as the mark read it and is returned.
func (m *purgeMark) revert() (linked bool, err error) {
	d, item := m.d, m.item
	if m.created {
		return false, m.removeCreated()
	}
	_, linked, cerr := confirmTrashNodeAtLeader(d.store, item.SpaceID, item.NodeID)
	werr := d.putNodeAtLeaderCAS(item.SpaceID, item.NodeID, func(n *NodeEntry) error {
		if !n.Purging || n.PurgeToken != m.token {
			return errNoChange
		}
		if n.PurgeCreated {
			return errPurgeCreated
		}
		n.Purging, n.PurgeToken = false, ""
		n.Trashed = m.wasTrashed
		if n.Type != NodeTypeDir {
			n.Trashed = false
		} else if cerr == nil {
			n.Trashed = !linked
		}
		return nil
	})
	if werr == errPurgeCreated {
		// The record is gone with the mark: whatever listed it is not a live item.
		werr, linked = m.removeCreated(), false
	}
	if werr != nil && errors.Cause(werr) != ErrNodeNotFound {
		d.log.Error().Err(werr).Str("space_id", item.SpaceID).Str("node_id", item.NodeID).Msg("purge: failed to unmark the record; the item stays unrestorable until a purge completes")
		return linked, werr
	}
	if cerr != nil {
		d.log.Warn().Err(cerr).Str("space_id", item.SpaceID).Str("node_id", item.NodeID).Msg("purge: leader read failed while reverting the mark; the record keeps the trashed state the mark read")
		return false, cerr
	}
	return linked, nil
}

// revertAfterAbort undoes this purge's mark after a destruction that aborted: whatever the link,
// a folder stays trashed, since content may already be gone and the entry is re-armed.
func (m *purgeMark) revertAfterAbort() {
	d, item := m.d, m.item
	var err error
	if m.created {
		err = m.removeCreated()
	} else {
		err = d.putNodeAtLeaderCAS(item.SpaceID, item.NodeID, func(n *NodeEntry) error {
			if !n.Purging || n.PurgeToken != m.token {
				return errNoChange
			}
			if n.PurgeCreated {
				return errPurgeCreated
			}
			n.Purging, n.PurgeToken, n.Trashed = false, "", n.Type == NodeTypeDir
			return nil
		})
		if err == errPurgeCreated {
			err = m.removeCreated()
		}
	}
	if err != nil && errors.Cause(err) != ErrNodeNotFound {
		d.log.Error().Err(err).Str("space_id", item.SpaceID).Str("node_id", item.NodeID).Msg("purge: failed to unmark the record after an aborted destruction; the item stays unrestorable until a purge completes")
	}
}

// removeCreated deletes a record a purge created, at the revision read at the leader and only
// while it carries this purge's token.
func (m *purgeMark) removeCreated() error {
	d, item := m.d, m.item
	err := d.casRetryLoop("node", func() error {
		n, rev, found, err := d.store.GetNodeWithRevAtLeader(item.SpaceID, item.NodeID)
		if err != nil {
			return err
		}
		if !found || !n.Purging || n.PurgeToken != m.token {
			return nil
		}
		return d.store.DeleteNodeAt(item.SpaceID, item.NodeID, rev)
	})
	if err != nil {
		d.log.Error().Err(err).Str("space_id", item.SpaceID).Str("node_id", item.NodeID).Msg("purge: failed to remove the created record; the item stays unrestorable until a purge completes")
	}
	return err
}

// trashListing is a space's trash listing keyed by entry key.
type trashListing map[string]*TrashEntry

func listingOf(entries []*TrashEntry) trashListing {
	l := make(trashListing, len(entries))
	for _, e := range entries {
		l[e.Key] = e
	}
	return l
}

// namesNode reports whether an entry other than item names item's node.
func (l trashListing) namesNode(item *TrashEntry) bool {
	for key, e := range l {
		if key != item.Key && e.NodeID == item.NodeID {
			return true
		}
	}
	return false
}

// countSkip counts and logs one skipped destruction with the node id.
func (d *kvfsDriver) countSkip(op string, item *TrashEntry, reason string, err error) *purgeSkip {
	TrashPurgeSkipped.WithLabelValues(reason).Inc()
	ev := d.log.Info()
	if err != nil {
		ev = d.log.Warn().Err(err)
	}
	ev.Str("space_id", item.SpaceID).Str("trash_key", item.Key).Str("node_id", item.NodeID).Str("reason", reason).
		Msg(op + ": skipped destruction of a claimed trash item")
	return &purgeSkip{reason: reason, err: err}
}

// rearmTrash puts a claimed entry back create-only: a newer delete's entry under the same key
// wins (ErrCASConflict), so the re-arm never overwrites a fresher snapshot.
func (d *kvfsDriver) rearmTrash(op string, item *TrashEntry) {
	err := d.store.CreateTrash(item)
	switch {
	case err == nil:
	case errors.Cause(err) == ErrCASConflict:
		d.log.Info().Str("space_id", item.SpaceID).Str("trash_key", item.Key).Str("node_id", item.NodeID).Msg(op + ": a newer delete re-trashed the item, nothing to re-arm")
	default:
		d.log.Error().Err(err).Str("space_id", item.SpaceID).Str("trash_key", item.Key).Str("node_id", item.NodeID).Msg(op + ": failed to re-arm the claimed trash entry")
	}
}
