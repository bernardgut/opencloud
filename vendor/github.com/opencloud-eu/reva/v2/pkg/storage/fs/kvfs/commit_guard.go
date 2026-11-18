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

// The late-commit guard: a session opened before a delete must not land its file under a folder
// that is in the trash or gone by the time it commits.

import (
	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

const (
	commitRefusedParentTrashed = "parent_trashed"
	commitRefusedParentMissing = "parent_missing"
)

var (
	commitRefusalReasons   = []string{commitRefusedParentTrashed, commitRefusedParentMissing}
	commitRefusalProtocols = []string{"tus", "simple"}
)

// refuseLateCommit refuses a commit whose parent is in the trash or gone before anything is
// linked. The trash walk confirms a mark against the parent's listing, so a stale mark on a live
// folder is not a refusal, and a trashed verdict is read again at the leader before it discards
// the session: a replica trailing a restore shows the mark set and the name absent. A parent that
// is not a folder is a precondition failure.
func (d *kvfsDriver) refuseLateCommit(spaceID, parentID, protocol, sessionID string) error {
	trashed, err := d.inTrash(spaceID, parentID)
	if err != nil {
		return err
	}
	if trashed {
		if trashed, err = d.inTrashAtLeader(spaceID, parentID); err != nil {
			return err
		}
	}
	if trashed {
		return d.countCommitRefusal(spaceID, parentID, protocol, sessionID, commitRefusedParentTrashed, errtypes.NotFound("kvfs: the parent folder is in the trash"))
	}
	// The parent's existence is the leader's to answer: a replica that still
	// holds a purged folder would let the file land under it.
	parent, found, err := d.store.GetNodeAtLeader(spaceID, parentID)
	if err != nil {
		return err
	}
	if !found {
		return d.countCommitRefusal(spaceID, parentID, protocol, sessionID, commitRefusedParentMissing, errtypes.NotFound("kvfs: the parent folder is gone"))
	}
	if parent.Type != NodeTypeDir {
		return errtypes.PreconditionFailed("kvfs: the parent is not a folder")
	}
	return nil
}

// inTrashAtLeader is the trash walk with every read at the stream leader.
func (d *kvfsDriver) inTrashAtLeader(spaceID, nodeID string) (bool, error) {
	for depth := 0; nodeID != "" && depth <= resolveMaxDeleteDepth(d.opts); depth++ {
		node, found, err := d.store.GetNodeAuthoritative(spaceID, nodeID)
		if err != nil {
			return false, err
		}
		if !found {
			return false, nil
		}
		if node.Trashed {
			holder, listed, err := d.store.ConfirmChildAuthoritative(spaceID, node.ParentID, node.Name)
			if err != nil {
				return false, err
			}
			if !listed || holder != node.ID {
				return true, nil
			}
		}
		nodeID = node.ParentID
	}
	return false, nil
}

func (d *kvfsDriver) countCommitRefusal(spaceID, parentID, protocol, sessionID, reason string, refusal error) error {
	UploadCommitRefused.WithLabelValues(reason, protocol).Inc()
	d.log.Warn().Str("space_id", spaceID).Str("parent_id", parentID).Str("protocol", protocol).Str("session_id", sessionID).Str("reason", reason).
		Msg("kvfs: commit refused, parent trashed or missing")
	return refusal
}
