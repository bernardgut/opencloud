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

// A trash key names the node, so a delete retried after a crash overwrites its own entry.
// Entries written under random keys before that rule can share one node (and one blob): the
// sweep reduces such a group to one entry once the node is gone or unlinked at the leader, so a
// purge of either entry can never destroy the content the other one still names.

import (
	"context"
	"sort"
	"time"

	"github.com/pkg/errors"
)

// dedupeTrash drops redundant entries that share a node id (and a blob id, where the snapshot
// has one) once the node is gone or unlinked at the leader; a live and linked group is left to
// the per-entry stale rule. Entries younger than cutoff always survive; among older ones the
// newest DeletionTime wins, a same-second tie prefers the key equal to the node id, then the
// lexically smallest key. Returns the entries the per-entry pass still sees.
func (gc *blobGC) dedupeTrash(ctx context.Context, spaceID string, trash []*TrashEntry, cutoff time.Time, result *GCResult) []*TrashEntry {
	groups := make(map[string][]*TrashEntry)
	for _, t := range trash {
		k := t.NodeID + "\x00" + t.Node.BlobID
		groups[k] = append(groups[k], t)
	}
	removed := make(map[string]struct{})
	for _, group := range groups {
		if len(group) < 2 {
			continue
		}
		if ctx.Err() != nil {
			break // fenced mid-repair
		}
		nodeID := group[0].NodeID
		_, liveLinked, err := confirmTrashNodeAtLeader(gc.store, spaceID, nodeID)
		if err != nil {
			gc.countError(result, err, "gc: dedupeTrash: leader confirm failed; keeping the duplicate entries this cycle", "node_id", nodeID)
			continue
		}
		if liveLinked {
			continue // every entry is stale: the per-entry rule removes each with the leader's verdict
		}
		losers := trashDedupeLosers(group, cutoff)
		if len(losers) == 0 {
			continue
		}
		survivor := group[0].Key
		for _, loser := range losers {
			if gc.opts.GCDryRun {
				gc.log.Info().Str("space_id", spaceID).Str("trash_key", loser.Key).Str("node_id", nodeID).Str("survivor_key", survivor).
					Msg("gc: would remove duplicate trash entry (dry-run)")
				GCTrashDeduped.Inc()
				result.TrashDeduped++
				continue
			}
			// Deleted at the revision read now: a delete that re-armed the key
			// meanwhile wins the conflict and keeps its entry.
			fresh, rev, gerr := gc.store.GetTrash(spaceID, loser.Key)
			if gerr != nil {
				if errors.Cause(gerr) != ErrNotFound {
					gc.countError(result, gerr, "gc: dedupeTrash: trash read failed; keeping the duplicate entry", "trash_key", loser.Key)
				}
				continue
			}
			if fresh.DeletionTime != loser.DeletionTime || time.Unix(fresh.DeletionTime, 0).After(cutoff) {
				gc.log.Info().Str("space_id", spaceID).Str("trash_key", loser.Key).Msg("gc: duplicate trash entry re-armed since the listing; kept")
				continue
			}
			if err := gc.store.DeleteTrash(spaceID, loser.Key, rev); err != nil {
				if errors.Cause(err) == ErrCASConflict {
					gc.log.Info().Str("space_id", spaceID).Str("trash_key", loser.Key).Msg("gc: duplicate trash entry re-armed meanwhile; kept")
					continue
				}
				gc.countError(result, err, "gc: dedupeTrash: DeleteTrash failed; keeping the duplicate entry", "trash_key", loser.Key)
				continue
			}
			removed[loser.Key] = struct{}{}
			GCTrashDeduped.Inc()
			result.TrashDeduped++
			gc.log.Info().Str("space_id", spaceID).Str("trash_key", loser.Key).Str("node_id", nodeID).Str("survivor_key", survivor).
				Msg("gc: removed duplicate trash entry")
		}
	}
	if len(removed) == 0 {
		return trash
	}
	kept := make([]*TrashEntry, 0, len(trash)-len(removed))
	for _, t := range trash {
		if _, gone := removed[t.Key]; !gone {
			kept = append(kept, t)
		}
	}
	return kept
}

// trashDedupeLosers orders a group so its survivor comes first and returns the entries after
// it that are older than cutoff. Younger entries are never losers: they belong to a delete
// that may still be in its intent window and they name the same blob the survivor does.
func trashDedupeLosers(group []*TrashEntry, cutoff time.Time) []*TrashEntry {
	young := func(t *TrashEntry) bool { return time.Unix(t.DeletionTime, 0).After(cutoff) }
	sort.SliceStable(group, func(i, j int) bool {
		a, b := group[i], group[j]
		if young(a) != young(b) {
			return young(a)
		}
		if a.DeletionTime != b.DeletionTime {
			return a.DeletionTime > b.DeletionTime
		}
		if (a.Key == a.NodeID) != (b.Key == b.NodeID) {
			return a.Key == a.NodeID
		}
		return a.Key < b.Key
	})
	var losers []*TrashEntry
	for _, t := range group[1:] {
		if !young(t) {
			losers = append(losers, t)
		}
	}
	return losers
}
