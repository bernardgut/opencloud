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

// Residue reconciliation: reaping nodes, blobs and sessions whose owning space is gone,
// and completing the teardown of space entries whose root node is gone.

import (
	"context"
	"errors"
	"time"
)

// reconcileResidue reaps data whose owning space no longer exists in
// oc-spaces. This covers crash-mid-DeleteStorageSpace and best-effort delete
// failures (deleteSpaceContents discards per-item errors), plus anything the
// identity-reaping pass above could not finish. It needs NO identity signal -
// a node/blob whose space is gone is unambiguously stale.
//
// Memory discipline mirrors the rest of GC: it never enumerates the whole
// system. Ghost spaces are discovered cheaply - from the S3 top-level prefix
// list and the already-loaded uploads slice - and each ghost is then cleaned
// with per-space (bounded) reads, so peak memory stays proportional to the
// largest single ghost space, not the total node count.
func (gc *blobGC) reconcileResidue(ctx context.Context, liveSpaceIDs map[string]struct{}, uploads []*UploadSession, cutoff time.Time, result *GCResult) {
	isLive := func(spaceID string) bool {
		_, ok := liveSpaceIDs[spaceID]
		return ok
	}

	// Discover ghost space IDs cheaply: S3 prefixes (one delimiter list) plus
	// any in-flight upload whose space is gone (uploads are already in memory).
	ghosts := map[string]struct{}{}
	prefixes, err := gc.blob.ListSpacePrefixes(ctx)
	if err != nil {
		gc.log.Error().Err(err).Msg("gc: residue sweep failed to list S3 space prefixes")
		GCErrors.Inc()
		result.Errors++
	}
	for _, sid := range prefixes {
		if sid != "" && !isLive(sid) {
			ghosts[sid] = struct{}{}
		}
	}
	for _, u := range uploads {
		if u.SpaceID != "" && !isLive(u.SpaceID) {
			ghosts[u.SpaceID] = struct{}{}
		}
	}

	for sid := range ghosts {
		if ctx.Err() != nil {
			return // sweep lease lost - stop before reaping another ghost space
		}
		gc.reapGhostSpace(ctx, sid, cutoff, result)
	}
}

// ghostResidueYoung reports whether any listed KV entry of the ghost space is
// newer than the cutoff. tryCreateSpace writes the space entry LAST, so young
// residue can be a space mid-creation (or a live write burst): wait a sweep.
func (gc *blobGC) ghostResidueYoung(spaceID string, cutoff time.Time) (bool, error) {
	nodes, err := gc.store.ListNodesBySpace(spaceID)
	if err != nil {
		return false, err
	}
	for _, n := range nodes {
		if time.Unix(0, n.MTime).After(cutoff) {
			return true, nil
		}
	}
	versions, err := gc.store.ListVersionsBySpace(spaceID)
	if err != nil {
		return false, err
	}
	for _, v := range versions {
		// SnapshotTime is write-stamped; MTime is client-settable content time.
		if v.SnapshotTime != 0 && time.Unix(0, v.SnapshotTime).After(cutoff) {
			return true, nil
		}
	}
	trash, err := gc.store.ListTrash(spaceID)
	if err != nil {
		return false, err
	}
	for _, t := range trash {
		if time.Unix(t.DeletionTime, 0).After(cutoff) {
			return true, nil
		}
	}
	ups, _, err := gc.store.ListUploadsBySpace(spaceID)
	if err != nil {
		return false, err
	}
	for _, u := range ups {
		if time.Unix(u.Expires-int64(uploadSessionTTL/time.Second), 0).After(cutoff) {
			return true, nil
		}
	}
	return false, nil
}

// reapGhostSpace removes all KV metadata and S3 blobs for a single space that
// no longer exists in oc-spaces. All reads are per-space (bounded). The ghost
// verdict comes from a listing a replica may serve stale, so it is confirmed
// at the leader first, and young residue waits a sweep: tryCreateSpace writes
// the space entry LAST, so a space mid-creation has nodes and children before
// oc-spaces knows it. The S3 blob delete honours the age cutoff as a second belt.
func (gc *blobGC) reapGhostSpace(ctx context.Context, spaceID string, cutoff time.Time, result *GCResult) {
	if ctx.Err() != nil {
		return // sweep lease lost - do not begin reaping this ghost space
	}
	if _, found, err := gc.store.GetSpaceAuthoritative(spaceID); err != nil {
		gc.log.Warn().Err(err).Str("space_id", spaceID).Msg("gc: ghost leader confirm failed; skipping space this sweep")
		GCErrors.Inc()
		result.Errors++
		return
	} else if found {
		gc.log.Warn().Str("space_id", spaceID).Msg("gc: ghost verdict refuted at the leader; skipping space")
		return
	}
	if young, err := gc.ghostResidueYoung(spaceID, cutoff); err != nil {
		gc.log.Warn().Err(err).Str("space_id", spaceID).Msg("gc: ghost residue age check failed; skipping space this sweep")
		GCErrors.Inc()
		result.Errors++
		return
	} else if young {
		gc.log.Info().Str("space_id", spaceID).Msg("gc: ghost residue younger than the cutoff; skipping space this sweep")
		return
	}
	dryRun := gc.opts.GCDryRun

	delKey := func() {
		if dryRun {
			result.WouldDelete++
			GCWouldDelete.Inc()
			return
		}
		result.ResidueKeysDeleted++
		GCResidueKeysDeleted.Inc()
	}

	if nodes, err := gc.store.ListNodesBySpace(spaceID); err == nil {
		for _, n := range nodes {
			if ctx.Err() != nil {
				return // fenced mid-ghost - stop deleting KV entries
			}
			if !dryRun {
				gc.store.DeleteNode(n.SpaceID, n.ID)
				if n.Type == NodeTypeDir {
					gc.store.DeleteChildren(n.SpaceID, n.ID)
				}
			}
			delKey()
		}
	} else {
		gc.log.Warn().Err(err).Str("space_id", spaceID).Msg("gc: residue sweep failed to list nodes for ghost space")
	}
	if versions, err := gc.store.ListVersionsBySpace(spaceID); err == nil {
		for _, v := range versions {
			if ctx.Err() != nil {
				return
			}
			if !dryRun {
				gc.store.DeleteVersion(v.SpaceID, v.NodeID, v.Key)
			}
			delKey()
		}
	} else {
		gc.log.Warn().Err(err).Str("space_id", spaceID).Msg("gc: residue sweep failed to list versions for ghost space")
	}
	if trash, err := gc.store.ListTrash(spaceID); err == nil {
		for _, t := range trash {
			if ctx.Err() != nil {
				return
			}
			if !dryRun {
				gc.store.DeleteTrash(t.SpaceID, t.Key, 0)
			}
			delKey()
		}
	} else {
		gc.log.Warn().Err(err).Str("space_id", spaceID).Msg("gc: residue sweep failed to list trash for ghost space")
	}
	if ups, _, err := gc.store.ListUploadsBySpace(spaceID); err == nil {
		for _, u := range ups {
			if ctx.Err() != nil {
				return
			}
			if !dryRun {
				if u.S3MultipartID != "" {
					// The session goes with its space either way; a failed
					// abort leaves parts behind for the runbook's manual cleanup.
					if err := gc.blob.AbortMultipartUpload(ctx, BlobKey(u.SpaceID, u.BlobID), u.S3MultipartID); err != nil {
						MultipartAbortFailures.WithLabelValues("ghost-reap").Inc()
						gc.log.Warn().Err(err).Str("session_id", u.ID).Str("multipart_id", u.S3MultipartID).Msg("gc: ghost reap failed to abort the session's multipart upload; dropping the session, its parts remain")
					}
				}
				gc.store.DeleteUpload(u.ID)
				if gc.uploadCache != nil {
					if err := gc.uploadCache.Drop(u.ID); err != nil {
						gc.log.Warn().Err(err).Str("session_id", u.ID).Msg("gc: ghost reap failed to drop staged upload bytes")
					}
				}
			}
			delKey()
		}
	} else {
		gc.log.Warn().Err(err).Str("space_id", spaceID).Msg("gc: residue sweep failed to list uploads for ghost space")
	}

	// Bulk-reap every S3 object under the ghost prefix (age-gated). This
	// covers both node-referenced blobs and any blob whose node delete already
	// succeeded - the whole prefix belongs to a space that no longer exists.
	blobs, err := gc.blob.ListBlobs(ctx, spaceID+"/")
	if err != nil {
		gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: residue sweep failed to list blobs for ghost space")
		GCErrors.Inc()
		result.Errors++
		return
	}
	for _, b := range blobs {
		if ctx.Err() != nil {
			return // fenced mid-ghost - stop deleting blobs
		}
		if !b.LastModified.IsZero() && b.LastModified.After(cutoff) {
			continue // too young - never reap an in-flight provision
		}
		if dryRun {
			result.WouldDelete++
			GCWouldDelete.Inc()
			gc.log.Info().Str("key", b.Key).Msg("gc: would reap residual blob of deleted space (dry-run)")
			continue
		}
		if err := gc.blob.Delete(ctx, b.Key); err != nil {
			gc.log.Error().Err(err).Str("key", b.Key).Msg("gc: failed to delete residual blob")
			GCErrors.Inc()
			result.Errors++
			continue
		}
		result.ResidueBlobsDeleted++
		GCResidueBlobsDeleted.Inc()
	}
	if !dryRun && (result.ResidueKeysDeleted > 0 || result.ResidueBlobsDeleted > 0) {
		gc.log.Info().Str("space_id", spaceID).Msg("gc: reaped residue of a deleted space")
	}
}

// checkSpaceRoot reports a listed space whose root node is gone: a teardown
// that failed after the root delete left the entry behind, hidden from space
// listings and blocking its owner's next CreateHome. GetNode confirms the
// miss at the leader, so a lagging replica never reports a live space. Once
// the entry is older than the cutoff the teardown is completed through
// reapSpace (contents first, then the entry); a younger entry waits a sweep.
func (gc *blobGC) checkSpaceRoot(ctx context.Context, space *SpaceEntry, cutoff time.Time, result *GCResult) {
	_, _, err := gc.store.GetNode(space.ID, space.RootID)
	if err == nil {
		return
	}
	if !errors.Is(err, ErrNodeNotFound) {
		gc.log.Warn().Err(err).Str("space_id", space.ID).Msg("gc: root node check failed; skipping space this sweep")
		GCErrors.Inc()
		result.Errors++
		return
	}
	mtime := time.Unix(0, space.MTime)
	result.RootlessSpaces++
	GCRootlessSpaces.Inc()
	gc.log.Warn().
		Str("space_id", space.ID).
		Str("type", space.Type).
		Str("owner", space.Owner).
		Dur("age", time.Since(mtime)).
		Msg("gc: space entry has no root node (teardown failed after the root delete)")
	if mtime.After(cutoff) {
		return // a teardown may still be in flight: wait a sweep
	}
	if gc.opts.GCDryRun {
		result.WouldDelete++
		GCWouldDelete.Inc()
		gc.log.Info().Str("space_id", space.ID).Msg("gc: would complete the teardown of a root-less space (dry-run)")
		return
	}
	if gc.reapSpace == nil {
		return // no deletion path wired (unit context)
	}
	if err := gc.reapSpace(ctx, space.ID, space.RootID); err != nil {
		gc.log.Error().Err(err).Str("space_id", space.ID).Msg("gc: failed to complete the teardown of a root-less space")
		GCErrors.Inc()
		result.Errors++
		return
	}
	result.RootlessSpacesRepaired++
	GCRootlessSpacesRepaired.Inc()
	gc.log.Info().
		Str("space_id", space.ID).
		Str("type", space.Type).
		Str("owner", space.Owner).
		Msg("gc: completed the teardown of a root-less space")
}
