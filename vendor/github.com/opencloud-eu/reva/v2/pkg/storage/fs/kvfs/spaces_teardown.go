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

// Space teardown: DeleteStorageSpace and the per-space content purge behind it.

import (
	"context"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"

	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/opencloud-eu/reva/v2/pkg/storagespace"
	"github.com/pkg/errors"
)

// DeleteStorageSpace deletes a storage space and all its contents.
func (d *kvfsDriver) DeleteStorageSpace(ctx context.Context, req *provider.DeleteStorageSpaceRequest) error {
	spaceID := req.GetId().GetOpaqueId()
	if spaceID == "" {
		return errtypes.BadRequest("missing space ID")
	}
	// The gateway sends composite IDs like "providerId$spaceId" - extract the raw space ID
	if parsed, err := storagespace.ParseID(spaceID); err == nil && parsed.SpaceId != "" {
		spaceID = parsed.SpaceId
	}

	space, _, err := d.store.GetSpace(spaceID)
	if err != nil {
		return err
	}

	// Detached commit context - recursive blob deletes + multipart aborts
	// in deleteSpaceContents can take time; client cancellation must not
	// interrupt the sweep. See [kvfsDriver.commitPhase].
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	if err := d.deleteSpaceContents(commitCtx, spaceID, space.RootID); err != nil {
		return err
	}

	return d.store.DeleteSpace(spaceID)
}

// deleteSpaceContents removes all nodes, blobs, trash, versions, and uploads
// belonging to a space. Called before deleting the space entry itself.
// Every listing runs before the first delete: listings are
// completeness-proven, so a failure means unseen entries that would leak
// once the space entry is gone, and failing before any write leaves the
// space whole for a retry. The root node goes last: a space entry whose
// root is gone is hidden from space listings and blocks its owner's next
// CreateHome, so the GC treats root-less entries as failed teardowns.
func (d *kvfsDriver) deleteSpaceContents(ctx context.Context, spaceID, rootID string) error {
	trashItems, err := d.store.ListTrash(spaceID)
	if err != nil {
		return errors.Wrap(err, "kvfs: space teardown failed to list trash")
	}
	versions, err := d.store.ListVersionsBySpace(spaceID)
	if err != nil {
		return errors.Wrap(err, "kvfs: space teardown failed to list versions")
	}
	uploads, _, err := d.store.ListUploadsBySpace(spaceID)
	if err != nil {
		return errors.Wrap(err, "kvfs: space teardown failed to list uploads")
	}

	if err := d.recursiveDeleteNodesAndBlobs(ctx, spaceID, rootID, 0); err != nil {
		return err
	}
	for _, t := range trashItems {
		if t.Node.Type == NodeTypeDir {
			// Trashed directories still have live nodes - clean them up
			if err := d.recursiveDeleteNodesAndBlobs(ctx, spaceID, t.NodeID, 0); err != nil {
				return err
			}
			d.store.DeleteNode(spaceID, t.NodeID)
			d.store.DeleteChildren(spaceID, t.NodeID)
		} else if t.Node.BlobID != "" {
			d.blob.Delete(ctx, BlobKey(spaceID, t.Node.BlobID))
		}
		d.store.DeleteTrash(spaceID, t.Key, 0)
	}
	for _, v := range versions {
		if v.BlobID != "" {
			d.blob.Delete(ctx, BlobKey(spaceID, v.BlobID))
		}
		d.store.DeleteVersion(v.SpaceID, v.NodeID, v.Key)
	}
	for _, u := range uploads {
		if u.S3MultipartID != "" {
			// A failed abort never stops the teardown; it is counted because
			// the parts outlive the session invisibly to the blob listings.
			if err := d.blob.AbortMultipartUpload(ctx, BlobKey(spaceID, u.BlobID), u.S3MultipartID); err != nil {
				MultipartAbortFailures.WithLabelValues("space-teardown").Inc()
				d.log.Warn().Err(err).Str("session_id", u.ID).Str("space_id", spaceID).Msg("kvfs: space teardown failed to abort a multipart upload")
			}
		}
		if u.BlobID != "" {
			d.blob.Delete(ctx, BlobKey(spaceID, u.BlobID))
		}
		d.store.DeleteUpload(u.ID)
		// Staged bytes are keyed by session, not by space: deleting the
		// session entry alone orphans them until the stream MaxAge.
		if err := d.uploadCache.Drop(u.ID); err != nil {
			d.log.Warn().Err(err).Str("session_id", u.ID).Msg("kvfs: space teardown failed to drop staged upload bytes")
		}
	}

	// WARNING: the root node must be the last key deleted; its failure must
	// surface so the caller keeps the space entry for a retry.
	if err := d.store.DeleteChildren(spaceID, rootID); err != nil {
		return errors.Wrap(err, "kvfs: space teardown failed to delete the root children")
	}
	if err := d.store.DeleteNode(spaceID, rootID); err != nil {
		return errors.Wrap(err, "kvfs: space teardown failed to delete the root node")
	}
	return nil
}
