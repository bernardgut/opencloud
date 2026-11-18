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

// The version restore: the head switch under the CAS retry loop with
// per-attempt re-reads, the replaced head kept as a version, the restored
// entry left listed.

import (
	"context"
	stderrors "errors"
	"fmt"
	"time"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"
	"github.com/google/uuid"
	"github.com/pkg/errors"

	ctxpkg "github.com/opencloud-eu/reva/v2/pkg/ctx"
	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
)

// errRestoreExhausted is the restore's exhaustion answer: every attempt met
// a concurrent head write. It is the 500 class, as the overwrite's
// exhaustion is; a precondition status would assert a client condition the
// request never sent.
var errRestoreExhausted = errors.New("kvfs: version restore failed after max CAS retries")

// RestoreRevision makes a version the file's content again. The head names a
// fresh blob copied from the version's before any head write, so a trim of
// the restored entry plus a sweep inside the restore can reclaim the entry's
// blob without touching the head. Every attempt re-reads the entry, the head
// and the lock, keeps the head it meets as a version unless the previous
// attempt kept the same content, and writes the head at the revision it
// read. The restored entry stays listed.
func (d *kvfsDriver) RestoreRevision(ctx context.Context, ref *provider.Reference, key string) error {
	nodeRef, err := versionOwnerRef(ref, key)
	if err != nil {
		return err
	}
	spaceID, nodeID, authNode, _, err := d.resolveAndAuthorize(ctx, nodeRef, func(rp *provider.ResourcePermissions) bool { return rp.RestoreFileVersion })
	if err != nil {
		return err
	}
	lockID, _ := ctxpkg.ContextGetLockID(ctx)
	if err := checkLockID(lockID, authNode); err != nil {
		return err
	}
	version, err := d.lookupVersion(spaceID, nodeID, key)
	if err != nil {
		return err
	}
	// Detached commit context: the head switch, propagation and trim survive a
	// cancelled request. See [kvfsDriver.commitPhase].
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	headBlobID, err := d.mintRestoreBlob(commitCtx, spaceID, key, version)
	if err != nil {
		return err
	}
	var (
		metBlob     string
		metBlobSet  bool // the sentinel is a flag: an empty head is content and is kept
		sizeDelta   int64
		parentID    string
		headWritten bool // a head write whose answer was lost may have landed
	)
	err = d.casRetryLoop("restore", func() error {
		if _, err := d.lookupVersion(spaceID, nodeID, key); err != nil {
			return err // trimmed meanwhile: NotFound, nothing moves
		}
		node, rev, err := d.store.GetNode(spaceID, nodeID)
		if err != nil {
			return err
		}
		if err := checkLockID(lockID, node); err != nil {
			return err
		}
		if !d.opts.DisableVersioning && !(metBlobSet && node.BlobID == metBlob) {
			if err := d.putVersion(commitCtx, "restore", snapshotOf(node)); err != nil {
				return err
			}
		}
		metBlob, metBlobSet = node.BlobID, true
		sizeDelta = version.Size - node.Size
		parentID = node.ParentID
		now := time.Now().UnixNano()
		node.BlobID, node.BlobSize, node.Size, node.Checksum = headBlobID, version.BlobSize, version.Size, version.Checksum
		node.MTime, node.ETag = now, calculateEtag(nodeID, now)
		if err := d.store.PutNode(node, rev); err != nil {
			headWritten = err != ErrCASConflict
			return err
		}
		return nil
	})
	if err != nil {
		if !headWritten {
			d.discardMintedBlob(commitCtx, spaceID, headBlobID)
		}
		return d.restoreRefusal(err)
	}
	d.propagateTreeSize(commitCtx, spaceID, parentID, sizeDelta)
	// Trim after the head commit and never the restored entry: it stays listed.
	if !d.opts.DisableVersioning {
		d.trimVersions(commitCtx, spaceID, nodeID, version.Key)
	}
	return nil
}

// mintRestoreBlob copies the version's blob to a fresh id. A blob minted
// inside the restore is younger than the GC cutoff, so no sweep inside the
// restore's window can select it, whatever happens to the entry's own blob.
// An empty version has no blob and mints none.
func (d *kvfsDriver) mintRestoreBlob(ctx context.Context, spaceID, key string, v *VersionEntry) (string, error) {
	if v.BlobID == "" {
		return "", nil
	}
	dst := uuid.New().String()
	err := d.blob.Copy(ctx, BlobKey(spaceID, v.BlobID), BlobKey(spaceID, dst))
	switch {
	case err == nil:
		return dst, nil
	case errors.Is(err, ErrNotFound):
		VersionWriteRefusals.WithLabelValues("restore", "entry-gone").Inc()
		d.log.Warn().Str("node_id", v.NodeID).Str("version_key", v.Key).Msg("kvfs: version restore refused - the version's blob is gone")
		return "", errtypes.NotFound(key)
	}
	VersionWriteRefusals.WithLabelValues("restore", "copy-failed").Inc()
	d.log.Warn().Err(err).Str("node_id", v.NodeID).Str("version_key", v.Key).Msg("kvfs: version restore refused - copy of the version's blob failed")
	return "", fmt.Errorf("kvfs: copy version %q of node %s: %w", v.Key, v.NodeID, err)
}

// discardMintedBlob removes the copy of a refused restore; nothing names it.
// Best effort: a blob left behind is young and unreferenced, and the sweep
// past the cutoff removes it.
func (d *kvfsDriver) discardMintedBlob(ctx context.Context, spaceID, blobID string) {
	if blobID == "" {
		return
	}
	if err := d.blob.Delete(ctx, BlobKey(spaceID, blobID)); err != nil {
		d.log.Warn().Err(err).Str("blob_id", blobID).Msg("kvfs: failed to delete the minted blob of a refused restore - leaving for GC")
	}
}

// restoreRefusal counts a refused restore by reason and names the exhaustion
// case.
func (d *kvfsDriver) restoreRefusal(err error) error {
	var notFound errtypes.IsNotFound
	switch {
	case err == ErrCASConflict:
		return errRestoreExhausted
	case stderrors.As(err, &notFound):
		VersionWriteRefusals.WithLabelValues("restore", "entry-gone").Inc()
	}
	return err
}
