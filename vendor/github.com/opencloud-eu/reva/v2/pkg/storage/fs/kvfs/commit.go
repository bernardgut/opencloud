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
	"crypto/sha1"
	"encoding/hex"
	stderrors "errors"
	"io"
	"math"
	"time"

	"github.com/google/uuid"

	provider "github.com/cs3org/go-cs3apis/cs3/storage/provider/v1beta1"

	ctxpkg "github.com/opencloud-eu/reva/v2/pkg/ctx"
	"github.com/opencloud-eu/reva/v2/pkg/errtypes"
	"github.com/opencloud-eu/reva/v2/pkg/events"
	"github.com/opencloud-eu/reva/v2/pkg/mime"
	"github.com/opencloud-eu/reva/v2/pkg/storage"
	"github.com/opencloud-eu/reva/v2/pkg/utils"
	"github.com/pkg/errors"
)

type commitFileParams struct {
	SpaceID     string
	ParentID    string
	Name        string
	BlobID      string
	Size        int64
	Checksum    string
	MimeType    string
	IfMatchEtag string
	OwnerID     string
	ClientMTime string // the client's modification time, as parseClientMTime reads it
	LockID      string // the lock id an overwrite must present

	// Protocol names the upload path (tus or simple) and SessionID the session a refusal is
	// attributed to.
	Protocol  string
	SessionID string
}

// emptyChecksum is the SHA-1 of no bytes.
const emptyChecksum = "sha1:da39a3ee5e6b4b0d3255bfef95601890afd80709"

// reapTUSSibling deletes the TUS session minted alongside a simple upload:
// once the simple commit has an outcome - success or refusal - the sibling
// can never be used. Best-effort: DeleteUpload tolerates a missing key, and
// on failure the TTL reaper still collects it.
func (d *kvfsDriver) reapTUSSibling(sessionID string) {
	if sessionID == "" {
		return
	}
	if delErr := d.store.DeleteUpload(sessionID); delErr != nil {
		d.log.Warn().Err(delErr).Str("session_id", sessionID).Msg("Upload: failed to reap sibling TUS session - leaving for the TTL reaper")
		return
	}
	UploadInFlight.WithLabelValues("tus").Dec()
}

// commitEmpty commits an empty file at the upload target. An empty save is the one an editor
// sends by mistake, so the replaced content must stay restorable; the refusal is the shared
// write rule.
func (d *kvfsDriver) commitEmpty(ctx context.Context, t *uploadTarget, params simpleUploadParams) error {
	u, err := requireUser(ctx)
	if err != nil {
		return err
	}
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()
	nodeID, err := d.commitFileNode(commitCtx, commitFileParams{
		SpaceID:     t.spaceID,
		ParentID:    t.parent.ID,
		Name:        t.name,
		Checksum:    emptyChecksum,
		MimeType:    mime.Detect(false, t.name),
		IfMatchEtag: params.IfMatch,
		OwnerID:     u.Id.OpaqueId,
		ClientMTime: params.MTime,
		LockID:      params.LockID,
		Protocol:    "simple",
		SessionID:   params.TUSSibling,
	})
	if err != nil {
		return err
	}
	d.publishEvent(commitCtx, func() interface{} {
		return events.FileUploaded{
			SpaceOwner: u.Id,
			Executant:  u.Id,
			Ref:        spaceRef(t.spaceID, nodeID),
			Owner:      u.Id,
			Timestamp:  nowTimestamp(),
		}
	})
	return nil
}

// parseClientMTime reads a client's modification time, "<seconds>[.<fraction>]" with the
// fraction taken as nanoseconds as in utils.MTimeToTime, as Unix nanoseconds. ok is false for
// an absent, unparsable or negative time and for one past what int64 nanoseconds hold.
func parseClientMTime(v string) (ns int64, ok bool) {
	if v == "" {
		return 0, false
	}
	t, err := utils.MTimeToTime(v)
	if err != nil || t.Before(time.Unix(0, 0)) || t.After(time.Unix(0, math.MaxInt64)) {
		return 0, false
	}
	return t.UnixNano(), true
}

// Upload creates or updates a resource with new content.
func (d *kvfsDriver) Upload(ctx context.Context, req storage.UploadRequest, uff storage.UploadFinishedFunc) (*provider.ResourceInfo, error) {
	ref := req.Ref

	var params simpleUploadParams
	if ref.GetResourceId() == nil || ref.GetResourceId().GetSpaceId() == "" {
		var parsedRef *provider.Reference
		var err error
		parsedRef, params, err = d.parseUploadPath(ref.GetPath())
		if err != nil {
			return nil, err
		}
		ref = parsedRef
	}

	spaceID, parentNode, name, err := d.resolveParent(ctx, ref)
	if err != nil {
		return nil, err
	}
	parentID := parentNode.ID

	u, err := requireUser(ctx)
	if err != nil {
		return nil, err
	}
	// The data request's lock id (X-Lock-Id) wins over the one carried from initiation.
	lockID, _ := ctxpkg.ContextGetLockID(ctx)
	if lockID == "" {
		lockID = params.LockID
	}
	rp := d.assemblePermissions(ctx, spaceID, parentNode)
	if !rp.InitiateFileUpload {
		// For overwrites, check the existing file's permissions (file-level grants
		// from OCS shares are on the file node, not the parent).
		allowed := false
		children, _, _ := d.store.GetChildren(spaceID, parentID)
		if existingID, ok := children[name]; ok {
			if existingNode, _, err := d.store.GetNode(spaceID, existingID); err == nil {
				fileRP := d.assemblePermissions(ctx, spaceID, existingNode)
				if fileRP.InitiateFileUpload {
					allowed = true
				} else if fileRP.Stat {
					return nil, errtypes.PermissionDenied(ref.String())
				}
			}
		}
		if !allowed {
			if rp.Stat {
				return nil, errtypes.PermissionDenied(ref.String())
			}
			return nil, errtypes.NotFound(ref.String())
		}
	}

	// Quota check before uploading blob to S3
	{
		var oldFileSize int64
		isOverwrite := false
		qChildren, _, _ := d.store.GetChildren(spaceID, parentID)
		if existingID, exists := qChildren[name]; exists {
			isOverwrite = true
			if existingNode, _, err := d.store.GetNode(spaceID, existingID); err == nil {
				oldFileSize = existingNode.Size
			}
		}
		if err := d.checkQuota(spaceID, req.Length, isOverwrite, oldFileSize); err != nil {
			return nil, err
		}
	}

	blobID := uuid.New().String()

	// Detached commit context: from blob upload through commitFileNode,
	// the request ctx must not be allowed to cancel mid-operation -
	// see [kvfsDriver.commitPhase].
	commitCtx, cancel := d.commitPhase(ctx)
	defer cancel()

	// Upload blob to S3, computing SHA-1 checksum while streaming.
	// Note: req.Body still reads from the original ctx-bound stream;
	// commitCtx only governs the outbound S3 PUT side.
	hasher := sha1.New()
	teeBody := io.TeeReader(req.Body, hasher)
	d.log.Debug().Str("blob_key", BlobKey(spaceID, blobID)).Int64("length", req.Length).Msg("Upload: uploading blob to S3")
	if err := d.blob.Upload(commitCtx, BlobKey(spaceID, blobID), teeBody, req.Length); err != nil {
		d.log.Error().Err(err).Msg("Upload: blob upload failed")
		return nil, errors.Wrap(err, "kvfs: failed to upload blob")
	}
	checksum := "sha1:" + hex.EncodeToString(hasher.Sum(nil))

	mimeType := mime.Detect(false, name)

	UploadInFlight.WithLabelValues("simple").Inc()
	defer UploadInFlight.WithLabelValues("simple").Dec()

	nodeID, err := d.commitFileNode(commitCtx, commitFileParams{
		SpaceID:     spaceID,
		ParentID:    parentID,
		Name:        name,
		BlobID:      blobID,
		Size:        req.Length,
		Checksum:    checksum,
		MimeType:    mimeType,
		IfMatchEtag: params.IfMatch,
		OwnerID:     u.Id.OpaqueId,
		ClientMTime: params.MTime,
		LockID:      lockID,
		Protocol:    "simple",
		SessionID:   params.TUSSibling,
	})
	if err != nil {
		// Roll the blob back so no orphan is left in S3, except after a store
		// error: its write may still land and name the blob, so it stays for
		// the sweep. The commit context keeps the cleanup from a cancelled
		// request.
		if _, _, _, keepBlob := classifyCommit(err); !keepBlob {
			if delErr := d.blob.Delete(commitCtx, BlobKey(spaceID, blobID)); delErr != nil {
				d.log.Warn().Err(delErr).Str("blob_id", blobID).Msg("Upload: rollback blob delete failed - leaving for GC")
			}
		}
		// Final refusals reap the sibling; transient failures keep it for
		// the client's retry. Aborted covers If-Match losers and lock-id
		// refusals; PreconditionFailed covers a folder target; NotFound a
		// parent trashed or gone. A Locked refusal keeps the sibling for the
		// client's unlocked retry.
		var aborted errtypes.Aborted
		var precond errtypes.PreconditionFailed
		var notFound errtypes.NotFound
		if stderrors.As(err, &aborted) || stderrors.As(err, &precond) || stderrors.As(err, &notFound) {
			d.reapTUSSibling(params.TUSSibling)
		}
		return nil, err
	}

	// The simple commit succeeded, so the TUS session minted by the same
	// InitiateUpload will never be used - reap it now instead of leaving
	// it for the TTL reaper.
	d.reapTUSSibling(params.TUSSibling)

	d.publishEvent(commitCtx, func() interface{} {
		return events.FileUploaded{
			SpaceOwner: u.Id,
			Executant:  u.Id,
			Ref:        spaceRef(spaceID, nodeID),
			Owner:      u.Id,
			Timestamp:  nowTimestamp(),
		}
	})

	// GetNode confirms any direct-read miss with one authoritative leader
	// read, so a not-found here is real - no retry needed to shield the
	// ResourceInfo below from replica lag.
	node, _, err := d.store.GetNode(spaceID, nodeID)
	if err != nil {
		return nil, errors.Wrap(err, "kvfs: node not visible after commit")
	}
	ri := node.ToResourceInfo(name)
	// Stat replies get the mount id from the storage provider; this reply bypasses it.
	ri.Id.StorageId = d.opts.MountID
	return ri, nil
}

func (d *kvfsDriver) commitFileNode(ctx context.Context, p commitFileParams) (string, error) {
	now := time.Now().UnixNano()
	// The file keeps the client's date; the etag stays unique per commit.
	mtime := now
	if ns, ok := parseClientMTime(p.ClientMTime); ok {
		mtime = ns
	}

	// First decide: overwrite of an existing entry, or create of a new one?
	// The probe is a direct read that can lag, so the create path's CAS add is
	// collision-checked: a name already held by another node aborts with
	// errChildExists and the commit reroutes to the overwrite path, which
	// keeps the replaced content as a version instead of orphaning its node.
	// The overwrite path CAS-updates the specific existing node; the create
	// path delegates the children-map CAS to applyChildIntent.

	if err := d.refuseLateCommit(p.SpaceID, p.ParentID, p.Protocol, p.SessionID); err != nil {
		return "", err
	}
	children, _, err := d.store.GetChildren(p.SpaceID, p.ParentID)
	if err != nil {
		return "", err
	}

	if existingID, exists := children[p.Name]; exists {
		return d.overwriteFileNode(ctx, p, existingID, now, mtime)
	}

	// Create path: allocate the node first, then atomically add to parent's
	// children map via the intent helper.
	//
	// PutNode is retried with a fresh UUID on CAS conflict - UUID collisions
	// are vanishingly rare in practice but the unit suite exercises this
	// path via mock injection, so we defend it.
	var nodeID string
	if err := d.casRetryLoop("upload", func() error {
		nodeID = uuid.New().String()
		node := &NodeEntry{
			ID: nodeID, SpaceID: p.SpaceID, ParentID: p.ParentID,
			Name: p.Name, Type: NodeTypeFile,
			BlobID: p.BlobID, BlobSize: p.Size, Size: p.Size,
			MTime: mtime, ETag: calculateEtag(nodeID, now),
			Owner: p.OwnerID, MimeType: p.MimeType, Checksum: p.Checksum,
		}
		return d.store.PutNode(node, 0)
	}); err != nil {
		if err == ErrCASConflict {
			return "", commitError{class: classCASExhausted, err: errors.New("kvfs: file commit failed after max CAS retries")}
		}
		// The write's answer was lost: the blob stays for the sweep (the write may still
		// land), the node it landed goes, best effort; a late landing is the reaper's.
		if delErr := d.store.DeleteNode(p.SpaceID, nodeID); delErr != nil {
			d.log.Warn().Err(delErr).Str("space_id", p.SpaceID).Str("node_id", nodeID).Msg("commitFileNode: could not remove the node of a failed create")
		}
		return "", err
	}

	if _, err := d.applyChildIntent(p.SpaceID, p.ParentID, map[string]string{p.Name: nodeID}, nil); err != nil {
		// The allocated node never joined the listing; remove it before deciding the outcome.
		nodeKept := false
		if delErr := d.store.DeleteNode(p.SpaceID, nodeID); delErr != nil {
			nodeKept = true
			d.log.Warn().Err(delErr).
				Str("space_id", p.SpaceID).Str("node_id", nodeID).
				Msg("commitFileNode: failed to delete the unlinked node; nothing collects it")
		}
		var exists errChildExists
		if stderrors.As(err, &exists) {
			// The probe's children map was stale: the name is already taken.
			// Reroute once to the overwrite path so the incumbent's content is
			// kept as a version; a further miss there fails loudly instead of
			// bouncing back to create.
			d.log.Info().
				Str("space_id", p.SpaceID).Str("parent_id", p.ParentID).
				Str("existing_id", exists.ExistingID).
				Msg("commitFileNode: create collided with an existing child - rerouting to overwrite")
			id, oerr := d.overwriteFileNode(ctx, p, exists.ExistingID, now, mtime)
			if oerr != nil {
				// The data handlers switch on the error's type, so the refusal travels bare
				// (a wrapped one answers 500 instead of its class); the context goes to the log.
				d.log.Warn().Err(oerr).
					Str("space_id", p.SpaceID).Str("parent_id", p.ParentID).
					Str("node_id", exists.ExistingID).Str("name", p.Name).
					Str("reroute_reason", "create collided with an existing child").
					Msg("commitFileNode: overwrite reroute after create collision failed")
				return "", oerr
			}
			return id, nil
		}
		if err == errChildIntentExhausted {
			CASExhausted.WithLabelValues("upload").Inc()
			return "", commitError{class: classCASExhausted, err: err}
		}
		if !isStoreFault(err) {
			return "", err
		}
		// A store fault on the link: the blob is referenced only while the
		// unlinked node could not be removed.
		return "", commitError{class: classStore, err: err, keepBlob: nodeKept}
	}

	// propagateTreeSize covers the parent and all ancestors.
	d.propagateTreeSize(ctx, p.SpaceID, p.ParentID, p.Size)
	return nodeID, nil
}

// overwriteFileNode commits new content onto the existing node existingID:
// the replaced head is kept as a version (a failed snapshot refuses the
// commit, see putVersion), the node is CAS-updated in place and the size
// delta propagates to the ancestors. Reached from the children probe and from the
// create path's collision reroute; it never falls back to the create path.
func (d *kvfsDriver) overwriteFileNode(ctx context.Context, p commitFileParams, existingID string, now, mtime int64) (string, error) {
	// Idempotency guard: when a prior FinishUpload committed but the
	// HTTP response was lost (504), the client retries with a new
	// session carrying the old If-Match etag. The node's etag moved
	// forward so the precondition check would fail. Detect by content
	// identity: same checksum + size means the desired state is
	// already achieved. Return success without re-versioning or
	// re-propagating tree size.
	if p.IfMatchEtag != "" && p.Checksum != "" {
		if node, _, err := d.store.GetNode(p.SpaceID, existingID); err == nil {
			if !etagMatches(p.IfMatchEtag, node.ETag) &&
				node.Checksum == p.Checksum &&
				node.Size == p.Size {
				IdempotentOverwriteDetected.Inc()
				d.log.Info().
					Str("node_id", existingID).
					Str("checksum", p.Checksum).
					Int64("size", p.Size).
					Str("stale_etag", p.IfMatchEtag).
					Str("current_etag", node.ETag).
					Msg("kvfs: idempotent overwrite - content already matches")
				return existingID, nil
			}
		}
	}

	// CAS-update the existing node; its children map is unchanged.
	// An attempt keeps the head it meets as a version unless the previous attempt
	// met the same content, so a CAS retry also keeps a racing writer's content.
	metBlob := ""
	snapshotted := false
	var sizeDelta int64
	if err := d.casRetryLoop("upload", func() error {
		existingNode, nodeRev, err := d.store.GetNode(p.SpaceID, existingID)
		if err != nil {
			return err
		}
		if existingNode.Type != NodeTypeFile {
			return errtypes.PreconditionFailed("kvfs: the upload target is a folder")
		}

		if p.IfMatchEtag != "" && !etagMatches(p.IfMatchEtag, existingNode.ETag) {
			return errtypes.Aborted("if-match etag mismatch")
		}
		if err := checkLockID(p.LockID, existingNode); err != nil {
			return err
		}

		if !d.opts.DisableVersioning && existingNode.BlobID != "" && existingNode.BlobID != metBlob {
			// A head write after a failed snapshot would make this save the only copy of
			// what it replaced, so the failure is the commit's refusal.
			if err := d.putVersion(ctx, "overwrite", snapshotOf(existingNode)); err != nil {
				return err
			}
			snapshotted = true
		}
		metBlob = existingNode.BlobID

		sizeDelta = p.Size - existingNode.Size
		existingNode.BlobID = p.BlobID
		existingNode.BlobSize = p.Size
		existingNode.Size = p.Size
		existingNode.MTime = mtime
		existingNode.ETag = calculateEtag(existingID, now)
		existingNode.MimeType = p.MimeType
		existingNode.Checksum = p.Checksum
		existingNode.Processing = false

		return d.store.PutNode(existingNode, nodeRev)
	}); err != nil {
		if err == ErrCASConflict {
			return "", commitError{class: classCASExhausted, err: errors.New("kvfs: file overwrite failed after max CAS retries")}
		}
		return "", err
	}

	// propagateTreeSize updates Size + MTime + ETag on the parent
	// and every ancestor via propagateOneAncestor.
	d.propagateTreeSize(ctx, p.SpaceID, p.ParentID, sizeDelta)
	// Trim only after the new head is committed: a failed overwrite keeps every version.
	if snapshotted {
		d.trimVersions(ctx, p.SpaceID, existingID)
	}
	return existingID, nil
}
