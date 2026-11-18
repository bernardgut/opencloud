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
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	tusd "github.com/tus/tusd/v2/pkg/handler"

	userpb "github.com/cs3org/go-cs3apis/cs3/identity/user/v1beta1"
	ctxpkg "github.com/opencloud-eu/reva/v2/pkg/ctx"
	"github.com/opencloud-eu/reva/v2/pkg/events"
	"github.com/opencloud-eu/reva/v2/pkg/mime"
)

// kvfsUpload implements the tusd.Upload interface for one TUS session.
//
// WriteChunk appends body bytes to a local-disk staging cache (no remote
// I/O per chunk, matching decomposedfs / posix / cephfs / ocis). S3 sees
// the body once, in FinishUpload, via a single blob.Upload - minio-go
// picks single-PUT vs multipart internally based on size.
type kvfsUpload struct {
	session *UploadSession
	driver  *kvfsDriver
}

// WriteChunk appends bytes from src to the session's staging cache.
// Returns in microseconds for the disk backend. The body stream never
// stalls waiting for remote I/O.
//
// The session's Offset is updated in memory but NOT persisted to NATS
// per-chunk - the persisted UploadSession is allowed to be slightly
// stale because GetUpload reconciles the offset from the cache's
// authoritative size; FinishUpload only deletes the session. This is the
// same checkpointing model decomposedfs uses
// ([decomposedfs/upload/upload.go:91]).
func (u *kvfsUpload) WriteChunk(ctx context.Context, offset int64, src io.Reader) (int64, error) {
	start := time.Now()
	defer func() { TUSPhaseDuration.WithLabelValues("write_chunk").Observe(time.Since(start).Seconds()) }()

	// No checksum is computed here: the per-request upload object is recreated
	// by GetUpload on every PATCH (and on every resume), so a hasher fed here
	// would only ever see one request's bytes. The SHA-1 is instead computed
	// in FinishUpload, in-band with the S3 upload of the finalized staged body.
	n, err := u.driver.uploadCache.Append(u.session.ID, offset, src)
	if err != nil {
		// Context cancellation isn't a hard error here - partial chunks
		// stay on disk. The client retries (TUS resume) and finds the
		// authoritative offset via Size() at GetUpload time.
		if ctxErr := ctx.Err(); ctxErr == context.Canceled || ctxErr == context.DeadlineExceeded {
			UploadAbortedOnCancel.Inc()
			u.driver.log.Info().
				Str("session_id", u.session.ID).
				Int64("partial_bytes", n).
				Msg("kvfs: WriteChunk context cancelled - partial chunk retained on disk for resume")
			// Return the bytes we did write so tusd records the offset correctly.
			u.session.Offset += n
			return n, nil
		}
		return n, errors.Wrap(err, "kvfs: WriteChunk failed")
	}

	u.session.Offset += n
	return n, nil
}

// GetInfo returns the tusd FileInfo for this upload session.
func (u *kvfsUpload) GetInfo(ctx context.Context) (tusd.FileInfo, error) {
	return tusd.FileInfo{
		ID:             u.session.ID,
		Size:           u.session.Size,
		SizeIsDeferred: u.session.SizeIsDeferred,
		Offset:         u.session.Offset,
		MetaData:       u.session.Storage,
		// No space or node id: the TUS data handler turns them into OC-FileId, and ocdav then
		// stats that id instead of the uploaded path (a bare space id is the space root).
		Storage: map[string]string{
			"BlobId":   u.session.BlobID,
			"ParentId": u.session.ParentID,
			"Filename": u.session.Filename,
		},
	}, nil
}

// GetReader returns a reader for the upload content. When the upload is
// still in progress it reads from the staging cache. The reva ocdav
// handler doesn't actually use this until after FinishUpload, so the
// cache path is the common case.
func (u *kvfsUpload) GetReader(ctx context.Context) (io.ReadCloser, error) {
	if u.session.Offset < u.session.Size && !u.session.SizeIsDeferred {
		return nil, tusd.ErrNotFound
	}
	// If the staging cache still has the body, prefer it (avoids an S3
	// round-trip when the consumer is co-located).
	if rc, err := u.driver.uploadCache.Reader(u.session.ID); err == nil {
		return rc, nil
	}
	// Cache already dropped (FinishUpload ran) - fall back to S3.
	blobKey := BlobKey(u.session.SpaceID, u.session.BlobID)
	return u.driver.blob.Download(ctx, blobKey)
}

// FinishUpload streams the staged body to S3, commits the file node and
// removes the session entry and the staging cache. A failure at any step
// discards the session (terminateFailed): tusd re-runs no commit, since a
// PATCH at the size answers 204 without the store and the resume HEAD would
// read the staged size as complete, so a kept session is a silent loss; the
// client re-uploads after its back-off. The commit is idempotent: S3 PUT on
// the same blob key overwrites and commitFileNode handles the "node already
// exists" path as an update via the existing CAS loop.
func (u *kvfsUpload) FinishUpload(ctx context.Context) error {
	finishStart := time.Now()
	defer func() { TUSPhaseDuration.WithLabelValues("finish").Observe(time.Since(finishStart).Seconds()) }()

	// Detached commit context: ignores request-ctx cancellation but
	// preserves ctx values (tracing, user) and adds a bounded ceiling.
	// See [kvfsDriver.commitPhase].
	commitCtx, cancel := u.driver.commitPhase(ctx)
	defer cancel()

	// Tag every commit attempt so the log can be grep'd by session ID to
	// reconstruct the timeline against kvfs_tus_phase_duration_seconds.
	reqCtxErr := ctx.Err()
	u.driver.log.Info().
		Str("session_id", u.session.ID).
		Str("space_id", u.session.SpaceID).
		Str("parent_id", u.session.ParentID).
		Int64("size", u.session.Offset).
		Bool("legacy_multipart", u.session.S3MultipartID != "").
		AnErr("req_ctx_err", reqCtxErr).
		Msg("kvfs: FinishUpload entry")

	// Cleanup runs only after a committed node; every failure path discards
	// the session itself through terminateFailed.
	var commitSucceeded bool
	defer func() {
		if !commitSucceeded {
			return
		}
		if err := u.driver.uploadCache.Drop(u.session.ID); err != nil {
			u.driver.log.Warn().Err(err).Str("session_id", u.session.ID).Msg("kvfs: failed to drop upload cache entry")
		}
		u.driver.store.DeleteUpload(u.session.ID)
		UploadInFlight.WithLabelValues("tus").Dec()
	}()

	blobKey := BlobKey(u.session.SpaceID, u.session.BlobID)

	// checksum is computed in-band with the modern blob upload below, over the
	// finalized staged body - so it always reflects the complete object that
	// lands in S3, regardless of how many PATCH requests (or cross-pod resumes)
	// produced it. The legacy multipart branch (dead for new sessions) leaves
	// it empty, matching the parseChecksum("") -> nil contract.
	var checksum string

	// Legacy compat for sessions created before disk-staging: if
	// S3MultipartID is set, finalize via the multipart-complete API.
	// New sessions never set it.
	if u.session.S3MultipartID != "" {
		blobStart := time.Now()
		err := u.driver.blob.CompleteMultipartUpload(commitCtx, blobKey, u.session.S3MultipartID, u.session.Parts)
		TUSPhaseDuration.WithLabelValues("blob_upload").Observe(time.Since(blobStart).Seconds())
		if err != nil {
			u.driver.log.Error().Err(err).Str("session_id", u.session.ID).Msg("kvfs: legacy multipart complete failed")
			return u.terminateFailed(commitCtx, classLegacy, true, commit500(classLegacy))
		}
	} else {
		// Modern path: hand the staged body to S3 in a single Upload call,
		// teeing it through a SHA-1 hasher so the checksum is computed over
		// exactly the bytes that reach S3. blob.Upload buffers bodies at or
		// below minio-go's single-PUT threshold so an S3-level retry resends
		// the real content; larger bodies stream and minio-go buffers each
		// multipart part itself.
		reader, err := u.driver.uploadCache.Reader(u.session.ID)
		if err != nil {
			u.driver.log.Error().Err(err).Str("session_id", u.session.ID).Msg("kvfs: temp file missing at FinishUpload")
			return u.terminateFailed(commitCtx, classStaging, true, commit500(classStaging))
		}
		defer reader.Close()

		hasher := sha1.New()
		blobStart := time.Now()
		err = u.driver.blob.Upload(WithBlobSession(commitCtx, u.session.ID), blobKey, io.TeeReader(reader, hasher), u.session.Offset)
		blobDur := time.Since(blobStart)
		TUSPhaseDuration.WithLabelValues("blob_upload").Observe(blobDur.Seconds())
		if err != nil {
			u.driver.log.Error().Err(err).Str("session_id", u.session.ID).Dur("dur", blobDur).Msg("kvfs: blob upload failed")
			return u.terminateFailed(commitCtx, classBlobUpload, true, commit500(classBlobUpload))
		}
		// Finalize only after a fully successful upload, so a partial or failed
		// read can never commit a checksum over truncated bytes.
		checksum = "sha1:" + hex.EncodeToString(hasher.Sum(nil))
		u.driver.log.Debug().Str("session_id", u.session.ID).Dur("dur", blobDur).Int64("size", u.session.Offset).Msg("kvfs: blob upload ok")
	}

	if hook := u.driver.commitFailHook; hook != nil {
		u.driver.log.Warn().Str("session_id", u.session.ID).Msg("kvfs: commit-fail test seam fired")
		if err := hook(); err != nil {
			// The blob is stored by now; a failed commit leaves none behind.
			if delErr := u.driver.blob.Delete(commitCtx, blobKey); delErr != nil {
				u.driver.log.Warn().Err(delErr).Str("blob_key", blobKey).Msg("kvfs: rollback blob delete failed - leaving for GC")
			}
			return u.terminateFailed(commitCtx, classOther, true, commit500(classOther))
		}
	}

	commitStart := time.Now()
	lockID, _ := ctxpkg.ContextGetLockID(ctx)
	if lockID == "" {
		lockID = u.session.LockID
	}
	err := u.commitNode(commitCtx, checksum, lockID)
	commitDur := time.Since(commitStart)
	TUSPhaseDuration.WithLabelValues("commit_node").Observe(commitDur.Seconds())
	if err != nil {
		// Every class ends the session: it holds all its bytes, so the client's HEAD would
		// take the save as done; the class decides the status and the counter. A store
		// error's write may still land and name this blob, so the blob stays for the sweep.
		class, te, commitFault, keepBlob := classifyCommit(err)
		if keepBlob {
			u.driver.log.Error().Err(err).Str("session_id", u.session.ID).Dur("dur", commitDur).Msg("kvfs: commitNode failed with a store error - the blob is left for GC")
		} else {
			u.driver.log.Error().Err(err).Str("session_id", u.session.ID).Dur("dur", commitDur).Msg("kvfs: commitNode failed - rolling back blob")
			if delErr := u.driver.blob.Delete(commitCtx, blobKey); delErr != nil {
				u.driver.log.Warn().Err(delErr).Str("blob_key", blobKey).Msg("kvfs: rollback blob delete failed - leaving for GC")
			}
		}
		return u.terminateFailed(commitCtx, class, commitFault, te)
	}

	// A client-finished continuation PATCH arrives unauthenticated on the data
	// path: the context may carry no user and no or an EMPTY initiator (the
	// HTTP auth interceptor always stores the header value), so the event
	// falls back to the identity stored at initiate, captured before
	// publishEvent's goroutine outlives the request context.
	var executantID *userpb.UserId
	if executant, _ := ctxpkg.ContextGetUser(ctx); executant != nil {
		executantID = executant.Id
	} else if u.session.OwnerID != "" {
		executantID = &userpb.UserId{
			OpaqueId: u.session.OwnerID,
			Idp:      u.session.OwnerIDP,
			Type:     userpb.UserType(u.session.OwnerType),
		}
	}
	publishCtx := commitCtx
	if v, ok := ctxpkg.ContextGetInitiator(ctx); (!ok || v == "") && u.session.InitiatorID != "" {
		publishCtx = ctxpkg.ContextSetInitiator(publishCtx, u.session.InitiatorID)
	}
	u.driver.publishEvent(publishCtx, func() interface{} {
		if executantID == nil {
			u.driver.log.Warn().Str("session_id", u.session.ID).
				Msg("kvfs: fileuploaded event dropped: session carries no owner identity")
			return nil
		}
		ref := spaceRef(u.session.SpaceID, u.session.ParentID)
		ref.Path = u.session.Filename
		return events.FileUploaded{
			SpaceOwner: executantID,
			Executant:  executantID,
			Ref:        ref,
			Owner:      executantID,
			Timestamp:  nowTimestamp(),
		}
	})

	commitSucceeded = true
	u.driver.log.Info().
		Str("session_id", u.session.ID).
		Dur("total_dur", time.Since(finishStart)).
		Dur("commit_node_dur", commitDur).
		Msg("kvfs: FinishUpload committed")

	return nil
}

// Terminate aborts the upload: the session row first, then the staging
// cache; the in-flight gauge follows the row, so a row that survives stays
// counted. Legacy sessions also abort the S3 multipart upload. The first
// error is returned: a discard that did not complete is never reported as
// one.
func (u *kvfsUpload) Terminate(ctx context.Context) error {
	if u.session.S3MultipartID != "" {
		blobKey := BlobKey(u.session.SpaceID, u.session.BlobID)
		u.driver.blob.AbortMultipartUpload(ctx, blobKey, u.session.S3MultipartID)
	}
	if err := u.driver.store.DeleteUpload(u.session.ID); err != nil {
		return errors.Wrap(err, "kvfs: terminate: the session row is kept")
	}
	UploadInFlight.WithLabelValues("tus").Dec()
	if err := u.driver.uploadCache.Drop(u.session.ID); err != nil {
		return errors.Wrap(err, "kvfs: terminate: the staged bytes are kept")
	}
	return nil
}

// DeclareLength sets the total upload size for deferred-length uploads.
func (u *kvfsUpload) DeclareLength(ctx context.Context, length int64) error {
	u.session.Size = length
	u.session.SizeIsDeferred = false
	return u.driver.store.PutUpload(u.session)
}

// commitNode creates or updates the file node in the KV store after the
// blob upload is complete. Unchanged from the previous design - the
// metadata-commit phase is orthogonal to the body-staging refactor.
func (u *kvfsUpload) commitNode(ctx context.Context, checksum, lockID string) error {
	spaceID := u.session.SpaceID
	parentID := u.session.ParentID
	name := u.session.Filename
	blobID := u.session.BlobID
	totalSize := u.session.Offset
	mimeType := mime.Detect(false, name)

	// Defense-in-depth quota check: concurrent uploads may have filled quota
	// since InitiateUpload. Uses totalSize (actual bytes received).
	{
		var oldFileSize int64
		isOverwrite := false
		qChildren, _, err := u.driver.store.GetChildren(spaceID, parentID)
		if err == nil {
			if existingID, exists := qChildren[name]; exists {
				isOverwrite = true
				if existingNode, _, err := u.driver.store.GetNode(spaceID, existingID); err == nil {
					oldFileSize = existingNode.Size
				}
			}
		}
		if err := u.driver.checkQuota(spaceID, totalSize, isOverwrite, oldFileSize); err != nil {
			return err
		}
	}

	_, err := u.driver.commitFileNode(ctx, commitFileParams{
		SpaceID:     spaceID,
		ParentID:    parentID,
		Name:        name,
		BlobID:      blobID,
		Size:        totalSize,
		Checksum:    checksum,
		MimeType:    mimeType,
		IfMatchEtag: u.session.IfMatchEtag,
		OwnerID:     u.session.OwnerID,
		ClientMTime: u.session.ClientMTime,
		LockID:      lockID,
		Protocol:    "tus",
		SessionID:   u.session.ID,
	})
	return err
}

// --- kvfsDriver TUS DataStore interface ---

// UseIn tells the TUS upload middleware which extensions the kvfs driver supports.
func (d *kvfsDriver) UseIn(composer *tusd.StoreComposer) {
	composer.UseCore(d)
	composer.UseTerminater(d)
	composer.UseLengthDeferrer(d)
}

// NewUpload is called by the TUS handler for POST requests. In the reva/ocdav
// pattern, session creation is done via InitiateUpload (CS3 API), so this
// returns an error directing callers to use the CS3 path.
func (d *kvfsDriver) NewUpload(ctx context.Context, info tusd.FileInfo) (tusd.Upload, error) {
	return nil, errors.New("kvfs: use InitiateUpload (CS3 API) to start a new upload")
}

// GetUpload retrieves an existing TUS upload session by ID, reconciling
// the offset from the staging cache's authoritative size in case the
// persisted offset is stale (we don't checkpoint per chunk - see
// WriteChunk).
//
// Replicated KV reads can lag a just-ack'd PutUpload by a short
// cross-replica convergence window; the store confirms any miss with one
// authoritative leader read (no retries, no sleeps), so ErrNotFound here
// is real: the session never existed, expired, or was already finalized.
func (d *kvfsDriver) GetUpload(ctx context.Context, id string) (tusd.Upload, error) {
	session, err := d.store.GetUpload(id)
	if err != nil {
		if err == ErrNotFound {
			return nil, tusd.ErrNotFound
		}
		return nil, err
	}
	// Authoritative offset = staged bytes. The persisted Offset may be stale;
	// the cache is always live (until FinishUpload drops it). A probe ERROR
	// must surface: resuming from the stale persisted offset would re-append
	// already-staged bytes. A clean zero is the empty-staging answer and
	// keeps the persisted offset.
	size, err := d.uploadCache.Size(id)
	if err != nil {
		return nil, errors.Wrapf(err, "kvfs: GetUpload %s: staged-size probe failed", id)
	}
	if size > session.Offset {
		session.Offset = size
	}
	return &kvfsUpload{session: session, driver: d}, nil
}

// AsTerminatableUpload returns the upload as a TerminatableUpload.
func (d *kvfsDriver) AsTerminatableUpload(upload tusd.Upload) tusd.TerminatableUpload {
	return upload.(*kvfsUpload)
}

// AsLengthDeclarableUpload returns the upload as a LengthDeclarableUpload.
func (d *kvfsDriver) AsLengthDeclarableUpload(upload tusd.Upload) tusd.LengthDeclarableUpload {
	return upload.(*kvfsUpload)
}

// tusSessionParams describe the upload a new TUS session accepts.
type tusSessionParams struct {
	SpaceID, ParentID, Name string
	Size                    int64
	SizeIsDeferred          bool
	IfMatch                 string
	ClientMTime             string
	LockID                  string
}

// createTUSSession allocates a new TUS upload session. No S3 multipart
// state is created up front - the body is staged in the upload cache by
// WriteChunk and pushed to S3 once at FinishUpload.
func (d *kvfsDriver) createTUSSession(ctx context.Context, p tusSessionParams) (string, error) {
	start := time.Now()
	defer func() { TUSPhaseDuration.WithLabelValues("initiate").Observe(time.Since(start).Seconds()) }()

	u, err := requireUser(ctx)
	if err != nil {
		return "", err
	}
	initiator, _ := ctxpkg.ContextGetInitiator(ctx)
	sessionID := uuid.New().String()
	blobID := uuid.New().String()

	session := &UploadSession{
		ID:             sessionID,
		SpaceID:        p.SpaceID,
		Filename:       p.Name,
		ParentID:       p.ParentID,
		Size:           p.Size,
		Offset:         0,
		Storage:        map[string]string{},
		Expires:        time.Now().Add(uploadSessionTTL).Unix(),
		BlobID:         blobID,
		S3MultipartID:  "", // populated only by legacy pre-disk-cache sessions
		Parts:          nil,
		SizeIsDeferred: p.SizeIsDeferred,
		IfMatchEtag:    p.IfMatch,
		OwnerID:        u.Id.OpaqueId,
		OwnerIDP:       u.Id.Idp,
		OwnerType:      int32(u.Id.Type),
		InitiatorID:    initiator,
		ClientMTime:    p.ClientMTime,
		LockID:         p.LockID,
	}

	if err := d.store.PutUpload(session); err != nil {
		return "", errors.Wrap(err, "kvfs: failed to persist TUS session")
	}

	UploadInFlight.WithLabelValues("tus").Inc()
	d.log.Debug().Str("session_id", sessionID).Str("blob_id", blobID).Str("space_id", p.SpaceID).Str("name", p.Name).Int64("size", p.Size).Msg("TUS upload session created")
	return sessionID, nil
}
