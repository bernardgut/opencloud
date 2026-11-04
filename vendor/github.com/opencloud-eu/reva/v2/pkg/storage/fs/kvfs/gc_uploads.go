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

// Upload session reaping: expired, expiry-less and corrupt sessions and their multipart uploads,
// on the sweep and on the between-sweeps reap ticker.

import (
	"context"
	"time"
)

// uploadReapLoop runs reapUploadsTick every interval until Stop.
func (gc *blobGC) uploadReapLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	gc.log.Info().Dur("interval", interval).Msg("gc: upload reap loop started")
	for {
		select {
		case <-gc.stopCh:
			gc.log.Info().Msg("gc: upload reap loop stopped")
			return
		case <-ticker.C:
			gc.reapUploadsTick(gc.baseCtx)
		}
	}
}

// reapUploadsTick is the between-sweeps upload reap: under the sweep lease
// it compacts the uploads bucket, then lists it and reaps the expired
// sessions. Compaction runs first so the listing streams no stale
// tombstones. The tick observes neither the sweep duration nor the blob
// counters, which describe a full sweep. The outcome counter reads ok,
// lock_held, or error when the tick could not take the lease, keep it, or
// list the bucket.
func (gc *blobGC) reapUploadsTick(ctx context.Context) GCResult {
	var result GCResult
	listed := false
	acquired, err := gc.withSweepLease(ctx, func(ctx context.Context) {
		if !gc.opts.GCDryRun && ctx.Err() == nil {
			if err := gc.store.PurgeDeletedUploads(); err != nil {
				gc.log.Warn().Err(err).Msg("gc: failed to purge upload tombstones")
				GCErrors.Inc()
				result.Errors++
			}
		}
		if ctx.Err() != nil {
			return // lease lost before the listing
		}
		entries, lerr := gc.store.ListAllUploadEntries()
		if lerr != nil {
			gc.log.Error().Err(lerr).Msg("gc: upload reap tick failed to list uploads")
			GCErrors.Inc()
			result.Errors++
			return
		}
		listed = true
		gc.cleanExpiredUploads(ctx, entries, &result)
	})
	outcome := "ok"
	switch {
	case err != nil, acquired && !listed:
		outcome = "error"
	case !acquired:
		outcome = "lock_held"
	}
	GCUploadReapRuns.WithLabelValues(gc.opts.BucketPrefix, outcome).Inc()
	if acquired {
		gc.log.Info().
			Str("outcome", outcome).
			Int("expired_uploads_cleaned", result.ExpiredUploadsCleaned).
			Int("corrupt_uploads_reaped", result.CorruptUploadsReaped).
			Int("upload_sessions_abandoned", result.UploadSessionsAbandoned).
			Int("would_delete", result.WouldDelete).
			Int("errors", result.Errors).
			Msg("gc: upload reap tick completed")
	}
	return result
}

// uploadAbortGiveUp bounds how long past its expiry a session whose multipart
// abort keeps failing is kept for retries. Past it the session is dropped and
// its parts are left to manual cleanup: a permanent abort failure (lost
// credentials, a bucket gone) would otherwise pin the session, and the
// oldest-upload-age alert it drives, forever. Variable for tests.
var uploadAbortGiveUp = 24 * time.Hour

// abandonedUploadRunbook points the abandon log line at the manual cleanup
// steps in the deployment runbook.
const abandonedUploadRunbook = "docs/runbooks/loki-alert-queries.md: OpencloudKVFSOldestUploadAge / Abandoned multipart parts"

// sessionExpiry is when the entry's session expired: the Expires stamp when
// set, else the revision's Created stamp plus the session TTL.
func sessionExpiry(e *UploadEntry) time.Time {
	if e.Session != nil && e.Session.Expires > 0 {
		return time.Unix(e.Session.Expires, 0)
	}
	return e.Created.Add(uploadSessionTTL)
}

// cleanExpiredUploads reaps dead upload sessions and aborts any associated
// S3 multipart uploads. Three classes are reaped:
//   - expired:   the session is past its Expires stamp;
//   - no-expiry: the session has no Expires stamp (legacy/partial write)
//     and its KV revision is older than the session TTL;
//   - corrupt:   the stored value no longer unmarshals and its KV revision
//     is older than the session TTL.
//
// The latter two are age-gated on the server-side Created timestamp so a
// fresh in-flight session can never be reaped; a zero Created never reaps.
// A corrupt entry carries no multipart id, so it never reaches an abort.
// Staged upload bodies need no explicit cleanup here: the NATS staging
// stream expires them via MaxAge (default equals the session TTL - keep
// the two in lockstep) and disk staging is pod-local emptyDir.
func (gc *blobGC) cleanExpiredUploads(ctx context.Context, entries []*UploadEntry, result *GCResult) {
	now := time.Now()
	nowUnix := now.Unix()
	ttlCutoff := now.Add(-uploadSessionTTL)

	for _, e := range entries {
		if ctx.Err() != nil {
			return // sweep lease lost - stop reaping upload sessions
		}
		var reason string
		switch {
		case e.Session != nil && e.Session.Expires > 0 && e.Session.Expires < nowUnix:
			reason = "expired"
		case e.Session != nil && e.Session.Expires == 0 && !e.Created.IsZero() && e.Created.Before(ttlCutoff):
			reason = "no-expiry"
		case e.Session == nil && !e.Created.IsZero() && e.Created.Before(ttlCutoff):
			reason = "corrupt"
		default:
			continue
		}

		if gc.opts.GCDryRun {
			result.WouldDelete++
			GCWouldDelete.Inc()
			gc.log.Info().Str("session_id", e.Key).Str("reason", reason).Msg("gc: would reap upload session (dry-run)")
			continue
		}

		abandoned := false
		if e.Session != nil && e.Session.S3MultipartID != "" {
			key := BlobKey(e.Session.SpaceID, e.Session.BlobID)
			if err := gc.blob.AbortMultipartUpload(ctx, key, e.Session.S3MultipartID); err != nil {
				MultipartAbortFailures.WithLabelValues("expired-reaper").Inc()
				GCErrors.Inc()
				result.Errors++
				if now.Sub(sessionExpiry(e)) <= uploadAbortGiveUp {
					// Keep the session: reaping it now would orphan the S3
					// parts invisibly. The next reap retries the abort.
					gc.log.Error().Err(err).Str("session_id", e.Key).Str("reason", reason).Msg("gc: failed to abort the session's multipart upload, keeping the session")
					continue
				}
				abandoned = true
				gc.log.Error().Err(err).
					Str("session_id", e.Key).
					Str("space_id", e.Session.SpaceID).
					Str("blob_id", e.Session.BlobID).
					Str("blob_key", key).
					Str("multipart_id", e.Session.S3MultipartID).
					Dur("expired_for", now.Sub(sessionExpiry(e))).
					Str("runbook", abandonedUploadRunbook).
					Msg("gc: multipart abort failed past the give-up bound; dropping the session, its parts must be aborted by hand")
			}
		}
		// The bucket key is the session ID, so one delete path covers both
		// parseable and corrupt entries.
		if err := gc.store.DeleteUpload(e.Key); err != nil {
			gc.log.Error().Err(err).Str("session_id", e.Key).Str("reason", reason).Msg("gc: failed to reap upload session")
			GCErrors.Inc()
			result.Errors++
			continue
		}
		switch {
		case abandoned:
			result.UploadSessionsAbandoned++
			GCUploadSessionsAbandoned.Inc()
		case reason == "corrupt":
			result.CorruptUploadsReaped++
			GCCorruptUploadsReaped.Inc()
		default:
			result.ExpiredUploadsCleaned++
			GCExpiredUploadsCleaned.Inc()
		}
		gc.log.Debug().Str("session_id", e.Key).Str("reason", reason).Bool("abandoned", abandoned).Msg("gc: reaped upload session")
	}
}
