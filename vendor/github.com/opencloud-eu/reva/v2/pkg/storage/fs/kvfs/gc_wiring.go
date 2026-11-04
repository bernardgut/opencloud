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

// Driver lifecycle wiring for GC and the upload-age sampler.

package kvfs

import (
	"context"
	"time"
)

// wireGC builds the driver's GC and connects every driver-owned collaborator.
// Starting the sweep loop stays with the caller, so tests can exercise the
// wired GC without it.
func (d *kvfsDriver) wireGC() {
	d.gc = newBlobGC(d.store, d.blob, d.opts, d.log)
	// Ghost reap and space teardown delete sessions and must drop their
	// staged bodies with them; unwired, the bytes linger to the stream MaxAge.
	d.gc.uploadCache = d.uploadCache

	// Root the sweep context on a driver-owned cancellable context so a
	// graceful Shutdown/SIGTERM aborts an in-flight sweep and releases the
	// gc-sweep lock immediately (the SIGTERM fast-path).
	gcCtx, gcCancel := context.WithCancel(context.Background())
	d.gcCancel = gcCancel
	d.gc.baseCtx = gcCtx

	// Reuse the ONE crash-safe deletion path for GC space reaping:
	// deleteSpaceContents (detached commit ctx) + DeleteSpace, identical
	// to DeleteStorageSpace. The GC never re-implements deletion.
	d.gc.reapSpace = func(ctx context.Context, spaceID, rootID string) error {
		cctx, cancel := d.commitPhase(ctx)
		defer cancel()
		// A depth-bound violation surfaces through the GC's error
		// accounting and the reap retries next cycle; the bound must
		// be raised for such a space to ever be reaped.
		if err := d.deleteSpaceContents(cctx, spaceID, rootID); err != nil {
			return err
		}
		return d.store.DeleteSpace(spaceID)
	}

	// Identity-orphan reaping needs a live-user signal. Build a resolver
	// from the service's gateway + service-account config. On any missing
	// config or construction error, degrade gracefully to a nil resolver:
	// identity reaping is disabled but the internal residue sweep still
	// runs. storage-system leaves these unset (no personal spaces).
	saIDs := collectServiceAccountIDs(d.opts.ServiceAccountID)
	if resolver, rerr := newCS3UserResolver(d.opts.GatewayAddr, d.opts.ServiceAccountID, d.opts.ServiceAccountSecret, saIDs, d.log); rerr != nil {
		d.log.Warn().Err(rerr).Msg("kvfs: GC identity reaping disabled (resolver unavailable); residue sweep still active")
	} else {
		d.gc.resolver = resolver
		d.log.Info().Str("gateway", d.opts.GatewayAddr).Int("service_accounts", len(saIDs)).Msg("kvfs: GC identity reaping enabled")
	}
}

// sampleUploadAge refreshes the oc-uploads gauges from one raw bucket walk.
// Uses the tolerant listing by design: the strict typed listing fails whole
// on one undecodable session, freezing the gauges exactly when a stuck
// upload should be visible. Every other caller keeps the strict listings.
func (d *kvfsDriver) sampleUploadAge() {
	entries, err := d.store.ListAllUploadEntries()
	if err != nil {
		d.log.Warn().Err(err).Msg("kvfs: upload-age sampler failed to list uploads")
		return
	}
	if undecodable := updateUploadAgeEntryMetrics(d.opts.BucketPrefix, entries); undecodable > 0 {
		d.log.Warn().Int("undecodable_entries", undecodable).Msg("kvfs: uploads bucket holds undecodable sessions; the GC reaps them after the session TTL")
	}
}

// updateUploadAgeEntryMetrics sets the oldest-age and session-count gauges
// from a raw snapshot of the instance's uploads bucket. Undecodable entries
// (Session == nil) stay counted - aged by the revision's server-side Created
// stamp - and their count is returned so the sampler can surface it. The
// prefix label keeps concurrent instances' samplers from overwriting each
// other on the shared registry.
func updateUploadAgeEntryMetrics(prefix string, entries []*UploadEntry) (undecodable int) {
	UploadSessionsTotal.WithLabelValues(prefix).Set(float64(len(entries)))
	if len(entries) == 0 {
		OldestUploadAgeSeconds.WithLabelValues(prefix).Set(0)
		return 0
	}
	now := time.Now().Unix()
	var oldest int64
	for _, e := range entries {
		var createdAt int64
		switch {
		case e.Session == nil:
			undecodable++
			if !e.Created.IsZero() {
				createdAt = e.Created.Unix()
			}
		case e.Session.Expires > 0:
			// createdAt is not tracked in the session; approximate as
			// Expires - uploadSessionTTL.
			createdAt = e.Session.Expires - int64(uploadSessionTTL.Seconds())
		}
		if createdAt > 0 {
			if age := now - createdAt; age > oldest {
				oldest = age
			}
		}
	}
	if oldest < 0 {
		oldest = 0
	}
	OldestUploadAgeSeconds.WithLabelValues(prefix).Set(float64(oldest))
	return undecodable
}

// updateUploadAgeMetrics projects a typed-session snapshot into entries for
// updateUploadAgeEntryMetrics, for callers that hold sessions rather than
// raw bucket entries.
func updateUploadAgeMetrics(prefix string, uploads []*UploadSession) {
	entries := make([]*UploadEntry, 0, len(uploads))
	for _, u := range uploads {
		entries = append(entries, &UploadEntry{Key: u.ID, Session: u})
	}
	updateUploadAgeEntryMetrics(prefix, entries)
}
