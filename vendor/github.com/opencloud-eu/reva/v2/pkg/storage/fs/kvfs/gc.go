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
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
)

// gcLeaseTTL is the lifetime written into the cluster-wide `gc-sweep` lock
// entry: a short, heartbeat-renewed lease (see renewLeaseUntilDone), not a
// whole-sweep bound. A live sweeper pushes the expiry forward every
// gcLeaseRenewInterval, so the lease only needs to outlive a couple of renew
// cycles plus NATS/scheduling jitter; a holder that dies mid-sweep stops
// renewing, the lease lapses within gcLeaseTTL and a successor acquires it
// with no external lock clearing. A variable so unit tests can override it;
// production code never writes it.
var gcLeaseTTL = 90 * time.Second

// gcLeaseRenewInterval is how often the live holder renews the sweep lease.
// ~gcLeaseTTL/3, so two consecutive missed/slow renewals still leave slack
// before the lease could expire and a successor could steal it.
var gcLeaseRenewInterval = 30 * time.Second

// GCResult holds the outcome of a single GC run.
type GCResult struct {
	BlobsScanned       int
	BlobsDeleted       int
	WouldDelete        int
	ChildrenReconciled int // stale or duplicate oc-children entries removed
	ChildrenKept       int // oc-children entries kept: the node is listed nowhere under its own parent

	// Orphan reapers (dry-run unless switched live).
	OrphanNodesSeen           int // unlinked nodes seen for the first time (re-link waits for the next sweep)
	OrphanNodesWouldRelink    int // unlinked nodes the reaper would re-link (dry-run)
	OrphanNodesRelinked       int // unlinked nodes re-linked under their own parent
	OrphanVersionsWouldDelete int // version entries of gone files the reaper would delete (dry-run)
	OrphanVersionsDeleted     int // version entries of gone files deleted
	OrphanVersionsSpared      int // version entries kept: a trash entry names the file at the leader, or the file or its node-id entry is back before the verdict
	TrashReconciled           int // stale oc-trash entries removed (node already restored)
	TrashDeduped              int // redundant oc-trash entries sharing a node id removed
	ExpiredUploadsCleaned     int // sessions past expiry, or with no expiry and older than the session TTL
	CorruptUploadsReaped      int // unparseable upload entries older than the session TTL
	Errors                    int
	Duration                  time.Duration

	// Expired sessions dropped with their multipart abort still failing past
	// the give-up bound; their S3 parts remain.
	UploadSessionsAbandoned int

	// Identity-orphan reaping (owner no longer a live user).
	OrphanPersonalSpacesDeleted int // dead-owner personal spaces reaped
	OrphanProjectSpaces         int // dead-owner project/virtual spaces SURFACED (not deleted)

	// Internal residue sweep (data whose space no longer exists in oc-spaces).
	ResidueKeysDeleted  int // KV entries of deleted spaces removed
	ResidueBlobsDeleted int // S3 blobs of deleted spaces removed

	// Write-stability gate on the per-space blob-delete verdict.
	CandidatesRescued  int // delete candidates found live by the one rebuild
	CandidatesDeferred int // delete candidates deferred to the next sweep under concurrent writes
	ReferenceRebuilds  int // reference sets rebuilt after a moved capture, whatever the rebuild found

	// Root-less spaces (entry present, root node gone: a teardown that failed after the root delete).
	RootlessSpaces         int // listed spaces whose root node is gone
	RootlessSpacesRepaired int // root-less spaces whose teardown the sweep completed
}

// blobGC runs periodic garbage collection that reconciles a 1:1:1
// correspondence between live spaces, their KV metadata, and their S3 blobs.
// Beyond reaping unreferenced blobs within live spaces, it also (a) reaps
// orphaned personal spaces whose owner is no longer a live user (via the
// injected resolver, reusing the standard DeleteStorageSpace path), and
// (b) sweeps residue - KV entries and S3 blobs whose owning space no longer
// exists in oc-spaces (crash-mid-delete / best-effort delete failures).
type blobGC struct {
	store    MetadataStore
	blob     BlobStore
	opts     *Options
	log      *zerolog.Logger
	stopCh   chan struct{}
	holderID string

	// orphanSeen remembers, per space, the node ids this process saw unlinked
	// on its previous sweep; one goroutine runs the sweep under the lease, so
	// no mutex.
	orphanSeen map[string]map[string]struct{}

	// baseCtx is the sweep root context. It defaults to context.Background()
	// and is replaced by the driver with a context it cancels on Shutdown, so a
	// graceful SIGTERM cancels an in-flight sweep and the lock is released
	// immediately (the SIGTERM fast-path) instead of waiting for
	// the lease to lapse. loop() and runInitialSweepWithRetry() derive Run's
	// context from it; tests that call Run(ctx) directly bypass it.
	baseCtx context.Context

	// firstSweepDone is flipped true by the first sweep that runs identity
	// reaping. It gates the bounded resolver warm-up retry (see resolveLiveness)
	// to the once-per-restart start sweep, which fires before the pod's own
	// gateway can answer lookups.
	firstSweepDone atomic.Bool

	// resolver answers which space owners are still live users. Nil disables
	// identity reaping (e.g. the storage-system instance, which has no
	// personal spaces); the residue sweep still runs. See resolver.go.
	resolver UserResolver

	// reapSpace deletes a space's contents + entry through the SAME crash-safe
	// path as DeleteStorageSpace (deleteSpaceContents + DeleteSpace under a
	// detached commit context). Injected by the driver in New() so the GC has
	// exactly one deletion implementation to reuse. Nil in unit tests that do
	// not exercise reaping.
	reapSpace func(ctx context.Context, spaceID, rootID string) error

	// uploadCache drops staged upload bodies when the residue sweep deletes
	// their sessions; staged bytes are keyed by session, so deleting the KV
	// entry alone orphans them until the stream MaxAge. Nil in unit tests
	// that do not exercise staging.
	uploadCache UploadCache
}

// newBlobGC creates a new GC instance.
func newBlobGC(store MetadataStore, blob BlobStore, opts *Options, log *zerolog.Logger) *blobGC {
	host, _ := os.Hostname()
	if host == "" {
		host = "kvfs"
	}
	// Every abort call site reports a zero series from the start, so a rate()
	// over a site that never failed reads 0 instead of absent.
	for _, site := range []string{"expired-reaper", "ghost-reap", "space-teardown"} {
		MultipartAbortFailures.WithLabelValues(site)
	}
	for _, outcome := range []string{"ok", "lock_held", "error"} {
		GCUploadReapRuns.WithLabelValues(opts.BucketPrefix, outcome)
	}

	// The gate's kept series exist at zero from the first scrape, so a
	// dashboard distinguishes "never intervened" from "not exported".
	GCCandidatesKept.WithLabelValues(opts.BucketPrefix, "rebuild-caught")
	GCCandidatesKept.WithLabelValues(opts.BucketPrefix, "write-conflict-deferred")
	for _, outcome := range []string{"rescued", "empty"} {
		GCReferenceRebuilds.WithLabelValues(opts.BucketPrefix, outcome)
	}
	GCVerdictWindow.WithLabelValues(opts.BucketPrefix)
	GCVerdictGap.WithLabelValues(opts.BucketPrefix)
	for _, reason := range []string{"unlinked-elsewhere", "duplicate-unmatched"} {
		GCChildrenKept.WithLabelValues(opts.BucketPrefix, reason)
	}
	for _, action := range orphanNodeActions {
		GCOrphanNodes.WithLabelValues(opts.BucketPrefix, action)
	}
	for _, action := range orphanVersionActions {
		GCOrphanVersions.WithLabelValues(opts.BucketPrefix, action)
	}
	return &blobGC{
		store:  store,
		blob:   blob,
		opts:   opts,
		log:    log,
		stopCh: make(chan struct{}),
		// The uuid suffix keeps co-located instances (the storage and data
		// provider twins of one process) distinct holders: a renew or
		// release by one never acts on the other's lease.
		holderID:   host + "-" + uuid.New().String()[:8],
		baseCtx:    context.Background(),
		orphanSeen: map[string]map[string]struct{}{},
	}
}

// Start begins the GC background loops. It returns immediately.
func (gc *blobGC) Start() {
	if gc.opts.GCRunOnStart {
		go gc.runInitialSweepWithRetry()
	}

	go gc.loop()

	if interval := gc.opts.GCUploadReapIntervalDuration(); interval > 0 {
		go gc.uploadReapLoop(interval)
	}
}

// initialSweepRetryInterval is how long a sweep waits between attempts when
// the gc-sweep lock is held by another (possibly recently killed) pod.
// Decoupled from gcLeaseTTL and kept below it, so once a killed holder's
// short lease lapses the successor reclaims it on the next retry: worst case
// about gcLeaseTTL plus this interval. Exposed as a variable so unit tests
// can override.
var initialSweepRetryInterval = 60 * time.Second

// initialSweepRetryBudget caps how long runSweepWithRetry keeps trying before
// deferring to the next tick, so the goroutine cannot leak on a genuinely
// contested lock. Independent of the short lease TTL; long enough that two
// pods repeatedly contending still both get a fair shot.
var initialSweepRetryBudget = 30 * time.Minute

// runSweepWithRetry runs one sweep for the named trigger, retrying every
// initialSweepRetryInterval while another holder has the lease, for at most
// initialSweepRetryBudget. Without the retry a tick that finds the lease
// held (a killed pod's lapsing lease, a sibling's upload reap tick) would
// not try again until GCIntervalDuration() (typically 24 h) later.
func (gc *blobGC) runSweepWithRetry(trigger string) {
	deadline := time.Now().Add(initialSweepRetryBudget)
	for {
		result := gc.Run(gc.baseCtx)
		if result.Duration > 0 {
			return // sweep actually ran (lock acquired, sweep completed)
		}
		if time.Now().After(deadline) {
			gc.log.Warn().
				Str("trigger", trigger).
				Dur("waited", initialSweepRetryBudget).
				Msg("gc: sweep retry deadline exceeded; deferring to the next tick")
			return
		}
		select {
		case <-gc.stopCh:
			return
		case <-time.After(initialSweepRetryInterval):
		}
	}
}

// runInitialSweepWithRetry executes the start sweep with the lease retry.
func (gc *blobGC) runInitialSweepWithRetry() {
	gc.log.Info().Msg("gc: running initial sweep on start")
	gc.runSweepWithRetry("start")
}

// Stop signals the GC loop to exit.
func (gc *blobGC) Stop() {
	close(gc.stopCh)
}

func (gc *blobGC) loop() {
	interval := gc.opts.GCIntervalDuration()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	gc.log.Info().
		Dur("interval", interval).
		Dur("min_age", gc.opts.GCMinAgeDuration()).
		Bool("dry_run", gc.opts.GCDryRun).
		Msg("gc: background loop started")

	for {
		select {
		case <-gc.stopCh:
			gc.log.Info().Msg("gc: background loop stopped")
			return
		case <-ticker.C:
			gc.runSweepWithRetry("interval")
		}
	}
}

// Run executes a single GC sweep. Safe to call from tests directly.
func (gc *blobGC) Run(ctx context.Context) GCResult {
	var result GCResult
	gc.withSweepLease(ctx, func(ctx context.Context) {
		result = gc.sweep(ctx)
	})
	return result
}

// withSweepLease runs fn under the cluster-wide gc-sweep lease: a SHORT lock
// renewed by a heartbeat while fn works. It reports whether fn ran; false
// with a nil error means another holder has the lease.
//
// The defers run LIFO, so on any return path they execute as:
//
//	sweepCancel() → stop the heartbeat and FENCE the destructive loops
//	hbWG.Wait()   → join the heartbeat goroutine (no leak, no late renew)
//	ReleaseLock() → free the lock (holder-checked no-op if it was stolen)
//
// hbWG.Wait is registered before the goroutine is spawned, so every return
// path still joins the heartbeat. The heartbeat fences (cancels the context
// fn receives) the moment it can no longer prove we hold the lease, so a
// successor that legitimately steals an expired lease can never run its
// destructive deletes concurrently with ours; every ctx-aware op in fn
// honours the fence and the per-item boundary checks cover the KV deletes
// that take no context.
func (gc *blobGC) withSweepLease(ctx context.Context, fn func(ctx context.Context)) (bool, error) {
	acquired, err := gc.store.TryAcquireLock("gc-sweep", gc.holderID, gcLeaseTTL)
	if err != nil {
		gc.log.Warn().Err(err).Msg("gc: failed to acquire sweep lock")
		return false, err
	}
	if !acquired {
		gc.log.Info().Msg("gc: another pod holds the sweep lock, skipping this cycle")
		return false, nil
	}

	defer gc.store.ReleaseLock("gc-sweep", gc.holderID)
	var hbWG sync.WaitGroup
	defer hbWG.Wait()
	sweepCtx, sweepCancel := context.WithCancel(ctx)
	defer sweepCancel()
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		gc.renewLeaseUntilDone(sweepCtx, sweepCancel)
	}()
	fn(sweepCtx)
	return true, nil
}

// sweep is one full GC pass under the lease the caller holds.
func (gc *blobGC) sweep(ctx context.Context) GCResult {
	start := time.Now()
	result := GCResult{}

	gc.log.Debug().Bool("dry_run", gc.opts.GCDryRun).Msg("gc: sweep starting")

	finalize := func() {
		result.Duration = time.Since(start)
		GCRunDuration.Observe(result.Duration.Seconds())
		GCRunBlobsScanned.Add(float64(result.BlobsScanned))
	}

	// One raw walk serves the whole sweep: the reference set and residue
	// sweep use the parsed sessions, the upload reaper additionally needs
	// each entry's age and unparseable entries (which typed listings hide).
	uploadEntries, err := gc.store.ListAllUploadEntries()
	if err != nil {
		gc.log.Error().Err(err).Msg("gc: failed to list uploads, aborting sweep")
		GCErrors.Inc()
		result.Errors++
		finalize()
		return result
	}
	uploads := make([]*UploadSession, 0, len(uploadEntries))
	for _, e := range uploadEntries {
		if e.Session != nil {
			uploads = append(uploads, e.Session)
		}
	}

	spaces, err := gc.store.ListSpaces(nil)
	if err != nil {
		gc.log.Error().Err(err).Msg("gc: failed to list spaces")
		GCErrors.Inc()
		result.Errors++
		finalize()
		return result
	}

	minAge := gc.opts.GCMinAgeDuration()
	cutoff := time.Now().Add(-minAge)

	// (1) Identity reaping: delete orphaned personal spaces whose owner is no
	// longer a live user; surface orphaned project/virtual spaces for manual
	// review (never auto-deleted). This may remove entries from oc-spaces, so
	// we re-list afterwards to keep the residue sweep and per-space blob loop
	// operating on the post-reap live set.
	gc.reapIdentityOrphans(ctx, spaces, &result)

	spaces, err = gc.store.ListSpaces(nil)
	if err != nil {
		gc.log.Error().Err(err).Msg("gc: failed to re-list spaces after identity reaping")
		GCErrors.Inc()
		result.Errors++
		finalize()
		return result
	}

	liveSpaceIDs := make(map[string]struct{}, len(spaces))
	for _, sp := range spaces {
		liveSpaceIDs[sp.ID] = struct{}{}
	}

	// (2) Internal residue sweep: reap KV entries and S3 blobs whose owning
	// space no longer exists in oc-spaces (crash-mid-delete / best-effort
	// delete residue, including anything identity reaping above could not
	// finish). Pure internal consistency - no identity signal needed.
	gc.reconcileResidue(ctx, liveSpaceIDs, uploads, cutoff, &result)

	for _, space := range spaces {
		if ctx.Err() != nil {
			break // sweep lease lost - stop before touching another space
		}
		gc.checkSpaceRoot(ctx, space, cutoff, &result)
		gc.sweepSpaceBlobs(ctx, space.ID, uploads, cutoff, &result)

		result.ChildrenReconciled += gc.reconcileChildren(ctx, space.ID, &result)
		result.TrashReconciled += gc.reconcileTrash(ctx, space.ID, cutoff, &result)
		gc.reconcileOrphanNodes(ctx, space.ID, &result)
		gc.reconcileOrphanVersions(ctx, space.ID, &result)
	}

	gc.cleanExpiredUploads(ctx, uploadEntries, &result)

	// Compact upload tombstones once per sweep. DeleteUpload leaves a
	// marker per key; uploads churn orders of magnitude faster than any
	// other bucket, so without compaction the markers come to dominate
	// every WatchAll-based uploads listing (sampler, GC, per-space scans).
	// Skip on a fenced (lease-lost) sweep - the successor will compact.
	if !gc.opts.GCDryRun && ctx.Err() == nil {
		if err := gc.store.PurgeDeletedUploads(); err != nil {
			gc.log.Warn().Err(err).Msg("gc: failed to purge upload tombstones")
			GCErrors.Inc()
			result.Errors++
		}
	}

	finalize()

	gc.log.Info().
		Int("scanned", result.BlobsScanned).
		Int("deleted", result.BlobsDeleted).
		Int("would_delete", result.WouldDelete).
		Int("expired_uploads_cleaned", result.ExpiredUploadsCleaned).
		Int("corrupt_uploads_reaped", result.CorruptUploadsReaped).
		Int("upload_sessions_abandoned", result.UploadSessionsAbandoned).
		Int("children_reconciled", result.ChildrenReconciled).
		Int("children_kept", result.ChildrenKept).
		Int("orphan_nodes_seen", result.OrphanNodesSeen).
		Int("orphan_nodes_would_relink", result.OrphanNodesWouldRelink).
		Int("orphan_nodes_relinked", result.OrphanNodesRelinked).
		Int("orphan_versions_would_delete", result.OrphanVersionsWouldDelete).
		Int("orphan_versions_deleted", result.OrphanVersionsDeleted).
		Int("orphan_versions_spared", result.OrphanVersionsSpared).
		Int("trash_reconciled", result.TrashReconciled).
		Int("trash_deduped", result.TrashDeduped).
		Int("orphan_personal_spaces_deleted", result.OrphanPersonalSpacesDeleted).
		Int("orphan_project_spaces_surfaced", result.OrphanProjectSpaces).
		Int("candidates_rescued", result.CandidatesRescued).
		Int("candidates_deferred", result.CandidatesDeferred).
		Int("reference_rebuilds", result.ReferenceRebuilds).
		Int("residue_keys_deleted", result.ResidueKeysDeleted).
		Int("residue_blobs_deleted", result.ResidueBlobsDeleted).
		Int("rootless_spaces", result.RootlessSpaces).
		Int("rootless_spaces_repaired", result.RootlessSpacesRepaired).
		Int("errors", result.Errors).
		Dur("duration", result.Duration).
		Msg("gc: sweep completed")

	return result
}

// renewLeaseUntilDone is the sweep-lease heartbeat. While the sweep runs it
// renews the SHORT gc-sweep lease every gcLeaseRenewInterval, so a live holder
// keeps the lock while a holder that dies simply stops renewing and lets the
// lease lapse within gcLeaseTTL. It FENCES the sweep - cancel() - the moment it
// can no longer prove we still hold the lease, so a successor that legitimately
// steals an expired lease never runs its destructive deletes concurrently with
// ours (the regression guard: no two live sweepers). It fences when either:
//   - RenewLock reports the lease definitively lost (stolen / released / gone), or
//   - no successful renewal for (gcLeaseTTL - gcLeaseRenewInterval): NATS has
//     been unreachable long enough that the lease may have expired and been
//     stolen. A pod that cannot talk to NATS cannot know it still holds the
//     lease, so it must stop deleting.
//
// It returns when the sweep context is done (sweep finished, or already fenced
// - the second cancel from Run's defer is a harmless no-op).
func (gc *blobGC) renewLeaseUntilDone(ctx context.Context, cancel context.CancelFunc) {
	ticker := time.NewTicker(gcLeaseRenewInterval)
	defer ticker.Stop()

	lastRenewOK := time.Now()
	fenceAfter := gcLeaseTTL - gcLeaseRenewInterval

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ok, err := gc.store.RenewLock("gc-sweep", gc.holderID, gcLeaseTTL)
			switch {
			case err == nil && ok:
				lastRenewOK = time.Now()
			case err == nil && !ok:
				gc.log.Warn().Str("holder", gc.holderID).
					Msg("gc: sweep lease lost; fencing sweep to prevent a concurrent sweeper")
				cancel()
				return
			default:
				// Transient store error: ownership momentarily unknown. Fence
				// only once we can no longer prove the lease is still ours.
				if time.Since(lastRenewOK) >= fenceAfter {
					gc.log.Warn().Err(err).Str("holder", gc.holderID).
						Dur("since_last_renew", time.Since(lastRenewOK)).
						Msg("gc: sweep lease renewal doubtful past safety margin; fencing sweep")
					cancel()
					return
				}
				gc.log.Debug().Err(err).Msg("gc: sweep lease renewal failed (transient); will retry")
			}
		}
	}
}

// reapIdentityOrphans deletes spaces whose owner is no longer a live user.
// Personal spaces are reaped through the standard DeleteStorageSpace path
// (gc.reapSpace); orphaned project/virtual spaces are only SURFACED (logged +
// counted on a gauge) for manual review, never auto-deleted - a shared space
// outlives the deprovisioning of the single user who happened to create it.
//
// Safety: identity reaping is skipped entirely when the resolver is nil
// (e.g. storage-system) or when the resolver cannot determine liveness for
// the whole sweep (returns an error). Per-owner, only a *definitive* not-live
// answer (present in the map as false) triggers a reap; an owner absent from
// the map is "unknown" and is never reaped. This makes it impossible for a
// degraded identity backend to delete a live user's space.
//
// Visibility: per-owner "unknown" answers used to vanish - the whole
// sweep reported a clean zero. The kvfs_gc_identity_unknown_owners gauge now
// records how many owners ended the sweep unclassified, and the FIRST sweep
// after a restart applies a bounded resolver warm-up retry (see resolveLiveness)
// so the start-sweep race against a not-yet-ready gateway no longer silently
// skips reaping until the next 24 h cycle.
func (gc *blobGC) reapIdentityOrphans(ctx context.Context, spaces []*SpaceEntry, result *GCResult) {
	if gc.resolver == nil {
		return // identity reaping disabled for this instance
	}

	owners := make([]string, 0, len(spaces))
	seen := make(map[string]struct{}, len(spaces))
	for _, sp := range spaces {
		if sp.Owner == "" {
			continue
		}
		if _, dup := seen[sp.Owner]; dup {
			continue
		}
		seen[sp.Owner] = struct{}{}
		owners = append(owners, sp.Owner)
	}

	// Warm-up applies to the once-per-restart start sweep only.
	firstSweep := !gc.firstSweepDone.Swap(true)
	liveness, err := gc.resolveLiveness(ctx, owners, firstSweep)
	if err != nil {
		// Whole-lookup failure: skip reaping (unchanged safety) but make the
		// degradation visible - every owner is unknown this sweep.
		gc.log.Warn().Err(err).Int("unknown_owners", len(owners)).
			Msg("gc: identity reaping skipped (resolver unavailable) - no spaces reaped this cycle")
		GCIdentityReapingSkipped.Inc()
		GCIdentityUnknownOwners.Set(float64(len(owners)))
		return
	}

	// Count owners the resolver could not classify (present in owners, absent
	// from the liveness map): transient per-owner RPC errors / ambiguous
	// statuses. They are never reaped; surfacing the count is the visibility fix.
	unknown := 0
	for _, o := range owners {
		if _, determined := liveness[o]; !determined {
			unknown++
		}
	}
	GCIdentityUnknownOwners.Set(float64(unknown))
	if unknown > 0 {
		gc.log.Warn().Int("unknown_owners", unknown).Int("total_owners", len(owners)).
			Msg("gc: some space owners could not be resolved this sweep; their spaces were NOT reaped (identity backend degraded?)")
	}

	projectOrphans := 0
	for _, sp := range spaces {
		if ctx.Err() != nil {
			// Sweep lease lost mid-reap: stop before touching more spaces. The
			// in-flight reapSpace (detached commit ctx) cannot be interrupted,
			// but re-reaping a dead-owner space is idempotent, so a successor
			// finishing the same space is a no-op.
			return
		}
		live, determined := liveness[sp.Owner]
		if !determined || live {
			// Unknown owner (never reap) or live owner (keep).
			continue
		}

		// Owner is definitively gone.
		if sp.Type != "personal" {
			projectOrphans++
			gc.log.Warn().
				Str("space_id", sp.ID).
				Str("type", sp.Type).
				Str("owner", sp.Owner).
				Str("name", sp.Name).
				Msg("gc: orphaned non-personal space requires MANUAL review (owner gone; NOT deleted)")
			continue
		}

		if gc.opts.GCDryRun {
			result.WouldDelete++
			GCWouldDelete.Inc()
			gc.log.Info().
				Str("space_id", sp.ID).
				Str("owner", sp.Owner).
				Str("name", sp.Name).
				Msg("gc: would reap orphaned personal space (dry-run)")
			continue
		}

		if gc.reapSpace == nil {
			// No deletion path wired (unit context); cannot reap.
			continue
		}
		if err := gc.reapSpace(ctx, sp.ID, sp.RootID); err != nil {
			gc.log.Error().Err(err).Str("space_id", sp.ID).Msg("gc: failed to reap orphaned personal space")
			GCErrors.Inc()
			result.Errors++
			continue
		}
		result.OrphanPersonalSpacesDeleted++
		GCOrphanPersonalSpacesDeleted.Inc()
		gc.log.Info().
			Str("space_id", sp.ID).
			Str("owner", sp.Owner).
			Str("name", sp.Name).
			Msg("gc: reaped orphaned personal space (dead owner)")
	}

	result.OrphanProjectSpaces = projectOrphans
	GCOrphanProjectSpaces.Set(float64(projectOrphans))
}

// gcResolverWarmupAttempts / gcResolverWarmupInterval bound the FIRST-sweep
// warm-up retry of the identity resolver (see resolveLiveness): up to ~1 min
// total. Exposed as variables so unit tests can shrink them.
var gcResolverWarmupAttempts = 6
var gcResolverWarmupInterval = 10 * time.Second

// resolveLiveness calls the user resolver, optionally applying a bounded
// warm-up retry on the process's FIRST sweep. It retries while the lookup
// errors or leaves some owners unclassified, up to gcResolverWarmupAttempts,
// pausing gcResolverWarmupInterval between tries (honouring ctx cancellation).
//
// This is a RESOLVER-RPC retry (gateway / GetUser), explicitly NOT a
// KV-consistency retry - the standing kvfs guard forbids driver-side retries
// against NATS KV, never against the identity backend. Retrying is safe: a
// genuinely dead user returns a *determined* false (present in the map), never
// "unknown"; only transient backend failures leave an owner absent, so a retry
// can only turn unknowns into determined answers, never flip a live user to dead.
func (gc *blobGC) resolveLiveness(ctx context.Context, owners []string, warmup bool) (map[string]bool, error) {
	attempts := 1
	if warmup {
		attempts = gcResolverWarmupAttempts
	}

	var (
		liveness map[string]bool
		err      error
	)
	for attempt := 0; attempt < attempts; attempt++ {
		liveness, err = gc.resolver.ResolveLiveness(ctx, owners)
		if err == nil && allOwnersClassified(owners, liveness) {
			return liveness, nil
		}
		if attempt == attempts-1 {
			break
		}
		if warmup {
			gc.log.Info().Int("attempt", attempt+1).Int("of", attempts).
				Msg("gc: identity resolver warming up; retrying owner liveness lookup")
		}
		select {
		case <-ctx.Done():
			return liveness, err
		case <-time.After(gcResolverWarmupInterval):
		}
	}
	return liveness, err
}

// allOwnersClassified reports whether every requested owner has a determined
// liveness answer (present in the map). An empty owner list is trivially
// classified.
func allOwnersClassified(owners []string, liveness map[string]bool) bool {
	for _, o := range owners {
		if _, ok := liveness[o]; !ok {
			return false
		}
	}
	return true
}

// sweepSpaceBlobs forms and executes one space's blob-delete verdict under a
// write-stability gate: the space's reference-subset leader sequences must be
// identical before the reference build and at the verdict. Any cross-bucket
// reference move (restore, delete, version restore) writes into a gated
// subset, so a changed capture means the listings may have straddled a move -
// rebuild once; still moving - defer this space's deletes to the next sweep.
// A candidate deleted here was therefore provably unreferenced across its
// whole verdict window. Writes after the final capture cannot resurrect a
// candidate: a commit or a version restore names only a blob minted inside
// the operation (the restore copies the version's blob before its head
// write, so a trimmed entry's blob is never a head's), and a blob minted
// inside an operation is younger than the cutoff; every other reference
// move (restore from trash, delete) carries a blob that held a live entry
// throughout.
func (gc *blobGC) sweepSpaceBlobs(ctx context.Context, spaceID string, uploads []*UploadSession, cutoff time.Time, result *GCResult) {
	seqs, err := gc.store.SpaceRefSeqs(spaceID)
	if err != nil {
		gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: failed to read reference sequences, skipping space")
		GCErrors.Inc()
		result.Errors++
		return
	}
	firstCapture := time.Now()

	refs, err := gc.buildSpaceReferenceSet(spaceID, uploads)
	if err != nil {
		gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: failed to build reference set for space, skipping")
		GCErrors.Inc()
		result.Errors++
		return
	}

	gc.log.Debug().Str("space_id", spaceID).Int("referenced_blobs", len(refs)).Msg("gc: space reference set built")

	blobs, err := gc.blob.ListBlobs(ctx, spaceID+"/")
	if err != nil {
		gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: failed to list blobs for space")
		GCErrors.Inc()
		result.Errors++
		return
	}

	var candidates []BlobInfo
	for _, blob := range blobs {
		result.BlobsScanned++
		GCBlobsScanned.Inc()

		if refs[blob.Key] {
			continue
		}

		if !blob.LastModified.IsZero() && blob.LastModified.After(cutoff) {
			gc.log.Debug().
				Str("key", blob.Key).
				Time("last_modified", blob.LastModified).
				Msg("gc: orphan too young, skipping")
			continue
		}
		candidates = append(candidates, blob)
	}
	if len(candidates) == 0 {
		return
	}

	check, err := gc.store.SpaceRefSeqs(spaceID)
	if err != nil {
		gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: failed to re-read reference sequences, keeping candidates")
		GCErrors.Inc()
		result.Errors++
		return
	}
	// The window closes at the last capture that answered; a verdict that
	// never reached a re-check (no candidate) or lost a capture has none.
	lastCapture := time.Now()
	observeWindow := func() {
		GCVerdictWindow.WithLabelValues(gc.opts.BucketPrefix).Observe(lastCapture.Sub(firstCapture).Seconds())
	}
	if check != seqs {
		// References moved while the verdict formed: rebuild once inside a
		// fresh capture.
		seqs = check
		refs, err = gc.buildSpaceReferenceSet(spaceID, uploads)
		if err != nil {
			gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: failed to rebuild reference set, keeping candidates")
			GCErrors.Inc()
			result.Errors++
			return
		}
		rescreened := candidates[:0]
		rescued := 0
		for _, blob := range candidates {
			if refs[blob.Key] {
				rescued++
				continue
			}
			rescreened = append(rescreened, blob)
		}
		result.ReferenceRebuilds++
		if rescued > 0 {
			result.CandidatesRescued += rescued
			GCCandidatesKept.WithLabelValues(gc.opts.BucketPrefix, "rebuild-caught").Add(float64(rescued))
			GCReferenceRebuilds.WithLabelValues(gc.opts.BucketPrefix, "rescued").Inc()
			gc.log.Info().Str("space_id", spaceID).Int("rescued", rescued).
				Msg("gc: rebuild found live references for delete candidates")
		} else {
			GCReferenceRebuilds.WithLabelValues(gc.opts.BucketPrefix, "empty").Inc()
			gc.log.Info().Str("space_id", spaceID).Int("candidates", len(rescreened)).
				Msg("gc: rebuild found no live references, the candidates stand")
		}
		candidates = rescreened
		if len(candidates) == 0 {
			observeWindow()
			return
		}
		check, err = gc.store.SpaceRefSeqs(spaceID)
		if err != nil {
			gc.log.Error().Err(err).Str("space_id", spaceID).Msg("gc: failed to re-read reference sequences after rebuild, keeping candidates")
			GCErrors.Inc()
			result.Errors++
			return
		}
		lastCapture = time.Now()
		if check != seqs {
			result.CandidatesDeferred += len(candidates)
			GCCandidatesKept.WithLabelValues(gc.opts.BucketPrefix, "write-conflict-deferred").Add(float64(len(candidates)))
			gc.log.Info().Str("space_id", spaceID).Int("deferred", len(candidates)).
				Msg("gc: concurrent reference writes, deferring the space's blob deletes to the next sweep")
			observeWindow()
			return
		}
	}
	observeWindow()

	for _, blob := range candidates {
		if ctx.Err() != nil {
			return // sweep lease lost mid-space - stop deleting immediately
		}
		if gc.opts.GCDryRun {
			result.WouldDelete++
			GCWouldDelete.Inc()
			gc.log.Info().
				Str("key", blob.Key).
				Int64("size", blob.Size).
				Time("last_modified", blob.LastModified).
				Msg("gc: would delete orphaned blob (dry-run)")
			continue
		}
		if err := gc.blob.Delete(ctx, blob.Key); err != nil {
			gc.log.Error().Err(err).Str("key", blob.Key).Msg("gc: failed to delete orphaned blob")
			GCErrors.Inc()
			result.Errors++
			continue
		}
		result.BlobsDeleted++
		GCBlobsDeleted.Inc()
		gc.log.Info().
			Str("key", blob.Key).
			Int64("size", blob.Size).
			Msg("gc: deleted orphaned blob")
	}
}

// buildSpaceReferenceSet builds the set of S3 blob keys referenced by a
// single space's metadata (nodes, versions, trash) plus any in-flight
// uploads for that space. Called once per space during GC to keep peak
// memory proportional to the largest space, not the total system.
func (gc *blobGC) buildSpaceReferenceSet(spaceID string, uploads []*UploadSession) (map[string]bool, error) {
	refs := make(map[string]bool)

	nodes, err := gc.store.ListNodesBySpace(spaceID)
	if err != nil {
		return nil, err
	}
	nodesListed := time.Now()
	for _, n := range nodes {
		if n.BlobID != "" {
			refs[BlobKey(n.SpaceID, n.BlobID)] = true
		}
	}

	versions, err := gc.store.ListVersionsBySpace(spaceID)
	if err != nil {
		return nil, err
	}
	for _, v := range versions {
		if v.BlobID != "" {
			refs[BlobKey(v.SpaceID, v.BlobID)] = true
		}
	}

	for _, u := range uploads {
		if u.SpaceID == spaceID && u.BlobID != "" {
			refs[BlobKey(u.SpaceID, u.BlobID)] = true
		}
	}

	// The gap a cross-bucket reference move (restore, delete-to-trash) can
	// straddle: measured up to the trash listing's start.
	GCVerdictGap.WithLabelValues(gc.opts.BucketPrefix).Observe(time.Since(nodesListed).Seconds())
	trashEntries, err := gc.store.ListTrash(spaceID)
	if err != nil {
		return nil, err
	}
	for _, t := range trashEntries {
		if t.Node.BlobID != "" {
			refs[BlobKey(t.SpaceID, t.Node.BlobID)] = true
		}
	}

	return refs, nil
}
