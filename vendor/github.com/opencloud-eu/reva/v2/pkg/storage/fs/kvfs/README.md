# KVFS - NATS JetStream KV + S3 storage driver for reva

> **Status: alpha.** KVFS is under active development. The on-disk format,
> driver options, metrics, and operational characteristics may still change.
> Contributed in good faith under the Apache License 2.0 with **no
> warranties or guarantees of fitness for any particular purpose** - see
> [`LICENSE`](../../../../../../../LICENSE).

KVFS is a `storage.FS` implementation that stores **metadata in NATS JetStream KV
buckets** and **blobs in any S3-compatible object store**. It is designed as a
peer to the canonical `decomposedfs` / `posix` driver, but **without any local
disk state**: every byte of file content and every piece of metadata lives in a
network-replicated backend, so OpenCloud pods can be stateless and scaled
horizontally.

## Origin and acknowledgments

KVFS was designed and authored by **Bernard Gutermann** at **Sekops Sàrl**
(<https://sekops.ch>), motivated by the architectural direction the OpenCloud
maintainers articulated in
[opencloud-eu/opencloud#1314](https://github.com/opencloud-eu/opencloud/issues/1314)
(NATS-backed upload session storage on top of S3 blobs, removing the RWX volume
requirement). KVFS generalises that idea to all metadata.

The driver was incubated against a multi-node Kubernetes deployment before
being proposed upstream. Source contributed under the Apache License 2.0;
copyright retained by Sekops Sàrl per the license terms - see per-file headers
for the full copyright notice.

## 1. Overview

| | KVFS | decomposedfs / posix |
|---|---|---|
| Metadata store | NATS JetStream KV (msgpack values) | Local filesystem (xattrs / sidecar files) |
| Blob store | S3 (minio, AWS, …) | Local filesystem or S3 |
| Pod state | Stateless (no PVCs) | Requires a shared filesystem (PVC, NFS, CephFS) |
| HA model | NATS R≥3 + S3 replication | Filesystem-dependent |
| Concurrency | Optimistic CAS on KV revisions | File locks + xattr CAS |
| Target use case | Cloud-native, horizontally scaled deployments | Single-host or shared-FS deployments |

KVFS implements the `storage.FS` interface defined in
[`reva/v2/pkg/storage/storage.go`](../../storage.go). Two instances of KVFS
typically run side-by-side in OpenCloud, one for `storage-users` and one for
`storage-system`, distinguished by `bucket_prefix` (default `oc-` and `sys-`).

## 2. Architecture

```
                ┌─────────────────────────────────────────┐
                │  OpenCloud pod (storage-users / system) │
                │                                         │
                │   ┌───────────────────────────────┐     │
                │   │   storage.FS  (kvfsDriver)    │     │
                │   └───────────┬───────────────────┘     │
                │       ┌───────┴────────┐                │
                │       ▼                ▼                │
                │   KVStore           BlobStore           │
                │  (kvstore.go)      (blobstore.go)       │
                │       │                │                │
                │       │       ┌────────┘                │
                │       │       │   blobGC (gc.go)        │
                │       │       │                         │
                └───────┼───────┼─────────────────────────┘
                        │       │
                        ▼       ▼
              ┌─────────────────────┐  ┌─────────────────────┐
              │  NATS JetStream KV  │  │  S3 (minio / AWS)   │
              │  7 buckets, R≥3     │  │  bucket: opencloud  │
              └─────────────────────┘  └─────────────────────┘
```

Components:

- **`kvfsDriver`** ([`kvfs.go`](kvfs.go), with one file per operation group:
  [`initiate.go`](initiate.go), [`commit.go`](commit.go), [`touch.go`](touch.go),
  [`upload.go`](upload.go), [`spaces.go`](spaces.go), [`move.go`](move.go),
  [`revisions.go`](revisions.go), [`trash.go`](trash.go)) - implements every
  `storage.FS` method; orchestrates KV + S3.
- **`KVStore`** ([`kvstore.go`](kvstore.go)) - typed wrapper around NATS KV
  with msgpack codec, CAS, and generic list helpers.
- **`BlobStore`** ([`blobstore.go`](blobstore.go)) - minio-go client; single
  PUT/GET + S3 multipart upload primitives.
- **`blobGC`** ([`gc.go`](gc.go)) - distributed garbage collector for orphaned
  blobs and expired upload sessions.
- **Metrics** ([`metrics.go`](metrics.go)) - 12 Prometheus collectors.
- **`Options`** ([`options.go`](options.go)) - config struct with `mapstructure`
  bindings.

## 3. Data model

### 3.1 NATS KV buckets

Seven buckets, each prefixed with `Options.BucketPrefix` (default `"oc"`).
All values are msgpack-encoded; KV revision numbers drive CAS.

| Bucket | Key | Value type | Purpose |
|---|---|---|---|
| `<prefix>-nodes` | `<spaceID>.<nodeID>` | [`NodeEntry`](node.go#L38) | Per-node metadata (file or directory): name, size, mtime, blob ID, mime, owner, checksum, grants, lock, favorites, custom metadata |
| `<prefix>-children` | `<spaceID>.<parentID>` | [`ChildMap`](kvstore.go) (`map[name]nodeID`) | Directory listing |
| `<prefix>-spaces` | `<spaceID>` | [`SpaceEntry`](node.go#L90) | Space root (type, owner, name, quota, root nodeID) |
| `<prefix>-trash` | `<spaceID>.<trashKey>` | [`TrashEntry`](node.go#L101) | Soft-deleted item with full node snapshot + original path |
| `<prefix>-versions` | `<spaceID>.<nodeID>.<versionKey>` | [`VersionEntry`](node.go#L113) | File revision: blob ID (its own; a restore copies it for the head), size, etag, checksum, content date, snapshot time |
| `<prefix>-uploads` | `<uploadID>` | [`UploadSession`](node.go#L126) | TUS multipart upload state (S3 multipart ID, parts, offset, expiry, if-match, client modification time, lock id) |
| `<prefix>-locks` | `<lockKey>` (e.g. `gc-sweep`) | JSON `kvLockEntry` | Distributed locks for cross-pod coordination |

**Why msgpack:** compact, schema-flexible, widely supported. msgpack tags on
each struct field are short (2–4 chars) to minimize KV value size.

### 3.2 S3 layout

Blobs live under `s3://<bucket>/<spaceID>/<pathified-blobID>`. The
"pathification" splits a flat UUID into a 2-level hex prefix to keep S3 list
operations bounded (see `BlobKey()` in [`blobstore.go`](blobstore.go)). A node
references its blob by `BlobID`; a version entry keeps the `BlobID` its content
had. A restore is the one copy: the head gets a fresh blob copied server-side
from the version's, so the entry keeps its own blob and GC (§7) can reclaim it
once trimmed; only GC deletes blobs that trims or deletes leave unreferenced.

### 3.3 Identity model

- **Node ID = UUID**, stable for the lifetime of the node (and persists across
  rename/move).
- **Space ID = UUID**, equal to the **root node ID** for personal/project
  spaces (KVFS invariant; see `ToResourceInfo` in [`node.go:184`](node.go#L184)).
- **Path is derived**, not stored: `buildPath` walks `ParentID` chains from the
  node up to the space root.
- **References**: a path in a reference is relative to the referenced node (the
  space root when the reference names none), and path `.` names the referenced
  node itself; writes refuse a parent that is not a folder (NotFound to callers who
  may not see it), and creates, uploads, moves and deletes refuse a referenced node in
  a trashed directory (NotFound).

## 4. Operations - `storage.FS` mapping

How each interface method translates to backend operations. "CAS-retried" means
the operation runs in a loop of up to `MaxCASRetries` attempts (100 by default)
with full-jitter exponential backoff capped at 1 s; see [`cas.go`](cas.go).

### 4.1 Namespace

| Method | KV ops | S3 ops | Notes |
|---|---|---|---|
| `CreateDir` | CAS `nodes` create + CAS `children` of parent + tree-size propagation | - | MTime + ETag propagated to space root via `propagateTreeSize` |
| `TouchFile` | CAS `nodes` create + CAS-checked `children` of parent | - | Creates an empty file that keeps the client's modification time; an existing node is `AlreadyExists` (callers then upload the empty content); `markprocessing` only flags an existing node |
| `Move` | CAS update of (old parent `children`, new parent `children`, node `ParentID`) - 3-phase | - | The node keeps its MTime and ETag; the parents and their ancestors propagate; emits `ItemMoved`. A move onto the node's own name is a no-op; the origin is the parent that lists the node under any name (its own parent while it lists it, else the listing the client's path names), so a node a failed move left half moved is moved from where it is listed; by an id-only reference the origin falls back to the node's own parent and, when that parent does not list the node, no name is removed and the size delta is skipped and counted (`kvfs_move_size_delta_skipped_total`) |
| `Delete` | Snapshot to `trash` under the node-id key + remove from parent `children` | - | Soft delete; a locked node needs its lock id; a directory stays in KV marked `Trashed`, and nothing below it can be created, uploaded, moved or deleted by id until restored (uploads already in flight still commit); emits `ItemTrashed`. Blob deletion deferred until `PurgeRecycleItem`; a repeated Delete re-arms the node's one entry; a folder's size is read inside its trashed-mark CAS and only that is subtracted from the ancestors (read at the leader when the mark failed) |
| `CreateReference` | - | - | **Not supported** - symlinks are out of scope |
| `GetPathByID` | Walk `ParentID` via `nodes` reads | - | |
| `GetMD` | `nodes` get | - | Permission-gated; a revision key `<nodeID>.REV.<key>` as opaque ID stats that version (Stat + ListFileVersions) |
| `ListFolder` | `children` get + batched `nodes` get (`GetNodes`, 50-way concurrency) | - | Permission-filtered |

### 4.2 Data plane

| Method | KV ops | S3 ops | Notes |
|---|---|---|---|
| `Upload` (simple PUT) | `commitFileNode` CAS-retry | `PUT` (single object) | Streams body → S3 while computing SHA-1; the file keeps the client's modification time (`X-OC-Mtime`, TUS `mtime`); an overwrite checks the lock again with `X-Lock-Id` or the lock id from initiation; emits `FileUploaded` |
| `InitiateUpload` (TUS) | `PutUpload` (new session) | - | Returns TUS session ID in storage map; sessions only after the permission check; a missing parent of a non-empty upload gets the simple protocol only, other errors are returned; a folder target is `PreconditionFailed`; an existing file's lock is checked (a locked file needs its lock id); an empty upload commits here and keeps the replaced content as a version or fails |
| `WriteChunk` (TUS) | - | - | Appends to the upload cache (disk or NATS stream); the persisted session's offset reconciles from the cache; gauge `kvfs_upload_in_flight{protocol="tus"}` |
| `FinishUpload` (TUS) | `commitNode` CAS-retry + `DeleteUpload` | one `PUT` via `blob.Upload` | Computes SHA-1 over the staged body; minio-go sends ≤16 MiB bodies (driver-buffered) in one PUT and larger ones multipart, buffering each part itself; an overwrite checks the lock with the lock id from initiation, and a refusal by the lock discards the session (423); emits `FileUploaded` |
| `Terminate` (TUS) | `DeleteUpload` | `AbortMultipartUpload` (legacy sessions only) | Drops the staging cache |
| `Download` | `nodes` get | `GET` (stream) | A revision key as opaque ID streams that version (ListFileVersions + InitiateFileDownload); empty content has no blob and reads as nothing |

### 4.3 Spaces

| Method | KV ops | S3 ops | Notes |
|---|---|---|---|
| `CreateStorageSpace` | `PutSpace` + create root `NodeEntry` | - | Personal & project; root node ID == space ID |
| `ListStorageSpaces` | `ListSpaces` (filtered scan) | - | Filters: owner, type, ID, `+grant:` membership |
| `UpdateStorageSpace` | CAS `PutSpace` | - | Updates name, quota |
| `DeleteStorageSpace` | Recursive `nodes` + `children` + `trash` + `versions` + `uploads` deletion | Cascading blob deletes, multipart aborts | Hard delete; every listing runs before the first delete, the root node is deleted last, the space entry after that (see section 7 on root-less entries) |
| `GetQuota` | Sum of root `NodeEntry.Size` (treesize) | - | Returns (total, used, remaining) |
| `CreateHome` / `GetHome` | - | - | `CreateHome` is a no-op; `GetHome` returns `"/"` so the gateway resolves home via WebdavNamespace |

### 4.4 Trash, versions, grants, locks, metadata

| Method | KV ops | S3 ops | Notes |
|---|---|---|---|
| `ListRecycle` | `ListTrash(spaceID)` | - | |
| `RestoreRecycleItem` | `PutNode` + CAS-checked parent `children` update + `DeleteTrash` | - | `restoreRef` supports move-on-restore; idempotent (`NotFound` on missing key); a file keeps its MTime and ETag, a directory its MTime with a fresh ETag; the restored item carries no lock; a name that maps to another node is `AlreadyExists` and the item stays in the trash; a file restore retried after a half done attempt (node linked, entry still listed) completes and counts the size once; a retry that finds the node unlinked at the target (a restore that died before its link, or a delete that died before removing the node) links it; a node live at another path answers `AlreadyExists` |
| `PurgeRecycleItem` | `DeleteTrash` (the claim), leader reads of the node, the record's purging mark (`PutNode`; created for a file), `DeleteVersion` per entry of the file | `Delete` (blob) | Idempotent; version blobs are reclaimed by the sweep; a node a half-done delete left behind is removed; a child's parent is read at the leader before it is destroyed, and a leader read that fails aborts the purge (the entry is re-armed, nothing is left behind a destroyed folder); a claimed entry whose node is live and linked at the leader is left undestroyed (young: re-armed, `Aborted`; stale: the entry is dropped, the content kept) and counted in `kvfs_trash_purge_skipped_total`, as is a child the leader reports under another parent and content another listed entry of the node still names |
| `EmptyRecycle` | Bulk `DeleteTrash` (claims), leader reads, purging marks, `DeleteVersion` per entry of each file | Bulk `Delete` | Version blobs are reclaimed by the sweep; skips and counts the same items a purge leaves undestroyed |
| `ListRevisions` | `ListVersions(spaceID, nodeID)` | - | Keys are revision keys (decomposedfs/posix format), so ocdav can address a version |
| `DownloadRevision` | `GetVersion` | `GET` | Accepts revision and bare keys; a revision key's node is authorized in the reference's space (as in decomposedfs), a bare key uses the reference's node; an entry absent from the direct read is confirmed at the leader before a `NotFound` |
| `RestoreRevision` | `PutVersion` (current → new entry) + CAS `PutNode` + trim | `Copy` (the version's blob to a fresh head blob, before the head write) | Restores the node the key names, as `DownloadRevision` resolves it; the restored entry stays listed with its own blob; a refused restore discards the copy; trimming runs after the head commit and never drops it; an entry absent from a direct read is confirmed at the leader before the refusal |
| `AddGrant` / `RemoveGrant` / `UpdateGrant` | CAS update of `NodeEntry.Grants` | - | Inline ACL; CAS-retried |
| `DenyGrant` | - | - | **Not supported** |
| `ListGrants` | `nodes` get | - | Populates `Opaque` with role metadata |
| `GetLock` / `SetLock` / `RefreshLock` / `Unlock` | CAS update of `NodeEntry.Lock` | - | Inline lock with TTL; expired locks treated as absent; a live lock is also in resource infos (opaque `lock`, JSON) for WebDAV lock discovery, with its owner's identity provider and plain opaque entries (ocdav's `lockownername`, `locktime`, XML-escaped there because ocdav writes them into PROPFIND unescaped). As in decomposedfs: locking a locked node is `PreconditionFailed`; a refresh names the lock by `existingLockID` or its own id and replaces it as given; refresh and unlock need the holder (same app, and for a user's lock that user calling), except for shared locks |
| `SetArbitraryMetadata` / `UnsetArbitraryMetadata` | CAS update of `NodeEntry.Metadata` | - | |
| `AddLabel` / `RemoveLabel` (favorites) | CAS update of `NodeEntry.Favorites` | - | Only `"favorite"` label supported (parity with decomposedfs); other labels return `BadRequest` |

## 5. Concurrency model

KVFS uses **optimistic concurrency with CAS** via NATS JetStream's per-key
revision numbers. There are no cross-key transactions.

- **Create** uses `expectedRev = 0` (key must not exist).
- **Update** uses the revision returned by the most recent `Get` as
  `expectedRev`. Mismatch yields `ErrCASConflict`.
- **Retry**: every CAS-bound mutation runs in a loop bounded by
  `MaxCASRetries` (100 by default), with full-jitter exponential backoff capped
  at 1 s (`casBackoff` in [`cas.go`](cas.go)).
- **Conflict resolution for `PutChildren`**: on a create conflict, the helper
  re-reads, merges the new entry into the existing children map, and retries.
  This handles the common "two creates race" case without escalating an error.
- **Tree-size propagation** (`propagateTreeSize`) walks ancestors and updates
  `Size`. If an ancestor CAS fails after retries, the failure is recorded on
  the `kvfs_tree_size_drift_total` counter and propagation stops - the node
  itself is correct, only the ancestor sums may be slightly stale.
  The walk ends at the first trashed ancestor its parent no longer lists at the
  leader: the detached folder keeps the size it holds for its restore, and the
  delete that detached it settled the live tree above with the size it read at its
  mark; a mark on a folder still listed is stale and the folder counts as live.

There are no global transactions, so a process crash mid-mutation can leave
orphan blobs (no metadata pointing at them) or stale upload sessions. Both
are handled by GC (§7).

## 6. Upload pipeline

KVFS supports two upload protocols, both committing through the same
`commitFileNode` CAS path so the on-disk state is identical.

### 6.1 Simple PUT (`Upload`)

```
client ── PUT body ──▶ kvfs.Upload
                          │
                          ├─▶ checkQuota
                          ├─▶ blob.Upload (S3 single PUT, hashing SHA-1 inline)
                          └─▶ commitFileNode (CAS-retried)
                                   ├─ overwrite: snapshot the replaced head into a VersionEntry (a CAS retry also keeps a racing writer's content)
                                   ├─ create: add the node to the parent children map
                                   ├─ CAS update of NodeEntry (with new BlobID)
                                   ├─ propagate tree size
                                   └─ trim version entries to MaxVersions (after the commit; blobs left to GC)
```

Emits `events.FileUploaded`.

The simple-upload id that `InitiateUpload` hands out is `<ref>/<path>?<query>` (`if-match`,
`tus-sibling`, `mtime`, `lock-id`). The query is always present and is read from the last `?`, so file names may
contain `?`, `&` or `=`.

### 6.2 TUS resumable (`InitiateUpload` / `WriteChunk` / `FinishUpload`)

```
InitiateUpload  ──▶  PutUpload (new UploadSession in `uploads` bucket)
                ──▶  return TUS session ID

WriteChunk(n)   ──▶  upload cache append (disk file or NATS object stream)

FinishUpload   ──▶  blob.Upload (ONE S3 PUT ≤16 MiB, multipart above -
               ──▶  commitFileNode (same path as simple)      minio-go buffers each part)
               ──▶  DeleteUpload (session)

Terminate      ──▶  drop staging cache (+ S3 AbortMultipartUpload on legacy
               ──▶  DeleteUpload (session)                    multipart sessions)
```

Implements `tusd.Core`, `tusd.Terminater`, and `tusd.LengthDeferrer`. The
`UploadInFlight{protocol}` gauge tracks both protocols; `FinishUpload` uses
`defer` to ensure decrement and session cleanup on every exit path.

## 7. Garbage collection

The `blobGC` loop runs on `Options.GCInterval` (default 24 h). A storage
service builds the driver twice in one process, for the gRPC storage provider
and for the HTTP data provider; the service configs (`DataProviderDrivers`,
storage-system's data provider map, the `uploads` CLI) pass `gc_enabled` and
`gc_run_on_start` as false to the data provider instance, so one loop runs per
service and pod. Version trimming happens on the data provider's uploads and
relies on that twin's loop to reclaim the trimmed blobs. Each sweep:

1. **Acquire the sweep lease** `gc-sweep` in the `locks` bucket (holder =
   hostname plus a per-instance uuid prefix, so co-located instances never
   share a holder; 90 s TTL renewed every 30 s; a lost lease fences the
   sweep; `withSweepLease`). A lease another holder has is retried every
   `initialSweepRetryInterval` within `initialSweepRetryBudget`
   (`runSweepWithRetry`, start and interval ticks alike) before the sweep
   defers to the next tick.
2. **Read the upload sessions once** (`ListAllUploadEntries`), then **list
   spaces** and run **identity-orphan reaping** (dead-owner personal spaces;
   project spaces are only surfaced).
3. **Residue sweep** (`reconcileResidue`): spaces absent from the re-listed
   space listing are ghost candidates; each is confirmed absent at the leader
   and skipped while any of its KV entries is younger than the cutoff (space
   creation writes the space entry last), then its KV keys, staged upload
   bodies and S3 prefix are reaped.
4. **Per space, the gated blob verdict** (`sweepSpaceBlobs`):
   - capture the space's reference-subset leader sequences (`SpaceRefSeqs`:
     nodes, versions, trash);
   - build the reference set - union of `BlobID`s referenced by `nodes`,
     `versions`, `trash` listings plus the sweep-start upload sessions
     (`buildSpaceReferenceSet`);
   - list S3 blobs under the space prefix; a blob unreferenced **and** older
     than `Options.GCMinAge` (default 24 h) is a delete candidate. The age
     guard covers every reference written after the capture: fresh blobs are
     young, and a session created after the sweep-start read stages a young
     blob.
   - re-read the sequences. Unchanged → delete the candidates (or log under
     `GCDryRun`). Changed → rebuild once (candidates found live are
     `rebuild-caught`); changed again → defer the space's deletes to the next
     sweep (`write-conflict-deferred`). Every rebuild is counted by outcome
     (`kvfs_gc_reference_rebuilds_total`: `rescued`, `empty`); each space
     that reached the re-check observes its window, first to last capture
     (`kvfs_gc_verdict_window_seconds`), and each build the gap from the end
     of its nodes listing to the start of its trash listing
     (`kvfs_gc_verdict_gap_seconds`). Any cross-bucket reference move
     (restore, delete-to-trash, version restore) writes into a gated subset,
     so a straddled listing cannot produce an executed delete on its own; a
     version restore names a blob it copied before its head write, so a
     trimmed entry's blob can be reclaimed without touching any head.
5. **Reconcile children and trash** per space (`reconcileChildren`,
   `reconcileTrash`): crash residue repair. Listings only nominate
   candidates; every removal is confirmed at the stream leader (node
   existence and parent for children entries; liveness, reachability and a
   `GCMinAge` age guard for trash entries). Trash entries sharing a node id
   and a blob, whose node is gone or unlinked at the leader, are reduced to
   one (newest deletion time, then the node-id key;
   `kvfs_gc_trash_deduped_total`); young entries always survive. Stale and
   duplicate entries are deleted at the revision read right before, and an
   entry whose deletion time moved since the listing is kept, so a delete
   that re-armed the node-id key meanwhile keeps its entry. A children entry whose node the
   leader reports under another parent is removed only when that parent
   lists the node under its own name; otherwise it is the node's only
   listing and is kept and counted (`kvfs_gc_children_kept_total`, one log
   line per entry with the node id). Two names of one parent for one node
   are reduced to the node's own name, or both kept and counted when
   neither matches. Then the orphan reapers (`gc_orphans.go`): a live node
   whose parent is a live directory and which no children map lists is
   remembered and, when this process's previous sweep saw it too, re-linked
   under its own ParentID and Name after the leader confirms the node, the
   parent and that the name is free; it is never deleted. A node a trash
   entry names (listed, or under the node-id key at the leader) is a delete
   that did not finish and is left to the purge (`in_trash`); a file whose
   blob is gone is a failed upload's residue and is left alone
   (`blob_missing`). A version entry whose node is gone at the leader is
   spared when a listed trash entry naming the node is confirmed at the
   leader, or when the node or the node-id trash key is back at the leader
   right before the verdict (a restore inside the window), otherwise
   deleted. Both start
   in dry-run (`gc_orphan_reaper_live`, `gc_orphan_version_reaper_live`) and
   report would-act counts; the memory of unlinked nodes is per process, so
   two pods alternating the lease each need two sweeps.
6. **Clean expired upload sessions**: `cleanExpiredUploads` aborts the S3
   multipart and deletes the `uploads` entry for any session past its expiry;
   a failed delete counts as an error and keeps the session for the next
   reap. A failed abort counts an error and
   `kvfs_multipart_abort_failures_total{site="expired-reaper"}` and keeps the
   session while it has been expired for at most `uploadAbortGiveUp` (24 h);
   past that bound the session is dropped anyway, counted in
   `kvfs_gc_upload_sessions_abandoned_total`, and one error line names the
   session, space, blob and multipart ids whose parts must be aborted by hand
   (deployment runbook, "Abandoned multipart parts"). An abort answered with
   `NoSuchUpload` is the aborted state and converges. The expiry of a session
   without an `Expires` stamp is its revision's `Created` plus the session TTL;
   a corrupt entry carries no multipart id and never reaches an abort. The
   ghost reap drops a session over a failed abort (its space is gone) and
   counts `site="ghost-reap"`. Then compact upload tombstones
   (`PurgeDeletedUploads`).
7. **Release lock**.

**Root-less space entries.** `DeleteStorageSpace` lists trash, versions and
uploads before its first delete, deletes the root node last and the space
entry after that, so a listing failure leaves the space whole for a retry. A
crash or a failed entry delete between the two final steps still leaves an
entry without a root: hidden from space listings (so the provider answers
NotFound) while the owner's next `CreateHome` answers AlreadyExists. Step 4
therefore begins with `checkSpaceRoot`: a `GetNode` of the root (leader
confirmed on a miss, so a lagging replica never reports a live space); a
miss is counted (`kvfs_gc_rootless_spaces_total`, one warning with id, type,
owner and age) and, once the entry's `MTime` is older than `GCMinAge`, the
teardown is completed through the same `reapSpace` path as identity reaping
(`kvfs_gc_rootless_spaces_repaired_total`; `GCDryRun` reports a would-delete
instead). The per-space upload listing behind both paths skips entries it
cannot decode (`kvfs_kv_uploads_undecodable_skipped_total`) instead of
failing, so one corrupt session cannot block every teardown; the corrupt
reaper in step 6 removes such entries after the session TTL.

`GCRunOnStart` triggers an immediate sweep at process boot. All counters
(`kvfs_gc_blobs_*_total`, `kvfs_gc_run_duration_seconds`) are exported.

Between sweeps the **upload reap ticker** (`uploadReapLoop`, every
`Options.GCUploadReapInterval`, default 1 h, `0` disables) runs
`reapUploadsTick` under the same lease: compact the upload tombstones first,
then list the bucket and run step 6's reaper on the listing. The tick is not
a sweep: it observes neither `kvfs_gc_run_duration_seconds` nor the blob
counters, and it reports each run in
`kvfs_gc_upload_reap_runs_total{prefix,outcome}` (`ok`, `lock_held` when the
lease is held elsewhere, `error` when the tick could not take or keep the
lease or list the bucket) and the log line `gc: upload reap tick completed`.
A tick that finds the lease held waits for the next tick rather than
retrying; with it, an expired session or a failing abort surfaces within the
hour instead of the sweep interval.

## 8. Configuration

All fields are loadable from a `map[string]interface{}` via `mapstructure`
(see [`options.go`](options.go)). When wired through OpenCloud's
`storage-users` or `storage-system` services, env-var names are
`STORAGE_{USERS,SYSTEM}_KVFS_*`.

| Field | mapstructure key | Default | Purpose |
|---|---|---|---|
| `NATSNodes` | `nats_nodes` | `[nats:4222]` | NATS endpoints |
| `NATSUsername` / `NATSPassword` | `nats_username` / `nats_password` | - | NATS auth |
| `NATSReplicas` | `nats_replicas` | `1` | KV stream replication factor (use `3` for HA) |
| `S3Endpoint` | `s3.endpoint` | - | S3 endpoint URL |
| `S3Region` | `s3.region` | - | S3 region |
| `S3Bucket` | `s3.bucket` | - | Bucket for blobs |
| `S3AccessKey` / `S3SecretKey` | `s3.access_key` / `s3.secret_key` | - | S3 credentials |
| `BucketPrefix` | `bucket_prefix` | `oc` | KV bucket name prefix |
| `MountID` | `mount_id` | - | Storage provider mount id (set by the provider); prefixes the simple-upload reply id |
| `DisableVersioning` | `disable_versioning` | `false` | Skip version creation on overwrite |
| `MaxVersions` | `max_versions` | `0` (unlimited) | Per-file cap on version entries |
| `GCEnabled` | `gc_enabled` | `false` | Run the GC loop |
| `GCInterval` | `gc_interval` | `24h` | Sweep frequency |
| `GCMinAge` | `gc_min_age` | `24h` | Minimum blob age before deletion |
| `GCDryRun` | `gc_dry_run` | `false` | Log-only mode |
| `GCRunOnStart` | `gc_run_on_start` | `false` | Immediate sweep at boot |
| `GCUploadReapInterval` | `gc_upload_reap_interval` | `1h` | Upload reap tick between sweeps (compaction, then the reap); `0` disables |
| `GCOrphanReaperLive` | `gc_orphan_reaper_live` | `false` | Re-link nodes no folder lists under their own parent (`false` = count only) |
| `GCOrphanVersionReaperLive` | `gc_orphan_version_reaper_live` | `false` | Delete version entries whose file is gone and not in the trash (`false` = count only) |
| `AuthoritativeReadTimeout` | `authoritative_read_timeout` | `5s` | Bound on one authoritative leader read |
| `ListingTimeout` | `listing_timeout` | `60s` | Bound on one KV listing proving completeness |

Trimming removes version entries only and relies on `gc_enabled` to reclaim
their blobs. Entries are ordered by when they were taken, not by their content
dates, which clients set. At the cap a restore keeps the restored entry and drops
the oldest other one; at `max_versions = 1` the replaced content is not kept.

## 9. Observability

### 9.1 Metrics ([`metrics.go`](metrics.go))

| Metric | Type | Labels | Purpose |
|---|---|---|---|
| `kvfs_cas_retries_total` | counter | `operation` | Total number of CAS retry attempts in the kvfs driver |
| `kvfs_cas_exhausted_total` | counter | `operation` | Total number of CAS retry loops that exhausted all attempts |
| `kvfs_cas_conflicts_total` | counter | `bucket` | Total number of CAS conflict errors detected |
| `kvfs_max_cas_retries` | gauge | `prefix` | Effective MaxCASRetries bound per kvfs instance (labeled by bucket prefix) |
| `kvfs_max_delete_depth` | gauge | `prefix` | Effective MaxDeleteDepth bound per kvfs instance (labeled by bucket prefix) |
| `kvfs_kv_authoritative_reads_total` | counter | `bucket`, `outcome` | Authoritative leader reads confirming a direct-read miss, by bucket and outcome (lag_caught, confirmed_absent, error, verified) |
| `kvfs_kv_authoritative_read_duration_seconds` | histogram | `bucket` | Duration of authoritative leader reads in seconds, by bucket |
| `kvfs_kv_authoritative_read_bytes_total` | counter | `bucket` | Value bytes fetched by authoritative leader reads, by bucket |
| `kvfs_authoritative_read_timeout_seconds` | gauge | `prefix` | Effective authoritative leader-read timeout per kvfs instance (labeled by bucket prefix) |
| `kvfs_kv_listing_entries_after_marker_total` | counter | `bucket` | Entries consumed after the count-based end marker, by bucket |
| `kvfs_kv_listing_follower_behind_total` | counter | `bucket` | Listings whose consumer reported nothing pending below the leader's last subset sequence, by bucket |
| `kvfs_listing_timeout_seconds` | gauge | `prefix` | Effective KV listing drain timeout per kvfs instance (labeled by bucket prefix) |
| `kvfs_kv_operation_duration_seconds` | histogram | `bucket`, `op` | Duration of NATS KV operations in seconds |
| `kvfs_blob_operation_duration_seconds` | histogram | `op` | Duration of S3 blob operations in seconds |
| `kvfs_upload_in_flight` | gauge | `protocol` | Number of uploads currently in progress (per-pod lifetime counter; may drift - see kvfs_oldest_upload_age_seconds) |
| `kvfs_oldest_upload_age_seconds` | gauge | `prefix` | Age of the oldest in-flight TUS upload session in seconds (0 if none), per bucket prefix |
| `kvfs_upload_sessions_total` | gauge | `prefix` | Total number of TUS upload sessions in the uploads bucket, per bucket prefix |
| `kvfs_children_value_bytes` | histogram | - | Serialised size of a parent's children map in bytes (per PutChildren) |
| `kvfs_upload_aborted_on_cancel_total` | counter | - | TUS uploads terminated because the request context was cancelled |
| `kvfs_idempotent_overwrite_detected_total` | counter | - | Uploads detected as idempotent replays (504 retry recovery) |
| `kvfs_event_queue_dropped_total` | counter | - | Events dropped because the async publish queue was full |
| `kvfs_event_queue_depth` | gauge | - | Current depth of the async event publish queue |
| `kvfs_tus_phase_duration_seconds` | histogram | `phase` | TUS upload phase duration in seconds |
| `kvfs_tus_commit_failures_total` | counter | `class` | TUS commits that failed and discarded their session, by class (blob_upload, staging, legacy, cas_exhausted, quota, store, snapshot, other) |
| `kvfs_tus_discard_failures_total` | counter | `class` | Failed TUS commits whose session discard failed too, by class (the commit classes plus locked, precondition, not_found, permission) |
| `kvfs_trash_purge_skipped_total` | counter | `reason` | Purge and empty-recycle items left undestroyed after the claim, by reason (live-linked-stale, live-linked-young, leader-error, child-reparented, re-trashed, restore-in-flight) |
| `kvfs_gc_trash_deduped_total` | counter | - | Redundant oc-trash entries sharing a node id removed by the GC consistency sweep |
| `kvfs_upload_cache_publish_duration_seconds` | histogram | - | Latency of each NATS JetStream PublishMsg in the upload cache |
| `kvfs_upload_cache_stream_reconcile_failures_total` | counter | `stream` | Upload staging stream config reconciles that failed at the cache's start, by stream; the existing config stays in force |
| `kvfs_temp_file_bytes_in_flight` | gauge | - | Total bytes currently held in the upload cache (per-pod) |
| `kvfs_tree_size_drift_total` | counter | - | Total number of ancestor CAS failures during tree-size propagation |
| `kvfs_gc_blobs_scanned_total` | counter | - | Total number of S3 blobs scanned by garbage collection |
| `kvfs_gc_blobs_deleted_total` | counter | - | Total number of orphaned S3 blobs deleted by garbage collection |
| `kvfs_gc_would_delete_total` | counter | - | Total number of orphaned S3 blobs that would be deleted (dry-run mode) |
| `kvfs_gc_delete_candidates_kept_total` | counter | `prefix`, `reason` | GC delete candidates kept by the write-stability gate, by bucket prefix and reason (rebuild-caught, write-conflict-deferred) |
| `kvfs_gc_reference_rebuilds_total` | counter | `prefix`, `outcome` | Reference-set rebuilds of the GC write-stability gate, by bucket prefix and outcome (rescued, empty) |
| `kvfs_gc_verdict_window_seconds` | histogram | `prefix` | Seconds from the first to the last reference-sequence capture of a space's blob verdict, by bucket prefix |
| `kvfs_gc_verdict_gap_seconds` | histogram | `prefix` | Seconds between the nodes listing and the trash listing of one reference-set build, by bucket prefix |
| `kvfs_gc_errors_total` | counter | - | Total number of errors during garbage collection runs |
| `kvfs_gc_run_duration_seconds` | histogram | - | Duration of garbage collection runs in seconds |
| `kvfs_gc_orphan_personal_spaces_deleted_total` | counter | - | Total number of orphaned personal spaces (dead owner) reaped by GC |
| `kvfs_gc_orphan_project_spaces` | gauge | - | Orphaned project/virtual spaces (dead owner) needing manual review (last sweep) |
| `kvfs_gc_identity_reaping_skipped_total` | counter | - | Total number of GC sweeps that skipped identity reaping (resolver error/empty) |
| `kvfs_gc_identity_unknown_owners` | gauge | - | Distinct space owners whose liveness could not be determined on the last sweep (>0 => degraded identity backend, reaping suppressed) |
| `kvfs_gc_residue_keys_deleted_total` | counter | - | Total number of KV entries of deleted spaces reaped by the GC residue sweep |
| `kvfs_gc_residue_blobs_deleted_total` | counter | - | Total number of S3 blobs of deleted spaces reaped by the GC residue sweep |
| `kvfs_gc_children_reconciled_total` | counter | - | Total number of stale oc-children entries removed by the GC reconciler |
| `kvfs_gc_children_kept_total` | counter | `prefix`, `reason` | Children entries the GC reconciler kept instead of removing, by bucket prefix and reason (unlinked-elsewhere, duplicate-unmatched) |
| `kvfs_move_link_confirm_failures_total` | counter | - | Moves refused because the leader read confirming the origin listing failed |
| `kvfs_move_size_delta_skipped_total` | counter | - | Moves whose origin listing the leader does not hold; the size delta was not moved |
| `kvfs_gc_orphan_nodes_total` | counter | `prefix`, `action` | Live nodes no children map lists, found by the GC orphan reaper, by bucket prefix and action (first_seen, would_relink, relinked, name_taken, in_trash, blob_missing) |
| `kvfs_gc_orphan_versions_total` | counter | `prefix`, `action` | Version entries whose node is gone, found by the GC orphan-version reaper, by bucket prefix and action (would_delete, deleted, spared) |
| `kvfs_upload_commit_refused_total` | counter | `reason`, `protocol` | Commits refused before the link because the parent folder is trashed or missing, by reason (parent_trashed, parent_missing) and protocol (tus, simple) |
| `kvfs_version_write_refusals_total` | counter | `op`, `reason` | Writes refused around a version entry, by operation (overwrite, restore) and reason (snapshot-failed, entry-gone, copy-failed) |
| `kvfs_version_entries_written_total` | counter | `op` | Version entries written to keep replaced content, by operation (overwrite, restore) |
| `kvfs_version_write_retries_total` | counter | `op` | Version writes retried after a lost answer or a leaderless stream, by operation (overwrite, restore) |
| `kvfs_gc_trash_reconciled_total` | counter | - | Total number of stale oc-trash entries removed by the GC consistency sweep |
| `kvfs_gc_expired_uploads_cleaned_total` | counter | - | Total upload sessions reaped by GC (expired, or no expiry and older than the session TTL) |
| `kvfs_gc_corrupt_uploads_reaped_total` | counter | - | Total unparseable upload entries reaped by GC after exceeding the session TTL |
| `kvfs_kv_uploads_undecodable_skipped_total` | counter | `bucket` | Undecodable upload entries skipped by per-space upload listings, by bucket |
| `kvfs_multipart_abort_failures_total` | counter | `site` | S3 multipart abort failures at sites that continue without the abort, by site |
| `kvfs_gc_rootless_spaces_total` | counter | - | Space entries found without a root node by the GC sweep |
| `kvfs_gc_rootless_spaces_repaired_total` | counter | - | Root-less space entries whose teardown the GC sweep completed |
| `kvfs_gc_upload_sessions_abandoned_total` | counter | - | Expired upload sessions dropped after their multipart abort kept failing past the give-up bound; their S3 parts remain for manual cleanup |
| `kvfs_gc_upload_reap_runs_total` | counter | `prefix`, `outcome` | Upload reap ticks per kvfs instance, by bucket prefix and outcome (ok, lock_held, error) |
| `kvfs_kv_ensure_replicas_failures_total` | counter | `bucket` | KV bucket replica upgrades that failed at driver start, by bucket |
| `kvfs_gc_run_blobs_scanned_total` | counter | - | S3 blobs scanned by garbage collection, added per completed run |

#### Authoritative leader reads

A direct KV read a replica answers can trail a just-acknowledged write
(buckets run `allow_direct` at R=3). `GetUpload`, `GetNode` and the resolve
name-miss therefore confirm every miss with ONE `$JS.API.STREAM.MSG.GET`
(answered by the stream leader, never `DIRECT.GET`), bounded by
`authoritative_read_timeout` (default 5 s; deployments size it past the
server's randomized 4-9 s raft election window). Outcomes are semantic:
`lag_caught` means the leader had what the replica's view (or a stale
children map) missed; `confirmed_absent` is a true miss - every create
resolves at least one, so absent is the common outcome; `error` surfaces
leader/decode failures (the operation fails loudly, never a silent
not-found). The children confirm scans the map value with a streaming
decoder instead of materializing it (`scanChildMap`; benchmarked 3–8×
faster and ~7× lighter than a full unmarshal at 1k–50k entries).

Live cost math: per-read latency =
`rate(kvfs_kv_authoritative_read_duration_seconds_sum[5m]) /
rate(kvfs_kv_authoritative_read_duration_seconds_count[5m])`;
reads per created item ≈
`rate(kvfs_kv_authoritative_reads_total{bucket="<prefix>-children"}[5m])`
over the create rate (every new name confirms once; ocdav's MKCOL and TUS
pre-Stats add one each); payload size per read is the directory's
`kvfs_children_value_bytes`.

#### No destructive verdict from a listing alone

KV listings are watcher streams a replica may serve stale or cut short, so a
listing must PROVE completeness before any caller takes a verdict from it. It
ends only when delivery covers a leader read of the subset's last sequence
taken after the last delivery: the leader is read at the count marker, at a
zero-pending delivery while no target is known, whenever delivery reaches a
target read earlier (re-read until a fresh read is covered), and after one
second without a delivery. The consumer's own pending count never ends a
listing on its own: an R1 ordered consumer may sit on a lagging follower, and
a zero reported below the leader's sequence is counted in
`kvfs_kv_listing_follower_behind_total`. nats.go's count-based end marker
alone never ends a listing either - an in-place rewrite during the drain
satisfies the count while the rewritten key is still undelivered. Everything
else - watcher error (including nats.go's stall timeout), a closed channel, a
corrupt entry, the drain deadline (`listing_timeout`) - fails loudly instead
of returning a prefix. Verdicts stay guarded above that: the per-space blob
delete additionally requires write-quiet reference subsets across its whole
window (the `sweepSpaceBlobs` gate), every reconciler removal is confirmed at
the stream leader, and purge paths claim the trash entry by revision and mark
the node's record under CAS before destroying content, so a restore's record
write never interleaves with a destruction. The staged-body Reader follows the same rule: it reads to
the size the leader reported, never to a replica's pending count.

### 9.2 Events

The driver publishes ONLY the events reva's gRPC eventsmiddleware cannot see,
via `publishEvent`:

- `FileUploaded` - simple PUT, empty-file commit, TUS FinishUpload (there is
  no `InitiateFileUpload` case in the middleware, and the datatx `uff`
  callback path does not apply to this driver). A TUS upload the client
  finishes with its own continuation PATCH arrives on the unprotected data
  path with no user in the request context: the event then falls back to the
  identity stored in the UploadSession at initiate (opaque id, idp, type,
  initiator id). `SpaceOwner`, `Owner` and `Executant` all carry the
  uploading user - a deviation from upstream datatx, which uses the space
  owner-or-manager; changing it is a semantics decision.
- `ItemMoved` - the middleware has no Move case; decomposedfs also
  self-publishes it

Every operation the middleware observes on its gRPC response keeps a single
publisher there: `ContainerCreated`, `FileDownloaded` (on
`InitiateFileDownload`), `ItemTrashed`, `ItemRestored`, `ItemPurged`,
`TrashbinPurged`, `FileVersionRestored`, and `FileTouched` for `TouchFile`.
A driver-side copy of any of these double-counts every operation on the event
stream. These are the standard reva storage events consumed by OpenCloud's
notifications, audit, and search services.

Recorded gap (do not fix casually): middleware-published events carry a nil
`SpaceOwner` because kvfs never calls `storagespace.ContextSendSpaceOwnerID`
(decomposedfs does, ~10 call sites). Any future fix must call it EXACTLY once
per request - the helper sends on an unbuffered channel from a goroutine and
closes it, so a second call can panic and a missed non-blocking read leaks
the goroutine. No consumer reads the field today.

## 10. Feature parity vs decomposedfs / posix

The reference driver in OpenCloud is `posix`, which wraps `decomposedfs`
(`vendor/.../reva/v2/pkg/storage/pkg/decomposedfs/decomposedfs.go`). The
table below covers the full `storage.FS` interface plus all auxiliary
capabilities.

Status: ✅ implemented · ⚠️ partial · ❌ missing · ➖ N/A (handled outside
the driver in both implementations).

### 10.1 `storage.FS` interface

| Method | Decomp | KVFS | Comments |
|---|:---:|:---:|---|
| `Shutdown` | ✅ | ✅ | KVFS stops the GC loops (sweep and upload reap) and closes the NATS connection; the dataprovider instance runs no loops |
| `ListStorageSpaces` | ✅ | ✅ | Personal + project; share spaces via `sharesstorageprovider` |
| `GetQuota` | ✅ | ✅ | Tree-size derived |
| `GetMD` | ✅ | ✅ | Permission-gated; revision keys address versions |
| `ListFolder` | ✅ | ✅ | Batched node hydration (50-way) |
| `Download` | ✅ | ✅ | Direct S3 stream; revision keys address versions |
| `GetPathByID` | ✅ | ✅ | Walks ancestor chain |
| `CreateReference` | ✅ | ❌ | Symlinks not supported |
| `CreateDir` | ✅ | ✅ | CAS-retried |
| `TouchFile` | ✅ | ✅ | mtime parsing + processing flag |
| `Delete` | ✅ | ✅ | Soft delete to trash |
| `Move` | ✅ | ✅ | 3-phase CAS |
| `InitiateUpload` | ✅ | ✅ | TUS + S3 multipart |
| `Upload` | ✅ | ✅ | Simple PUT path |
| `ListRevisions` | ✅ | ✅ | |
| `DownloadRevision` | ✅ | ✅ | Revision and bare keys |
| `RestoreRevision` | ✅ | ✅ | Restored entry stays listed; trims entries after the commit |
| `ListRecycle` | ✅ | ✅ | |
| `RestoreRecycleItem` | ✅ | ✅ | Idempotent; supports `restoreRef` move-on-restore |
| `PurgeRecycleItem` | ✅ | ✅ | Idempotent; deletes blob |
| `EmptyRecycle` | ✅ | ✅ | |
| `AddGrant` | ✅ | ✅ | Inline in `NodeEntry.Grants` |
| `DenyGrant` | ✅ | ❌ | Returns `NotSupported` |
| `RemoveGrant` | ✅ | ✅ | |
| `UpdateGrant` | ✅ | ✅ | |
| `ListGrants` | ✅ | ✅ | Populates `Opaque` with role metadata |
| `SetArbitraryMetadata` | ✅ | ✅ | Inline in `NodeEntry.Metadata` |
| `UnsetArbitraryMetadata` | ✅ | ✅ | |
| `AddLabel` / `RemoveLabel` | ✅ | ✅ | Only `"favorite"` accepted (matches decomposedfs); inline list in `NodeEntry.Favorites` |
| `GetLock` / `SetLock` / `RefreshLock` / `Unlock` | ✅ | ✅ | Inline `NodeEntry.Lock` with expiry; `checkNodeLock` guards mutations |
| `CreateStorageSpace` / `UpdateStorageSpace` / `DeleteStorageSpace` | ✅ | ✅ | Personal + project; cascading delete |
| `CreateHome` / `GetHome` (deprecated) | ✅ | ⚠️ | `CreateHome` is a no-op; `GetHome` returns `"/"` |

### 10.2 Auxiliary capabilities

| Capability | Decomp | KVFS | Comments |
|---|:---:|:---:|---|
| TUS resumable upload | ✅ | ✅ | `Core` + `Terminater` + `LengthDeferrer` |
| TUS concatenation | ✅ | ❌ | Not implemented |
| Tree-size propagation | ✅ (sync/async) | ⚠️ | Synchronous, best-effort; drift counter exposes failures |
| ETag computation | ✅ | ✅ | SHA-256(nodeID + commit time), first 8 bytes; stored bare, handed out in double quotes; If-Match matches with or without the quotes |
| MIME detection | ✅ | ✅ | reva `mime` package |
| Storage spaces (personal/project) | ✅ | ✅ | |
| Share spaces | ✅ | ➖ | `sharesstorageprovider` in both |
| Quota enforcement | ✅ | ✅ | Pre-upload check |
| Async postprocessing (antivirus, …) | ✅ | ❌ | Postprocessing event hooks not wired |
| Event emission | ✅ | ✅ | driver-only events; the rest come from the eventsmiddleware (§9.2) |
| Prometheus metrics | ⚠️ minimal | ✅ | KVFS exports 12 collectors (§9.1) |
| GC of orphaned blobs | ❌ (delete-cascade only) | ✅ | Distributed-lock sweep with dry-run |
| Cleanup of expired upload sessions | ✅ | ✅ | Aborts S3 multipart + removes session |
| Metadata backend | xattrs / hybrid / msgpack | NATS KV | KVFS removes the need for filesystem xattrs |
| Blob backend | local FS or S3 | S3 only | |
| Space indexes (by-user-id, by-group-id, by-type) | ✅ filesystem indexes | ⚠️ | KVFS does filtered scans on `ListSpaces` (acceptable at current scale) |
| Thumbnails | ➖ | ➖ | External `thumbnails` service in both |
| Search | ➖ | ➖ | External `search` service in both |
| Archive download (zip/tar) | ➖ | ➖ | Gateway in both |
| WOPI / app providers | ➖ | ➖ | `collaboration` service in both |
| Public links | ➖ | ➖ | Sharing service in both |

## 11. Limitations

- A version restore copies the version's blob server-side in one request, which S3 bounds at 5 GiB; a larger version is refused (`copy-failed`) until the copy is split into parts.

Known gaps relative to `decomposedfs`. None of these block typical OpenCloud
workflows on the deployment KVFS targets, but they are documented for
upstream-PR transparency.

- **`CreateReference`** (symlinks) returns `NotSupported`. Reva uses this for
  cross-storage references; KVFS expects all entities to live within KVFS.
- **`DenyGrant`** returns `NotSupported`. Deny semantics are not modelled in
  the inline grant map; positive-only grants suffice for the current
  permission system.
- **TUS concatenation** is not implemented. The `Concatable` extension is rare
  in practice and would require a server-side blob concat path.
- **Async postprocessing hooks** (antivirus, content-extraction) are not
  wired into the upload commit. The `Processing` flag exists on `NodeEntry`
  but is not consumed by any event subscriber here.
- **Tree-size propagation is best-effort.** Ancestor CAS failures bump
  `kvfs_tree_size_drift_total` rather than abort the user-visible operation.
  A periodic reconciler is not yet implemented.
- **Space indexing is by-scan, not by-index.** `ListStorageSpaces` filters
  in Go after a full bucket scan. At the spaces-per-deployment scale this is
  acceptable; at much larger scales, dedicated index buckets would be needed.
- **No migration tooling.** There is no built-in path to migrate existing
  `decomposedfs` data into KVFS or back.

## 12. Testing

The test files live alongside the driver. They run against an in-memory KV
mock (`mockStore`) and an in-memory blob mock so the suite has no external
dependencies.

| File | Coverage |
|---|---|
| [`cas_test.go`](cas_test.go) | CAS conflict handling, retries, merge logic |
| [`checksum_test.go`](checksum_test.go) | SHA-1 computation in upload paths |
| [`emptysave_test.go`](emptysave_test.go) | Empty saves: touch semantics, empty commits with versions and If-Match, folder targets, empty reads |
| [`etag_test.go`](etag_test.go) | Quoted etags on every hand-out, If-Match with or without quotes, bare If-Match in upload ids and sessions |
| [`events_test.go`](events_test.go) | Driver-only event publishing; middleware-covered operations stay silent |
| [`gc_test.go`](gc_test.go) | Orphan detection, distributed lock, dry-run |
| [`kvstore_test.go`](kvstore_test.go) | KV CAS semantics, list helpers |
| [`initiate_test.go`](initiate_test.go) | `InitiateUpload` fails closed: read errors, invalid targets, session write errors |
| [`lockops_test.go`](lockops_test.go) | Lock operations as in decomposedfs: conflicts, refresh shapes (WebDAV, WOPI), holder checks |
| [`lockdiscovery_test.go`](lockdiscovery_test.go) | Locks in resource infos for lock discovery: WebDAV and app locks, expiry, unlock, refresh, msgpack compatibility |
| [`listfolder_test.go`](listfolder_test.go) | Listing + permission filtering |
| [`metrics_test.go`](metrics_test.go) | Prometheus metric recording |
| [`move_test.go`](move_test.go) | Rename + cross-directory move |
| [`permissions_test.go`](permissions_test.go) | Grant assembly, group walks, ACL gating |
| [`quota_test.go`](quota_test.go) | Tree-size propagation, quota enforcement |
| [`recycle_test.go`](recycle_test.go) | Trash → restore / purge / empty; restored dates; name clashes and undo |
| [`resolve_test.go`](resolve_test.go) | Reference resolution: folder-relative paths, `.` targets, invalid names, parents that are files, hidden files below a path |
| [`clientmtime_test.go`](clientmtime_test.go) | Client modification times: simple, TUS and touch; unusable values; snapshot order; msgpack compatibility |
| [`simpleid_test.go`](simpleid_test.go) | Simple-upload ids: names with `?`, `&`, `=`, `%` round-trip; earlier ids parse |
| [`space_test.go`](space_test.go) | Space lifecycle |
| [`treesize_test.go`](treesize_test.go) | Ancestor sum updates, drift counter |
| [`upload_test.go`](upload_test.go) | Simple + TUS, multipart parts, deferred length |
| [`uploadreply_test.go`](uploadreply_test.go) | Upload replies name the uploaded file: no ids in the TUS info, the mount id on the simple reply |
| [`revisions_test.go`](revisions_test.go) | Revision keys: stat, download and restore by key, node scoping, permissions |
| [`uploadlock_test.go`](uploadlock_test.go) | Locks on uploads: initiation, simple and TUS commits, the session discard on Locked |
| [`versions_test.go`](versions_test.go) | Version snapshots, entries-only trim, restore/trim interplay, GC reclamation of trimmed blobs |

Run from this directory:

```sh
go test ./... -count=1
```

End-to-end integration tests (Python, stdlib-only, against a live cluster)
live outside this driver in the project's `tests/` directory and are not
part of the upstream PR scope.
