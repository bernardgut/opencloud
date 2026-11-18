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
	"time"

	"github.com/mitchellh/mapstructure"
	"github.com/pkg/errors"
)

// Options holds the configuration for the kvfs storage driver.
type Options struct {
	// NATS JetStream connection
	NATSNodes    []string `mapstructure:"nats_nodes"`
	NATSUsername string   `mapstructure:"nats_username"`
	NATSPassword string   `mapstructure:"nats_password"`
	NATSReplicas int      `mapstructure:"nats_replicas"`

	// S3 blob storage
	S3Endpoint  string `mapstructure:"s3.endpoint"`
	S3Region    string `mapstructure:"s3.region"`
	S3Bucket    string `mapstructure:"s3.bucket"`
	S3AccessKey string `mapstructure:"s3.access_key"`
	S3SecretKey string `mapstructure:"s3.secret_key"`

	// KV bucket prefix (allows multiple instances to share a NATS cluster)
	BucketPrefix string `mapstructure:"bucket_prefix"`

	// MountID is the storage provider's mount id. Stat and listing replies get it from the
	// provider; the simple-upload reply bypasses the provider, so the driver adds it there.
	MountID string `mapstructure:"mount_id"`

	// ChildrenMaxValueSize sets the per-value size cap on the children bucket
	// in bytes. A single ChildMap (msgpack-encoded map of name -> nodeID) is
	// stored per directory. With 36-char UUIDs and short filenames the default
	// 1 MiB ceiling allows roughly 12 000 to 15 000 entries per directory;
	// long filenames push that lower. Deployments expecting directories with
	// 10 000+ entries should raise this (NATS supports up to 64 MiB) or
	// adopt sharded children when that lands. Zero means use the NATS default.
	ChildrenMaxValueSize int32 `mapstructure:"children_max_value_size"`

	// MaxCASRetries bounds every CAS retry loop in the driver. Zero means
	// use the package default (100). Bursts on a hot parent need more
	// retries; tune up on contended workloads.
	MaxCASRetries int `mapstructure:"max_cas_retries"`

	// AuthoritativeReadTimeout bounds the single leader read that confirms a
	// direct-read miss; a leaderless stream must fail it fast, not pin the
	// request for the shared 30 s context wait. Zero means the package default.
	AuthoritativeReadTimeout time.Duration `mapstructure:"authoritative_read_timeout"`

	// ListingTimeout bounds a whole KV listing drain. A listing that cannot
	// prove completeness within it fails loudly instead of pinning its caller;
	// GC treats that as skip-this-space-this-sweep. Zero means the package
	// default.
	ListingTimeout time.Duration `mapstructure:"listing_timeout"`

	// MaxDeleteDepth bounds how many directory levels a recursive delete
	// (trash purge, space delete) will traverse below the delete root.
	// Exceeding it fails the operation with a BadRequest instead of
	// risking the runtime stack on a pathological tree. Deletion is
	// bottom-up, so an aborted delete leaves a connected (shallower)
	// tree that can be retried after raising the bound. Zero means use
	// the package default.
	MaxDeleteDepth int `mapstructure:"max_delete_depth"`

	// UploadBackend selects the TUS body-staging implementation:
	//   - "disk" (default): buffer chunks to UploadTmpDir; matches every
	//     other reva storage driver. WriteChunk returns in microseconds.
	//     Cross-pod PATCH delivery is not supported (each pod has its
	//     own local cache).
	//   - "nats": stage to a NATS JetStream Stream (cross-pod transparent,
	//     survives pod death + rolling helm upgrades). ~5-15 ms per chunk
	//     overhead. The stream is created at first use with R=1 file
	//     storage; tune via UploadNATSStream / UploadNATSReplicas /
	//     UploadNATSStorage / UploadNATSMaxBytes / UploadNATSMaxAge.
	UploadBackend string `mapstructure:"upload_backend"`

	// UploadTmpDir is the directory the disk backend uses for per-session
	// buffer files. Defaults to "/var/lib/kvfs/uploads". The deployment
	// is expected to mount an emptyDir or PVC there sized for the peak
	// concurrent-upload byte total.
	UploadTmpDir string `mapstructure:"upload_tmp_dir"`

	// UploadNATSStream is the JetStream stream name for the NATS backend.
	// The stream is created at first use if missing. Defaults to
	// "{BucketPrefix}-uploads-stream" - different kvfs instances (e.g.
	// storage-users with prefix "oc-" vs. storage-system with "sys-") get
	// distinct names by default and don't collide.
	UploadNATSStream string `mapstructure:"upload_nats_stream"`

	// UploadNATSSubjectPrefix is the subject root for per-session subjects.
	// Each session publishes to `{UploadNATSSubjectPrefix}.{session-id}`.
	// Defaults to "{BucketPrefix}-uploads" (matches the stream's wildcard).
	UploadNATSSubjectPrefix string `mapstructure:"upload_nats_subject_prefix"`

	// UploadNATSStorage selects JetStream storage mode for the upload
	// stream: "file" (default, durable across NATS pod restart) or
	// "memory" (faster but bounded by NATS `memoryStore.maxSize`).
	UploadNATSStorage string `mapstructure:"upload_nats_storage"`

	// UploadNATSReplicas is the JetStream replica count for the upload
	// stream. Defaults to 1 - TUS resume is the correctness safety net
	// for replica loss on transient upload bodies; R=3 would 3x the write
	// amplification for no real benefit on this workload.
	UploadNATSReplicas int `mapstructure:"upload_nats_replicas"`

	// UploadNATSMaxAge caps how long an abandoned upload can keep stream
	// storage. Matches UploadSession TTL - defaults to 24h.
	UploadNATSMaxAge time.Duration `mapstructure:"upload_nats_max_age"`

	// UploadNATSMaxBytes caps total stream size across all in-flight
	// uploads. NATS rejects new publishes when full (Discard=New).
	// Defaults to 5 GiB; size it relative to the NATS JetStream storage
	// budget shared with the metadata KV buckets.
	UploadNATSMaxBytes int64 `mapstructure:"upload_nats_max_bytes"`

	// UploadNATSMaxChunkBytes is the largest single message the cache
	// publishes. Must be <= NATS server `max_payload`. Larger PATCH bodies
	// are split into multiple messages. Defaults to 8 MiB.
	UploadNATSMaxChunkBytes int `mapstructure:"upload_nats_max_chunk_bytes"`

	// Behavior
	DisableVersioning bool `mapstructure:"disable_versioning"`
	MaxVersions       int  `mapstructure:"max_versions"`

	// Garbage collection
	GCEnabled    bool   `mapstructure:"gc_enabled"`
	GCInterval   string `mapstructure:"gc_interval"`
	GCDryRun     bool   `mapstructure:"gc_dry_run"`
	GCMinAge     string `mapstructure:"gc_min_age"`
	GCRunOnStart bool   `mapstructure:"gc_run_on_start"`

	// GCUploadReapInterval is how often expired upload sessions are reaped
	// between full sweeps (compaction, then the reap, under the sweep lease).
	// "0" leaves them to the sweep alone.
	GCUploadReapInterval string `mapstructure:"gc_upload_reap_interval"`

	// Orphan reapers. Both start in dry-run: an unset or false option only
	// counts and logs what the reaper would do. GCDryRun forces dry-run.
	GCOrphanReaperLive        bool `mapstructure:"gc_orphan_reaper_live"`
	GCOrphanVersionReaperLive bool `mapstructure:"gc_orphan_version_reaper_live"`

	// Identity-orphan reaping (GC). The driver resolves space-owner liveness
	// through the CS3 gateway acting as the configured service account. When
	// any of these is empty the resolver is disabled (GC still runs the
	// internal residue sweep). The storage-system instance leaves them empty
	// since it owns no personal spaces.
	GatewayAddr          string `mapstructure:"gateway_addr"`
	ServiceAccountID     string `mapstructure:"service_account_id"`
	ServiceAccountSecret string `mapstructure:"service_account_secret"`
}

// parseConfig parses a raw config map into typed Options.
func parseConfig(m map[string]interface{}) (*Options, error) {
	o := &Options{}
	if err := mapstructure.Decode(m, o); err != nil {
		return nil, errors.Wrap(err, "kvfs: error decoding config")
	}
	o.init()
	return o, nil
}

// resolveMaxCASRetries returns the configured CAS retry bound, or the
// package default when unset (<= 0). Single source of truth for the guard
// used by both the driver and the KV store - defends against fixtures that
// build Options{} directly without invoking init().
func resolveMaxCASRetries(o *Options) int {
	if o != nil && o.MaxCASRetries > 0 {
		return o.MaxCASRetries
	}
	return defaultMaxCASRetries
}

// resolveAuthoritativeReadTimeout returns the configured leader-read bound,
// or the package default when unset (<= 0). Same fixture-defense contract as
// resolveMaxCASRetries.
func resolveAuthoritativeReadTimeout(o *Options) time.Duration {
	if o != nil && o.AuthoritativeReadTimeout > 0 {
		return o.AuthoritativeReadTimeout
	}
	return defaultAuthoritativeReadTimeout
}

// resolveListingTimeout returns the configured listing drain bound, or the
// package default when unset (<= 0). Same fixture-defense contract as
// resolveMaxCASRetries.
func resolveListingTimeout(o *Options) time.Duration {
	if o != nil && o.ListingTimeout > 0 {
		return o.ListingTimeout
	}
	return defaultListingTimeout
}

// resolveMaxDeleteDepth returns the configured recursive-delete depth
// bound, or the package default when unset (<= 0). Same fixture-defense
// contract as resolveMaxCASRetries.
func resolveMaxDeleteDepth(o *Options) int {
	if o != nil && o.MaxDeleteDepth > 0 {
		return o.MaxDeleteDepth
	}
	return defaultMaxDeleteDepth
}

// init sets defaults for missing config values.
func (o *Options) init() {
	if len(o.NATSNodes) == 0 {
		o.NATSNodes = []string{"nats:4222"}
	}
	if o.NATSReplicas == 0 {
		o.NATSReplicas = 1
	}
	if o.BucketPrefix == "" {
		o.BucketPrefix = "oc"
	}
	if o.GCInterval == "" {
		o.GCInterval = "24h"
	}
	if o.GCMinAge == "" {
		o.GCMinAge = "24h"
	}
	if o.GCUploadReapInterval == "" {
		o.GCUploadReapInterval = "1h"
	}
	if o.MaxCASRetries <= 0 {
		o.MaxCASRetries = defaultMaxCASRetries
	}
	if o.MaxDeleteDepth <= 0 {
		o.MaxDeleteDepth = defaultMaxDeleteDepth
	}
	if o.AuthoritativeReadTimeout <= 0 {
		o.AuthoritativeReadTimeout = defaultAuthoritativeReadTimeout
	}
	if o.ListingTimeout <= 0 {
		o.ListingTimeout = defaultListingTimeout
	}
	if o.UploadBackend == "" {
		o.UploadBackend = "disk"
	}
	if o.UploadTmpDir == "" {
		o.UploadTmpDir = "/var/lib/kvfs/uploads"
	}
	// NATS-backed upload-cache defaults. Only matter when UploadBackend=nats.
	if o.UploadNATSStream == "" {
		o.UploadNATSStream = o.BucketPrefix + "-uploads-stream"
	}
	if o.UploadNATSSubjectPrefix == "" {
		o.UploadNATSSubjectPrefix = o.BucketPrefix + "-uploads"
	}
	if o.UploadNATSStorage == "" {
		o.UploadNATSStorage = "file"
	}
	if o.UploadNATSReplicas <= 0 {
		o.UploadNATSReplicas = 1
	}
	if o.UploadNATSMaxAge == 0 {
		o.UploadNATSMaxAge = 24 * time.Hour
	}
	if o.UploadNATSMaxBytes <= 0 {
		o.UploadNATSMaxBytes = 5 * 1024 * 1024 * 1024 // 5 GiB
	}
	if o.UploadNATSMaxChunkBytes <= 0 {
		o.UploadNATSMaxChunkBytes = 8 * 1024 * 1024 // 8 MiB
	}
}

func parseDurationOrDefault(s string, fallback time.Duration) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		return fallback
	}
	return d
}

// GCIntervalDuration returns the parsed GC interval duration.
func (o *Options) GCIntervalDuration() time.Duration {
	return parseDurationOrDefault(o.GCInterval, 24*time.Hour)
}

// GCMinAgeDuration returns the parsed GC minimum age duration.
func (o *Options) GCMinAgeDuration() time.Duration {
	return parseDurationOrDefault(o.GCMinAge, 24*time.Hour)
}

// GCUploadReapIntervalDuration returns the parsed upload reap interval; zero
// disables the ticker.
func (o *Options) GCUploadReapIntervalDuration() time.Duration {
	return parseDurationOrDefault(o.GCUploadReapInterval, time.Hour)
}

// OrphanReaperDryRun reports whether the unlinked-node reaper only counts.
func (o *Options) OrphanReaperDryRun() bool { return o.GCDryRun || !o.GCOrphanReaperLive }

// OrphanVersionReaperDryRun reports whether the orphan-version reaper only counts.
func (o *Options) OrphanVersionReaperDryRun() bool {
	return o.GCDryRun || !o.GCOrphanVersionReaperLive
}

// S3ConfigComplete returns true if all required S3 configuration is provided.
func (o *Options) S3ConfigComplete() bool {
	return o.S3Endpoint != "" && o.S3Bucket != "" && o.S3AccessKey != "" && o.S3SecretKey != ""
}

// BucketName returns a prefixed bucket name.
func (o *Options) BucketName(name string) string {
	return o.BucketPrefix + "-" + name
}
