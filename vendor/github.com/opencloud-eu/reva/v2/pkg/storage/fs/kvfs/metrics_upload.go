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

// Metrics of the upload commit path. Static label sets are pre-initialised at package init so
// every series exists at zero on every pod from the first scrape.

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// TUSCommitFailures counts commits FinishUpload could not land, by class. Every one
	// discards its session, so this is the attempt-failure rate, not an alert condition.
	TUSCommitFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_tus_commit_failures_total",
		Help: "TUS commits that failed and discarded their session, by class (blob_upload, staging, legacy, cas_exhausted, quota, store, snapshot, other).",
	}, []string{"class"})

	// TUSDiscardFailures counts failed commits whose session discard failed too: the row or
	// the staged bytes survive, the one state the contract cannot clear by itself.
	TUSDiscardFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_tus_discard_failures_total",
		Help: "Failed TUS commits whose session discard failed too, by class (the commit classes plus locked, precondition, not_found, permission).",
	}, []string{"class"})

	// UploadCommitRefused counts commits refused before the link because the parent folder is
	// in the trash or gone, by reason and upload protocol.
	UploadCommitRefused = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_upload_commit_refused_total",
		Help: "Commits refused before the link because the parent folder is trashed or missing, by reason (parent_trashed, parent_missing) and protocol (tus, simple).",
	}, []string{"reason", "protocol"})

	// VersionWriteRefusals counts writes refused around a version entry: the replaced content
	// could not be kept (snapshot-failed), or a restore found the version's blob gone
	// (entry-gone) or could not copy it (copy-failed).
	VersionWriteRefusals = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_version_write_refusals_total",
		Help: "Writes refused around a version entry, by operation (overwrite, restore) and reason (snapshot-failed, entry-gone, copy-failed).",
	}, []string{"op", "reason"})

	// VersionEntriesWritten counts the version entries written to keep replaced content.
	VersionEntriesWritten = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_version_entries_written_total",
		Help: "Version entries written to keep replaced content, by operation (overwrite, restore).",
	}, []string{"op"})

	// VersionWriteRetries counts version writes retried after a lost answer or a leaderless stream.
	VersionWriteRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_version_write_retries_total",
		Help: "Version writes retried after a lost answer or a leaderless stream, by operation (overwrite, restore).",
	}, []string{"op"})
)

var (
	versionWriteOps     = []string{"overwrite", "restore"}
	versionWriteReasons = []string{"snapshot-failed", "entry-gone", "copy-failed"}
	// UploadCacheStreamReconcileFailures counts failed config reconciles of the upload staging
	// stream at the cache's start, by stream; the stream's existing config stays in force.
	UploadCacheStreamReconcileFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_upload_cache_stream_reconcile_failures_total",
		Help: "Upload staging stream config reconciles that failed at the cache's start, by stream; the existing config stays in force.",
	}, []string{"stream"})
)

func init() {
	for _, c := range commitFailureClasses {
		TUSCommitFailures.WithLabelValues(c)
		TUSDiscardFailures.WithLabelValues(c)
	}
	for _, c := range discardRefusalClasses {
		TUSDiscardFailures.WithLabelValues(c)
	}
	for _, r := range commitRefusalReasons {
		for _, p := range commitRefusalProtocols {
			UploadCommitRefused.WithLabelValues(r, p)
		}
	}
	for _, op := range versionWriteOps {
		VersionEntriesWritten.WithLabelValues(op)
		VersionWriteRetries.WithLabelValues(op)
		for _, r := range versionWriteReasons {
			VersionWriteRefusals.WithLabelValues(op, r)
		}
	}
}
