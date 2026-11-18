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
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// gatherKVFSMetrics returns all metric families whose name starts with "kvfs_".
func gatherKVFSMetrics(t *testing.T) map[string]*dto.MetricFamily {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	result := make(map[string]*dto.MetricFamily)
	for _, mf := range families {
		if strings.HasPrefix(mf.GetName(), "kvfs_") {
			result[mf.GetName()] = mf
		}
	}
	return result
}

// findMetric searches a metric family for a metric matching the given label pairs.
func findMetric(mf *dto.MetricFamily, labels map[string]string) *dto.Metric {
	for _, m := range mf.GetMetric() {
		match := true
		for wantName, wantValue := range labels {
			found := false
			for _, lp := range m.GetLabel() {
				if lp.GetName() == wantName && lp.GetValue() == wantValue {
					found = true
					break
				}
			}
			if !found {
				match = false
				break
			}
		}
		if match {
			return m
		}
	}
	return nil
}

// forceInitLabelledSeries makes one series of every labelled metric exist.
// A vec appears in Gather only once a label combination was observed; the
// driver pre-initialises its series per instance, and no metrics test
// builds one.
func forceInitLabelledSeries() {
	CASRetries.WithLabelValues("upload")
	CASExhausted.WithLabelValues("upload")
	CASConflicts.WithLabelValues("nodes")
	KVOperationDuration.WithLabelValues("nodes", "get")
	BlobOperationDuration.WithLabelValues("upload")
	UploadInFlight.WithLabelValues("simple")
	MaxCASRetriesGauge.WithLabelValues("oc")
	MaxDeleteDepthGauge.WithLabelValues("oc")
	KVAuthoritativeReads.WithLabelValues("t-children", "confirmed_absent")
	KVAuthoritativeReadDuration.WithLabelValues("t-children")
	KVAuthoritativeReadBytes.WithLabelValues("t-children")
	AuthoritativeReadTimeoutGauge.WithLabelValues("oc")
	ListingEntriesAfterMarker.WithLabelValues("t-nodes")
	ListingFollowerBehind.WithLabelValues("t-nodes")
	ListingTimeoutGauge.WithLabelValues("oc")
	UploadsUndecodableSkipped.WithLabelValues("t-uploads")
	MultipartAbortFailures.WithLabelValues("space-teardown")
	GCCandidatesKept.WithLabelValues("oc", "rebuild-caught")
	EnsureReplicasFailures.WithLabelValues("t-nodes")
	TUSCommitFailures.WithLabelValues("store")
	TUSDiscardFailures.WithLabelValues("store")
	TrashPurgeSkipped.WithLabelValues("live-linked-young")
	GCChildrenKept.WithLabelValues("oc", "unlinked-elsewhere")
	GCOrphanNodes.WithLabelValues("oc", "first_seen")
	GCOrphanVersions.WithLabelValues("oc", "would_delete")
	UploadCommitRefused.WithLabelValues("parent_trashed", "tus")
	VersionWriteRefusals.WithLabelValues("overwrite", "snapshot-failed")
	VersionEntriesWritten.WithLabelValues("overwrite")
	VersionWriteRetries.WithLabelValues("overwrite")
	GCUploadReapRuns.WithLabelValues("oc", "ok")
	GCReferenceRebuilds.WithLabelValues("oc", "empty")
	GCVerdictWindow.WithLabelValues("oc")
	GCVerdictGap.WithLabelValues("oc")
	UploadCacheStreamReconcileFailures.WithLabelValues("oc-uploads-stream")
}

func TestMetricsRegistration(t *testing.T) {
	expected := []string{
		"kvfs_cas_retries_total",
		"kvfs_cas_exhausted_total",
		"kvfs_cas_conflicts_total",
		"kvfs_kv_operation_duration_seconds",
		"kvfs_blob_operation_duration_seconds",
		"kvfs_upload_in_flight",
		"kvfs_max_cas_retries",
		"kvfs_max_delete_depth",
		"kvfs_tree_size_drift_total",
		"kvfs_gc_children_reconciled_total",
		"kvfs_gc_trash_reconciled_total",
		"kvfs_kv_authoritative_reads_total",
		"kvfs_kv_authoritative_read_duration_seconds",
		"kvfs_kv_authoritative_read_bytes_total",
		"kvfs_authoritative_read_timeout_seconds",
		"kvfs_kv_listing_entries_after_marker_total",
		"kvfs_kv_listing_follower_behind_total",
		"kvfs_listing_timeout_seconds",
		"kvfs_gc_delete_candidates_kept_total",
		"kvfs_kv_uploads_undecodable_skipped_total",
		"kvfs_multipart_abort_failures_total",
		"kvfs_gc_rootless_spaces_total",
		"kvfs_gc_rootless_spaces_repaired_total",
		"kvfs_gc_upload_sessions_abandoned_total",
		"kvfs_gc_upload_reap_runs_total",
		"kvfs_kv_ensure_replicas_failures_total",
		"kvfs_gc_run_blobs_scanned_total",
		"kvfs_tus_commit_failures_total",
		"kvfs_tus_discard_failures_total",
		"kvfs_trash_purge_skipped_total",
		"kvfs_gc_trash_deduped_total",
		"kvfs_gc_children_kept_total",
		"kvfs_move_link_confirm_failures_total",
		"kvfs_move_size_delta_skipped_total",
		"kvfs_gc_orphan_nodes_total",
		"kvfs_gc_orphan_versions_total",
		"kvfs_upload_commit_refused_total",
		"kvfs_version_write_refusals_total",
		"kvfs_version_entries_written_total",
		"kvfs_version_write_retries_total",
		"kvfs_gc_reference_rebuilds_total",
		"kvfs_gc_verdict_window_seconds",
		"kvfs_gc_verdict_gap_seconds",
		"kvfs_upload_cache_stream_reconcile_failures_total",
	}

	forceInitLabelledSeries()
	metrics := gatherKVFSMetrics(t)

	for _, name := range expected {
		if _, ok := metrics[name]; !ok {
			t.Errorf("metric %q not found in gathered metrics", name)
		}
	}
}

func TestCASRetriesCounter(t *testing.T) {
	before := getCounterValue(t, "kvfs_cas_retries_total", map[string]string{"operation": "upload"})
	CASRetries.WithLabelValues("upload").Inc()
	CASRetries.WithLabelValues("upload").Inc()
	CASRetries.WithLabelValues("upload").Inc()
	after := getCounterValue(t, "kvfs_cas_retries_total", map[string]string{"operation": "upload"})

	if after-before != 3 {
		t.Errorf("CASRetries: expected delta 3, got %v", after-before)
	}
}

func TestCASRetriesLabels(t *testing.T) {
	ops := []string{"upload", "children", "node", "space"}
	for _, op := range ops {
		before := getCounterValue(t, "kvfs_cas_retries_total", map[string]string{"operation": op})
		CASRetries.WithLabelValues(op).Inc()
		after := getCounterValue(t, "kvfs_cas_retries_total", map[string]string{"operation": op})
		if after-before != 1 {
			t.Errorf("CASRetries[%s]: expected delta 1, got %v", op, after-before)
		}
	}
}

func TestCASExhaustedCounter(t *testing.T) {
	before := getCounterValue(t, "kvfs_cas_exhausted_total", map[string]string{"operation": "upload"})
	CASExhausted.WithLabelValues("upload").Inc()
	after := getCounterValue(t, "kvfs_cas_exhausted_total", map[string]string{"operation": "upload"})

	if after-before != 1 {
		t.Errorf("CASExhausted: expected delta 1, got %v", after-before)
	}
}

func TestCASConflictsCounter(t *testing.T) {
	buckets := []string{"nodes", "children", "spaces"}
	for _, bucket := range buckets {
		before := getCounterValue(t, "kvfs_cas_conflicts_total", map[string]string{"bucket": bucket})
		CASConflicts.WithLabelValues(bucket).Inc()
		after := getCounterValue(t, "kvfs_cas_conflicts_total", map[string]string{"bucket": bucket})
		if after-before != 1 {
			t.Errorf("CASConflicts[%s]: expected delta 1, got %v", bucket, after-before)
		}
	}
}

func TestKVOperationDurationHistogram(t *testing.T) {
	buckets := []string{"nodes", "children", "spaces", "trash", "versions", "uploads"}
	ops := []string{"get", "put", "create", "update", "delete"}

	for _, bucket := range buckets {
		for _, op := range ops {
			before := getHistogramCount(t, "kvfs_kv_operation_duration_seconds", map[string]string{"bucket": bucket, "op": op})
			KVOperationDuration.WithLabelValues(bucket, op).Observe(0.005)
			after := getHistogramCount(t, "kvfs_kv_operation_duration_seconds", map[string]string{"bucket": bucket, "op": op})
			if after-before != 1 {
				t.Errorf("KVOperationDuration[%s/%s]: expected count delta 1, got %v", bucket, op, after-before)
			}
		}
	}
}

func TestKVOperationDurationBuckets(t *testing.T) {
	KVOperationDuration.WithLabelValues("nodes", "get").Observe(0.002)
	KVOperationDuration.WithLabelValues("nodes", "get").Observe(0.05)
	KVOperationDuration.WithLabelValues("nodes", "get").Observe(0.5)

	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics["kvfs_kv_operation_duration_seconds"]
	if !ok {
		t.Fatal("kvfs_kv_operation_duration_seconds not found")
	}

	m := findMetric(mf, map[string]string{"bucket": "nodes", "op": "get"})
	if m == nil {
		t.Fatal("metric with labels bucket=nodes, op=get not found")
	}

	h := m.GetHistogram()
	if h == nil {
		t.Fatal("histogram is nil")
	}
	if len(h.GetBucket()) == 0 {
		t.Fatal("histogram has no buckets")
	}

	expectedBounds := []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0}
	actualBounds := make([]float64, 0, len(h.GetBucket()))
	for _, b := range h.GetBucket() {
		actualBounds = append(actualBounds, b.GetUpperBound())
	}
	if len(actualBounds) != len(expectedBounds) {
		t.Errorf("KV histogram: expected %d bucket bounds, got %d", len(expectedBounds), len(actualBounds))
	}
	for i, exp := range expectedBounds {
		if i < len(actualBounds) && actualBounds[i] != exp {
			t.Errorf("KV histogram bucket[%d]: expected bound %v, got %v", i, exp, actualBounds[i])
		}
	}
}

func TestBlobOperationDurationHistogram(t *testing.T) {
	ops := []string{"upload", "download", "delete"}
	for _, op := range ops {
		before := getHistogramCount(t, "kvfs_blob_operation_duration_seconds", map[string]string{"op": op})
		BlobOperationDuration.WithLabelValues(op).Observe(0.1)
		after := getHistogramCount(t, "kvfs_blob_operation_duration_seconds", map[string]string{"op": op})
		if after-before != 1 {
			t.Errorf("BlobOperationDuration[%s]: expected count delta 1, got %v", op, after-before)
		}
	}
}

func TestBlobOperationDurationBuckets(t *testing.T) {
	BlobOperationDuration.WithLabelValues("upload").Observe(0.05)

	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics["kvfs_blob_operation_duration_seconds"]
	if !ok {
		t.Fatal("kvfs_blob_operation_duration_seconds not found")
	}

	m := findMetric(mf, map[string]string{"op": "upload"})
	if m == nil {
		t.Fatal("metric with label op=upload not found")
	}

	h := m.GetHistogram()
	if h == nil {
		t.Fatal("histogram is nil")
	}

	expectedBounds := []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0}
	actualBounds := make([]float64, 0, len(h.GetBucket()))
	for _, b := range h.GetBucket() {
		actualBounds = append(actualBounds, b.GetUpperBound())
	}
	if len(actualBounds) != len(expectedBounds) {
		t.Errorf("Blob histogram: expected %d bucket bounds, got %d", len(expectedBounds), len(actualBounds))
	}
	for i, exp := range expectedBounds {
		if i < len(actualBounds) && actualBounds[i] != exp {
			t.Errorf("Blob histogram bucket[%d]: expected bound %v, got %v", i, exp, actualBounds[i])
		}
	}
}

func TestUploadInFlightGauge(t *testing.T) {
	UploadInFlight.WithLabelValues("simple").Set(0)
	before := getGaugeValue(t, "kvfs_upload_in_flight", map[string]string{"protocol": "simple"})
	if before != 0 {
		t.Fatalf("UploadInFlight: expected 0 after reset, got %v", before)
	}

	UploadInFlight.WithLabelValues("simple").Inc()
	UploadInFlight.WithLabelValues("simple").Inc()
	after := getGaugeValue(t, "kvfs_upload_in_flight", map[string]string{"protocol": "simple"})
	if after != 2 {
		t.Errorf("UploadInFlight: expected 2 after two Inc(), got %v", after)
	}

	UploadInFlight.WithLabelValues("simple").Dec()
	final := getGaugeValue(t, "kvfs_upload_in_flight", map[string]string{"protocol": "simple"})
	if final != 1 {
		t.Errorf("UploadInFlight: expected 1 after Dec(), got %v", final)
	}

	UploadInFlight.WithLabelValues("simple").Set(0)
}

func TestUploadInFlightProtocols(t *testing.T) {
	protocols := []string{"simple", "tus"}
	for _, p := range protocols {
		UploadInFlight.WithLabelValues(p).Set(0)
		UploadInFlight.WithLabelValues(p).Inc()
		val := getGaugeValue(t, "kvfs_upload_in_flight", map[string]string{"protocol": p})
		if val != 1 {
			t.Errorf("UploadInFlight[%s]: expected 1, got %v", p, val)
		}
		UploadInFlight.WithLabelValues(p).Set(0)
	}
}

func TestTreeSizeDriftCounter(t *testing.T) {
	before := getCounterValue(t, "kvfs_tree_size_drift_total", nil)
	TreeSizeDrift.Inc()
	TreeSizeDrift.Inc()
	after := getCounterValue(t, "kvfs_tree_size_drift_total", nil)

	if after-before != 2 {
		t.Errorf("TreeSizeDrift: expected delta 2, got %v", after-before)
	}
}

func TestMetricDescriptions(t *testing.T) {
	tests := []struct {
		name     string
		wantHelp string
	}{
		{"kvfs_cas_retries_total", "Total number of CAS retry attempts in the kvfs driver"},
		{"kvfs_cas_exhausted_total", "Total number of CAS retry loops that exhausted all attempts"},
		{"kvfs_cas_conflicts_total", "Total number of CAS conflict errors detected"},
		{"kvfs_kv_operation_duration_seconds", "Duration of NATS KV operations in seconds"},
		{"kvfs_blob_operation_duration_seconds", "Duration of S3 blob operations in seconds"},
		{"kvfs_upload_in_flight", "Number of uploads currently in progress (per-pod lifetime counter; may drift - see kvfs_oldest_upload_age_seconds)"},
		{"kvfs_max_cas_retries", "Effective MaxCASRetries bound per kvfs instance (labeled by bucket prefix)"},
		{"kvfs_max_delete_depth", "Effective MaxDeleteDepth bound per kvfs instance (labeled by bucket prefix)"},
		{"kvfs_tree_size_drift_total", "Total number of ancestor CAS failures during tree-size propagation"},
		{"kvfs_gc_children_reconciled_total", "Total number of stale oc-children entries removed by the GC reconciler"},
		{"kvfs_gc_trash_reconciled_total", "Total number of stale oc-trash entries removed by the GC consistency sweep"},
		{"kvfs_kv_authoritative_reads_total", "Authoritative leader reads confirming a direct-read miss, by bucket and outcome (lag_caught, confirmed_absent, error, verified)."},
		{"kvfs_kv_authoritative_read_duration_seconds", "Duration of authoritative leader reads in seconds, by bucket."},
		{"kvfs_kv_authoritative_read_bytes_total", "Value bytes fetched by authoritative leader reads, by bucket."},
		{"kvfs_authoritative_read_timeout_seconds", "Effective authoritative leader-read timeout per kvfs instance (labeled by bucket prefix)"},
		{"kvfs_kv_listing_follower_behind_total", "Listings whose consumer reported nothing pending below the leader's last subset sequence, by bucket."},
		{"kvfs_kv_listing_entries_after_marker_total", "Entries consumed after the count-based end marker, by bucket."},
		{"kvfs_listing_timeout_seconds", "Effective KV listing drain timeout per kvfs instance (labeled by bucket prefix)"},
		{"kvfs_gc_delete_candidates_kept_total", "GC delete candidates kept by the write-stability gate, by bucket prefix and reason (rebuild-caught, write-conflict-deferred)."},
		{"kvfs_kv_uploads_undecodable_skipped_total", "Undecodable upload entries skipped by per-space upload listings, by bucket"},
		{"kvfs_multipart_abort_failures_total", "S3 multipart abort failures at sites that continue without the abort, by site"},
		{"kvfs_gc_rootless_spaces_total", "Space entries found without a root node by the GC sweep"},
		{"kvfs_gc_rootless_spaces_repaired_total", "Root-less space entries whose teardown the GC sweep completed"},
		{"kvfs_gc_upload_sessions_abandoned_total", "Expired upload sessions dropped after their multipart abort kept failing past the give-up bound; their S3 parts remain for manual cleanup."},
		{"kvfs_gc_upload_reap_runs_total", "Upload reap ticks per kvfs instance, by bucket prefix and outcome (ok, lock_held, error)."},
		{"kvfs_kv_ensure_replicas_failures_total", "KV bucket replica upgrades that failed at driver start, by bucket."},
		{"kvfs_gc_run_blobs_scanned_total", "S3 blobs scanned by garbage collection, added per completed run."},
		{"kvfs_tus_commit_failures_total", "TUS commits that failed and discarded their session, by class (blob_upload, staging, legacy, cas_exhausted, quota, store, snapshot, other)."},
		{"kvfs_tus_discard_failures_total", "Failed TUS commits whose session discard failed too, by class (the commit classes plus locked, precondition, not_found, permission)."},
		{"kvfs_trash_purge_skipped_total", "Purge and empty-recycle items left undestroyed after the claim, by reason (live-linked-stale, live-linked-young, leader-error, child-reparented, re-trashed, restore-in-flight)."},
		{"kvfs_gc_trash_deduped_total", "Redundant oc-trash entries sharing a node id removed by the GC consistency sweep"},
		{"kvfs_gc_children_kept_total", "Children entries the GC reconciler kept instead of removing, by bucket prefix and reason (unlinked-elsewhere, duplicate-unmatched)."},
		{"kvfs_move_link_confirm_failures_total", "Moves refused because the leader read confirming the origin listing failed"},
		{"kvfs_move_size_delta_skipped_total", "Moves whose origin listing the leader does not hold; the size delta was not moved"},
		{"kvfs_gc_orphan_nodes_total", "Live nodes no children map lists, found by the GC orphan reaper, by bucket prefix and action (first_seen, would_relink, relinked, name_taken, in_trash, blob_missing)."},
		{"kvfs_gc_orphan_versions_total", "Version entries whose node is gone, found by the GC orphan-version reaper, by bucket prefix and action (would_delete, deleted, spared)."},
		{"kvfs_upload_commit_refused_total", "Commits refused before the link because the parent folder is trashed or missing, by reason (parent_trashed, parent_missing) and protocol (tus, simple)."},
		{"kvfs_version_write_refusals_total", "Writes refused around a version entry, by operation (overwrite, restore) and reason (snapshot-failed, entry-gone, copy-failed)."},
		{"kvfs_version_entries_written_total", "Version entries written to keep replaced content, by operation (overwrite, restore)."},
		{"kvfs_version_write_retries_total", "Version writes retried after a lost answer or a leaderless stream, by operation (overwrite, restore)."},
		{"kvfs_gc_reference_rebuilds_total", "Reference-set rebuilds of the GC write-stability gate, by bucket prefix and outcome (rescued, empty)."},
		{"kvfs_gc_verdict_window_seconds", "Seconds from the first to the last reference-sequence capture of a space's blob verdict, by bucket prefix."},
		{"kvfs_gc_verdict_gap_seconds", "Seconds between the nodes listing and the trash listing of one reference-set build, by bucket prefix."},
		{"kvfs_upload_cache_stream_reconcile_failures_total", "Upload staging stream config reconciles that failed at the cache's start, by stream; the existing config stays in force."},
	}

	forceInitLabelledSeries()
	metrics := gatherKVFSMetrics(t)
	for _, tt := range tests {
		mf, ok := metrics[tt.name]
		if !ok {
			t.Errorf("metric %q not found", tt.name)
			continue
		}
		if mf.GetHelp() != tt.wantHelp {
			t.Errorf("metric %q: help = %q, want %q", tt.name, mf.GetHelp(), tt.wantHelp)
		}
	}
}

func TestMetricTypes(t *testing.T) {
	forceInitLabelledSeries()
	metrics := gatherKVFSMetrics(t)

	counterMetrics := []string{
		"kvfs_cas_retries_total",
		"kvfs_cas_exhausted_total",
		"kvfs_cas_conflicts_total",
		"kvfs_tree_size_drift_total",
		"kvfs_gc_children_reconciled_total",
		"kvfs_gc_trash_reconciled_total",
		"kvfs_kv_authoritative_read_bytes_total",
		"kvfs_kv_listing_entries_after_marker_total",
		"kvfs_kv_listing_follower_behind_total",
		"kvfs_kv_authoritative_reads_total",
		"kvfs_gc_delete_candidates_kept_total",
		"kvfs_kv_uploads_undecodable_skipped_total",
		"kvfs_multipart_abort_failures_total",
		"kvfs_gc_rootless_spaces_total",
		"kvfs_gc_rootless_spaces_repaired_total",
		"kvfs_gc_upload_sessions_abandoned_total",
		"kvfs_gc_upload_reap_runs_total",
		"kvfs_kv_ensure_replicas_failures_total",
		"kvfs_gc_run_blobs_scanned_total",
		"kvfs_tus_commit_failures_total",
		"kvfs_tus_discard_failures_total",
		"kvfs_trash_purge_skipped_total",
		"kvfs_gc_trash_deduped_total",
		"kvfs_gc_children_kept_total",
		"kvfs_move_link_confirm_failures_total",
		"kvfs_move_size_delta_skipped_total",
		"kvfs_gc_orphan_nodes_total",
		"kvfs_gc_orphan_versions_total",
		"kvfs_upload_commit_refused_total",
		"kvfs_version_write_refusals_total",
		"kvfs_version_entries_written_total",
		"kvfs_version_write_retries_total",
		"kvfs_gc_reference_rebuilds_total",
		"kvfs_upload_cache_stream_reconcile_failures_total",
	}
	for _, name := range counterMetrics {
		mf, ok := metrics[name]
		if !ok {
			t.Errorf("metric %q not found", name)
			continue
		}
		if mf.GetType() != dto.MetricType_COUNTER {
			t.Errorf("metric %q: type = %v, want COUNTER", name, mf.GetType())
		}
	}

	histogramMetrics := []string{
		"kvfs_kv_operation_duration_seconds",
		"kvfs_blob_operation_duration_seconds",
		"kvfs_kv_authoritative_read_duration_seconds",
		"kvfs_gc_verdict_window_seconds",
		"kvfs_gc_verdict_gap_seconds",
	}
	for _, name := range histogramMetrics {
		mf, ok := metrics[name]
		if !ok {
			t.Errorf("metric %q not found", name)
			continue
		}
		if mf.GetType() != dto.MetricType_HISTOGRAM {
			t.Errorf("metric %q: type = %v, want HISTOGRAM", name, mf.GetType())
		}
	}

	gaugeMetrics := []string{
		"kvfs_upload_in_flight",
		"kvfs_max_cas_retries",
		"kvfs_max_delete_depth",
		"kvfs_listing_timeout_seconds",
		"kvfs_authoritative_read_timeout_seconds",
	}
	for _, name := range gaugeMetrics {
		mf, ok := metrics[name]
		if !ok {
			t.Errorf("metric %q not found", name)
			continue
		}
		if mf.GetType() != dto.MetricType_GAUGE {
			t.Errorf("metric %q: type = %v, want GAUGE", name, mf.GetType())
		}
	}
}

// TestMaxCASRetriesGauge asserts the effective-bound gauge keeps a distinct
// value per bucket prefix - two instances must not clobber each other.
func TestMaxCASRetriesGauge(t *testing.T) {
	MaxCASRetriesGauge.WithLabelValues("oc").Set(50)
	MaxCASRetriesGauge.WithLabelValues("sys").Set(20)

	if got := getGaugeValue(t, "kvfs_max_cas_retries", map[string]string{"prefix": "oc"}); got != 50 {
		t.Errorf("kvfs_max_cas_retries{prefix=oc} = %v, want 50", got)
	}
	if got := getGaugeValue(t, "kvfs_max_cas_retries", map[string]string{"prefix": "sys"}); got != 20 {
		t.Errorf("kvfs_max_cas_retries{prefix=sys} = %v, want 20", got)
	}
}

// TestMaxDeleteDepthGauge mirrors the MaxCASRetries gauge contract: a
// distinct effective bound per bucket prefix.
func TestMaxDeleteDepthGauge(t *testing.T) {
	MaxDeleteDepthGauge.WithLabelValues("oc").Set(100)
	MaxDeleteDepthGauge.WithLabelValues("sys").Set(80)

	if got := getGaugeValue(t, "kvfs_max_delete_depth", map[string]string{"prefix": "oc"}); got != 100 {
		t.Errorf("kvfs_max_delete_depth{prefix=oc} = %v, want 100", got)
	}
	if got := getGaugeValue(t, "kvfs_max_delete_depth", map[string]string{"prefix": "sys"}); got != 80 {
		t.Errorf("kvfs_max_delete_depth{prefix=sys} = %v, want 80", got)
	}
}

func TestConcurrentMetricAccess(t *testing.T) {
	done := make(chan struct{})
	for i := 0; i < 10; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 100; j++ {
				CASRetries.WithLabelValues("upload").Inc()
				CASConflicts.WithLabelValues("nodes").Inc()
				KVOperationDuration.WithLabelValues("nodes", "get").Observe(0.001)
				BlobOperationDuration.WithLabelValues("upload").Observe(0.01)
				UploadInFlight.WithLabelValues("simple").Inc()
				UploadInFlight.WithLabelValues("simple").Dec()
				TreeSizeDrift.Inc()
			}
		}()
	}
	for i := 0; i < 10; i++ {
		<-done
	}

	// Verify gathering doesn't panic after concurrent access
	metrics := gatherKVFSMetrics(t)
	if len(metrics) == 0 {
		t.Error("no kvfs metrics found after concurrent access")
	}
}

// --- helpers ---

func getCounterValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics[name]
	if !ok {
		return 0
	}
	if labels == nil {
		labels = map[string]string{}
	}
	m := findMetric(mf, labels)
	if m == nil {
		return 0
	}
	return m.GetCounter().GetValue()
}

func getGaugeValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q not found", name)
	}
	m := findMetric(mf, labels)
	if m == nil {
		t.Fatalf("metric %q with labels %v not found", name, labels)
	}
	return m.GetGauge().GetValue()
}

// TestUpdateUploadAgeMetrics: count, oldest-session age, Expires==0 skip,
// negative-age clamp, and per-prefix isolation.
func TestUpdateUploadAgeMetrics(t *testing.T) {
	now := time.Now().Unix()
	ttl := int64(uploadSessionTTL.Seconds())
	oc := map[string]string{"prefix": "oc"}

	// Empty snapshot → both gauges 0.
	updateUploadAgeMetrics("oc", nil)
	if v := getGaugeValue(t, "kvfs_upload_sessions_total", oc); v != 0 {
		t.Errorf("empty: sessions_total = %v, want 0", v)
	}
	if v := getGaugeValue(t, "kvfs_oldest_upload_age_seconds", oc); v != 0 {
		t.Errorf("empty: oldest_age = %v, want 0", v)
	}

	// Smaller Expires = older session; Expires==0 is untracked and ignored.
	uploads := []*UploadSession{
		{ID: "fresh", Expires: now + ttl - 3600},   // ~1h old
		{ID: "oldest", Expires: now + ttl - 10800}, // ~3h old
		{ID: "untracked", Expires: 0},              // skipped
	}
	updateUploadAgeMetrics("oc", uploads)
	if v := getGaugeValue(t, "kvfs_upload_sessions_total", oc); v != 3 {
		t.Errorf("sessions_total = %v, want 3", v)
	}
	age := getGaugeValue(t, "kvfs_oldest_upload_age_seconds", oc)
	if age < 10700 || age > 10900 { // ~3h ± a couple seconds of clock skew
		t.Errorf("oldest_age = %v, want ~10800 (the 3h session)", age)
	}

	// Per-prefix isolation: another instance's sampler must not clobber
	// this one - that exact overwrite hid a second instance's backlog
	// when the gauges were unlabeled.
	updateUploadAgeMetrics("sys-", nil)
	if v := getGaugeValue(t, "kvfs_upload_sessions_total", oc); v != 3 {
		t.Errorf("sessions_total{prefix=oc} = %v after sys- sample, want 3 (prefixes must not clobber)", v)
	}
	if v := getGaugeValue(t, "kvfs_upload_sessions_total", map[string]string{"prefix": "sys-"}); v != 0 {
		t.Errorf("sessions_total{prefix=sys-} = %v, want 0", v)
	}

	// Future Expires → negative raw age, must clamp to 0.
	updateUploadAgeMetrics("oc", []*UploadSession{{ID: "future", Expires: now + 2*ttl}})
	if v := getGaugeValue(t, "kvfs_oldest_upload_age_seconds", oc); v != 0 {
		t.Errorf("future-Expires: oldest_age = %v, want 0 (clamped)", v)
	}

	// TTL round-trip: a just-created session (Expires = now + TTL) reads back
	// as age ≈ 0, pinning the two uploadSessionTTL usages against drift.
	updateUploadAgeMetrics("oc", []*UploadSession{{ID: "just-created", Expires: now + ttl}})
	if v := getGaugeValue(t, "kvfs_oldest_upload_age_seconds", oc); v < 0 || v > 2 {
		t.Errorf("just-created: oldest_age = %v, want ≈0", v)
	}

	// Reset so other tests see a clean gauge.
	updateUploadAgeMetrics("oc", nil)
}

func getHistogramCount(t *testing.T, name string, labels map[string]string) uint64 {
	t.Helper()
	metrics := gatherKVFSMetrics(t)
	mf, ok := metrics[name]
	if !ok {
		t.Fatalf("metric %q not found", name)
	}
	m := findMetric(mf, labels)
	if m == nil {
		// Not yet observed - count is 0
		return 0
	}
	return m.GetHistogram().GetSampleCount()
}
