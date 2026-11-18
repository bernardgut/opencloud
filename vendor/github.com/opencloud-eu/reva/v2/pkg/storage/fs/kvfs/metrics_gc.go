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

// Metrics of the trash and sweep paths. Static label sets are pre-initialised at package init so
// every series exists at zero on every pod from the first scrape; prefix-labelled series are
// pre-initialised where the instance is built.

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// TrashPurgeSkipped counts purge and empty-recycle items left undestroyed after the claim,
	// by reason. A skip is correct; a live-linked or leader-error skip reveals a half-done
	// restore or delete worth a look.
	TrashPurgeSkipped = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_trash_purge_skipped_total",
		Help: "Purge and empty-recycle items left undestroyed after the claim, by reason (live-linked-stale, live-linked-young, leader-error, child-reparented, re-trashed, restore-in-flight).",
	}, []string{"reason"})

	// GCTrashDeduped counts redundant trash entries sharing a node id (and a blob id) that the
	// sweep removed once the node was gone or unlinked at the leader.
	GCTrashDeduped = promauto.NewCounter(prometheus.CounterOpts{
		Name: "kvfs_gc_trash_deduped_total",
		Help: "Redundant oc-trash entries sharing a node id removed by the GC consistency sweep",
	})

	// GCChildrenKept counts children entries the reconciler kept instead of removing:
	// unlinked-elsewhere = the node's own parent does not list it at the leader, so this entry
	// is its only path into the tree; duplicate-unmatched = two names of one parent map to a
	// node whose own Name is neither. The prefix label keeps the instances of one process apart.
	GCChildrenKept = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_gc_children_kept_total",
		Help: "Children entries the GC reconciler kept instead of removing, by bucket prefix and reason (unlinked-elsewhere, duplicate-unmatched).",
	}, []string{"prefix", "reason"})

	// GCOrphanNodes counts live nodes no children map lists, by what the reaper did: first_seen
	// (remembered for the next sweep), would_relink (dry-run), relinked, name_taken (another node
	// holds the name; never overwritten), in_trash (a trash entry names it; left to the purge),
	// blob_missing (a file whose blob is gone; left alone). The prefix label keeps the instances apart.
	GCOrphanNodes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_gc_orphan_nodes_total",
		Help: "Live nodes no children map lists, found by the GC orphan reaper, by bucket prefix and action (first_seen, would_relink, relinked, name_taken, in_trash, blob_missing).",
	}, []string{"prefix", "action"})

	// GCOrphanVersions counts version entries whose node is gone at the leader: spared when a
	// trash entry naming the node is confirmed at the leader or when the node or its node-id
	// entry is back at the leader right before the verdict, otherwise would_delete (dry-run)
	// or deleted.
	GCOrphanVersions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_gc_orphan_versions_total",
		Help: "Version entries whose node is gone, found by the GC orphan-version reaper, by bucket prefix and action (would_delete, deleted, spared).",
	}, []string{"prefix", "action"})

	// GCReferenceRebuilds counts the gate's reference-set rebuilds by outcome: rescued when the
	// rebuild found a live reference among the candidates, empty when none was found and the
	// candidates stood. An empty rebuild is the only trace of a write that overlapped the verdict
	// without straddling a listing.
	GCReferenceRebuilds = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kvfs_gc_reference_rebuilds_total",
		Help: "Reference-set rebuilds of the GC write-stability gate, by bucket prefix and outcome (rescued, empty).",
	}, []string{"prefix", "outcome"})

	// GCVerdictWindow observes, per space whose verdict reached the re-check, the seconds from the
	// first sequence capture to the last: a reference write inside it forces a rebuild.
	GCVerdictWindow = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kvfs_gc_verdict_window_seconds",
		Help:    "Seconds from the first to the last reference-sequence capture of a space's blob verdict, by bucket prefix.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	}, []string{"prefix"})

	// GCVerdictGap observes the seconds between the end of the nodes listing and the start of the
	// trash listing of one reference-set build: the gap a cross-bucket reference move straddles.
	GCVerdictGap = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kvfs_gc_verdict_gap_seconds",
		Help:    "Seconds between the nodes listing and the trash listing of one reference-set build, by bucket prefix.",
		Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"prefix"})
)

func init() {
	for _, r := range trashPurgeSkipReasons {
		TrashPurgeSkipped.WithLabelValues(r)
	}
}
