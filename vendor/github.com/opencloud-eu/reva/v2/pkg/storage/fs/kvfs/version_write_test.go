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

// The version write's retry (a transient failure once, a definite failure
// never, the budget) and the bounded put on the real store.

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func versionCounter(t *testing.T, name, op string, extra map[string]string) float64 {
	t.Helper()
	labels := map[string]string{"op": op}
	for k, v := range extra {
		labels[k] = v
	}
	return getCounterValue(t, name, labels)
}

// A put whose answer was lost is retried once and the write lands with one
// new entry.
func TestVersionWrite_FailsOnceThenSucceeds(t *testing.T) {
	d, store, _ := newVersionFixture(t, 0)
	fired := false
	d.versionPutHook = func() error {
		if fired {
			return nil
		}
		fired = true
		return fmt.Errorf("injected: %w", nats.ErrTimeout)
	}
	retriesBefore := versionCounter(t, "kvfs_version_write_retries_total", "overwrite", nil)
	refusalsBefore := versionCounter(t, "kvfs_version_write_refusals_total", "overwrite", map[string]string{"reason": "snapshot-failed"})
	entriesBefore := len(store.versions)

	if err := overwriteFile(d, "fresh"); err != nil {
		t.Fatalf("overwrite: %v", err)
	}

	if n := len(store.versions) - entriesBefore; n != 1 {
		t.Errorf("version entries written = %d, want 1", n)
	}
	if d := versionCounter(t, "kvfs_version_write_retries_total", "overwrite", nil) - retriesBefore; d != 1 {
		t.Errorf("retries delta = %v, want 1", d)
	}
	if d := versionCounter(t, "kvfs_version_write_refusals_total", "overwrite", map[string]string{"reason": "snapshot-failed"}) - refusalsBefore; d != 0 {
		t.Errorf("refusals delta = %v, want 0", d)
	}
}

// A definite error is the refusal at once: no retry, the head unchanged.
func TestVersionWrite_DefiniteError_IsNotRetried(t *testing.T) {
	d, store, _ := newVersionFixture(t, 0)
	d.versionPutHook = func() error { return errors.New("injected definite failure") }
	retriesBefore := versionCounter(t, "kvfs_version_write_retries_total", "overwrite", nil)
	refusalsBefore := versionCounter(t, "kvfs_version_write_refusals_total", "overwrite", map[string]string{"reason": "snapshot-failed"})

	err := overwriteFile(d, "fresh")

	var snap errSnapshotFailed
	if !errors.As(err, &snap) {
		t.Fatalf("overwrite = %v (%T), want the snapshot refusal", err, err)
	}
	if head, _, _ := store.GetNode("s1", "f1"); head.BlobID != "old-blob" {
		t.Errorf("head blob = %q, want the unchanged old-blob", head.BlobID)
	}
	if d := versionCounter(t, "kvfs_version_write_retries_total", "overwrite", nil) - retriesBefore; d != 0 {
		t.Errorf("retries delta = %v, want 0", d)
	}
	if d := versionCounter(t, "kvfs_version_write_refusals_total", "overwrite", map[string]string{"reason": "snapshot-failed"}) - refusalsBefore; d != 1 {
		t.Errorf("refusals delta = %v, want 1", d)
	}
}

// Transient failures stop at the budget: the write is refused after at
// least one retry and within the budget plus one attempt.
func TestVersionWrite_TransientFailuresStopAtTheBudget(t *testing.T) {
	prevAttempt, prevBudget, prevPause := versionWriteAttempt, versionWriteBudget, versionWritePause
	versionWriteAttempt, versionWriteBudget, versionWritePause = 20*time.Millisecond, 60*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() {
		versionWriteAttempt, versionWriteBudget, versionWritePause = prevAttempt, prevBudget, prevPause
	})
	d, _, _ := newVersionFixture(t, 0)
	d.versionPutHook = func() error { return fmt.Errorf("injected: %w", nats.ErrNoResponders) }
	retriesBefore := versionCounter(t, "kvfs_version_write_retries_total", "overwrite", nil)

	start := time.Now()
	err := overwriteFile(d, "fresh")
	elapsed := time.Since(start)

	var snap errSnapshotFailed
	if !errors.As(err, &snap) {
		t.Fatalf("overwrite = %v (%T), want the snapshot refusal", err, err)
	}
	if elapsed > versionWriteBudget+versionWriteAttempt+500*time.Millisecond {
		t.Errorf("the refusal took %v, want within the budget", elapsed)
	}
	retries := versionCounter(t, "kvfs_version_write_retries_total", "overwrite", nil) - retriesBefore
	if retries < 1 {
		t.Errorf("retries delta = %v, want at least 1", retries)
	}
	// Each retry costs at least one pause, so the budget caps their number.
	if cap := float64(versionWriteBudget / versionWritePause); retries > cap {
		t.Errorf("retries delta = %v, want at most the budget's %v", retries, cap)
	}
}

// embeddedNATSServer starts an embedded JetStream server the test can shut
// down itself and returns it with its client URL.
func embeddedNATSServer(t *testing.T) (*server.Server, string) {
	t.Helper()
	ns, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoSigs: true, JetStream: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatalf("embedded NATS server: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(3 * time.Second) {
		t.Fatalf("embedded NATS server not ready")
	}
	t.Cleanup(ns.Shutdown)
	return ns, ns.ClientURL()
}

// The bounded put stores what PutVersion stores and a re-put of the same
// entry lands once.
func TestKVStore_PutVersionBounded_StoresTheEntryPutVersionWould(t *testing.T) {
	s := newTestKVStore(t)
	v := &VersionEntry{Key: "v1", NodeID: "f1", SpaceID: "s1", BlobID: "b1", BlobSize: 3, Size: 3, MTime: 7, ETag: "e1", Checksum: "sha1:x"}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.PutVersionBounded(ctx, v); err != nil {
		t.Fatalf("PutVersionBounded: %v", err)
	}
	got, err := s.GetVersion("s1", "f1", "v1")
	if err != nil || *got != *v {
		t.Fatalf("GetVersion = %+v, %v; want the entry", got, err)
	}
	if err := s.PutVersion(v); err != nil {
		t.Fatalf("PutVersion: %v", err)
	}
	versions, err := s.ListVersions("s1", "f1")
	if err != nil || len(versions) != 1 {
		t.Fatalf("ListVersions = %d entries, %v; want 1", len(versions), err)
	}
}

// With the server gone the bounded put returns at its deadline with a
// transient error instead of waiting the shared MaxWait.
func TestKVStore_PutVersionBounded_ReturnsAtTheDeadlineWhenTheServerIsGone(t *testing.T) {
	ns, url := embeddedNATSServer(t)
	s, err := NewKVStore(&Options{NATSNodes: []string{url}, BucketPrefix: "t"}, nil)
	if err != nil {
		t.Fatalf("NewKVStore: %v", err)
	}
	t.Cleanup(s.Close)
	ns.Shutdown()
	ns.WaitForShutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = s.PutVersionBounded(ctx, &VersionEntry{Key: "v1", NodeID: "f1", SpaceID: "s1"})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("PutVersionBounded succeeded against a stopped server")
	}
	if elapsed > 2*time.Second {
		t.Errorf("PutVersionBounded took %v, want the 300 ms deadline", elapsed)
	}
	if !isTransientVersionWriteError(err) {
		t.Errorf("PutVersionBounded = %v, want a transient class", err)
	}
}
