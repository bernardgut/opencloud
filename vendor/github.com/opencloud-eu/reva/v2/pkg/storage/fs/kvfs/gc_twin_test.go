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

// GC instances sharing one host: distinct lease holders, so the sweep lease
// fences between them like between pods.

package kvfs

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// Two GCs built in one process name the host and still differ.
func TestNewBlobGC_HolderIDsAreDistinctPerInstance(t *testing.T) {
	log := zerolog.Nop()
	a := newBlobGC(newMockMetadataStore(), newMockBlobStore(), gcOpts(false), &log)
	b := newBlobGC(newMockMetadataStore(), newMockBlobStore(), gcOpts(false), &log)
	if a.holderID == b.holderID {
		t.Fatalf("two instances share the holder %q", a.holderID)
	}
	host, _ := os.Hostname()
	if host == "" {
		host = "kvfs"
	}
	for _, id := range []string{a.holderID, b.holderID} {
		if !strings.HasPrefix(id, host+"-") || len(id) != len(host)+9 {
			t.Fatalf("holder %q, want %q plus an 8-character suffix", id, host+"-")
		}
	}
}

// p1 holds the lease and stalls past its expiry; p2, its same-host twin,
// steals it. p1's next renew reports the lease lost, which fences p1's
// deletes, and p1's release leaves p2's lease alone. A host-only holder would
// let p1 renew p2's lease as its own and keep deleting beside p2.
func TestGCSweepLease_SameHostTwinLoserFences(t *testing.T) {
	store := newMockMetadataStore()
	blob := newMockBlobStore()
	withShortGCLease(t, 300*time.Millisecond, 20*time.Millisecond)
	log := zerolog.Nop()
	p1 := newBlobGC(store, blob, gcOpts(false), &log)
	p2 := newBlobGC(store, blob, gcOpts(false), &log)
	total := seedOrphanSpaces(store, blob, 1, 60)

	var stolen int32
	blob.deleteHook = func(string) {
		if !atomic.CompareAndSwapInt32(&stolen, 0, 1) {
			return
		}
		// p1 stalls past its lease; p2 steals it; p1 resumes after its
		// heartbeat has had several renew ticks against p2's lease.
		store.expireLock("gc-sweep")
		if ok, err := store.TryAcquireLock("gc-sweep", p2.holderID, gcLeaseTTL); err != nil || !ok {
			t.Errorf("p2 could not steal the expired lease: ok=%v err=%v", ok, err)
		}
		time.Sleep(5 * gcLeaseRenewInterval)
	}

	p1.Run(context.Background())

	if remaining := blobCount(blob); remaining == 0 {
		t.Fatalf("p1 deleted all %d blobs after its twin stole the lease: the fence did not hold", total)
	}
	if h := lockHolder(store, "gc-sweep"); h != p2.holderID {
		t.Fatalf("lock holder = %q after p1's release, want p2's %q untouched", h, p2.holderID)
	}
}
