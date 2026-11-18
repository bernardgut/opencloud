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

// The version write shared by every path that replaces a file's content: the
// replaced head is kept as a version before the head moves, a put whose
// answer was lost or whose stream had no leader is retried within a small
// budget, and the final failure is the caller's refusal.

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Package variables so tests can shorten them.
var (
	versionWriteAttempt = 1500 * time.Millisecond // one put's deadline
	versionWriteBudget  = 3500 * time.Millisecond // all attempts, far below the gateway's PATCH bound
	versionWritePause   = 100 * time.Millisecond
)

// boundedVersionWriter is the optional store capability the retry uses: a
// put whose wait is bounded per call. A store without it (the mock, a wrapper
// that embeds the interface) takes the plain put, so a test knob on
// PutVersion keeps working.
type boundedVersionWriter interface {
	PutVersionBounded(ctx context.Context, v *VersionEntry) error
}

// snapshotOf is the version entry that keeps n's current content. It is
// stamped after the head was read, so it sorts after the version the head's
// writer kept.
func snapshotOf(n *NodeEntry) *VersionEntry {
	return &VersionEntry{
		Key: uuid.New().String(), NodeID: n.ID, SpaceID: n.SpaceID,
		BlobID: n.BlobID, BlobSize: n.BlobSize, MTime: n.MTime, ETag: n.ETag, Size: n.Size,
		Checksum: n.Checksum, SnapshotTime: time.Now().UnixNano(),
	}
}

// isTransientVersionWriteError reports a put whose outcome is unknown or
// whose stream had no leader for the attempt: the only errors a re-put may
// fix. A definite answer is never retried.
func isTransientVersionWriteError(err error) bool {
	return errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, nats.ErrNoResponders) || errors.Is(err, nats.ErrNoStreamResponse)
}

// putVersion keeps a node's replaced content as a version. A put whose answer
// was lost or whose stream had no leader is retried within versionWriteBudget:
// the key is minted by the caller and the value is the same bytes, so a re-put
// after a lost ack lands the same entry once. The final failure is the
// caller's refusal: a head must not move over content that is not kept.
func (d *kvfsDriver) putVersion(ctx context.Context, op string, v *VersionEntry) error {
	bounded, _ := d.store.(boundedVersionWriter)
	start := time.Now()
	for attempt := 1; ; attempt++ {
		err := d.putVersionAttempt(ctx, bounded, v)
		if err == nil {
			VersionEntriesWritten.WithLabelValues(op).Inc()
			return nil
		}
		if !isTransientVersionWriteError(err) || time.Since(start)+versionWritePause+versionWriteAttempt > versionWriteBudget {
			VersionWriteRefusals.WithLabelValues(op, "snapshot-failed").Inc()
			d.log.Warn().Err(err).Str("op", op).Str("node_id", v.NodeID).Int("attempts", attempt).
				Msg("kvfs: write refused - the replaced content could not be kept as a version")
			return errSnapshotFailed{cause: err}
		}
		VersionWriteRetries.WithLabelValues(op).Inc()
		d.log.Info().Err(err).Str("op", op).Str("node_id", v.NodeID).Int("attempt", attempt).Msg("kvfs: version write retried")
		time.Sleep(versionWritePause)
	}
}

// putVersionAttempt is one put through the test seam, bounded when the store
// can bound it.
func (d *kvfsDriver) putVersionAttempt(ctx context.Context, bounded boundedVersionWriter, v *VersionEntry) error {
	if hook := d.versionPutHook; hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	if bounded == nil {
		return d.store.PutVersion(v)
	}
	actx, cancel := context.WithTimeout(ctx, versionWriteAttempt)
	defer cancel()
	return bounded.PutVersionBounded(actx, v)
}
