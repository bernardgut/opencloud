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

// KV-backed leases: the acquire, renew and release primitives the GC sweep lock and the upload fences use.

import (
	"encoding/json"
	"time"

	"github.com/nats-io/nats.go"
)

type kvLockEntry struct {
	Holder    string `json:"holder"`
	ExpiresAt int64  `json:"expires_at"`
}

func (s *KVStore) TryAcquireLock(key string, holder string, ttl time.Duration) (bool, error) {
	now := time.Now()
	entry := kvLockEntry{
		Holder:    holder,
		ExpiresAt: now.Add(ttl).UnixNano(),
	}
	data, _ := json.Marshal(entry)

	_, err := s.locks.Create(key, data)
	if err == nil {
		return true, nil
	}

	kve, err := s.locks.Get(key)
	if err != nil {
		// Benign race: the previous holder released the lock between our Create
		// and this Get (or the bucket was freshly created). A missing key means
		// the lock is free, so retry Create once; if that loses to another
		// contender, report "not acquired" with a nil error so the caller's GC
		// cycle skips cleanly instead of logging a spurious "failed to acquire".
		if err == nats.ErrKeyNotFound {
			if _, cerr := s.locks.Create(key, data); cerr == nil {
				return true, nil
			}
			return false, nil
		}
		return false, err
	}

	var existing kvLockEntry
	if err := json.Unmarshal(kve.Value(), &existing); err != nil {
		_, err = s.locks.Update(key, data, kve.Revision())
		return err == nil, nil
	}

	if now.UnixNano() <= existing.ExpiresAt {
		return false, nil
	}

	_, err = s.locks.Update(key, data, kve.Revision())
	if err != nil {
		return false, nil
	}
	return true, nil
}

// RenewLock extends the lease on a lock this holder already owns. It is the
// heartbeat half of the GC sweep lease (see gc.go): TryAcquireLock takes a
// SHORT lease and a live holder keeps pushing the expiry forward with RenewLock,
// so a holder that dies mid-sweep lets the lease lapse in seconds-to-minutes
// instead of the full TTL - and a successor can acquire without any external
// lock clearing.
//
// Return contract, mirroring the CAS steal in TryAcquireLock so the two
// serialise to a single winner per revision:
//   - (true, nil)  → renewed; we still hold the lease.
//   - (false, nil) → we no longer hold it: the key is gone, a different holder
//     owns it, or our CAS lost to a concurrent steal (wrong last sequence). The
//     caller MUST stop acting under the lease (fence).
//   - (false, err) → a transient store error; ownership is momentarily unknown.
//     The caller treats sustained transient failure as doubt and fences on a
//     timer (it cannot prove it still holds the lease).
//
// It always Get-then-CAS on the freshly-read revision and never blind-Puts: an
// unconditional write would clobber a successor that legitimately stole an
// expired lease.
func (s *KVStore) RenewLock(key string, holder string, ttl time.Duration) (bool, error) {
	kve, err := s.locks.Get(key)
	if err != nil {
		if err == nats.ErrKeyNotFound {
			return false, nil // lock gone - we no longer hold it
		}
		return false, err
	}

	var existing kvLockEntry
	if err := json.Unmarshal(kve.Value(), &existing); err == nil {
		if existing.Holder != holder {
			return false, nil // stolen by another holder
		}
	}

	entry := kvLockEntry{
		Holder:    holder,
		ExpiresAt: time.Now().Add(ttl).UnixNano(),
	}
	data, _ := json.Marshal(entry)
	if _, err := s.locks.Update(key, data, kve.Revision()); err != nil {
		if err == nats.ErrKeyExists || isWrongLastSequence(err) {
			return false, nil // a concurrent steal bumped the revision - lease lost
		}
		return false, err // transient - ownership unknown, let the caller fence on doubt
	}
	return true, nil
}

func (s *KVStore) ReleaseLock(key string, holder string) error {
	kve, err := s.locks.Get(key)
	if err != nil {
		return nil
	}

	var existing kvLockEntry
	if err := json.Unmarshal(kve.Value(), &existing); err == nil {
		if existing.Holder != holder {
			return nil
		}
	}

	return s.locks.Delete(key)
}
