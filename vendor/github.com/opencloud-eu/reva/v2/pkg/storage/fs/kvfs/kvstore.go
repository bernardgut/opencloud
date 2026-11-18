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
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"
	"github.com/vmihailenco/msgpack/v5"
)

// MetadataStore defines the metadata storage operations used by the kvfs driver.
type MetadataStore interface {
	Close()
	GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error)
	PutNode(n *NodeEntry, expectedRev uint64) error
	DeleteNode(spaceID, nodeID string) error
	DeleteNodeAt(spaceID, nodeID string, expectedRev uint64) error
	ListNodesBySpace(spaceID string) ([]*NodeEntry, error)
	GetNodes(spaceID string, nodeIDs []string) (map[string]*NodeEntry, error)
	GetChildren(spaceID, parentID string) (ChildMap, uint64, error)
	ConfirmChildAuthoritative(spaceID, parentID, name string) (string, bool, error)
	GetNodeAuthoritative(spaceID, nodeID string) (*NodeEntry, bool, error)
	GetNodeAtLeader(spaceID, nodeID string) (*NodeEntry, bool, error)
	GetNodeWithRevAtLeader(spaceID, nodeID string) (*NodeEntry, uint64, bool, error)
	GetSpaceAuthoritative(spaceID string) (*SpaceEntry, bool, error)
	PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error
	DeleteChildren(spaceID, parentID string) error
	GetSpace(spaceID string) (*SpaceEntry, uint64, error)
	PutSpace(space *SpaceEntry, expectedRev uint64) error
	DeleteSpace(spaceID string) error
	ListSpaces(filter func(*SpaceEntry) bool) ([]*SpaceEntry, error)
	PutTrash(t *TrashEntry) error
	CreateTrash(t *TrashEntry) error
	GetTrash(spaceID, key string) (*TrashEntry, uint64, error)
	GetTrashAuthoritative(spaceID, key string) (*TrashEntry, bool, error)
	DeleteTrash(spaceID, key string, expectedRev uint64) error
	ClaimTrash(spaceID, key string) (*TrashEntry, error)
	ListTrash(spaceID string) ([]*TrashEntry, error)
	SpaceRefSeqs(spaceID string) (RefSeqs, error)
	PutVersion(v *VersionEntry) error
	ListVersions(spaceID, nodeID string) ([]*VersionEntry, error)
	ListVersionsBySpace(spaceID string) ([]*VersionEntry, error)
	GetVersion(spaceID, nodeID, key string) (*VersionEntry, error)
	GetVersionAuthoritative(spaceID, nodeID, key string) (*VersionEntry, bool, error)
	DeleteVersion(spaceID, nodeID, key string) error
	PutUpload(u *UploadSession) error
	GetUpload(uploadID string) (*UploadSession, error)
	DeleteUpload(uploadID string) error
	ListUploadsBySpace(spaceID string) ([]*UploadSession, int, error)
	ListAllUploadEntries() ([]*UploadEntry, error)
	PurgeDeletedUploads() error
	TryAcquireLock(key string, holder string, ttl time.Duration) (bool, error)
	RenewLock(key string, holder string, ttl time.Duration) (bool, error)
	ReleaseLock(key string, holder string) error
}

// KVStore wraps NATS JetStream KV buckets for kvfs storage.
// It provides typed CRUD operations with optimistic concurrency control
// via NATS KV revisions (Compare-And-Swap).
type KVStore struct {
	conn *nats.Conn
	js   nats.JetStreamContext // shared with upload-cache backends (see JetStream())

	nodes    nats.KeyValue // bucket: "{prefix}-nodes"    - NodeEntry per node
	children nats.KeyValue // bucket: "{prefix}-children" - child map per parent
	spaces   nats.KeyValue // bucket: "{prefix}-spaces"   - SpaceEntry per space
	trash    nats.KeyValue // bucket: "{prefix}-trash"    - TrashEntry per trashed item
	uploads  nats.KeyValue // bucket: "{prefix}-uploads"  - UploadSession per upload
	versions nats.KeyValue // bucket: "{prefix}-versions" - VersionEntry per version
	locks    nats.KeyValue // bucket: "{prefix}-locks"    - distributed locks

	// authReadTimeout bounds the single authoritative leader read; the shared
	// JetStream context's 30 s MaxWait governs every other KV call.
	authReadTimeout time.Duration
	// listingTimeout bounds a whole listing drain; nats.go's own timer only
	// bounds inter-message gaps, so without this a trickling watcher could
	// pin a listing indefinitely.
	listingTimeout time.Duration
}

// NewKVStore connects to NATS JetStream and initializes KV buckets.
func NewKVStore(opts *Options, log *zerolog.Logger) (*KVStore, error) {
	if log == nil {
		l := zerolog.Nop()
		log = &l
	}
	// Build NATS connection options with explicit reconnection tuning.
	// Defaults (MaxReconnect=60, ReconnectWait=2s) are too conservative for
	// a storage driver that must survive pod deaths without dropping requests.
	natsOpts := []nats.Option{
		nats.Name("opencloud-kvfs"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(1 * time.Second),
		nats.ReconnectJitter(500*time.Millisecond, 2*time.Second),
		nats.RetryOnFailedConnect(true),
	}
	if opts.NATSUsername != "" {
		natsOpts = append(natsOpts, nats.UserInfo(opts.NATSUsername, opts.NATSPassword))
	}

	servers := strings.Join(opts.NATSNodes, ",")

	nc, err := nats.Connect(servers, natsOpts...)
	if err != nil {
		return nil, errors.Wrap(err, "kvfs: failed to connect to NATS")
	}

	js, err := nc.JetStream(nats.MaxWait(30 * time.Second))
	if err != nil {
		nc.Close()
		return nil, errors.Wrap(err, "kvfs: failed to get JetStream context")
	}

	store := &KVStore{
		conn:            nc,
		js:              js,
		authReadTimeout: resolveAuthoritativeReadTimeout(opts),
		listingTimeout:  resolveListingTimeout(opts),
	}

	// Create or bind to KV buckets. The children bucket may be created with a
	// raised MaxValueSize so directories with many entries do not hit the
	// default 1 MiB NATS KV value ceiling (see Options.ChildrenMaxValueSize).
	childrenBucket := opts.BucketName("children")
	uploadsBucket := opts.BucketName("uploads")
	buckets := map[string]*nats.KeyValue{
		opts.BucketName("nodes"):    &store.nodes,
		childrenBucket:              &store.children,
		opts.BucketName("spaces"):   &store.spaces,
		opts.BucketName("trash"):    &store.trash,
		uploadsBucket:               &store.uploads,
		opts.BucketName("versions"): &store.versions,
		opts.BucketName("locks"):    &store.locks,
	}

	for name, target := range buckets {
		kv, err := js.KeyValue(name)
		if err != nil {
			cfg := &nats.KeyValueConfig{
				Bucket:   name,
				History:  1,
				Replicas: opts.NATSReplicas,
			}
			if name == childrenBucket && opts.ChildrenMaxValueSize > 0 {
				cfg.MaxValueSize = opts.ChildrenMaxValueSize
			}
			kv, err = js.CreateKeyValue(cfg)
			if err != nil {
				nc.Close()
				return nil, errors.Wrapf(err, "kvfs: failed to create KV bucket %s", name)
			}
		} else {
			if opts.NATSReplicas > 1 {
				ensureBucketReplicas(js, kv, name, opts.NATSReplicas, log)
			}
			if name == childrenBucket && opts.ChildrenMaxValueSize > 0 {
				ensureChildrenValueSize(js, kv, name, opts.ChildrenMaxValueSize, log)
			}
		}
		*target = kv
		// Listing and replica counters exist at zero from the first scrape, so
		// a dashboard distinguishes "never happened" from "not exported".
		ListingEntriesAfterMarker.WithLabelValues(name)
		ListingFollowerBehind.WithLabelValues(name)
		EnsureReplicasFailures.WithLabelValues(name)
		if name == uploadsBucket {
			// Only the uploads bucket's listings decode upload entries.
			UploadsUndecodableSkipped.WithLabelValues(name)
		}
	}

	return store, nil
}

// Close closes the NATS connection.
func (s *KVStore) Close() {
	if s.conn != nil {
		s.conn.Close()
	}
}

// JetStream returns the underlying JetStream context. Shared with upload-cache
// backends (natsStreamUploadCache) so we don't open a second connection to the
// same NATS cluster from the same process. Callers must NOT close the returned
// context - its lifetime is bound to KVStore.Close().
func (s *KVStore) JetStream() nats.JetStreamContext {
	return s.js
}

// streamUpdater is the subset of nats.JetStreamContext needed by ensureReplicas.
type streamUpdater interface {
	StreamInfo(stream string, opts ...nats.JSOpt) (*nats.StreamInfo, error)
	UpdateStream(cfg *nats.StreamConfig, opts ...nats.JSOpt) (*nats.StreamInfo, error)
}

// kvStatusProvider is the subset of nats.KeyValue needed by ensureReplicas.
type kvStatusProvider interface {
	Status() (nats.KeyValueStatus, error)
}

// ensureMaxValueSize widens an existing KV bucket's MaxValueSize when the
// configured ChildrenMaxValueSize is larger than the live ceiling. NATS's
// MaxValueSize maps to the underlying JetStream stream's MaxMsgSize field.
// Without this, raising STORAGE_USERS_KVFS_CHILDREN_MAX_VALUE_SIZE in a
// helm upgrade has no effect because the bucket already exists and the
// Create path is skipped.
//
// Idempotent - no-op when the live value is already ≥ desired.
func ensureMaxValueSize(js streamUpdater, kv kvStatusProvider, desired int32) error {
	if desired <= 0 {
		return nil
	}
	status, err := kv.Status()
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to get bucket status")
	}
	streamName := fmt.Sprintf("KV_%s", status.Bucket())
	info, err := js.StreamInfo(streamName)
	if err != nil {
		return errors.Wrapf(err, "kvfs: failed to get stream info for %s", streamName)
	}
	if info.Config.MaxMsgSize >= desired {
		return nil
	}
	cfg := info.Config
	cfg.MaxMsgSize = desired
	if _, err := js.UpdateStream(&cfg); err != nil {
		return errors.Wrapf(err, "kvfs: failed to update MaxMsgSize from %d to %d for %s", info.Config.MaxMsgSize, desired, streamName)
	}
	return nil
}

// ensureChildrenValueSize applies the configured children value-size cap to
// an already-existing bucket, downgrading a rejection to a structured
// warning: NATS refuses MaxMsgSize > server max_payload, and the only fix
// is at the NATS server level (max_payload in nats.conf). Surfacing the
// rejection matters - silent failure would leave operators thinking the
// env var took effect when it didn't.
func ensureChildrenValueSize(js streamUpdater, kv kvStatusProvider, name string, desired int32, log *zerolog.Logger) {
	if err := ensureMaxValueSize(js, kv, desired); err != nil {
		log.Warn().Err(err).Str("bucket", name).
			Int32("children_max_value_size", desired).
			Str("hint", "NATS server max_payload may be lower than requested; bump it in nats.conf (current default 1 MiB)").
			Msg("kvfs: ensureMaxValueSize failed")
	}
}

// ensureBucketReplicas applies the configured replica count to an existing
// bucket; a failure is warned and counted per bucket (the driver still
// starts, so the counter is the only durable sign of a bucket left below
// nats_replicas), a success logs nothing.
func ensureBucketReplicas(js streamUpdater, kv kvStatusProvider, name string, desired int, log *zerolog.Logger) {
	if err := ensureReplicas(js, kv, desired); err != nil {
		log.Warn().Err(err).Str("bucket", name).Int("nats_replicas", desired).Msg("kvfs: ensureReplicas failed")
		EnsureReplicasFailures.WithLabelValues(name).Inc()
	}
}

// ensureReplicas upgrades an existing KV bucket's replica count if it is
// below the desired value. This handles the R=1 → R=3 upgrade path for
// buckets that were created before replication was configured.
func ensureReplicas(js streamUpdater, kv kvStatusProvider, desired int) error {
	if desired <= 1 {
		return nil
	}

	status, err := kv.Status()
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to get bucket status")
	}

	current := status.Config().Replicas
	if current >= desired {
		return nil
	}

	streamName := fmt.Sprintf("KV_%s", status.Bucket())
	info, err := js.StreamInfo(streamName)
	if err != nil {
		return errors.Wrapf(err, "kvfs: failed to get stream info for %s", streamName)
	}

	cfg := info.Config
	cfg.Replicas = desired
	if _, err := js.UpdateStream(&cfg); err != nil {
		return errors.Wrapf(err, "kvfs: failed to update replicas from %d to %d for %s", current, desired, streamName)
	}

	return nil
}

// --- Generic KV helpers ---

// --- Node operations ---

// nodeKey builds the KV key for a node: "{spaceID}.{nodeID}".
func nodeKey(spaceID, nodeID string) string {
	return spaceID + "." + nodeID
}

// GetNode retrieves a node by space and node ID.
// Returns the node, its current KV revision, and any error.
func (s *KVStore) GetNode(spaceID, nodeID string) (*NodeEntry, uint64, error) {
	start := time.Now()
	entry, err := s.nodes.Get(nodeKey(spaceID, nodeID))
	KVOperationDuration.WithLabelValues("nodes", "get").Observe(time.Since(start).Seconds())
	var value []byte
	var revision uint64
	switch {
	case err == nil:
		value, revision = entry.Value(), entry.Revision()
	case err == nats.ErrKeyNotFound:
		// A replica's view can trail a just-acknowledged PutNode; confirm the
		// miss once with the leader before answering not-found.
		data, rev, ok, aerr := s.getLastAuthoritative(s.nodes, nodeKey(spaceID, nodeID))
		if aerr != nil {
			return nil, 0, aerr
		}
		countAuthoritativeOutcome(s.nodes.Bucket(), ok)
		if !ok {
			return nil, 0, ErrNodeNotFound
		}
		value, revision = data, rev
	default:
		return nil, 0, errors.Wrap(err, "kvfs: failed to get node")
	}

	var node NodeEntry
	if err := msgpack.Unmarshal(value, &node); err != nil {
		return nil, 0, errors.Wrap(err, "kvfs: failed to unmarshal node")
	}

	return &node, revision, nil
}

// PutNode creates or updates a node using CAS (Compare-And-Swap).
// If expectedRev is 0, the node must not exist (create).
// If expectedRev > 0, the node must be at that revision (update).
func (s *KVStore) PutNode(n *NodeEntry, expectedRev uint64) error {
	data, err := msgpack.Marshal(n)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal node")
	}

	key := nodeKey(n.SpaceID, n.ID)
	op := "create"
	if expectedRev > 0 {
		op = "update"
	}
	start := time.Now()
	if expectedRev == 0 {
		_, err = s.nodes.Create(key, data)
	} else {
		_, err = s.nodes.Update(key, data, expectedRev)
	}
	KVOperationDuration.WithLabelValues("nodes", op).Observe(time.Since(start).Seconds())

	if err != nil {
		if err == nats.ErrKeyExists || isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("nodes").Inc()
			return ErrCASConflict
		}
		return errors.Wrap(err, "kvfs: failed to put node")
	}
	return nil
}

// DeleteNode removes a node from the KV store.
func (s *KVStore) DeleteNode(spaceID, nodeID string) error {
	start := time.Now()
	err := s.nodes.Delete(nodeKey(spaceID, nodeID))
	KVOperationDuration.WithLabelValues("nodes", "delete").Observe(time.Since(start).Seconds())
	if err != nil && err != nats.ErrKeyNotFound {
		return errors.Wrap(err, "kvfs: failed to delete node")
	}
	return nil
}

// DeleteNodeAt deletes a node at the revision read; a changed or gone record is ErrCASConflict.
func (s *KVStore) DeleteNodeAt(spaceID, nodeID string, expectedRev uint64) error {
	start := time.Now()
	err := s.nodes.Delete(nodeKey(spaceID, nodeID), nats.LastRevision(expectedRev))
	KVOperationDuration.WithLabelValues("nodes", "delete").Observe(time.Since(start).Seconds())
	if err != nil {
		if isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("nodes").Inc()
			return ErrCASConflict
		}
		return errors.Wrap(err, "kvfs: failed to delete node at revision")
	}
	return nil
}

// ListNodesBySpace lists all nodes belonging to a space.
func (s *KVStore) ListNodesBySpace(spaceID string) ([]*NodeEntry, error) {
	return listByPrefix[NodeEntry](s.nodes, s.nodes.Bucket(), spaceID+".", s.listingProofFor(s.nodes, spaceID+"."))
}

const kvBatchConcurrency = 50

// GetNodes retrieves multiple nodes concurrently with bounded parallelism.
// Returns a map of nodeID → *NodeEntry. Missing nodes are silently omitted.
func (s *KVStore) GetNodes(spaceID string, nodeIDs []string) (map[string]*NodeEntry, error) {
	if len(nodeIDs) == 0 {
		return nil, nil
	}

	type nodeResult struct {
		id   string
		node *NodeEntry
	}

	results := make(chan nodeResult, len(nodeIDs))
	sem := make(chan struct{}, kvBatchConcurrency)
	var wg sync.WaitGroup

	for _, id := range nodeIDs {
		wg.Add(1)
		sem <- struct{}{}
		go func(nodeID string) {
			defer wg.Done()
			defer func() { <-sem }()

			node, _, err := s.GetNode(spaceID, nodeID)
			if err != nil {
				return
			}
			results <- nodeResult{id: nodeID, node: node}
		}(id)
	}

	wg.Wait()
	close(results)

	nodes := make(map[string]*NodeEntry, len(nodeIDs))
	for r := range results {
		nodes[r.id] = r.node
	}
	return nodes, nil
}

// --- Children operations ---

// childrenKey builds the KV key for a parent's children list.
func childrenKey(spaceID, parentID string) string {
	return spaceID + "." + parentID
}

// ChildMap is a mapping from child name to child node ID.
type ChildMap map[string]string

// GetChildren retrieves the children of a parent node.
// Returns name→nodeID map, KV revision, and any error.
func (s *KVStore) GetChildren(spaceID, parentID string) (ChildMap, uint64, error) {
	start := time.Now()
	entry, err := s.children.Get(childrenKey(spaceID, parentID))
	KVOperationDuration.WithLabelValues("children", "get").Observe(time.Since(start).Seconds())
	if err != nil {
		if err == nats.ErrKeyNotFound {
			return ChildMap{}, 0, nil // empty directory, no entry yet
		}
		return nil, 0, errors.Wrap(err, "kvfs: failed to get children")
	}

	var children ChildMap
	if err := msgpack.Unmarshal(entry.Value(), &children); err != nil {
		return nil, 0, errors.Wrap(err, "kvfs: failed to unmarshal children")
	}

	return children, entry.Revision(), nil
}

// PutChildren updates the children list for a parent using CAS.
// If expectedRev is 0, the entry must not exist (create). A create conflict
// surfaces as ErrCASConflict for the caller's CAS loop to re-read and
// adjudicate - never a server-side merge, which could silently replace a
// child the caller's (possibly lagging) view never saw.
func (s *KVStore) PutChildren(spaceID, parentID string, children ChildMap, expectedRev uint64) error {
	data, err := msgpack.Marshal(children)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal children")
	}
	ChildrenValueBytes.Observe(float64(len(data)))

	key := childrenKey(spaceID, parentID)
	start := time.Now()
	if expectedRev == 0 {
		_, err = s.children.Create(key, data)
		KVOperationDuration.WithLabelValues("children", "create").Observe(time.Since(start).Seconds())
	} else {
		_, err = s.children.Update(key, data, expectedRev)
		KVOperationDuration.WithLabelValues("children", "update").Observe(time.Since(start).Seconds())
	}

	if err != nil {
		if errors.Is(err, nats.ErrKeyExists) || isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("children").Inc()
			return ErrCASConflict
		}
		return errors.Wrap(err, "kvfs: failed to put children")
	}
	return nil
}

// isWrongLastSequence checks if the error is a NATS "wrong last sequence" CAS failure.
// NATS appends the expected sequence number (e.g. "nats: wrong last sequence: 7547")
// so we use a prefix check rather than exact match.
func isWrongLastSequence(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "nats: wrong last sequence")
}

// DeleteChildren removes the children list for a parent node.
func (s *KVStore) DeleteChildren(spaceID, parentID string) error {
	start := time.Now()
	err := s.children.Delete(childrenKey(spaceID, parentID))
	KVOperationDuration.WithLabelValues("children", "delete").Observe(time.Since(start).Seconds())
	if err != nil && err != nats.ErrKeyNotFound {
		return errors.Wrap(err, "kvfs: failed to delete children")
	}
	return nil
}

// --- Space operations ---

// GetSpace retrieves a space entry.
func (s *KVStore) GetSpace(spaceID string) (*SpaceEntry, uint64, error) {
	start := time.Now()
	entry, err := s.spaces.Get(spaceID)
	KVOperationDuration.WithLabelValues("spaces", "get").Observe(time.Since(start).Seconds())
	if err != nil {
		if err == nats.ErrKeyNotFound {
			return nil, 0, ErrSpaceNotFound
		}
		return nil, 0, errors.Wrap(err, "kvfs: failed to get space")
	}

	var space SpaceEntry
	if err := msgpack.Unmarshal(entry.Value(), &space); err != nil {
		return nil, 0, errors.Wrap(err, "kvfs: failed to unmarshal space")
	}

	return &space, entry.Revision(), nil
}

// PutSpace creates or updates a space entry.
func (s *KVStore) PutSpace(space *SpaceEntry, expectedRev uint64) error {
	data, err := msgpack.Marshal(space)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal space")
	}

	op := "create"
	if expectedRev > 0 {
		op = "update"
	}
	start := time.Now()
	if expectedRev == 0 {
		_, err = s.spaces.Create(space.ID, data)
	} else {
		_, err = s.spaces.Update(space.ID, data, expectedRev)
	}
	KVOperationDuration.WithLabelValues("spaces", op).Observe(time.Since(start).Seconds())

	if err != nil {
		if err == nats.ErrKeyExists || isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("spaces").Inc()
			return ErrCASConflict
		}
		return errors.Wrap(err, "kvfs: failed to put space")
	}
	return nil
}

// DeleteSpace removes a space entry.
func (s *KVStore) DeleteSpace(spaceID string) error {
	start := time.Now()
	err := s.spaces.Delete(spaceID)
	KVOperationDuration.WithLabelValues("spaces", "delete").Observe(time.Since(start).Seconds())
	if err != nil && err != nats.ErrKeyNotFound {
		return errors.Wrap(err, "kvfs: failed to delete space")
	}
	return nil
}

// ListSpaces iterates all spaces and returns those matching the filter.
func (s *KVStore) ListSpaces(filter func(*SpaceEntry) bool) ([]*SpaceEntry, error) {
	all, err := listAll[SpaceEntry](s.spaces, s.spaces.Bucket(), s.listingProofFor(s.spaces, ""))
	if err != nil {
		return nil, err
	}
	if filter == nil {
		return all, nil
	}
	var result []*SpaceEntry
	for _, space := range all {
		if filter(space) {
			result = append(result, space)
		}
	}
	return result, nil
}

// --- Trash operations ---

// trashKey builds the KV key for a trash entry.
func trashKey(spaceID, key string) string {
	return spaceID + "." + key
}

// PutTrash stores a trash entry.
func (s *KVStore) PutTrash(t *TrashEntry) error {
	data, err := msgpack.Marshal(t)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal trash entry")
	}
	start := time.Now()
	_, err = s.trash.Put(trashKey(t.SpaceID, t.Key), data)
	KVOperationDuration.WithLabelValues("trash", "put").Observe(time.Since(start).Seconds())
	return errors.Wrap(err, "kvfs: failed to put trash entry")
}

// CreateTrash stores a trash entry only while no entry exists under its key. A claimed entry is
// re-armed with it, so an entry a newer delete wrote under the same key is never overwritten;
// that case is ErrCASConflict, as every create conflict of this store.
func (s *KVStore) CreateTrash(t *TrashEntry) error {
	data, err := msgpack.Marshal(t)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal trash entry")
	}
	start := time.Now()
	_, err = s.trash.Create(trashKey(t.SpaceID, t.Key), data)
	KVOperationDuration.WithLabelValues("trash", "create").Observe(time.Since(start).Seconds())
	if err != nil {
		if errors.Is(err, nats.ErrKeyExists) || isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("trash").Inc()
			return ErrCASConflict
		}
		return errors.Wrap(err, "kvfs: failed to create trash entry")
	}
	return nil
}

// GetTrash retrieves a trash entry and the KV revision it was read at.
func (s *KVStore) GetTrash(spaceID, key string) (*TrashEntry, uint64, error) {
	start := time.Now()
	entry, err := s.trash.Get(trashKey(spaceID, key))
	KVOperationDuration.WithLabelValues("trash", "get").Observe(time.Since(start).Seconds())
	if err != nil {
		if err == nats.ErrKeyNotFound {
			return nil, 0, ErrNotFound
		}
		return nil, 0, errors.Wrap(err, "kvfs: failed to get trash entry")
	}
	var t TrashEntry
	if err := msgpack.Unmarshal(entry.Value(), &t); err != nil {
		return nil, 0, errors.Wrap(err, "kvfs: failed to unmarshal trash entry")
	}
	return &t, entry.Revision(), nil
}

// DeleteTrash removes a trash entry. expectedRev 0 deletes unconditionally;
// otherwise the delete lands only while the entry is still at that revision
// and a lost race returns ErrCASConflict. A missing key never fails: the KV
// delete is a tombstone write, so a conditioned delete of a gone entry is a
// conflict too.
func (s *KVStore) DeleteTrash(spaceID, key string, expectedRev uint64) error {
	var opts []nats.DeleteOpt
	if expectedRev > 0 {
		opts = append(opts, nats.LastRevision(expectedRev))
	}
	start := time.Now()
	err := s.trash.Delete(trashKey(spaceID, key), opts...)
	KVOperationDuration.WithLabelValues("trash", "delete").Observe(time.Since(start).Seconds())
	if err != nil {
		if isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("trash").Inc()
			return ErrCASConflict
		}
		return errors.Wrap(err, "kvfs: failed to delete trash entry")
	}
	return nil
}

// ClaimTrash removes a trash entry at the exact revision just read, in one
// attempt: this claim and a restore's revision-conditioned DeleteTrash cannot
// both win. Gone returns ErrNotFound, raced returns ErrCASConflict; the
// caller destroys content only on a nil return.
func (s *KVStore) ClaimTrash(spaceID, key string) (*TrashEntry, error) {
	start := time.Now()
	entry, err := s.trash.Get(trashKey(spaceID, key))
	if err != nil {
		KVOperationDuration.WithLabelValues("trash", "claim").Observe(time.Since(start).Seconds())
		if err == nats.ErrKeyNotFound {
			return nil, ErrNotFound
		}
		return nil, errors.Wrap(err, "kvfs: failed to read trash entry for claim")
	}
	var t TrashEntry
	if uerr := msgpack.Unmarshal(entry.Value(), &t); uerr != nil {
		KVOperationDuration.WithLabelValues("trash", "claim").Observe(time.Since(start).Seconds())
		return nil, errors.Wrap(uerr, "kvfs: failed to unmarshal trash entry for claim")
	}
	err = s.trash.Delete(trashKey(spaceID, key), nats.LastRevision(entry.Revision()))
	KVOperationDuration.WithLabelValues("trash", "claim").Observe(time.Since(start).Seconds())
	if err != nil {
		if isWrongLastSequence(err) {
			CASConflicts.WithLabelValues("trash").Inc()
			return nil, ErrCASConflict
		}
		return nil, errors.Wrap(err, "kvfs: failed to claim trash entry")
	}
	return &t, nil
}

// ListTrash lists all trash entries for a space.
func (s *KVStore) ListTrash(spaceID string) ([]*TrashEntry, error) {
	return listByPrefix[TrashEntry](s.trash, s.trash.Bucket(), spaceID+".", s.listingProofFor(s.trash, spaceID+"."))
}

// --- Version operations ---

// versionKey builds the KV key for a version entry.
func versionKey(spaceID, nodeID, versionKey string) string {
	return spaceID + "." + nodeID + "." + versionKey
}

// PutVersion stores a version entry.
func (s *KVStore) PutVersion(v *VersionEntry) error {
	data, err := msgpack.Marshal(v)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal version")
	}
	start := time.Now()
	_, err = s.versions.Put(versionKey(v.SpaceID, v.NodeID, v.Key), data)
	KVOperationDuration.WithLabelValues("versions", "put").Observe(time.Since(start).Seconds())
	return errors.Wrap(err, "kvfs: failed to put version")
}

// PutVersionBounded is PutVersion with a per-call deadline: the KeyValue put API carries none and
// inherits the shared MaxWait, which a hung versions leader would spend whole. The publish goes to
// the key's KV subject, so the entry is the one PutVersion writes.
func (s *KVStore) PutVersionBounded(ctx context.Context, v *VersionEntry) error {
	data, err := msgpack.Marshal(v)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal version")
	}
	subject := "$KV." + s.versions.Bucket() + "." + versionKey(v.SpaceID, v.NodeID, v.Key)
	start := time.Now()
	_, err = s.js.PublishMsg(&nats.Msg{Subject: subject, Data: data}, nats.Context(ctx))
	KVOperationDuration.WithLabelValues("versions", "put").Observe(time.Since(start).Seconds())
	return errors.Wrap(err, "kvfs: failed to put version")
}

// ListVersions lists all versions for a node.
func (s *KVStore) ListVersions(spaceID, nodeID string) ([]*VersionEntry, error) {
	return listByPrefix[VersionEntry](s.versions, s.versions.Bucket(), spaceID+"."+nodeID+".", s.listingProofFor(s.versions, spaceID+"."+nodeID+"."))
}

// GetVersion retrieves a specific version for a node.
func (s *KVStore) GetVersion(spaceID, nodeID, key string) (*VersionEntry, error) {
	start := time.Now()
	entry, err := s.versions.Get(versionKey(spaceID, nodeID, key))
	KVOperationDuration.WithLabelValues("versions", "get").Observe(time.Since(start).Seconds())
	if err != nil {
		if err == nats.ErrKeyNotFound {
			return nil, ErrNotFound
		}
		return nil, errors.Wrap(err, "kvfs: failed to get version")
	}
	var v VersionEntry
	if err := msgpack.Unmarshal(entry.Value(), &v); err != nil {
		return nil, errors.Wrap(err, "kvfs: failed to unmarshal version")
	}
	return &v, nil
}

// DeleteVersion removes a version entry.
func (s *KVStore) DeleteVersion(spaceID, nodeID, key string) error {
	start := time.Now()
	err := s.versions.Delete(versionKey(spaceID, nodeID, key))
	KVOperationDuration.WithLabelValues("versions", "delete").Observe(time.Since(start).Seconds())
	if err != nil && err != nats.ErrKeyNotFound {
		return errors.Wrap(err, "kvfs: failed to delete version")
	}
	return nil
}

// ListVersionsBySpace lists all versions belonging to a space.
func (s *KVStore) ListVersionsBySpace(spaceID string) ([]*VersionEntry, error) {
	return listByPrefix[VersionEntry](s.versions, s.versions.Bucket(), spaceID+".", s.listingProofFor(s.versions, spaceID+"."))
}

// --- Upload operations ---

// PutUpload stores an upload session.
func (s *KVStore) PutUpload(u *UploadSession) error {
	data, err := msgpack.Marshal(u)
	if err != nil {
		return errors.Wrap(err, "kvfs: failed to marshal upload session")
	}
	start := time.Now()
	_, err = s.uploads.Put(u.ID, data)
	KVOperationDuration.WithLabelValues("uploads", "put").Observe(time.Since(start).Seconds())
	return errors.Wrap(err, "kvfs: failed to put upload session")
}

// GetUpload retrieves an upload session.
func (s *KVStore) GetUpload(uploadID string) (*UploadSession, error) {
	start := time.Now()
	entry, err := s.uploads.Get(uploadID)
	KVOperationDuration.WithLabelValues("uploads", "get").Observe(time.Since(start).Seconds())
	var value []byte
	switch {
	case err == nil:
		value = entry.Value()
	case err == nats.ErrKeyNotFound:
		// A replica's view can trail a just-acknowledged PutUpload; a false
		// not-found here surfaces to the client as a 404 on the running
		// upload. Confirm the miss once with the leader.
		data, _, ok, aerr := s.getLastAuthoritative(s.uploads, uploadID)
		if aerr != nil {
			return nil, aerr
		}
		countAuthoritativeOutcome(s.uploads.Bucket(), ok)
		if !ok {
			return nil, ErrNotFound
		}
		value = data
	default:
		return nil, errors.Wrap(err, "kvfs: failed to get upload session")
	}
	var u UploadSession
	if err := msgpack.Unmarshal(value, &u); err != nil {
		return nil, errors.Wrap(err, "kvfs: failed to unmarshal upload session")
	}
	return &u, nil
}

// DeleteUpload removes an upload session.
func (s *KVStore) DeleteUpload(uploadID string) error {
	start := time.Now()
	err := s.uploads.Delete(uploadID)
	KVOperationDuration.WithLabelValues("uploads", "delete").Observe(time.Since(start).Seconds())
	if err != nil && err != nats.ErrKeyNotFound {
		return errors.Wrap(err, "kvfs: failed to delete upload")
	}
	return nil
}

// ListUploadsBySpace returns the upload sessions of a space and the number
// of bucket entries it could not decode. Upload keys are bare session ids,
// so attribution needs every entry decoded; an entry that does not decode
// is counted and skipped rather than failing the listing, so one foreign
// corrupt session cannot block every space teardown and ghost reap. The
// corrupt reaper and the ghost-prefix sweep cover such entries.
func (s *KVStore) ListUploadsBySpace(spaceID string) ([]*UploadSession, int, error) {
	entries, err := s.ListAllUploadEntries()
	if err != nil {
		return nil, 0, err
	}
	var result []*UploadSession
	undecodable := 0
	for _, e := range entries {
		if e.Session == nil {
			undecodable++
			continue
		}
		if e.Session.SpaceID == spaceID {
			result = append(result, e.Session)
		}
	}
	if undecodable > 0 {
		UploadsUndecodableSkipped.WithLabelValues(s.uploads.Bucket()).Add(float64(undecodable))
	}
	return result, undecodable, nil
}

// --- Bulk listing operations (used by GC) ---

// UploadEntry is one live uploads-bucket entry as stored, with the
// server-side creation timestamp of its current revision. Session is nil
// when the stored bytes do not unmarshal - such entries are invisible to
// typed listings but still occupy the bucket, so GC needs to see them.
type UploadEntry struct {
	Key     string
	Created time.Time
	Session *UploadSession
}

// ListAllUploadEntries walks the uploads bucket once and returns every
// live entry with raw metadata. Used by GC so its reap policy can see
// entry age and corruption, both of which the typed listings hide.
func (s *KVStore) ListAllUploadEntries() ([]*UploadEntry, error) {
	watcher, err := s.uploads.WatchAll()
	if err != nil {
		if err == nats.ErrNoKeysFound {
			return nil, nil
		}
		return nil, errors.Wrap(err, "kvfs: failed to watch all uploads")
	}
	defer watcher.Stop()

	bucket := s.uploads.Bucket()
	var result []*UploadEntry
	index := make(map[string]int)
	err = consumeListing(watcher, bucket, s.listingProofFor(s.uploads, ""), func(entry nats.KeyValueEntry) error {
		key := entry.Key()
		if op := entry.Operation(); op == nats.KeyValueDelete || op == nats.KeyValuePurge {
			if i, ok := index[key]; ok {
				result[i] = nil
			}
			return nil
		}
		// Unmarshal tolerance is this listing's contract: a corrupt session
		// surfaces as Session == nil for the age-gated reap.
		e := &UploadEntry{Key: key, Created: entry.Created()}
		var u UploadSession
		if uerr := msgpack.Unmarshal(entry.Value(), &u); uerr == nil {
			e.Session = &u
		}
		if i, ok := index[key]; ok {
			result[i] = e
			return nil
		}
		index[key] = len(result)
		result = append(result, e)
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := result[:0]
	for _, e := range result {
		if e != nil {
			out = append(out, e)
		}
	}
	return out, nil
}

// PurgeDeletedUploads compacts accumulated delete markers (tombstones) in
// the uploads bucket. Every DeleteUpload leaves a marker that WatchAll-based
// listings must still stream and discard; sessions are by far the
// highest-churn bucket, so markers come to dominate its listing cost.
// Markers younger than the client default threshold keep their newest
// revision, which is safe for concurrent watchers.
func (s *KVStore) PurgeDeletedUploads() error {
	start := time.Now()
	err := s.uploads.PurgeDeletes()
	KVOperationDuration.WithLabelValues("uploads", "purge_deletes").Observe(time.Since(start).Seconds())
	return errors.Wrap(err, "kvfs: failed to purge upload tombstones")
}

// --- Error types ---

var (
	// ErrNodeNotFound indicates the requested node does not exist in the KV store.
	ErrNodeNotFound = fmt.Errorf("kvfs: node not found")
	// ErrSpaceNotFound indicates the requested space does not exist.
	ErrSpaceNotFound = fmt.Errorf("kvfs: space not found")
	// ErrNotFound is a generic not-found error.
	ErrNotFound = fmt.Errorf("kvfs: not found")
	// ErrCASConflict indicates a Compare-And-Swap conflict (concurrent modification).
	ErrCASConflict = fmt.Errorf("kvfs: CAS conflict - concurrent modification detected")
)
