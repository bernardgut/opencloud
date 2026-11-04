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

// Three-node embedded NATS cluster rig for replica-lag tests: a seed
// topology (n1 and n2 route to n0), R3 buckets, a background write load and
// a placement probe telling whether a listing's ordered consumer ran on the
// stream leader or a follower, read through the public JetStream API only.

import (
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/vmihailenco/msgpack/v5"
)

type embeddedNATSCluster struct {
	servers []*server.Server
}

// clientURL returns node i's client URL (modulo the node count).
func (c *embeddedNATSCluster) clientURL(i int) string {
	return c.servers[i%len(c.servers)].ClientURL()
}

func (c *embeddedNATSCluster) shutdown() {
	for i := len(c.servers) - 1; i >= 0; i-- {
		c.servers[i].Shutdown()
	}
}

// startEmbeddedNATSCluster starts three JetStream nodes and waits for the
// meta layer to answer. n0 listens on a pre-picked free route port with a
// route to itself (a clustered JetStream node needs a configured route);
// n1 and n2 take random route ports and route to n0. A node that fails to
// come up (its port taken between pick and bind) restarts the whole
// cluster, three attempts.
func startEmbeddedNATSCluster(t *testing.T, name string) *embeddedNATSCluster {
	t.Helper()
	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		c, err := tryStartCluster(t, name)
		if err == nil {
			t.Cleanup(c.shutdown)
			return c
		}
		lastErr = err
		t.Logf("cluster %s start attempt %d: %v", name, attempt, err)
	}
	t.Fatalf("cluster %s did not start: %v", name, lastErr)
	return nil
}

func tryStartCluster(t *testing.T, name string) (*embeddedNATSCluster, error) {
	c := &embeddedNATSCluster{}
	seedPort, err := freePort()
	if err != nil {
		return nil, err
	}
	routes := server.RoutesFromStr(fmt.Sprintf("nats-route://127.0.0.1:%d", seedPort))
	for i := 0; i < 3; i++ {
		port := -1
		if i == 0 {
			port = seedPort
		}
		s, err := startClusterNode(t, name, i, port, routes)
		if err != nil {
			c.shutdown()
			return nil, err
		}
		c.servers = append(c.servers, s)
	}
	if err := waitJetStreamReady(c); err != nil {
		c.shutdown()
		return nil, err
	}
	return c, nil
}

// freePort picks a port the kernel reports free right now.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func startClusterNode(t *testing.T, cluster string, i, routePort int, routes []*url.URL) (*server.Server, error) {
	o := &server.Options{
		ServerName: fmt.Sprintf("n%d", i),
		Host:       "127.0.0.1",
		Port:       -1,
		NoSigs:     true,
		JetStream:  true,
		StoreDir:   t.TempDir(),
		MaxPayload: 8 << 20,
		Cluster:    server.ClusterOpts{Name: cluster, Host: "127.0.0.1", Port: routePort},
		Routes:     routes,
	}
	s, err := server.NewServer(o)
	if err != nil {
		return nil, fmt.Errorf("node %d: %w", i, err)
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		s.Shutdown()
		return nil, fmt.Errorf("node %d not ready for connections", i)
	}
	return s, nil
}

// waitJetStreamReady polls the account info until the meta layer answers.
func waitJetStreamReady(c *embeddedNATSCluster) error {
	nc, err := nats.Connect(c.clientURL(0))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		return err
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, err = js.AccountInfo(nats.MaxWait(2 * time.Second)); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("jetstream meta layer not ready: %w", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// clusterKVStore opens a KVStore with R3 buckets on the cluster plus a
// JetStream context on n0 for stream and consumer inspection. Bucket
// creation is retried while the meta layer settles.
func clusterKVStore(t *testing.T, c *embeddedNATSCluster, prefix string) (*KVStore, nats.JetStreamContext) {
	t.Helper()
	nc, err := nats.Connect(c.clientURL(0))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := nc.JetStream(nats.MaxWait(30 * time.Second))
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	var s *KVStore
	deadline := time.Now().Add(60 * time.Second)
	for {
		s, err = NewKVStore(&Options{NATSNodes: []string{c.clientURL(0)}, BucketPrefix: prefix, NATSReplicas: 3}, nil)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("NewKVStore on the cluster: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Cleanup(s.Close)
	return s, js
}

// waitReplicasCurrent blocks until both followers of each stream report
// current with zero lag, so a test starts from a converged cluster.
func waitReplicasCurrent(t *testing.T, js nats.JetStreamContext, streams ...string) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for _, name := range streams {
		for {
			si, err := js.StreamInfo(name)
			ok := err == nil && si.Cluster != nil && len(si.Cluster.Replicas) == 2
			if ok {
				for _, r := range si.Cluster.Replicas {
					if !r.Current || r.Lag != 0 {
						ok = false
					}
				}
			}
			if ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("stream %s replicas not current (err=%v)", name, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// clusterWriteLoad runs background writers until stop is called: bigWorkers
// publish 1 MiB messages to a separate R3 stream (route and disk pressure),
// kvWorkers rewrite small keys in kvBucket (the raft group of the keys under
// test). stop returns the published message counts.
func clusterWriteLoad(t *testing.T, c *embeddedNATSCluster, js nats.JetStreamContext, bigWorkers, kvWorkers int, kvBucket string) (stop func() (bigMsgs, kvMsgs int64)) {
	t.Helper()
	done := make(chan struct{})
	var wg sync.WaitGroup
	var big, kv atomic.Int64
	const loadStream = "KVFS-TEST-LOAD"
	if bigWorkers > 0 {
		if _, err := js.StreamInfo(loadStream); err != nil {
			if _, err := js.AddStream(&nats.StreamConfig{Name: loadStream, Subjects: []string{"kvfsload.>"},
				Storage: nats.FileStorage, Replicas: 3, MaxBytes: 64 << 20, Discard: nats.DiscardOld}); err != nil {
				t.Fatalf("load stream: %v", err)
			}
		}
	}
	connect := func(i int) (*nats.Conn, nats.JetStreamContext) {
		nc, err := nats.Connect(c.clientURL(i))
		if err != nil {
			t.Fatalf("load connect: %v", err)
		}
		ljs, err := nc.JetStream(nats.MaxWait(30 * time.Second))
		if err != nil {
			t.Fatalf("load jetstream: %v", err)
		}
		return nc, ljs
	}
	for w := 0; w < bigWorkers; w++ {
		nc, ljs := connect(w + 1)
		subject := fmt.Sprintf("kvfsload.%d", w)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer nc.Close()
			buf := make([]byte, 1<<20)
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, err := ljs.Publish(subject, buf); err == nil {
					big.Add(1)
				}
			}
		}()
	}
	for w := 0; w < kvWorkers; w++ {
		nc, ljs := connect(w + 2)
		bucket, err := ljs.KeyValue(kvBucket)
		if err != nil {
			t.Fatalf("load bucket: %v", err)
		}
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			defer nc.Close()
			val := make([]byte, 600)
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				if _, err := bucket.Put(fmt.Sprintf("load%d.n%04d", w, i%2000), val); err == nil {
					kv.Add(1)
				}
			}
		}(w)
	}
	return func() (int64, int64) {
		close(done)
		wg.Wait()
		return big.Load(), kv.Load()
	}
}

// consumerPlacement reports where the ordered consumer watching prefix in
// bucket runs relative to the stream leader: "leader", "follower", or
// "unknown" when no such consumer or no cluster information is found after
// a few attempts. STREAM.INFO and CONSUMER.LIST only; called after the
// listing returned and before its watcher stops, so the probe cannot
// perturb it. Several consumers match while nats.go replaces a reset
// ordered consumer; the newest is the live watcher's.
func consumerPlacement(js nats.JetStreamContext, bucket, prefix string) string {
	stream := "KV_" + bucket
	filter := "$KV." + bucket + "." + prefix + ">"
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			time.Sleep(20 * time.Millisecond)
		}
		si, err := js.StreamInfo(stream)
		if err != nil || si.Cluster == nil || si.Cluster.Leader == "" {
			continue
		}
		var newest *nats.ConsumerInfo
		for ci := range js.ConsumersInfo(stream) {
			if ci.Cluster == nil || ci.Cluster.Leader == "" || !consumerFilters(ci, filter) {
				continue
			}
			if newest == nil || ci.Created.After(newest.Created) {
				newest = ci
			}
		}
		if newest == nil {
			continue
		}
		if newest.Cluster.Leader == si.Cluster.Leader {
			return "leader"
		}
		return "follower"
	}
	return "unknown"
}

func consumerFilters(ci *nats.ConsumerInfo, filter string) bool {
	if ci.Config.FilterSubject == filter {
		return true
	}
	return len(ci.Config.FilterSubjects) == 1 && ci.Config.FilterSubjects[0] == filter
}

// placementKV records, for every watcher it hands out, the placement of the
// watcher's ordered consumer; the probe runs in Stop, after the listing
// returned.
type placementKV struct {
	nats.KeyValue
	js     nats.JetStreamContext
	mu     sync.Mutex
	places []string
}

type placementWatcher struct {
	nats.KeyWatcher
	kv     *placementKV
	prefix string
}

func (w *placementWatcher) Stop() error {
	place := consumerPlacement(w.kv.js, w.kv.Bucket(), w.prefix)
	w.kv.mu.Lock()
	w.kv.places = append(w.kv.places, place)
	w.kv.mu.Unlock()
	return w.KeyWatcher.Stop()
}

func (kv *placementKV) Watch(keys string, opts ...nats.WatchOpt) (nats.KeyWatcher, error) {
	w, err := kv.KeyValue.Watch(keys, opts...)
	if err != nil {
		return nil, err
	}
	return &placementWatcher{KeyWatcher: w, kv: kv, prefix: strings.TrimSuffix(keys, ">")}, nil
}

func (kv *placementKV) WatchAll(opts ...nats.WatchOpt) (nats.KeyWatcher, error) {
	w, err := kv.KeyValue.WatchAll(opts...)
	if err != nil {
		return nil, err
	}
	return &placementWatcher{KeyWatcher: w, kv: kv}, nil
}

// take returns the placements recorded since the last call and forgets
// them, so memory stays bounded across thousands of trials.
func (kv *placementKV) take() []string {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	p := kv.places
	kv.places = nil
	return p
}

// firstPlacement is the placement of a trial's first listing on a bucket
// (a sweep may list the bucket again on a rebuild); no listing is unknown.
func firstPlacement(places []string) string {
	if len(places) == 0 {
		return "unknown"
	}
	return places[0]
}

// placementTally counts listings by where their consumer ran.
type placementTally struct{ leader, follower, unknown int }

func (p *placementTally) add(place string) {
	switch place {
	case "leader":
		p.leader++
	case "follower":
		p.follower++
	default:
		p.unknown++
	}
}

// putNodeRaw writes a file node straight into the bucket (no CAS) and
// returns the acknowledged revision.
func putNodeRaw(t *testing.T, kv nats.KeyValue, space, id, blob string) uint64 {
	t.Helper()
	rev, err := putNodeRawErr(kv, space, id, blob)
	if err != nil {
		t.Fatalf("put %s/%s: %v", space, id, err)
	}
	return rev
}

func putNodeRawErr(kv nats.KeyValue, space, id, blob string) (uint64, error) {
	e := &NodeEntry{ID: id, SpaceID: space, ParentID: space, Name: id, Type: NodeTypeFile, BlobID: blob}
	raw, err := msgpack.Marshal(e)
	if err != nil {
		return 0, err
	}
	return kv.Put(nodeKey(space, id), raw)
}

// seedNodeSpaces writes perSpace seed nodes into each of count spaces from
// eight writers over disjoint ranges; the first failure ends the test once
// every writer returned.
func seedNodeSpaces(t *testing.T, kv nats.KeyValue, count, perSpace int, space func(int) string) {
	t.Helper()
	const writers = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < count; i += writers {
				for j := 0; j < perSpace; j++ {
					if _, err := putNodeRawErr(kv, space(i), fmt.Sprintf("seed%02d", j), fmt.Sprintf("b%05d-%02d", i, j)); err != nil {
						mu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("seed %s: %w", space(i), err)
						}
						mu.Unlock()
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		t.Fatal(firstErr)
	}
}

func hasNodeID(nodes []*NodeEntry, id string) bool {
	for _, n := range nodes {
		if n.ID == id {
			return true
		}
	}
	return false
}
