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

// The wildcard last-by-subject read behind every listing proof and the GC
// reference-sequence gate, pinned on real servers: one node and a
// three-node cluster.

import (
	"testing"

	"github.com/nats-io/nats.go"
)

// The subset's leader sequence is its own: below the stream's last sequence
// once another prefix wrote later, blind to an adjacent prefix, still the
// tombstone's sequence after a delete, zero for an empty subset.
func TestSubsetLastSeq_WildcardLastBySubj(t *testing.T) {
	t.Run("single-node", func(t *testing.T) {
		js, url := embeddedNATSWithURL(t)
		s, err := NewKVStore(&Options{NATSNodes: []string{url}, BucketPrefix: "sub"}, nil)
		if err != nil {
			t.Fatalf("NewKVStore: %v", err)
		}
		t.Cleanup(s.Close)
		checkSubsetLastSeq(t, s, js)
	})
	t.Run("three-node-cluster", func(t *testing.T) {
		c := startEmbeddedNATSCluster(t, "subset")
		s, js := clusterKVStore(t, c, "sub")
		waitReplicasCurrent(t, js, "KV_"+s.nodes.Bucket())
		checkSubsetLastSeq(t, s, js)
	})
}

func checkSubsetLastSeq(t *testing.T, s *KVStore, js nats.JetStreamContext) {
	t.Helper()
	bucket := s.nodes.Bucket()
	stream := "KV_" + bucket
	subset := func(prefix string) uint64 {
		seq, err := s.subsetLastSeq(s.nodes, prefix)
		if err != nil {
			t.Fatalf("subsetLastSeq(%s): %v", prefix, err)
		}
		return seq
	}
	streamLast := func() uint64 {
		si, err := js.StreamInfo(stream)
		if err != nil {
			t.Fatalf("stream info: %v", err)
		}
		return si.State.LastSeq
	}

	if got := subset("a."); got != 0 {
		t.Fatalf("empty subset last seq = %d, want 0", got)
	}
	a1 := putNodeRaw(t, s.nodes, "a", "n1", "blob-a1")
	ab1 := putNodeRaw(t, s.nodes, "ab", "n1", "blob-ab1")
	b1 := putNodeRaw(t, s.nodes, "b", "n1", "blob-b1")
	if got := subset("a."); got != a1 {
		t.Fatalf("subset a. last seq = %d, want %d (ab. wrote %d, b. wrote %d)", got, a1, ab1, b1)
	}
	if got := subset("ab."); got != ab1 {
		t.Fatalf("subset ab. last seq = %d, want %d", got, ab1)
	}
	if last := streamLast(); last != b1 || a1 >= last {
		t.Fatalf("stream last seq = %d (b. wrote %d); subset a. = %d must sit below it", last, b1, a1)
	}

	if err := s.nodes.Delete(nodeKey("a", "n1")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	raw, err := js.GetLastMsg(stream, "$KV."+bucket+".a.n1")
	if err != nil {
		t.Fatalf("tombstone read: %v", err)
	}
	if op := raw.Header.Get("KV-Operation"); op != "DEL" {
		t.Fatalf("last message of a.n1 carries operation %q, want the DEL tombstone", op)
	}
	b2 := putNodeRaw(t, s.nodes, "b", "n2", "blob-b2")
	if got := subset("a."); got != raw.Sequence {
		t.Fatalf("subset a. last seq after delete = %d, want the tombstone's %d (b. wrote %d after it)", got, raw.Sequence, b2)
	}
	if raw.Sequence <= b1 || b2 <= raw.Sequence {
		t.Fatalf("sequences out of order: b1=%d tombstone=%d b2=%d", b1, raw.Sequence, b2)
	}
	if got := subset("zz."); got != 0 {
		t.Fatalf("untouched subset last seq = %d, want 0", got)
	}
}

// Every reference write of a space moves exactly its own RefSeqs field;
// writes elsewhere (the prefix-adjacent space, children, uploads) move none.
func TestSpaceRefSeqs_RealStore(t *testing.T) {
	s := newTestKVStore(t)
	const sp, other = "spA", "spA0"
	prev, err := s.SpaceRefSeqs(sp)
	if err != nil {
		t.Fatalf("SpaceRefSeqs(empty): %v", err)
	}
	if prev != (RefSeqs{}) {
		t.Fatalf("empty space capture = %+v, want all zero", prev)
	}
	steps := []struct {
		name string
		op   func() error
		want string // the one field that must advance; empty for none
	}{
		{"node create", func() error {
			return s.PutNode(&NodeEntry{ID: "n1", SpaceID: sp, ParentID: "root", Name: "a", Type: NodeTypeFile, BlobID: "b1"}, 0)
		}, "nodes"},
		{"node in-place update", func() error {
			n, rev, err := s.GetNode(sp, "n1")
			if err != nil {
				return err
			}
			n.Name = "renamed"
			return s.PutNode(n, rev)
		}, "nodes"},
		{"node create in the prefix-adjacent space", func() error {
			return s.PutNode(&NodeEntry{ID: "n1", SpaceID: other, ParentID: "root", Name: "a", Type: NodeTypeFile, BlobID: "b1"}, 0)
		}, ""},
		{"children write", func() error { return s.PutChildren(sp, "root", ChildMap{"a": "n1"}, 0) }, ""},
		{"upload session", func() error { return s.PutUpload(&UploadSession{ID: "u1", SpaceID: sp, BlobID: "bu"}) }, ""},
		{"version put", func() error {
			return s.PutVersion(&VersionEntry{Key: "v1", NodeID: "n1", SpaceID: sp, BlobID: "b0"})
		}, "versions"},
		{"version delete", func() error { return s.DeleteVersion(sp, "n1", "v1") }, "versions"},
		{"trash put", func() error {
			return s.PutTrash(&TrashEntry{Key: "t1", NodeID: "n2", SpaceID: sp, Node: NodeEntry{ID: "n2", SpaceID: sp, BlobID: "b2"}})
		}, "trash"},
		{"trash claim (the purge)", func() error { _, err := s.ClaimTrash(sp, "t1"); return err }, "trash"},
		{"unconditional trash delete of the claimed key (a tombstone over a tombstone)", func() error {
			return s.trash.Delete(trashKey(sp, "t1"))
		}, "trash"},
		{"node delete", func() error { return s.DeleteNode(sp, "n1") }, "nodes"},
		{"trash put in the prefix-adjacent space", func() error {
			return s.PutTrash(&TrashEntry{Key: "t9", NodeID: "n9", SpaceID: other, Node: NodeEntry{ID: "n9", SpaceID: other, BlobID: "b9"}})
		}, ""},
	}
	for _, st := range steps {
		if err := st.op(); err != nil {
			t.Fatalf("%s: %v", st.name, err)
		}
		cur, err := s.SpaceRefSeqs(sp)
		if err != nil {
			t.Fatalf("SpaceRefSeqs after %s: %v", st.name, err)
		}
		if got := movedRefSeqs(prev, cur); got != st.want {
			t.Fatalf("%s moved %q, want %q (before %+v, after %+v)", st.name, got, st.want, prev, cur)
		}
		prev = cur
	}
}

// movedRefSeqs names the field that advanced between two captures: empty
// when none did, "several" when more than one, "backwards" when any
// regressed.
func movedRefSeqs(prev, cur RefSeqs) string {
	moved := ""
	for _, f := range []struct {
		name string
		a, b uint64
	}{{"nodes", prev.Nodes, cur.Nodes}, {"versions", prev.Versions, cur.Versions}, {"trash", prev.Trash, cur.Trash}} {
		switch {
		case f.b < f.a:
			return "backwards"
		case f.b > f.a && moved != "":
			return "several"
		case f.b > f.a:
			moved = f.name
		}
	}
	return moved
}
