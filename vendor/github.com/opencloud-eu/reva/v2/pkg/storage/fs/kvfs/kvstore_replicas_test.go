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

// The replica-upgrade wrapper NewKVStore runs per existing bucket: a failure
// is warned and counted, a success is silent.

package kvfs

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
)

func TestEnsureBucketReplicas_FailureWarnsAndCounts(t *testing.T) {
	kv := &mockKVStatusProvider{statusErr: errors.New("status refused")}
	js := &mockStreamUpdater{}
	var buf bytes.Buffer
	log := zerolog.New(&buf)
	labels := map[string]string{"bucket": "t-rep-fail"}

	before := getCounterValue(t, "kvfs_kv_ensure_replicas_failures_total", labels)
	ensureBucketReplicas(js, kv, "t-rep-fail", 3, &log)

	if d := getCounterValue(t, "kvfs_kv_ensure_replicas_failures_total", labels) - before; d != 1 {
		t.Fatalf("ensure_replicas_failures{bucket=t-rep-fail} delta = %v, want 1", d)
	}
	out := buf.String()
	for _, want := range []string{`"level":"warn"`, `"bucket":"t-rep-fail"`, `"nats_replicas":3`, "ensureReplicas failed", "status refused"} {
		if !strings.Contains(out, want) {
			t.Fatalf("warning %q lacks %q", out, want)
		}
	}
}

func TestEnsureBucketReplicas_SuccessLogsNothing(t *testing.T) {
	kv := &mockKVStatusProvider{statusResult: &mockKVStatus{bucket: "t-rep-ok", replicas: 1}}
	js := &mockStreamUpdater{streamInfo: &nats.StreamInfo{Config: nats.StreamConfig{Name: "KV_t-rep-ok", Replicas: 1}}}
	var buf bytes.Buffer
	log := zerolog.New(&buf)
	labels := map[string]string{"bucket": "t-rep-ok"}

	before := getCounterValue(t, "kvfs_kv_ensure_replicas_failures_total", labels)
	ensureBucketReplicas(js, kv, "t-rep-ok", 3, &log)

	if !js.updateCalled || js.updateStreamCfg.Replicas != 3 {
		t.Fatalf("the upgrade did not run: updateCalled=%v cfg=%+v", js.updateCalled, js.updateStreamCfg)
	}
	if buf.Len() != 0 {
		t.Fatalf("a successful upgrade logged %q, want nothing", buf.String())
	}
	if d := getCounterValue(t, "kvfs_kv_ensure_replicas_failures_total", labels) - before; d != 0 {
		t.Fatalf("ensure_replicas_failures{bucket=t-rep-ok} delta = %v, want 0", d)
	}
}
