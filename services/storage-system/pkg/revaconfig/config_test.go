package revaconfig

import (
	"testing"

	"github.com/opencloud-eu/opencloud/pkg/shared"
	"github.com/opencloud-eu/opencloud/services/storage-system/pkg/config/defaults"
)

// mapAt walks nested map[string]any values by key.
func mapAt(t *testing.T, m map[string]any, path ...string) map[string]any {
	t.Helper()
	for _, key := range path {
		next, ok := m[key].(map[string]any)
		if !ok {
			t.Fatalf("no map at %q (path %v)", key, path)
		}
		m = next
	}
	return m
}

// The HTTP data provider's kvfs instance never runs the GC loop; the gRPC
// storage provider's instance keeps the configured setting.
func TestStorageSystemFromStruct_DataProviderKVFSWithoutGC(t *testing.T) {
	cfg := defaults.DefaultConfig()
	cfg.Commons = &shared.Commons{}
	defaults.EnsureDefaults(cfg)
	cfg.Drivers.KVFS.GCEnabled = true
	cfg.Drivers.KVFS.GCRunOnStart = true

	rcfg := StorageSystemFromStruct(cfg)

	data := mapAt(t, rcfg, "http", "services", "dataprovider", "drivers", "kvfs")
	if data["gc_enabled"] != false || data["gc_run_on_start"] != false {
		t.Fatalf("data provider kvfs: gc_enabled=%v gc_run_on_start=%v, want false and false", data["gc_enabled"], data["gc_run_on_start"])
	}
	sp := mapAt(t, rcfg, "grpc", "services", "storageprovider", "drivers", "kvfs")
	if sp["gc_enabled"] != true || sp["gc_run_on_start"] != true {
		t.Fatalf("storage provider kvfs: gc_enabled=%v gc_run_on_start=%v, want the configured true and true", sp["gc_enabled"], sp["gc_run_on_start"])
	}
}

// The orphan reapers' live switches reach the storage provider's kvfs map.
func TestStorageSystemFromStruct_KVFSOrphanReaperKeys(t *testing.T) {
	cfg := defaults.DefaultConfig()
	cfg.Commons = &shared.Commons{}
	defaults.EnsureDefaults(cfg)
	cfg.Drivers.KVFS.GCOrphanReaperLive = true
	cfg.Drivers.KVFS.GCOrphanVersionReaperLive = true

	sp := mapAt(t, StorageSystemFromStruct(cfg), "grpc", "services", "storageprovider", "drivers", "kvfs")
	if sp["gc_orphan_reaper_live"] != true || sp["gc_orphan_version_reaper_live"] != true {
		t.Fatalf("storage provider kvfs: reaper_live=%v version_reaper_live=%v, want true true", sp["gc_orphan_reaper_live"], sp["gc_orphan_version_reaper_live"])
	}
}
