package revaconfig

import (
	"testing"

	"github.com/opencloud-eu/opencloud/pkg/shared"
	"github.com/opencloud-eu/opencloud/services/storage-users/pkg/config"
	"github.com/opencloud-eu/opencloud/services/storage-users/pkg/config/defaults"
)

// kvfsTestConfig is a default service config with the kvfs GC switched on.
func kvfsTestConfig() *config.Config {
	cfg := defaults.DefaultConfig()
	cfg.Commons = &shared.Commons{GRPCClientTLS: &shared.GRPCClientTLS{}}
	defaults.EnsureDefaults(cfg)
	cfg.Drivers.KVFS.GCEnabled = true
	cfg.Drivers.KVFS.GCRunOnStart = true
	return cfg
}

// The data provider's kvfs instance never runs the GC loop, whatever the
// service config says; the storage provider's instance keeps the setting.
func TestDataProviderDrivers_KVFSWithoutGC(t *testing.T) {
	cfg := kvfsTestConfig()

	data := DataProviderDrivers(cfg)["kvfs"].(map[string]any)
	if data["gc_enabled"] != false || data["gc_run_on_start"] != false {
		t.Fatalf("data provider kvfs: gc_enabled=%v gc_run_on_start=%v, want false and false", data["gc_enabled"], data["gc_run_on_start"])
	}
	sp := StorageProviderDrivers(cfg)["kvfs"].(map[string]any)
	if sp["gc_enabled"] != true || sp["gc_run_on_start"] != true {
		t.Fatalf("storage provider kvfs: gc_enabled=%v gc_run_on_start=%v, want the configured true and true", sp["gc_enabled"], sp["gc_run_on_start"])
	}
}

// WithoutGC rewrites only the two GC switches of the map it is given.
func TestWithoutGC_DisablesLoopAndStartSweep(t *testing.T) {
	cfg := kvfsTestConfig()
	cfg.Drivers.KVFS.GCInterval = "6h"

	got := WithoutGC(KVFS(cfg))
	if got["gc_enabled"] != false || got["gc_run_on_start"] != false {
		t.Fatalf("gc_enabled=%v gc_run_on_start=%v, want false and false", got["gc_enabled"], got["gc_run_on_start"])
	}
	if got["gc_interval"] != "6h" {
		t.Fatalf("gc_interval = %v, want the configured 6h untouched", got["gc_interval"])
	}
}

// The orphan reapers' live switches reach the kvfs map as configured, and
// WithoutGC leaves them alone.
func TestKVFS_OrphanReaperKeysFollowTheConfig(t *testing.T) {
	cfg := kvfsTestConfig()
	cfg.Drivers.KVFS.GCOrphanReaperLive = true
	cfg.Drivers.KVFS.GCOrphanVersionReaperLive = true

	m := KVFS(cfg)
	if m["gc_orphan_reaper_live"] != true || m["gc_orphan_version_reaper_live"] != true {
		t.Fatalf("kvfs map: reaper_live=%v version_reaper_live=%v, want true true", m["gc_orphan_reaper_live"], m["gc_orphan_version_reaper_live"])
	}
	w := WithoutGC(m)
	if w["gc_orphan_reaper_live"] != true || w["gc_orphan_version_reaper_live"] != true {
		t.Fatalf("WithoutGC changed the reaper switches: %v %v", w["gc_orphan_reaper_live"], w["gc_orphan_version_reaper_live"])
	}
}
