package revaconfig

import (
	"github.com/opencloud-eu/opencloud/services/storage-users/pkg/config"
)

// StorageProviderDrivers are the drivers for the storage provider
func StorageProviderDrivers(cfg *config.Config) map[string]any {
	return map[string]any{
		"eos":          EOS(cfg),
		"eoshome":      EOSHome(cfg),
		"eosgrpc":      EOSGRPC(cfg),
		"local":        Local(cfg),
		"localhome":    LocalHome(cfg),
		"owncloudsql":  OwnCloudSQL(cfg),
		"decomposed":   DecomposedNoEvents(cfg),
		"decomposeds3": DecomposedS3NoEvents(cfg),
		"posix":        Posix(cfg, cfg.Drivers.Posix.ScanFS, cfg.Drivers.Posix.WatchFS),
		"kvfs":         KVFS(cfg),

		"ocis": Decomposed(cfg),           // deprecated: use decomposed
		"s3ng": DecomposedS3NoEvents(cfg), // deprecated: use decomposeds3

	}
}

// DataProviderDrivers are the drivers for the data provider
func DataProviderDrivers(cfg *config.Config) map[string]any {
	return map[string]any{
		"eos":          EOS(cfg),
		"eoshome":      EOSHome(cfg),
		"eosgrpc":      EOSGRPC(cfg),
		"local":        Local(cfg),
		"localhome":    LocalHome(cfg),
		"owncloudsql":  OwnCloudSQL(cfg),
		"decomposed":   Decomposed(cfg),
		"decomposeds3": DecomposedS3(cfg),
		"posix":        Posix(cfg, false, false),
		"kvfs":         WithoutGC(KVFS(cfg)),

		"ocis": Decomposed(cfg),           // deprecated: use decomposed
		"s3ng": DecomposedS3NoEvents(cfg), // deprecated: use decomposeds3
	}
}

// WithoutGC returns the kvfs driver config with its GC loop disabled. The
// process builds the driver twice (storage provider and data provider); only
// the storage provider's instance sweeps, and a one-shot CLI never does.
func WithoutGC(kvfs map[string]any) map[string]any {
	kvfs["gc_enabled"] = false
	kvfs["gc_run_on_start"] = false
	return kvfs
}
