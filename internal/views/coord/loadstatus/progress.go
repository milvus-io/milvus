package loadstatus

import (
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// Progress describes loading against one collection's current desired state.
// Config is immutable. A zero total never means that loading is complete.
type Progress struct {
	Config           *loadmgr.LoadConfig
	Total            int64
	Loaded           int64
	NoReplicaInScope bool
	Err              error
}

func (p Progress) Percentage() int64 {
	if p.NoReplicaInScope {
		return -1
	}
	if p.Total == 0 {
		return 0
	}
	return p.Loaded * 100 / p.Total
}

// Ready uses the same completion criterion as the public loading percentage.
func (p Progress) Ready() bool {
	return p.Total > 0 && p.Loaded == p.Total
}

// Get counts the full vchannel-by-replica product, including shards not yet in
// the registry. vchannels must come from collection metadata, not resident views.
func Get(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string) Progress {
	return getAtVersions(store, registry, collectionID, vchannels, nil, qviews.DataVersion{}, "")
}

// GetForQuery counts channels that can enter query planning: either a replica
// serves the channel, or every replica has an explicit failure for this config.
// Failure details and exact read-schema selection remain the planner's job.
func GetForQuery(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string) Progress {
	cfg, version := store.GetConfigWithVersion(collectionID)
	if cfg == nil || len(cfg.Replicas) == 0 {
		return Progress{Config: cfg}
	}
	shards := make([]qviews.ShardID, 0, len(vchannels)*len(cfg.Replicas))
	for _, channel := range vchannels {
		for _, replica := range cfg.Replicas {
			shards = append(shards, qviews.ShardID{ReplicaID: replica.ReplicaID, VChannel: channel})
		}
	}
	stats := registry.SnapshotForShards(shards).StatsMap()
	progress := Progress{Config: cfg, Total: int64(len(vchannels))}
	for _, channel := range vchannels {
		up, failures := false, 0
		for _, replica := range cfg.Replicas {
			stat := stats[qviews.ShardID{ReplicaID: replica.ReplicaID, VChannel: channel}]
			if stat == nil {
				continue
			}
			if stat.UpVersion != nil && stat.UpLoadInfoVersion == version {
				up = true
				break
			}
			if failure := stat.PreparationFailure; failure != nil && version != 0 && failure.LoadInfoVersion == version {
				failures++
			}
		}
		if up || failures == len(cfg.Replicas) {
			progress.Loaded++
		}
	}
	current, currentVersion := store.GetConfigWithVersion(collectionID)
	if currentVersion != version {
		return Progress{Config: current}
	}
	progress.Config = current
	return progress
}

// GetAtSchemaVersion additionally fences completion on the Up views' schema.
// A different schema is never substituted for the requested generation.
func GetAtSchemaVersion(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string, schemaVersion int32) Progress {
	return getAtVersions(store, registry, collectionID, vchannels, &schemaVersion, qviews.DataVersion{}, "")
}

// GetAtVersions also requires each serving Up view to cover the published data.
// A newer DataVersion satisfies a fence captured before subsequent mutations.
func GetAtVersions(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string, schemaVersion int32, dataVersion qviews.DataVersion) Progress {
	return getAtVersions(store, registry, collectionID, vchannels, &schemaVersion, dataVersion, "")
}

func getAtVersions(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string, schemaVersion *int32, dataVersion qviews.DataVersion, resourceGroup string) Progress {
	cfg, version := store.GetConfigWithVersion(collectionID)
	if cfg == nil {
		return Progress{}
	}
	shards := make([]qviews.ShardID, 0, len(vchannels)*len(cfg.Replicas))
	for _, replica := range cfg.Replicas {
		if resourceGroup != "" && replica.ResourceGroup != resourceGroup {
			continue
		}
		for _, channel := range vchannels {
			shards = append(shards, qviews.ShardID{ReplicaID: replica.ReplicaID, VChannel: channel})
		}
	}
	stats := registry.SnapshotForShards(shards).StatsMap()
	progress := Progress{Config: cfg, Total: int64(len(shards)), NoReplicaInScope: resourceGroup != "" && len(shards) == 0 && len(vchannels) > 0}
	for _, shard := range shards {
		if stat := stats[shard]; stat != nil && stat.UpVersion != nil && stat.UpLoadInfoVersion == version && (schemaVersion == nil || stat.UpSchemaVersion == *schemaVersion) && stat.UpVersion.DataVersion.GTE(dataVersion) {
			progress.Loaded++
			continue
		}
		if stat := stats[shard]; stat != nil && schemaVersion != nil {
			if up, ok := stat.UpBySchema[*schemaVersion]; ok && up.LoadInfoVersion == version && up.Version.DataVersion.GTE(dataVersion) {
				progress.Loaded++
				continue
			}
		}
		if stat := stats[shard]; stat != nil && progress.Err == nil {
			failure := stat.PreparationFailure
			if failure != nil && failure.LoadInfoVersion == version && (schemaVersion == nil || failure.SchemaVersion == *schemaVersion) && failure.Version.DataVersion.GTE(dataVersion) {
				progress.Err = failure.Err
			}
		}
	}
	// Requirements identities survive recovery and are never reused after
	// release/reload. A source-only AutoLoad update replaces the config pointer
	// at the same version without invalidating an already serving View.
	current, currentVersion := store.GetConfigWithVersion(collectionID)
	if currentVersion != version {
		return Progress{Config: current}
	}
	progress.Config = current
	return progress
}

// GetInResourceGroup uses the same version fence and expected shard set as Get,
// restricted to the configured replicas in the requested group.
func GetInResourceGroup(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string, resourceGroup string) Progress {
	return getAtVersions(store, registry, collectionID, vchannels, nil, qviews.DataVersion{}, resourceGroup)
}

// GetAtVersionsInResourceGroup scopes refresh completion to the same replicas
// as the resource-group loading progress.
func GetAtVersionsInResourceGroup(store *loadmgr.LoadConfigStore, registry *coordview.ShardViewRegistry, collectionID int64, vchannels []string, schemaVersion int32, dataVersion qviews.DataVersion, resourceGroup string) Progress {
	return getAtVersions(store, registry, collectionID, vchannels, &schemaVersion, dataVersion, resourceGroup)
}
