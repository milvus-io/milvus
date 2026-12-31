package loadmgr

import (
	"context"
	"maps"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type LegacyCollectionMeta struct {
	DatabaseID int64
	Schema     *schemapb.CollectionSchema
	Partitions []int64
}

type LegacyMigrationDependencies struct {
	Store *queryview.LegacyLoadInfoStore
	// GetCollection returns nil unless the collection is Created.
	GetCollection        func(int64) *LegacyCollectionMeta
	AllocateReplicaID    func() (int64, error)
	DefaultResourceGroup string
}

// Recovery runs before planners and DDL callbacks can observe the store.
func (s *LoadConfigStore) migrateLegacyLoadInfo(ctx context.Context, deps *LegacyMigrationDependencies) error {
	snapshot, err := deps.Store.ListLegacyLoadInfo(ctx)
	if err != nil || snapshot.IsEmpty() {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(snapshot)) {
		legacy := snapshot[id]
		// A previous chunked commit may have saved the version but left
		// some legacy keys behind. Never allocate another version for it.
		var cfg *LoadConfig
		if s.configs[id] == nil && legacy.Collection != nil {
			cfg, err = deps.buildLoadConfig(ctx, legacy)
			if err != nil {
				return err
			}
		}
		if cfg == nil {
			if err := deps.Store.RemoveLegacyKeys(ctx, legacy.Keys); err != nil {
				return err
			}
			continue
		}
		cfg, err = s.normalize(ctx, cfg)
		if err != nil {
			return err
		}
		cfg.Version, err = s.allocateVersion(ctx)
		if err != nil {
			return err
		}
		if cfg.Version == 0 {
			return merr.WrapErrServiceInternalMsg("zero load version for collection %d", id)
		}
		if err := deps.Store.MigrateCollection(ctx, cfg.toCollectionLoadConfigProto(), legacy.Keys); err != nil {
			return err
		}
		s.history[id] = map[uint64]*LoadConfig{cfg.Version: cfg}
		s.configs[id], s.versions[id] = cfg, cfg.Version
	}
	return nil
}

func (d *LegacyMigrationDependencies) buildLoadConfig(ctx context.Context, legacy *queryview.LegacyLoadInfo) (*LoadConfig, error) {
	info := legacy.Collection
	coll := d.GetCollection(info.CollectionID)
	if coll == nil {
		return nil, nil
	}
	if info.ReplicaNumber <= 0 {
		mlog.RatedWarn(ctx, 1, "skipping legacy load with invalid replica count", mlog.FieldCollectionID(info.CollectionID), mlog.Int32("replicaNumber", info.ReplicaNumber))
		return nil, nil
	}
	partitions := legacyPartitions(legacy, coll.Partitions)
	if len(partitions) == 0 {
		mlog.RatedInfo(ctx, 1, "skipping legacy load without live partitions", mlog.FieldCollectionID(info.CollectionID))
		return nil, nil
	}
	cfg := &LoadConfig{
		DbID: coll.DatabaseID, CollectionID: info.CollectionID, PartitionIDs: partitions,
		UserSpecifiedReplicaMode: info.UserSpecifiedReplicaMode,
		RequiredFields:           RequiredFieldsForSchema(coll.Schema),
	}
	if cfg.DbID == 0 {
		cfg.DbID = info.DbID
	}
	for _, id := range PreloadFieldIDsForSchema(coll.Schema, info.LoadFields) {
		cfg.LoadFields = append(cfg.LoadFields, &viewpb.LoadFieldConfig{FieldId: id})
	}
	var err error
	cfg.Replicas, err = d.legacyReplicas(ctx, legacy)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

func legacyPartitions(legacy *queryview.LegacyLoadInfo, live []int64) []int64 {
	// 3.0 also wrote LoadCollection for partial loads and partial releases.
	// Only fall back to LoadType when no partition records survived.
	if len(legacy.PartitionIDs) == 0 {
		if legacy.Collection.LoadType == querypb.LoadType_LoadPartition {
			return nil
		}
		return live
	}
	loaded := make(map[int64]bool, len(legacy.PartitionIDs))
	for _, id := range legacy.PartitionIDs {
		loaded[id] = true
	}
	var ids []int64
	for _, id := range live {
		if loaded[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

func (d *LegacyMigrationDependencies) legacyReplicas(ctx context.Context, legacy *queryview.LegacyLoadInfo) ([]*ReplicaAssignment, error) {
	replicas := make([]*ReplicaAssignment, 0, len(legacy.Replicas))
	seen := make(map[int64]bool, len(legacy.Replicas))
	for _, r := range legacy.Replicas {
		group := r.ResourceGroupName
		if group == "" {
			group = d.DefaultResourceGroup
		}
		replicas = append(replicas, &ReplicaAssignment{ReplicaID: r.ReplicaId, ResourceGroup: group, Priority: r.Priority})
		seen[r.ReplicaId] = true
	}
	for _, id := range legacy.ReplicaIDsV1 {
		if !seen[id] {
			replicas = append(replicas, &ReplicaAssignment{ReplicaID: id, ResourceGroup: d.DefaultResourceGroup, Priority: commonpb.LoadPriority_HIGH})
		}
	}
	if len(replicas) == 0 {
		mlog.RatedWarn(ctx, 1, "allocating missing legacy replicas", mlog.FieldCollectionID(legacy.Collection.CollectionID))
		for range legacy.Collection.ReplicaNumber {
			id, err := d.AllocateReplicaID()
			if err != nil {
				return nil, err
			}
			replicas = append(replicas, &ReplicaAssignment{ReplicaID: id, ResourceGroup: d.DefaultResourceGroup, Priority: commonpb.LoadPriority_HIGH})
		}
	}
	return replicas, nil
}
