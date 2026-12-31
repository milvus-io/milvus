package loadmgr

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func migrationFixture(t *testing.T) (kv.MetaKv, LoadConfigStoreDependencies) {
	t.Helper()
	paramtable.Init()
	client, _ := kvfactory.GetEtcdAndPath()
	base := etcdkv.NewEtcdKV(client, "migration-"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, base.RemoveWithPrefix(context.Background(), "")) })
	var version uint64
	var replicaID int64 = 1000
	return base, LoadConfigStoreDependencies{
		Catalog:         queryview.NewCollectionLoadInfoCatalog(base),
		AllocateVersion: func(context.Context) (uint64, error) { version++; return version, nil },
		LegacyMigration: &LegacyMigrationDependencies{
			Store: queryview.NewLegacyLoadInfoStore(base),
			GetCollection: func(int64) *LegacyCollectionMeta {
				return &LegacyCollectionMeta{
					DatabaseID: 42,
					Partitions: []int64{30, 20, 10},
					Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
						{FieldID: 1},
						{FieldID: 101, TypeParams: []*commonpb.KeyValuePair{{Key: common.FieldSkipLoadKey, Value: "true"}}},
						{FieldID: 100},
					}},
				}
			},
			AllocateReplicaID:    func() (int64, error) { replicaID++; return replicaID, nil },
			DefaultResourceGroup: common.DefaultResourceGroupName,
		},
	}
}

func TestLegacyMigrationRecoveryAndRelease(t *testing.T) {
	ctx := t.Context()
	base, deps := migrationFixture(t)
	legacy := querycoord.NewCatalog(base)
	info := &querypb.CollectionLoadInfo{
		CollectionID: 1, DbID: 99, ReplicaNumber: 3, UserSpecifiedReplicaMode: true,
		LoadType: querypb.LoadType_LoadCollection, Status: querypb.LoadStatus_Loading,
		FieldIndexID: map[int64]int64{100: 999},
	}
	// A partial ReleasePartitions in 3.0 still wrote LoadCollection.
	require.NoError(t, legacy.SaveCollection(ctx, info,
		&querypb.PartitionLoadInfo{CollectionID: 1, PartitionID: 10, Status: querypb.LoadStatus_Loading},
		&querypb.PartitionLoadInfo{CollectionID: 1, PartitionID: 20},
		&querypb.PartitionLoadInfo{CollectionID: 1, PartitionID: 40}))
	low := &querypb.Replica{CollectionID: 1, ID: 7, ResourceGroup: "rg"}
	low.ProtoReflect().SetUnknown([]byte{0x48, 1})
	require.NoError(t, legacy.SaveReplica(ctx, low, &querypb.Replica{CollectionID: 1, ID: 9}))
	for _, id := range []int64{7, 8} {
		value, err := proto.Marshal(&milvuspb.ReplicaInfo{CollectionID: 1, ReplicaID: id})
		require.NoError(t, err)
		require.NoError(t, base.Save(ctx, fmt.Sprintf("queryCoord-ReplicaMeta/%d", id), string(value)))
	}
	deps.Indexes = func(int64, ...int64) []*indexpb.IndexInfo {
		return []*indexpb.IndexInfo{
			{FieldID: 100, IndexID: 12},
			{FieldID: 100, IndexID: 11},
			{FieldID: 100, IndexID: 11},
			{FieldID: 100, IndexID: 13, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}}},
		}
	}
	store, err := RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	cfg := store.GetConfig(1)
	require.NotNil(t, cfg)
	require.EqualValues(t, 42, cfg.DbID)
	require.True(t, cfg.UserSpecifiedReplicaMode)
	require.False(t, cfg.AutoLoad)
	require.Equal(t, []int64{10, 20}, cfg.PartitionIDs)
	require.Equal(t, []*ReplicaAssignment{
		{ReplicaID: 7, ResourceGroup: "rg", Priority: commonpb.LoadPriority_LOW},
		{ReplicaID: 8, ResourceGroup: common.DefaultResourceGroupName},
		{ReplicaID: 9, ResourceGroup: common.DefaultResourceGroupName},
	}, cfg.Replicas)
	fields := []*viewpb.LoadFieldConfig{{FieldId: 100, IndexIds: []int64{11, 12}}, {FieldId: 101}}
	requireFieldConfigsEqual(t, fields, cfg.RequiredFields)
	requireFieldConfigsEqual(t, fields[:1], cfg.LoadFields)
	require.EqualValues(t, 1, store.GetConfigVersion(1))
	response, err := store.GetLoadInfo(ctx, 1, 1)
	require.NoError(t, err)
	require.Len(t, response.IndexInfoList, 2)
	snapshot, err := deps.LegacyMigration.Store.ListLegacyLoadInfo(ctx)
	require.NoError(t, err)
	require.Empty(t, snapshot)

	// Simulate a crash after saving the version but before the last delete.
	require.NoError(t, legacy.SaveCollection(ctx, info))
	deps.AllocateVersion = func(context.Context) (uint64, error) { return 0, context.Canceled }
	store, err = RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	require.True(t, proto.Equal(cfg.toCollectionLoadConfigProto(), store.GetConfig(1).toCollectionLoadConfigProto()))
	store.StopPlanning(1)
	require.NoError(t, store.Remove(ctx, 1))
	store, err = RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	require.False(t, store.Contains(1))
	keys, _, err := base.LoadWithPrefix(ctx, "")
	require.NoError(t, err)
	require.Empty(t, keys)
}

func TestLegacyMigrationPartitionRules(t *testing.T) {
	ctx := t.Context()
	base, deps := migrationFixture(t)
	legacy := querycoord.NewCatalog(base)
	original := deps.LegacyMigration.GetCollection
	deps.LegacyMigration.GetCollection = func(id int64) *LegacyCollectionMeta {
		if id == 6 {
			return nil
		}
		coll := original(id)
		coll.DatabaseID = 0
		return coll
	}
	for _, tc := range []struct {
		id    int64
		load  querypb.LoadType
		count int32
		part  int64
	}{
		{10, querypb.LoadType_UnKnownType, 2, 0},
		{2, querypb.LoadType_LoadCollection, 2, 0},
		{3, querypb.LoadType_LoadPartition, 2, 10},
		{4, querypb.LoadType_LoadPartition, 2, 0},
		{5, querypb.LoadType_LoadCollection, 2, 50},
		{6, querypb.LoadType_LoadCollection, 2, 0},
		{7, querypb.LoadType_LoadCollection, 0, 0},
		{8, querypb.LoadType_UnKnownType, 2, 20},
	} {
		var parts []*querypb.PartitionLoadInfo
		if tc.part != 0 {
			parts = append(parts, &querypb.PartitionLoadInfo{CollectionID: tc.id, PartitionID: tc.part})
		}
		require.NoError(t, legacy.SaveCollection(ctx, &querypb.CollectionLoadInfo{
			CollectionID: tc.id, DbID: 11, ReplicaNumber: tc.count, LoadType: tc.load, LoadFields: []int64{1, 101, 999},
		}, parts...))
	}
	require.NoError(t, legacy.SavePartition(ctx, &querypb.PartitionLoadInfo{CollectionID: 12, PartitionID: 20}))
	require.NoError(t, legacy.SaveReplica(ctx, &querypb.Replica{CollectionID: 13, ID: 123}))
	store, err := RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	require.Len(t, store.Snapshot().ConfigsMap(), 4)
	for i, id := range []int64{2, 3, 8, 10} {
		cfg := store.GetConfig(id)
		require.NotNil(t, cfg)
		require.EqualValues(t, i+1, cfg.Version)
		require.EqualValues(t, 11, cfg.DbID)
		requireFieldConfigsEqual(t, []*viewpb.LoadFieldConfig{{FieldId: 101}}, cfg.LoadFields)
		require.Len(t, cfg.Replicas, 2)
		for j, r := range cfg.Replicas {
			require.EqualValues(t, 1001+2*i+j, r.ReplicaID)
			require.Equal(t, common.DefaultResourceGroupName, r.ResourceGroup)
			require.Equal(t, commonpb.LoadPriority_HIGH, r.Priority)
		}
	}
	require.Equal(t, []int64{10, 20, 30}, store.GetConfig(2).PartitionIDs)
	require.Equal(t, []int64{10}, store.GetConfig(3).PartitionIDs)
	require.Equal(t, []int64{20}, store.GetConfig(8).PartitionIDs)
	require.Equal(t, []int64{10, 20, 30}, store.GetConfig(10).PartitionIDs)
	snapshot, err := deps.LegacyMigration.Store.ListLegacyLoadInfo(ctx)
	require.NoError(t, err)
	require.Empty(t, snapshot)
}

func TestLegacyMigrationErrorsAndCleanStartup(t *testing.T) {
	ctx := t.Context()
	base, deps := migrationFixture(t)
	legacy := querycoord.NewCatalog(base)
	write := mockey.Mock((*kv.ReliableWriteMetaKv).MultiSaveAndRemove).Return(context.Canceled).Build()
	defer write.UnPatch()
	_, err := RecoverLoadConfigStore(ctx, deps)
	require.NoError(t, err)
	require.Zero(t, write.Times())
	require.NoError(t, legacy.SaveReplica(ctx, &querypb.Replica{CollectionID: 1, ID: 2}))
	// A corrupt versioned record must abort before orphan removal.
	require.NoError(t, base.Save(ctx, "coord/load_info/1/1", "\xff"))
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.Error(t, err)
	require.Zero(t, write.Times())
	require.NoError(t, base.Remove(ctx, "coord/load_info/1/1"))
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, legacy.SaveCollection(ctx, &querypb.CollectionLoadInfo{CollectionID: 1, ReplicaNumber: 1}))
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, write.Times())
	require.NoError(t, base.Remove(ctx, "querycoord-replica/1/2"))
	deps.AllocateVersion = func(context.Context) (uint64, error) { return 0, nil }
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	deps.AllocateVersion = func(context.Context) (uint64, error) { return 0, context.Canceled }
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.ErrorIs(t, err, context.Canceled)
	deps.LegacyMigration.AllocateReplicaID = func() (int64, error) { return 0, context.DeadlineExceeded }
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, base.Save(ctx, "querycoord-replica/2/2", "\xff"))
	_, err = RecoverLoadConfigStore(ctx, deps)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	has, err := base.Has(ctx, "querycoord-collection-loadinfo/1")
	require.NoError(t, err)
	require.True(t, has)
}
