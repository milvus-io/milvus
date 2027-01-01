package loadmgr

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func sampleAlterLoadConfigHeader() *messagespb.AlterLoadConfigMessageHeader {
	return &messagespb.AlterLoadConfigMessageHeader{
		DbId:                     1,
		CollectionId:             100,
		PartitionIds:             []int64{10},
		LoadFields:               []*messagespb.LoadFieldConfig{{FieldId: 200, IndexId: 300}},
		UserSpecifiedReplicaMode: true,
		Replicas: []*messagespb.LoadReplicaConfig{
			{ReplicaId: 1000, ResourceGroupName: "rg1", Priority: commonpb.LoadPriority_HIGH},
			{ReplicaId: 1001, ResourceGroupName: "rg1", Priority: commonpb.LoadPriority_HIGH},
		},
	}
}

func sampleAlterLoadConfigResult() message.BroadcastResultAlterLoadConfigMessageV2 {
	controlChannel := funcutil.GetControlChannel("test")
	broadcastMsg := message.NewAlterLoadConfigMessageBuilderV2().
		WithHeader(sampleAlterLoadConfigHeader()).
		WithBody(&messagespb.AlterLoadConfigMessageBody{}).
		WithBroadcast([]string{controlChannel}).
		MustBuildBroadcast()
	return message.BroadcastResultAlterLoadConfigMessageV2{
		Message: message.MustAsBroadcastAlterLoadConfigMessageV2(broadcastMsg),
		Results: map[string]*message.AppendResult{controlChannel: {}},
	}
}

func TestCollectionLoadManager_UpdateLoadConfig(t *testing.T) {
	store, _ := newTestStore(t)
	var notified []int64
	manager := NewCollectionLoadManager(store, func(id int64) { notified = append(notified, id) }, nil)
	require.NoError(t, manager.UpdateLoadConfig(context.Background(), sampleAlterLoadConfigResult()))
	cfg := store.GetConfig(100)
	require.Len(t, cfg.Replicas, 2)
	assert.Equal(t, int64(1000), cfg.Replicas[0].ReplicaID)
	assert.Equal(t, []int64{100}, notified)
}

func saveClusterLevelLoadConfig(t *testing.T, replicaNumber, resourceGroups string) {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryCoordCfg.ClusterLevelLoadReplicaNumber.Key:  replicaNumber,
		params.QueryCoordCfg.ClusterLevelLoadResourceGroups.Key: resourceGroups,
	} {
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { params.Reset(key) })
	}
}

func TestApplyLoadConfigUseLocalReplicaConfig(t *testing.T) {
	primaryReplicas := sampleAlterLoadConfigHeader().GetReplicas()
	mirroredReplicas := []*messagespb.LoadReplicaConfig{
		{ReplicaId: 1000, ResourceGroupName: common.DefaultResourceGroupName},
		{ReplicaId: 1001, ResourceGroupName: common.DefaultResourceGroupName},
	}
	for _, tc := range []struct {
		name           string
		storedReplicas []*messagespb.LoadReplicaConfig
		headerReplicas []*messagespb.LoadReplicaConfig
		replicaNumber  string
		resourceGroups string
		allocateErr    error
		want           []*ReplicaAssignment
		wantErr        error
	}{
		{
			name: "unset config", headerReplicas: primaryReplicas,
			want: []*ReplicaAssignment{{ReplicaID: 1, ResourceGroup: common.DefaultResourceGroupName}},
		},
		{
			name: "unset config and no header replicas",
			want: []*ReplicaAssignment{{ReplicaID: 1, ResourceGroup: common.DefaultResourceGroupName}},
		},
		{
			name: "negative count", headerReplicas: primaryReplicas, replicaNumber: "-1",
			want: []*ReplicaAssignment{{ReplicaID: 1, ResourceGroup: common.DefaultResourceGroupName}},
		},
		{
			name: "one group", headerReplicas: primaryReplicas, replicaNumber: "3", resourceGroups: "a",
			want: []*ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "a"}, {ReplicaID: 2, ResourceGroup: "a"}, {ReplicaID: 3, ResourceGroup: "a"}},
		},
		{
			name: "group per replica", headerReplicas: primaryReplicas, replicaNumber: "3", resourceGroups: "b,a,b",
			want: []*ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "a"}, {ReplicaID: 2, ResourceGroup: "b"}, {ReplicaID: 3, ResourceGroup: "b"}},
		},
		{
			name: "missing group is kept as desired placement", headerReplicas: primaryReplicas, replicaNumber: "2", resourceGroups: "a,missing",
			want: []*ReplicaAssignment{{ReplicaID: 1, ResourceGroup: "a"}, {ReplicaID: 2, ResourceGroup: "missing"}},
		},
		{
			name: "stored primary placement", storedReplicas: mirroredReplicas, headerReplicas: mirroredReplicas,
			want: []*ReplicaAssignment{{ReplicaID: 1000, ResourceGroup: common.DefaultResourceGroupName}},
		},
		{
			name: "group count mismatch", headerReplicas: primaryReplicas, replicaNumber: "3", resourceGroups: "a,b",
			wantErr: merr.ErrParameterInvalid,
		},
		{
			name: "allocation failure", headerReplicas: primaryReplicas, allocateErr: merr.ErrServiceUnavailable,
			wantErr: merr.ErrServiceUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saveClusterLevelLoadConfig(t, tc.replicaNumber, tc.resourceGroups)
			var lastID int64
			for _, p := range []*mockey.Mocker{
				mockey.Mock((*testReplicaConfigResources).ContainResourceGroup).To(func(_ *testReplicaConfigResources, _ context.Context, group string) bool { return group != "missing" }).Build(),
				mockey.Mock((*testReplicaConfigResources).AllocateReplicaID).To(func(*testReplicaConfigResources, context.Context) (int64, error) {
					lastID++
					return lastID, tc.allocateErr
				}).Build(),
			} {
				t.Cleanup(func() { p.UnPatch() })
			}
			store, _ := newTestStore(t)
			manager := NewCollectionLoadManager(store, nil, &testReplicaConfigResources{})
			header := sampleAlterLoadConfigHeader()
			if tc.storedReplicas != nil {
				header.Replicas = tc.storedReplicas
				require.NoError(t, manager.ApplyLoadConfig(t.Context(), header))
			}
			header.Replicas = tc.headerReplicas
			header.UseLocalReplicaConfig = true

			if tc.wantErr != nil {
				require.NoError(t, store.Put(t.Context(), sampleConfig()))
				before := store.Get(100)
				require.ErrorIs(t, manager.ApplyLoadConfig(t.Context(), header), tc.wantErr)
				require.Equal(t, before, store.Get(100))
				return
			}

			before := store.GetConfigVersion(100)
			require.NoError(t, manager.ApplyLoadConfig(t.Context(), header))
			require.Greater(t, store.GetConfigVersion(100), before)
			first := store.Get(100)
			require.Equal(t, tc.want, first.Config.Replicas)
			require.Equal(t, []int64{10}, first.Config.PartitionIDs)
			require.True(t, first.Config.UserSpecifiedReplicaMode)
			require.Equal(t, header.LoadFields[0].FieldId, first.Config.LoadFields[0].FieldId)

			allocated := lastID
			require.NoError(t, manager.ApplyLoadConfig(t.Context(), header))
			require.Equal(t, first, store.Get(100), "replay must not publish a new version")
			require.Equal(t, allocated, lastID, "replay must not allocate new IDs")

			header.PartitionIds = []int64{10, 20}
			header.UserSpecifiedReplicaMode = false
			require.NoError(t, manager.ApplyLoadConfig(t.Context(), header))
			require.Equal(t, []int64{10, 20}, store.GetConfig(100).PartitionIDs)
			require.False(t, store.GetConfig(100).UserSpecifiedReplicaMode)
			require.Equal(t, tc.want, store.GetConfig(100).Replicas, "a later load keeps the local replicas")
		})
	}
}

func TestApplyLoadConfigKeepsMessageReplicas(t *testing.T) {
	saveClusterLevelLoadConfig(t, "1", "a")
	store, _ := newTestStore(t)
	manager := NewCollectionLoadManager(store, nil, nil)
	require.NoError(t, manager.ApplyLoadConfig(t.Context(), sampleAlterLoadConfigHeader()))
	cfg := store.GetConfig(100)
	require.Equal(t, []*ReplicaAssignment{
		{ReplicaID: 1000, ResourceGroup: "rg1", Priority: commonpb.LoadPriority_HIGH},
		{ReplicaID: 1001, ResourceGroup: "rg1", Priority: commonpb.LoadPriority_HIGH},
	}, cfg.Replicas)
	require.True(t, cfg.UserSpecifiedReplicaMode)
}

func TestCollectionLoadManager_ReleaseCollectionRetainsLoadInfoForCleanup(t *testing.T) {
	store, _ := newTestStore(t)
	manager := NewCollectionLoadManager(store, nil, nil)
	require.NoError(t, manager.UpdateLoadConfig(context.Background(), sampleAlterLoadConfigResult()))
	version := store.GetConfigVersion(100)
	require.NoError(t, manager.ReleaseCollection(context.Background(), &messagespb.DropLoadConfigMessageHeader{CollectionId: 100}))
	require.False(t, store.Contains(100))
	_, err := store.GetLoadInfo(t.Context(), 100, version)
	require.NoError(t, err, "Release must retain metadata until node cleanup")
}

func TestAddPartitionKeepsHistoryAndDoesNotReload(t *testing.T) {
	store, _ := newTestStore(t)
	manager := NewCollectionLoadManager(store, nil, nil)
	require.NoError(t, manager.AddPartition(t.Context(), 100, 20))
	require.False(t, store.Contains(100))
	require.NoError(t, manager.ApplyLoadConfig(t.Context(), sampleAlterLoadConfigHeader()))
	first := store.GetConfigVersion(100)
	require.NoError(t, manager.AddPartition(t.Context(), 100, 20))
	second := store.GetConfigVersion(100)
	require.Greater(t, second, first)
	require.Equal(t, []int64{10, 20}, store.GetConfig(100).PartitionIDs)
	require.NoError(t, manager.AddPartition(t.Context(), 100, 20))
	require.Equal(t, second, store.GetConfigVersion(100))
	old, err := store.GetLoadInfo(t.Context(), 100, first)
	require.NoError(t, err)
	require.Equal(t, []int64{10}, old.PartitionIDs)
}
