// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package querycoordv2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/views/coord/balancer"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLoadCallbacksRecordDemandAfterBroadcast(t *testing.T) {
	defer withStreamingQueryNodes(map[string]typeutil.UniqueSet{
		meta.DefaultResourceGroupName: typeutil.NewUniqueSet(10001),
	})()
	enableAutoscalePrecheckForTest(t)
	setAutoscaleCapacityRatiosForTest(t, "0.9", "0.5")
	params := paramtable.Get()
	require.NoError(t, params.Save(params.QueryCoordCfg.AutoscaleEnabled.Key, "false"))
	t.Cleanup(func() { params.Reset(params.QueryCoordCfg.AutoscaleEnabled.Key) })

	for _, loadPartitions := range []bool{false, true} {
		operation := "LoadCollection"
		if loadPartitions {
			operation = "LoadPartitions"
		}
		for _, scenario := range []string{"precheck rejection", "broadcast failure", "success", "tiered success", "metrics failure", "metrics and broadcast failure"} {
			mockey.PatchConvey(operation+"/"+scenario, t, func() {
				tiered := scenario == "tiered success"
				if tiered {
					require.NoError(t, params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "true"))
					defer params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false")
				}
				ctx := context.Background()
				cluster := session.NewMockCluster(t)
				server := newAutoscalePrecheckTestServer(t, cluster)
				server.broker = meta.NewMockBroker(t)
				totalMemory := uint64(8192)
				if scenario == "precheck rejection" {
					totalMemory = 1024
				}
				if scenario == "metrics failure" || scenario == "metrics and broadcast failure" {
					cluster.EXPECT().GetMetrics(mock.Anything, int64(1), mock.Anything).
						Return(nil, errors.New("metrics unavailable")).Once()
				} else if !tiered {
					cluster.EXPECT().GetMetrics(mock.Anything, int64(1), mock.Anything).
						Return(&milvuspb.GetMetricsResponse{Status: merr.Success(), Response: newAutoscalePrecheckMetrics(t, totalMemory, 0, 1)}, nil).Once()
				}
				mockey.Mock((*Server).requiredLoadResourceByRG).Return(map[string]autoscaleResourceUsage{
					meta.DefaultResourceGroupName: {memoryBytes: 1024, diskBytes: 2048},
				}, nil).Build()
				msg := message.NewAlterLoadConfigMessageBuilderV2().
					WithHeader(&messagespb.AlterLoadConfigMessageHeader{CollectionId: autoscalePrecheckTestCollectionID}).
					WithBody(&messagespb.AlterLoadConfigMessageBody{}).
					WithBroadcast([]string{"_ctrl_channel"}).MustBuildBroadcast()
				mockey.Mock(job.GenerateAlterLoadConfigMessage).Return(msg, nil).Build()
				server.qviewsRuntime = &qviewsRuntime{loadConfigStore: &loadmgr.LoadConfigStore{}}
				mockey.Mock((*Server).generateAlterLoadConfigMessageForLoadCollection).Return(msg, nil).Build()
				bapi := mock_broadcaster.NewMockBroadcastAPI(t)
				bapi.EXPECT().Close().Return().Once()
				mockey.Mock((*Server).startBroadcastWithCollectionIDLock).Return(bapi, nil).Build()

				memoryCounter := metrics.QueryCoordLoadDemandMemoryBytes.WithLabelValues(meta.DefaultResourceGroupName, metrics.LoadDemandSourceLoad)
				diskCounter := metrics.QueryCoordLoadDemandDiskBytes.WithLabelValues(meta.DefaultResourceGroupName, metrics.LoadDemandSourceLoad)
				memoryBefore := testutil.ToFloat64(memoryCounter)
				diskBefore := testutil.ToFloat64(diskCounter)
				broadcastErr := errors.New("broadcast failed")
				if scenario != "precheck rejection" {
					bapi.EXPECT().Broadcast(mock.Anything, msg).
						RunAndReturn(func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
							assert.Equal(t, memoryBefore, testutil.ToFloat64(memoryCounter))
							assert.Equal(t, diskBefore, testutil.ToFloat64(diskCounter))
							if scenario == "broadcast failure" || scenario == "metrics and broadcast failure" {
								return nil, broadcastErr
							}
							return &types.BroadcastAppendResult{}, nil
						}).Once()
				}

				var err error
				if loadPartitions {
					err = server.broadcastAlterLoadConfigCollectionV2ForLoadPartitions(ctx, &querypb.LoadPartitionsRequest{
						CollectionID: autoscalePrecheckTestCollectionID, ReplicaNumber: 1,
						PartitionIDs: []int64{autoscalePrecheckTestPartitionID},
					})
				} else {
					err = server.broadcastAlterLoadConfigCollectionV2ForLoadCollection(ctx, false, &querypb.LoadCollectionRequest{
						CollectionID: autoscalePrecheckTestCollectionID, ReplicaNumber: 1,
					})
				}
				switch scenario {
				case "precheck rejection":
					var precheckErr *loadResourcePrecheckError
					require.ErrorAs(t, err, &precheckErr)
					bapi.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
				case "broadcast failure", "metrics and broadcast failure":
					require.ErrorIs(t, err, broadcastErr)
				case "success", "tiered success", "metrics failure":
					require.NoError(t, err)
					memoryBefore += 1024
					diskBefore += 2048
				}
				assert.Equal(t, memoryBefore, testutil.ToFloat64(memoryCounter))
				assert.Equal(t, diskBefore, testutil.ToFloat64(diskCounter))
				if tiered {
					cluster.AssertNotCalled(t, "GetMetrics", mock.Anything, mock.Anything, mock.Anything)
				}
			})
		}
	}
}

func buildAlterLoadConfigBroadcastResult(collectionID int64, vchannels ...string) message.BroadcastResultAlterLoadConfigMessageV2 {
	if len(vchannels) == 0 {
		vchannels = []string{funcutil.GetControlChannel("test")}
	}
	broadcastMsg := message.NewAlterLoadConfigMessageBuilderV2().
		WithHeader(&messagespb.AlterLoadConfigMessageHeader{
			CollectionId: collectionID,
			Replicas: []*messagespb.LoadReplicaConfig{
				{ReplicaId: 1000, ResourceGroupName: "__default_resource_group"},
			},
		}).
		WithBody(&messagespb.AlterLoadConfigMessageBody{}).
		WithBroadcast(vchannels).
		MustBuildBroadcast()

	results := make(map[string]*message.AppendResult, len(vchannels))
	for _, vchannel := range vchannels {
		results[vchannel] = &message.AppendResult{}
	}
	return message.BroadcastResultAlterLoadConfigMessageV2{
		Message: message.MustAsBroadcastAlterLoadConfigMessageV2(broadcastMsg),
		Results: results,
	}
}

func TestAlterLoadConfigV2AckCallbackUpdatesQViewsRuntime(t *testing.T) {
	ctx := context.Background()
	catalog := mocks.NewQueryCoordCatalog(t)
	catalog.EXPECT().GetCollections(mock.Anything).Return(nil, nil).Once()
	catalog.EXPECT().GetPartitions(mock.Anything, mock.Anything).
		Return(map[int64][]*querypb.PartitionLoadInfo{}, nil).Once()
	catalog.EXPECT().GetReplicas(mock.Anything).Return(nil, nil).Once()

	fakeBalancer := &fakeRuntimeBalancer{}
	runtime, err := newQViewsRuntime(ctx, qviewsRuntimeDependencies{
		loadConfigDependencies: loadmgrtest.FromLegacyCatalog(t, catalog),
		queryViewCatalog:       &fakeQueryViewCatalog{},
		viewSyncClient:         &fakeRuntimeViewSyncClient{},
		queryNodeClient:        &fakeRuntimeQueryNodeClient{},
		resourceGroupManager:   &fakeRuntimeResourceGroupManager{},
		dataViewProvider:       newRuntimeDataViewProvider(t),
		balancerFactory: func(*cache.Cache) qviewsBalancer {
			return fakeBalancer
		},
	})
	require.NoError(t, err)

	t.Cleanup(runtime.stop)
	view := metacache.NewMetaStore(nil)
	view.PutCollection(&metacache.CollectionInfo{ID: 100})
	s := &Server{qviewsRuntime: runtime, metaView: view}

	require.NoError(t, s.alterLoadConfigV2AckCallback(ctx, buildAlterLoadConfigBroadcastResult(100)))

	assert.Contains(t, runtime.loadConfigStore.Snapshot().ConfigsMap(), int64(100))
	assert.Equal(t, []balancer.TriggerScope{{DirtyCollections: []int64{100}}}, fakeBalancer.triggers)
}

func TestLegacyLoadStartupAndReplay(t *testing.T) {
	defer qvresource.Init(qvresource.Resource())
	ctx := t.Context()
	client, _ := kvfactory.GetEtcdAndPath()
	base := etcdkv.NewEtcdKV(client, "legacy-startup-"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, base.RemoveWithPrefix(context.Background(), "")) })
	legacy := querycoord.NewCatalog(base)
	view := metacache.NewMetaStore(nil)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100}, {FieldID: 101, TypeParams: []*commonpb.KeyValuePair{{Key: common.FieldSkipLoadKey, Value: "true"}}},
	}}
	view.PutCollection(&metacache.CollectionInfo{ID: 1, DatabaseID: 11, Schema: schema, Partitions: []int64{10, 20, 30}})
	view.PutCollection(&metacache.CollectionInfo{ID: 2, State: etcdpb.CollectionState_CollectionDropping})
	view.PutCollection(&metacache.CollectionInfo{ID: 3, State: etcdpb.CollectionState_CollectionDropped})
	// 3.0 crashed after writing only the first partition of the broadcast.
	require.NoError(t, legacy.SaveCollection(ctx, &querypb.CollectionLoadInfo{
		CollectionID: 1, ReplicaNumber: 1, LoadType: querypb.LoadType_LoadCollection,
	}, &querypb.PartitionLoadInfo{CollectionID: 1, PartitionID: 10}))
	for _, id := range []int64{2, 3, 4} {
		require.NoError(t, legacy.SaveCollection(ctx, &querypb.CollectionLoadInfo{CollectionID: id, ReplicaNumber: 1}))
	}
	require.NoError(t, base.Save(ctx, "queryCoord-Collection-Target/1", "opaque"))
	backend := mockey.Mock((*Server).newEtcdMetaKV).Return(base).Build()
	defer backend.UnPatch()
	channels := mockey.Mock(channel.GetClusterChannels).Return(message.ClusterChannels{}).Build()
	defer channels.UnPatch()
	provider := newRuntimeDataViewProvider(t)
	var version uint64
	var create func(context.Context, qviewsRuntimeDependencies) (*qviewsRuntime, error)
	runtimePatch := mockey.Mock(newQViewsRuntime).Origin(&create).To(func(ctx context.Context, deps qviewsRuntimeDependencies) (*qviewsRuntime, error) {
		deps.dataViewProvider = provider
		deps.viewSyncClient = &fakeRuntimeViewSyncClient{}
		deps.queryNodeClient = &fakeRuntimeQueryNodeClient{}
		deps.balancerFactory = func(*cache.Cache) qviewsBalancer { return &fakeRuntimeBalancer{} }
		deps.loadConfigDependencies.AllocateVersion = func(context.Context) (uint64, error) { version++; return version, nil }
		deps.loadConfigDependencies.Indexes = func(int64, ...int64) []*indexpb.IndexInfo {
			return []*indexpb.IndexInfo{{FieldID: 100, IndexID: 12}, {FieldID: 100, IndexID: 11}}
		}
		return create(ctx, deps)
	}).Build()
	defer runtimePatch.UnPatch()
	newServer := func() *Server {
		server, err := NewQueryCoord(ctx)
		require.NoError(t, err)
		server.SetEtcdClient(client)
		server.SetMetaView(view)
		server.StartMetaPrefetch()
		return server
	}
	// Recovery must not remove any intent if the metadata source is
	// unavailable or any of the four walks is corrupt.
	missing := newServer()
	missing.SetMetaView(nil)
	require.Error(t, missing.initQueryCoord())
	require.NoError(t, missing.Stop())
	require.NoError(t, base.Save(ctx, "querycoord-replica/1/7", "\xff"))
	corrupt := newServer()
	require.ErrorIs(t, corrupt.initQueryCoord(), merr.ErrDataIntegrity)
	require.NoError(t, corrupt.Stop())
	require.Zero(t, version)
	require.NoError(t, base.Remove(ctx, "querycoord-replica/1/7"))

	// Fail after migration but before target cleanup. Restart must only
	// remove the target and reuse the committed version.
	t.Run("interrupted cleanup", func(t *testing.T) {
		interrupted := newServer()
		cleanup := mockey.Mock((*queryview.LegacyLoadInfoStore).RemoveLegacyCollectionTargets).To(func(context.Context) error {
			require.Nil(t, interrupted.metaPrefetch.prefetched("coord/qv/"))
			return context.Canceled
		}).Build()
		defer cleanup.UnPatch()
		require.ErrorIs(t, interrupted.initQueryCoord(), context.Canceled)
		require.NoError(t, interrupted.Stop())
		require.EqualValues(t, 1, version)
	})
	server := newServer()
	require.NoError(t, server.initQueryCoord())
	defer server.Stop()
	require.EqualValues(t, 1, version)
	require.Nil(t, server.metaPrefetch.prefetched("coord/qv/"))
	keys, _, err := base.LoadWithPrefix(ctx, "query")
	require.NoError(t, err)
	require.Empty(t, keys)
	store := server.qviewsRuntime.loadConfigStore
	require.Len(t, store.Snapshot().ConfigsMap(), 1)
	cfg := store.GetConfig(1)
	require.NotNil(t, cfg)
	require.Equal(t, []int64{10}, cfg.PartitionIDs)
	require.EqualValues(t, 11, cfg.DbID)
	require.Equal(t, meta.DefaultResourceGroupName, cfg.Replicas[0].ResourceGroup)
	require.Same(t, cfg, server.qviewsRuntime.balanceCache.GetCollection(1).LoadConfig())
	for _, id := range []int64{2, 3, 4} {
		require.NoError(t, server.alterLoadConfigV2AckCallback(ctx, buildAlterLoadConfigBroadcastResult(id)))
		require.False(t, store.Contains(id))
	}
	for _, tc := range []struct {
		name           string
		required, load []*messagespb.LoadFieldConfig
		want           []int64
	}{
		{"3.0 explicit", nil, []*messagespb.LoadFieldConfig{{FieldId: 101}, {FieldId: 999}, {FieldId: 1}}, []int64{101}},
		{"3.0 defaults", nil, nil, []int64{100}},
		{"3.1 empty preloads", []*messagespb.LoadFieldConfig{{FieldId: 100}, {FieldId: 101}}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := &messagespb.AlterLoadConfigMessageHeader{
				CollectionId: 1, DbId: 11, PartitionIds: []int64{10, 20},
				RequiredFields: tc.required, LoadFields: tc.load,
				Replicas: []*messagespb.LoadReplicaConfig{{ReplicaId: 7, ResourceGroupName: "rg", Priority: commonpb.LoadPriority_LOW}},
			}
			raw := message.NewAlterLoadConfigMessageBuilderV2().WithHeader(header).WithBody(&messagespb.AlterLoadConfigMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
			result := message.BroadcastResultAlterLoadConfigMessageV2{Message: message.MustAsBroadcastAlterLoadConfigMessageV2(raw)}
			before := proto.Clone(result.Message.Header())
			require.NoError(t, server.alterLoadConfigV2AckCallback(ctx, result))
			require.True(t, proto.Equal(before, result.Message.Header()))
			info, err := store.GetLoadInfo(ctx, 1, 0)
			require.NoError(t, err)
			require.Equal(t, []int64{10, 20}, info.PartitionIDs)
			require.Len(t, info.RequiredFields, 2)
			require.Equal(t, []int64{11, 12}, info.RequiredFields[0].IndexIds)
			var got []int64
			for _, f := range info.LoadFields {
				got = append(got, f.FieldId)
			}
			require.Equal(t, tc.want, got)
			require.Equal(t, commonpb.LoadPriority_LOW, store.GetConfig(1).Replicas[0].Priority)
			require.NoError(t, server.alterLoadConfigV2AckCallback(ctx, result))
			require.Equal(t, info.Version, store.GetConfigVersion(1))
		})
	}
}
