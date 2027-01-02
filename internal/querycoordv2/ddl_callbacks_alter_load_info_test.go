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
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/querycoordv2/session"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/views/coord/balancer"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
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
				mockey.Mock((*Server).startBroadcastWithCollectionIDLockAndGetCollection).To(
					func(s *Server, _ context.Context, collectionID int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
						coll, err := s.meta.GetCollectionInfo(collectionID)
						return bapi, coll, err
					},
				).Build()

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

	s := &Server{qviewsRuntime: runtime, metaView: metacache.NewMetaStore(nil)}

	require.NoError(t, s.alterLoadConfigV2AckCallback(ctx, buildAlterLoadConfigBroadcastResult(100)))

	assert.Contains(t, runtime.loadConfigStore.Snapshot().ConfigsMap(), int64(100))
	assert.Equal(t, []balancer.TriggerScope{{DirtyCollections: []int64{100}}}, fakeBalancer.triggers)
}
