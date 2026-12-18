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

package delegator

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamrpc"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/lifetime"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/metric"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

func newSingleReplicaTestDelegator(t *testing.T) (*shardDelegator, *cluster.MockWorker, *cluster.MockWorker) {
	t.Helper()
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, IsClusteringKey: true},
		{
			FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		},
	}}
	const collectionID = int64(56999)
	const channel = "single-replica-test"
	require.NoError(t, function.GetManager().Alloc(collectionID, delegatorFunctionRunnerKey(channel), schema))
	t.Cleanup(func() { function.GetManager().Release(collectionID, delegatorFunctionRunnerKey(channel)) })
	rowCounts := map[int64]int64{1: 100, 2: 100}
	dist := NewDistribution(channel, NewChannelQueryView(nil, rowCounts, []int64{10}, 1))
	t.Cleanup(dist.Close)
	for _, spec := range []struct{ id, node int64 }{{1, 1}, {2, 2}} {
		candidate := pkoracle.NewBloomFilterSet(spec.id, 10, commonpb.SegmentState_Sealed)
		candidate.UpdatePkCandidate([]storage.PrimaryKey{storage.NewInt64PrimaryKey(spec.id)})
		dist.AddDistributions(SegmentEntry{SegmentID: spec.id, NodeID: spec.node, PartitionID: 10, Version: 1, Candidate: candidate})
	}
	dist.SyncTargetVersion(&querypb.SyncAction{TargetVersion: 1, SealedSegmentRowCount: rowCounts}, []int64{10})
	manager := cluster.NewMockManager(t)
	worker1, worker2 := cluster.NewMockWorker(t), cluster.NewMockWorker(t)
	manager.EXPECT().GetWorker(mock.Anything, int64(1)).Return(worker1, nil).Maybe()
	manager.EXPECT().GetWorker(mock.Anything, int64(2)).Return(worker2, nil).Maybe()
	return &shardDelegator{
		collectionID:               collectionID,
		vchannelName:               channel,
		collection:                 segments.NewCollectionWithoutSegcoreForTest(collectionID, schema),
		lifetime:                   lifetime.NewLifetime(lifetime.Working),
		distribution:               dist,
		workerManager:              manager,
		latestTsafe:                atomic.NewUint64(10000),
		latestRequiredMVCCTimeTick: atomic.NewUint64(0),
	}, worker1, worker2
}

func singleReplicaTestSearchRequest(t *testing.T, sd *shardDelegator) *querypb.SearchRequest {
	t.Helper()
	helper, err := typeutil.CreateSchemaHelper(sd.collection.Schema())
	require.NoError(t, err)
	plan, err := planparserv2.CreateSearchPlan(helper, "", "vector", &planpb.QueryInfo{Topk: 1, MetricType: metric.L2, SearchParams: "{}"}, nil, nil)
	require.NoError(t, err)
	serialized, err := proto.Marshal(plan)
	require.NoError(t, err)
	return &querypb.SearchRequest{
		Req: &internalpb.SearchRequest{
			Base:               commonpbutil.NewMsgBase(),
			CollectionID:       sd.collectionID,
			FieldId:            101,
			Nq:                 1,
			Topk:               1,
			MetricType:         metric.L2,
			ConsistencyLevel:   commonpb.ConsistencyLevel_Eventually,
			SerializedExprPlan: serialized,
			PkFilter:           common.PkFilterHasPkFilter,
		},
		DmlChannels: []string{sd.vchannelName},
	}
}

func singleReplicaTestSearchResult() *internalpb.SearchResults {
	return &internalpb.SearchResults{
		Status: merr.Success(),
		ResultData: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       1,
			Topks:      []int64{0},
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}},
		},
	}
}

func TestWorkerReadContextPropagatesSingleReplica(t *testing.T) {
	t.Run("forwards incoming single-replica metadata to outgoing context", func(t *testing.T) {
		incoming := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
		ctx := workerReadContext(incoming)
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		assert.Equal(t, []string{"1"}, md.Get("milvus-single-replica"))
	})

	t.Run("does not add metadata when unmarked", func(t *testing.T) {
		ctx := workerReadContext(context.Background())
		_, ok := metadata.FromOutgoingContext(ctx)
		assert.False(t, ok)
	})

	t.Run("explicit false overrides spoofed incoming metadata", func(t *testing.T) {
		spoofed := metadata.NewIncomingContext(context.Background(), metadata.Pairs("milvus-single-replica", "1"))
		ctx := workerReadContext(contextutil.WithSingleReplica(spoofed, false))
		_, ok := metadata.FromOutgoingContext(ctx)
		assert.False(t, ok)
	})
}

func TestDelegatorPropagatesSingleReplicaToRemoteWorkers(t *testing.T) {
	for _, api := range []string{"Search", "Query", "QueryStream"} {
		for _, single := range []bool{true, false} {
			name := api + "/multi"
			if single {
				name = api + "/single"
			}
			t.Run(name, func(t *testing.T) {
				sd, worker1, worker2 := newSingleReplicaTestDelegator(t)
				var mu sync.Mutex
				var observed [][]string
				record := func(ctx context.Context) {
					md, _ := metadata.FromOutgoingContext(ctx)
					mu.Lock()
					observed = append(observed, md.Get("milvus-single-replica"))
					mu.Unlock()
				}
				for _, worker := range []*cluster.MockWorker{worker1, worker2} {
					worker.EXPECT().SearchSegments(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *querypb.SearchRequest) (*internalpb.SearchResults, error) {
							record(ctx)
							return singleReplicaTestSearchResult(), nil
						},
					).Maybe()
					worker.EXPECT().QuerySegments(mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *querypb.QueryRequest) (*internalpb.RetrieveResults, error) {
							record(ctx)
							return &internalpb.RetrieveResults{Status: merr.Success()}, nil
						},
					).Maybe()
					worker.EXPECT().QueryStreamSegments(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
						func(ctx context.Context, _ *querypb.QueryRequest, _ streamrpc.QueryStreamServer) error {
							record(ctx)
							return nil
						},
					).Maybe()
				}

				ctx := context.Background()
				if single {
					ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("milvus-single-replica", "1"))
				}

				var err error
				switch api {
				case "Search":
					_, err = sd.Search(ctx, singleReplicaTestSearchRequest(t, sd))
				case "Query":
					_, err = sd.Query(ctx, &querypb.QueryRequest{
						Req:         &internalpb.RetrieveRequest{CollectionID: sd.collectionID, GuaranteeTimestamp: 1},
						DmlChannels: []string{sd.vchannelName},
					})
				case "QueryStream":
					err = sd.QueryStream(ctx, &querypb.QueryRequest{
						Req:         &internalpb.RetrieveRequest{CollectionID: sd.collectionID, GuaranteeTimestamp: 1},
						DmlChannels: []string{sd.vchannelName},
					}, nil)
				}
				require.NoError(t, err)
				require.NotEmpty(t, observed)
				for _, header := range observed {
					if single {
						assert.Equal(t, []string{"1"}, header)
					} else {
						assert.Empty(t, header)
					}
				}
			})
		}
	}
}
