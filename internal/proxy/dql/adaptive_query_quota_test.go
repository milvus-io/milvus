// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dql

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type (
	quotaQueryPlanner struct{ queryclient.QueryPlanClient }
	quotaSubscription struct{ snapshot qviews.ReplicaSnapshot }
)

func (s *quotaSubscription) Snapshot() qviews.ReplicaSnapshot { return s.snapshot }
func (*quotaSubscription) Close() error                       { return nil }
func (*quotaQueryPlanner) SubscribeReplicas(_ string, h wal.ReplicaWatchHandler) (wal.ReplicaWatchSubscription, error) {
	s := &quotaSubscription{qviews.ReplicaSnapshot{Valid: true, Replicas: []qviews.Replica{{ReplicaID: 1}, {ReplicaID: 2}}}}
	h(s.snapshot)
	return s, nil
}

func (*quotaQueryPlanner) GetQueryPlan(_ context.Context, id qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
	return &viewpb.GetQueryPlanResponse{Plan: &viewpb.QueryPlan{ShardId: id.IntoProto(), Version: &viewpb.QueryViewVersion{QueryVersion: 1}, Mvcc: &viewpb.QueryPlanMVCC{}, Request: &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: req.GetLegacyRetrieveRequest()}, WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}}}}}}, nil
}

type quotaResolver struct{}

func (quotaResolver) ResolveVChannels(context.Context, int64) ([]string, error) {
	return []string{"a", "b"}, nil
}

type quotaService struct {
	queryclient.ViewQueryServiceClient
	duplicate bool
}

func (s quotaService) QueryOnViewStream(_ context.Context, _ qviews.WorkNode, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error) {
	ids := []int64{1, 2}
	if req.GetShardId().GetVchannel() == "b" && !s.duplicate {
		ids = []int64{3, 4}
	}
	chunk := newFinalQueryChunk(ids, 10)
	if len(req.GetLegacyReq().GetAggregates()) > 0 {
		chunk = newFinalQueryChunk([]int64{3}, 10)
		chunk.Ids = nil
	}
	return &fakeLegacyQueryStream{recv: []fakeLegacyQueryRecv{{chunk: chunk}}}, nil
}

func TestAdaptiveQueryEnforcesFinalOutputQuota(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	key := pt.QuotaConfig.MaxOutputSize.Key
	old := pt.QuotaConfig.MaxOutputSize.GetValue()
	defer pt.Save(key, old)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	plan, err := planparserv2.CreateRetrievePlan(helper, "pk > 0", nil)
	require.NoError(t, err)
	expr, err := proto.Marshal(plan)
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		limit     int64
		duplicate bool
		wantError bool
		aggregate bool
	}{
		{"global_overflow", 4, false, true, false}, {"limit_reduces_output", 1, false, false, false}, {"cross_vchannel_duplicates_rejected", 4, true, false, false}, {"aggregation_reduces_output", -1, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, pt.Save(key, "20")) // Two int64 rows fit, four rows do not.
			client := queryclient.NewLegacyViewQueryClient(queryclient.ViewQueryClientConfig{MaxRetries: 2, ReplicaSelection: func() queryclient.ReplicaSelectionConfig {
				return queryclient.ReplicaSelectionConfig{LatencyWeighted: true, HedgeEnabled: true, HedgeMinDelay: time.Hour}
			}}, &quotaQueryPlanner{}, quotaService{duplicate: tc.duplicate}, quotaResolver{})
			defer client.Close()
			task := newQueryViewQueryTask(t, client.Legacy(), tc.limit)
			task.schema = &schemaInfo{CollectionSchema: schema}
			task.SerializedExprPlan = expr
			if tc.aggregate {
				require.NoError(t, pt.Save(key, "12"))
				ops, err := agg.NewAggregate("sum", 100, "sum(pk)", schemapb.DataType_Int64)
				require.NoError(t, err)
				task.Aggregates = agg.AggregatesToPB(ops)
			}
			err := task.Execute(t.Context())
			if tc.duplicate {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Empty(t, task.resultBuf.Collect())
			} else if tc.wantError {
				require.ErrorContains(t, err, "maxOutputSize")
				require.Equal(t, int32(1100), merr.Status(err).GetCode())
				require.Empty(t, task.resultBuf.Collect())
			} else {
				require.NoError(t, err)
				require.NotEmpty(t, task.resultBuf.Collect())
				if tc.aggregate {
					require.Equal(t, []int64{6}, task.resultBuf.Collect()[0].GetFieldsData()[0].GetScalars().GetLongData().GetData())
				}
			}
		})
	}
}
