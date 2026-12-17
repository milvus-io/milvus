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

package proxy

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type queryPhaseLog []string

func (l *queryPhaseLog) BeginAttempt() func() {
	*l = append(*l, "begin")
	return func() { *l = append(*l, "finish") }
}

func (l *queryPhaseLog) SetRequestPhase(phase string) { *l = append(*l, phase) }

func TestProxyStandaloneMeteredQuery(t *testing.T) {
	node, client := newDQLRetryProxy(t, "hot")
	// Metering must select a batch even when the server allows streaming.
	stream := &Params.ProxyCfg.EnableReduceStream
	oldStream := stream.SwapTempValue("true")
	defer stream.SwapTempValue(oldStream)
	require.NoError(t, node.sched.Start())
	previous := extension.RequestUsageReporter()
	enabled := featureusage.Enabled()
	t.Cleanup(func() { extension.SetRequestUsageReporter(previous); featureusage.SetEnabled(enabled) })
	reporter := &queryUsageReporter{}
	extension.SetRequestUsageReporter(reporter)
	featureusage.SetEnabled(true)
	var phases queryPhaseLog
	ctx := extension.WithDQLObserver(node.ctx, &phases)
	request := &milvuspb.QueryRequest{
		DbName: "db", CollectionName: "collection", PartitionNames: []string{"_default"},
		Expr: "id > 0", OutputFields: []string{"id"}, GuaranteeTimestamp: 1234,
		QueryParams: []*commonpb.KeyValuePair{
			{Key: dql.IteratorField, Value: "true"},
			{Key: dql.QueryIterLastPKKey, Value: "4"},
			{Key: dql.QueryIterLastOffsetKey, Value: "2"},
			{Key: dql.IgnoreGrowingKey, Value: "true"},
			{Key: dql.LimitKey, Value: "1"},
		},
	}
	before := proto.Clone(request)
	query := mockey.Mock((*dqlRetryServiceClient).QueryOnView).To(func(_ context.Context, _ qviews.WorkNode, r *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		assert.True(t, r.GetLegacyReq().CollectQueryReadUsage)
		assert.True(t, r.GetLegacyReq().IgnoreGrowing)
		assert.Equal(t, []int64{11}, r.GetLegacyReq().PartitionIDs)
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.GetLegacyReq().SerializedExprPlan, &plan))
		assert.True(t, plan.GetPlanOptions().GetCollectFeatureBits())
		assert.EqualValues(t, 4, plan.GetQuery().GetQueryIteratorCursor().GetLastIntPk())
		rows := &internalpb.RetrieveResults{
			Status: merr.Success(), Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
			FieldsData:      autoLoadTestRow()[:1],
			CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 16, ValidityBits: map[int64]uint64{100: 3}}},
		}
		return &viewpb.QueryOnViewResponse{LegacyResults: rows}, nil
	}).Build()
	defer query.UnPatch()
	res, err := node.Query(ctx, request)
	require.NoError(t, err)
	require.NoError(t, merr.Error(res.GetStatus()))
	require.Equal(t, 1, query.Times(), "metered Query must use unary RPCs")
	require.EqualValues(t, 1234, client.server.lastBarrier.Load())
	require.Zero(t, res.GetSessionTs())
	require.True(t, proto.Equal(before, request))
	require.Equal(t, queryPhaseLog{"begin", "queue", "execute", "finish"}, phases)
	require.Len(t, reporter.reports, 1)
	require.EqualValues(t, 25, reporter.reports[0].(map[string]any)["bytes"])
}

func TestProxyViewReadMetadata(t *testing.T) {
	node := &Proxy{metaCache: &MockCache{}}
	host := node.ViewQueryClientConfig().MetadataProvider
	resolve := func() (*queryclient.CollectionMetadata, error) {
		return host.ResolveCollection(t.Context(), "db", "alias")
	}
	_, err := resolve()
	require.Error(t, err)
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	schema, err := newSchemaInfo(&schemapb.CollectionSchema{Name: "books", Version: 5, Fields: []*schemapb.FieldSchema{
		{Name: "id", FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{Name: "tenant", FieldID: 101, DataType: schemapb.DataType_Int64, IsPartitionKey: true},
	}})
	require.NoError(t, err)
	info := &collectionInfo{
		DBName: "db", CollID: 44, Schema: schema, CollectionTTL: uint64(time.Hour), VChannels: []string{"books_44v0"},
		UpdateTimestamp: 1234, PartitionKeyIsolation: true, ConsistencyLevel: commonpb.ConsistencyLevel_Bounded,
	}
	fail := merr.ErrServiceUnavailable
	id := mockey.Mock((*MockCache).GetCollectionID).Return(mockey.Sequence(int64(0), fail).Then(int64(44), nil).Times(4)).Build()
	defer id.UnPatch()
	describe := mockey.Mock((*MockCache).GetCollectionInfo).Return(mockey.Sequence(nil, fail).Then(info, nil).Times(4)).Build()
	defer describe.UnPatch()
	parts := mockey.Mock((*MockCache).GetPartitions).Return(mockey.Sequence(nil, fail).Then(map[string]int64{"p0": 10}, nil).Times(4)).Build()
	defer parts.UnPatch()
	index := mockey.Mock((*MockCache).GetPartitionsIndex).Return(mockey.Sequence(nil, fail).Then([]string{"p0"}, nil).Times(4)).Build()
	defer index.UnPatch()
	for i := 0; i < 4; i++ {
		_, err := resolve()
		require.ErrorIs(t, err, fail)
	}
	m, err := resolve()
	require.NoError(t, err)
	require.Same(t, schema, m.Schema)
	require.Equal(t, "books", m.CollectionName)
	require.Equal(t, time.Hour, m.CollectionTTL)
	require.Equal(t, info.VChannels, m.VChannels)
	require.True(t, m.PartitionKeyIsolation)
	require.Equal(t, []string{"p0"}, m.IndexedPartitionNames)
	require.Equal(t, info.ConsistencyLevel, m.ConsistencyLevel)
	require.Equal(t, info.UpdateTimestamp, m.UpdateTimestamp)
	var invalidated string
	remove := mockey.Mock((*MockCache).RemoveCollection).To(func(_ context.Context, db, name string) { invalidated = db + "/" + name }).Build()
	defer remove.UnPatch()
	host.InvalidateCollection(t.Context(), "db", "alias")
	require.Equal(t, "db/alias", invalidated)
}
