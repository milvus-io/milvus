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

package queryclient

import (
	"context"
	"strconv"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func enableQueryStream(t *testing.T, enabled bool) {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	key, old := params.ProxyCfg.EnableReduceStream.Key, params.ProxyCfg.EnableReduceStream.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(key, old)) })
	require.NoError(t, params.Save(key, strconv.FormatBool(enabled)))
}

func booksQuery(fields ...string) *QueryRequest {
	return &QueryRequest{
		ReadRequest: ReadRequest{DBName: "db", CollectionName: "books", OutputFields: fields},
		Filter:      Filter{Expr: "id > 0"}, Limit: typeutil.Unlimited,
	}
}

func booksRows(ids ...int64) *internalpb.RetrieveResults {
	rows := newTestQueryChunk(ids)
	rows.FieldsData = append(rows.FieldsData, shardTestField(100, ids...))
	return rows
}

// Only replace the scanner boundary. The compiler, retry loop, DAG, reducer
// and wire conversion execute exactly as they do for a real collection.
func booksClient(t *testing.T, meta *CollectionMetadata, scan func(*queryScanRequest) (*queryScanResult, error)) *viewQueryClient {
	t.Helper()
	paramtable.Init()
	host := &testReadHost{}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(meta, nil).Build()
	t.Cleanup(func() { lookup.UnPatch() })
	if scan != nil {
		query := mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, req *queryScanRequest) (*queryScanResult, error) { return scan(req) }).Build()
		t.Cleanup(func() { query.UnPatch() })
		retained := mockey.Mock((*shardScanner).queryRetainedPlans).To(func(_ context.Context, req *queryScanRequest) (*queryScanResult, error) { return scan(req) }).Build()
		t.Cleanup(func() { retained.UnPatch() })
	}
	return testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, TSOProvider: host})
}

func scanResult(rows ...*internalpb.RetrieveResults) *queryScanResult {
	return &queryScanResult{Results: rows, Plans: []frame.ShardPlan{}}
}

func TestStandaloneQueryOnView(t *testing.T) {
	enableQueryStream(t, false)
	setupTestReplicaRouting(t)
	meta := testCollection(t, 12)
	host := &testReadHost{}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(meta, nil).Build()
	defer lookup.UnPatch()
	shard := qviews.ShardID{VChannel: meta.VChannels[0], ReplicaID: 1}
	plan := newTestSearchQueryPlan(shard, &viewpb.QueryPlanMVCC{GrowingTimetick: 110, TransformingTimetick: 105})
	plan.Request = &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{}}
	planner := &fakeQueryPlanClient{plan: plan}
	service := &fakeViewQueryServiceClient{}
	rows := booksRows(1, 2, 3)
	rows.FieldsData = append(rows.FieldsData, shardTestField(common.TimeStampField, 10, 11, 12))
	rows.AllRetrieveCount = 3
	rows.ScannedTotalBytes = 55
	rows.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 81}
	rpc := mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).Return(&viewpb.QueryOnViewResponse{LegacyResults: rows}, nil).Build()
	defer rpc.UnPatch()
	client := NewViewQueryClient(ViewQueryClientConfig{MetadataProvider: host}, planner, service, &scanResolver{vchannels: meta.VChannels})
	defer client.Close()

	req := booksQuery("tenant")
	req.IgnoreGrowing = true
	req.CollectFeatureBits = true
	req.PartitionNames = []string{"p1"}
	req.MessageID = func() (int64, error) { return 77, nil }
	req.Limit, req.Offset = 1, 1
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	r := planner.planReq.GetLegacyRetrieveRequest()
	require.EqualValues(t, 77, r.GetBase().GetMsgID())
	require.EqualValues(t, 12, r.GetSchemaVersion())
	require.EqualValues(t, 2, r.GetLimit())
	require.True(t, r.GetIgnoreGrowing())
	require.Equal(t, []int64{11}, r.GetPartitionIDs())
	require.ElementsMatch(t, []int64{100, 101, common.TimeStampField}, r.GetOutputFieldsId())
	var expr planpb.PlanNode
	require.NoError(t, proto.Unmarshal(r.GetSerializedExprPlan(), &expr))
	require.True(t, expr.GetPlanOptions().GetCollectFeatureBits())
	require.NotNil(t, expr.GetQuery().GetPredicates())
	require.NoError(t, merr.Error(res.Result.GetStatus()))
	require.Equal(t, "books", res.Result.GetCollectionName())
	require.Equal(t, "id", res.Result.GetPrimaryFieldName())
	require.Len(t, res.Result.GetFieldsData(), 2)
	require.Equal(t, []int64{20}, queryField(res.Result.FieldsData, "tenant").GetScalars().GetLongData().GetData())
	require.EqualValues(t, 55, res.ScanCost.ScannedTotalBytes)
	require.EqualValues(t, 3, res.AllRetrieveCount)
	require.EqualValues(t, 81, res.RelatedDataSize)
	require.EqualValues(t, 110, res.ChannelSnapshots[shard.VChannel])
}

func queryField(fields []*schemapb.FieldData, name string) *schemapb.FieldData {
	for _, field := range fields {
		if field.GetFieldName() == name {
			return field
		}
	}
	return nil
}

func TestStandaloneQueryStreamOrderAndEmpty(t *testing.T) {
	enableQueryStream(t, true)
	var call int
	stream := &fakeQueryStream{recv: []fakeQueryStreamRecv{{chunk: booksRows(1, 2)}, {chunk: booksRows(3)}}}
	client := booksClient(t, testCollection(t, 1), func(r *queryScanRequest) (*queryScanResult, error) {
		call++
		assert.True(t, r.AllowStreaming)
		switch call {
		case 1:
			return &queryScanResult{Stream: stream}, nil
		case 2:
			assert.Len(t, r.Req.GetOrderByFields(), 1)
			return scanResult(booksRows(1, 3), booksRows(2, 4)), nil
		default:
			return scanResult(), nil
		}
	})
	req := booksQuery("tenant")
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 20, 30}, queryField(res.Result.FieldsData, "tenant").GetScalars().GetLongData().GetData())
	require.Equal(t, 1, stream.closeCalls)
	req.Limit, req.Offset = 2, 1
	req.OrderBy = []OrderByField{{Name: "tenant"}}
	res, err = client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{20, 30}, queryField(res.Result.FieldsData, "tenant").GetScalars().GetLongData().GetData())
	res, err = client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, res.Result.FieldsData, 2)
	require.Empty(t, queryField(res.Result.FieldsData, "tenant").GetScalars().GetLongData().GetData())
}

func TestStandaloneQueryGroupBy(t *testing.T) {
	client := booksClient(t, testCollection(t, 1), func(r *queryScanRequest) (*queryScanResult, error) {
		assert.Equal(t, []int64{100}, r.Req.GroupByFieldIds)
		assert.Len(t, r.Req.Aggregates, 2)
		rows := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
			shardTestField(100, 2, 1), shardTestField(0, 40, 12), shardTestField(0, 2, 3),
		}}
		return scanResult(rows), nil
	})
	req := booksQuery("avg(tenant)", "id")
	req.GroupBy = []string{"id"}
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.ElementsMatch(t, []float64{4, 20}, res.Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
	req.OrderBy = []OrderByField{{Name: "id"}}
	req.Offset, req.Limit = 1, 1
	res, err = client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []float64{20}, res.Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, res.Result.FieldsData[1].GetScalars().GetLongData().GetData())
}

func TestStandaloneQueryPercentileMetering(t *testing.T) {
	enableQueryStream(t, true)
	var calls int
	client := booksClient(t, testCollection(t, 1), func(r *queryScanRequest) (*queryScanResult, error) {
		assert.False(t, r.AllowStreaming)
		assert.True(t, r.Req.CollectQueryReadUsage)
		calls++
		payload := []int64{3, 1, 1, 10, 3}
		bytes, bits := uint64(48), uint64(3)
		if calls == 2 {
			assert.True(t, r.PercentileCandidates)
			assert.Len(t, r.Plans, 1)
			payload = []int64{2, 0, 1, 1, 4, 1, 1, 0}
			bytes, bits = 32, 5
		}
		usage := &internalpb.QueryReadUsage{DataBytes: bytes, ValidityBits: map[int64]uint64{101: bits}}
		rows := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{
			shardTestField(100, 1), shardTestPercentileField(payload),
		}, CostAggregation: &internalpb.CostAggregation{QueryReadUsage: usage, TotalRelatedDataSize: 1}, ScannedTotalBytes: int64(bytes)}
		return &queryScanResult{Results: []*internalpb.RetrieveResults{rows}, Plans: []frame.ShardPlan{{}}}, nil
	})
	req := booksQuery("percentile_cont(tenant, 0.5)")
	req.GroupBy = []string{"id"}
	req.Limit = 1
	req.CollectReadUsage = true
	req.Wire.MeasureReturnedBytes = true
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	require.Equal(t, []float64{4}, res.Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
	require.EqualValues(t, 80, res.ReadUsage.GetDataBytes())
	require.EqualValues(t, 8, res.ReadUsage.GetValidityBits()[101])
	require.EqualValues(t, 80, res.ScanCost.ScannedTotalBytes)
	require.EqualValues(t, 2, res.RelatedDataSize)
	bytes, err := querymeter.SplitReadBytes(res.ReadUsage, res.ReturnedBytes)
	require.NoError(t, err)
	require.Equal(t, querymeter.ReadBytes{Queried: 81, Returned: 8}, bytes)
}

func bookChain() *schemapb.FunctionChain {
	arg := &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: "id"}}}
	return &schemapb.FunctionChain{
		Name: "post", Stage: schemapb.FunctionChainStage_FunctionChainStagePostProcess,
		Ops: []*schemapb.FunctionChainOp{{
			Op: "map", Outputs: []string{"combined"},
			Expr: &schemapb.FunctionChainExpr{Name: "num_combine", Args: []*schemapb.FunctionChainExprArg{arg, arg}},
		}},
		OutputColumns: []string{"combined"},
	}
}

func TestStandaloneQueryPostProcess(t *testing.T) {
	enableQueryStream(t, false)
	post := bookChain()
	scan := bookChain()
	scan.Name, scan.Stage = "scan", schemapb.FunctionChainStage_FunctionChainStageQueryScan
	scan.OutputColumns = nil
	client := booksClient(t, testCollection(t, 1), func(r *queryScanRequest) (*queryScanResult, error) {
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
		if assert.Len(t, plan.QuerynodeFunctionChains, 1) {
			assert.True(t, proto.Equal(scan, plan.QuerynodeFunctionChains[0]))
		}
		return scanResult(booksRows(1, 2)), nil
	})
	req := booksQuery("id", "tenant")
	req.PostProcess = &PostProcessRequest{FunctionChains: []*schemapb.FunctionChain{post, scan}}
	req.Wire.MaxOutputSize = 1
	_, err := client.Query(t.Context(), req)
	require.ErrorContains(t, err, "maxOutputSize")
	req.Wire.MaxOutputSize = 1024
	out, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"tenant", "id", "combined"}, out.Result.OutputFields)
	column := queryField(out.Result.FieldsData, "combined")
	require.NotNil(t, column)
	require.Zero(t, column.FieldId)
	require.Equal(t, schemapb.DataType_Float, column.Type)
	require.Len(t, column.GetScalars().GetFloatData().GetData(), 2)
	req.PostProcess.FunctionChains = []*schemapb.FunctionChain{scan}
	req.Wire.MaxOutputSize = 1
	_, err = client.Query(t.Context(), req)
	require.NoError(t, err, "the final wire limit applies only to a local post-process")
}

func TestStandaloneQueryIterator(t *testing.T) {
	var retired bool
	client := booksClient(t, testCollection(t, 3), func(r *queryScanRequest) (*queryScanResult, error) {
		assert.EqualValues(t, 123456789, r.BarrierMVCC)
		assert.Equal(t, r.BarrierMVCC, r.Req.MvccTimestamp)
		assert.Equal(t, r.BarrierMVCC, r.Req.GuaranteeTimestamp)
		assert.True(t, r.Req.IsIterator)
		if r.Req.ReduceStopForBest {
			var plan planpb.PlanNode
			assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
			cursor := plan.GetQuery().GetQueryIteratorCursor()
			assert.EqualValues(t, 2, cursor.GetLastIntPk())
			assert.EqualValues(t, 3, cursor.GetLastElementOffset())
		}
		if retired {
			return nil, merr.ErrQueryViewNotReady
		}
		return scanResult(booksRows(4)), nil
	})
	tso := mockey.Mock((*testReadHost).AllocTimestamp).Return(uint64(123456789), nil).Build()
	defer tso.UnPatch()
	req := booksQuery("tenant")
	req.Limit = 1
	req.Iterator = &IteratorSpec{}
	first, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.EqualValues(t, 123456789, first.Result.SessionTs)
	req.Time.GuaranteeTimestamp = first.Result.SessionTs
	pk := "2"
	req.Iterator = &IteratorSpec{LastPK: &pk, LastElementOffset: 3, ReduceStopForBest: true}
	next, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Zero(t, next.Result.SessionTs)
	// The host panics on any invalidation. A retired page cannot switch
	// schema or allocate a replacement snapshot.
	retired = true
	_, err = client.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
	require.Equal(t, 1, tso.Times())
}

func TestStandaloneQueryRecompilesAfterRefresh(t *testing.T) {
	enableQueryStream(t, false)
	early, late := testCollection(t, 1), testCollection(t, 2)
	schema := proto.Clone(late.Schema.CollectionSchema).(*schemapb.CollectionSchema)
	schema.Fields[1].FieldID = 104
	var err error
	late.Schema, err = schemautil.NewSchemaInfo(schema)
	require.NoError(t, err)
	late.PartitionIDs["p1"] = 15
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(early, nil).Then(late, nil)).Build()
	defer lookup.UnPatch()
	refresh := mockey.Mock((*testReadHost).InvalidateCollection).Return().Build()
	defer refresh.UnPatch()
	scan := mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, r *queryScanRequest) (*queryScanResult, error) {
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
		column := plan.GetQuery().GetPredicates().GetUnaryRangeExpr().GetColumnInfo()
		if r.Req.SchemaVersion == 1 {
			assert.EqualValues(t, 101, column.GetFieldId())
			assert.Contains(t, r.Req.OutputFieldsId, int64(101))
			assert.Equal(t, []int64{11}, r.Req.PartitionIDs)
			return nil, merr.ErrQueryViewNotReady
		}
		assert.EqualValues(t, 104, column.GetFieldId())
		assert.Contains(t, r.Req.OutputFieldsId, int64(104))
		assert.NotContains(t, r.Req.OutputFieldsId, int64(101))
		assert.Equal(t, []int64{15}, r.Req.PartitionIDs)
		return scanResult(&internalpb.RetrieveResults{
			Ids: shardTestIDs(7), FieldsData: []*schemapb.FieldData{shardTestField(100, 7), shardTestField(104, 42)},
		}), nil
	}).Build()
	defer scan.UnPatch()
	client := testViewClient(t, ViewQueryClientConfig{MetadataProvider: &testReadHost{}})
	req := booksQuery("tenant")
	req.Expr, req.PartitionNames = "tenant > 0", []string{"p1"}
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, refresh.Times())
	require.Equal(t, 2, scan.Times())
	require.EqualValues(t, 2, res.Binding.ReadSchema.GetVersion())
	require.Equal(t, []int64{42}, queryField(res.Result.FieldsData, "tenant").GetScalars().GetLongData().GetData())
}

func TestStandaloneQueryCalcDistanceExpressionInDAG(t *testing.T) {
	enableQueryStream(t, false)
	c := booksClient(t, searchCollection(t, 4), nil)
	var original func(*viewQueryClient, context.Context, *QueryRequest) (*frame.QueryResponse, error)
	queryCalls := mockey.Mock((*viewQueryClient).Query).Origin(&original).To(func(c *viewQueryClient, ctx context.Context, req *QueryRequest) (*frame.QueryResponse, error) {
		return original(c, ctx, req)
	}).Build()
	defer queryCalls.UnPatch()
	var bindings []*frame.ReadBinding
	var attempts int
	defer mockey.Mock((*shardScanner).QueryBatch).To(func(_ context.Context, scan frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
		bindings = append(bindings, scan.Binding)
		assert.Equal(t, []int64{11}, scan.Request.PartitionIDs)
		var expr planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(scan.Request.SerializedExprPlan, &expr))
		d := expr.GetQuery().GetCalcDistance()
		if d == nil {
			assert.EqualValues(t, 2, scan.Request.Limit)
			vector := testutils.GenerateVectorFieldDataWithValue(schemapb.DataType_FloatVector, "vec", 102, []float32{1, 2}, 2)
			typeutil.SetFieldDataValidData(vector, []bool{true})
			return []*internalpb.RetrieveResults{{
				Ids: shardTestIDs(7), FieldsData: []*schemapb.FieldData{shardTestField(100, 7), vector},
				ScannedTotalBytes: 3,
			}}, nil, nil
		}
		assert.Equal(t, [][]byte{typeutil.Float32ArrayToBytes([]float32{1, 2})}, d.RefVectors)
		rows := booksRows(1)
		rows.FieldsData = append(rows.FieldsData, testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Float, "", common.CalcDistanceFieldID, []float32{6}))
		rows.FeatureBits, rows.ScannedTotalBytes = 8, 11
		return []*internalpb.RetrieveResults{rows}, nil, nil
	}).Build().UnPatch()
	req := booksQuery("tenant")
	req.PartitionNames, req.TraceEnabled = []string{"p1"}, true
	req.Admission = AdmissionFunc(func(ctx context.Context, run func(context.Context) error) error {
		attempts++
		return run(ctx)
	})
	req.CalcDistance = &CalcDistanceRequest{FieldName: "vec", MetricType: "l2", OutputName: "d", Expression: "id == 7"}
	out, err := c.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, queryCalls.Times())
	require.Equal(t, 1, attempts)
	require.Len(t, bindings, 2)
	require.Same(t, bindings[0], bindings[1])
	require.Same(t, bindings[0], out.Binding)
	require.Equal(t, "query", out.Report.PlanName)
	require.EqualValues(t, 8, out.Report.FeatureBits)
	require.EqualValues(t, 11, out.Report.ScanCost.ScannedTotalBytes)
	require.Equal(t, out.ScanCost, out.Report.ScanCost)
	require.Contains(t, out.Report.LogicalExplain, "Lookup")
	require.Contains(t, out.Report.PhysicalExplain, "main_query")
	require.NotNil(t, out.Report.Trace)
	events := out.Report.Trace.Events
	require.Len(t, events, 3)
	require.Equal(t, dag.NodeID("ref_lookup"), events[0].NodeID)
	require.Equal(t, dag.NodeID("extract_ref"), events[1].NodeID)
	require.Equal(t, dag.NodeID("main_query"), events[2].NodeID)
	require.NotNil(t, events[2].SubTrace)
	require.Equal(t, dag.NodeID("query_scan"), events[2].SubTrace.Events[0].NodeID)

	req.CalcDistance.Expression = ""
	req.CalcDistance.Vector = []byte("[1,2]")
	literal, err := c.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 2, queryCalls.Times())
	require.Equal(t, 2, attempts)
	require.Len(t, bindings, 3)
	require.True(t, proto.Equal(out.Result, literal.Result))
	require.NotContains(t, literal.Report.LogicalExplain, "Lookup")
	require.NotContains(t, literal.Report.PhysicalExplain, "main_query")
	require.NotNil(t, literal.Report.Trace)
	require.Equal(t, dag.NodeID("query_scan"), literal.Report.Trace.Events[0].NodeID)
	for _, event := range literal.Report.Trace.Events {
		require.Nil(t, event.SubTrace)
	}
}

func TestStandaloneQueryCalcDistance(t *testing.T) {
	enableQueryStream(t, false)
	meta := testCollection(t, 4)
	schema := proto.Clone(meta.Schema.CollectionSchema).(*schemapb.CollectionSchema)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		Name: "vec", FieldID: 102, DataType: schemapb.DataType_FloatVector, Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}},
	})
	meta.Schema = calcSchema(schema)
	var references, scans int
	var nullReference, empty bool
	client := booksClient(t, meta, func(r *queryScanRequest) (*queryScanResult, error) {
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
		assert.EqualValues(t, 987654321, r.BarrierMVCC)
		assert.Equal(t, []int64{11}, r.Req.PartitionIDs)
		assert.EqualValues(t, 4, r.Req.SchemaVersion)
		spec := plan.GetQuery().GetCalcDistance()
		if spec == nil {
			references++
			assert.EqualValues(t, 2, r.Req.Limit)
			assert.Contains(t, r.Req.OutputFieldsId, int64(102))
			data := []float32{1, 2}
			if nullReference {
				data = nil
			}
			vector := testutils.GenerateVectorFieldDataWithValue(schemapb.DataType_FloatVector, "vec", 102, data, 2)
			typeutil.SetFieldDataValidData(vector, []bool{!nullReference})
			return scanResult(&internalpb.RetrieveResults{
				Ids: shardTestIDs(7), FieldsData: []*schemapb.FieldData{shardTestField(100, 7), vector},
			}), nil
		}
		scans++
		assert.Equal(t, "L2", spec.MetricType)
		assert.Equal(t, [][]byte{typeutil.Float32ArrayToBytes([]float32{1, 2})}, spec.RefVectors)
		assert.Contains(t, plan.OutputFieldIds, int64(102))
		assert.NotContains(t, r.Req.OutputFieldsId, int64(102))
		if empty {
			return scanResult(), nil
		}
		rows := booksRows(1, 2)
		distance := testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Float, "", common.CalcDistanceFieldID, []float32{6, 0})
		typeutil.SetFieldDataValidData(distance, []bool{true, false})
		rows.FieldsData = append(rows.FieldsData, distance)
		return scanResult(rows), nil
	})
	req := booksQuery("tenant")
	req.Time.BarrierMVCC = 987654321
	req.PartitionNames = []string{"p1"}
	req.CalcDistance = &CalcDistanceRequest{FieldName: "vec", MetricType: "l2", OutputName: "d", Vector: []byte("[1,2]")}
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Zero(t, references)
	distance := queryField(res.Result.FieldsData, "d")
	require.NotNil(t, distance)
	require.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(distance))
	require.Contains(t, res.Result.OutputFields, "d")
	req.CalcDistance.Vector = nil
	req.CalcDistance.Expression = "id == 7"
	empty = true
	res, err = client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, references)
	require.Equal(t, 2, scans)
	require.Equal(t, "id == 7", req.CalcDistance.Expression)
	require.Equal(t, "l2", req.CalcDistance.MetricType)
	require.Contains(t, res.Result.OutputFields, "d")
	distance = queryField(res.Result.FieldsData, "d")
	require.NotNil(t, distance)
	require.Equal(t, schemapb.DataType_Float, distance.GetType())
	require.Empty(t, distance.GetScalars().GetFloatData().GetData())
	nullReference = true
	_, err = client.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "vector is null")
	require.Equal(t, 2, references)
	require.Equal(t, 2, scans)
}

func TestStandaloneQueryDeleteRequiresComplete(t *testing.T) {
	enableQueryStream(t, true)
	complete := false
	client := booksClient(t, testCollection(t, 1), func(r *queryScanRequest) (*queryScanResult, error) {
		assert.False(t, r.AllowStreaming)
		assert.EqualValues(t, 400, r.BarrierMVCC)
		assert.EqualValues(t, typeutil.Unlimited, r.Req.Limit)
		return scanResult(&internalpb.RetrieveResults{Ids: shardTestIDs(1, 2), AllRetrieveCount: 2},
			&internalpb.RetrieveResults{Ids: shardTestIDs(2, 3), HasMoreResult: !complete, AllRetrieveCount: 2}), nil
	})
	tso := mockey.Mock((*testReadHost).AllocTimestamp).Return(uint64(400), nil).Build()
	defer tso.UnPatch()
	req := booksQuery("id")
	req.Purpose = DeleteRead
	_, err := client.Query(t.Context(), req)
	require.ErrorContains(t, err, "complete, unlimited")
	req.RequireComplete = true
	var reported int64
	req.Observer.OnCompleteShard = func(count, _, _ int64) { reported += count }
	res, err := client.Query(t.Context(), req)
	require.ErrorContains(t, err, "incomplete QueryView batch for complex delete")
	require.Nil(t, res)
	require.EqualValues(t, 2, reported)
	reported = 0
	complete = true
	res, err = client.Query(t.Context(), req)
	require.NoError(t, err)
	require.EqualValues(t, 4, reported)
	require.Len(t, res.ShardIDs, 2)
	require.Equal(t, []int64{2, 3}, res.ShardIDs[1].GetIntId().GetData())
	require.Equal(t, frame.QueryDML, res.Purpose)
	require.Equal(t, 2, tso.Times())
}

func TestStandaloneQueryUpsertRecovery(t *testing.T) {
	enableQueryStream(t, true)
	host := &testReadHost{}
	early, late := testCollection(t, 1), testCollection(t, 2)
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(early, nil).Then(late, nil)).Build()
	defer lookup.UnPatch()
	var order []string
	refresh := mockey.Mock((*testReadHost).InvalidateCollection).To(func(_ context.Context, db, name string) {
		assert.Equal(t, "db", db)
		assert.Equal(t, "books", name)
		order = append(order, "refresh")
	}).Build()
	defer refresh.UnPatch()
	watch := mockey.Mock((*viewQueryClient).HasAvailableReplicas).To(func(_ context.Context, channels []string) (bool, error) {
		order = append(order, "ready")
		return true, nil
	}).Build()
	defer watch.UnPatch()
	var versions []int32
	query := mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, r *queryScanRequest) (*queryScanResult, error) {
		assert.False(t, r.AllowStreaming)
		assert.Equal(t, commonpb.ConsistencyLevel_Strong, r.Req.ConsistencyLevel)
		assert.Equal(t, []int64{101}, r.Req.QueryReadFieldIds)
		assert.Equal(t, []int64{12}, r.Req.PartitionIDs)
		assert.Equal(t, r.Schema.Version, r.Req.SchemaVersion)
		order = append(order, "read")
		if r.Schema.Version == 1 {
			return nil, merr.ErrQueryViewNotReady
		}
		rows := booksRows(1)
		rows.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 16}}
		empty := &internalpb.RetrieveResults{CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{}}}
		return &queryScanResult{Results: []*internalpb.RetrieveResults{rows, empty}, Plans: []frame.ShardPlan{
			{ShardID: qviews.ShardID{VChannel: "a"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 111, TransformingTimetick: 100}},
			{ShardID: qviews.ShardID{VChannel: "empty"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 99, TransformingTimetick: 122}},
		}}, nil
	}).Build()
	defer query.UnPatch()
	client := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host})
	req := booksQuery("tenant")
	req.Purpose, req.CollectionID = UpsertRead, 55
	req.Expr, req.IDs = "", shardTestIDs(1)
	req.PartitionNames = []string{"p2"}
	req.ReadFields = []string{"tenant"}
	req.CollectReadUsage = true
	req.Wire.MeasureReturnedBytes = true
	req.ValidateReadSchema = func(s *schemautil.SchemaInfo) error {
		versions = append(versions, s.GetVersion())
		return nil
	}
	req.Admission = testAdmission{loop: func(ctx context.Context, run func(context.Context) error) error {
		order = append(order, "release")
		defer func() { order = append(order, "restore") }()
		return run(ctx)
	}, AdmissionFunc: func(ctx context.Context, run func(context.Context) error) error {
		order = append(order, "acquire")
		defer func() { order = append(order, "release") }()
		return run(ctx)
	}}
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []string{"release", "ready", "acquire", "read", "release", "refresh", "ready", "acquire", "read", "release", "restore"}, order)
	require.Equal(t, []int32{1, 2}, versions)
	require.Equal(t, map[string]uint64{"a": 111, "empty": 122}, res.ChannelSnapshots)
	require.EqualValues(t, 16, res.ReadUsage.DataBytes)
	require.EqualValues(t, 16, res.ReturnedBytes)
}

func TestStandaloneQueryAutoLoadAndRetained(t *testing.T) {
	enableQueryStream(t, true)
	var scans int
	client := booksClient(t, testCollection(t, 1), func(r *queryScanRequest) (*queryScanResult, error) {
		scans++
		switch scans {
		case 1:
			return nil, merr.ErrCollectionNotLoaded
		case 2:
			return scanResult(booksRows(2)), nil
		default:
			assert.NotNil(t, r.Plans)
			assert.Empty(t, r.Plans)
			assert.False(t, r.AllowStreaming)
			return scanResult(), nil
		}
	})
	client.cfg.AutoLoader = &testReadHost{}
	watch := mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(false, nil).Build()
	defer watch.UnPatch()
	load := mockey.Mock((*testReadHost).EnsureCollectionReady).Return(nil).Build()
	defer load.UnPatch()
	req := booksQuery("tenant")
	res, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 2, scans)
	require.Equal(t, 1, watch.Times())
	require.Equal(t, 2, load.Times())
	req.Time.Retained = &res.ExecutionMeta
	retained, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, frame.QueryRetained, retained.Purpose)
	require.NotNil(t, retained.Plans)
	require.Empty(t, retained.Plans)
	require.Equal(t, 1, watch.Times())
	require.Equal(t, 2, load.Times())
}

func TestCalcDistanceReferenceErrorsStopMainQuery(t *testing.T) {
	enableQueryStream(t, false)
	scans := 0
	rows := scanResult()
	c := booksClient(t, searchCollection(t, 4), func(r *queryScanRequest) (*queryScanResult, error) {
		scans++
		assert.EqualValues(t, 2, r.Req.Limit)
		return rows, nil
	})
	req := booksQuery("tenant")
	req.CalcDistance = &CalcDistanceRequest{FieldName: "vec", OutputName: "d", MetricType: "L2", Expression: "id =="}
	_, err := c.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Zero(t, scans)

	req.CalcDistance.Expression = "id > 0"
	_, err = c.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "calc_distance.vector expression matched no rows")
	require.Equal(t, 1, scans)

	// Each shard has one match, so the cardinality check must follow merge.
	reference := func(id int64) *internalpb.RetrieveResults {
		vector := testutils.GenerateVectorFieldDataWithValue(schemapb.DataType_FloatVector, "vec", 102, []float32{1, 2}, 2)
		typeutil.SetFieldDataValidData(vector, []bool{true})
		return &internalpb.RetrieveResults{Ids: shardTestIDs(id), FieldsData: []*schemapb.FieldData{shardTestField(100, id), vector}}
	}
	rows = scanResult(reference(7), reference(8))
	_, err = c.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "calc_distance.vector expression must match exactly one vector")
	require.Equal(t, 2, scans)

	defer mockey.Mock(nodes.ReduceRetainedRequery).Return(nil, merr.ErrServiceUnavailable).Build().UnPatch()
	_, err = c.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, 3, scans)
}

func TestDeleteResponseRequiresMatchingGraph(t *testing.T) {
	var b dag.Builder
	out := plan.Output{Delete: dag.AddInput[*frame.QueryBatch](&b, "delete")}
	response, err := queryResult(&dag.RunResult{}, out)
	require.Nil(t, response)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "belongs to another graph")
}
