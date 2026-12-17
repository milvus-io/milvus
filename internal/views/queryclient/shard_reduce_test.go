package queryclient

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func shardTestIDs(ids ...int64) *schemapb.IDs {
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}
}

func shardTestField(id int64, values ...int64) *schemapb.FieldData {
	return &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}}}
}

func shardTestPercentileField(rows ...[]int64) *schemapb.FieldData {
	values := make([]*schemapb.ScalarField, len(rows))
	for i, row := range rows {
		values[i] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: row}}}
	}
	return &schemapb.FieldData{Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: values}}}}}
}

func TestShardQueryReduction(t *testing.T) {
	setupTestReplicaRouting(t)
	paramtable.Init()
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	plan := frame.ShardPlan{ShardID: id, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, {FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64}}}
	req := &queryScanRequest{Req: &internalpb.RetrieveRequest{Limit: 10, OutputFieldsId: []int64{101}, CollectQueryReadUsage: true}, Schema: schema}
	collector := newShardQueryCollector()
	for i, input := range []*internalpb.RetrieveResults{
		{Status: merr.Success(), Ids: shardTestIDs(1, 2), FieldsData: []*schemapb.FieldData{shardTestField(1, 10, 10), shardTestField(101, 11, 22)}, AllRetrieveCount: 2, ScannedTotalBytes: 4, CostAggregation: &internalpb.CostAggregation{ResponseTime: 10, TotalRelatedDataSize: 20}},
		{Status: merr.Success(), Ids: shardTestIDs(1, 3), FieldsData: []*schemapb.FieldData{shardTestField(1, 20, 20), shardTestField(101, 99, 33)}, AllRetrieveCount: 2, ScannedTotalBytes: 6, HasMoreResult: true, CostAggregation: &internalpb.CostAggregation{ResponseTime: 5, TotalRelatedDataSize: 30}},
	} {
		input.CostAggregation.QueryReadUsage = &internalpb.QueryReadUsage{
			DataBytes: uint64(i+1) * 10, ValidityBits: map[int64]uint64{101: 3},
		}
		require.NoError(t, collector.Add(id, &viewpb.QueryOnViewResponse{LegacyResults: input}))
	}
	results, err := collector.Reduce(t.Context(), req, []frame.ShardPlan{plan})
	require.NoError(t, err)
	require.Len(t, results, 1)
	result := results[0]
	require.Equal(t, []int64{1, 2, 3}, result.GetIds().GetIntId().GetData())
	require.Equal(t, []int64{99, 22, 33}, result.GetFieldsData()[1].GetScalars().GetLongData().GetData())
	require.EqualValues(t, 4, result.AllRetrieveCount)
	require.EqualValues(t, 10, result.ScannedTotalBytes)
	require.EqualValues(t, 50, result.CostAggregation.TotalRelatedDataSize)
	require.EqualValues(t, 30, result.CostAggregation.GetQueryReadUsage().GetDataBytes())
	require.EqualValues(t, 6, result.CostAggregation.GetQueryReadUsage().GetValidityBits()[101])
	require.True(t, result.HasMoreResult)
	require.EqualValues(t, 100, result.MvccTimestamp)
	collector.ResetShard(id)
	results, err = collector.Reduce(t.Context(), req, []frame.ShardPlan{plan})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Empty(t, results[0].GetIds())
	require.Empty(t, results[0].GetFieldsData())
	require.Zero(t, results[0].GetAllRetrieveCount())
	require.EqualValues(t, 100, results[0].GetMvccTimestamp())
}

func TestMeteredQueryRequiresWorkerUsage(t *testing.T) {
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	plans := []frame.ShardPlan{{ShardID: id}}
	request := &queryScanRequest{Req: &internalpb.RetrieveRequest{CollectQueryReadUsage: true}}
	collector := newShardQueryCollector()
	empty, err := collector.Reduce(t.Context(), request, plans)
	require.NoError(t, err)
	require.NotNil(t, empty[0].GetCostAggregation().GetQueryReadUsage())
	require.Zero(t, empty[0].GetCostAggregation().GetQueryReadUsage().GetDataBytes())

	response := &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}
	require.NoError(t, collector.Add(id, response))
	_, err = collector.Reduce(t.Context(), request, plans)
	require.ErrorContains(t, err, "query execution did not report read usage")
}

func TestShardPercentileReductionAppliesGroupTopK(t *testing.T) {
	setupTestReplicaRouting(t)
	paramtable.Init()
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	plan := frame.ShardPlan{ShardID: id, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "group", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	percentile := &planpb.Aggregate{Op: planpb.AggregateOp_percentile, FieldId: 101, InputType: schemapb.DataType_Int64}
	req := &queryScanRequest{Req: &internalpb.RetrieveRequest{
		Limit:           2,
		GroupByFieldIds: []int64{100},
		OrderByFields:   []*planpb.OrderByField{{FieldId: 100, Ascending: true, NullsFirst: true}},
		Aggregates:      []*planpb.Aggregate{percentile},
	}, Schema: schema}
	collector := newShardQueryCollector()
	for _, input := range []*internalpb.RetrieveResults{
		{Status: merr.Success(), FieldsData: []*schemapb.FieldData{shardTestField(100, 3, 1, 4), shardTestPercentileField([]int64{30}, []int64{10}, []int64{40})}},
		{Status: merr.Success(), FieldsData: []*schemapb.FieldData{shardTestField(100, 1, 2, 3), shardTestPercentileField([]int64{11}, []int64{20}, []int64{31})}},
	} {
		require.NoError(t, collector.Add(id, &viewpb.QueryOnViewResponse{LegacyResults: input}))
	}

	results, err := collector.Reduce(t.Context(), req, []frame.ShardPlan{plan})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, []int64{1, 2}, results[0].GetFieldsData()[0].GetScalars().GetLongData().GetData())
	arrays := results[0].GetFieldsData()[1].GetScalars().GetArrayData().GetData()
	require.Len(t, arrays, 2)
	require.Equal(t, []int64{10, 11}, arrays[0].GetLongData().GetData())
	require.Equal(t, []int64{20}, arrays[1].GetLongData().GetData())
}

func TestShardSearchReduction(t *testing.T) {
	setupTestReplicaRouting(t)
	paramtable.Init()
	for _, advanced := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "hybrid"}[advanced], func(t *testing.T) {
			req := &internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP", IsAdvanced: advanced}
			if advanced {
				req.SubReqs = []*internalpb.SubSearchRequest{{Nq: 1, Topk: 3, MetricType: "IP"}, {Nq: 1, Topk: 3, MetricType: "IP"}}
			}
			var inputs []*internalpb.SearchResults
			for i, ids := range [][]int64{{1, 2}, {1, 3}} {
				data := &schemapb.SearchResultData{NumQueries: 1, TopK: 3, Topks: []int64{2}, Ids: shardTestIDs(ids...), Scores: []float32{1, 0.5}}
				r := &internalpb.SearchResults{Status: merr.Success(), NumQueries: 1, TopK: 3, MetricType: "IP", ResultData: data, FeatureBits: uint64(1) << uint(i+1), ScannedTotalBytes: 10, IsRecallEvaluation: i == 1, CostAggregation: &internalpb.CostAggregation{ResponseTime: int64(i + 1), TotalRelatedDataSize: 10}}
				if advanced {
					r.ResultData = nil
					r.IsAdvanced = true
					for j := int64(0); j < 2; j++ {
						r.SubResults = append(r.SubResults, &internalpb.SubSearchResults{ReqIndex: j, NumQueries: 1, TopK: 3, MetricType: "IP", ResultData: data})
					}
				}
				inputs = append(inputs, r)
			}
			result, err := reduceShardSearch(t.Context(), req, inputs)
			require.NoError(t, err)
			var data []*schemapb.SearchResultData
			if advanced {
				require.Len(t, result.SubResults, 2)
				for i, sub := range result.SubResults {
					require.EqualValues(t, i, sub.ReqIndex)
					decoded := &schemapb.SearchResultData{}
					if sub.ResultData != nil {
						decoded = sub.ResultData
					} else {
						require.NoError(t, proto.Unmarshal(sub.SlicedBlob, decoded))
					}
					data = append(data, decoded)
				}
			} else {
				decoded := result.ResultData
				if decoded == nil {
					decoded = &schemapb.SearchResultData{}
					require.NoError(t, proto.Unmarshal(result.SlicedBlob, decoded))
				}
				data = append(data, decoded)
			}
			for _, d := range data {
				require.Equal(t, []int64{1, 2, 3}, d.Ids.GetIntId().Data)
			}
			require.Equal(t, uint64((1<<1)|(1<<2)), result.GetFeatureBits())
			require.EqualValues(t, 20, result.ScannedTotalBytes)
			require.EqualValues(t, 20, result.CostAggregation.TotalRelatedDataSize)
			require.True(t, result.IsRecallEvaluation)
		})
	}
}

func TestShardSearchReductionPreservesEmptyWorkerFeatureBits(t *testing.T) {
	setupTestReplicaRouting(t)
	paramtable.Init()
	req := &internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP"}
	data := &schemapb.SearchResultData{NumQueries: 1, TopK: 3, Topks: []int64{1}, Ids: shardTestIDs(1), Scores: []float32{1}}
	inputs := []*internalpb.SearchResults{
		{Status: merr.Success(), NumQueries: 1, TopK: 3, MetricType: "IP", ResultData: data, FeatureBits: 1 << 1, ScannedTotalBytes: 10},
		{Status: merr.Success(), NumQueries: 1, TopK: 3, MetricType: "IP", FeatureBits: 1 << 4, ScannedRemoteBytes: 5, ScannedTotalBytes: 20},
	}
	result, err := reduceShardSearch(t.Context(), req, inputs)
	require.NoError(t, err)
	require.Equal(t, uint64((1<<1)|(1<<4)), result.GetFeatureBits())
	require.EqualValues(t, 5, result.GetScannedRemoteBytes())
	require.EqualValues(t, 30, result.GetScannedTotalBytes())
}

func TestShardCollectorsRejectMissingOrFailedResults(t *testing.T) {
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	query := newShardQueryCollector()
	search := newShardSearchCollector()
	missing := &viewpb.QueryOnViewResponse{}
	require.False(t, isEmptySuccessfulQueryResponse(missing))
	require.ErrorIs(t, query.Add(id, missing), merr.ErrServiceInternal)
	require.ErrorIs(t, search.Add(id, &viewpb.SearchOnViewResponse{}), merr.ErrServiceInternal)

	status := merr.Status(merr.ErrServiceUnavailable)
	failed := &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: status}}
	require.False(t, isEmptySuccessfulQueryResponse(failed))
	require.ErrorIs(t, query.Add(id, failed), merr.ErrServiceUnavailable)
	require.ErrorIs(t, search.Add(id, &viewpb.SearchOnViewResponse{
		LegacyResults: &internalpb.SearchResults{Status: status},
	}), merr.ErrServiceUnavailable)
	require.Empty(t, query.results)
	require.Empty(t, search.results)
}

func TestIsEmptySuccessfulQueryResponsePreservesAccounting(t *testing.T) {
	require.True(t, isEmptySuccessfulQueryResponse(&viewpb.QueryOnViewResponse{
		LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()},
	}))
	require.False(t, isEmptySuccessfulQueryResponse(&viewpb.QueryOnViewResponse{
		LegacyResults: &internalpb.RetrieveResults{Status: merr.Success(), FeatureBits: 1 << 3},
	}))
	require.False(t, isEmptySuccessfulQueryResponse(&viewpb.QueryOnViewResponse{
		LegacyResults: &internalpb.RetrieveResults{Status: merr.Success(), ScannedTotalBytes: 64},
	}))
	require.False(t, isEmptySuccessfulQueryResponse(&viewpb.QueryOnViewResponse{
		LegacyResults: &internalpb.RetrieveResults{Status: merr.Success(), ScannedRemoteBytes: 16},
	}))
	require.False(t, isEmptySuccessfulQueryResponse(&viewpb.QueryOnViewResponse{
		LegacyResults: &internalpb.RetrieveResults{
			Status:          merr.Success(),
			ComputedResults: []*schemapb.FieldData{{FieldName: "matches"}},
		},
	}))

	// Verify 0-row worker accounting survives collector reduction alongside a non-empty worker.
	setupTestReplicaRouting(t)
	paramtable.Init()
	id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
	plan := frame.ShardPlan{ShardID: id, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	req := &queryScanRequest{Req: &internalpb.RetrieveRequest{Limit: 10, OutputFieldsId: []int64{101}}, Schema: schema}
	collector := newShardQueryCollector()
	zeroRowWithBits := &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
		Status:             merr.Success(),
		FeatureBits:        1 << 3,
		HasMoreResult:      true,
		ScannedRemoteBytes: 12,
		ScannedTotalBytes:  40,
	}}
	require.False(t, isEmptySuccessfulQueryResponse(zeroRowWithBits))
	require.NoError(t, collector.Add(id, zeroRowWithBits))
	require.NoError(t, collector.Add(id, &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
		Status:            merr.Success(),
		Ids:               shardTestIDs(1),
		FieldsData:        []*schemapb.FieldData{shardTestField(1, 10), shardTestField(101, 42)},
		AllRetrieveCount:  1,
		FeatureBits:       1 << 1,
		ScannedTotalBytes: 20,
	}}))
	results, err := collector.Reduce(t.Context(), req, []frame.ShardPlan{plan})
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.True(t, results[0].GetHasMoreResult(), "a sibling's rows must not mask truncation")
	require.Equal(t, []int64{1}, results[0].GetIds().GetIntId().GetData())
	require.Equal(t, uint64((1<<1)|(1<<3)), results[0].GetFeatureBits())
	require.EqualValues(t, 12, results[0].GetScannedRemoteBytes())
	require.EqualValues(t, 60, results[0].GetScannedTotalBytes())
}

func TestShardScannerExplicitMVCCSurvivesShardRetry(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("explicit read frontiers survive failed attempts on both worker types", t, func() {
		id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
		fixed := &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}
		var attempts atomic.Int32
		var fail atomic.Bool
		fail.Store(true)
		planClient := &fakeQueryPlanClient{}
		service := &fakeViewQueryServiceClient{}
		mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, _ qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			attempts.Add(1)
			require.True(t, proto.Equal(fixed, req.GetQueryPlanMvcc()))
			plan := scanQueryPlan(id, qviews.NewQueryNode(1))
			plan.Mvcc = proto.Clone(req.GetQueryPlanMvcc()).(*viewpb.QueryPlanMVCC)
			plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			require.True(t, proto.Equal(fixed, req.Mvcc))
			require.Equal(t, legacyMVCCForNode(fixed, node), req.LegacyReq.MvccTimestamp)
			if node.NodeType() == qviews.NodeTypeQueryNode && fail.CompareAndSwap(true, false) {
				return nil, viewerror.NewViewInvalidated("retry")
			}
			return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}, nil
		}).Build()
		client := newShardScanner(ViewQueryClientConfig{MaxRetries: 3}, planClient, service, &scanResolver{vchannels: []string{id.VChannel}})
		req := &queryScanRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong}, MVCC: fixed}
		result, err := client.scanQuery(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 2, attempts.Load())
		require.True(t, proto.Equal(fixed, result.Plans[0].Mvcc))
		require.Zero(t, req.Req.MvccTimestamp)
	})
}

func TestShardScannerCostsPreserveZeroLatencyAndDoNotMutateInputs(t *testing.T) {
	setupTestReplicaRouting(t)
	first := &internalpb.CostAggregation{ServiceTime: 7, TotalNQ: 3, TotalRelatedDataSize: 10}
	result := mergeShardCosts([]*internalpb.CostAggregation{nil, first, {TotalRelatedDataSize: 20}})
	require.EqualValues(t, 7, result.ServiceTime)
	require.EqualValues(t, 3, result.TotalNQ)
	require.EqualValues(t, 30, result.TotalRelatedDataSize)
	require.EqualValues(t, 10, first.TotalRelatedDataSize)
}

func TestShardScannerBarrierMVCCSurvivesShardRetry(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("explicit read frontiers survive failed attempts on both worker types", t, func() {
		id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
		fixed := &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 100}
		var attempts atomic.Int32
		var fail atomic.Bool
		fail.Store(true)
		planClient := &fakeQueryPlanClient{}
		service := &fakeViewQueryServiceClient{}
		mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, _ qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			attempts.Add(1)
			require.EqualValues(t, 100, req.GetBarrierMvcc())
			plan := scanQueryPlan(id, qviews.NewQueryNode(1))
			plan.Mvcc = proto.Clone(fixed).(*viewpb.QueryPlanMVCC)
			plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, _ context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			require.True(t, proto.Equal(fixed, req.Mvcc))
			require.Equal(t, legacyMVCCForNode(fixed, node), req.LegacyReq.MvccTimestamp)
			if node.NodeType() == qviews.NodeTypeQueryNode && fail.CompareAndSwap(true, false) {
				return nil, viewerror.NewViewInvalidated("retry")
			}
			return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}, nil
		}).Build()
		client := newShardScanner(ViewQueryClientConfig{MaxRetries: 3}, planClient, service, &scanResolver{vchannels: []string{id.VChannel}})
		req := &queryScanRequest{Req: &internalpb.RetrieveRequest{CollectionID: 1, ConsistencyLevel: commonpb.ConsistencyLevel_Strong}, BarrierMVCC: 100}
		result, err := client.scanQuery(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 2, attempts.Load())
		require.True(t, proto.Equal(fixed, result.Plans[0].Mvcc))
		require.Zero(t, req.Req.MvccTimestamp)
	})
}

func TestShardScannerRetryDiscardsLateResultsAndRetainsEmptyShardSnapshot(t *testing.T) {
	setupTestReplicaRouting(t)
	mockey.PatchConvey("a failed shard is drained before replanning and only the successful snapshot survives", t, func() {
		id := qviews.ShardID{VChannel: "p_1v0", ReplicaID: 1}
		var attempts atomic.Int32
		started := make(chan struct{})
		planClient := &fakeQueryPlanClient{}
		service := &fakeViewQueryServiceClient{}
		mockey.Mock((*fakeQueryPlanClient).GetQueryPlan).To(func(_ *fakeQueryPlanClient, _ context.Context, _ qviews.ShardID, req *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
			attempt := attempts.Add(1)
			require.Equal(t, commonpb.ConsistencyLevel_Strong, req.GetConsistencyLevel())
			require.EqualValues(t, 3, req.GetLegacyRetrieveRequest().GetSchemaVersion())
			plan := scanQueryPlan(id, qviews.NewQueryNode(1))
			plan.Mvcc = &viewpb.QueryPlanMVCC{
				GrowingTimetick: uint64(attempt+1) * 100, TransformingTimetick: 90,
			}
			if attempt == 1 {
				plan.WorkNodes = append(plan.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
			}
			return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}, nil
		}).Build()
		mockey.Mock((*fakeViewQueryServiceClient).QueryOnView).To(func(_ *fakeViewQueryServiceClient, ctx context.Context, node qviews.WorkNode, _ *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
			if attempts.Load() == 1 {
				if node.NodeType() == qviews.NodeTypeStreamingNode {
					<-started
					return nil, viewerror.NewViewInvalidated("view replaced")
				}
				close(started)
				// A response already in flight may complete after its sibling fails.
				<-ctx.Done()
				return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{
					Status: merr.Success(), Ids: shardTestIDs(1), AllRetrieveCount: 1,
				}}, nil
			}
			return &viewpb.QueryOnViewResponse{LegacyResults: &internalpb.RetrieveResults{Status: merr.Success()}}, nil
		}).Build()
		client := newShardScanner(ViewQueryClientConfig{MaxRetries: 2}, planClient, service, &scanResolver{vchannels: []string{id.VChannel}})
		result, err := client.scanQuery(t.Context(), &queryScanRequest{
			Req: &internalpb.RetrieveRequest{CollectionID: 1, SchemaVersion: 3, ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
		})
		require.NoError(t, err)
		require.EqualValues(t, 2, attempts.Load())
		require.Len(t, result.Results, 1)
		require.Empty(t, result.Results[0].GetIds(), "the failed attempt's late result must be discarded")
		require.Zero(t, result.Results[0].GetAllRetrieveCount())
		require.EqualValues(t, 300, result.Results[0].GetMvccTimestamp())
		require.Len(t, result.Plans, 1, "empty results still carry the successful shard snapshot")
		require.EqualValues(t, 300, result.Plans[0].Mvcc.GetGrowingTimetick())
		require.EqualValues(t, 90, result.Plans[0].Mvcc.GetTransformingTimetick())
	})
}
