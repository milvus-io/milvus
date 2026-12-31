//go:build test && dynamic

package viewquery

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestBuildAndUpdateSubSearchRequest(t *testing.T) {
	parent := &internalpb.SearchRequest{
		CollectionID:            12,
		SchemaVersion:           3,
		OutputFieldsId:          []int64{13},
		MvccTimestamp:           14,
		IsAdvanced:              true,
		CollectionTtlTimestamps: 17,
		CollectSearchReadUsage:  true,
		SearchReadFieldIds:      []int64{23, 23},
	}
	sub := &internalpb.SubSearchRequest{
		Dsl:                "dsl",
		PlaceholderGroup:   []byte{1},
		SerializedExprPlan: []byte{2},
		Nq:                 3,
		PartitionIDs:       []int64{4},
		Topk:               5,
		Offset:             6,
		MetricType:         metric.IP,
		GroupByFieldId:     7,
		GroupSize:          8,
		FieldId:            9,
		IgnoreGrowing:      true,
		AnalyzerName:       "analyzer",
		SearchType:         internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
	}
	parent.SubReqs = []*internalpb.SubSearchRequest{sub}

	req, err := BuildSubSearchRequest(parent, sub)
	require.NoError(t, err)
	assert.False(t, req.GetIsAdvanced())
	assert.Nil(t, req.GetSubReqs())
	assert.Equal(t, parent.GetCollectionID(), req.GetCollectionID())
	assert.Equal(t, parent.GetSchemaVersion(), req.GetSchemaVersion())
	assert.Equal(t, parent.GetOutputFieldsId(), req.GetOutputFieldsId())
	assert.Equal(t, parent.GetMvccTimestamp(), req.GetMvccTimestamp())
	assert.Equal(t, parent.GetCollectionTtlTimestamps(), req.GetCollectionTtlTimestamps())
	assert.True(t, req.GetCollectSearchReadUsage())
	assert.Equal(t, parent.GetSearchReadFieldIds(), req.GetSearchReadFieldIds())
	req.SearchReadFieldIds[0] = 24
	assert.Equal(t, int64(23), parent.SearchReadFieldIds[0])
	assert.Equal(t, sub.GetPartitionIDs(), req.GetPartitionIDs())
	assert.Equal(t, sub.GetSerializedExprPlan(), req.GetSerializedExprPlan())
	assert.Equal(t, sub.GetPlaceholderGroup(), req.GetPlaceholderGroup())
	assert.Equal(t, sub.GetFieldId(), req.GetFieldId())
	assert.Equal(t, common.PkFilterNoPkFilter, req.GetPkFilter())

	req.PlaceholderGroup = []byte{20}
	req.SerializedExprPlan = []byte{21}
	req.PartitionIDs = []int64{22}
	req.MetricType = metric.BM25
	placeholder, plan, partitions := req.PlaceholderGroup, req.SerializedExprPlan, req.PartitionIDs
	require.NoError(t, UpdateSubSearchRequest(sub, req, true))
	assert.Same(t, &placeholder[0], &sub.PlaceholderGroup[0])
	assert.Same(t, &plan[0], &sub.SerializedExprPlan[0])
	assert.Same(t, &partitions[0], &sub.PartitionIDs[0])
	assert.Nil(t, req.PlaceholderGroup)
	assert.Nil(t, req.SerializedExprPlan)
	assert.Nil(t, req.PartitionIDs)
	assert.Equal(t, []byte{20}, sub.GetPlaceholderGroup())
	assert.Equal(t, []byte{21}, sub.GetSerializedExprPlan())
	assert.Equal(t, []int64{22}, sub.GetPartitionIDs())
	assert.Equal(t, metric.BM25, sub.GetMetricType())
	assert.True(t, sub.GetSkip())
}

func TestUpdateSubSearchRequestValidatesBeforeTransfer(t *testing.T) {
	sub := &internalpb.SubSearchRequest{PlaceholderGroup: []byte{1}}
	optimized := &internalpb.SearchRequest{PlaceholderGroup: []byte{2}, SerializedExprPlan: []byte{3}, PartitionIDs: []int64{4}}
	before := proto.Clone(optimized)
	require.ErrorIs(t, UpdateSubSearchRequest(nil, optimized, false), merr.ErrServiceInternal)
	require.True(t, proto.Equal(before, optimized))
	require.ErrorIs(t, UpdateSubSearchRequest(sub, nil, false), merr.ErrServiceInternal)
	require.Equal(t, []byte{1}, sub.PlaceholderGroup)
	require.NoError(t, UpdateSubSearchRequest(sub, &internalpb.SearchRequest{}, false))
	require.Nil(t, sub.PlaceholderGroup)
}

func TestBuildSubSearchRequestsIsolation(t *testing.T) {
	sub := &internalpb.SubSearchRequest{
		PartitionIDs:       []int64{1},
		PlaceholderGroup:   []byte{2},
		SerializedExprPlan: []byte{3},
	}
	parent := &internalpb.SearchRequest{
		Base:            &commonpb.MsgBase{MsgID: 10},
		OutputFieldsId:  []int64{4},
		GroupByFieldIds: []int64{5},
		IsAdvanced:      true,
		SubReqs:         []*internalpb.SubSearchRequest{sub, sub},
	}
	// Unknown fields must survive projection and remain caller-owned too.
	parent.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	before := proto.Clone(parent)
	requests, err := BuildSubSearchRequests(parent)
	require.NoError(t, err)
	require.Len(t, requests, 2)
	for _, req := range requests {
		assert.False(t, req.GetIsAdvanced())
		assert.Nil(t, req.GetSubReqs())
	}
	requests[0].PartitionIDs[0] = 10
	requests[0].PlaceholderGroup[0] = 20
	requests[0].SerializedExprPlan[0] = 30
	requests[0].OutputFieldsId[0] = 40
	requests[0].Base.MsgID = 100
	requests[0].GroupByFieldIds[0] = 50
	requests[0].ProtoReflect().GetUnknown()[2] = 2
	assert.True(t, proto.Equal(before, parent))
	assert.Equal(t, int64(10), requests[1].GetBase().GetMsgID())
	assert.Equal(t, []int64{5}, requests[1].GetGroupByFieldIds())
	assert.Equal(t, []byte{0xa0, 0x06, 0x01}, []byte(requests[1].ProtoReflect().GetUnknown()))
	assert.Equal(t, []int64{1}, sub.GetPartitionIDs())
	assert.Equal(t, []byte{2}, sub.GetPlaceholderGroup())
	assert.Equal(t, []byte{3}, sub.GetSerializedExprPlan())
	assert.Equal(t, []int64{4}, parent.GetOutputFieldsId())
	assert.Equal(t, sub.GetPartitionIDs(), requests[1].GetPartitionIDs())
	assert.Equal(t, sub.GetPlaceholderGroup(), requests[1].GetPlaceholderGroup())
	assert.Equal(t, sub.GetSerializedExprPlan(), requests[1].GetSerializedExprPlan())
	assert.Equal(t, parent.GetOutputFieldsId(), requests[1].GetOutputFieldsId())
	require.Len(t, parent.GetSubReqs(), 2)
	assert.True(t, parent.GetIsAdvanced())

	for _, req := range []*internalpb.SearchRequest{nil, {}, {SubReqs: []*internalpb.SubSearchRequest{nil}}} {
		requests, err := BuildSubSearchRequests(req)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.Nil(t, requests)
	}
}

func TestAssembleAdvancedSearchResults(t *testing.T) {
	firstData := &schemapb.SearchResultData{NumQueries: 2, TopK: 3, Topks: []int64{1, 0}}
	secondData := &schemapb.SearchResultData{NumQueries: 2, TopK: 4, Topks: []int64{0, 1}}
	result := assembleAdvancedSearchResults([]*internalpb.SearchResults{
		{
			MetricType:         metric.IP,
			NumQueries:         2,
			TopK:               3,
			ResultData:         firstData,
			ChannelsMvcc:       map[string]uint64{"channel-1": 10},
			CostAggregation:    &internalpb.CostAggregation{ResponseTime: 5, TotalRelatedDataSize: 100},
			FeatureBits:        1 << 2,
			ScannedRemoteBytes: 20,
			ScannedTotalBytes:  30,
		},
		{
			MetricType:         metric.BM25,
			NumQueries:         2,
			TopK:               4,
			ResultData:         secondData,
			ChannelsMvcc:       map[string]uint64{"channel-2": 11},
			CostAggregation:    &internalpb.CostAggregation{ResponseTime: 8, ServiceTime: 7, TotalRelatedDataSize: 200},
			IsTopkReduce:       true,
			IsRecallEvaluation: true,
			FeatureBits:        1 << 5,
			ScannedRemoteBytes: 40,
			ScannedTotalBytes:  50,
		},
	})

	assert.True(t, result.GetIsAdvanced())
	assert.True(t, merr.Ok(result.GetStatus()))
	assert.True(t, result.GetIsTopkReduce())
	assert.True(t, result.GetIsRecallEvaluation())
	assert.Equal(t, uint64((1<<2)|(1<<5)), result.GetFeatureBits())
	assert.Equal(t, map[string]uint64{"channel-1": 10, "channel-2": 11}, result.GetChannelsMvcc())
	assert.Equal(t, int64(60), result.GetScannedRemoteBytes())
	assert.Equal(t, int64(80), result.GetScannedTotalBytes())
	assert.Equal(t, int64(8), result.GetCostAggregation().GetResponseTime())
	assert.Equal(t, int64(7), result.GetCostAggregation().GetServiceTime())
	assert.Equal(t, int64(300), result.GetCostAggregation().GetTotalRelatedDataSize())
	require.Len(t, result.GetSubResults(), 2)
	assert.Equal(t, int64(0), result.GetSubResults()[0].GetReqIndex())
	assert.Same(t, firstData, result.GetSubResults()[0].GetResultData())
	assert.Equal(t, int64(1), result.GetSubResults()[1].GetReqIndex())
	assert.Same(t, secondData, result.GetSubResults()[1].GetResultData())

	withExplain := assembleAdvancedSearchResults([]*internalpb.SearchResults{
		{
			ResultData: firstData,
			Explain: &explainpb.ExecutionExplain{
				Group: &explainpb.ExplainSegmentGroup{
					Segments:       1,
					SealedSegments: 1,
					RowsTotal:      100,
					SegmentStats: []*explainpb.ExplainSegmentStats{
						{SegmentId: 1001, RowsTotal: 100, IsGrowing: false},
					},
				},
			},
		},
		{
			ResultData: secondData,
			Explain: &explainpb.ExecutionExplain{
				Group: &explainpb.ExplainSegmentGroup{
					Segments:        2,
					SealedSegments:  1,
					GrowingSegments: 1,
					RowsTotal:       150,
					SegmentStats: []*explainpb.ExplainSegmentStats{
						{SegmentId: 1001, RowsTotal: 100, IsGrowing: false},
						{SegmentId: 1002, RowsTotal: 50, IsGrowing: true},
					},
				},
			},
		},
	})
	require.NotNil(t, withExplain.GetExplain())
	assert.Equal(t, int64(2), withExplain.GetExplain().GetGroup().GetSegments())
	assert.Equal(t, int64(1), withExplain.GetExplain().GetGroup().GetSealedSegments())
	assert.Equal(t, int64(1), withExplain.GetExplain().GetGroup().GetGrowingSegments())
	assert.Equal(t, int64(150), withExplain.GetExplain().GetGroup().GetRowsTotal())
	assert.Empty(t, withExplain.GetExplain().GetGroup().GetSegmentStats())
	require.Len(t, withExplain.GetExplain().GetSubSearches(), 2)
	assert.Equal(t, int32(0), withExplain.GetExplain().GetSubSearches()[0].GetSubReqIndex())
	assert.Empty(t, withExplain.GetExplain().GetSubSearches()[0].GetGroup().GetSegmentStats())
	assert.Equal(t, int32(1), withExplain.GetExplain().GetSubSearches()[1].GetSubReqIndex())
	assert.Empty(t, withExplain.GetExplain().GetSubSearches()[1].GetGroup().GetSegmentStats())
}

func TestFrameworkAdvancedSearch(t *testing.T) {
	fixture := executiontest.NewSegments(t, 1, 24, executiontest.Options{SkipSearchReq: true})
	defer fixture.Cleanup()
	req := advancedSearchOnViewRequest(nil)
	for i, nq := range []int64{2, 25, 3, 7} {
		search, err := mock_segcore.GenQueryRequest(fixture.Collection.GetCCollection(), fixture.SegmentIDs, nq, 3, executiontest.CollectionID)
		require.NoError(t, err)
		req.LegacyReq.SubReqs = append(req.LegacyReq.SubReqs, &internalpb.SubSearchRequest{
			FieldId: int64(i + 1), PartitionIDs: []int64{int64(i + 1)}, Nq: nq, Topk: 3, MetricType: metric.L2,
			SerializedExprPlan: search.Req.SerializedExprPlan, PlaceholderGroup: search.Req.PlaceholderGroup, Skip: i == 1,
		})
	}
	req.LegacyReq.CollectionID = executiontest.CollectionID
	req.LegacyReq.CollectSearchReadUsage = true
	req.LegacyReq.Nq = 99
	var acquired []int64
	var released atomic.Int64
	var failField int64
	cause := viewerror.NewUnknownError("sub-search failed")
	server := newTestFramework(t, scopeProviderFunc(func(s ReadScope) (*OpenedReadScope, error) {
		field := s.PartitionIDs[0]
		acquired = append(acquired, field)
		if field == failField {
			return nil, cause
		}
		opened := emptyReadScope(s, func() { released.Add(1) })
		if field != 4 {
			opened.Pin = func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
				return sqscheduler.NewPinnedSegments(fixture.Collection, querypb.DataScope_Historical, typeutil.MaxTimestamp, s.ShardID.VChannel, []sqscheduler.PinnedSegment{{Segment: fixture.Segments[0]}}, func() { released.Add(1) }), nil
			}
		}
		return opened, nil
	}))
	collect := mockey.Mock(segments.CollectPlannedReadUsage).To(func(context.Context, []segments.Segment, []int64) (*internalpb.QueryReadUsage, error) {
		return &internalpb.QueryReadUsage{DataBytes: uint64(10 * acquired[len(acquired)-1])}, nil
	}).Build()
	defer collect.UnPatch()
	resp, err := server.SearchOnView(t.Context(), req)
	require.NoError(t, err)
	result := resp.GetLegacyResults()
	require.True(t, result.IsAdvanced)
	require.Len(t, result.SubResults, 4)
	require.Equal(t, []int64{1, 3, 4}, acquired)
	require.EqualValues(t, 3, released.Load())
	for i, sub := range result.SubResults {
		require.EqualValues(t, i, sub.ReqIndex)
		require.Equal(t, req.LegacyReq.SubReqs[i].Nq, sub.NumQueries)
		require.Equal(t, req.LegacyReq.SubReqs[i].MetricType, sub.MetricType)
		if i == 1 || i == 3 {
			require.Equal(t, make([]int64, sub.NumQueries), sub.ResultData.Topks)
		}
	}
	require.EqualValues(t, 110, result.GetSearchReadUsage().GetDataBytes())
	empty, err := EmptySearchResults(req.LegacyReq)
	require.NoError(t, err)
	require.Len(t, empty.SubResults, 4)
	require.NotNil(t, empty.SearchReadUsage)
	require.Zero(t, empty.SearchReadUsage.DataBytes)
	_, err = finishAdvancedSearch(req.LegacyReq, []*internalpb.SearchResults{{}})
	require.ErrorContains(t, err, "did not report read usage")
	failField = 3
	_, err = server.SearchOnView(t.Context(), req)
	require.Same(t, cause, err)
	require.EqualValues(t, 4, released.Load())
}

func advancedSearchOnViewRequest(subReqs []*internalpb.SubSearchRequest) *viewpb.SearchOnViewRequest {
	return &viewpb.SearchOnViewRequest{
		LegacyReq: &internalpb.SearchRequest{
			CollectionID: 10,
			IsAdvanced:   true,
			SubReqs:      subReqs,
		},
		ShardId: testShardID().IntoProto(),
		Version: testVersion().IntoProto(),
		Mvcc:    &viewpb.QueryPlanMVCC{GrowingTimetick: 101, TransformingTimetick: 99},
	}
}
