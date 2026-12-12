package qviews

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestQueryPlanPayloadRoundTrip(t *testing.T) {
	for _, hybrid := range []bool{false, true} {
		input := &internalpb.SearchRequest{PlaceholderGroup: bytes.Repeat([]byte{7}, 1<<20), SerializedExprPlan: []byte("expression"), PartitionIDs: []int64{1}}
		if hybrid {
			input.SubReqs = []*internalpb.SubSearchRequest{
				{PlaceholderGroup: bytes.Repeat([]byte{3}, 1<<20), SerializedExprPlan: []byte("unchanged")},
				{PlaceholderGroup: []byte("BM25 input"), SerializedExprPlan: []byte("before")},
			}
		}
		original := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}}
		optimized := proto.Clone(input).(*internalpb.SearchRequest)
		optimized.PartitionIDs = []int64{1, 2}
		if hybrid {
			optimized.SubReqs[1].PlaceholderGroup = []byte("BM25 rewritten")
			optimized.SubReqs[1].SerializedExprPlan = nil // Explicit clearing must survive.
			optimized.SubReqs[1].Skip = true
		}
		want := proto.Clone(optimized)
		before := proto.Clone(original)
		plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: optimized}}
		info := &viewpb.SearchOptimizationInfo{SealedSegmentCount: 3, VectorDim: 128, IndexType: "HNSW"}
		response := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: &viewpb.QueryPlanClientOptimizeInfo{SearchOptimization: info}}}
		mirror := proto.CloneOf(plan)
		mirror.GetLegacySearchRequest().SerializedExprPlan = []byte("mirror expression")
		response.Mirror = &viewpb.MirrorExecution{Target: &viewpb.PlannedQuery{Plan: mirror}}
		OmitUnchangedQueryPayloads(response, original)
		require.True(t, response.GetPrimary().GetClientOptimizeInfo().GetReusedPayloads().GetSerializedExprPlan())
		require.False(t, response.GetMirror().GetTarget().GetClientOptimizeInfo().GetReusedPayloads().GetSerializedExprPlan())
		require.Less(t, proto.Size(response), 512)
		wire, err := proto.Marshal(response)
		require.NoError(t, err)
		received := new(viewpb.GetQueryPlanResponse)
		require.NoError(t, proto.Unmarshal(wire, received))
		require.NoError(t, RestoreQueryPlanPayloads(received, original))
		require.Equal(t, input.PlaceholderGroup, received.GetMirror().GetTarget().GetPlan().GetLegacySearchRequest().GetPlaceholderGroup())
		require.Equal(t, []byte("mirror expression"), received.GetMirror().GetTarget().GetPlan().GetLegacySearchRequest().GetSerializedExprPlan())
		require.Nil(t, received.GetMirror().GetTarget().GetClientOptimizeInfo().GetReusedPayloads())
		require.True(t, proto.Equal(want, received.GetPrimary().GetPlan().GetLegacySearchRequest()))
		require.True(t, proto.Equal(before, original))
		require.True(t, proto.Equal(info, received.GetPrimary().GetClientOptimizeInfo().GetSearchOptimization()))
		require.Nil(t, received.GetPrimary().GetClientOptimizeInfo().GetReusedPayloads())
	}
}

func TestQueryPlanRetrievePayloadRoundTrip(t *testing.T) {
	input := &internalpb.RetrieveRequest{SerializedExprPlan: bytes.Repeat([]byte{1}, 1<<20)}
	original := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: input}}
	for _, clear := range []bool{false, true} {
		optimized := proto.Clone(input).(*internalpb.RetrieveRequest)
		if clear {
			optimized.SerializedExprPlan = nil
		}
		want := proto.Clone(optimized)
		plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacyRetrieveRequest{LegacyRetrieveRequest: optimized}}
		response := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}
		OmitUnchangedQueryPayloads(response, original)
		require.Less(t, proto.Size(response), 64)
		require.NoError(t, RestoreQueryPlanPayloads(response, original))
		require.True(t, proto.Equal(want, plan.GetLegacyRetrieveRequest()))
	}
}

func TestInvalidQueryPlanSubrequestReuse(t *testing.T) {
	plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	info := &viewpb.QueryPlanClientOptimizeInfo{ReusedPayloads: &viewpb.QueryPayloadReuse{SubRequests: []*viewpb.QueryPayloadReuse{{}}}}
	for _, resp := range []*viewpb.GetQueryPlanResponse{{Primary: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: info}}, {Primary: &viewpb.PlannedQuery{Plan: plan}, Mirror: &viewpb.MirrorExecution{Target: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: info}}}} {
		require.ErrorContains(t, RestoreQueryPlanPayloads(resp, &viewpb.GetQueryPlanRequest{}), "sub-search count")
	}
}
