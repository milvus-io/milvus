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
			input.IsAdvanced = true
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
		info := &viewpb.SearchOptimizationInfo{SealedSegmentCount: 3, SealedSegmentRowCounts: []int64{0, 10, 200}, VectorDim: 128, IndexType: "HNSW"}
		metadata := &viewpb.QueryPlanClientOptimizeInfo{SearchOptimization: info}
		if hybrid {
			metadata = &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: []*viewpb.SearchOptimizationInfo{info, {}}}
		}
		response := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: proto.CloneOf(metadata)}}
		mirror := proto.CloneOf(plan)
		mirror.GetLegacySearchRequest().SerializedExprPlan = []byte("mirror expression")
		if hybrid {
			subs := mirror.GetLegacySearchRequest().SubReqs
			subs[0].PlaceholderGroup = nil
			subs[1].SerializedExprPlan = []byte("before")
		}
		wantMirror := proto.CloneOf(mirror)
		response.Mirror = &viewpb.MirrorExecution{Target: &viewpb.PlannedQuery{Plan: mirror}}
		OmitUnchangedQueryPayloads(response, original)
		require.True(t, response.GetPrimary().GetClientOptimizeInfo().GetReusedPayloads().GetSerializedExprPlan())
		require.False(t, response.GetMirror().GetTarget().GetClientOptimizeInfo().GetReusedPayloads().GetSerializedExprPlan())
		if hybrid {
			reuse := response.Mirror.Target.ClientOptimizeInfo.ReusedPayloads.SubRequests
			require.False(t, reuse[0].PlaceholderGroup)
			require.True(t, reuse[1].PlaceholderGroup)
			require.False(t, reuse[1].SerializedExprPlan)
		}
		require.Less(t, proto.Size(response), 512)
		wire, err := proto.Marshal(response)
		require.NoError(t, err)
		received := new(viewpb.GetQueryPlanResponse)
		require.NoError(t, proto.Unmarshal(wire, received))
		require.NoError(t, RestoreQueryPlanPayloads(received, original))
		require.True(t, proto.Equal(wantMirror, received.Mirror.Target.Plan))
		require.Equal(t, input.PlaceholderGroup, received.GetMirror().GetTarget().GetPlan().GetLegacySearchRequest().GetPlaceholderGroup())
		require.Equal(t, []byte("mirror expression"), received.GetMirror().GetTarget().GetPlan().GetLegacySearchRequest().GetSerializedExprPlan())
		require.Nil(t, received.GetMirror().GetTarget().GetClientOptimizeInfo().GetReusedPayloads())
		require.True(t, proto.Equal(want, received.GetPrimary().GetPlan().GetLegacySearchRequest()))
		require.True(t, proto.Equal(before, original))
		require.True(t, proto.Equal(metadata, received.GetPrimary().GetClientOptimizeInfo()))
		require.Nil(t, received.GetPrimary().GetClientOptimizeInfo().GetReusedPayloads())
	}
}

func TestMirrorOptimizedPayloadWireSize(t *testing.T) {
	input := &internalpb.SearchRequest{PlaceholderGroup: []byte("BM25 text"), SerializedExprPlan: []byte("original")}
	original := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}}
	optimized := &internalpb.SearchRequest{
		PlaceholderGroup:   bytes.Repeat([]byte{7}, 5<<19), // 2.5 MiB synthetic sparse payload.
		SerializedExprPlan: []byte("optimized"),
	}
	plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: optimized}}
	response := &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: plan}}
	single := proto.Size(response)
	response.Mirror = &viewpb.MirrorExecution{Target: proto.CloneOf(response.Primary)}
	duplicated := proto.Size(response)
	OmitUnchangedQueryPayloads(response, original)
	wire, err := proto.Marshal(response)
	require.NoError(t, err)
	t.Logf("single %d, duplicated %d, mirrored with reuse %d bytes", single, duplicated, len(wire))
	require.Greater(t, duplicated, 4<<20)
	require.Less(t, len(wire), single+128)
	require.GreaterOrEqual(t, len(wire), len(optimized.PlaceholderGroup))
	received := new(viewpb.GetQueryPlanResponse)
	require.NoError(t, proto.Unmarshal(wire, received))
	target := received.Mirror.Target
	require.Empty(t, target.Plan.GetLegacySearchRequest().PlaceholderGroup)
	require.True(t, target.ClientOptimizeInfo.ReusedPayloads.PlaceholderGroup)
	require.True(t, target.ClientOptimizeInfo.ReusedPayloads.SerializedExprPlan)
	require.NoError(t, RestoreQueryPlanPayloads(received, original))
	require.True(t, proto.Equal(plan, received.Primary.Plan))
	require.True(t, proto.Equal(plan, target.Plan))
	require.NotSame(t, received.Primary.Plan.GetLegacySearchRequest(), target.Plan.GetLegacySearchRequest())
	require.Nil(t, target.ClientOptimizeInfo.ReusedPayloads)
	require.Equal(t, []byte("BM25 text"), input.PlaceholderGroup)
}

func TestQueryPlanRetrievePayloadRoundTrip(t *testing.T) {
	input := &internalpb.RetrieveRequest{SerializedExprPlan: bytes.Repeat([]byte{1}, 1<<20)}
	original := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: input}}
	planned := func(expr []byte) *viewpb.PlannedQuery {
		return &viewpb.PlannedQuery{Plan: &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacyRetrieveRequest{
			LegacyRetrieveRequest: &internalpb.RetrieveRequest{SerializedExprPlan: expr},
		}}}
	}
	rewritten := []byte("rewritten")
	for _, tc := range []struct{ primary, mirror []byte }{
		{input.SerializedExprPlan, input.SerializedExprPlan},
		{rewritten, rewritten},
		{rewritten, nil},
		{nil, nil},
		{nil, rewritten},
	} {
		response := &viewpb.GetQueryPlanResponse{Primary: planned(tc.primary), Mirror: &viewpb.MirrorExecution{Target: planned(tc.mirror)}}
		OmitUnchangedQueryPayloads(response, original)
		wire, err := proto.Marshal(response)
		require.NoError(t, err)
		require.Less(t, len(wire), 64)
		received := new(viewpb.GetQueryPlanResponse)
		require.NoError(t, proto.Unmarshal(wire, received))
		require.Equal(t, len(tc.primary) > 0 && bytes.Equal(tc.primary, tc.mirror), received.Mirror.Target.ClientOptimizeInfo.ReusedPayloads.SerializedExprPlan)
		require.NoError(t, RestoreQueryPlanPayloads(received, original))
		require.Equal(t, tc.primary, received.Primary.Plan.GetLegacyRetrieveRequest().SerializedExprPlan)
		require.Equal(t, tc.mirror, received.Mirror.Target.Plan.GetLegacyRetrieveRequest().SerializedExprPlan)
	}
}

func TestInvalidQueryPlanSubrequestReuse(t *testing.T) {
	plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	info := &viewpb.QueryPlanClientOptimizeInfo{ReusedPayloads: &viewpb.QueryPayloadReuse{SubRequests: []*viewpb.QueryPayloadReuse{{}}}}
	for _, resp := range []*viewpb.GetQueryPlanResponse{{Primary: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: info}}, {Primary: &viewpb.PlannedQuery{Plan: plan}, Mirror: &viewpb.MirrorExecution{Target: &viewpb.PlannedQuery{Plan: plan, ClientOptimizeInfo: info}}}} {
		require.ErrorContains(t, RestoreQueryPlanPayloads(resp, &viewpb.GetQueryPlanRequest{}), "sub-search count")
	}
}
