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
		plan := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: optimized}}
		info := &viewpb.SearchOptimizationInfo{SealedSegmentCount: 3, SealedSegmentRowCounts: []int64{0, 10, 200}, VectorDim: 128, IndexType: "HNSW"}
		metadata := &viewpb.QueryPlanClientOptimizeInfo{SearchOptimization: info}
		if hybrid {
			metadata = &viewpb.QueryPlanClientOptimizeInfo{SubSearchOptimizations: []*viewpb.SearchOptimizationInfo{info, {}}}
		}
		plan.ClientOptimizeInfo = proto.CloneOf(metadata)
		mirror := proto.CloneOf(plan)
		mirror.GetLegacySearchRequest().SerializedExprPlan = []byte("mirror expression")
		if hybrid {
			subs := mirror.GetLegacySearchRequest().SubReqs
			subs[0].PlaceholderGroup = nil
			subs[1].SerializedExprPlan = []byte("before")
		}
		wantMirror := proto.CloneOf(mirror.GetLegacySearchRequest())
		response := payloadResponse(plan, mirror)
		OmitUnchangedQueryPayloads(response, original)
		require.True(t, response.Groups[0].GetClientOptimizeInfo().GetReusedPayloads().GetSerializedExprPlan())
		require.False(t, response.Groups[1].GetClientOptimizeInfo().GetReusedPayloads().GetSerializedExprPlan())
		if hybrid {
			reuse := response.Groups[1].ClientOptimizeInfo.ReusedPayloads.SubRequests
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
		require.True(t, proto.Equal(wantMirror, received.Groups[1].GetLegacySearchRequest()))
		require.Equal(t, input.PlaceholderGroup, received.Groups[1].GetLegacySearchRequest().GetPlaceholderGroup())
		require.Equal(t, []byte("mirror expression"), received.Groups[1].GetLegacySearchRequest().GetSerializedExprPlan())
		require.Nil(t, received.Groups[1].GetClientOptimizeInfo().GetReusedPayloads())
		require.True(t, proto.Equal(want, received.Groups[0].GetLegacySearchRequest()))
		require.True(t, proto.Equal(before, original))
		require.True(t, proto.Equal(metadata, received.Groups[0].GetClientOptimizeInfo()))
		require.Nil(t, received.Groups[0].GetClientOptimizeInfo().GetReusedPayloads())
	}
}

func TestMirrorOptimizedPayloadWireSize(t *testing.T) {
	input := &internalpb.SearchRequest{PlaceholderGroup: []byte("BM25 text"), SerializedExprPlan: []byte("original")}
	original := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}}
	optimized := &internalpb.SearchRequest{
		PlaceholderGroup:   bytes.Repeat([]byte{7}, 5<<19), // 2.5 MiB synthetic sparse payload.
		SerializedExprPlan: []byte("optimized"),
	}
	plan := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: optimized}}
	response := payloadResponse(plan)
	single := proto.Size(response)
	response = payloadResponse(plan, proto.CloneOf(plan))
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
	target := received.Groups[1]
	require.Empty(t, target.GetLegacySearchRequest().PlaceholderGroup)
	require.True(t, target.ClientOptimizeInfo.ReusedPayloads.PlaceholderGroup)
	require.True(t, target.ClientOptimizeInfo.ReusedPayloads.SerializedExprPlan)
	require.NoError(t, RestoreQueryPlanPayloads(received, original))
	require.True(t, proto.Equal(plan.GetLegacySearchRequest(), received.Groups[0].GetLegacySearchRequest()))
	require.True(t, proto.Equal(plan.GetLegacySearchRequest(), target.GetLegacySearchRequest()))
	require.NotSame(t, received.Groups[0].GetLegacySearchRequest(), target.GetLegacySearchRequest())
	require.Nil(t, target.ClientOptimizeInfo.ReusedPayloads)
	require.Equal(t, []byte("BM25 text"), input.PlaceholderGroup)
}

func TestQueryPlanRetrievePayloadRoundTrip(t *testing.T) {
	input := &internalpb.RetrieveRequest{SerializedExprPlan: bytes.Repeat([]byte{1}, 1<<20)}
	original := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: input}}
	planned := func(expr []byte) *viewpb.QueryPlanGroup {
		return &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacyRetrieveRequest{
			LegacyRetrieveRequest: &internalpb.RetrieveRequest{SerializedExprPlan: expr},
		}}
	}
	rewritten := []byte("rewritten")
	for _, tc := range []struct{ primary, mirror []byte }{
		{input.SerializedExprPlan, input.SerializedExprPlan},
		{rewritten, rewritten},
		{rewritten, nil},
		{nil, nil},
		{nil, rewritten},
	} {
		response := payloadResponse(planned(tc.primary), planned(tc.mirror))
		OmitUnchangedQueryPayloads(response, original)
		wire, err := proto.Marshal(response)
		require.NoError(t, err)
		require.Less(t, len(wire), 64)
		received := new(viewpb.GetQueryPlanResponse)
		require.NoError(t, proto.Unmarshal(wire, received))
		require.Equal(t, len(tc.primary) > 0 && bytes.Equal(tc.primary, tc.mirror), received.Groups[1].ClientOptimizeInfo.ReusedPayloads.SerializedExprPlan)
		require.NoError(t, RestoreQueryPlanPayloads(received, original))
		require.Equal(t, tc.primary, received.Groups[0].GetLegacyRetrieveRequest().SerializedExprPlan)
		require.Equal(t, tc.mirror, received.Groups[1].GetLegacyRetrieveRequest().SerializedExprPlan)
	}
}

func TestInvalidQueryPlanSubrequestReuse(t *testing.T) {
	plan := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	info := &viewpb.QueryPlanClientOptimizeInfo{ReusedPayloads: &viewpb.QueryPayloadReuse{SubRequests: []*viewpb.QueryPayloadReuse{{}}}}
	orig := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}}
	plan.ClientOptimizeInfo = info
	require.ErrorContains(t, RestoreQueryPlanPayloads(payloadResponse(plan), orig), "sub-search count")
	info.ReusedPayloads = &viewpb.QueryPayloadReuse{PlaceholderGroup: true}
	require.Error(t, RestoreQueryPlanPayloads(payloadResponse(plan), orig))
	require.Error(t, RestoreQueryPlanPayloads(nil, orig))
	require.Error(t, RestoreQueryPlanPayloads(payloadResponse(plan), nil))
}

func payloadResponse(groups ...*viewpb.QueryPlanGroup) *viewpb.GetQueryPlanResponse {
	for i, g := range groups {
		g.DataVersion = &viewpb.DataVersion{StreamingVersion: int64(2 - i)}
		g.Routes = []*viewpb.ReplicaRoute{{ReplicaId: 1}}
	}
	return &viewpb.GetQueryPlanResponse{Mvcc: &viewpb.QueryPlanMVCC{}, Groups: groups}
}

func TestRestoreGroupContract(t *testing.T) {
	stats := &viewpb.StatisticsRequest{PartitionIds: []int64{1}}
	req := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: stats}}
	group := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_StatisticsRequest{StatisticsRequest: stats}, GrowingInlineResponse: &viewpb.GrowingInlineResponse{Response: &viewpb.GrowingInlineResponse_StatisticsResponse{StatisticsResponse: &viewpb.StatisticsOnViewResponse{}}}}
	valid := payloadResponse(group, proto.CloneOf(group))
	OmitUnchangedQueryPayloads(valid, req)
	data, err := proto.Marshal(valid)
	require.NoError(t, err)
	decoded := new(viewpb.GetQueryPlanResponse)
	require.NoError(t, proto.Unmarshal(data, decoded))
	require.NoError(t, RestoreQueryPlanPayloads(decoded, req))
	for _, mutate := range []func(*viewpb.GetQueryPlanResponse){
		func(r *viewpb.GetQueryPlanResponse) { r.Mvcc = nil },
		func(r *viewpb.GetQueryPlanResponse) { r.Groups = nil },
		func(r *viewpb.GetQueryPlanResponse) { r.Groups[1].LoadInfoVersion++ },
		func(r *viewpb.GetQueryPlanResponse) { r.Groups[1].DataVersion = r.Groups[0].DataVersion },
		func(r *viewpb.GetQueryPlanResponse) { r.Groups[0].Routes = nil },
		func(r *viewpb.GetQueryPlanResponse) { r.Groups[1].GrowingInlineResponse = nil },
		func(r *viewpb.GetQueryPlanResponse) { r.Groups[1].Request = nil },
		func(r *viewpb.GetQueryPlanResponse) {
			r.Groups[1].Request = &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{}}
		},
	} {
		bad := proto.CloneOf(valid)
		mutate(bad)
		require.Error(t, RestoreQueryPlanPayloads(bad, req))
	}
	input := &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{Skip: true}, {Skip: true}}}
	req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}
	first := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: proto.CloneOf(input)}}
	both := payloadResponse(first, proto.CloneOf(first))
	OmitUnchangedQueryPayloads(both, req)
	require.NoError(t, RestoreQueryPlanPayloads(both, req))
	require.True(t, proto.Equal(input, both.Groups[1].GetLegacySearchRequest()))
	both.Groups[1].GetLegacySearchRequest().SubReqs[0].Skip = false
	require.Error(t, RestoreQueryPlanPayloads(both, req))
}

func TestHybridPayloadPreservesSkippedSlotAndRejectsCountChange(t *testing.T) {
	input := &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PlaceholderGroup: []byte("vector")}}}
	req := &viewpb.GetQueryPlanRequest{Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: input}}
	planned := proto.CloneOf(input)
	planned.SubReqs[0] = nil
	group := &viewpb.QueryPlanGroup{Request: &viewpb.QueryPlanGroup_LegacySearchRequest{LegacySearchRequest: planned}}
	resp := payloadResponse(group)
	OmitUnchangedQueryPayloads(resp, req)
	require.NoError(t, RestoreQueryPlanPayloads(resp, req))
	require.True(t, planned.SubReqs[0].GetSkip())
	require.Empty(t, planned.SubReqs[0].PlaceholderGroup)
	planned.SubReqs = nil
	OmitUnchangedQueryPayloads(resp, req)
	require.ErrorContains(t, RestoreQueryPlanPayloads(resp, req), "sub-search count")
}
