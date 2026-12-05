// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterquery

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type fakeHead struct {
	labels    []int64
	distances []float32
	err       error
	calls     int
	probeK    int64
}

func (h *fakeHead) Search(_ context.Context, _ []byte, _ int64, probeK int64) ([]int64, []float32, error) {
	h.calls++
	h.probeK = probeK
	return h.labels, h.distances, h.err
}

func routeFixture(t *testing.T, dtype schemapb.DataType, metric string) (*Binding, *internalpb.SearchRequest, []Segment) {
	width, kind := vectorLayout(dtype)
	value := make([]byte, width)
	switch dtype {
	case schemapb.DataType_FloatVector:
		binary.LittleEndian.PutUint32(value, math.Float32bits(1))
	case schemapb.DataType_Float16Vector:
		binary.LittleEndian.PutUint16(value, 0x3c00)
	case schemapb.DataType_BFloat16Vector:
		binary.LittleEndian.PutUint16(value, 0x3f80)
	}
	ph, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: kind, Values: [][]byte{value, value}}}})
	require.NoError(t, err)
	plan, err := proto.Marshal(&planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{FieldId: 101, QueryInfo: &planpb.QueryInfo{Topk: 1, SearchParams: "{}", MetricType: metric}}}})
	require.NoError(t, err)
	req := &internalpb.SearchRequest{CollectionID: 1, FieldId: 101, MetricType: metric, Nq: 2, Topk: 1, PlaceholderGroup: ph, SerializedExprPlan: plan}
	stats := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion: 1,
		Scope:         &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:       7,
		DataType:      dtype,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        metric,
				Dim:               1,
				ClusterIds:        []int64{111, 999999},
				ClusterGroupIds:   []int64{17, 29},
				CentroidsFile:     "centroids.bin",
				CentroidsFileSize: 44,
				HeadIndexFiles:    []string{"head.bin"},
				ClusterCountFile:  "counts.bin",
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
			},
		},
	}
	binding := &Binding{Snapshot: stats, Head: &fakeHead{labels: []int64{0, 1}, distances: []float32{0, 0}}}
	visible := []Segment{{ID: 11, Partition: 2, Group: 17, Rows: 50}, {ID: 12, Partition: 2, Group: 17, Rows: 60}, {ID: 13, Partition: 2, Group: 29, Rows: 70}, {ID: 14, Partition: 2, Rows: 80}}
	return binding, req, visible
}

func TestRouteStableIDsAndPinnedMembershipTypedMetrics(t *testing.T) {
	for _, dtype := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		for _, metric := range []string{"L2", "COSINE", "IP"} {
			t.Run(dtype.String()+metric, func(t *testing.T) {
				binding, req, visible := routeFixture(t, dtype, metric)
				hints := Route(context.Background(), []*Binding{binding}, req, visible)
				require.Len(t, hints, 3)
				require.Equal(t, []int64{111}, hints[11].Queries[0].ClusterIds)
				require.Equal(t, []int64{111}, hints[12].Queries[0].ClusterIds)
				require.Empty(t, hints[13].Queries[0].ClusterIds)
				require.True(t, hints[13].Queries[0].Present)
				require.Equal(t, []int64{999999}, hints[13].Queries[1].ClusterIds)
				require.Nil(t, hints[14]) // L1 remains ordinary.
				// Shuffle publishes a new member without changing the global R.
				newer := append(append([]Segment(nil), visible...), Segment{ID: 15, Partition: 2, Group: 17, Rows: 10})
				next := Route(context.Background(), []*Binding{binding}, req, newer)
				require.Equal(t, []int64{111}, next[15].Queries[0].ClusterIds)
				require.Nil(t, hints[15])
				require.Equal(t, hints[11].SnapshotVersion, next[15].SnapshotVersion)
				require.Equal(t, 2, binding.Head.(*fakeHead).calls)
			})
		}
	}
}

func TestRouteUnclusteredFastPathDoesNotCopyQueryTensor(t *testing.T) {
	binding, req, visible := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	ctx := context.Background()
	allocations := testing.AllocsPerRun(100, func() {
		Route(ctx, nil, req, visible)
	})
	require.Zero(t, allocations, "ordinary searches must not decode or copy their query tensor")
	bindings := []*Binding{binding}
	allocations = testing.AllocsPerRun(100, func() {
		Route(ctx, bindings, req, nil)
	})
	require.Zero(t, allocations)
	require.Zero(t, binding.Head.(*fakeHead).calls)
}

func TestRouteInvalidProbeFallsBackPerQuery(t *testing.T) {
	binding, req, visible := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	for _, head := range []*fakeHead{
		{labels: []int64{5, 1}, distances: []float32{0, 0}},
		{labels: []int64{-1, 1}, distances: []float32{0, 0}},
		{labels: []int64{0, 1}, distances: []float32{float32(math.NaN()), 0}},
	} {
		binding.Head = head
		hints := Route(context.Background(), []*Binding{binding}, req, visible)
		require.Nil(t, hints[11].Queries[0])
		require.True(t, hints[11].Queries[1].Present)
		require.False(t, Empty(hints[11], 2))
	}
	binding.Head = &fakeHead{err: errors.New("unavailable")}
	require.Empty(t, Route(context.Background(), []*Binding{binding}, req, visible))
	binding.Head = &fakeHead{labels: []int64{0}, distances: []float32{0}}
	require.Empty(t, Route(context.Background(), []*Binding{binding}, req, visible))
}

func TestRouteZeroCosineAndMetricMismatchFallback(t *testing.T) {
	binding, req, visible := routeFixture(t, schemapb.DataType_FloatVector, "COSINE")
	var ph commonpb.PlaceholderGroup
	require.NoError(t, proto.Unmarshal(req.PlaceholderGroup, &ph))
	ph.Placeholders[0].Values[0] = []byte{0, 0, 0, 0}
	req.PlaceholderGroup, _ = proto.Marshal(&ph)
	// Only the second row can be sent to the native head.
	binding.Head = &fakeHead{labels: []int64{1}, distances: []float32{0}}
	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.NotNil(t, hints[11])
	require.Nil(t, hints[11].Queries[0])
	require.True(t, hints[11].Queries[1].Present)
	req.MetricType = "L2"
	require.Empty(t, Route(context.Background(), []*Binding{binding}, req, visible))
}

func TestRouteUsesPlanMetricWhenRPCMetricIsEmpty(t *testing.T) {
	binding, req, visible := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	req.MetricType = ""
	require.Len(t, Route(context.Background(), []*Binding{binding}, req, visible), 3)
}

func TestRouteUsesRequestTopKPerScope(t *testing.T) {
	small, req, _ := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	large, _, _ := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	large.Snapshot.Scope.PartitionId = 3
	large.Snapshot.GetVector().ClusterIds = []int64{31, 32, 33, 34, 35}
	large.Snapshot.GetVector().ClusterGroupIds = []int64{17, 17, 29, 29, 29}
	head := &fakeHead{labels: []int64{0, 1, 2, 3}, distances: []float32{0, 1, 0, 1}}
	large.Head = head
	req.Topk = 2
	visible := []Segment{{ID: 11, Partition: 2, Group: 17, Rows: 10}, {ID: 12, Partition: 3, Group: 17, Rows: 10}, {ID: 13, Partition: 3, Group: 29, Rows: 10}}
	hints := Route(context.Background(), []*Binding{small, large}, req, visible)
	require.Zero(t, small.Head.(*fakeHead).calls)
	require.Nil(t, hints[11])
	require.Equal(t, req.Topk, head.probeK)
	require.Equal(t, []int64{31, 32}, hints[12].Queries[0].ClusterIds)
	require.Equal(t, []int64{33, 34}, hints[13].Queries[1].ClusterIds)
	req.Topk = 6
	require.Empty(t, Route(context.Background(), []*Binding{small, large}, req, visible))
	require.Equal(t, 1, head.calls)
}

func TestRouteBoundsHeadResultAllocationBeforeProbe(t *testing.T) {
	binding, req, visible := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	binding.Snapshot.GetVector().ClusterIds = make([]int64, 2050)
	binding.Snapshot.GetVector().ClusterGroupIds = make([]int64, 2050)
	for i := range binding.Snapshot.GetVector().ClusterIds {
		binding.Snapshot.GetVector().ClusterIds[i] = int64(i + 1)
		binding.Snapshot.GetVector().ClusterGroupIds[i] = 17
	}
	var ph commonpb.PlaceholderGroup
	require.NoError(t, proto.Unmarshal(req.PlaceholderGroup, &ph))
	value := ph.Placeholders[0].Values[0]
	req.Nq, req.Topk = 1024, 1025
	ph.Placeholders[0].Values = make([][]byte, req.Nq)
	for i := range ph.Placeholders[0].Values {
		ph.Placeholders[0].Values[i] = value
	}
	req.PlaceholderGroup, _ = proto.Marshal(&ph)
	require.Empty(t, Route(context.Background(), []*Binding{binding}, req, visible))
	require.Zero(t, binding.Head.(*fakeHead).calls)
}

func TestRouteUnsupportedModesDoNotProbe(t *testing.T) {
	for _, mode := range []string{"advanced", "iterator", "group by", "range", "iterative filter", "iterative filter params", "field", "dimension", "dtype", "nonpositive topK"} {
		t.Run(mode, func(t *testing.T) {
			binding, req, visible := routeFixture(t, schemapb.DataType_FloatVector, "L2")
			var plan planpb.PlanNode
			require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
			switch mode {
			case "advanced":
				req.IsAdvanced = true
			case "iterator":
				req.IsIterator = true
			case "group by":
				plan.GetVectorAnns().QueryInfo.GroupByFieldId = 102
			case "range":
				plan.GetVectorAnns().QueryInfo.SearchParams = `{"radius":1}`
			case "iterative filter":
				plan.GetVectorAnns().QueryInfo.Hints = "iterative_filter"
			case "iterative filter params":
				plan.GetVectorAnns().QueryInfo.SearchParams = `{"hints":"iterative_filter"}`
			case "field":
				req.FieldId = 102
			case "dimension":
				binding.Snapshot.GetVector().Dim = 2
			case "dtype":
				binding.Snapshot.DataType = schemapb.DataType_Float16Vector
			case "nonpositive topK":
				req.Topk = 0
			}
			req.SerializedExprPlan, _ = proto.Marshal(&plan)
			require.Empty(t, Route(context.Background(), []*Binding{binding}, req, visible))
			require.Zero(t, binding.Head.(*fakeHead).calls)
		})
	}
}

func TestRouteProbeRatioPredicatesEmptySearchParamsAndRowGuard(t *testing.T) {
	// Empty search_params ("") behaves identically to "{}" and uses probeRatio * K (ceil(0.10 * 100) = 10 > topK=2).
	binding, req, _ := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	binding.Snapshot.GetVector().ClusterIds = make([]int64, 100)
	binding.Snapshot.GetVector().ClusterGroupIds = make([]int64, 100)
	for i := range 100 {
		binding.Snapshot.GetVector().ClusterIds[i] = int64(1000 + i)
		binding.Snapshot.GetVector().ClusterGroupIds[i] = int64(17 + (i % 2))
	}
	head := &fakeHead{
		labels:    make([]int64, 20),
		distances: make([]float32, 20),
	}
	for i := range head.labels {
		head.labels[i] = int64((i % 5) * 2) // even offsets -> group 17
	}
	binding.Head = head
	req.Topk = 2
	var plan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
	plan.GetVectorAnns().QueryInfo.Topk = 2
	plan.GetVectorAnns().QueryInfo.SearchParams = ""
	req.SerializedExprPlan, _ = proto.Marshal(&plan)

	visible := []Segment{
		{ID: 11, Partition: 2, Group: 17, Rows: 50},
		{ID: 12, Partition: 2, Group: 18, Rows: 50},
	}
	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hints, 2)
	require.EqualValues(t, 10, head.probeK, "default probeK must scale as ceil(probeRatio * K)")
	require.NotEmpty(t, hints[11].Queries[0].ClusterIds)
	require.Empty(t, hints[12].Queries[0].ClusterIds)

	// Offset increases QueryInfo.Topk above req.Topk: probeK honors max(req.Topk, QueryInfo.Topk).
	plan.GetVectorAnns().QueryInfo.Topk = 25
	req.SerializedExprPlan, _ = proto.Marshal(&plan)
	head.labels = make([]int64, 50)
	head.distances = make([]float32, 50)
	for i := range head.labels {
		head.labels[i] = int64((i % 10) * 2)
	}
	hints = Route(context.Background(), []*Binding{binding}, req, visible)
	require.EqualValues(t, 25, head.probeK)
	require.Len(t, hints, 2)

	// Row-count guard: if probed groups hold fewer rows (15) than QueryInfo.Topk (25) while partition holds 115 rows, fall back.
	skewed := []Segment{
		{ID: 11, Partition: 2, Group: 17, Rows: 15},
		{ID: 12, Partition: 2, Group: 18, Rows: 100},
	}
	require.Empty(t, Route(context.Background(), []*Binding{binding}, req, skewed))

	// Strategy A: scalar filter predicates are routed via cluster head (relies on MCCC guardrail).
	plan.GetVectorAnns().Predicates = &planpb.Expr{}
	req.SerializedExprPlan, _ = proto.Marshal(&plan)
	callsBefore := head.calls
	require.Len(t, Route(context.Background(), []*Binding{binding}, req, visible), 2)
	require.Equal(t, callsBefore+1, head.calls)

	// FLAT index_type in search_params bypasses head routing.
	plan.GetVectorAnns().Predicates = nil
	plan.GetVectorAnns().QueryInfo.SearchParams = `{"index_type":"FLAT"}`
	req.SerializedExprPlan, _ = proto.Marshal(&plan)
	callsBeforeFlat := head.calls
	require.Empty(t, Route(context.Background(), []*Binding{binding}, req, visible))
	require.Equal(t, callsBeforeFlat, head.calls)
}

func TestRouteMCCCZeroRowSkipAndDoublingGuardrail(t *testing.T) {
	binding, req, _ := routeFixture(t, schemapb.DataType_FloatVector, "L2")
	vec := binding.Snapshot.GetVector()
	vec.ClusterIds = []int64{10, 20, 30, 40, 50, 60}
	vec.ClusterGroupIds = []int64{17, 17, 17, 29, 29, 29}
	// Cluster 0 has 0 live rows; cluster 1 has 2 rows; clusters 2..5 have 10 rows each.
	binding.ClusterCounts = []int64{0, 2, 10, 10, 10, 10}

	req.Nq = 1
	req.Topk = 5
	var ph commonpb.PlaceholderGroup
	require.NoError(t, proto.Unmarshal(req.PlaceholderGroup, &ph))
	ph.Placeholders[0].Values = ph.Placeholders[0].Values[:1]
	req.PlaceholderGroup, _ = proto.Marshal(&ph)
	var plan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(req.SerializedExprPlan, &plan))
	plan.GetVectorAnns().QueryInfo.Topk = 5
	req.SerializedExprPlan, _ = proto.Marshal(&plan)

	// Head returns [0, 1] on probeK<=2 (only 2 live rows < topK=5), triggering doubling to probeK=4 which returns [0, 1, 2, 3].
	dynamicHead := &dynamicProbeHead{
		responses: map[int64][]int64{
			2: {0, 1},
			4: {0, 1, 2, 3},
			5: {0, 1, 2, 3, 4},
			6: {0, 1, 2, 3, 4, 5},
		},
	}
	binding.Head = dynamicHead
	visible := []Segment{
		{ID: 11, Partition: 2, Group: 17, Rows: 12},
		{ID: 12, Partition: 2, Group: 29, Rows: 30},
	}
	hints := Route(context.Background(), []*Binding{binding}, req, visible)
	require.Len(t, hints, 2)
	// Cluster 0 (MCCC=0) must be omitted from hints even though Head returned it!
	require.NotContains(t, hints[11].Queries[0].ClusterIds, int64(10))
	require.Contains(t, hints[11].Queries[0].ClusterIds, int64(20))
	require.Contains(t, hints[11].Queries[0].ClusterIds, int64(30))
}

type dynamicProbeHead struct {
	responses map[int64][]int64
	calls     int
}

func (h *dynamicProbeHead) Search(_ context.Context, _ []byte, _ int64, probeK int64) ([]int64, []float32, error) {
	h.calls++
	labels, ok := h.responses[probeK]
	if !ok {
		labels = make([]int64, probeK)
		for i := range labels {
			labels[i] = int64(i)
		}
	}
	return labels, make([]float32, len(labels)), nil
}
