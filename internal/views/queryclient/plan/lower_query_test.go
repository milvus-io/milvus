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

package plan

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func queryRows() *internalpb.RetrieveResults {
	return &internalpb.RetrieveResults{
		Status: merr.Success(), Ids: ids(1, 2, 3),
		FieldsData:  []*schemapb.FieldData{longs(100, 1, 2, 3), longs(101, 30, 10, 20), longs(common.TimeStampField, 1, 1, 1)},
		FeatureBits: 7, ScannedTotalBytes: 10, AllRetrieveCount: 3,
		CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 12}},
	}
}

func scalarScan() LogicalScalarScan {
	return LogicalScalarScan{
		CollectionID: 42, Schema: schema(), Purpose: frame.QueryOrdinary, Public: true, Limit: 1, Offset: 1, ReduceType: reduce.IReduceNoOrder,
		OutputFieldIDs: []int64{100, 101}, PartitionIDs: []int64{8},
	}
}

func queryProject(input LogicalID) LogicalProject {
	return LogicalProject{
		Input: input, HasWire: true, OutputFieldIDs: []int64{100, 101}, Schema: schema(), ComplementFields: true,
		QueryWire: frame.QueryWireSpec{CollectionName: "items", PrimaryFieldName: "pk", OutputFields: []string{"pk", "value"}},
	}
}

func TestLowerQueryPage(t *testing.T) {
	for _, tc := range []struct {
		name                                                       string
		stream, ordered, slice, collect, retained, bound, complete bool
	}{
		{name: "plain"},
		{name: "stream", stream: true},
		{name: "order", ordered: true, slice: true},
		{name: "explicit slice", slice: true},
		{name: "metered", collect: true},
		{name: "retained flag", retained: true},
		{name: "empty retained binding", bound: true},
		{name: "require complete", complete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testEnv()
			e.EnableReduceStream = tc.stream || tc.collect || tc.retained || tc.bound || tc.complete
			if tc.bound {
				e.Binding.RetainedPlans = []frame.ShardPlan{}
			}
			var b LogicalBuilder
			s := scalarScan()
			s.CollectReadUsage = tc.collect
			s.HasRetainedPlans = tc.retained
			s.RequireComplete = tc.complete
			in := b.Add(s)
			if tc.ordered {
				order := nodes.OrderSpec{Fields: []*orderby.OrderByField{orderby.NewOrderByField(101, "value", schemapb.DataType_Int64)}}
				in = b.Add(LogicalSort{Input: in, QueryOrder: order, TopK: 2})
			}
			if tc.slice {
				in = b.Add(LogicalSlice{Input: in, Limit: 1, Offset: 1})
			}
			project := queryProject(in)
			project.QueryRemap = tc.ordered
			g := build(t, &b, b.Add(project))
			raw := queryRows()
			before := proto.CloneOf(raw)
			wires := 0
			e.OnReduced = func() { wires++ }
			hits := 0
			e.OnCompleteShard = func(n, _, _ int64) { hits += int(n) }
			if tc.stream {
				defer mockey.Mock((*scanRuntime).QueryStream).To(func(_ *scanRuntime, ctx context.Context, p frame.CompiledQueryPlan, consume func(context.Context, *frame.QueryStreamHandle) (*frame.QueryBatch, error)) (*frame.QueryBatch, error) {
					assert.Same(t, e.Binding, p.Binding)
					assert.EqualValues(t, 2, p.Request.Limit)
					return consume(ctx, &frame.QueryStreamHandle{Stream: &testStream[*internalpb.RetrieveResults]{chunks: []*internalpb.RetrieveResults{raw}}})
				}).Build().UnPatch()
			} else {
				defer mockey.Mock((*scanRuntime).QueryBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
					assert.Same(t, e.Binding, p.Binding)
					assert.True(t, p.Public)
					assert.Equal(t, []int64{8}, p.Request.PartitionIDs)
					assert.Equal(t, tc.collect, p.Request.CollectQueryReadUsage)
					return []*internalpb.RetrieveResults{raw}, nil, nil
				}).Build().UnPatch()
			}
			run := runGraph(t, g, e)
			r := run.Outputs[0].(*frame.QueryResponse)
			require.True(t, proto.Equal(before, raw))
			require.Equal(t, 1, wires)
			require.Equal(t, run.Cost, r.ScanCost)
			require.Equal(t, "items", r.Result.CollectionName)
			require.Len(t, r.Result.FieldsData, 2)
			require.Equal(t, dag.Done, event(t, run.Trace, "complement_fields").Status)
			require.Equal(t, "value", r.Result.FieldsData[1].FieldName)
			want := []int64{10}
			if tc.ordered {
				want = []int64{20}
				require.Equal(t, dag.Done, event(t, run.Trace, queryutil.OpConcatAndCheckPK).Status)
				require.Equal(t, dag.Done, event(t, run.Trace, queryutil.OpRemap).Status)
			}
			require.Equal(t, want, r.Result.FieldsData[1].GetScalars().GetLongData().GetData())
			if tc.complete {
				require.Equal(t, 3, hits)
			}
			if tc.collect {
				require.EqualValues(t, 12, r.ReadUsage.DataBytes)
			}
			if tc.bound {
				require.NotNil(t, r.Plans)
			}
		})
	}
}

func TestLowerDelete(t *testing.T) {
	e := testEnv()
	e.EnableReduceStream = true
	var b LogicalBuilder
	s := scalarScan()
	s.Purpose = frame.QueryDML
	s.RequireComplete = true
	s.CompletePurpose = "complex delete"
	q := b.Add(s)
	output := b.Add(LogicalProject{Input: q, IsDelete: true})
	source := &internalpb.RetrieveResults{Ids: ids(1, 3), AllRetrieveCount: 2, ScannedRemoteBytes: 5, ScannedTotalBytes: 11}
	defer mockey.Mock((*scanRuntime).QueryBatch).Return([]*internalpb.RetrieveResults{source}, nil, nil).Build().UnPatch()
	var notified [][3]int64
	e.OnCompleteShard = func(count, remote, total int64) {
		notified = append(notified, [3]int64{count, remote, total})
	}
	lowered := lower(t, build(t, &b, output), e)
	run, err := e.Executor.Run(t.Context(), lowered.Graph)
	require.NoError(t, err)
	result, err := dag.MustRead(run, lowered.Outputs[0].Delete)
	require.NoError(t, err)
	require.Equal(t, frame.QueryDML, result.Purpose)
	require.Same(t, source, result.Results[0])
	require.Equal(t, [][3]int64{{2, 5, 11}}, notified)
	require.Len(t, run.Trace.Events, 2)
	source.HasMoreResult = true
	_, err = e.Executor.Run(t.Context(), lowered.Graph)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "complex delete")
	require.Equal(t, [][3]int64{{2, 5, 11}}, notified)
}

func queryGroup(t *testing.T, percentile bool) nodes.GroupSpec {
	t.Helper()
	name := "avg(value)"
	aggs, err := agg.NewAggregate("avg", 101, name, schemapb.DataType_Int64)
	require.NoError(t, err)
	if percentile {
		name = "percentile_cont(value, 0.5)"
		median, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
		require.NoError(t, err)
		aggs = []agg.AggregateBase{median}
	}
	output, err := agg.NewAggregationFieldMap([]string{name, "pk"}, []string{"pk"}, aggs)
	require.NoError(t, err)
	return nodes.GroupSpec{Schema: schema(), GroupByFieldIDs: []int64{100}, Aggregates: agg.AggregatesToPB(aggs), OutputMap: output}
}

func percentileShard(keys []int64, states ...[]int64) *internalpb.RetrieveResults {
	rows := make([]*schemapb.ScalarField, len(states))
	for i, words := range states {
		rows[i] = longs(0, words...).GetScalars()
	}
	col := &schemapb.FieldData{Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{
		Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: rows}}},
	}}
	return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, keys...), col}}
}

func TestLowerQueryGroups(t *testing.T) {
	for _, tc := range []struct {
		name                string
		ordered, percentile bool
	}{
		{"group", false, false}, {"ordered", true, false}, {"percentile", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testEnv()
			e.EnableReduceStream = tc.percentile
			spec := queryGroup(t, tc.percentile)
			s := scalarScan()
			s.GroupByFieldIDs, s.Aggregates = spec.GroupByFieldIDs, spec.Aggregates
			var b LogicalBuilder
			q := b.Add(s)
			group := b.Add(LogicalGroupAgg{Input: q, Spec: spec, HasPercentile: tc.percentile, Limit: 1, Offset: 1})
			in := group
			if tc.ordered {
				order := nodes.OrderSpec{Fields: []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}}
				in = b.Add(LogicalSort{Input: in, QueryOrder: order, TopK: 2})
				in = b.Add(LogicalSlice{Input: in, Limit: 1, Offset: 1})
			}
			output := b.Add(LogicalProject{Input: in, HasWire: true, QueryRemap: tc.ordered, OutputMap: spec.OutputMap})
			raw := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, 2, 1), longs(0, 40, 12), longs(0, 2, 3)}}
			if tc.percentile {
				// The selected group's median needs one more candidate from its view.
				raw = percentileShard([]int64{2, 1}, []int64{3, 1, 1, 10, 3}, []int64{1, 7, 1, 7, 1})
			}
			raw.ScannedTotalBytes = 9
			before := proto.CloneOf(raw)
			plans := []frame.ShardPlan{{PlannedRetrieve: &internalpb.RetrieveRequest{SchemaVersion: 3}}}
			defer mockey.Mock((*scanRuntime).QueryBatch).Return([]*internalpb.RetrieveResults{raw}, plans, nil).Build().UnPatch()
			var rescans int
			defer mockey.Mock((*scanRuntime).ScanRetained).To(func(_ *scanRuntime, _ context.Context, r frame.RetainedScanRequest) (*frame.QueryBatch, error) {
				rescans++
				assert.Same(t, e.Binding, r.Binding)
				assert.True(t, r.PercentileCandidates)
				assert.Same(t, plans[0].PlannedRetrieve, r.Plans[0].PlannedRetrieve)
				assert.Len(t, r.Req.Aggregates[0].GetPercentile().GetTargets(), 1)
				row := percentileShard([]int64{2}, []int64{2, 0, 1, 1, 4, 1, 1, 0})
				row.ScannedTotalBytes = 4
				return frame.NewQueryBatch([]*internalpb.RetrieveResults{row}, r.Binding, r.Plans, r.Purpose), nil
			}).Build().UnPatch()
			run := runGraph(t, build(t, &b, output), e)
			resp := run.Outputs[0].(*frame.QueryResponse)
			require.True(t, proto.Equal(before, raw))
			require.Len(t, resp.Result.FieldsData, 2)
			values := resp.Result.FieldsData[0].GetScalars().GetDoubleData().GetData()
			if tc.percentile {
				require.Equal(t, 1, rescans)
				require.Equal(t, []float64{4}, values)
				require.EqualValues(t, 13, resp.ScanCost.ScannedTotalBytes)
				require.Len(t, run.Trace.Events, 3)
			} else if tc.ordered {
				require.Zero(t, rescans)
				require.Equal(t, []float64{20}, values)
				require.Equal(t, []int64{2}, resp.Result.FieldsData[1].GetScalars().GetLongData().GetData())
				require.Equal(t, dag.Done, event(t, run.Trace, queryutil.OpRemap).Status)
			} else {
				require.ElementsMatch(t, []float64{4, 20}, values)
			}
		})
	}
}

func TestLowerQueryPostProcess(t *testing.T) {
	e := testEnv()
	col := func(name string) *schemapb.FunctionChainExprArg {
		return &schemapb.FunctionChainExprArg{Arg: &schemapb.FunctionChainExprArg_Column{Column: &schemapb.FunctionChainColumnArg{Name: name}}}
	}
	spec, err := chain.PrepareQueryPostProcessChain(&schemapb.FunctionChain{
		Name:          "post",
		Stage:         schemapb.FunctionChainStage_FunctionChainStagePostProcess,
		Ops:           []*schemapb.FunctionChainOp{{Op: "map", Outputs: []string{"combined"}, Expr: &schemapb.FunctionChainExpr{Name: "num_combine", Args: []*schemapb.FunctionChainExprArg{col("pk"), col("value")}}}},
		OutputColumns: []string{"combined"},
	}, e.Binding.ReadSchema, chain.RetrieveProjection{})
	require.NoError(t, err)
	var b LogicalBuilder
	q := b.Add(scalarScan())
	post := b.Add(LogicalPostProcess{Input: q, Plan: spec})
	output := b.Add(queryProject(post))
	g := build(t, &b, output)
	require.NotNil(t, spec.Chain)
	require.Nil(t, g.paths()[post].post.Plan.Chain)
	raw := queryRows()
	raw.FieldsData[1].FieldName = ""
	defer mockey.Mock((*scanRuntime).QueryBatch).Return([]*internalpb.RetrieveResults{raw}, nil, nil).Build().UnPatch()
	run := runGraph(t, g, e)
	result := run.Outputs[0].(*frame.QueryResponse).Result
	require.Equal(t, []string{"pk", "value", "combined"}, result.OutputFields)
	require.Equal(t, []float32{20}, result.FieldsData[2].GetScalars().GetFloatData().GetData())
	require.Equal(t, dag.NodeID("complement_fields"), run.Trace.Events[2].NodeID)
	require.Equal(t, dag.NodeID("post_process"), run.Trace.Events[3].NodeID)
	require.Equal(t, dag.NodeID("query_wire"), run.Trace.Events[4].NodeID)
	require.Empty(t, raw.FieldsData[1].FieldName)
}

func distanceQuery(t *testing.T, expr bool) *LogicalGraph {
	t.Helper()
	var b LogicalBuilder
	s := scalarScan()
	s.CalcDistanceOutputName = "d"
	if expr {
		s.Input = b.Add(LogicalLookup{
			Purpose: LookupCalcDistanceRef, Expr: "pk == 7", TargetField: "vec", OutputFields: []string{"vec"},
			CalcDistance: &CalcDistanceLookupSpec{FieldName: "vec", MetricType: "L2", OutputName: "d"},
		})
	}
	q := b.Add(s)
	return build(t, &b, b.Add(queryProject(q)))
}

func TestLowerCalcDistance(t *testing.T) {
	for _, expr := range []bool{false, true} {
		name := "literal"
		if expr {
			name = "expression"
		}
		t.Run(name, func(t *testing.T) {
			g := distanceQuery(t, expr)
			e := testEnv()
			expected := typeutil.Float32ArrayToBytes([]float32{1, 2})
			var steps []string
			e.BuildLookupQueryPlan = func(lookup *LogicalLookup) (frame.CompiledQueryPlan, error) {
				assert.Equal(t, "pk == 7", lookup.Expr)
				assert.Equal(t, "L2", lookup.CalcDistance.MetricType)
				return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{Limit: 2, OutputFieldsId: []int64{102}, PartitionIDs: []int64{8}}}, nil
			}
			e.ExtractCalcDistanceRef = func(_ context.Context, _ *LogicalLookup, b *frame.QueryBatch) ([]byte, error) {
				assert.Same(t, e.Binding, b.Binding)
				steps = append(steps, "extract")
				return typeutil.Float32ArrayToBytes(b.Results[0].FieldsData[0].GetVectors().GetFloatVector().GetData()), nil
			}
			e.BuildQueryPlan = func(s *LogicalScalarScan, ref []byte) (frame.CompiledQueryPlan, error) {
				steps = append(steps, "compile")
				if expr {
					assert.Equal(t, expected, ref)
				} else {
					assert.Nil(t, ref)
					ref = expected
				}
				spec := &planpb.CalcDistanceSpec{RefVectors: [][]byte{ref}, MetricType: "L2", VectorFieldId: 102, ReturnDistance: true, DistanceOutputName: s.CalcDistanceOutputName}
				data, err := proto.Marshal(&planpb.QueryPlanNode{CalcDistance: spec})
				return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{Limit: 2, SerializedExprPlan: data}}, err
			}
			defer mockey.Mock((*scanRuntime).QueryBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
				assert.Same(t, e.Binding, p.Binding)
				assert.Equal(t, []int64{8}, p.Request.PartitionIDs)
				if len(p.Request.SerializedExprPlan) == 0 {
					steps = append(steps, "lookup")
					vector := &schemapb.FieldData{FieldName: "vec", FieldId: 102, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
						Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2}}},
					}}}
					return []*internalpb.RetrieveResults{{Ids: ids(7), FieldsData: []*schemapb.FieldData{vector}, ScannedTotalBytes: 4}}, nil, nil
				}
				steps = append(steps, "scan")
				var plan planpb.QueryPlanNode
				assert.NoError(t, proto.Unmarshal(p.Request.SerializedExprPlan, &plan))
				assert.Equal(t, [][]byte{expected}, plan.CalcDistance.RefVectors)
				row := queryRows()
				row.FieldsData = append(row.FieldsData, &schemapb.FieldData{
					FieldId: common.CalcDistanceFieldID, Type: schemapb.DataType_Float,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_FloatData{FloatData: &schemapb.FloatArray{Data: []float32{3, 7, 1}}}}},
				})
				return []*internalpb.RetrieveResults{row}, nil, nil
			}).Build().UnPatch()
			exec := e.Executor
			if !expr {
				e.Executor = nil
			}
			physical := lower(t, g, e)
			run, err := exec.Run(t.Context(), physical.Graph)
			require.NoError(t, err)
			result := run.Outputs[0].(*frame.QueryResponse)
			require.Same(t, e.Binding, result.Binding)
			require.Equal(t, []string{"pk", "value", "d"}, result.Result.OutputFields)
			require.Equal(t, []float32{7}, result.Result.FieldsData[2].GetScalars().GetFloatData().GetData())
			if expr {
				require.Equal(t, []string{"lookup", "extract", "compile", "scan"}, steps)
				require.Equal(t, dag.Done, event(t, run.Trace, "ref_lookup").Status)
				main := event(t, run.Trace, "main_query")
				require.NotNil(t, main.SubTrace)
				require.Equal(t, dag.Done, event(t, main.SubTrace, "query_wire").Status)
			} else {
				require.Equal(t, []string{"compile", "scan"}, steps)
				require.NotContains(t, physical.Graph.Explain(), "main_query")
				for _, ev := range run.Trace.Events {
					require.Nil(t, ev.SubTrace)
				}
			}
		})
	}
}
