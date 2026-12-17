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

package nodes

import (
	"context"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func groupSpec(t *testing.T, percentile bool) GroupSpec {
	t.Helper()
	paramtable.Init()
	name := "avg(val)"
	functions, err := agg.NewAggregate("avg", 101, name, schemapb.DataType_Int64)
	require.NoError(t, err)
	if percentile {
		name = "percentile_cont(val, 0.5)"
		f, err := agg.NewPercentileAggregate("percentile_cont", 101, name, schemapb.DataType_Int64, 0.5)
		require.NoError(t, err)
		functions = []agg.AggregateBase{f}
	}
	m, err := agg.NewAggregationFieldMap([]string{name, "pk"}, []string{"pk"}, functions)
	require.NoError(t, err)
	return GroupSpec{Schema: schema(), GroupByFieldIDs: []int64{100}, Aggregates: agg.AggregatesToPB(functions), OutputMap: m}
}

func keyOrder() OrderSpec {
	return OrderSpec{Fields: []*orderby.OrderByField{orderby.NewOrderByField(100, "pk", schemapb.DataType_Int64)}, Positions: []int{0}}
}

func TestGroupFinalizeAndRaw(t *testing.T) {
	spec := groupSpec(t, false)
	partial := &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, 2, 1), longs(0, 40, 12), longs(0, 2, 3)}}
	before := proto.Clone(partial)
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{partial, {}}, nil, []frame.ShardPlan{}, frame.QueryOrdinary)
	var b dag.Builder
	in := dag.AddInput[*frame.QueryBatch](&b, "input")
	final := dag.Add(&b, QueryGroupAggNode("group", in, spec, false))
	raw := dag.Add(&b, QueryGroupAggNode("raw", in, spec, true))
	order := dag.Add(&b, QueryOrderByNode("order", raw, keyOrder(), 2))
	page := dag.Add(&b, QuerySliceNode("page", order, 1, 1))
	out := dag.Add(&b, QueryRemapNode("remap", page, nil, spec.OutputMap))
	g := graph(t, &b, final.NodeID(), raw.NodeID(), out.NodeID(), page.NodeID())
	r, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), g, in.Bind(batch))
	require.NoError(t, err)
	f, err := dag.MustRead(r, final)
	require.NoError(t, err)
	require.Equal(t, frame.QueryGroupFinal, f.Mode)
	require.Equal(t, "avg(val)", f.Result.FieldsData[0].GetFieldName())
	require.ElementsMatch(t, []float64{4, 20}, f.Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
	f, err = dag.MustRead(r, raw)
	require.NoError(t, err)
	require.Equal(t, frame.QueryGroupRaw, f.Mode)
	require.Len(t, f.Result.FieldsData, 3)
	f, err = dag.MustRead(r, out)
	require.NoError(t, err)
	require.Equal(t, frame.QueryGroupFinal, f.Mode)
	require.Equal(t, []float64{20}, f.Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
	require.Equal(t, []int64{2}, f.Result.FieldsData[1].GetScalars().GetLongData().GetData())
	f, err = dag.MustRead(r, page)
	require.NoError(t, err)
	require.Empty(t, f.Result.FieldsData[0].GetFieldName(), "remap must not rename published columns")
	require.True(t, proto.Equal(before, partial))
}

func percentileShard(keys []int64, states ...[]int64) *internalpb.RetrieveResults {
	rows := make([]*schemapb.ScalarField, len(states))
	for i, words := range states {
		rows[i] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: words}}}
	}
	column := &schemapb.FieldData{Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{
		Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64, Data: rows}}},
	}}
	return &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, keys...), column}}
}

func TestPercentilePageAndRetainedCandidates(t *testing.T) {
	spec := groupSpec(t, true)
	// Key 1 is exact. Key 2 needs a second read for the median of [1,4,10].
	summary := percentileShard([]int64{2, 1}, []int64{3, 1, 1, 10, 3}, []int64{1, 7, 1, 7, 1})
	batch := frame.NewQueryBatch([]*internalpb.RetrieveResults{summary}, nil, []frame.ShardPlan{{PlannedRetrieve: &internalpb.RetrieveRequest{SchemaVersion: 7}}}, frame.QueryPercentile)
	for _, tc := range []struct {
		name          string
		order         OrderSpec
		limit, offset int64
		want          []float64
		calls         int
		fail          bool
	}{
		{"skip unselected", keyOrder(), 1, 0, []float64{7}, 0, false},
		{"candidate", keyOrder(), 1, 1, []float64{4}, 1, false},
		{"unsorted", OrderSpec{}, -1, 0, []float64{4, 7}, 1, false},
		{"empty page", keyOrder(), 1, 4, nil, 0, false},
		{"failed candidate", keyOrder(), -1, 0, nil, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			defer mockey.Mock((*scanSource).ScanRetained).To(func(_ context.Context, req frame.RetainedScanRequest) (*frame.QueryBatch, error) {
				assert.Equal(t, frame.QueryPercentile, req.Purpose)
				assert.True(t, req.PercentileCandidates)
				assert.Same(t, batch.Plans[0].PlannedRetrieve, req.Plans[0].PlannedRetrieve)
				scans := req.Req.GetAggregates()
				calls++
				assert.Len(t, scans, 1)
				assert.Len(t, scans[0].GetPercentile().GetTargets(), 1)
				if tc.fail {
					return nil, merr.WrapErrServiceUnavailableMsg("retired view")
				}
				candidates := percentileShard([]int64{2}, []int64{2, 0, 1, 1, 4, 1, 1, 0})
				return frame.NewQueryBatch([]*internalpb.RetrieveResults{candidates}, req.Binding, req.Plans, req.Purpose), nil
			}).Build().UnPatch()
			var b dag.Builder
			in := dag.AddInput[*frame.QueryBatch](&b, "batch")
			out := dag.Add(&b, QueryPercentileAggNode("percentile", in, spec, tc.order, tc.limit, tc.offset, &scanSource{}))
			f, err := run(t, &b, in.Bind(batch), out)
			require.Equal(t, tc.calls, calls)
			if tc.fail {
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				require.Nil(t, f)
				return
			}
			require.NoError(t, err)
			require.Equal(t, frame.QueryPercentileFinal, f.Mode)
			require.Same(t, batch.Plans[0].PlannedRetrieve, f.Plans[0].PlannedRetrieve)
			require.ElementsMatch(t, tc.want, f.Result.FieldsData[0].GetScalars().GetDoubleData().GetData())
		})
	}
}

func TestAggregateFailures(t *testing.T) {
	for _, percentile := range []bool{false, true} {
		spec := groupSpec(t, percentile)
		var b dag.Builder
		in := dag.AddInput[*frame.QueryBatch](&b, "batch")
		n := QueryGroupAggNode("agg", in, spec, false)
		if percentile {
			n = QueryPercentileAggNode("agg", in, spec, keyOrder(), 10, 0, nil)
		}
		out := dag.Add(&b, n)
		g := graph(t, &b, out.NodeID())
		exec := dag.NewExecutor(dag.ExecConfig{})
		_, err := exec.Run(t.Context(), g, in.Bind(&frame.QueryBatch{Results: []*internalpb.RetrieveResults{nil}}))
		require.ErrorContains(t, err, "nil aggregate response")
		stages := []any{(*agg.AggregationFieldMap).Finalize}
		if percentile {
			stages = append(stages, (*agg.GroupAggReducer).ReduceForFinal, (*agg.FinalAggregationResult).SelectRows)
		} else {
			stages = append(stages, (*agg.GroupAggReducer).Merge, (*agg.GroupAggReducer).Finalize)
		}
		for _, method := range stages {
			func() {
				failure := merr.WrapErrServiceUnavailableMsg("injected reducer failure")
				patch := mockey.Mock(method).Return(nil, failure).Build()
				defer patch.UnPatch()
				_, err := exec.Run(t.Context(), g, in.Bind(&frame.QueryBatch{}))
				require.ErrorIs(t, err, failure)
				require.ErrorContains(t, err, "injected reducer failure")
			}()
		}
	}
	_, err := percentilePage(nil, OrderSpec{}, 1, 0)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = percentilePage(&agg.FinalAggregationResult{}, OrderSpec{Fields: keyOrder().Fields}, 1, 0)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestRawRemapRejectsInvalidCount(t *testing.T) {
	spec := groupSpec(t, false)
	var b dag.Builder
	in := dag.AddInput[*frame.QueryFrame](&b, "raw")
	out := dag.Add(&b, QueryRemapNode("remap", in, nil, spec.OutputMap))
	count := longs(0, 1)
	count.Type = schemapb.DataType_Float
	raw := &frame.QueryFrame{Mode: frame.QueryGroupRaw, Result: &internalpb.RetrieveResults{FieldsData: []*schemapb.FieldData{longs(100, 1), longs(0, 7), count}}}
	_, err := run(t, &b, in.Bind(raw), out)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "count field must be Int64")
}

func TestPercentileRescanErrorsLeaveFirstRoundUntouched(t *testing.T) {
	spec := groupSpec(t, true)
	first := &internalpb.QueryReadUsage{DataBytes: 20, ValidityBits: map[int64]uint64{101: 3}}
	for _, tc := range []struct {
		name  string
		usage *internalpb.QueryReadUsage
		want  string
	}{
		{"missing usage", nil, "did not report read usage"},
		{"overflow", &internalpb.QueryReadUsage{DataBytes: 1, ValidityBits: map[int64]uint64{101: math.MaxUint64}}, "validity"},
		{"bad partial", &internalpb.QueryReadUsage{DataBytes: 1}, "nil aggregate response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := proto.CloneOf(first)
			meta := frame.QueryMeta{ReadUsage: first}
			batch := &frame.QueryBatch{QueryMeta: frame.QueryMeta{ReadUsage: tc.usage}, Results: []*internalpb.RetrieveResults{nil}}
			defer mockey.Mock((*scanSource).ScanRetained).Return(batch, nil).Build().UnPatch()
			_, err := percentileRescan(&scanSource{}, spec, &meta)(t.Context(), spec.Aggregates)
			require.ErrorContains(t, err, tc.want)
			require.True(t, proto.Equal(first, before))
		})
	}
}
