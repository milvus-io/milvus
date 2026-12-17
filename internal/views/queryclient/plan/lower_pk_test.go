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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func pkSearchGraph(t *testing.T, s *schemapb.CollectionSchema) *LogicalGraph {
	t.Helper()
	var b LogicalBuilder
	lookup := b.Add(LogicalLookup{Purpose: LookupSearchByPK, CollectionName: s.Name, IDs: ids(3, 1, 2), PrimaryField: s.Fields[0], TargetField: "vec", OutputFields: []string{"pk", "vec"}, CollectReadUsage: true})
	embed := b.Add(LogicalEmbed{Input: lookup, QueryFieldIDs: []int64{102}})
	v := b.Add(LogicalVectorScan{Input: embed, Schema: s, TopK: 2})
	return build(t, &b, b.Add(LogicalProject{Input: v, IsSearch: true, HasWire: true}))
}

func pkRows(b *frame.ReadBinding, allNull bool) *frame.QueryResponse {
	mask := []bool{false, true, true}
	values := []float32{2, 20, 3, 30}
	if allNull {
		mask = []bool{false, false, false}
		values = nil
	}
	vectors := &schemapb.FieldData{FieldId: 102, FieldName: "vec", Type: schemapb.DataType_FloatVector, ValidData: mask, Field: &schemapb.FieldData_Vectors{
		Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: values}}},
	}}
	return &frame.QueryResponse{
		QueryMeta: frame.QueryMeta{ExecutionMeta: frame.ExecutionMeta{Binding: b, ScanCost: segcore.StorageCost{ScannedTotalBytes: 10}}, ReadUsage: &internalpb.QueryReadUsage{DataBytes: 5}},
		Result:    &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{longs(100, 1, 2, 3), vectors}},
	}
}

func TestSearchByPKLowering(t *testing.T) {
	for _, allNull := range []bool{true, false} {
		name := "mixed"
		if allNull {
			name = "all_null"
		}
		t.Run(name, func(t *testing.T) {
			env := testEnv()
			env.Binding.ReadSchema.Fields[2].Nullable = true
			g := pkSearchGraph(t, env.Binding.ReadSchema)
			lookup := pkRows(env.Binding, allNull)
			before := proto.CloneOf(lookup.Result)
			lookups, builds, scans, recalls, fallbacks, finals := 0, 0, 0, 0, 0, 0
			env.LookupQuery = func(_ context.Context, l *LogicalLookup) (*frame.QueryResponse, error) {
				lookups++
				assert.Equal(t, []int64{3, 1, 2}, l.IDs.GetIntId().Data)
				return lookup, nil
			}
			inner := searchGraph(t, searchShape{})
			scan := inner.paths()[inner.Outputs[0]].vector
			scan.Fallback = &FallbackPolicy{Enabled: true}
			scan.Recall = &RecallPolicy{Allowed: true, Requested: true}
			scan.CollectReadUsage = true
			var group []byte
			env.BuildPackedSearch = func(_ context.Context, packed *frame.PackedPlaceholder) (*LogicalGraph, LowerEnv, error) {
				builds++
				assert.EqualValues(t, 2, packed.Nq)
				assert.Equal(t, []bool{true, false, true}, packed.ValidData)
				group = packed.PlaceholderGroup
				assert.NotEmpty(t, group)
				e := env
				e.Executor = nil
				e.Binding = nil
				e.OnFallback = func(short bool) { fallbacks++; assert.False(t, short) }
				e.OnRecall = func() { recalls++ }
				e.OnReduced = func() { finals++ }
				e.BuildSearchPlan = func(opt, recall bool, s *LogicalVectorScan) (frame.CompiledSearchPlan, error) {
					plan, err := env.BuildSearchPlan(opt, recall, s)
					plan.Request.Nq = packed.Nq
					plan.Request.PlaceholderGroup = packed.PlaceholderGroup
					return plan, err
				}
				return inner, e, nil
			}
			defer mockey.Mock((*scanRuntime).SearchBatch).To(func(_ *scanRuntime, _ context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
				scans++
				assert.Same(t, env.Binding, p.Binding)
				assert.EqualValues(t, 2, p.Request.Nq)
				assert.Equal(t, group, p.Request.PlaceholderGroup)
				keys, topks := []int64{1, 2, 3, 4}, []int64{2, 2}
				if p.Request.IsTopkReduce {
					keys, topks = []int64{1, 3, 4}, []int64{1, 2}
				}
				if p.Request.IsRecallEvaluation {
					keys[1] = 9
				}
				row := searchRows(keys...)
				row.NumQueries, row.ResultData.NumQueries = 2, 2
				row.ResultData.Topks = topks
				row.ResultData.FieldsData = []*schemapb.FieldData{longs(101, keys...)}
				row.IsTopkReduce = p.Request.IsTopkReduce
				row.ScannedTotalBytes = int64(scans)
				row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 11}
				return []*internalpb.SearchResults{row}, nil, nil
			}).Build().UnPatch()
			ctx, meter := querymeter.WithSearchUsage(t.Context())
			physical := lower(t, g, env)
			run, err := env.Executor.Run(ctx, physical.Graph)
			require.NoError(t, err)
			result := run.Outputs[0].(*frame.SearchResponse)
			require.Same(t, env.Binding, result.Binding)
			require.True(t, proto.Equal(before, lookup.Result))
			require.Equal(t, 1, lookups)
			require.EqualValues(t, 3, result.Result.Results.NumQueries)
			bill, err := meter.Bytes(0)
			require.NoError(t, err)
			require.EqualValues(t, 5+11*scans, bill.Queried)
			main := event(t, run.Trace, "main")
			if allNull {
				require.Zero(t, builds)
				require.Zero(t, scans)
				require.Equal(t, dag.CascadeSkipped, main.Status)
				require.Equal(t, dag.CascadeSkipped, event(t, run.Trace, "expand").Status)
				require.Equal(t, []int64{0, 0, 0}, result.Result.Results.Topks)
				require.Empty(t, result.Result.Results.Recalls)
				return
			}
			require.Equal(t, 1, builds)
			require.Equal(t, 3, scans)
			require.Equal(t, 1, recalls)
			require.Equal(t, 1, fallbacks)
			require.Equal(t, 1, finals)
			require.Equal(t, dag.Done, event(t, run.Trace, "expand").Status)
			require.Equal(t, dag.Done, event(t, main.SubTrace, "recall_compute").Status)
			require.Equal(t, []int64{2, 0, 2}, result.Result.Results.Topks)
			require.Equal(t, []float32{.5, 0, 1}, result.Result.Results.Recalls)
			require.EqualValues(t, 2, result.ScanCost.ScannedTotalBytes)
			require.EqualValues(t, 16, run.Cost.(segcore.StorageCost).ScannedTotalBytes)
		})
	}
}
