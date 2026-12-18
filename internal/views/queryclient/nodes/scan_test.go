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
	"io"
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type scanSource struct{ frame.ScanRuntime }

func (*scanSource) SearchBatch(context.Context, frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
	panic("unexpected batch search")
}

func (*scanSource) QueryBatch(context.Context, frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
	panic("unexpected batch query")
}

func (*scanSource) ScanRetained(context.Context, frame.RetainedScanRequest) (*frame.QueryBatch, error) {
	panic("unexpected retained scan")
}

type chunkPipe[T any] struct {
	chunks []T
	end    error
}

func finitePipe[T any](end error, chunks ...T) *chunkPipe[T] {
	return &chunkPipe[T]{chunks: chunks, end: end}
}

func (p *chunkPipe[T]) Recv() (T, error) {
	if len(p.chunks) == 0 {
		var zero T
		return zero, p.end
	}
	chunk := p.chunks[0]
	p.chunks = p.chunks[1:]
	return chunk, nil
}

func (p *chunkPipe[T]) Close() error          { return nil }
func (p *chunkPipe[T]) Interrupt() (T, error) { panic("unexpected interrupt") }

func searchPlan(paths int) frame.CompiledSearchPlan {
	req := &internalpb.SearchRequest{Nq: 1, Topk: 2, MetricType: "IP", IsAdvanced: paths > 0}
	for range paths {
		req.SubReqs = append(req.SubReqs, &internalpb.SubSearchRequest{Nq: 1, Topk: 2, MetricType: "IP"})
	}
	return frame.CompiledSearchPlan{
		Request: req, Binding: &frame.ReadBinding{ReadSchema: schema()}, MaxOutputSize: 1 << 20,
		Reduce: frame.SearchReduceSpec{Schema: schema(), PKType: schemapb.DataType_Int64, QueryInfos: []*planpb.QueryInfo{{}}},
	}
}

func queryPlan() frame.CompiledQueryPlan {
	return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{Limit: 2}, Binding: &frame.ReadBinding{ReadSchema: schema()}, MaxOutputSize: 1 << 20}
}

func winningPlans() []frame.ShardPlan {
	return []frame.ShardPlan{
		{ShardID: qviews.ShardID{VChannel: "active"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 8, TransformingTimetick: 4}},
		{
			ShardID: qviews.ShardID{VChannel: "empty"}, Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 3, TransformingTimetick: 9},
			ExecutionSummary: &viewpb.ExecutionSummary{GlobalOptimizer: &viewpb.GlobalOptimizerExecutionSummary{Flags: 1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering}},
		},
	}
}

func searchChunk(id int64) *internalpb.SearchResults {
	data := searchData([]int64{id}, []float32{.7})
	data.FieldsData = []*schemapb.FieldData{longs(101, id)}
	return &internalpb.SearchResults{
		ResultData: data, MetricType: "IP", FeatureBits: 1, ScannedRemoteBytes: 2, ScannedTotalBytes: 7,
		CostAggregation: &internalpb.CostAggregation{TotalRelatedDataSize: 20},
		ChannelsMvcc:    map[string]uint64{"active": 11}, IsTopkReduce: true, IsRecallEvaluation: true,
	}
}

func queryChunk(id int64) *internalpb.RetrieveResults {
	r := shard([]int64{id}, []int64{id * 10})
	r.Status = merr.Success()
	r.ScannedRemoteBytes = 2
	r.ScannedTotalBytes = 7
	r.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 20}
	r.FeatureBits = 1
	return r
}

func TestBatchSearchScanNodePackedUsageAndCost(t *testing.T) {
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	plan := searchPlan(1)
	plan.Request.CollectSearchReadUsage = true
	var observed int
	plan.OnScanned = func(meta frame.ExecutionMeta) {
		observed++
		assert.EqualValues(t, 7, meta.ScanCost.ScannedTotalBytes)
	}
	original := proto.Clone(plan.Request)
	packed := &frame.PackedPlaceholder{Nq: 4, PlaceholderGroup: []byte{1}, SubPlaceholders: []frame.PackedPath{{Nq: 3, PlaceholderGroup: []byte{2}}}}
	chunk := searchChunk(7)
	chunk.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 12, ValidityBits: map[int64]uint64{101: 7}}
	empty := &internalpb.SearchResults{SearchReadUsage: &internalpb.QueryReadUsage{ValidityBits: map[int64]uint64{101: 1}}}
	defer mockey.Mock((*scanSource).SearchBatch).To(func(_ *scanSource, _ context.Context, p frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
		assert.NotSame(t, plan.Request, p.Request)
		assert.NotSame(t, plan.Request.SubReqs[0], p.Request.SubReqs[0])
		assert.Equal(t, packed.PlaceholderGroup, p.Request.PlaceholderGroup)
		assert.EqualValues(t, 4, p.Request.Nq)
		assert.EqualValues(t, 3, p.Request.SubReqs[0].Nq)
		assert.Equal(t, []byte{2}, p.Request.SubReqs[0].PlaceholderGroup)
		return []*internalpb.SearchResults{chunk, empty}, winningPlans(), nil
	}).Build().UnPatch()
	var b dag.Builder
	input := dag.AddInput[*frame.PackedPlaceholder](&b, "packed")
	scan := BatchSearchScanNode{ID: "search", Scanner: &scanSource{}, Plan: plan, Placeholder: input}
	require.Equal(t, frame.KindScan, scan.Spec().Kind)
	require.Equal(t, dag.OutputMaterialized, scan.Spec().OutputMode)
	ref := dag.Add(&b, scan)
	g := graph(t, &b, ref.NodeID())
	exec := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger})
	result, err := exec.Run(ctx, g, input.Bind(packed))
	require.NoError(t, err)
	out, err := dag.MustRead(result, ref)
	require.NoError(t, err)
	require.True(t, proto.Equal(original, plan.Request))
	require.EqualValues(t, 4, out.NQ)
	require.True(t, out.IsAdvanced)
	require.Len(t, out.Results, 2)
	require.Equal(t, map[string]uint64{"active": 11, "empty": 9}, out.ChannelSnapshots)
	require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 2, ScannedTotalBytes: 7}, result.Cost)
	require.EqualValues(t, 20, out.RelatedDataSize)
	require.EqualValues(t, 8, out.ReadUsage.ValidityBits[101])
	charged, err := usage.Bytes(0)
	require.NoError(t, err)
	require.EqualValues(t, 13, charged.Queried)
	require.Equal(t, 1, observed)
	chunk.SearchReadUsage = nil
	_, err = exec.Run(ctx, g, input.Bind(packed))
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, 1, observed, "failed metering must not publish a scan")
	_, err = MaterializeSearchBatch(ctx, plan, []*internalpb.SearchResults{{}}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	chunk.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: math.MaxUint64}
	_, err = MaterializeSearchBatch(ctx, plan, []*internalpb.SearchResults{chunk}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestBatchQueryScanNodePurposes(t *testing.T) {
	part := queryChunk(1)
	empty := &internalpb.RetrieveResults{}
	defer mockey.Mock((*scanSource).QueryBatch).To(func(_ *scanSource, _ context.Context, p frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
		if p.Purpose == frame.QueryRetained {
			return nil, nil, nil
		}
		return []*internalpb.RetrieveResults{part, empty}, winningPlans(), nil
	}).Build().UnPatch()
	for _, purpose := range []frame.QueryPurpose{frame.QueryOrdinary, frame.QueryRetained, frame.QueryPercentile, frame.QueryDML} {
		plan := queryPlan()
		plan.Purpose = purpose
		if purpose == frame.QueryRetained {
			plan.Binding.RetainedPlans = []frame.ShardPlan{}
		}
		scan := BatchQueryScanNode{ID: "scan", Plan: plan, Scanner: &scanSource{}}
		require.Equal(t, frame.KindScan, scan.Spec().Kind)
		require.Equal(t, dag.OutputMaterialized, scan.Spec().OutputMode)
		var b dag.Builder
		output := dag.Add(&b, scan)
		if purpose == frame.QueryDML {
			output = dag.Add(&b, RequireCompleteBatchNode{ID: "complete", Input: output})
		}
		res, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(t.Context(), graph(t, &b, output.NodeID()))
		require.NoError(t, err)
		batch, err := dag.MustRead(res, output)
		require.NoError(t, err)
		require.Equal(t, purpose, batch.Purpose)
		require.NotNil(t, batch.Plans)
		if purpose == frame.QueryRetained {
			require.Empty(t, batch.Plans)
			continue
		}
		require.Len(t, batch.Results, 2)
		require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 2, ScannedTotalBytes: 7}, res.Cost)
		require.Equal(t, map[string]uint64{"active": 8, "empty": 9}, batch.ChannelSnapshots)
		require.EqualValues(t, 20, batch.RelatedDataSize)
	}
	plan := queryPlan()
	plan.Request.CollectQueryReadUsage = true
	var observed int
	plan.OnScanned = func(meta frame.QueryMeta) {
		observed++
		assert.EqualValues(t, 7, meta.ReadUsage.GetDataBytes())
	}
	scan := BatchQueryScanNode{Plan: plan, Scanner: &scanSource{}}
	_, err := scan.Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Zero(t, observed)
	part.CostAggregation.QueryReadUsage = &internalpb.QueryReadUsage{DataBytes: 7}
	empty.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{}}
	_, err = scan.Run(t.Context(), nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, observed)
}

func TestStreamChunkValidationAndNullableAlignment(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*internalpb.RetrieveResults)
	}{
		{"id_count", func(r *internalpb.RetrieveResults) { r.Ids = testSearchResultIDs(1, 2) }},
		{"id_type", func(r *internalpb.RetrieveResults) { r.Ids = testSearchResultStringIDs("2") }},
		{"missing_ids", func(r *internalpb.RetrieveResults) { r.Ids = nil }},
		{"field_count", func(r *internalpb.RetrieveResults) { r.FieldsData = r.FieldsData[:1] }},
		{"missing_fields", func(r *internalpb.RetrieveResults) { r.FieldsData = nil }},
		{"short_column", func(r *internalpb.RetrieveResults) { r.FieldsData[1] = longs(101) }},
		{"field_id", func(r *internalpb.RetrieveResults) { r.FieldsData[1].FieldId = 102 }},
		{"validity", func(r *internalpb.RetrieveResults) { r.FieldsData[1].ValidData = []bool{true, false} }},
		{"elements", func(r *internalpb.RetrieveResults) { r.ElementLevel = true }},
		{"element_flag", func(r *internalpb.RetrieveResults) {
			r.ElementLevel = true
			r.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{1}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := queryChunk(2)
			tc.mutate(r)
			_, err := ConsumeQueryResultStream(finitePipe(io.EOF, queryChunk(1), r), queryPlan().Request, 1<<20)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
	var chunks []*internalpb.RetrieveResults
	var hits []*internalpb.SearchResults
	for i := int64(1); i <= 3; i++ {
		r, s := queryChunk(i), searchChunk(i)
		if i == 2 {
			r.FieldsData[1].ValidData = []bool{false}
			s.ResultData.FieldsData[0].ValidData = []bool{false}
		}
		chunks = append(chunks, r)
		hits = append(hits, s)
	}
	plan := searchPlan(0)
	plan.Request.Topk = 3
	data, _, err := ConsumeSearchResultStream(finitePipe(io.EOF, hits...), plan.Request, frame.ScoreInfo{}, plan, func(*internalpb.SearchResults) {})
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, true}, data.FieldsData[0].ValidData)
	require.Nil(t, hits[2].ResultData.FieldsData[0].ValidData)
	q := queryPlan()
	q.Request.Limit = 3
	output, err := ConsumeQueryResultStream(finitePipe(io.EOF, chunks...), q.Request, q.MaxOutputSize)
	require.NoError(t, err)
	require.Equal(t, []bool{true, false, true}, output.FieldsData[1].ValidData)
	require.Nil(t, chunks[2].FieldsData[1].ValidData)
}

func TestStreamChunkVectorLayout(t *testing.T) {
	plan := queryPlan()
	t.Run("sparse vectors with dimension on inner array", func(t *testing.T) {
		r := queryChunk(1)
		r.FieldsData = []*schemapb.FieldData{{
			FieldId: 101, Type: schemapb.DataType_SparseFloatVector,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
					Dim: 1, Contents: [][]byte{{0, 0, 0, 0, 0, 0, 128, 63}},
				}},
			}},
		}}
		result, err := ConsumeQueryResultStream(finitePipe(io.EOF, r), plan.Request, plan.MaxOutputSize)
		require.NoError(t, err)
		require.Len(t, result.FieldsData[0].GetVectors().GetSparseFloatVector().GetContents(), 1)
	})
	t.Run("all null then valid", func(t *testing.T) {
		a, b := queryChunk(1), queryChunk(2)
		a.FieldsData[1] = pkLookup([]bool{false}).Result.FieldsData[1]
		a.FieldsData[1].GetVectors().Dim = 0 // Older workers omit the dimension on an all-null chunk.
		b.FieldsData[1] = pkLookup(nil, 1, 2).Result.FieldsData[1]
		result, err := ConsumeQueryResultStream(finitePipe(io.EOF, a, b), plan.Request, plan.MaxOutputSize)
		require.NoError(t, err)
		require.Equal(t, []bool{false, true}, result.FieldsData[1].GetValidData())
		require.EqualValues(t, 2, result.FieldsData[1].GetVectors().GetDim())
		require.Equal(t, []float32{1, 2}, result.FieldsData[1].GetVectors().GetFloatVector().GetData())
		require.Empty(t, b.FieldsData[1].GetValidData())
	})
	for _, tc := range []struct {
		name  string
		field *schemapb.FieldData
	}{
		{"short_compact", pkLookup([]bool{true}).Result.FieldsData[1]},
		{"partial_vector", pkLookup(nil, 1).Result.FieldsData[1]},
		{"extra_dense_row", pkLookup(nil, 1, 2, 3, 4).Result.FieldsData[1]},
		{"nil_column", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := queryChunk(1)
			r.FieldsData[1] = tc.field
			_, err := ConsumeQueryResultStream(finitePipe(io.EOF, r), plan.Request, plan.MaxOutputSize)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			s, sp := searchChunk(1), searchPlan(0)
			s.ResultData.FieldsData[0] = tc.field
			_, _, err = ConsumeSearchResultStream(finitePipe(io.EOF, s), sp.Request, frame.ScoreInfo{}, sp, func(*internalpb.SearchResults) {})
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}

func TestStreamQueryNodeOrderByAndComputedColumns(t *testing.T) {
	plan := queryPlan()
	plan.Request.Limit = 1
	plan.Request.OrderByFields = []*planpb.OrderByField{{FieldId: 101, Ascending: true}}
	tail := merr.WrapErrDataIntegrityMsg("duplicate PK 1")
	_, err := ConsumeQueryResultStream(finitePipe(tail, queryChunk(1), queryChunk(2)), plan.Request, 1<<20)
	require.ErrorIs(t, err, tail)
	plan.Request.GroupByFieldIds = []int64{101}
	a, b := queryChunk(1), queryChunk(2)
	a.ComputedResults = []*schemapb.FieldData{longs(0, 4), longs(0, 5)}
	b.ComputedResults = []*schemapb.FieldData{longs(0, 7), longs(0, 6)}
	a.ComputedResults[0].FieldName, b.ComputedResults[1].FieldName = "lhs", "lhs"
	a.ComputedResults[1].FieldName, b.ComputedResults[0].FieldName = "rhs", "rhs"
	merged, err := ConsumeQueryResultStream(finitePipe(io.EOF, a, b), plan.Request, 1<<20)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, merged.Ids.GetIntId().GetData())
	require.Equal(t, []int64{4, 6}, merged.ComputedResults[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{5, 7}, merged.ComputedResults[1].GetScalars().GetLongData().GetData())
	_, err = ConsumeQueryResultStream(finitePipe(io.EOF, a), plan.Request, 1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	b.ComputedResults[0].FieldName = "lhs"
	_, err = ConsumeQueryResultStream(finitePipe(io.EOF, b), plan.Request, 1<<20)
	require.Error(t, err)
	statusFailure := &internalpb.RetrieveResults{Status: merr.Status(merr.ErrServiceRateLimit)}
	_, err = ConsumeQueryResultStream(finitePipe(io.EOF, statusFailure), plan.Request, 1<<20)
	require.ErrorIs(t, err, merr.ErrServiceRateLimit)
	_, err = ConsumeQueryResultStream(finitePipe[*internalpb.RetrieveResults](io.EOF, nil), plan.Request, 1<<20)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestScanRejectsInvalidPackedInputsBeforeOpening(t *testing.T) {
	var b, other dag.Builder
	input := dag.AddInput[*frame.PackedPlaceholder](&b, "packed")
	foreign := dag.AddInput[*frame.PackedPlaceholder](&other, "packed")
	bad := &frame.PackedPlaceholder{CollectionID: 77}
	args, err := dag.NewExecutor(dag.ExecConfig{}).Run(t.Context(), graph(t, &b, input.NodeID()), input.Bind(bad))
	require.NoError(t, err)
	for _, ref := range []dag.Ref[*frame.PackedPlaceholder]{input, foreign} {
		n := BatchSearchScanNode{Plan: searchPlan(0), Placeholder: ref, Scanner: &scanSource{}}
		_, err = n.Run(t.Context(), nil, args)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		_, err = StreamSearchNode(n).Run(t.Context(), nil, args)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func TestSearchChunkLayoutValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*schemapb.SearchResultData)
	}{
		{"missing_fields", func(d *schemapb.SearchResultData) { d.FieldsData = nil }},
		{"id_type", func(d *schemapb.SearchResultData) { d.Ids = testSearchResultStringIDs("2") }},
		{"additional_fields", func(d *schemapb.SearchResultData) { d.FieldsData = append(d.FieldsData, longs(102, 4)) }},
		{"wrong_count", func(d *schemapb.SearchResultData) { d.FieldsData[0] = longs(101, 1, 2) }},
		{"wrong_type", func(d *schemapb.SearchResultData) { d.FieldsData[0] = textField(101, "x") }},
		{"missing_group", func(d *schemapb.SearchResultData) { d.GroupByFieldValues = nil }},
		{"late_elements", func(d *schemapb.SearchResultData) { d.ElementIndices = &schemapb.LongArray{Data: []int64{1}} }},
		{"additional_group", func(d *schemapb.SearchResultData) { d.GroupByFieldValues = append(d.GroupByFieldValues, longs(104, 3)) }},
		{"invalid_group_validity", func(d *schemapb.SearchResultData) { d.GroupByFieldValues[0].ValidData = []bool{false, true} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := searchChunk(1), searchChunk(2)
			first.ResultData.GroupByFieldValues = []*schemapb.FieldData{longs(103, 2)}
			second.ResultData.GroupByFieldValues = []*schemapb.FieldData{longs(103, 3)}
			tc.change(second.ResultData)
			plan := searchPlan(0)
			_, _, err := ConsumeSearchResultStream(finitePipe(io.EOF, first, second), plan.Request, frame.ScoreInfo{}, plan, func(*internalpb.SearchResults) {})
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}
