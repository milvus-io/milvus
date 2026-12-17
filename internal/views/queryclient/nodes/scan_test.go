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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type scanSource struct{ attempts int }

func (s *scanSource) MaxRetries() int { return s.attempts }
func (*scanSource) SearchBatch(context.Context, frame.CompiledSearchPlan) ([]*internalpb.SearchResults, []frame.ShardPlan, error) {
	panic("unexpected batch search")
}

func (*scanSource) QueryBatch(context.Context, frame.CompiledQueryPlan) ([]*internalpb.RetrieveResults, []frame.ShardPlan, error) {
	panic("unexpected batch query")
}

func (*scanSource) SearchStream(context.Context, frame.CompiledSearchPlan, []error) (*frame.SearchStreamBundle, error) {
	panic("unexpected stream search")
}

func (*scanSource) QueryStream(context.Context, frame.CompiledQueryPlan, []error) (*frame.QueryStreamHandle, error) {
	panic("unexpected stream query")
}

// chunkPipe has deliberately no context. Only Close wakes an empty pipe.
// Signaling the first Recv prevents cancellation tests from passing without
// actually exercising the receiver.
type chunkPipe[T any] struct {
	start         sync.Once
	entered       chan struct{}
	closed        chan struct{}
	chunks        chan T
	end, closeErr error
	closes        atomic.Int32
}

func newPipe[T any](chunks ...T) *chunkPipe[T] {
	p := &chunkPipe[T]{entered: make(chan struct{}), closed: make(chan struct{}), chunks: make(chan T, len(chunks)), end: io.EOF}
	for _, chunk := range chunks {
		p.chunks <- chunk
	}
	return p
}

func finitePipe[T any](end error, chunks ...T) *chunkPipe[T] {
	p := newPipe(chunks...)
	close(p.chunks)
	p.end = end
	return p
}

func (p *chunkPipe[T]) Recv() (T, error) {
	p.start.Do(func() { close(p.entered) })
	var zero T
	select {
	case <-p.closed:
		return zero, context.Canceled
	case chunk, ok := <-p.chunks:
		if !ok {
			return zero, p.end
		}
		return chunk, nil
	}
}

func (p *chunkPipe[T]) Close() error {
	if p.closes.Add(1) == 1 {
		close(p.closed)
	}
	return p.closeErr
}
func (p *chunkPipe[T]) Interrupt() (T, error) { panic("unexpected interrupt") }

func awaitScan[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not make progress")
		var zero T
		return zero
	}
}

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

func TestStreamSearchNodeCancellationAndHybridFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		paths int
		fail  bool
	}{
		{"ordinary", 0, false}, {"one_hybrid_path", 1, false}, {"all_blocked", 2, false}, {"one_failed", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			a, b := newPipe[*internalpb.SearchResults](), newPipe[*internalpb.SearchResults]()
			bundle := &frame.SearchStreamBundle{Stream: a}
			if tc.paths != 0 {
				bundle = &frame.SearchStreamBundle{SubStreams: []searchreducestream.ReduceStream{a, b}[:tc.paths]}
			}
			primary := merr.WrapErrParameterInvalidMsg("reduction failed")
			a.closeErr = merr.ErrServiceUnavailable
			defer mockey.Mock((*scanSource).SearchStream).Return(bundle, nil).Build().UnPatch()
			scan := StreamSearchNode{ID: "scan", Plan: searchPlan(tc.paths), Scanner: &scanSource{attempts: 3}}
			done := make(chan error, 1)
			go func() { _, err := scan.Run(ctx, nil, nil); done <- err }()
			awaitScan(t, a.entered)
			if tc.paths == 2 {
				awaitScan(t, b.entered)
			}
			if tc.fail {
				a.end = primary
				close(a.chunks)
				err := awaitScan(t, done)
				require.ErrorIs(t, err, primary)
				require.NotErrorIs(t, err, a.closeErr)
			} else {
				cancel()
				require.ErrorIs(t, awaitScan(t, done), context.Canceled)
			}
			require.EqualValues(t, 1, a.closes.Load())
			if tc.paths == 2 {
				require.EqualValues(t, 1, b.closes.Load())
			}
		})
	}
}

func TestStreamQueryNodeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := newPipe[*internalpb.RetrieveResults]()
	p.closeErr = merr.ErrServiceUnavailable
	defer mockey.Mock((*scanSource).QueryStream).Return(&frame.QueryStreamHandle{Stream: p}, nil).Build().UnPatch()
	scan := StreamQueryNode{Plan: queryPlan(), Scanner: &scanSource{attempts: 3}, Classify: func(context.Context, error) error {
		t.Error("classified cancellation")
		return merr.ErrCollectionNotLoaded
	}}
	done := make(chan error, 1)
	go func() { _, err := scan.Run(ctx, nil, nil); done <- err }()
	awaitScan(t, p.entered)
	cancel()
	require.ErrorIs(t, awaitScan(t, done), context.Canceled)
	require.EqualValues(t, 1, p.closes.Load())
}

func TestStreamSearchNodeHybridWaitsForAllPaths(t *testing.T) {
	a := finitePipe(io.EOF, searchChunk(10))
	b := newPipe[*internalpb.SearchResults]()
	bundle := &frame.SearchStreamBundle{SubStreams: []searchreducestream.ReduceStream{a, b}, GetPlans: func() []frame.ShardPlan {
		assert.EqualValues(t, 1, a.closes.Load())
		assert.EqualValues(t, 1, b.closes.Load())
		return winningPlans()
	}}
	defer mockey.Mock((*scanSource).SearchStream).Return(bundle, nil).Build().UnPatch()
	scan := StreamSearchNode{ID: "scan", Plan: searchPlan(2), Scanner: &scanSource{}}
	done := make(chan *frame.SearchFrame, 1)
	go func() {
		r, err := scan.Run(t.Context(), nil, nil)
		assert.NoError(t, err)
		done <- r.Output
	}()
	awaitScan(t, a.entered)
	awaitScan(t, b.entered)
	select {
	case b.chunks <- searchChunk(20):
		close(b.chunks)
	case <-b.closed:
		t.Fatal("successful sibling stopped second path")
	case <-time.After(5 * time.Second):
		t.Fatal("second path was not consumed concurrently")
	}
	out := awaitScan(t, done)
	require.NotNil(t, out)
	require.Equal(t, []int64{10}, out.Results[0].GetIds().GetIntId().GetData())
	require.Equal(t, []int64{20}, out.Results[1].GetIds().GetIntId().GetData())
	require.Equal(t, "val", out.Results[1].FieldsData[0].FieldName)
	require.Equal(t, map[string]uint64{"active": 11, "empty": 9}, out.ChannelSnapshots)
	require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 4, ScannedTotalBytes: 14}, out.ScanCost)
	require.EqualValues(t, 40, out.RelatedDataSize)
	require.True(t, out.IsTopkReduce && out.IsRecallEvaluation)
	require.Equal(t, uint64(1)|frame.ExecutionSummaryFeatureBits(out.Plans[1].ExecutionSummary), out.FeatureBits)
}

func TestStreamSearchNodeRebuildsAndClassifiesOnlyAtExhaustion(t *testing.T) {
	failures := []error{viewerror.NewViewInvalidated("worker one"), status.Error(codes.Unavailable, "worker two"), viewerror.NewViewNotFound("worker three")}
	for _, success := range []bool{false, true} {
		t.Run(map[bool]string{false: "exhausted", true: "recovered"}[success], func(t *testing.T) {
			opened, classified := 0, 0
			var previous *chunkPipe[*internalpb.SearchResults]
			defer mockey.Mock((*scanSource).SearchStream).To(func(_ *scanSource, _ context.Context, plan frame.CompiledSearchPlan, retries []error) (*frame.SearchStreamBundle, error) {
				if previous != nil {
					assert.EqualValues(t, 1, previous.closes.Load())
				}
				assert.Len(t, retries, opened)
				for i, e := range retries {
					assert.Same(t, failures[i], e)
				}
				assert.Zero(t, classified)
				assert.EqualValues(t, 0, plan.Request.Offset)
				assert.Equal(t, 128, plan.ReduceStreamChunkBytes)
				end := failures[opened]
				opened++
				if success && opened == len(failures) {
					end = io.EOF
				}
				chunk := searchChunk(int64(opened))
				chunk.ResultData.GroupByFieldValues = []*schemapb.FieldData{longs(101, int64(opened))}
				previous = finitePipe(end, chunk)
				return &frame.SearchStreamBundle{Stream: previous, GetPlans: winningPlans}, nil
			}).Build().UnPatch()
			plan := searchPlan(0)
			plan.OrderBy = true
			plan.Request.Offset = 1
			plan.Request.GroupByFieldIds = []int64{101}
			plan.ReduceStreamChunkBytes = 128
			scan := StreamSearchNode{ID: "search", Plan: plan, Scanner: &scanSource{attempts: len(failures)}, Classify: func(_ context.Context, err error) error {
				classified++
				assert.Equal(t, len(failures), opened)
				assert.ErrorIs(t, err, merr.ErrQueryViewNotReady)
				return merr.ErrCollectionNotLoaded
			}}
			result, err := scan.Run(t.Context(), nil, nil)
			require.Equal(t, 3, opened)
			require.EqualValues(t, 1, previous.closes.Load())
			require.EqualValues(t, 1, plan.Request.Offset)
			if success {
				require.NoError(t, err)
				require.Zero(t, classified)
				require.EqualValues(t, 1, result.Output.Offset)
				require.Equal(t, []int64{3}, result.Output.Results[0].GetIds().GetIntId().GetData())
				require.EqualValues(t, 2, result.Output.ScanCost.ScannedRemoteBytes)
				require.Equal(t, result.Output.ScanCost, result.Cost)
			} else {
				require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
				require.Equal(t, 1, classified)
				require.Nil(t, result.Output)
			}
		})
	}
}

func TestStreamQueryNodeRebuildsAndClassifiesOnlyAtExhaustion(t *testing.T) {
	failed := []error{viewerror.NewViewInvalidated("rebuild"), status.Error(codes.Unavailable, "unavailable")}
	for _, success := range []bool{false, true} {
		t.Run(map[bool]string{false: "exhausted", true: "recovered"}[success], func(t *testing.T) {
			opens, classified := 0, 0
			var received [][]error
			defer mockey.Mock((*scanSource).QueryStream).To(func(_ *scanSource, _ context.Context, _ frame.CompiledQueryPlan, retries []error) (*frame.QueryStreamHandle, error) {
				received = append(received, slices.Clone(retries))
				assert.Zero(t, classified)
				end := failed[opens]
				opens++
				if success && opens == len(failed) {
					end = io.EOF
				}
				pipe := finitePipe(end, queryChunk(int64(opens)))
				return &frame.QueryStreamHandle{Stream: pipe, GetPlans: func() []frame.ShardPlan {
					assert.EqualValues(t, 1, pipe.closes.Load())
					return winningPlans()
				}}, nil
			}).Build().UnPatch()
			scan := StreamQueryNode{ID: "query", Plan: queryPlan(), Scanner: &scanSource{attempts: 2}, Classify: func(_ context.Context, err error) error {
				classified++
				assert.Equal(t, 2, opens)
				assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
				return merr.ErrPartitionNotLoaded
			}}
			r, err := scan.Run(t.Context(), nil, nil)
			require.Len(t, received, 2)
			require.Empty(t, received[0])
			require.Len(t, received[1], 1)
			require.Same(t, failed[0], received[1][0])
			if !success {
				require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
				require.Equal(t, 1, classified)
				require.Nil(t, r.Output)
				return
			}
			require.NoError(t, err)
			require.Zero(t, classified)
			out := r.Output
			require.Len(t, out.Results, 1)
			require.Equal(t, []int64{2}, out.Results[0].GetIds().GetIntId().GetData())
			require.Equal(t, map[string]uint64{"active": 8, "empty": 9}, out.ChannelSnapshots)
			require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 2, ScannedTotalBytes: 7}, r.Cost)
			require.EqualValues(t, 20, out.RelatedDataSize)
			require.Equal(t, uint64(1)|frame.ExecutionSummaryFeatureBits(out.Plans[1].ExecutionSummary), out.Results[0].FeatureBits)
		})
	}
}

func TestScanTerminalErrorsAndPrecedence(t *testing.T) {
	count := 0
	classify := func(_ context.Context, err error) error {
		count++
		assert.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		return merr.ErrCollectionNotLoaded
	}
	source := &scanSource{attempts: 3}
	search := BatchSearchScanNode{Plan: searchPlan(0), Scanner: source, Classify: classify}
	query := BatchQueryScanNode{Plan: queryPlan(), Scanner: source, Classify: classify}
	defer mockey.Mock((*scanSource).SearchBatch).Return(nil, nil, viewerror.NewViewNotFound("released")).Build().UnPatch()
	defer mockey.Mock((*scanSource).QueryBatch).Return(nil, nil, merr.ErrParameterInvalid).Build().UnPatch()
	_, err := search.Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	_, err = query.Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, 1, count)
	setup := mockey.Mock((*scanSource).SearchStream).Return(nil, merr.ErrQueryViewNotReady).Build()
	defer setup.UnPatch()
	_, err = StreamSearchNode(search).Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.Equal(t, 1, setup.Times())
	require.Equal(t, 2, count)
	terminal := finitePipe[*internalpb.RetrieveResults](io.EOF)
	terminal.closeErr = merr.ErrServiceUnavailable
	closed := mockey.Mock((*scanSource).QueryStream).Return(&frame.QueryStreamHandle{Stream: terminal}, nil).Build()
	defer closed.UnPatch()
	_, err = StreamQueryNode(query).Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, terminal.closeErr)
	require.Equal(t, 1, closed.Times())
	require.Equal(t, 2, count)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = StreamQueryNode(query).Run(ctx, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, closed.Times())
}

func TestBatchSearchScanNodePackedUsageAndCost(t *testing.T) {
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	plan := searchPlan(1)
	plan.Request.CollectSearchReadUsage = true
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
	result, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(ctx, graph(t, &b, ref.NodeID()), input.Bind(packed))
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

func TestStreamSearchNodeDAGToWire(t *testing.T) {
	paramtable.Init()
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "stream", true: "legacy_batch"}[batch], func(t *testing.T) {
			plan := searchPlan(0)
			plan.Request.Nq = 2
			plan.Request.PlaceholderGroup = []byte{7}
			req := proto.Clone(plan.Request)
			defer mockey.Mock((*scanSource).SearchStream).To(func(_ *scanSource, _ context.Context, p frame.CompiledSearchPlan, errors []error) (*frame.SearchStreamBundle, error) {
				assert.Empty(t, errors)
				assert.EqualValues(t, 1, p.Request.Nq)
				assert.Equal(t, []byte{4}, p.Request.PlaceholderGroup)
				chunk := searchChunk(33)
				chunk.ResultData.AllSearchCount = 12
				chunk.ResultData.TopK = p.Request.GetTopk()
				if batch {
					return &frame.SearchStreamBundle{Batch: &frame.SearchBatch{
						ExecutionMeta: frame.NewExecutionMeta(p.Binding, winningPlans()), Results: []*internalpb.SearchResults{chunk},
					}}, nil
				}
				return &frame.SearchStreamBundle{Stream: finitePipe(io.EOF, chunk), GetPlans: winningPlans}, nil
			}).Build().UnPatch()
			var b dag.Builder
			input := dag.AddInput[*frame.PackedPlaceholder](&b, "packed")
			scan := StreamSearchNode{ID: "stream", Plan: plan, Placeholder: input, Scanner: &scanSource{}}
			require.Equal(t, frame.KindScan, scan.Spec().Kind)
			require.Equal(t, dag.OutputMaterialized, scan.Spec().OutputMode)
			hits := dag.Add(&b, scan)
			spec := frame.SearchOutputSpec{CollectionName: "alias", PrimaryField: schema().Fields[0], UserOutputFields: []string{"val"}}
			project := dag.Add(&b, SearchProjectNode("project", hits, frame.SearchProjectSpec{Schema: schema(), Output: &spec, TranslatedOutputFields: []string{"val"}}))
			wire := dag.Add(&b, SearchWireFinalizeNode{ID: "wire", Input: project, Wire: frame.SearchWireSpec{WireSpec: frame.WireSpec{MeasureReturnedBytes: true}, Output: spec}})
			result, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(t.Context(), graph(t, &b, wire.NodeID()), input.Bind(&frame.PackedPlaceholder{Nq: 1, PlaceholderGroup: []byte{4}}))
			require.NoError(t, err)
			require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 2, ScannedTotalBytes: 7}, result.Cost)
			out, err := dag.MustRead(result, wire)
			require.NoError(t, err)
			require.True(t, proto.Equal(req, plan.Request))
			require.Equal(t, "alias", out.Result.CollectionName)
			require.EqualValues(t, 1, out.Result.Results.NumQueries)
			require.EqualValues(t, 12, out.Result.Results.AllSearchCount)
			require.EqualValues(t, 20, out.ReturnedBytes)
			require.Equal(t, "val", out.Result.Results.FieldsData[0].FieldName)
			require.Equal(t, map[string]uint64{"active": 11, "empty": 9}, out.ChannelSnapshots)
		})
	}
}

func TestStreamQueryNodeDAGToWire(t *testing.T) {
	paramtable.Init()
	plan := queryPlan()
	chunk := queryChunk(1)
	second := queryChunk(2)
	second.HasMoreResult = true
	pipe := finitePipe(io.EOF, chunk, second)
	defer mockey.Mock((*scanSource).QueryStream).Return(&frame.QueryStreamHandle{Stream: pipe, GetPlans: winningPlans}, nil).Build().UnPatch()
	var b dag.Builder
	scan := StreamQueryNode{ID: "stream", Plan: plan, Scanner: &scanSource{}}
	require.Equal(t, frame.KindScan, scan.Spec().Kind)
	require.Equal(t, dag.OutputMaterialized, scan.Spec().OutputMode)
	batch := dag.Add(&b, scan)
	page := dag.Add(&b, QueryMergeNode("page", batch, MergeSpec{Mode: frame.QueryPlain, Schema: schema(), ReduceType: reduce.IReduceNoOrder, Limit: 1, Offset: 1}))
	complement := dag.Add(&b, QueryComplementFieldsNode("complement", page, schema()))
	wire := dag.Add(&b, QueryWireFinalizeNode{ID: "wire", Input: complement, Wire: frame.QueryWireSpec{
		WireSpec: frame.WireSpec{MeasureReturnedBytes: true}, OutputFields: []string{"pk", "val"}, OutputFieldIDs: []int64{100, 101},
	}})
	result, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(t.Context(), graph(t, &b, batch.NodeID(), wire.NodeID()))
	require.NoError(t, err)
	require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 4, ScannedTotalBytes: 14}, result.Cost)
	merged, err := dag.MustRead(result, batch)
	require.NoError(t, err)
	require.True(t, merged.Results[0].HasMoreResult)
	out, err := dag.MustRead(result, wire)
	require.NoError(t, err)
	require.Equal(t, []int64{2}, out.Result.FieldsData[0].GetScalars().GetLongData().GetData())
	require.EqualValues(t, 16, out.ReturnedBytes)
	require.Equal(t, map[string]uint64{"active": 8, "empty": 9}, out.ChannelSnapshots)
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

func TestStreamSearchNodeHybridGroupByAndQuota(t *testing.T) {
	plan := searchPlan(1)
	sub := plan.Request.SubReqs[0]
	sub.Topk = 1
	sub.GroupByFieldId = 101
	plan.Request.IsAdvanced = false
	first, second := searchChunk(10), searchChunk(11)
	first.ResultData.GroupByFieldValue = longs(101, 3)
	second.ResultData.GroupByFieldValues = []*schemapb.FieldData{longs(101, 4)}
	defer mockey.Mock((*scanSource).SearchStream).To(func(_ *scanSource, _ context.Context, plan frame.CompiledSearchPlan, _ []error) (*frame.SearchStreamBundle, error) {
		assert.True(t, plan.Request.IsAdvanced)
		return &frame.SearchStreamBundle{SubStreams: []searchreducestream.ReduceStream{finitePipe(io.EOF, first, second)}}, nil
	}).Build().UnPatch()
	scan := StreamSearchNode{ID: "search", Plan: plan, Scanner: &scanSource{}}
	r, err := scan.Run(t.Context(), nil, nil)
	require.NoError(t, err)
	require.True(t, r.Output.IsAdvanced && r.Output.PreserveCandidates)
	require.False(t, plan.Request.IsAdvanced)
	require.Equal(t, []int64{10, 11}, r.Output.Results[0].Ids.GetIntId().GetData())
	require.Equal(t, []int64{3, 4}, r.Output.Results[0].GroupByFieldValues[0].GetScalars().GetLongData().GetData())
	scan.Plan.MaxOutputSize = 1
	_, err = scan.Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestStreamSearchNodeConcurrentRunsKeepRetriesLocal(t *testing.T) {
	const runs = 8
	var failures [runs]error
	for i := range failures {
		failures[i] = viewerror.NewViewInvalidated("path %d", i)
	}
	opened := make(chan int, runs)
	release := make(chan struct{})
	defer mockey.Mock((*scanSource).SearchStream).To(func(_ *scanSource, _ context.Context, plan frame.CompiledSearchPlan, history []error) (*frame.SearchStreamBundle, error) {
		i := int(plan.Request.PlaceholderGroup[0])
		if len(history) == 0 {
			opened <- i
			<-release
			return &frame.SearchStreamBundle{Stream: finitePipe[*internalpb.SearchResults](failures[i])}, nil
		}
		assert.Len(t, history, 1)
		assert.Same(t, failures[i], history[0])
		return &frame.SearchStreamBundle{Stream: finitePipe(io.EOF, searchChunk(int64(i)))}, nil
	}).Build().UnPatch()
	var b dag.Builder
	input := dag.AddInput[*frame.PackedPlaceholder](&b, "packed")
	plan := searchPlan(0)
	out := dag.Add(&b, StreamSearchNode{ID: "search", Placeholder: input, Plan: plan, Scanner: &scanSource{attempts: 2}})
	g := graph(t, &b, out.NodeID())
	executor := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger})
	var wg sync.WaitGroup
	for i := range runs {
		wg.Go(func() {
			r, err := executor.Run(t.Context(), g, input.Bind(&frame.PackedPlaceholder{Nq: 1, PlaceholderGroup: []byte{byte(i)}}))
			if !assert.NoError(t, err) {
				return
			}
			result, err := dag.MustRead(r, out)
			if assert.NoError(t, err) {
				assert.Equal(t, []int64{int64(i)}, result.Results[0].GetIds().GetIntId().GetData())
			}
		})
	}
	for range runs {
		awaitScan(t, opened)
	}
	close(release)
	wg.Wait()
	require.Empty(t, plan.Request.PlaceholderGroup)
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

func TestStreamQueryCancellationDuringSetupAndClassification(t *testing.T) {
	for _, cancelAtOpen := range []bool{true, false} {
		func() {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer mockey.Mock((*scanSource).QueryStream).To(func(_ *scanSource, _ context.Context, _ frame.CompiledQueryPlan, _ []error) (*frame.QueryStreamHandle, error) {
				if cancelAtOpen {
					cancel()
				}
				return nil, merr.ErrQueryViewNotReady
			}).Build().UnPatch()
			classified := false
			n := StreamQueryNode{Plan: queryPlan(), Scanner: &scanSource{}, Classify: func(_ context.Context, err error) error {
				classified = true
				cancel()
				return err
			}}
			_, err := n.Run(ctx, nil, nil)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, !cancelAtOpen, classified)
		}()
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
