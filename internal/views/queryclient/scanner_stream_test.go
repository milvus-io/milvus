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

package queryclient

import (
	"context"
	"io"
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
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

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
		Request: req, Binding: &frame.ReadBinding{ReadSchema: scanFixtureSchema()}, MaxOutputSize: 1 << 20,
		Reduce: frame.SearchReduceSpec{Schema: scanFixtureSchema(), PKType: schemapb.DataType_Int64, QueryInfos: []*planpb.QueryInfo{{}}},
	}
}

func queryPlan() frame.CompiledQueryPlan {
	return frame.CompiledQueryPlan{Request: &internalpb.RetrieveRequest{Limit: 2}, Binding: &frame.ReadBinding{ReadSchema: scanFixtureSchema()}, MaxOutputSize: 1 << 20}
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
	data := newTestSearchChunk(1, []int64{id}, []float32{.7}).ResultData
	data.FieldsData = []*schemapb.FieldData{shardTestField(101, id)}
	return &internalpb.SearchResults{
		ResultData: data, MetricType: "IP", FeatureBits: 1, ScannedRemoteBytes: 2, ScannedTotalBytes: 7,
		CostAggregation: &internalpb.CostAggregation{TotalRelatedDataSize: 20},
		ChannelsMvcc:    map[string]uint64{"active": 11}, IsTopkReduce: true, IsRecallEvaluation: true,
	}
}

func queryChunk(id int64) *internalpb.RetrieveResults {
	r := newTestQueryChunk([]int64{id})
	r.FieldsData = []*schemapb.FieldData{shardTestField(100, id), shardTestField(101, id*10)}
	r.Status = merr.Success()
	r.ScannedRemoteBytes = 2
	r.ScannedTotalBytes = 7
	r.CostAggregation = &internalpb.CostAggregation{TotalRelatedDataSize: 20}
	r.FeatureBits = 1
	return r
}

func scanGraph(t *testing.T, b *dag.Builder, outputs ...dag.NodeID) *dag.Graph {
	t.Helper()
	g, err := b.Build(outputs...)
	require.NoError(t, err)
	return g
}

func streamScanner(t *testing.T, attempts int, probe func() error) *shardScanner {
	t.Helper()
	cfg := ViewQueryClientConfig{MaxRetries: attempts}
	if probe != nil {
		cfg.LoadInfoClient = patchLoadCheck(t, func(context.Context, *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
			return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(probe())}, nil
		}).client
	}
	return testViewClient(t, cfg).scanner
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
			defer mockey.Mock((*shardScanner).openSearchStream).Return(bundle, nil).Build().UnPatch()
			scan := nodes.StreamSearchNode{ID: "scan", Plan: searchPlan(tc.paths), Scanner: streamScanner(t, 3, nil)}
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
	defer mockey.Mock((*shardScanner).openQueryStream).Return(&frame.QueryStreamHandle{Stream: p}, nil).Build().UnPatch()
	scan := nodes.StreamQueryNode{Plan: queryPlan(), Scanner: streamScanner(t, 3, func() error {
		t.Error("classified cancellation")
		return merr.ErrCollectionNotLoaded
	})}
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
	defer mockey.Mock((*shardScanner).openSearchStream).Return(bundle, nil).Build().UnPatch()
	scan := nodes.StreamSearchNode{ID: "scan", Plan: searchPlan(2), Scanner: streamScanner(t, 1, nil)}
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
	failures := []error{
		&workNodeFailure{node: qviews.NewQueryNode(1), shardID: qviews.ShardID{ReplicaID: 11}, err: viewerror.NewViewInvalidated("worker one")},
		&workNodeFailure{node: qviews.NewQueryNode(2), shardID: qviews.ShardID{ReplicaID: 12}, err: status.Error(codes.Unavailable, "worker two")},
		viewerror.NewViewNotFound("worker three"),
	}
	for _, success := range []bool{false, true} {
		t.Run(map[bool]string{false: "exhausted", true: "recovered"}[success], func(t *testing.T) {
			opened, classified := 0, 0
			var previous *chunkPipe[*internalpb.SearchResults]
			defer mockey.Mock((*shardScanner).openSearchStream).To(func(_ *shardScanner, _ context.Context, plan frame.CompiledSearchPlan, retries []error) (*frame.SearchStreamBundle, error) {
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
				chunk.ResultData.GroupByFieldValues = []*schemapb.FieldData{shardTestField(101, int64(opened))}
				previous = finitePipe(end, chunk)
				return &frame.SearchStreamBundle{Stream: previous, GetPlans: winningPlans}, nil
			}).Build().UnPatch()
			plan := searchPlan(0)
			plan.OrderBy = true
			plan.Request.Offset = 1
			plan.Request.GroupByFieldIds = []int64{101}
			plan.ReduceStreamChunkBytes = 128
			scan := nodes.StreamSearchNode{ID: "search", Plan: plan, Scanner: streamScanner(t, len(failures), func() error {
				classified++
				assert.Equal(t, len(failures), opened)
				return merr.ErrCollectionNotLoaded
			})}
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
			defer mockey.Mock((*shardScanner).openQueryStream).To(func(_ *shardScanner, _ context.Context, _ frame.CompiledQueryPlan, retries []error) (*frame.QueryStreamHandle, error) {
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
			plan := queryPlan()
			plan.Binding.PartitionIDs = []int64{42}
			scan := nodes.StreamQueryNode{ID: "query", Plan: plan, Scanner: streamScanner(t, 2, func() error {
				classified++
				assert.Equal(t, 2, opens)
				return nil // Successful load probe no longer lists partition 42.
			})}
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
	classify := func() error {
		count++
		return merr.ErrCollectionNotLoaded
	}
	source := streamScanner(t, 3, classify)
	source.shardResolver = &scanResolver{vchannels: []string{"active"}}
	search := nodes.BatchSearchScanNode{Plan: searchPlan(0), Scanner: source}
	query := nodes.BatchQueryScanNode{Plan: queryPlan(), Scanner: source}
	defer mockey.Mock((*shardViewQueryClient).Search).Return(nil, viewerror.NewViewNotFound("released")).Build().UnPatch()
	defer mockey.Mock((*shardViewQueryClient).Query).Return(nil, merr.ErrParameterInvalid).Build().UnPatch()
	_, err := search.Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	_, err = query.Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, 1, count)
	setup := mockey.Mock((*shardScanner).openSearchStream).Return(nil, merr.ErrQueryViewNotReady).Build()
	defer setup.UnPatch()
	_, err = nodes.StreamSearchNode(search).Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.Equal(t, 1, setup.Times())
	require.Equal(t, 2, count)
	terminal := finitePipe[*internalpb.RetrieveResults](io.EOF)
	terminal.closeErr = merr.ErrServiceUnavailable
	closed := mockey.Mock((*shardScanner).openQueryStream).Return(&frame.QueryStreamHandle{Stream: terminal}, nil).Build()
	defer closed.UnPatch()
	_, err = nodes.StreamQueryNode(query).Run(t.Context(), nil, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.Equal(t, 1, closed.Times())
	require.Equal(t, 3, count)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = nodes.StreamQueryNode(query).Run(ctx, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, closed.Times())
}

func TestStreamSearchNodeDAGToWire(t *testing.T) {
	paramtable.Init()
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "stream", true: "legacy_batch"}[batch], func(t *testing.T) {
			plan := searchPlan(0)
			plan.Request.Nq = 2
			var observed int
			plan.OnScanned = func(meta frame.ExecutionMeta) {
				observed++
				assert.Equal(t, map[string]uint64{"active": 11, "empty": 9}, meta.ChannelSnapshots)
			}
			plan.Request.PlaceholderGroup = []byte{7}
			req := proto.Clone(plan.Request)
			defer mockey.Mock((*shardScanner).openSearchStream).To(func(_ *shardScanner, _ context.Context, p frame.CompiledSearchPlan, errors []error) (*frame.SearchStreamBundle, error) {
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
			scan := nodes.StreamSearchNode{ID: "stream", Plan: plan, Placeholder: input, Scanner: streamScanner(t, 1, nil)}
			require.Equal(t, frame.KindScan, scan.Spec().Kind)
			require.Equal(t, dag.OutputMaterialized, scan.Spec().OutputMode)
			hits := dag.Add(&b, scan)
			spec := frame.SearchOutputSpec{CollectionName: "alias", PrimaryField: scanFixtureSchema().Fields[0], UserOutputFields: []string{"val"}}
			project := dag.Add(&b, nodes.SearchProjectNode("project", hits, frame.SearchProjectSpec{Schema: scanFixtureSchema(), Output: &spec, TranslatedOutputFields: []string{"val"}}))
			wire := dag.Add(&b, nodes.SearchWireFinalizeNode{ID: "wire", Input: project, Wire: frame.SearchWireSpec{WireSpec: frame.WireSpec{MeasureReturnedBytes: true}, Output: spec}})
			result, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(t.Context(), scanGraph(t, &b, wire.NodeID()), input.Bind(&frame.PackedPlaceholder{Nq: 1, PlaceholderGroup: []byte{4}}))
			require.NoError(t, err)
			require.Equal(t, segcore.StorageCost{ScannedRemoteBytes: 2, ScannedTotalBytes: 7}, result.Cost)
			out, err := dag.MustRead(result, wire)
			require.NoError(t, err)
			require.True(t, proto.Equal(req, plan.Request))
			require.Equal(t, "alias", out.Result.CollectionName)
			require.Equal(t, 1, observed)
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
	defer mockey.Mock((*shardScanner).openQueryStream).Return(&frame.QueryStreamHandle{Stream: pipe, GetPlans: winningPlans}, nil).Build().UnPatch()
	var b dag.Builder
	scan := nodes.StreamQueryNode{ID: "stream", Plan: plan, Scanner: streamScanner(t, 1, nil)}
	require.Equal(t, frame.KindScan, scan.Spec().Kind)
	require.Equal(t, dag.OutputMaterialized, scan.Spec().OutputMode)
	batch := dag.Add(&b, scan)
	page := dag.Add(&b, nodes.QueryMergeNode("page", batch, nodes.MergeSpec{Mode: frame.QueryPlain, Schema: scanFixtureSchema(), ReduceType: reduce.IReduceNoOrder, Limit: 1, Offset: 1}))
	complement := dag.Add(&b, nodes.QueryComplementFieldsNode("complement", page, scanFixtureSchema()))
	wire := dag.Add(&b, nodes.QueryWireFinalizeNode{ID: "wire", Input: complement, Wire: frame.QueryWireSpec{
		WireSpec: frame.WireSpec{MeasureReturnedBytes: true}, OutputFields: []string{"pk", "val"}, OutputFieldIDs: []int64{100, 101},
	}})
	result, err := dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger}).Run(t.Context(), scanGraph(t, &b, batch.NodeID(), wire.NodeID()))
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

func TestStreamSearchNodeHybridGroupByAndQuota(t *testing.T) {
	plan := searchPlan(1)
	sub := plan.Request.SubReqs[0]
	sub.Topk = 1
	sub.GroupByFieldId = 101
	plan.Request.IsAdvanced = false
	first, second := searchChunk(10), searchChunk(11)
	first.ResultData.GroupByFieldValue = shardTestField(101, 3)
	second.ResultData.GroupByFieldValues = []*schemapb.FieldData{shardTestField(101, 4)}
	defer mockey.Mock((*shardScanner).openSearchStream).To(func(_ *shardScanner, _ context.Context, plan frame.CompiledSearchPlan, _ []error) (*frame.SearchStreamBundle, error) {
		assert.True(t, plan.Request.IsAdvanced)
		return &frame.SearchStreamBundle{SubStreams: []searchreducestream.ReduceStream{finitePipe(io.EOF, first, second)}}, nil
	}).Build().UnPatch()
	scan := nodes.StreamSearchNode{ID: "search", Plan: plan, Scanner: streamScanner(t, 1, nil)}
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
	defer mockey.Mock((*shardScanner).openSearchStream).To(func(_ *shardScanner, _ context.Context, plan frame.CompiledSearchPlan, history []error) (*frame.SearchStreamBundle, error) {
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
	out := dag.Add(&b, nodes.StreamSearchNode{ID: "search", Placeholder: input, Plan: plan, Scanner: streamScanner(t, 2, nil)})
	g := scanGraph(t, &b, out.NodeID())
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

func TestStreamQueryCancellationDuringSetupAndClassification(t *testing.T) {
	for _, cancelAtOpen := range []bool{true, false} {
		t.Run(map[bool]string{true: "setup", false: "classification"}[cancelAtOpen], func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			defer mockey.Mock((*shardScanner).openQueryStream).To(func(_ *shardScanner, _ context.Context, _ frame.CompiledQueryPlan, _ []error) (*frame.QueryStreamHandle, error) {
				if cancelAtOpen {
					cancel()
				}
				return nil, merr.ErrQueryViewNotReady
			}).Build().UnPatch()
			classified := false
			n := nodes.StreamQueryNode{Plan: queryPlan(), Scanner: streamScanner(t, 1, func() error {
				classified = true
				cancel()
				return merr.ErrQueryViewNotReady
			})}
			_, err := n.Run(ctx, nil, nil)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, !cancelAtOpen, classified)
		})
	}
}

func TestScanRuntimeOpenRetryBudget(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int
		failure  error
		want     error
		attempts int
	}{
		{"local view", 3, viewerror.NewViewNotFound("not ready"), merr.ErrQueryViewNotReady, 3},
		{"wire view", 2, streamViewError(viewpb.ViewCode_VIEW_CODE_VIEW_INVALIDATED, "retired"), merr.ErrQueryViewNotReady, 2},
		{"zero budget", 0, viewerror.NewOnShutdownError("shutdown"), merr.ErrServiceUnavailable, 1},
		{"transport", 3, status.Error(codes.Unavailable, "unavailable"), merr.ErrServiceUnavailable, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Fail in discovery to exercise the actual scanSearch / scanQuery
			// path. Early conversion here would suppress ViewError retries.
			scanner := streamScanner(t, 1, nil)
			scanner.shardClient.maxRetries = tc.limit
			scanner.shardResolver = &scanResolver{}
			open := mockey.Mock((*scanResolver).ResolveVChannels).Return(nil, tc.failure).Build()
			defer open.UnPatch()
			_, err := scanner.SearchStream(t.Context(), searchPlan(0), nil)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.attempts, open.Times())
			_, err = scanner.QueryStream(t.Context(), queryPlan(), nil)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, 2*tc.attempts, open.Times())
		})
	}
}

func TestScanRuntimeBatchFallbackAfterFailedReceive(t *testing.T) {
	scanner := streamScanner(t, 2, nil)
	worker := &workNodeFailure{node: qviews.NewQueryNode(7), shardID: qviews.ShardID{ReplicaID: 3}, err: status.Error(codes.Unavailable, "dropped")}
	stream := finitePipe(worker, queryChunk(1))
	defer mockey.Mock((*shardScanner).scanQuery).To(func(_ context.Context, req *queryScanRequest) (*queryScanResult, error) {
		require.True(t, req.AllowStreaming)
		if len(req.RetryErrors) == 0 {
			return &queryScanResult{Stream: stream}, nil
		}
		require.EqualValues(t, 1, stream.closes.Load())
		require.Same(t, worker, req.RetryErrors[0])
		return &queryScanResult{Results: []*internalpb.RetrieveResults{queryChunk(7)}, Plans: winningPlans()}, nil
	}).Build().UnPatch()
	plan := queryPlan()
	var observations int
	plan.OnScanned = func(meta frame.QueryMeta) {
		observations++
		require.Equal(t, map[string]uint64{"active": 8, "empty": 9}, meta.ChannelSnapshots)
		require.EqualValues(t, 7, meta.ScanCost.ScannedTotalBytes)
	}
	result, err := (nodes.StreamQueryNode{Plan: plan, Scanner: scanner}).Run(t.Context(), nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, observations)
	require.Equal(t, []int64{7}, result.Output.Results[0].GetIds().GetIntId().GetData())

	search := searchPlan(0)
	search.Request.CollectSearchReadUsage = true
	defer mockey.Mock((*shardScanner).scanSearch).Return(searchRows(searchChunk(9)), nil).Build().UnPatch()
	// A batch fallback must not invoke the stream consumer, even on a
	// metering failure. The runtime still returns the terminal error.
	_, err = scanner.SearchStream(t.Context(), search, nil)
	require.ErrorContains(t, err, "did not report read usage")
}

func TestSearchFallbackRecordsReadBeforeReduction(t *testing.T) {
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	scanner := streamScanner(t, 3, nil)
	plan := searchPlan(0)
	plan.Request.CollectSearchReadUsage = true
	observed := 0
	plan.OnScanned = func(meta frame.ExecutionMeta) {
		observed++
		require.EqualValues(t, 7, meta.ScanCost.ScannedTotalBytes)
	}
	row := searchChunk(9)
	row.SearchReadUsage = &internalpb.QueryReadUsage{DataBytes: 18}
	open := mockey.Mock((*shardScanner).scanSearch).Return(searchRows(row), nil).Build()
	defer open.UnPatch()
	// Even a retryable error from local reduction is outside stream recovery.
	defer mockey.Mock(nodes.ReduceSearchPath).Return(nil, status.Error(codes.Unavailable, "reduction failed")).Build().UnPatch()
	_, err := scanner.SearchStream(ctx, plan, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, 1, open.Times())
	require.Equal(t, 1, observed)
	report, err := usage.Bytes(0)
	require.NoError(t, err)
	require.EqualValues(t, 18, report.Queried)
}
