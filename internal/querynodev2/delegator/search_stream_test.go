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

package delegator

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/cluster"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type testSearchChunks struct {
	chunks []*internalpb.SearchResults
	closed bool
}

func (s *testSearchChunks) Recv() (*internalpb.SearchResults, error) {
	if len(s.chunks) == 0 {
		return nil, io.EOF
	}
	next := s.chunks[0]
	s.chunks = s.chunks[1:]
	return next, nil
}

func (s *testSearchChunks) Close() error {
	s.closed = true
	return nil
}

func (s *testSearchChunks) Interrupt() (*internalpb.SearchResults, error) {
	return nil, merr.ErrServiceUnimplemented
}

func TestDelegatorSearchReduceStreamBatchParity(t *testing.T) {
	t.Run("plain", func(t *testing.T) { testDelegatorSearchReduceStreamBatchParity(t, false) })
	t.Run("grouped", func(t *testing.T) { testDelegatorSearchReduceStreamBatchParity(t, true) })
}

func testDelegatorSearchReduceStreamBatchParity(t *testing.T, grouped bool) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
	schemaPatch := mockey.Mock((*segments.Collection).Schema).Return(schema).Build()
	defer schemaPatch.UnPatch()

	ctx := context.Background()
	req := &querypb.SearchRequest{
		Req: &internalpb.SearchRequest{Nq: 1, Topk: 3, MetricType: "IP"},
	}
	makeResult := func(ids []int64, scores []float32, responseTime int64) *internalpb.SearchResults {
		return &internalpb.SearchResults{
			Status: merr.Success(), MetricType: "IP", NumQueries: 1, TopK: 3,
			CostAggregation: &internalpb.CostAggregation{ResponseTime: responseTime, TotalRelatedDataSize: 40},
			ResultData: &schemapb.SearchResultData{
				NumQueries: 1, TopK: 3, Topks: []int64{int64(len(ids))}, Scores: scores, AllSearchCount: 10,
				Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
			},
		}
	}
	batch := []*internalpb.SearchResults{
		makeResult([]int64{1, 3, 5}, []float32{1, 0.75, 0.5}, 10),
		makeResult([]int64{1, 2, 4}, []float32{0.99, 0.8, 0.7}, 20),
		{Status: merr.Success(), CostAggregation: &internalpb.CostAggregation{ResponseTime: 30, TotalRelatedDataSize: 90}},
	}
	info := reduce.NewReduceSearchResultInfo(1, 3).WithMetricType("IP")
	if grouped {
		req.Req.GroupByFieldId, req.Req.GroupSize = 101, 2
		info.WithGroupByFieldIds([]int64{101}).WithGroupSize(2)
		// Two workers repeat PK 1. Group 7 fills before PKs 3 and 4,
		// but the lower-scoring NULL group must still reach Proxy.
		for i, values := range [][]any{{int64(7), int64(7), nil}, {int64(8), int64(7), int64(7)}} {
			b, err := typeutil.NewFieldDataBuilder(schemapb.DataType_Int64, false, len(values))
			require.NoError(t, err)
			for _, v := range values {
				b.Add(v)
			}
			batch[i].ResultData.GroupByFieldValue = b.Build()
		}
	}
	tasks := make([]subTask[*querypb.SearchRequest], len(batch))
	open := make([]*testSearchChunks, len(batch))
	for i, r := range batch {
		open[i] = &testSearchChunks{}
		require.NoError(t, searchreducestream.SplitSearchResult(proto.CloneOf(r), 1, 3, 1, func(chunk *internalpb.SearchResults) error {
			open[i].chunks = append(open[i].chunks, chunk)
			return nil
		}))
		worker := cluster.NewMockWorker(t)
		worker.EXPECT().SearchSegmentsStream(mock.Anything, req, int32(1)).Return(open[i], nil).Once()
		tasks[i] = subTask[*querypb.SearchRequest]{worker: worker, targetID: int64(i), req: req}
	}
	var merged *internalpb.SearchResults
	_, err := (&shardDelegator{collection: &segments.Collection{}}).reduceSearchStreams(ctx, req, 1, tasks, func(chunk *internalpb.SearchResults) error {
		require.Len(t, chunk.GetResultData().GetScores(), 1)
		if merged == nil {
			merged = chunk
		} else {
			merged.ResultData = searchreducestream.AppendSearchData(merged.ResultData, chunk.ResultData)
		}
		return nil
	})
	require.NoError(t, err)
	want, err := segments.ReduceSearchResults(ctx, batch, info)
	require.NoError(t, err)
	wantData, err := segments.DecodeSearchResults(ctx, []*internalpb.SearchResults{want})
	require.NoError(t, err)
	require.Len(t, wantData, 1)
	require.True(t, proto.Equal(wantData[0], merged.GetResultData()), "Batch %v; stream %v", wantData[0], merged.GetResultData())
	require.True(t, proto.Equal(want.GetCostAggregation(), merged.GetCostAggregation()))
	if grouped {
		require.Equal(t, []int64{1, 2, 5}, merged.GetResultData().GetIds().GetIntId().GetData())
	} else {
		require.Equal(t, []int64{1, 2, 3}, merged.GetResultData().GetIds().GetIntId().GetData())
	}
	for _, stream := range open {
		require.True(t, stream.closed)
	}
}

func TestDelegatorSearchReduceStreamCancelsBlockedWorker(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
	schemaPatch := mockey.Mock((*segments.Collection).Schema).Return(schema).Build()
	defer schemaPatch.UnPatch()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req := &querypb.SearchRequest{Req: &internalpb.SearchRequest{}}
	started := make(chan struct{})
	a, b := cluster.NewMockWorker(t), cluster.NewMockWorker(t)
	a.EXPECT().SearchSegmentsStream(mock.Anything, req, int32(1)).RunAndReturn(func(context.Context, *querypb.SearchRequest, int32) (searchreducestream.ReduceStream, error) {
		<-started
		return nil, merr.ErrCollectionNotLoaded
	}).Once()
	b.EXPECT().SearchSegmentsStream(mock.Anything, req, int32(1)).RunAndReturn(func(ctx context.Context, _ *querypb.SearchRequest, _ int32) (searchreducestream.ReduceStream, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}).Once()
	_, err := (&shardDelegator{collection: &segments.Collection{}}).reduceSearchStreams(ctx, req, 1, []subTask[*querypb.SearchRequest]{
		{req: req, targetID: 1, worker: a}, {req: req, targetID: 2, worker: b},
	}, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.NoError(t, ctx.Err())
}

type firstChunkWorker[T any] struct {
	first   T
	ready   bool
	ctx     context.Context
	blocked chan<- struct{}
	closed  *atomic.Int32
}

func (w *firstChunkWorker[T]) Recv() (T, error) {
	if !w.ready {
		w.ready = true
		return w.first, nil
	}
	select {
	case w.blocked <- struct{}{}:
	default:
	}
	<-w.ctx.Done()
	var zero T
	return zero, w.ctx.Err()
}
func (w *firstChunkWorker[T]) Close() error { w.closed.Add(1); return nil }
func (w *firstChunkWorker[T]) Interrupt() (T, error) {
	var zero T
	return zero, merr.ErrServiceUnimplemented
}

type pinnedStreamServer struct {
	querypb.UnimplementedQueryNodeServer
	delegator ShardDelegator
	done      chan struct{}
}

func (s *pinnedStreamServer) SearchStream(stream querypb.QueryNode_SearchStreamServer) error {
	defer close(s.done)
	open, err := stream.Recv()
	if err != nil {
		return err
	}
	return s.delegator.SearchReduceStream(stream.Context(), open.GetRequest(), open.GetChunkBytes(), stream.Send)
}

func (s *pinnedStreamServer) QueryReduceStream(stream querypb.QueryNode_QueryReduceStreamServer) error {
	defer close(s.done)
	open, err := stream.Recv()
	if err != nil {
		return err
	}
	return s.delegator.QueryReduceStream(stream.Context(), open.GetRequest(), open.GetChunkBytes(), stream.Send)
}

// The next worker read never returns data. A whole-result leader would time
// out before Proxy saw anything. Closing the RPC must also release the pin.
func (s *DelegatorSuite) TestOrderedReduceStreamFirstChunk() {
	s.delegator.Start()
	paramtable.SetNodeID(1)
	s.initSegments()
	sd := s.delegator.(*shardDelegator)
	for _, op := range []string{"query", "search", "grouped_search", "hybrid", "grouped_hybrid"} {
		s.Run(op, func() {
			t := s.T()
			hybrid := op == "hybrid" || op == "grouped_hybrid"
			grouped := op == "grouped_search" || op == "grouped_hybrid"
			s.workerManager.ExpectedCalls = nil
			snap := sd.distribution.current.Load()
			refs := snap.inUse.Load()
			var opened, closed atomic.Int32
			blocked := make(chan struct{}, 1)
			w := cluster.NewMockWorker(t)
			s.workerManager.EXPECT().GetWorker(mock.Anything, mock.Anything).Return(w, nil)
			newIDs := func() *schemapb.IDs {
				first := int64(opened.Add(1)) * 10
				return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{first, first + 1}}}}
			}
			if op != "query" {
				w.EXPECT().SearchSegmentsStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(func(ctx context.Context, req *querypb.SearchRequest, _ int32) (searchreducestream.ReduceStream, error) {
					if hybrid && req.GetReq().GetDsl() == "empty" {
						return &testSearchChunks{}, nil
					}
					data := &schemapb.SearchResultData{NumQueries: 1, TopK: 10, Topks: []int64{2}, Scores: []float32{1, 0}, Ids: newIDs()}
					if grouped {
						data.GroupByFieldValue = &schemapb.FieldData{Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{
							Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: data.Ids.GetIntId()}},
						}}
					}
					return &firstChunkWorker[*internalpb.SearchResults]{ctx: ctx, blocked: blocked, closed: &closed, first: &internalpb.SearchResults{Status: merr.Success(), MetricType: "IP", ResultData: data}}, nil
				})
			} else {
				w.EXPECT().QuerySegmentsReduceStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(func(ctx context.Context, _ *querypb.QueryRequest, _ int32) (queryutil.ReduceStream, error) {
					ids := newIDs()
					return &firstChunkWorker[*internalpb.RetrieveResults]{ctx: ctx, blocked: blocked, closed: &closed, first: &internalpb.RetrieveResults{Ids: ids, Status: merr.Success(), FieldsData: []*schemapb.FieldData{{FieldId: 100, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: ids.GetIntId()}}}}}}}, nil
				})
			}
			listener := bufconn.Listen(1 << 16)
			server := grpc.NewServer()
			svc := &pinnedStreamServer{delegator: sd, done: make(chan struct{})}
			querypb.RegisterQueryNodeServer(server, svc)
			go server.Serve(listener)
			defer server.Stop()
			conn, err := grpc.NewClient("passthrough:///leader", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
			require.NoError(t, err)
			defer conn.Close()
			client := querypb.NewQueryNodeClient(conn)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			channels := []string{s.vchannelName}
			if op != "query" {
				rpc, err := client.SearchStream(ctx)
				require.NoError(t, err)
				req := &internalpb.SearchRequest{Base: commonpbutil.NewMsgBase(), FieldId: 101, Nq: 1, Topk: 10}
				if hybrid {
					req.IsAdvanced = true
					req.SubReqs = []*internalpb.SubSearchRequest{{FieldId: 101, Nq: 1, Topk: 10}, {FieldId: 101, Nq: 1, Topk: 10, Dsl: "empty"}}
				}
				if grouped {
					req.GroupByFieldId, req.GroupSize = 100, 2
					for _, sub := range req.SubReqs {
						sub.GroupByFieldId, sub.GroupSize = 100, 2
					}
				}
				require.NoError(t, rpc.Send(&querypb.SearchStreamRequest{Request: &querypb.SearchRequest{Req: req, DmlChannels: channels}, ChunkBytes: 1}))
				require.NoError(t, rpc.CloseSend())
				first, err := rpc.Recv()
				require.NoError(t, err)
				if hybrid {
					// A must send a hit and B its empty Chunk without waiting for A's blocked worker.
					var hit, emptyChunk bool
					for {
						require.Len(t, first.GetSubResults(), 1)
						sub := first.GetSubResults()[0]
						if sub.GetReqIndex() == 0 {
							require.Len(t, sub.GetResultData().GetScores(), 1)
							if grouped {
								require.Len(t, sub.GetResultData().GetGroupByFieldValues(), 1)
							}
							hit = true
						} else if sub.GetReqIndex() == 1 && len(sub.GetResultData().GetScores()) == 0 {
							emptyChunk = true
						}
						if hit && emptyChunk {
							break
						}
						first, err = rpc.Recv()
						require.NoError(t, err)
					}
				} else {
					require.Len(t, first.GetResultData().GetScores(), 1)
				}
				if op == "grouped_search" {
					require.Len(t, first.GetResultData().GetGroupByFieldValues(), 1)
					require.Equal(t, first.GetResultData().GetIds().GetIntId().GetData(), first.GetResultData().GroupByFieldValues[0].GetScalars().GetLongData().GetData())
				}
			} else {
				first, stream, err := queryutil.OpenQueryReduceStream(ctx, client, &querypb.QueryRequest{Req: &internalpb.RetrieveRequest{Base: commonpbutil.NewMsgBase(), Limit: -1}, DmlChannels: channels}, 1, false)
				require.NoError(t, err)
				defer stream.Close()
				require.Len(t, first.GetIds().GetIntId().GetData(), 1)
			}
			select {
			case <-blocked:
			case <-ctx.Done():
				t.Fatal("delegator never reached the blocked worker read")
			}
			require.Greater(t, snap.inUse.Load(), refs)
			cancel()
			select {
			case <-svc.done:
			case <-time.After(5 * time.Second):
				t.Fatal("cancellation did not release delegator")
			}
			require.Greater(t, opened.Load(), int32(1))
			require.Equal(t, opened.Load(), closed.Load())
			require.Equal(t, refs, snap.inUse.Load())
		})
	}
}

func TestDelegatorStreamLateWorkerMismatchAfterSegmentMove(t *testing.T) {
	paramtable.Init()
	prevNodeID := paramtable.GetNodeID()
	paramtable.SetNodeID(1)
	defer paramtable.SetNodeID(prevNodeID)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
	schemaPatch := mockey.Mock((*segments.Collection).Schema).Return(schema).Build()
	defer schemaPatch.UnPatch()

	const oldWorker, newWorker int64 = 10, 20
	const movedSegment, unmovedSegment int64 = 101, 102
	for _, op := range []string{"search", "query"} {
		for _, scope := range []querypb.DataScope{querypb.DataScope_Historical, querypb.DataScope_Streaming} {
			t.Run(op+"_"+scope.String(), func(t *testing.T) {
				dist := NewDistribution("channel", NewChannelQueryView(nil, nil, nil, initialTargetVersion))
				dist.AddDistributions(
					SegmentEntry{NodeID: oldWorker, SegmentID: movedSegment, Version: 1},
					SegmentEntry{NodeID: oldWorker, SegmentID: unmovedSegment, Version: 1},
				)
				worker := cluster.NewMockWorker(t)
				mismatch := merr.WrapErrNodeNotMatch(oldWorker, newWorker)
				sd := &shardDelegator{collection: &segments.Collection{}, distribution: dist}
				moveSegment := func() {
					dist.AddDistributions(SegmentEntry{NodeID: newWorker, SegmentID: movedSegment, Version: 2})
				}
				var err error
				if op == "search" {
					taskReq := &querypb.SearchRequest{
						Req:        &internalpb.SearchRequest{Base: commonpbutil.NewMsgBase(commonpbutil.WithTargetID(oldWorker))},
						Scope:      scope,
						SegmentIDs: []int64{movedSegment, unmovedSegment},
					}
					worker.EXPECT().SearchSegmentsStream(mock.Anything, taskReq, int32(1)).
						Run(func(context.Context, *querypb.SearchRequest, int32) { moveSegment() }).
						Return(nil, mismatch).Once()
					_, err = sd.reduceSearchStreams(context.Background(), taskReq, 1, []subTask[*querypb.SearchRequest]{
						{req: taskReq, targetID: oldWorker, worker: worker},
					}, nil)
				} else {
					taskReq := &querypb.QueryRequest{
						Req:        &internalpb.RetrieveRequest{Base: commonpbutil.NewMsgBase(commonpbutil.WithTargetID(oldWorker))},
						Scope:      scope,
						SegmentIDs: []int64{movedSegment, unmovedSegment},
					}
					worker.EXPECT().QuerySegmentsReduceStream(mock.Anything, taskReq, int32(1)).
						Run(func(context.Context, *querypb.QueryRequest, int32) { moveSegment() }).
						Return(nil, mismatch).Once()
					_, err = sd.reduceQueryStreams(context.Background(), taskReq, 1, []subTask[*querypb.QueryRequest]{
						{req: taskReq, targetID: oldWorker, worker: worker},
					}, nil)
				}
				require.ErrorIs(t, err, mismatch)
				moved := dist.sealedSegments[movedSegment]
				require.Equal(t, newWorker, moved.NodeID)
				require.EqualValues(t, 2, moved.Version)
				require.False(t, moved.Offline)
				require.Equal(t, scope == querypb.DataScope_Historical, dist.sealedSegments[unmovedSegment].Offline)
			})
		}
	}
}

func TestDelegatorStreamUnavailableSegmentError(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
		FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true,
	}}}
	schemaPatch := mockey.Mock((*segments.Collection).Schema).Return(schema).Build()
	defer schemaPatch.UnPatch()

	sd := &shardDelegator{collection: &segments.Collection{}}
	for _, tc := range []struct {
		name      string
		targetID  int64
		wantErr   error
		retryable bool
	}{
		{"unavailable_placeholder", -1, merr.ErrServiceUnavailable, true},
		{"missing_worker", 10, merr.ErrServiceInternal, false},
	} {
		t.Run("search_"+tc.name, func(t *testing.T) {
			req := &querypb.SearchRequest{
				Req:        &internalpb.SearchRequest{},
				SegmentIDs: []int64{101, 102},
			}
			_, err := sd.reduceSearchStreams(context.Background(), req, 1, []subTask[*querypb.SearchRequest]{
				{req: req, targetID: tc.targetID},
			}, nil)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.retryable, merr.IsRetryableErr(err))
		})
		t.Run("query_"+tc.name, func(t *testing.T) {
			req := &querypb.QueryRequest{
				Req:        &internalpb.RetrieveRequest{},
				SegmentIDs: []int64{101, 102},
			}
			_, err := sd.reduceQueryStreams(context.Background(), req, 1, []subTask[*querypb.QueryRequest]{
				{req: req, targetID: tc.targetID},
			}, nil)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.retryable, merr.IsRetryableErr(err))
		})
	}
}

type fixedChunkStream[T any] struct {
	chunks []T
	err    error
}

func (s *fixedChunkStream[T]) Recv() (T, error) {
	if len(s.chunks) > 0 {
		chunk := s.chunks[0]
		s.chunks = s.chunks[1:]
		return chunk, nil
	}
	var zero T
	if s.err != nil {
		return zero, s.err
	}
	return zero, io.EOF
}

func (s *fixedChunkStream[T]) Close() error { return nil }

func (s *fixedChunkStream[T]) Interrupt() (T, error) {
	var zero T
	return zero, merr.ErrServiceUnimplemented
}

type disconnectingWorkerServer struct {
	querypb.UnimplementedQueryNodeServer
	release <-chan struct{}
	err     error
}

func (s *disconnectingWorkerServer) SearchSegmentsStream(stream querypb.QueryNode_SearchSegmentsStreamServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&internalpb.SearchResults{
		Status:     merr.Success(),
		MetricType: "IP",
		NumQueries: 1,
		TopK:       10,
		ResultData: &schemapb.SearchResultData{
			NumQueries: 1,
			TopK:       10,
			Topks:      []int64{2},
			Scores:     []float32{1.5, 0.5},
			Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{20, 22}}}},
		},
	}); err != nil {
		return err
	}
	select {
	case <-s.release:
		return s.err
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

func (s *disconnectingWorkerServer) QueryReduceStream(stream querypb.QueryNode_QueryReduceStreamServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	ids := &schemapb.LongArray{Data: []int64{20, 22}}
	if err := stream.Send(&internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: ids}},
		FieldsData: []*schemapb.FieldData{{
			FieldId: 100,
			Type:    schemapb.DataType_Int64,
			Field:   &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: ids}}},
		}},
	}); err != nil {
		return err
	}
	select {
	case <-s.release:
		return s.err
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

type leaderStatusStreamServer struct {
	querypb.UnimplementedQueryNodeServer
	delegator ShardDelegator
}

func (s *leaderStatusStreamServer) SearchStream(stream querypb.QueryNode_SearchStreamServer) error {
	open, err := stream.Recv()
	if err != nil {
		return err
	}
	if err := s.delegator.SearchReduceStream(stream.Context(), open.GetRequest(), open.GetChunkBytes(), stream.Send); err != nil {
		return stream.Send(&internalpb.SearchResults{Status: merr.Status(err)})
	}
	return nil
}

func (s *leaderStatusStreamServer) QueryReduceStream(stream querypb.QueryNode_QueryReduceStreamServer) error {
	open, err := stream.Recv()
	if err != nil {
		return err
	}
	if err := s.delegator.QueryReduceStream(stream.Context(), open.GetRequest(), open.GetChunkBytes(), stream.Send); err != nil {
		return stream.Send(&internalpb.RetrieveResults{Status: merr.Status(err)})
	}
	return nil
}

// Two-hop regression test: disconnect a remote Historical worker after the
// leader has emitted Chunk 1 across Hop 1. The delegator must probe the dead
// worker offline and preserve retryable ErrServiceUnavailable across Status.
func (s *DelegatorSuite) TestOrderedReduceStreamMidStreamWorkerDisconnect() {
	s.delegator.Start()
	prevNodeID := paramtable.GetNodeID()
	paramtable.SetNodeID(1)
	defer paramtable.SetNodeID(prevNodeID)
	sd := s.delegator.(*shardDelegator)
	origMgr := sd.workerManager
	defer func() { sd.workerManager = origMgr }()

	s.initSegments()
	for i, op := range []string{"search", "query"} {
		s.Run(op, func() {
			t := s.T()
			if i > 0 {
				s.delegator.SyncDistribution(context.Background(),
					SegmentEntry{NodeID: 2, SegmentID: 1002, PartitionID: 500, Version: 2002},
					SegmentEntry{NodeID: 2, SegmentID: 1003, PartitionID: 501, Version: 2002},
				)
			}
			require.True(t, sd.distribution.Serviceable())

			releaseWorkerFail := make(chan struct{})
			workerListener := bufconn.Listen(1 << 16)
			workerServer := grpc.NewServer()
			querypb.RegisterQueryNodeServer(workerServer, &disconnectingWorkerServer{
				release: releaseWorkerFail,
				err:     status.Error(codes.Unavailable, "worker 2 disconnected mid-stream"),
			})
			go workerServer.Serve(workerListener)
			defer workerServer.Stop()

			workerConn, err := grpc.NewClient("passthrough:///worker",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return workerListener.DialContext(ctx) }))
			require.NoError(t, err)
			defer workerConn.Close()
			workerClient := querypb.NewQueryNodeClient(workerConn)

			localWorker := cluster.NewMockWorker(t)
			localWorker.EXPECT().IsHealthy().Return(true).Maybe()
			localWorker.EXPECT().Stop().Maybe()
			remoteWorker := cluster.NewMockWorker(t)
			remoteWorker.EXPECT().IsHealthy().Return(true).Maybe()
			var remoteStopped atomic.Bool
			remoteWorker.EXPECT().Stop().Run(func() { remoteStopped.Store(true) }).Once()

			if op == "search" {
				localWorker.EXPECT().SearchSegmentsStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(
					func(_ context.Context, req *querypb.SearchRequest, _ int32) (searchreducestream.ReduceStream, error) {
						if req.GetScope() == querypb.DataScope_Streaming {
							return &fixedChunkStream[*internalpb.SearchResults]{chunks: []*internalpb.SearchResults{{
								Status: merr.Success(), MetricType: "IP", NumQueries: 1, TopK: 10,
								ResultData: &schemapb.SearchResultData{NumQueries: 1, TopK: 10, Topks: []int64{0}},
							}}}, nil
						}
						return &fixedChunkStream[*internalpb.SearchResults]{chunks: []*internalpb.SearchResults{{
							Status: merr.Success(), MetricType: "IP", NumQueries: 1, TopK: 10,
							ResultData: &schemapb.SearchResultData{
								NumQueries: 1, TopK: 10, Topks: []int64{2}, Scores: []float32{2.0, 0.2},
								Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 12}}}},
							},
						}}}, nil
					})
				remoteWorker.EXPECT().SearchSegmentsStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(
					func(ctx context.Context, req *querypb.SearchRequest, chunkBytes int32) (searchreducestream.ReduceStream, error) {
						return searchreducestream.OpenWorkerSearchStream(ctx, workerClient, req, chunkBytes)
					}).Once()
			} else {
				localWorker.EXPECT().QuerySegmentsReduceStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(
					func(_ context.Context, req *querypb.QueryRequest, _ int32) (queryutil.ReduceStream, error) {
						if req.GetScope() == querypb.DataScope_Streaming {
							return &fixedChunkStream[*internalpb.RetrieveResults]{chunks: []*internalpb.RetrieveResults{{Status: merr.Success()}}}, nil
						}
						ids := &schemapb.LongArray{Data: []int64{10, 12}}
						return &fixedChunkStream[*internalpb.RetrieveResults]{chunks: []*internalpb.RetrieveResults{{
							Status: merr.Success(),
							Ids:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: ids}},
							FieldsData: []*schemapb.FieldData{{
								FieldId: 100, Type: schemapb.DataType_Int64,
								Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: ids}}},
							}},
						}}}, nil
					})
				remoteWorker.EXPECT().QuerySegmentsReduceStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(
					func(ctx context.Context, req *querypb.QueryRequest, chunkBytes int32) (queryutil.ReduceStream, error) {
						first, stream, err := queryutil.OpenQueryReduceStream(ctx, workerClient, req, chunkBytes, true)
						return stream, merr.CheckRPCCall(first, err)
					}).Once()
			}

			probeCtx, cancelProbe := context.WithCancel(t.Context())
			defer cancelProbe()
			var probedNode atomic.Int64
			sd.workerManager = cluster.NewWorkerManager(
				func(_ context.Context, nodeID int64) (cluster.Worker, error) {
					if nodeID == 1 {
						return localWorker, nil
					}
					return remoteWorker, nil
				},
				cluster.WithLocalNodeID(1),
				cluster.WithSessionChecker(probeCtx, func(_ context.Context, nodeID int64) (bool, error) {
					probedNode.Store(nodeID)
					return false, nil
				}, time.Millisecond, time.Second),
			)

			leaderListener := bufconn.Listen(1 << 16)
			leaderServer := grpc.NewServer()
			querypb.RegisterQueryNodeServer(leaderServer, &leaderStatusStreamServer{delegator: sd})
			go leaderServer.Serve(leaderListener)
			defer leaderServer.Stop()

			leaderConn, err := grpc.NewClient("passthrough:///leader",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return leaderListener.DialContext(ctx) }))
			require.NoError(t, err)
			defer leaderConn.Close()
			leaderClient := querypb.NewQueryNodeClient(leaderConn)

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			channels := []string{s.vchannelName}

			var wireErr error
			if op == "search" {
				rpc, err := leaderClient.SearchStream(ctx)
				require.NoError(t, err)
				require.NoError(t, rpc.Send(&querypb.SearchStreamRequest{
					Request: &querypb.SearchRequest{
						Req:         &internalpb.SearchRequest{Base: commonpbutil.NewMsgBase(), FieldId: 101, Nq: 1, Topk: 10, MetricType: "IP"},
						DmlChannels: channels,
					},
					ChunkBytes: 1,
				}))
				require.NoError(t, rpc.CloseSend())
				first, err := rpc.Recv()
				require.NoError(t, err)
				require.True(t, merr.Ok(first.GetStatus()))
				require.Equal(t, []int64{10}, first.GetResultData().GetIds().GetIntId().GetData())

				// Leader has emitted Chunk 1 across Hop 1; now disconnect Worker 2.
				close(releaseWorkerFail)
				for {
					frame, recvErr := rpc.Recv()
					require.NoError(t, recvErr)
					if !merr.Ok(frame.GetStatus()) {
						wireErr = merr.Error(frame.GetStatus())
						break
					}
				}
			} else {
				first, stream, err := queryutil.OpenQueryReduceStream(ctx, leaderClient, &querypb.QueryRequest{
					Req:         &internalpb.RetrieveRequest{Base: commonpbutil.NewMsgBase(), Limit: 10},
					DmlChannels: channels,
				}, 1, false)
				require.NoError(t, err)
				defer stream.Close()
				require.True(t, merr.Ok(first.GetStatus()))
				require.Equal(t, []int64{10}, first.GetIds().GetIntId().GetData())

				// Leader has emitted Chunk 1 across Hop 1; now disconnect Worker 2.
				close(releaseWorkerFail)
				for {
					frame, recvErr := stream.Recv()
					require.NoError(t, recvErr)
					if !merr.Ok(frame.GetStatus()) {
						wireErr = merr.Error(frame.GetStatus())
						break
					}
				}
			}

			require.ErrorIs(t, wireErr, merr.ErrServiceUnavailable)
			require.True(t, merr.IsRetryableErr(wireErr))
			require.Eventually(t, func() bool {
				return probedNode.Load() == 2 && remoteStopped.Load() && !sd.distribution.Serviceable()
			}, 2*time.Second, 5*time.Millisecond)
			sd.distribution.mut.RLock()
			require.True(t, sd.distribution.sealedSegments[1002].Offline)
			require.True(t, sd.distribution.sealedSegments[1003].Offline)
			require.False(t, sd.distribution.sealedSegments[1000].Offline)
			sd.distribution.mut.RUnlock()
		})
	}
}

func TestDelegatorHandleWorkerStreamErrorClassification(t *testing.T) {
	paramtable.Init()
	prevNodeID := paramtable.GetNodeID()
	paramtable.SetNodeID(75)
	defer paramtable.SetNodeID(prevNodeID)

	probeCtx, cancelProbe := context.WithCancel(t.Context())
	defer cancelProbe()
	var probeCount atomic.Int32
	mgr := cluster.NewWorkerManager(
		func(_ context.Context, _ int64) (cluster.Worker, error) { return nil, nil },
		cluster.WithLocalNodeID(75),
		cluster.WithSessionChecker(probeCtx, func(_ context.Context, _ int64) (bool, error) {
			probeCount.Add(1)
			return false, nil
		}, time.Millisecond, time.Second),
	)
	dist := NewDistribution("ch-err-class", NewChannelQueryView(nil, map[int64]int64{1: 100}, []int64{10}, 100))
	dist.AddDistributions(SegmentEntry{SegmentID: 1, PartitionID: 10, NodeID: 84, Version: 1})
	sd := &shardDelegator{vchannelName: "ch-err-class", distribution: dist, workerManager: mgr}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// Caller cancellation, InputError, and overload must not probe or become
	// retryable ServiceUnavailable across the leader Status boundary.
	cancelErr := sd.handleWorkerStreamError(canceledCtx, querypb.DataScope_Historical, 84, context.Canceled)
	require.False(t, merr.IsRetryableErr(merr.Error(merr.Status(cancelErr))))

	inputErr := sd.handleWorkerStreamError(context.Background(), querypb.DataScope_Historical, 84, merr.WrapErrParameterInvalidMsg("bad expr"))
	wireInput := merr.Error(merr.Status(inputErr))
	require.False(t, merr.IsRetryableErr(wireInput))
	require.Equal(t, merr.InputError, merr.GetErrorType(wireInput))

	overloadErr := sd.handleWorkerStreamError(context.Background(), querypb.DataScope_Historical, 84, merr.WrapErrTooManyRequests(200))
	require.ErrorIs(t, merr.Error(merr.Status(overloadErr)), merr.ErrServiceTooManyRequests)

	// Closing a workerReduceStream locally must suppress error probing when an
	// unblocked sibling Recv fails during teardown.
	closedStream := wrapWorkerReduceStream(sd, context.Background(), querypb.DataScope_Historical, 84,
		&fixedChunkStream[*internalpb.SearchResults]{err: status.Error(codes.Unavailable, "closed locally")})
	require.NoError(t, closedStream.Close())
	_, err := closedStream.Recv()
	require.Error(t, err)
	require.Equal(t, int32(0), probeCount.Load())

	// An active mid-stream transport disconnect probes offline and round-trips
	// as retriable ServiceUnavailable through merr.Status -> merr.Error.
	liveStream := wrapWorkerReduceStream(sd, context.Background(), querypb.DataScope_Historical, 84,
		&fixedChunkStream[*internalpb.SearchResults]{err: status.Error(codes.Unavailable, "connection reset by peer")})
	_, err = liveStream.Recv()
	wireUnavailable := merr.Error(merr.Status(merr.Wrapf(err, "child stream 0 Recv failed")))
	require.ErrorIs(t, wireUnavailable, merr.ErrServiceUnavailable)
	require.True(t, merr.IsRetryableErr(wireUnavailable))
	require.Eventually(t, func() bool {
		dist.mut.RLock()
		offline := dist.sealedSegments[1].Offline
		dist.mut.RUnlock()
		return probeCount.Load() == 1 && offline
	}, 2*time.Second, 5*time.Millisecond)
}

func TestSendRemainingSearchResultsPreservesGroupBy(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	req := &querypb.SearchRequest{
		Req: &internalpb.SearchRequest{
			Nq:             1,
			Topk:           2,
			MetricType:     "IP",
			GroupByFieldId: 101,
			GroupSize:      2,
		},
	}
	makeGrouped := func(ids []int64, scores []float32, groups []int64) *internalpb.SearchResults {
		b, err := typeutil.NewFieldDataBuilder(schemapb.DataType_Int64, false, len(groups))
		require.NoError(t, err)
		for _, g := range groups {
			b.Add(g)
		}
		return &internalpb.SearchResults{
			Status:     merr.Success(),
			MetricType: "IP",
			NumQueries: 1,
			TopK:       2,
			ResultData: &schemapb.SearchResultData{
				NumQueries:        1,
				TopK:              2,
				Topks:             []int64{int64(len(ids))},
				Scores:            scores,
				Ids:               &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
				GroupByFieldValue: b.Build(),
			},
		}
	}
	results := []*internalpb.SearchResults{
		makeGrouped([]int64{1, 3}, []float32{1.0, 0.5}, []int64{7, 7}),
		makeGrouped([]int64{2, 4}, []float32{0.9, 0.4}, []int64{8, 7}),
	}
	wantInfo := reduce.NewReduceSearchResultInfo(1, 2).
		WithMetricType("IP").
		WithGroupSize(2).
		WithGroupByFieldIdsFromProto(101, nil)
	want, err := segments.ReduceSearchOnQueryNode(ctx, []*internalpb.SearchResults{
		proto.CloneOf(results[0]), proto.CloneOf(results[1]),
	}, wantInfo)
	require.NoError(t, err)
	wantDecoded, err := segments.DecodeSearchResults(ctx, []*internalpb.SearchResults{want})
	require.NoError(t, err)
	require.Len(t, wantDecoded, 1)

	var merged *internalpb.SearchResults
	err = sendRemainingSearchResults(ctx, req, 1, results, nil, func(chunk *internalpb.SearchResults) error {
		if merged == nil {
			merged = chunk
		} else {
			merged.ResultData = searchreducestream.AppendSearchData(merged.GetResultData(), chunk.GetResultData())
		}
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, merged)
	require.True(t, proto.Equal(wantDecoded[0], merged.GetResultData()), "want %v; got %v", wantDecoded[0], merged.GetResultData())
	require.True(t, merged.GetResultData().GetGroupByFieldValue() != nil || len(merged.GetResultData().GetGroupByFieldValues()) > 0)
}

func (s *DelegatorSuite) TestSearchReduceStreamIgnoresPartialRatioRefresh() {
	s.delegator.Start()
	prevNodeID := paramtable.GetNodeID()
	paramtable.SetNodeID(1)
	defer paramtable.SetNodeID(prevNodeID)
	s.initSegments()
	sd := s.delegator.(*shardDelegator)

	// Simulate proxy.partialResultRequiredDataRatio refreshing < 1 after leader
	// stream entry already committed to streaming mode.
	key := paramtable.Get().QueryNodeCfg.PartialResultRequiredDataRatio.Key
	require.NoError(s.T(), paramtable.Get().Save(key, "0.5"))
	defer paramtable.Get().Reset(key)

	s.Run("grouped_search_stays_streaming", func() {
		t := s.T()
		s.workerManager.ExpectedCalls = nil
		w := cluster.NewMockWorker(t)
		s.workerManager.EXPECT().GetWorker(mock.Anything, mock.Anything).Return(w, nil)
		var nextID atomic.Int64
		w.EXPECT().SearchSegmentsStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(
			func(_ context.Context, _ *querypb.SearchRequest, _ int32) (searchreducestream.ReduceStream, error) {
				id := nextID.Add(1)
				ids := &schemapb.LongArray{Data: []int64{id}}
				return &fixedChunkStream[*internalpb.SearchResults]{chunks: []*internalpb.SearchResults{{
					Status:     merr.Success(),
					MetricType: "IP",
					NumQueries: 1,
					TopK:       2,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1,
						TopK:       2,
						Topks:      []int64{1},
						Scores:     []float32{float32(10 - id)},
						Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: ids}},
						GroupByFieldValue: &schemapb.FieldData{
							Type:  schemapb.DataType_Int64,
							Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: ids}}},
						},
					},
				}}}, nil
			})

		req := &querypb.SearchRequest{
			Req: &internalpb.SearchRequest{
				Base:           commonpbutil.NewMsgBase(),
				FieldId:        101,
				Nq:             1,
				Topk:           2,
				MetricType:     "IP",
				GroupByFieldId: 100,
				GroupSize:      1,
			},
			DmlChannels: []string{s.vchannelName},
		}
		var chunks []*internalpb.SearchResults
		err := sd.SearchReduceStream(t.Context(), req, 1, func(chunk *internalpb.SearchResults) error {
			chunks = append(chunks, chunk)
			return nil
		})
		require.NoError(t, err)
		require.NotEmpty(t, chunks)
		for _, chunk := range chunks {
			require.Len(t, chunk.GetResultData().GetGroupByFieldValues(), 1)
		}
	})

	s.Run("hybrid_cancels_siblings_before_unpin", func() {
		t := s.T()
		s.workerManager.ExpectedCalls = nil
		snap := sd.distribution.current.Load()
		refs := snap.inUse.Load()

		w := cluster.NewMockWorker(t)
		s.workerManager.EXPECT().GetWorker(mock.Anything, mock.Anything).Return(w, nil)

		slowStarted := make(chan struct{})
		var startClosed atomic.Bool
		var slowDone atomic.Int32
		var unpinnedEarly atomic.Bool
		w.EXPECT().SearchSegmentsStream(mock.Anything, mock.Anything, int32(1)).RunAndReturn(
			func(ctx context.Context, req *querypb.SearchRequest, _ int32) (searchreducestream.ReduceStream, error) {
				if req.GetReq().GetDsl() == "slow" {
					if startClosed.CompareAndSwap(false, true) {
						close(slowStarted)
					}
					<-ctx.Done()
					if snap.inUse.Load() <= refs {
						unpinnedEarly.Store(true)
					}
					slowDone.Add(1)
					return nil, ctx.Err()
				}
				select {
				case <-slowStarted:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return nil, merr.ErrCollectionNotLoaded
			})

		req := &querypb.SearchRequest{
			Req: &internalpb.SearchRequest{
				Base:       commonpbutil.NewMsgBase(),
				IsAdvanced: true,
				Nq:         1,
				SubReqs: []*internalpb.SubSearchRequest{
					{FieldId: 101, Nq: 1, Topk: 2, MetricType: "IP", Dsl: "fail"},
					{FieldId: 101, Nq: 1, Topk: 2, MetricType: "IP", Dsl: "slow"},
				},
			},
			DmlChannels: []string{s.vchannelName},
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		err := sd.SearchReduceStream(ctx, req, 1, func(*internalpb.SearchResults) error { return nil })
		require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
		require.Greater(t, slowDone.Load(), int32(0))
		require.False(t, unpinnedEarly.Load())
		require.Equal(t, refs, snap.inUse.Load())
	})
}
