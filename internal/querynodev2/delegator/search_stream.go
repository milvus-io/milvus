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
	"math"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// SearchReduceStream sends ordinary ANN Chunks inside the normal shard read.
func (sd *shardDelegator) SearchReduceStream(ctx context.Context, req *querypb.SearchRequest, chunkBytes int32, send func(*internalpb.SearchResults) error) error {
	if chunkBytes <= 0 || send == nil {
		return merr.WrapErrServiceInternalMsg("Search stream requires a positive Chunk size and send callback")
	}
	results, err := sd.searchWithSnapshot(ctx, req, chunkBytes, send)
	return sendRemainingSearchResults(ctx, req, chunkBytes, results, err, send)
}

func sendRemainingSearchResults(ctx context.Context, req *querypb.SearchRequest, chunkBytes int32, results []*internalpb.SearchResults, err error, send func(*internalpb.SearchResults) error) error {
	if err != nil || results == nil {
		return err
	}
	// An empty BM25 corpus can skip dispatch entirely. Preserve Batch's
	// successful empty response rather than returning EOF without metadata.
	info := reduce.NewReduceSearchResultInfo(req.GetReq().GetNq(), req.GetReq().GetTopk()).
		WithMetricType(req.GetReq().GetMetricType()).
		WithGroupSize(req.GetReq().GetGroupSize()).
		WithGroupByFieldIdsFromProto(req.GetReq().GetGroupByFieldId(), req.GetReq().GetGroupByFieldIds())
	result, err := segments.ReduceSearchOnQueryNode(ctx, results, info)
	if err != nil {
		return err
	}
	return searchreducestream.SplitSearchResult(result, req.GetReq().GetNq(), req.GetReq().GetTopk(), int(chunkBytes), send)
}

// streamHybridSubSearch runs under the caller's vchannel pin. Each invocation
// owns its worker streams, not the shared leader RPC. Physical RPC EOF closes
// all sub-searches once every sub-search and the trailing summary finish.
func (sd *shardDelegator) streamHybridSubSearch(ctx context.Context, index int, req *querypb.SearchRequest, sealed []SnapshotItem, growing []SegmentEntry, rowCounts map[int64]int64, chunkBytes int32, send func(*internalpb.SearchResults) error) (*internalpb.SearchResults, error) {
	var summary *internalpb.SearchResults
	write := func(chunk *internalpb.SearchResults) error {
		if err := merr.Error(chunk.GetStatus()); err != nil {
			return err
		}
		if summary == nil {
			// The first Chunk carries worker metadata. Do not retain its hits
			// until the slower sub-searches finish.
			summary = &internalpb.SearchResults{
				NumQueries: req.GetReq().GetNq(), CostAggregation: chunk.GetCostAggregation(),
				ChannelsMvcc: chunk.GetChannelsMvcc(), IsTopkReduce: chunk.GetIsTopkReduce(),
				ScannedRemoteBytes: chunk.GetScannedRemoteBytes(), ScannedTotalBytes: chunk.GetScannedTotalBytes(),
			}
		}
		return send(&internalpb.SearchResults{Status: merr.Success(), IsAdvanced: true, SubResults: []*internalpb.SubSearchResults{{
			ReqIndex: int64(index), NumQueries: req.GetReq().GetNq(), TopK: req.GetReq().GetTopk(),
			MetricType: chunk.GetMetricType(), ResultData: chunk.GetResultData(), SlicedBlob: chunk.GetSlicedBlob(),
		}}})
	}
	results, err := sd.search(ctx, req, sealed, growing, rowCounts, chunkBytes, write)
	if err = sendRemainingSearchResults(ctx, req, chunkBytes, results, err, write); err != nil {
		return nil, err
	}
	return summary, nil
}

func (sd *shardDelegator) reduceSearchStreams(ctx context.Context, req *querypb.SearchRequest, streamChunkBytes int32, tasks []subTask[*querypb.SearchRequest], send func(*internalpb.SearchResults) error) (_ []*internalpb.SearchResults, err error) {
	pk, err := typeutil.GetPrimaryFieldSchema(sd.collection.Schema())
	if err != nil {
		return nil, err
	}
	// The open group and the reducer share this lifetime. A successful Wait
	// must not cancel the worker RPCs that the reducer is about to read.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	streams := make([]searchreducestream.ReduceStream, len(tasks))
	var setup errgroup.Group
	for i, task := range tasks {
		setup.Go(func() error {
			if task.targetID == -1 || task.worker == nil {
				segIDs := task.req.GetSegmentIDs()
				var err error
				if task.targetID == -1 {
					// Loading or target sync can make these segments readable again.
					err = merr.WrapErrServiceUnavailableMsg("segments not ready for query: %v", segIDs[:min(len(segIDs), 10)])
				} else {
					err = merr.WrapErrServiceInternalMsg("segments not loaded in any worker: %v", segIDs[:min(len(segIDs), 10)])
				}
				cancel(err)
				return err
			}
			scope, targetID := task.req.GetScope(), task.req.GetReq().GetBase().GetTargetID()
			stream, err := task.worker.SearchSegmentsStream(workerReadContext(ctx), task.req, streamChunkBytes)
			if err != nil {
				err = sd.handleWorkerStreamError(ctx, scope, targetID, err)
				cancel(err)
				return err
			}
			streams[i] = wrapWorkerReduceStream(sd, ctx, scope, targetID, stream)
			return nil
		})
	}
	if err := setup.Wait(); err != nil {
		for _, stream := range streams {
			if stream != nil {
				_ = stream.Close()
			}
		}
		return nil, context.Cause(ctx)
	}

	if send == nil && (req.GetReq().GetGroupByFieldId() > 0 || len(req.GetReq().GetGroupByFieldIds()) > 0) {
		// A legacy Proxy did not opt in to per-sub-search Chunks.
		return searchreducestream.DrainSearchStreams(ctx, streams)
	}
	// Buffered callers (including Hybrid sub-searches) still consume a single result.
	chunkBytes := int(streamChunkBytes)
	if send == nil {
		chunkBytes = math.MaxInt
	}
	reducer := searchreducestream.NewShardReduceStream(req.GetReq(), streams, pk.GetDataType(), paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64(), chunkBytes)
	defer func() {
		if closeErr := reducer.Close(); closeErr != nil {
			if err == nil {
				err = closeErr
			} else {
				mlog.Warn(ctx, "failed to close worker streams", mlog.Err(closeErr))
			}
		}
	}()
	for {
		chunk, err := reducer.Recv()
		if err == io.EOF {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}

		if send == nil {
			return []*internalpb.SearchResults{chunk}, nil
		}
		if err := send(chunk); err != nil {
			return nil, err
		}
	}
}

// workerReduceStream wraps a delegator-to-worker ReduceStream to retain worker
// identity for mid-stream health probing and cross-hop error classification.
type workerReduceStream[T any] struct {
	reduce.ReduceStream[T]
	sd       *shardDelegator
	ctx      context.Context
	scope    querypb.DataScope
	targetID int64
	closed   atomic.Bool
}

func wrapWorkerReduceStream[T any](sd *shardDelegator, ctx context.Context, scope querypb.DataScope, targetID int64, stream reduce.ReduceStream[T]) reduce.ReduceStream[T] {
	return &workerReduceStream[T]{
		ReduceStream: stream,
		sd:           sd,
		ctx:          ctx,
		scope:        scope,
		targetID:     targetID,
	}
}

func (s *workerReduceStream[T]) TryRecv() (T, bool, error) {
	type tryRecv interface {
		TryRecv() (T, bool, error)
	}
	ready, ok := s.ReduceStream.(tryRecv)
	if !ok {
		var zero T
		return zero, false, nil
	}
	chunk, got, err := ready.TryRecv()
	if got && err != nil && !s.closed.Load() {
		err = s.sd.handleWorkerStreamError(s.ctx, s.scope, s.targetID, err)
	}
	return chunk, got, err
}

func (s *workerReduceStream[T]) Recv() (T, error) {
	chunk, err := s.ReduceStream.Recv()
	if err != nil && !s.closed.Load() {
		err = s.sd.handleWorkerStreamError(s.ctx, s.scope, s.targetID, err)
	}
	return chunk, err
}

func (s *workerReduceStream[T]) Close() error {
	s.closed.Store(true)
	return s.ReduceStream.Close()
}

// handleWorkerStreamError updates delegator worker health on transport or
// ServerID mismatch failures and classifies raw transport errors as retriable
// ErrServiceUnavailable so retryability survives the leader Status boundary.
func (sd *shardDelegator) handleWorkerStreamError(ctx context.Context, scope querypb.DataScope, targetID int64, err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	sd.handleWorkerReadError(ctx, scope, targetID, err)
	if ctx.Err() != nil || merr.IsMilvusError(err) {
		return err
	}
	if grpcclient.IsServerIDMismatchErr(err) || shouldProbeWorkerOffline(ctx, err) {
		return merr.WrapErrServiceUnavailableErr(err, "worker %d stream failed", targetID)
	}
	return err
}
