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

package viewquery

import (
	"context"
	"io"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

type searchSegmentIteratorOpener interface {
	OpenSearchSegmentIterator(ctx context.Context, req *segcore.SearchRequest, fullTopK int64, batchSize int64, scaleFactor float64) (*segcore.SearchSegmentIterator, func(), error)
}

type searchSegmentIteratorStream struct {
	*reduce.SegmentIterator[*internalpb.SearchResults]
	minQueryIdx *atomic.Int64
}

func (s *searchSegmentIteratorStream) SkipToQuery(queryIndex int64) {
	for {
		cur := s.minQueryIdx.Load()
		if queryIndex <= cur {
			return
		}
		if s.minQueryIdx.CompareAndSwap(cur, queryIndex) {
			return
		}
	}
}

type observedSearchReduceStream struct {
	searchreducestream.ReduceStream
	emittedChunks atomic.Int64
	logOnce       sync.Once
	onClose       func(emittedChunks int64)
}

func (s *observedSearchReduceStream) Recv() (*internalpb.SearchResults, error) {
	chunk, err := s.ReduceStream.Recv()
	if err == nil {
		s.emittedChunks.Add(1)
	}
	return chunk, err
}

func (s *observedSearchReduceStream) Close() error {
	err := s.ReduceStream.Close()
	s.logOnce.Do(func() {
		if s.onClose != nil {
			s.onClose(s.emittedChunks.Load())
		}
	})
	return err
}

func parseEligiblePlainANNSegmentIteratorPlanTopK(task qnview.QNSearchSegmentTask) (int64, bool) {
	if task.Options.GetFilterOnly() {
		return 0, false
	}
	req := task.Request
	if req == nil || req.GetIsAdvanced() || len(req.GetSubReqs()) > 0 {
		return 0, false
	}
	if req.GetNq() <= 0 || req.GetTopk() <= 0 || req.GetOffset() > 0 || len(req.GetPlaceholderGroup()) == 0 {
		return 0, false
	}
	if req.GetGroupByFieldId() > 0 || len(req.GetGroupByFieldIds()) > 0 {
		return 0, false
	}
	if req.GetIsIterator() || req.GetIsRecallEvaluation() {
		return 0, false
	}
	if len(req.GetSerializedExprPlan()) == 0 {
		return 0, false
	}
	var planNode planpb.PlanNode
	if err := proto.Unmarshal(req.GetSerializedExprPlan(), &planNode); err != nil {
		return 0, false
	}
	if len(planNode.GetScorers()) > 0 || len(planNode.GetQuerynodeFunctionChains()) > 0 {
		return 0, false
	}
	return planNode.GetVectorAnns().GetQueryInfo().GetTopk(), true
}

func isEligiblePlainANNSegmentIteratorRequest(task qnview.QNSearchSegmentTask) bool {
	_, ok := parseEligiblePlainANNSegmentIteratorPlanTopK(task)
	return ok
}

func resolveSegmentIteratorBatchSize(fullTopK int64, planTopK int64, cfgBatchSize int64) int64 {
	if cfgBatchSize < 0 || fullTopK <= 0 {
		return 0
	}
	var batchSize int64
	if planTopK > 0 && planTopK < fullTopK {
		batchSize = planTopK
	} else {
		batchSize = cfgBatchSize
	}
	if batchSize <= 0 {
		return 0
	}
	if batchSize > fullTopK {
		batchSize = fullTopK
	}
	return batchSize
}

// OpenSearchStream opens one native SearchSegmentIterator per selected sealed
// segment and merges them lazily with OrderedReduceStream (deduplicating PKs
// across segments within this shard node). Returns ok=false, err=nil when the
// feature is disabled or the request/segment is ineligible, leaving handle
// release to the caller's fallback path.
func (e *DirectSegmentTaskExecutor) OpenSearchStream(
	ctx context.Context,
	tasks []qnview.QNSearchSegmentTask,
	chunkBytes int,
) (searchreducestream.ReduceStream, bool, error) {
	cfgBatchSize := paramtable.Get().QueryNodeCfg.SearchSegmentIteratorBatchSize.GetAsInt64()
	if cfgBatchSize < 0 || chunkBytes <= 0 || len(tasks) == 0 {
		return nil, false, nil
	}
	planTopK, ok := parseEligiblePlainANNSegmentIteratorPlanTopK(tasks[0])
	if !ok {
		return nil, false, nil
	}
	fullTopK := tasks[0].Request.GetTopk()
	batchSize := resolveSegmentIteratorBatchSize(fullTopK, planTopK, cfgBatchSize)
	if batchSize <= 0 {
		return nil, false, nil
	}
	scaleFactor := paramtable.Get().QueryNodeCfg.SearchSegmentIteratorScaleFactor.GetAsFloat()

	collection, selected, handles, err := searchExecutionScope(tasks)
	if err != nil {
		return nil, false, err
	}
	if collection == nil {
		return nil, false, nil
	}
	openers := make([]searchSegmentIteratorOpener, len(selected))
	for i, seg := range selected {
		opener, ok := seg.(searchSegmentIteratorOpener)
		if !ok {
			return nil, false, nil
		}
		openers[i] = opener
	}

	req := tasks[0].Request
	qnReq := buildQNSearchRequest(req, handles)
	qnReq.EnableExprCache = tasks[0].Options.GetEnableExprCache()
	searchReq, err := collection.NewSearchRequest(qnReq, req.GetPlaceholderGroup())
	if err != nil {
		return nil, false, err
	}
	// Native Open clones query vector and output plan metadata, so searchReq is
	// released before the first Recv() pull.
	defer searchReq.Delete()

	metricType := searchReq.Plan().GetMetricType()
	if searchReq.Plan().GetTopK() <= 0 {
		return nil, false, nil
	}

	type openedLeaf struct {
		iter  *segcore.SearchSegmentIterator
		unpin func()
	}
	opened := make([]openedLeaf, len(selected))
	closeOpened := func() {
		for _, leaf := range opened {
			if leaf.iter != nil {
				_ = leaf.iter.Close()
			}
			if leaf.unpin != nil {
				leaf.unpin()
			}
		}
	}

	openOne := func(openCtx context.Context, idx int) error {
		it, unpin, openErr := openers[idx].OpenSearchSegmentIterator(openCtx, searchReq, fullTopK, batchSize, scaleFactor)
		if openErr != nil {
			return openErr
		}
		opened[idx] = openedLeaf{iter: it, unpin: unpin}
		return nil
	}

	if len(selected) == 1 {
		err = openOne(ctx, 0)
	} else {
		group, groupCtx := errgroup.WithContext(ctx)
		for i := range selected {
			idx := i
			group.Go(func() error {
				return openOne(groupCtx, idx)
			})
		}
		err = group.Wait()
	}
	if err != nil {
		closeOpened()
		if errors.Is(err, merr.ErrSegcoreUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}

	tr := timerecord.NewTimeRecorder("plainANNSearchStream")
	children := make([]searchreducestream.ReduceStream, len(selected))
	var pullCalls, pulledCandidates, eofSegments atomic.Int64
	reqID := req.GetBase().GetMsgID()
	collID := req.GetCollectionID()
	nq := req.GetNq()
	serverID := e.serverID
	for i := range selected {
		segIdx := i
		leaf := opened[i]
		seg := selected[i]
		handle := handles[i]
		segID := handle.ID()
		vchannel := handle.Segment().VChannel()
		relatedDataSize := segments.GetSegmentRelatedDataSize(seg)
		minQueryIdx := &atomic.Int64{}

		children[i] = &searchSegmentIteratorStream{
			SegmentIterator: reduce.NewSegmentIterator(
				ctx,
				func(pullCtx context.Context) (*internalpb.SearchResults, error) {
					pullCalls.Add(1)
					chunk, nextErr := leaf.iter.Next(pullCtx, minQueryIdx.Load())
					if nextErr != nil {
						if errors.Is(nextErr, io.EOF) {
							eofSegments.Add(1)
							return nil, io.EOF
						}
						return nil, nextErr
					}
					pulledCandidates.Add(chunk.PulledCount)
					res := &internalpb.SearchResults{
						Status:             merr.Success(),
						Base:               &commonpb.MsgBase{SourceID: serverID},
						ReqID:              reqID,
						MetricType:         metricType,
						NumQueries:         nq,
						TopK:               fullTopK,
						ResultData:         chunk.ResultData,
						ScannedRemoteBytes: chunk.ScannedRemoteBytes,
						ScannedTotalBytes:  chunk.ScannedTotalBytes,
						FeatureBits:        segments.ColdReadFeatureBit(chunk.ScannedRemoteBytes),
					}
					if chunk.IsFirstChunk {
						res.SealedSegmentIDsSearched = []int64{segID}
						if segIdx == 0 && vchannel != "" {
							res.ChannelIDsSearched = []string{vchannel}
						}
						res.CostAggregation = &internalpb.CostAggregation{
							TotalRelatedDataSize: relatedDataSize,
						}
					}
					return res, nil
				},
				func() error {
					closeErr := leaf.iter.Close()
					if leaf.unpin != nil {
						leaf.unpin()
					}
					return closeErr
				},
				handle.Release,
			),
			minQueryIdx: minQueryIdx,
		}
	}

	reduceReq := &internalpb.SearchRequest{
		Nq:         nq,
		Topk:       fullTopK,
		MetricType: metricType,
	}
	stream, err := searchreducestream.NewShardReduceStream(reduceReq, children, chunkBytes)
	if err != nil {
		closeOpened()
		return nil, false, err
	}
	if ord, ok := stream.(*searchreducestream.OrderedReduceStream); ok && reduce.SearchStreamPullGateEnabled(ctx) {
		ord.WithChunkMaxHits(int(batchSize))
	}
	return &observedSearchReduceStream{
		ReduceStream: stream,
		onClose: func(emittedChunks int64) {
			mlog.Debug(ctx, "plain ANN segment iterator stream done",
				mlog.Int64("collectionID", collID),
				mlog.Int64("msgID", reqID),
				mlog.Int("segments", len(selected)),
				mlog.Int64("nq", nq),
				mlog.Int64("fullTopK", fullTopK),
				mlog.Int64("batchSize", batchSize),
				mlog.Float64("scaleFactor", scaleFactor),
				mlog.Int64("pullCalls", pullCalls.Load()),
				mlog.Int64("pulledCandidates", pulledCandidates.Load()),
				mlog.Int64("eofSegments", eofSegments.Load()),
				mlog.Int64("emittedChunks", emittedChunks),
				mlog.Int64("elapsedMs", tr.ElapseSpan().Milliseconds()),
			)
		},
	}, true, nil
}
