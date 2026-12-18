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
	"github.com/tidwall/gjson"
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

type segmentIteratorPlanMeta struct {
	planTopK          int64
	isGroupBy         bool
	isRangeSearch     bool
	isIterativeFilter bool
	groupSize         int64
}

func parseEligibleSegmentIteratorRequest(task qnview.QNSearchSegmentTask) (segmentIteratorPlanMeta, bool) {
	if task.Options.GetFilterOnly() {
		return segmentIteratorPlanMeta{}, false
	}
	req := task.Request
	if req == nil || req.GetIsAdvanced() || len(req.GetSubReqs()) > 0 {
		return segmentIteratorPlanMeta{}, false
	}
	if req.GetNq() <= 0 || req.GetTopk() <= 0 || len(req.GetPlaceholderGroup()) == 0 {
		return segmentIteratorPlanMeta{}, false
	}
	if req.GetIsIterator() || req.GetIsRecallEvaluation() {
		return segmentIteratorPlanMeta{}, false
	}
	if len(req.GetSerializedExprPlan()) == 0 {
		return segmentIteratorPlanMeta{}, false
	}
	var planNode planpb.PlanNode
	if err := proto.Unmarshal(req.GetSerializedExprPlan(), &planNode); err != nil {
		return segmentIteratorPlanMeta{}, false
	}
	if len(planNode.GetScorers()) > 0 || len(planNode.GetQuerynodeFunctionChains()) > 0 {
		return segmentIteratorPlanMeta{}, false
	}
	vecAnns := planNode.GetVectorAnns()
	if vecAnns == nil || vecAnns.GetQueryInfo() == nil {
		return segmentIteratorPlanMeta{}, false
	}
	qi := vecAnns.GetQueryInfo()
	if qi.GetTopk() <= 0 || qi.GetSearchTopkRatio() != 0 || qi.GetRefineTopkRatio() != 0 || qi.GetSearchIteratorV2Info() != nil {
		return segmentIteratorPlanMeta{}, false
	}
	if vecAnns.GetPredicates() != nil && vecAnns.GetPredicates().GetElementFilterExpr() != nil {
		return segmentIteratorPlanMeta{}, false
	}
	reqGroupBy := req.GetGroupByFieldId() > 0 || len(req.GetGroupByFieldIds()) > 0
	planGroupBy := qi.GetGroupByFieldId() > 0 || len(qi.GetGroupByFieldIds()) > 0
	if reqGroupBy != planGroupBy {
		return segmentIteratorPlanMeta{}, false
	}
	isRangeSearch := gjson.Get(qi.GetSearchParams(), "radius").Exists()
	if reqGroupBy {
		if isRangeSearch {
			return segmentIteratorPlanMeta{}, false
		}
		groupSize := max(int64(1), req.GetGroupSize())
		if qi.GetGroupSize() > groupSize {
			groupSize = qi.GetGroupSize()
		}
		if qi.GetStrictGroupSize() && groupSize > 1 {
			return segmentIteratorPlanMeta{}, false
		}
		return segmentIteratorPlanMeta{
			planTopK:  qi.GetTopk(),
			isGroupBy: true,
			groupSize: groupSize,
		}, true
	}
	if req.GetOffset() > 0 {
		return segmentIteratorPlanMeta{}, false
	}
	isIterativeFilter := !isRangeSearch && vecAnns.GetPredicates() != nil &&
		(qi.GetHints() == "iterative_filter" ||
			(qi.GetHints() == "" && gjson.Get(qi.GetSearchParams(), "hints").String() == "iterative_filter"))
	return segmentIteratorPlanMeta{
		planTopK:          qi.GetTopk(),
		isGroupBy:         false,
		isRangeSearch:     isRangeSearch,
		isIterativeFilter: isIterativeFilter,
		groupSize:         1,
	}, true
}

func isEligiblePlainANNSegmentIteratorRequest(task qnview.QNSearchSegmentTask) bool {
	meta, ok := parseEligibleSegmentIteratorRequest(task)
	return ok && !meta.isGroupBy && !meta.isRangeSearch && !meta.isIterativeFilter
}

func resolveSegmentIteratorBatchSize(fullTopK int64, meta segmentIteratorPlanMeta, cfgBatchSize int64) int64 {
	if cfgBatchSize < 0 || fullTopK <= 0 {
		return 0
	}
	if meta.isGroupBy {
		if cfgBatchSize == 0 {
			return 0
		}
		maxHits := fullTopK
		if meta.groupSize > 1 {
			if maxHits > (1<<62)/meta.groupSize {
				maxHits = 1 << 62
			} else {
				maxHits *= meta.groupSize
			}
		}
		if cfgBatchSize > maxHits {
			return maxHits
		}
		return cfgBatchSize
	}
	if meta.isRangeSearch || meta.isIterativeFilter {
		if cfgBatchSize == 0 {
			return 0
		}
		if cfgBatchSize > fullTopK {
			return fullTopK
		}
		return cfgBatchSize
	}
	var batchSize int64
	if meta.planTopK > 0 && meta.planTopK < fullTopK {
		batchSize = meta.planTopK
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

func resolveSearchStreamParams(
	overrides reduce.SearchStreamOverrides,
	fullTopK int64,
	meta segmentIteratorPlanMeta,
	cfgBatchSize int64,
	cfgScaleFactor float64,
	cfgPrefill bool,
) (batchSize int64, scaleFactor float64, enablePrefill bool) {
	if overrides.HasBatchSize {
		cfgBatchSize = overrides.BatchSize
	} else if (overrides.Mode == reduce.SearchStreamModeProgressive || overrides.Mode == reduce.SearchStreamModeAnnIter) && cfgBatchSize <= 0 {
		// Default per-segment pull budget when caller opts into segmentIterator
		// per-request without editing milvus.yaml.
		cfgBatchSize = 64
	}
	if cfgBatchSize < 0 || fullTopK <= 0 {
		return 0, cfgScaleFactor, cfgPrefill
	}
	if overrides.HasBatchSize && cfgBatchSize > 0 && !meta.isGroupBy {
		batchSize = min(cfgBatchSize, fullTopK)
	} else {
		batchSize = resolveSegmentIteratorBatchSize(fullTopK, meta, cfgBatchSize)
	}
	scaleFactor = cfgScaleFactor
	switch overrides.Mode {
	case reduce.SearchStreamModeAnnIter:
		scaleFactor = -1.0
	case reduce.SearchStreamModeProgressive:
		if scaleFactor < 0 {
			scaleFactor = 5.0
		}
	}
	enablePrefill = cfgPrefill
	if overrides.HasPrefill {
		enablePrefill = overrides.Prefill
	}
	return batchSize, scaleFactor, enablePrefill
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
	if chunkBytes <= 0 || len(tasks) == 0 {
		return nil, false, nil
	}
	overrides := reduce.SearchStreamOverridesFromContext(ctx)
	cfgBatchSize := paramtable.Get().QueryNodeCfg.SearchSegmentIteratorBatchSize.GetAsInt64()
	if !overrides.HasBatchSize && overrides.Mode == "" && cfgBatchSize < 0 {
		return nil, false, nil
	}
	meta, ok := parseEligibleSegmentIteratorRequest(tasks[0])
	if !ok {
		return nil, false, nil
	}
	fullTopK := tasks[0].Request.GetTopk()
	batchSize, scaleFactor, enablePrefill := resolveSearchStreamParams(
		overrides,
		fullTopK,
		meta,
		cfgBatchSize,
		paramtable.Get().QueryNodeCfg.SearchSegmentIteratorScaleFactor.GetAsFloat(),
		paramtable.Get().QueryNodeCfg.SearchSegmentIteratorEnablePrefill.GetAsBool(),
	)
	if batchSize <= 0 {
		return nil, false, nil
	}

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
						IsTopkReduce:       req.GetIsTopkReduce(),
						IsRecallEvaluation: req.GetIsRecallEvaluation(),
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
		Nq:              nq,
		Topk:            fullTopK,
		MetricType:      metricType,
		GroupByFieldId:  req.GetGroupByFieldId(),
		GroupByFieldIds: req.GetGroupByFieldIds(),
		GroupSize:       meta.groupSize,
	}
	stream, err := searchreducestream.NewShardReduceStream(reduceReq, children, chunkBytes)
	if err != nil {
		closeOpened()
		return nil, false, err
	}
	if ord, ok := stream.(*searchreducestream.OrderedReduceStream); ok {
		ord.WithPrefill(enablePrefill)
		if reduce.SearchStreamPullGateEnabled(ctx) {
			ord.WithChunkMaxHits(int(batchSize))
		}
	}
	return &observedSearchReduceStream{
		ReduceStream: stream,
		onClose: func(emittedChunks int64) {
			mlog.Debug(ctx, "search segment iterator stream done",
				mlog.Int64("collectionID", collID),
				mlog.Int64("msgID", reqID),
				mlog.Bool("groupBy", meta.isGroupBy),
				mlog.Bool("rangeSearch", meta.isRangeSearch),
				mlog.Bool("iterativeFilter", meta.isIterativeFilter),
				mlog.Int64("groupSize", meta.groupSize),
				mlog.Int("segments", len(selected)),
				mlog.Int64("nq", nq),
				mlog.Int64("fullTopK", fullTopK),
				mlog.Int64("batchSize", batchSize),
				mlog.Float64("scaleFactor", scaleFactor),
				mlog.Bool("prefill", enablePrefill),
				mlog.Int64("pullCalls", pullCalls.Load()),
				mlog.Int64("pulledCandidates", pulledCandidates.Load()),
				mlog.Int64("eofSegments", eofSegments.Load()),
				mlog.Int64("emittedChunks", emittedChunks),
				mlog.Int64("elapsedMs", tr.ElapseSpan().Milliseconds()),
			)
		},
	}, true, nil
}
