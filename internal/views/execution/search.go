package execution

import (
	"context"
	"fmt"
	"time"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/explain"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/explainpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// Search holds the inputs and per-member results of one physical search.
type Search struct {
	ctx                    context.Context
	collection             *segments.Collection
	req                    *querypb.SearchRequest
	serverID               int64
	result                 *internalpb.SearchResults
	nq, topk               int64
	originNqs, originTopks []int64
	placeholderGroup       []byte
	others                 []*Search
	explain                *explainpb.ExecutionExplain
	tr                     *timerecord.TimeRecorder
}

func NewSearch(ctx context.Context, collection *segments.Collection, req *querypb.SearchRequest, nodeID int64) *Search {
	input := req.GetReq()
	return &Search{
		ctx:              ctx,
		collection:       collection,
		req:              req,
		serverID:         nodeID,
		nq:               input.GetNq(),
		topk:             input.GetTopk(),
		originNqs:        []int64{input.GetNq()},
		originTopks:      []int64{input.GetTopk()},
		placeholderGroup: input.GetPlaceholderGroup(),
		tr:               timerecord.NewTimeRecorderWithTrace(ctx, "searchTask"),
	}
}

// AddMember records an already admitted member in result order.
func (t *Search) AddMember(other *Search) {
	t.topk = max(t.topk, other.topk)
	t.nq += other.nq
	t.originTopks = append(t.originTopks, other.originTopks...)
	t.originNqs = append(t.originNqs, other.originNqs...)
	t.others = append(t.others, other)
}

// subTaskAt returns the i-th sub-task: the receiver itself for i==0,
// otherwise t.others[i-1]. Sub-tasks index in lock-step with originNqs.
func (t *Search) subTaskAt(i int) *Search {
	if i == 0 {
		return t
	}
	return t.others[i-1]
}

func (t *Search) Execute(manager *segments.Manager, selected []segments.Segment) (retErr error) {
	totalTimer := taskSearchTotal.Begin()
	var covered time.Duration
	wallStart := time.Now()
	defer func() {
		taskSearchOther.Observe(time.Since(wallStart)-covered, stage.Outcome(retErr))
		totalTimer.End(retErr)
	}()

	tr := timerecord.NewTimeRecorderWithTrace(t.ctx, "SearchTask")

	req := t.req
	prepareTimer := taskSearchPrepare.Begin()
	defer func() { prepareTimer.End(retErr) }()
	prepareStart := time.Now()
	var prepareFinished bool
	defer func() {
		if !prepareFinished {
			covered += time.Since(prepareStart)
		}
	}()
	prepared, err := t.prepareSegmentSearch(selected)
	if err != nil {
		return err
	}
	defer prepared.Release()
	searchReq, preparedChains := prepared.request, prepared.chains
	prepareTimer.End(nil)
	covered += time.Since(prepareStart)
	prepareFinished = true

	var (
		results          []*segments.SearchResult
		searchedSegments []segments.Segment
	)
	searchStart := time.Now()
	searchTimer := taskSegmentSearch.Begin()
	if selected != nil {
		searchedSegments = selected
		results, err = segments.SearchSelectedSegments(t.ctx, searchReq, selected)
	} else if req.GetScope() == querypb.DataScope_Historical {
		results, searchedSegments, err = segments.SearchHistorical(
			t.ctx,
			manager,
			searchReq,
			req.GetReq().GetCollectionID(),
			req.GetReq().GetPartitionIDs(),
			req.GetSegmentIDs(),
		)
	} else if req.GetScope() == querypb.DataScope_Streaming {
		results, searchedSegments, err = segments.SearchStreaming(
			t.ctx,
			manager,
			searchReq,
			req.GetReq().GetCollectionID(),
			req.GetReq().GetPartitionIDs(),
			req.GetSegmentIDs(),
		)
	}
	searchTimer.End(err)
	covered += time.Since(searchStart)
	if selected == nil {
		defer manager.Segment.Unpin(searchedSegments)
	}
	defer segments.DeleteSearchResults(results)
	if err != nil {
		return err
	}
	if level := searchReq.ExplainLevel(); level != planpb.ExplainLevel_ExplainLevelNone {
		t.explain = buildSearchExplain(t.ctx, results, searchedSegments, searchReq.FilterOnly(), level)
	}

	// In filter-only mode, extract filter statistics and return early.
	// This supports two-stage search: stage-1 collects per-segment valid
	// counts so the delegator can optimize search params for stage-2.
	if searchReq.FilterOnly() {
		if len(results) != len(searchedSegments) {
			return merr.WrapErrServiceInternalMsg("filter-only search: result count %d != segment count %d", len(results), len(searchedSegments))
		}
		segmentIDs := make([]int64, 0, len(searchedSegments))
		validCounts := make([]int64, 0, len(searchedSegments))
		for i, result := range results {
			segmentIDs = append(segmentIDs, searchedSegments[i].ID())
			validCounts = append(validCounts, result.ValidCount())
		}
		relatedDataSize := lo.Reduce(searchedSegments, func(acc int64, seg segments.Segment, _ int) int64 {
			return acc + segments.GetSegmentRelatedDataSize(seg)
		}, 0)
		// Features the filter stage used travel with its statistics: stage 2
		// may serve the same filter from the cache, so what ran here is the
		// only record of, say, the NGRAM index or of a cold read.
		scannedRemoteBytes := lo.Reduce(results, func(acc int64, r *segments.SearchResult, _ int) int64 {
			return acc + r.GetMetadata().StorageCost.ScannedRemoteBytes
		}, 0)
		featureBits := searchReq.FeatureBits() | segments.ColdReadFeatureBit(scannedRemoteBytes)
		for i := range t.originNqs {
			task := t.subTaskAt(i)
			task.result = &internalpb.SearchResults{
				Base: &commonpb.MsgBase{
					SourceID: t.serverID,
				},
				Status:                   merr.Success(),
				SealedSegmentIDsSearched: segmentIDs,
				FilterValidCounts:        validCounts,
				FeatureBits:              featureBits,
				Explain:                  t.explain,
				CostAggregation: &internalpb.CostAggregation{
					ServiceTime:          tr.ElapseSpan().Milliseconds(),
					TotalRelatedDataSize: relatedDataSize,
				},
			}
		}
		mlog.Debug(t.ctx, "filter-only search completed", mlog.Int("segments", len(segmentIDs)))
		prepared.attachReadUsage()
		return nil
	}

	// plan.MetricType is accurate, though req.MetricType may be empty
	metricType := searchReq.Plan().GetMetricType()

	if len(results) == 0 {
		for i := range t.originNqs {
			task := t.subTaskAt(i)

			searchResults, err := segments.EncodeSearchResultData(
				t.ctx,
				emptySearchResultData(t.originNqs[i], t.originTopks[i]),
				t.originNqs[i],
				t.originTopks[i],
				metricType,
			)
			if err != nil {
				return err
			}
			searchResults.Base = &commonpb.MsgBase{
				SourceID: t.serverID,
			}
			searchResults.SlicedOffset = 1
			searchResults.SlicedNumCount = 1
			searchResults.Explain = t.explain
			searchResults.CostAggregation = &internalpb.CostAggregation{
				ServiceTime: tr.ElapseSpan().Milliseconds(),
			}
			task.result = searchResults
		}
		prepared.attachReadUsage()
		return nil
	}

	relatedDataSize := lo.Reduce(searchedSegments, func(acc int64, seg segments.Segment, _ int) int64 {
		return acc + segments.GetSegmentRelatedDataSize(seg)
	}, 0)

	tr.RecordSpan() // consume search latency so reduce metric is pure reduce time

	// Use a dedicated TimeRecorder for the reduce metric. The result-building
	// path calls tr.ElapseSpan() for CostAggregation.ServiceTime — that has a
	// side effect of resetting tr.last and would steal part of the span if we
	// measured the reduce metric off tr.
	reduceTR := timerecord.NewTimeRecorder("reduce")
	reduceTimer := taskReduceTotal.Begin()
	reduceStageStart := time.Now()
	defer func() { covered += time.Since(reduceStageStart); reduceTimer.End(retErr) }()
	// Mutates results in place; must run before Arrow export.
	exportPrepareTimer := taskPrepareExport.Begin()
	allSearchCount, err := segcore.PrepareSearchResultsForExport(
		t.ctx,
		searchReq.Plan(),
		searchReq.PlaceholderGroup(),
		results,
		t.originNqs,
		t.originTopks,
	)
	exportPrepareTimer.End(err)
	if err != nil {
		mlog.Warn(t.ctx, "failed to prepare search results for export", mlog.Err(err))
		return err
	}

	// Export per-segment results as Arrow DataFrames.
	var l0InputPlan *chain.DataFrameInputPlan
	if preparedChains.l0 != nil {
		l0InputPlan = preparedChains.l0.inputPlan
	}
	arrowExportStart := time.Now()
	segDFs, err := t.exportSearchResultsAsArrow(results, searchReq.Plan(), l0InputPlan)
	taskArrowExport.Observe(time.Since(arrowExportStart), stage.Outcome(err))
	if err != nil {
		return err
	}
	releaseSegmentFrames := func() {
		for _, df := range segDFs {
			if df != nil {
				df.Release()
			}
		}
		segDFs = nil
	}
	defer releaseSegmentFrames()

	rerankTimer := taskL0Rerank.Begin()
	err = t.applyL0Rerank(segDFs, preparedChains.l0, searchedSegments, searchReq)
	rerankTimer.End(err)
	if err != nil {
		return err
	}

	groupByOpts := resolveGroupByOptions(segDFs, results)
	layout, err := t.buildReduceLayout(groupByOpts, preparedChains.l1 != nil)
	if err != nil {
		return err
	}
	if layout.PerRequestReduce {
		for i, reduceRange := range layout.Ranges {
			reduced, err := t.executeGoReduce(
				segDFs,
				reduceRange.ReduceTopK,
				groupByOpts,
				reduceRange.NQOffset,
				reduceRange.NQCount,
			)
			if err != nil {
				return err
			}
			if i == len(layout.Ranges)-1 {
				releaseSegmentFrames()
			}
			if err := t.processReducedSlice(
				i,
				reduced,
				results,
				searchReq.Plan(),
				preparedChains.l1,
				metricType,
				tr,
				relatedDataSize,
				allSearchCount,
			); err != nil {
				return err
			}
		}
	} else {
		reduced, err := t.executeGoReduce(segDFs, t.topk, groupByOpts, 0, layout.NQ)
		if err != nil {
			return err
		}
		releaseSegmentFrames()
		defer func() {
			if reduced != nil && reduced.DF != nil {
				reduced.DF.Release()
			}
		}()

		reduced, err = t.applyL1RerankResult(reduced, results, searchReq.Plan(), preparedChains.l1)
		if err != nil {
			return err
		}

		for i, reduceRange := range layout.Ranges {
			rowLimit := reduceRange.OutputTopK * layout.GroupSize
			sliced, err := extractSlice(reduced, reduceRange.NQOffset, reduceRange.NQCount, rowLimit)
			if err != nil {
				return err
			}
			if err := func() error {
				if sliced != reduced && sliced.DF != nil {
					defer sliced.DF.Release()
				}
				return t.materializeAndAssignResult(
					i,
					sliced,
					results,
					searchReq.Plan(),
					metricType,
					tr,
					relatedDataSize,
					allSearchCount,
				)
			}(); err != nil {
				return err
			}
		}
	}
	t.attributeStorageCost(results, searchReq.FeatureBits())
	prepared.attachReadUsage()

	// Reduce metric covers the full Go-reduce pipeline (Arrow export +
	// heap merge + Late Materialization + proto marshal), aligned with the
	// legacy C++ reduce-and-fill boundary so A/B comparisons are meaningful.
	metrics.QueryNodeReduceLatency.WithLabelValues(
		fmt.Sprint(t.serverID),
		metrics.SearchLabel,
		metrics.ReduceSegments,
		metrics.BatchReduce).
		Observe(float64(reduceTR.RecordSpan().Microseconds()) / 1000.0)
	return nil
}

// buildSearchExplain merges per-segment execution explain payloads into a single
// worker-level ExplainSegmentGroup, recording per-segment stats on Stage 2 /
// normal searches (and per-segment operator pipelines when level is Detail).
func buildSearchExplain(ctx context.Context, results []*segments.SearchResult, searchedSegments []segments.Segment, filterOnly bool, level planpb.ExplainLevel) *explainpb.ExecutionExplain {
	var rawSegments []*explainpb.ExecutionExplain
	for i, result := range results {
		if i >= len(searchedSegments) {
			break
		}
		node, err := result.GetExplain()
		if err != nil {
			var segID int64
			if seg := searchedSegments[i]; seg != nil {
				segID = seg.ID()
			}
			mlog.Warn(ctx, "failed to decode segment execution explain", mlog.Int64("segmentID", segID), mlog.Err(err))
			continue
		}
		if node == nil {
			continue
		}
		if g := node.GetGroup(); g != nil {
			var segID int64
			if seg := searchedSegments[i]; seg != nil {
				segID = seg.ID()
			}
			isGrowing := g.GetGrowingSegments() > 0
			if filterOnly {
				g.Segments = 0
				g.SealedSegments = 0
				g.GrowingSegments = 0
				g.RowsTotal = 0
				g.SegmentStats = nil
				stage1Ops := make([]*explainpb.ExplainOpStats, 0, len(g.GetOperators()))
				for _, op := range g.GetOperators() {
					if op == nil {
						continue
					}
					switch op.GetKind() {
					case explainpb.ExplainOp_EXPLAIN_OP_FILTER:
						op.Kind = explainpb.ExplainOp_EXPLAIN_OP_STAGE1_FILTER
						stage1Ops = append(stage1Ops, op)
					case explainpb.ExplainOp_EXPLAIN_OP_ELEMENT_FILTER:
						op.Kind = explainpb.ExplainOp_EXPLAIN_OP_STAGE1_ELEMENT_FILTER
						stage1Ops = append(stage1Ops, op)
					}
				}
				g.Operators = stage1Ops
				if level == planpb.ExplainLevel_ExplainLevelDetail && (len(g.Operators) > 0 || len(g.Hints) > 0) {
					g.SegmentStats = []*explainpb.ExplainSegmentStats{{
						SegmentId: segID,
						IsGrowing: isGrowing,
						Operators: append([]*explainpb.ExplainOpStats(nil), g.Operators...),
						Hints:     append([]*explainpb.ExplainHintStats(nil), g.GetHints()...),
					}}
				}
			} else {
				segStats := &explainpb.ExplainSegmentStats{
					SegmentId: segID,
					RowsTotal: g.GetRowsTotal(),
					IsGrowing: isGrowing,
				}
				if level == planpb.ExplainLevel_ExplainLevelDetail {
					segStats.Operators = append([]*explainpb.ExplainOpStats(nil), g.GetOperators()...)
					segStats.Hints = append([]*explainpb.ExplainHintStats(nil), g.GetHints()...)
				}
				g.SegmentStats = []*explainpb.ExplainSegmentStats{segStats}
			}
		}
		rawSegments = append(rawSegments, node)
	}
	return explain.Merge(rawSegments...)
}

func emptySearchResultData(nq, topK int64) *schemapb.SearchResultData {
	return &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topK,
		Ids:        &schemapb.IDs{},
		Scores:     []float32{},
		Topks:      make([]int64, int(nq)),
		FieldsData: []*schemapb.FieldData{},
	}
}

func (t *Search) SearchResult() *internalpb.SearchResults {
	if t.result != nil {
		channelsMvcc := make(map[string]uint64)
		for _, ch := range t.req.GetDmlChannels() {
			channelsMvcc[ch] = t.req.GetReq().GetMvccTimestamp()
		}
		t.result.ChannelsMvcc = channelsMvcc
	}
	return t.result
}

// combinePlaceHolderGroups combine all the placeholder groups.
func (t *Search) combinePlaceHolderGroups() error {
	if len(t.others) == 0 {
		return nil
	}

	ret := &commonpb.PlaceholderGroup{}
	if err := proto.Unmarshal(t.placeholderGroup, ret); err != nil {
		return merr.WrapErrParameterInvalidMsg("invalid search vector placeholder: %v", err)
	}

	if len(ret.GetPlaceholders()) == 0 {
		return merr.WrapErrParameterInvalidMsg("empty search vector is not allowed")
	}
	for _, t := range t.others {
		x := &commonpb.PlaceholderGroup{}
		if err := proto.Unmarshal(t.placeholderGroup, x); err != nil {
			return merr.WrapErrParameterInvalidMsg("invalid search vector placeholder: %v", err)
		}
		if len(x.GetPlaceholders()) == 0 {
			return merr.WrapErrParameterInvalidMsg("empty search vector is not allowed")
		}
		ret.Placeholders[0].Values = append(ret.Placeholders[0].Values, x.Placeholders[0].Values...)
	}
	t.placeholderGroup, _ = proto.Marshal(ret)
	return nil
}

var (
	taskSearchTotal   = stage.New("queryNode", "search_task", "total")
	taskSearchPrepare = stage.New("queryNode", "search_task", "prepare_request")
	taskSegmentSearch = stage.New("queryNode", "search_task", "segment_search")
	taskReduceTotal   = stage.New("queryNode", "search_task", "reduce_total")
	taskPrepareExport = stage.New("queryNode", "search_task", "prepare_export")
	taskArrowExport   = stage.New("queryNode", "search_task", "arrow_export")
	taskL0Rerank      = stage.New("queryNode", "search_task", "l0_rerank")
)

var taskSearchOther = stage.New("queryNode", "search_task", "unattributed")
