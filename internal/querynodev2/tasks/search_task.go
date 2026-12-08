package tasks

import "C"

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/searchutil/scheduler"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/stage"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var (
	_ scheduler.Task      = &SearchTask{}
	_ scheduler.MergeTask = &SearchTask{}
	// The scheduler asks for this interface at run time. Without the
	// assertion a signature drift would silently fall back to the
	// single-task path and stop isolating cancellation inside a group.
	_ scheduler.PrunableTask = &SearchTask{}
	// Likewise for the queue's expiry sweep, which would otherwise decide on
	// the owner's context alone and end every request merged behind it.
	_ scheduler.ExpirableGroup = &SearchTask{}
	// And for an administrator clearing the queue, so that a group cleared
	// before it ran is not counted in the group histograms.
	_ scheduler.UnrunTask = &SearchTask{}
)

type SearchTask struct {
	ctx              context.Context
	collection       *segments.Collection
	segmentManager   *segments.Manager
	selected         []segments.Segment // pinned by the QueryView caller until Wait returns
	req              *querypb.SearchRequest
	result           *internalpb.SearchResults
	merged           bool
	groupSize        int64
	topk             int64
	nq               int64
	placeholderGroup []byte
	originTopks      []int64
	originNqs        []int64
	others           []*SearchTask
	queueBudget      scheduler.QueueBudget
	notifier         chan error
	serverID         int64

	tr           *timerecord.TimeRecorder
	scheduleSpan trace.Span
}

func NewSearchTask(ctx context.Context,
	collection *segments.Collection,
	manager *segments.Manager,
	req *querypb.SearchRequest,
	serverID int64,
) *SearchTask {
	ctx, span := otel.Tracer(typeutil.QueryNodeRole).Start(ctx, "schedule")
	return &SearchTask{
		ctx:              ctx,
		collection:       collection,
		segmentManager:   manager,
		req:              req,
		merged:           false,
		groupSize:        1,
		topk:             req.GetReq().GetTopk(),
		nq:               req.GetReq().GetNq(),
		placeholderGroup: req.GetReq().GetPlaceholderGroup(),
		originTopks:      []int64{req.GetReq().GetTopk()},
		originNqs:        []int64{req.GetReq().GetNq()},
		notifier:         make(chan error, 1),
		tr:               timerecord.NewTimeRecorderWithTrace(ctx, "searchTask"),
		scheduleSpan:     span,
		serverID:         serverID,
	}
}

// Return the username which task is belong to.
// Return "" if the task do not contain any user info.
func (t *SearchTask) Username() string {
	return t.req.Req.GetUsername()
}

func (t *SearchTask) GetNodeID() int64 {
	return t.serverID
}

// subTaskAt returns the i-th sub-task: the receiver itself for i==0,
// otherwise t.others[i-1]. Sub-tasks index in lock-step with originNqs.
func (t *SearchTask) subTaskAt(i int) *SearchTask {
	if i == 0 {
		return t
	}
	return t.others[i-1]
}

func (t *SearchTask) IsGpuIndex() bool {
	return t.collection.IsGpuIndex()
}

func (t *SearchTask) Context() context.Context {
	return t.ctx
}

func (t *SearchTask) PreExecute() error {
	// Update task wait time metric before execute
	nodeID := strconv.FormatInt(t.GetNodeID(), 10)
	inQueueDuration := t.tr.ElapseSpan()
	inQueueDurationMS := inQueueDuration.Seconds() * 1000

	// Update in queue metric for prometheus.
	metrics.QueryNodeSQLatencyInQueue.WithLabelValues(
		nodeID,
		metrics.SearchLabel,
		t.collection.GetDBName(),
		t.collection.GetResourceGroup(),
		// TODO: resource group and db name may be removed at runtime,
		// should be refactor into metricsutil.observer in the future.
	).Observe(inQueueDurationMS)

	username := t.Username()
	metrics.QueryNodeSQPerUserLatencyInQueue.WithLabelValues(
		nodeID,
		metrics.SearchLabel,
		username).
		Observe(inQueueDurationMS)

	// Execute merged task's PreExecute.
	for _, subTask := range t.others {
		err := subTask.PreExecute()
		if err != nil {
			return err
		}
	}

	return nil
}

// NewSearchTaskOnSegments binds execution to the caller's pinned view.
func NewSearchTaskOnSegments(ctx context.Context, collection *segments.Collection, selected []segments.Segment, req *querypb.SearchRequest, serverID int64) *SearchTask {
	t := NewSearchTask(ctx, collection, nil, req, serverID)
	t.selected = selected
	return t
}

func (t *SearchTask) Execute() error {
	return t.execute(t.selected)
}

// TODO(#40451): move selected-segment search and reduction into the shared
// QueryView execution layer so SN no longer depends on the legacy QueryNode task.
// Keep segment selection and handle ownership with the QueryView caller.
func (t *SearchTask) ExecuteOnSegments(selected []segments.Segment) error {
	if selected == nil {
		selected = []segments.Segment{}
	}
	return t.execute(selected)
}

func (t *SearchTask) execute(selected []segments.Segment) (retErr error) {
	totalTimer := taskSearchTotal.Begin()
	var covered time.Duration
	wallStart := time.Now()
	defer func() {
		taskSearchOther.Observe(time.Since(wallStart)-covered, stage.Outcome(retErr))
		totalTimer.End(retErr)
	}()

	if t.scheduleSpan != nil {
		t.scheduleSpan.End()
	}
	if len(t.others) > 0 {
		restore := t.useGroupContext()
		defer restore()
	}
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
	err := t.combinePlaceHolderGroups()
	if err != nil {
		return err
	}
	searchReq, err := t.collection.NewSearchRequest(req, t.placeholderGroup)
	if err != nil {
		return err
	}
	defer searchReq.Delete()
	// Use the merged NQ and maximum requested topK as the group's output
	// upper bound; the optimizer may lower the C++ plan topK. Keep this
	// decision unchanged when materializing each original request's output.
	resultCount := searchTakeForOutputResultCount(t.nq, t.topk, searchReq.Plan().GetGroupSize())
	takeAllowed := requestAllowsTakeForOutput(resultCount)
	searchReq.Plan().SetTakeForOutputAllowed(takeAllowed)

	filterOnly := searchReq.FilterOnly()
	collectReadUsage := selected != nil && req.GetReq().GetCollectSearchReadUsage()
	var plan *planpb.PlanNode
	if !filterOnly || collectReadUsage {
		plan, err = extractPlanWithScorers(req.GetReq().GetSerializedExprPlan())
		if err != nil {
			if filterOnly {
				return merr.Wrap(err, "parse search plan for read metering")
			}
			return merr.WrapErrServiceInternalErr(err, "querynode function chain: failed to parse search plan")
		}
	}

	// Validate before ANN so invalid chains fail even when there are no local
	// segments. Filter-only requests only collect statistics for two-stage search.
	var preparedChains *preparedQueryNodeFunctionChains
	if !filterOnly {
		preparedChains, err = prepareQueryNodeFunctionChainsFromPlan(plan, t.collection.Schema())
		if err != nil {
			return err
		}
	}
	var readUsage *internalpb.QueryReadUsage
	if collectReadUsage {
		fields := querymeter.SearchFieldIDs(plan, filterOnly)
		if !filterOnly {
			fields = append(fields, req.GetReq().GetSearchReadFieldIds()...)
			if preparedChains.l0 != nil {
				fields = append(fields, preparedChains.l0.inputPlan.PhysicalFieldIDs()...)
			}
			if preparedChains.l1 != nil {
				fields = append(fields, preparedChains.l1.inputPlan.PhysicalFieldIDs()...)
			}
		}
		readUsage, err = segments.CollectPlannedReadUsage(t.ctx, selected, fields)
		if err != nil {
			return err
		}
	}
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
			t.segmentManager,
			searchReq,
			req.GetReq().GetCollectionID(),
			req.GetReq().GetPartitionIDs(),
			req.GetSegmentIDs(),
		)
	} else if req.GetScope() == querypb.DataScope_Streaming {
		results, searchedSegments, err = segments.SearchStreaming(
			t.ctx,
			t.segmentManager,
			searchReq,
			req.GetReq().GetCollectionID(),
			req.GetReq().GetPartitionIDs(),
			req.GetSegmentIDs(),
		)
	}
	searchTimer.End(err)
	covered += time.Since(searchStart)
	if selected == nil {
		defer t.segmentManager.Segment.Unpin(searchedSegments)
	}
	defer segments.DeleteSearchResults(results)
	if err != nil {
		return err
	}

	// In filter-only mode, extract filter statistics and return early.
	// This supports two-stage search: stage-1 collects per-segment valid
	// counts so the delegator can optimize search params for stage-2.
	if filterOnly {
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
				Status:                   merr.Success(),
				SealedSegmentIDsSearched: segmentIDs,
				FilterValidCounts:        validCounts,
				FeatureBits:              featureBits,
				CostAggregation: &internalpb.CostAggregation{
					ServiceTime:          tr.ElapseSpan().Milliseconds(),
					TotalRelatedDataSize: relatedDataSize,
				},
			}
		}
		mlog.Debug(t.ctx, "filter-only search completed", mlog.Int("segments", len(segmentIDs)))
		return t.attachReadUsage(readUsage)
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
				SourceID: t.GetNodeID(),
			}
			searchResults.SlicedOffset = 1
			searchResults.SlicedNumCount = 1
			searchResults.CostAggregation = &internalpb.CostAggregation{
				ServiceTime: tr.ElapseSpan().Milliseconds(),
			}
			task.result = searchResults
		}
		return t.attachReadUsage(readUsage)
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

	// Reduce metric covers the full Go-reduce pipeline (Arrow export +
	// heap merge + Late Materialization + proto marshal), aligned with the
	// legacy C++ reduce-and-fill boundary so A/B comparisons are meaningful.
	metrics.QueryNodeReduceLatency.WithLabelValues(
		fmt.Sprint(t.GetNodeID()),
		metrics.SearchLabel,
		metrics.ReduceSegments,
		metrics.BatchReduce).
		Observe(float64(reduceTR.RecordSpan().Microseconds()) / 1000.0)
	return t.attachReadUsage(readUsage)
}

func (t *SearchTask) attachReadUsage(usage *internalpb.QueryReadUsage) error {
	if usage == nil {
		return nil
	}
	for i, nq := range t.originNqs {
		part, err := querymeter.ScaleSearchUsage(usage, nq)
		if err != nil {
			return err
		}
		t.subTaskAt(i).result.SearchReadUsage = part
	}
	return nil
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

// cancellationOf reports why a task's request was canceled, or nil if it was
// not. A task built by NewSearchTask always carries a context, but the struct
// is also built directly, notably in tests that exercise the merge rules
// alone; a task with no context has nothing that could cancel it, and reading
// the field directly would panic on one.
func cancellationOf(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// Merge folds other into this task's group when the two are compatible. A
// task whose context is already canceled is never merged, in either
// direction: it would only be dropped again at dequeue.
func (t *SearchTask) Merge(other *SearchTask) bool {
	if cancellationOf(t.ctx) != nil || cancellationOf(other.ctx) != nil {
		return false
	}
	if !t.canMerge(other) {
		return false
	}
	t.absorb(other)
	return true
}

// CanMerge reports whether the search can participate in scheduler batching.
func (t *SearchTask) CanMerge() bool {
	return t.selected == nil
}

func (t *SearchTask) canMerge(other *SearchTask) bool {
	// Even equal segment IDs may refer to handles from different view versions.
	if t.selected != nil || other.selected != nil {
		return false
	}
	var (
		nq        = t.nq
		topk      = t.topk
		otherNq   = other.nq
		otherTopk = other.topk
	)

	diffTopk := topk != otherTopk
	pre := funcutil.Min(nq*topk, otherNq*otherTopk)
	maxTopk := funcutil.Max(topk, otherTopk)
	after := (nq + otherNq) * maxTopk
	ratio := float64(after) / float64(pre)

	// Check mergeable
	if t.req.GetFilterOnly() != other.req.GetFilterOnly() ||
		t.req.GetEnableExprCache() != other.req.GetEnableExprCache() ||
		t.req.GetReq().GetDbID() != other.req.GetReq().GetDbID() ||
		t.req.GetReq().GetCollectionID() != other.req.GetReq().GetCollectionID() ||
		t.req.GetReq().GetMvccTimestamp() != other.req.GetReq().GetMvccTimestamp() ||
		t.req.GetReq().GetDslType() != other.req.GetReq().GetDslType() ||
		t.req.GetDmlChannels()[0] != other.req.GetDmlChannels()[0] ||
		(diffTopk && ratio > paramtable.Get().QueryNodeCfg.TopKMergeRatio.GetAsFloat()) ||
		!funcutil.SliceSetEqual(t.req.GetReq().GetPartitionIDs(), other.req.GetReq().GetPartitionIDs()) ||
		!funcutil.SliceSetEqual(t.req.GetSegmentIDs(), other.req.GetSegmentIDs()) ||
		!bytes.Equal(t.req.GetReq().GetSerializedExprPlan(), other.req.GetReq().GetSerializedExprPlan()) {
		return false
	}
	// Plans are identical, so checking one is sufficient. Keep function-chain
	// failures scoped to the original request instead of propagating them to
	// every request in a merged task through Done.
	plan := &planpb.PlanNode{}
	if err := proto.Unmarshal(t.req.GetReq().GetSerializedExprPlan(), plan); err != nil {
		return false
	}
	if len(plan.GetQuerynodeFunctionChains()) > 0 {
		return false
	}

	return true
}

// absorb adds other, which must be a standalone task, to this group without
// re-checking compatibility.
func (t *SearchTask) absorb(other *SearchTask) {
	t.groupSize += other.groupSize
	t.topk = funcutil.Max(t.topk, other.topk)
	t.nq += other.nq
	t.originTopks = append(t.originTopks, other.originTopks...)
	t.originNqs = append(t.originNqs, other.originNqs...)
	t.others = append(t.others, other)
	other.merged = true
}

// members returns the group owner followed by the merged members.
func (t *SearchTask) members() []*SearchTask {
	return append([]*SearchTask{t}, t.others...)
}

// resetGroup turns a task back into a standalone task carrying only its own
// request, so that it can be regrouped.
func (t *SearchTask) resetGroup() {
	t.others = nil
	t.merged = false
	t.groupSize = 1
	t.originTopks = []int64{t.originTopks[0]}
	t.originNqs = []int64{t.originNqs[0]}
	t.topk = t.originTopks[0]
	t.nq = t.originNqs[0]
}

func (t *SearchTask) SetQueueBudget(budget scheduler.QueueBudget) { t.queueBudget = budget }

func (t *SearchTask) QueueBudget() scheduler.QueueBudget { return t.queueBudget }

// PruneQueued preserves each member's own expiry and completion error.
func (t *SearchTask) PruneQueued(now time.Time) (scheduler.Task, int, error) {
	return t.pruneMembers(func(m *SearchTask) error { return m.queueBudget.ExpiryError(m.ctx, now) })
}

// PruneCanceled implements scheduler.PrunableTask. It must run before
// Execute, while every member still holds its own placeholder group.
//
// Members whose context is canceled are completed right away with their own
// context error and leave the group. The survivors are regrouped, with the
// first of them as the new owner, so that canceling the owner does not end
// the requests merged behind it.
func (t *SearchTask) PruneCanceled() (scheduler.Task, int, error) {
	return t.pruneMembers(func(m *SearchTask) error { return cancellationOf(m.ctx) })
}

func (t *SearchTask) pruneMembers(expiryError func(*SearchTask) error) (scheduler.Task, int, error) {
	members := t.members()
	alive := make([]*SearchTask, 0, len(members))
	var cause error
	for _, m := range members {
		if err := expiryError(m); err != nil {
			m.finishPruned(err)
			if cause == nil {
				cause = err
			}
			continue
		}
		alive = append(alive, m)
	}
	dropped := len(members) - len(alive)
	if dropped == 0 {
		return t, 0, nil
	}
	if len(alive) == 0 || alive[0] != t {
		// The old owner is finished; drop its references to the survivors.
		t.resetGroup()
	}
	if len(alive) == 0 {
		return nil, dropped, cause
	}
	owner := alive[0]
	owner.resetGroup()
	for _, m := range alive[1:] {
		m.resetGroup()
		owner.absorb(m)
	}
	return owner, dropped, cause
}

// ExpiryReady implements scheduler.ExpirableGroup. The group may be taken out
// of the queue only when every request in it is canceled or due by
// cleanupTime: members can carry deadlines up to the merge gap apart, and one
// member's reaching its deadline says nothing about the others'.
func (t *SearchTask) ExpiryReady(cleanupTime time.Time) bool {
	if !t.dueBy(cleanupTime) {
		return false
	}
	for _, m := range t.others {
		if !m.dueBy(cleanupTime) {
			return false
		}
	}
	return true
}

// dueBy reports whether this request is canceled or has a deadline no later
// than cleanupTime.
func (t *SearchTask) dueBy(cleanupTime time.Time) bool {
	if cancellationOf(t.ctx) != nil {
		return true
	}
	if t.ctx == nil {
		return false
	}
	deadline, ok := t.ctx.Deadline()
	return ok && !cleanupTime.Before(deadline)
}

// FinishExpired implements scheduler.ExpirableGroup. Every request is told its
// own reason: its context error if it has one, otherwise DeadlineExceeded for
// a request taken out a little ahead of its deadline.
func (t *SearchTask) FinishExpired() {
	t.FinishUnrun(context.DeadlineExceeded)
}

// FinishUnrun implements scheduler.UnrunTask. Every request is told its own
// context error if it has one, otherwise err, and none of them is counted in
// the group histograms, which describe the groups that reach the executor.
func (t *SearchTask) FinishUnrun(err error) {
	for _, m := range t.members() {
		reason := cancellationOf(m.ctx)
		if reason == nil {
			reason = err
		}
		m.finishPruned(reason)
	}
}

// finishPruned completes a request that leaves without running, pruned or
// expired. It records none of the group histograms that Done records: those
// describe the groups that reach the executor, and this request is not in one.
func (t *SearchTask) finishPruned(err error) {
	if t.scheduleSpan != nil {
		t.scheduleSpan.End()
	}
	t.notify(err)
}

func (t *SearchTask) notify(err error) {
	t.notifier <- err
}

// resultErr is what a group member is told when the group finishes with
// groupErr: its own context error if its request was canceled meanwhile,
// otherwise the group's outcome.
func (t *SearchTask) resultErr(groupErr error) error {
	if err := cancellationOf(t.ctx); err != nil {
		return err
	}
	return groupErr
}

// useGroupContext makes the group execute under a context that is canceled
// only once every member's context is canceled, so that one member's
// cancellation cannot fail the segcore call the others are waiting on. Trace
// and other values of the owner's context are kept. The returned function
// restores the owner's own context and releases the listeners.
func (t *SearchTask) useGroupContext() func() {
	members := t.members()
	ownerCtx := t.ctx
	groupCtx, cancel := context.WithCancel(context.WithoutCancel(ownerCtx))
	var remaining atomic.Int64
	remaining.Store(int64(len(members)))
	stops := make([]func() bool, 0, len(members))
	for _, m := range members {
		stops = append(stops, context.AfterFunc(m.ctx, func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		}))
	}
	t.ctx = groupCtx
	return func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
		t.ctx = ownerCtx
	}
}

func (t *SearchTask) Done(err error) {
	// The group histograms describe the groups that reach the executor, once
	// each, at the size they reach it with. A request pruned or expired before
	// then leaves through finishPruned and is not counted, and a group every
	// one of whose requests was canceled never reaches the executor and is not
	// counted at all.
	if !t.merged {
		metrics.QueryNodeSearchGroupSize.WithLabelValues(fmt.Sprint(t.GetNodeID())).Observe(float64(t.groupSize))
		metrics.QueryNodeSearchGroupNQ.WithLabelValues(fmt.Sprint(t.GetNodeID())).Observe(float64(t.nq))
		metrics.QueryNodeSearchGroupTopK.WithLabelValues(fmt.Sprint(t.GetNodeID())).Observe(float64(t.topk))
	}
	if len(t.others) == 0 {
		t.notify(err)
		return
	}
	// A merged group: each member learns its own outcome. A member canceled
	// while the group ran gets its own context error; the others get the
	// group's result.
	t.notify(t.resultErr(err))
	for _, other := range t.others {
		other.notify(other.resultErr(err))
	}
}

func (t *SearchTask) Wait() error {
	return <-t.notifier
}

func (t *SearchTask) SearchResult() *internalpb.SearchResults {
	if t.result != nil {
		channelsMvcc := make(map[string]uint64)
		for _, ch := range t.req.GetDmlChannels() {
			channelsMvcc[ch] = t.req.GetReq().GetMvccTimestamp()
		}
		t.result.ChannelsMvcc = channelsMvcc
	}
	return t.result
}

func (t *SearchTask) NQ() int64 {
	return t.nq
}

func (t *SearchTask) MinNQ() int64 {
	if len(t.originNqs) == 0 {
		return t.nq
	}
	minNQ := t.originNqs[0]
	for _, nq := range t.originNqs[1:] {
		if nq < minNQ {
			minNQ = nq
		}
	}
	return minNQ
}

func (t *SearchTask) MergeWith(other scheduler.Task) bool {
	switch other := other.(type) {
	case *SearchTask:
		return t.Merge(other)
	}
	return false
}

// combinePlaceHolderGroups combine all the placeholder groups.
func (t *SearchTask) combinePlaceHolderGroups() error {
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
