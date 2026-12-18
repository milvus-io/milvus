package dql

import (
	"context"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const iterativeFilterKey = "iterative_filter"

// SearchTask admits a single physical attempt to dqQueue. The client owns
// binding, execution and recovery, including reads nested in this attempt.
type SearchTask struct {
	baseTask
	Condition
	ctx context.Context
	*internalpb.SearchRequest
	Discarded frame.DiscardedSearchPages

	result  *milvuspb.SearchResults
	request *milvuspb.SearchRequest

	features                       featureusage.FeatureSet
	units                          featureusage.Tally
	countFeatures, collectFeatures bool
	viewQueryClient                queryclient.ViewQueryClient
	hybridSubSearches              []hybridSubSearch
	input                          *queryclient.SearchRequest
	run                            func(context.Context) error
	response                       *frame.SearchResponse
	scanned                        *frame.ExecutionMeta
}

func (t *SearchTask) SetCountFeatures(v bool) {
	t.countFeatures = v
}

// featureSink is where this task's feature hooks mark, or nil when the task
// does not count. A pointer to the task's own set rather than a fresh one, so
// counting adds no allocation.
func (t *SearchTask) featureSink() *featureusage.FeatureSet {
	if !t.collectFeatures {
		return nil
	}
	return &t.features
}

// unitSink is featureSink for the per-subrequest counters.
func (t *SearchTask) unitSink() *featureusage.Tally {
	if !t.collectFeatures {
		return nil
	}
	return &t.units
}

func NewSearchTask(ctx context.Context, node taskmodel.TaskNode, _ *scheduler.TaskScheduler, request *milvuspb.SearchRequest, optimizedSearch bool, isRecallEvaluation bool, _ *timerecord.TimeRecorder) *SearchTask {
	return &SearchTask{
		viewQueryClient: StandaloneQueryClient(node),
		baseTask: baseTask{
			MetaCache: node.GetMetaCache(),
		},
		ctx:       ctx,
		Condition: NewTaskCondition(ctx),
		SearchRequest: &internalpb.SearchRequest{
			Base: commonpbutil.NewMsgBase(
				commonpbutil.WithMsgType(commonpb.MsgType_Search),
				commonpbutil.WithSourceID(paramtable.GetNodeID()),
			),
			ReqID:              paramtable.GetNodeID(),
			IsTopkReduce:       optimizedSearch,
			IsRecallEvaluation: isRecallEvaluation,
		},
		request: request,
	}
}

func (t *SearchTask) ResultSchema() *schemapb.CollectionSchema {
	if t.response == nil || t.response.Binding == nil {
		return nil
	}
	return t.response.Binding.ReadSchema
}

// NewHybridSearchTask constructs a search task for a HybridSearchRequest. Unlike
// ConvertHybridSearchToSearch followed by NewSearchTask, it keeps each
// sub-request's function_score so the sub-search plan can apply it. It also
// returns the converted SearchRequest the task runs.
func NewHybridSearchTask(ctx context.Context, node taskmodel.TaskNode, sched *scheduler.TaskScheduler, request *milvuspb.HybridSearchRequest, optimizedSearch bool, tr *timerecord.TimeRecorder) (*SearchTask, *milvuspb.SearchRequest) {
	searchRequest, subSearches := convertHybridSearch(request)
	task := NewSearchTask(ctx, node, sched, searchRequest, optimizedSearch, false, tr)
	task.hybridSubSearches = subSearches
	return task, searchRequest
}

// hybridSubFunctionScore returns the function_score of the HybridSearch
// sub-request that sub-search[index] was converted from.
func (t *SearchTask) hybridSubFunctionScore(index int, subReq *milvuspb.SubSearchRequest) (*schemapb.FunctionScore, error) {
	if t.hybridSubSearches == nil {
		return nil, nil
	}
	if len(t.hybridSubSearches) != len(t.request.GetSubReqs()) || t.hybridSubSearches[index].request != subReq {
		// Both come from one pass over HybridSearchRequest.requests; a mismatch
		// means something rebuilt SubReqs after conversion.
		return nil, merr.WrapErrServiceInternalMsg(
			"sub-search[%d] is not paired with its hybrid search sub-request", index)
	}
	functionScore := t.hybridSubSearches[index].functionScore
	if len(functionScore.GetFunctions()) == 0 {
		// An empty function_score was a no-op before sub-request boost was
		// supported. Keep it a no-op so clients that send an empty message
		// instead of omitting the field keep working.
		return nil, nil
	}
	return functionScore, nil
}

func (t *SearchTask) Result() *milvuspb.SearchResults {
	return t.result
}

func (t *SearchTask) StorageCost() segcore.StorageCost {
	if t.response == nil {
		return segcore.StorageCost{}
	}
	return t.response.ScanCost
}

func (t *SearchTask) RelatedDataSize() int64 {
	if t.response == nil {
		return 0
	}
	return t.response.RelatedDataSize
}

func (t *SearchTask) CanSkipAllocTimestamp() bool { return true }

// Run creates a new task and condition for each admission. The outer call
// waits for readiness and retry backoff without occupying a queue slot.
func (t *SearchTask) Run(ctx context.Context, enqueue func(context.Context, *SearchTask) error) error {
	if err := t.PreExecute(ctx); err != nil {
		return err
	}
	t.input.Admission = queryclient.AdmissionFunc(func(ctx context.Context, run func(context.Context) error) error {
		ctx, finish := extension.BeginDQLAttempt(ctx)
		defer finish()
		task := &SearchTask{
			baseTask: baseTask{MetaCache: t.GetMetaCache()}, ctx: ctx, Condition: NewTaskCondition(ctx),
			SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Search}}, request: t.request,
		}
		task.run = func(ctx context.Context) error {
			t.SearchRequest = &internalpb.SearchRequest{Base: &commonpb.MsgBase{MsgID: task.ID()}}
			err := t.runAttempt(ctx, run)
			task.Discarded = t.Discarded
			task.SearchRequest, task.response, task.result = t.SearchRequest, t.response, t.result
			return err
		}
		return enqueue(ctx, task)
	})
	return t.Execute(ctx)
}

func (t *SearchTask) runAttempt(ctx context.Context, run func(context.Context) error) error {
	t.response, t.scanned, t.result = nil, nil, nil
	t.Discarded = frame.DiscardedSearchPages{}
	defer func() {
		if t.collectFeatures {
			t.features.HitAll()
			if t.scanned != nil {
				remote := t.scanned.ScanCost.ScannedRemoteBytes
				if t.response != nil {
					remote = t.response.ScanCost.ScannedRemoteBytes
				}
				recordExecFeatures(true, t.scanned.FeatureBits, remote)
			}
			// The optimized attempt, fallback and recall share one logical
			// request. Only the first admission asks workers to collect bits.
			t.input.CollectFeatureBits = false
			t.input.Observer.OnParsedExpr = nil
			t.collectFeatures = false
		}
	}()
	return run(ctx)
}

func (t *SearchTask) PreExecute(ctx context.Context) (err error) {
	if t.run != nil {
		return nil
	}
	t.collectFeatures = t.countFeatures && featureusage.Enabled()
	defer func() {
		if err != nil && t.collectFeatures {
			t.features.HitAll()
		}
	}()
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.IsAdvanced = len(t.request.GetSubReqs()) > 0
	collectSearchRequestFeatures(t.request, t.featureSink())
	// The request-level key scan, once. On the hybrid path this list is the
	// rank_params, where group_size, strict_group_size and rank_group_scorer
	// live; on the plain path it is the search params themselves.
	scope := scopeSearch
	if t.IsAdvanced {
		scope = scopeHybridRequest
	}
	collectSearchParamKeyFeatures(t.request.GetSearchParams(), scope, t.featureSink())
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Search-PreExecute")
	defer sp.End()

	t.input, err = t.unpackSearch(ctx)
	if err != nil {
		return err
	}
	t.input.CollectReadUsage = t.GetCollectSearchReadUsage()
	t.input.CollectFeatureBits = t.collectFeatures
	t.input.MessageID = t.ID
	t.observeSearch(ctx)
	return nil
}

func (t *SearchTask) unpackSearch(ctx context.Context) (*queryclient.SearchRequest, error) {
	req := t.request
	if err := common.CheckNamespaceUnsupported(req.Namespace); err != nil {
		return nil, err
	}
	if len(req.GetSubReqs()) > defaultMaxSearchRequest {
		return nil, merr.WrapErrParameterInvalidMsg("maximum of ann search requests is %d", defaultMaxSearchRequest)
	}
	for _, sub := range req.GetSubReqs() {
		if sub == nil {
			return nil, merr.WrapErrParameterInvalidMsg("nil sub-search request")
		}
		if err := common.CheckNamespaceUnsupported(sub.Namespace); err != nil {
			return nil, err
		}
	}
	kv := req.GetSearchParams()
	ignore, err := isIgnoreGrowing(kv)
	if err != nil {
		return nil, err
	}
	input := &queryclient.SearchRequest{
		ReadRequest: queryclient.ReadRequest{
			DBName: req.GetDbName(), CollectionName: req.GetCollectionName(),
			PartitionNames: req.GetPartitionNames(), OutputFields: req.GetOutputFields(),
			Time: queryclient.TimeSpec{ConsistencySpec: queryclient.ConsistencySpec{
				Level: req.GetConsistencyLevel(), UseDefaultConsistency: req.GetUseDefaultConsistency(), GuaranteeTimestamp: req.GetGuaranteeTimestamp(),
			}},
			Wire: queryclient.WireOptions{TimeFields: parseTimeFields(kv), NotReturnAllMeta: req.GetNotReturnAllMeta()},
		},
		SubSearchRequest: queryclient.SubSearchRequest{
			Filter:  queryclient.Filter{Expr: req.GetDsl(), TemplateValues: req.GetExprTemplateValues()},
			DSLType: req.GetDslType(), NQ: req.GetNq(), PlaceholderGroup: req.GetPlaceholderGroup(), IgnoreGrowing: ignore,
			FunctionScore: req.GetFunctionScore(), FunctionChains: req.GetFunctionChains(),
		},
		IDs: req.GetIds(), SearchAgg: req.GetSearchAggregation(), AllowOptimizedSearch: t.GetIsTopkReduce(),
	}
	input.Username, _ = GetCurUserFromContext(ctx)
	input.Timezone, _ = funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, kv)
	trace, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(PipelineTraceKey, kv)
	input.TraceEnabled = strings.EqualFold(trace, "true")
	if h := req.GetHighlighter(); h != nil {
		input.Highlight = &queryclient.HighlightRequest{Type: h.GetType(), Params: funcutil.KeyValuePair2Map(h.GetParams())}
	}
	hybrid := len(req.GetSubReqs()) > 0
	if hybrid && typeutil.GetSizeOfIDs(req.GetIds()) > 0 {
		return nil, merr.WrapErrParameterInvalidMsg("search by IDs is not supported for hybrid search")
	}
	if err = queryclient.UnpackSearchOptions(input, kv, hybrid); err != nil {
		return nil, err
	}
	if hybrid && len(input.FunctionChains) == 0 && input.FunctionScore == nil {
		collectLegacyRankStrategy(kv, t.featureSink())
	}
	for i, sub := range req.GetSubReqs() {
		score, err := t.hybridSubFunctionScore(i, sub)
		if err != nil {
			return nil, err
		}
		collectFunctionChainFeatures(sub.GetFunctionChains(), t.featureSink())
		collectFunctionScoreFeatures(score, t.featureSink())
		collectSearchParamKeyFeatures(sub.GetSearchParams(), scopeHybridSub, t.featureSink())
		subIgnore := ignore
		if !ignore {
			subIgnore, err = isIgnoreGrowing(sub.GetSearchParams())
			if err != nil {
				return nil, err
			}
		}
		path := queryclient.SubSearchRequest{
			Filter:  queryclient.Filter{Expr: sub.GetDsl(), TemplateValues: sub.GetExprTemplateValues()},
			DSLType: sub.GetDslType(), NQ: sub.GetNq(), PlaceholderGroup: sub.GetPlaceholderGroup(), IgnoreGrowing: subIgnore,
			FunctionChains: sub.GetFunctionChains(), FunctionScore: score,
		}
		if err = queryclient.UnpackSubSearchOptions(&path, sub.GetSearchParams(), input.TopK+input.Offset); err != nil {
			return nil, err
		}
		input.SubRequests = append(input.SubRequests, path)
	}
	return input, nil
}

func (t *SearchTask) observeSearch(ctx context.Context) {
	node, db, collection := paramtable.GetStringNodeID(), t.input.DBName, t.input.CollectionName
	label := metrics.SearchLabel
	if t.IsAdvanced {
		label = metrics.HybridSearchLabel
	}
	var reduceStart time.Time
	var retried, insufficient, recalled bool
	families := 0
	t.input.Observer = queryclient.SearchObserver{
		OnParsedExpr: exprFeatureObserver(t.featureSink()),
		OnParse: func(elapsed time.Duration, err error, values map[string]*schemapb.TemplateValue) {
			state := metrics.SuccessLabel
			if err != nil {
				state = metrics.FailLabel
			} else {
				collectExprTemplateFeatures(values, t.featureSink())
			}
			metrics.ProxyParseExpressionLatency.WithLabelValues(node, "search", state).Observe(float64(elapsed.Microseconds()) / 1000)
		},
		OnProjection: func(schema *schemaInfo, dynamic, fields []string) {
			collectOutputFieldFeatures(dynamic, fields, schema, t.featureSink())
		},
		OnPath: func(path queryclient.SearchPathInfo) {
			info := path.Plan
			collectSearchInfoFeatures(path.Iterator, path.RangeSearch, info.GetGroupByFieldId(), info.GetSearchIteratorV2Info() != nil, path.IterativeFilter, t.featureSink())
			collectSearchParamUnits(info.GetSearchParams(), path.RequestedLimit, t.unitSink())
			families |= collectSubSearchUnits(path.Schema, info.GetQueryFieldId(), path.Placeholder, path.NQ, t.unitSink())
			if typeutil.IsFieldSparseFloatVector(path.Schema, info.GetQueryFieldId()) {
				metrics.ProxySearchSparseNumNonZeros.WithLabelValues(node, db, collection, label, strconv.FormatInt(info.GetQueryFieldId(), 10)).
					Observe(float64(typeutil.EstimateSparseVectorNNZFromPlaceholderGroup(path.PlaceholderGroup, int(path.NQ))))
			}
		},
		OnCompiled: func(b *frame.ReadBinding, r *internalpb.SearchRequest, infos []*planpb.QueryInfo) {
			if t.scanned == nil || !r.IsRecallEvaluation {
				t.SearchRequest = r
			}
			if t.scanned != nil {
				// Fallback and recall reuse the parsed request and feature tally.
				return
			}
			accesslog.SetActualConsistencyLevel(ctx, b.ConsistencyLevel)
			if t.collectFeatures {
				if r.IsAdvanced {
					collectHybridShape(len(r.SubReqs), families, t.featureSink())
				}
				t.units.HitAll()
			}
			logSearchPlaceholders(ctx, mlog.With(mlog.Int64("collID", b.CollectionID), mlog.String("collName", collection)), t.request, infos)
		},
		OnScanned: func(meta frame.ExecutionMeta) {
			if t.scanned == nil {
				t.scanned = &meta
			}
			reduceStart = time.Now()
		},
		OnReport: func(_ context.Context, report frame.ExecutionReport) {
			t.Discarded = report.Discarded
			// The report includes events before a view refresh. Count each
			// event once, including a fallback that ultimately fails.
			if report.FallbackTriggered && !retried {
				metrics.ProxyRetrySearchCount.WithLabelValues(node, label, db, collection).Inc()
				retried = true
			}
			if report.FallbackInsufficient && !insufficient {
				metrics.ProxyRetrySearchResultInsufficientCount.WithLabelValues(node, label, db, collection).Inc()
				insufficient = true
			}
			if report.RecallEvaluated && !recalled {
				metrics.ProxyRecallSearchCount.WithLabelValues(node, label, db, collection).Inc()
				recalled = true
			}
			if r := report.Response; r != nil {
				// Scheduler metrics use the physical ANN page, before PK expansion.
				t.response, t.result = r, r.Result
			}
		},
		OnTrace: func(ctx context.Context, name string, ids []dag.NodeID, values []any) {
			trace := newPipelineTrace(true)
			for i, id := range ids {
				trace.traceOutput(id, values[i])
			}
			trace.LogIfEnabled(ctx, name)
		},
	}
	t.input.Wire.OnReduced = func() {
		metrics.ProxyReduceResultLatency.WithLabelValues(node, metrics.SearchLabel).Observe(float64(time.Since(reduceStart).Microseconds()) / 1000)
	}
}

func (t *SearchTask) Execute(ctx context.Context) error {
	if t.run != nil {
		return t.run(ctx)
	}
	if t.viewQueryClient == nil {
		return merr.WrapErrServiceInternalMsg("view query client is not initialized")
	}
	run := func(ctx context.Context) error {
		response, err := t.viewQueryClient.Search(ctx, t.input)
		if err == nil {
			t.response, t.result = response, response.Result
		}
		return err
	}
	if t.input.Admission == nil {
		return t.runAttempt(ctx, run)
	}
	return run(ctx)
}

func (t *SearchTask) PostExecute(context.Context) error { return nil }

func (t *SearchTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *SearchTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *SearchTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *SearchTask) Name() string {
	return taskmodel.SearchTaskName
}

func (t *SearchTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *SearchTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *SearchTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *SearchTask) SetTs(ts Timestamp) {
	t.Base.Timestamp = ts
}

func (t *SearchTask) OnEnqueue() error {
	t.Base = commonpbutil.NewMsgBase()
	t.Base.MsgType = commonpb.MsgType_Search
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}
