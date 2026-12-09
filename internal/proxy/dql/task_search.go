package dql

import (
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/fieldvalidator"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/search_agg"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/function/rerank"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	SearchLevelKey = "level"

	// requeryThreshold is the estimated threshold for the size of the search results.
	// If the number of estimated search results exceeds this threshold,
	// a second query request will be initiated to retrieve output fields data.
	// In this case, the first search will not return any output field from QueryNodes.
	requeryThreshold = 0.5 * 1024 * 1024
	radiusKey        = "radius"
	rangeFilterKey   = "range_filter"
)

// type requery func(span trace.Span, ids *schemapb.IDs, outputFields []string) (*milvuspb.QueryResults, error)

type SearchTask struct {
	baseTask
	Condition
	ctx context.Context
	*internalpb.SearchRequest
	preAllocFactor float64 // Shared by retries and Hybrid sub-searches for this request.

	result  *milvuspb.SearchResults
	request *milvuspb.SearchRequest

	tr                     *timerecord.TimeRecorder
	collectionName         string
	resolvedDBName         string
	resolvedCollectionName string
	schema                 *schemaInfo
	needRequery            bool
	// features accumulates this request's counters during PreExecute and is
	// flushed once when it returns. A hybrid search parses every sub-request,
	// and Proxy.Search can run the whole task again for the un-optimized retry,
	// the recall-evaluation ground truth and a retry.Handle re-entry; marking
	// into a set and flushing once is what keeps "how many requests used X"
	// equal to the number of user requests rather than the number of task runs.
	features featureusage.FeatureSet
	// units is the per-subrequest counterpart of features: the search
	// parameter distributions and the retrieval kind count once per ANN
	// subrequest. Flushed with features.
	units featureusage.Tally
	// collectFeatures is decided once, at the top of PreExecute: counting is on
	// for the process and this is the first task built for the user request.
	// When it is false, featureSink returns nil and every collect hook returns
	// on its first line, so a request that will not be counted pays for no
	// parameter scan, no expression walk and no JSON decode.
	collectFeatures bool
	// countFeatures is set only on the first task built for a user request, so
	// the repeat runs above add nothing.
	countFeatures          bool
	partitionKeyMode       bool
	partitionKeyIsolation  bool
	largeTopKEnabled       bool
	enableMaterializedView bool
	mustUsePartitionKey    bool
	resultSizeInsufficient bool
	isTopkReduce           bool
	isRecallEvaluation     bool
	// planOnly marks a task that runs PreExecute only, never Execute.
	// PreExecute then skips embedding the query text through the
	// collection's model provider; a new PreExecute step that calls a query
	// node or a model provider must check it too. The hybrid path does not:
	// ExplainSearch, the only setter, rejects sub-requests up front.
	planOnly bool

	translatedOutputFields []string
	userOutputFields       []string
	userDynamicFields      []string
	outputProjection       *outputProjection
	virtualColumnStash     *virtualColumnStash
	highlighter            Highlighter
	resultBuf              *typeutil.ConcurrentSet[*internalpb.SearchResults]
	reducedResult          *milvuspb.SearchResults
	reducedScoreInfo       searchScoreInfo
	reducedSubResults      []*milvuspb.SearchResults
	reducedSubScoreInfos   []searchScoreInfo
	reducedFeatureBits     uint64

	partitionIDsSet *typeutil.ConcurrentSet[UniqueID]

	node            taskmodel.TaskNode
	sched           *scheduler.TaskScheduler
	viewQueryClient queryclient.Client
	queryViewPlans  []queryclient.ShardPlan
	physicalHits    *queryclient.SearchHitMaterialization
	queryChannelsTs map[string]Timestamp
	queryInfos      []*planpb.QueryInfo
	relatedDataSize int64

	// Rerank configuration metadata (nil means no rerank)
	rerankMeta rerankMeta
	rankParams *rankParams

	// Order by fields for sorting results
	orderByFields []OrderByField

	resolvedTimezoneStr string

	isIterator bool
	// we always remove pk field from output fields, as search result already contains pk field.
	// if the user explicitly set pk field in output fields, we add it back to the result.
	userRequestedPkFieldExplicitly bool

	storageCost  segcore.StorageCost
	traceEnabled bool

	aggCtx *search_agg.SearchAggregationContext

	// Old SDK sent only singular group_by_field; output must downgrade plural→singular.
	legacyGroupByWire bool

	hybridSubSearchInfos []hybridSubSearchInfo
	// hybridSubSearchBoosted marks the sub-requests whose plan has Boost
	// scorers: segcore rewrites their scores, so their raw distance is read
	// from the $distance column.
	hybridSubSearchBoosted []bool
	hybridElementLevel     bool
	// searchElementLevel is set for a single-vector Search that matches by
	// element: a plain vector searched on a vector sub-field of a struct
	// array. Segcore decides the same way, see ParsePlaceholderGroup.
	searchElementLevel bool
	// hybridSubSearches carries each HybridSearch sub-request's function_score
	// next to the converted sub-search. Nil for tasks not built from a
	// HybridSearchRequest.
	hybridSubSearches []hybridSubSearch
}

// NewSearchTask constructs a search task. Only request-specific inputs are
// taken from the caller; the host node and its dependencies are derived from
// the taskmodel.TaskNode contract and paramtable, so the root package does not
// need to reach into the task's private fields.
// SetCountFeatures marks the first task built for a user request. Retries,
// the un-optimized fallback and the recall-evaluation ground-truth run build
// further tasks for the same request and leave it false, so one user request
// moves each feature counter at most once.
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

func NewSearchTask(ctx context.Context, node taskmodel.TaskNode, sched *scheduler.TaskScheduler, request *milvuspb.SearchRequest, optimizedSearch bool, isRecallEvaluation bool, tr *timerecord.TimeRecorder) *SearchTask {
	return &SearchTask{
		viewQueryClient: viewQueryClientFromNode(node),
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
		request:                request,
		tr:                     tr,
		node:                   node,
		sched:                  sched,
		enableMaterializedView: paramtable.Get().CommonCfg.EnableMaterializedView.GetAsBool(),
		mustUsePartitionKey:    paramtable.Get().ProxyCfg.MustUsePartitionKey.GetAsBool(),
	}
}

// ResultSchema returns the schema bound to this execution.
func (t *SearchTask) ResultSchema() *schemapb.CollectionSchema {
	if t.schema == nil {
		return nil
	}
	return t.schema.CollectionSchema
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

// validateHybridSubFunctionScore checks the function_score set on one
// HybridSearch sub-request. Only boost is supported there: it is applied to the
// sub-search hits on the QueryNode before fusion. Other rerankers would be
// dropped, because the proxy reranks with the top-level ranker only.
func validateHybridSubFunctionScore(index int, functionScore *schemapb.FunctionScore, subReq *milvuspb.SubSearchRequest, topLevel *schemapb.FunctionScore) error {
	for i, function := range functionScore.GetFunctions() {
		if function == nil {
			return merr.WrapErrParameterInvalidMsg(
				"sub-search[%d] function_score function[%d] is nil", index, i)
		}
		if name := rerank.GetRerankName(function); name != rerank.BoostName {
			return merr.WrapErrParameterInvalidMsg(
				"sub-search[%d] function_score only supports the boost reranker, got %q; set fusion and other rerankers in the top-level function_score", index, name)
		}
	}
	// QueryNode requires boost scorers and querynode_function_chains to be
	// mutually exclusive within one plan.
	if len(subReq.GetFunctionChains()) > 0 {
		return merr.WrapErrParameterInvalidMsg(
			"sub-search[%d] function_score cannot be used with function_chains", index)
	}
	// A boost in the top-level function_score is applied to every sub-search.
	// There is no defined order for applying it together with a sub-request's
	// own boost, so reject the combination.
	for _, function := range topLevel.GetFunctions() {
		if function != nil && rerank.GetRerankName(function) == rerank.BoostName {
			return merr.WrapErrParameterInvalidMsg(
				"sub-search[%d] function_score cannot be used when the top-level function_score contains a boost function", index)
		}
	}
	return nil
}

// Result returns the search result after execution.
func (t *SearchTask) Result() *milvuspb.SearchResults {
	return t.result
}

// StorageCost returns the storage cost reported by the last execution.
func (t *SearchTask) StorageCost() segcore.StorageCost {
	return t.storageCost
}

// RelatedDataSize returns the related data size reported by the last execution.
func (t *SearchTask) RelatedDataSize() int64 {
	return t.relatedDataSize
}

// ResultSizeInsufficient reports whether the result was truncated because the
// requested top-k could not fit in the configured result size window.
func (t *SearchTask) ResultSizeInsufficient() bool {
	return t.resultSizeInsufficient
}

// IsTopkReduce reports whether the search ran in top-k reduce mode.
func (t *SearchTask) IsTopkReduce() bool {
	return t.isTopkReduce
}

// IsRecallEvaluation reports whether the search ran in recall-evaluation mode.
func (t *SearchTask) IsRecallEvaluation() bool {
	return t.isRecallEvaluation
}

func (t *SearchTask) CanSkipAllocTimestamp() bool {
	guarantee := t.request.GetGuaranteeTimestamp()
	if IsSearchIteratorRequest(t.request) {
		// Only the first iterator page uses BeginTs as its fixed BarrierMVCC.
		return guarantee != 0
	}
	if guarantee != 0 && !t.request.GetUseDefaultConsistency() {
		return true
	}
	return canSkipTimestampForTTL(t.ctx, t.GetMetaCache(), t.request)
}

// IsSearchIteratorRequest identifies searches that need a fixed iterator snapshot.
func IsSearchIteratorRequest(req *milvuspb.SearchRequest) bool {
	// Hybrid searches use the top-level parameters for ranking.
	return len(req.GetSubReqs()) == 0 && isSearchIterator(req.GetSearchParams())
}

func (t *SearchTask) PreExecute(ctx context.Context) (retErr error) {
	// Flushed however PreExecute ends: a request the Proxy rejects still asked
	// for the feature, which is what the counters record, and the parse that
	// marks a feature can be the very step that fails. countFeatures is what
	// keeps a repeat run of the same user request from counting again.
	t.collectFeatures = t.countFeatures && featureusage.Enabled()
	if t.collectFeatures {
		defer t.features.HitAll()
		// The shape units (ef, nprobe, limit, nq, retrieval) are recorded at
		// different steps of the parse, so a rejected request would leave
		// them disagreeing with each other; they are flushed only for a
		// request that went through.
		defer func() {
			if retErr == nil {
				t.units.HitAll()
			}
		}()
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

	t.Base.MsgType = commonpb.MsgType_Search
	t.Base.SourceID = paramtable.GetNodeID()

	collectionName := t.request.CollectionName
	t.collectionName = collectionName
	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.request.GetDbName(), collectionName)
	if err != nil { // err is not nil if collection not exists
		return err
	}

	t.DbID = 0 // todo
	t.CollectionID = collID
	log := mlog.With(mlog.Int64("collID", collID), mlog.String("collName", collectionName))

	collectionInfo, err2 := t.GetMetaCache().GetCollectionInfo(ctx, t.request.GetDbName(), collectionName, t.CollectionID)
	if err2 != nil {
		log.Warn(ctx, "Proxy::SearchTask::PreExecute failed to GetCollectionInfo from cache",
			mlog.String("collectionName", collectionName), mlog.Int64("collectionID", t.CollectionID), mlog.Err(err2))
		return err2
	}
	t.schema = collectionInfo.Schema
	t.SchemaVersion = t.schema.GetVersion()
	if !typeutil.HasVectorField(t.schema.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg("collection %s has no vector field, search is not supported", collectionName)
	}
	if err := ValidateTextStorageV3Enabled(t.schema.CollectionSchema); err != nil {
		return err
	}
	if err := ValidateNoBlobField(t.schema.CollectionSchema); err != nil {
		return err
	}
	t.largeTopKEnabled = collectionInfo.QueryMode == common.QueryModeLargeTopK
	t.partitionKeyIsolation = collectionInfo.PartitionKeyIsolation
	t.resolvedDBName = collectionInfo.DBName
	t.resolvedCollectionName = collectionInfo.Schema.GetName()

	t.partitionKeyMode = t.schema.IsPartitionKeyCollection()
	if err := common.CheckNamespaceUnsupported(t.request.Namespace); err != nil {
		return err
	}
	for _, subReq := range t.request.GetSubReqs() {
		if subReq != nil {
			if err := common.CheckNamespaceUnsupported(subReq.Namespace); err != nil {
				return err
			}
		}
	}
	if t.partitionKeyMode && len(t.request.GetPartitionNames()) != 0 {
		return merr.WrapErrParameterInvalidMsg("not support manually specifying the partition names if partition key mode is used")
	}
	if t.mustUsePartitionKey && !t.partitionKeyMode {
		return merr.WrapErrAsInputError(merr.WrapErrParameterInvalidMsg("must use partition key in the search request " +
			"because the mustUsePartitionKey config is true"))
	}

	if !t.partitionKeyMode && len(t.request.GetPartitionNames()) > 0 {
		// translate partition name to partition ids. Use regex-pattern to match partition name.
		t.PartitionIDs, err = GetPartitionIDs(ctx, t.GetMetaCache(), t.request.GetDbName(), collectionName, t.request.GetPartitionNames())
		if err != nil {
			log.Warn(ctx, "failed to get partition ids", mlog.Err(err))
			return err
		}
	}

	var aggs []agg.LogicalAggregate
	binding, err := bindOutputFields(t.request.OutputFields, t.schema, true)
	if binding != nil {
		t.translatedOutputFields, t.userOutputFields, t.userDynamicFields, aggs, t.userRequestedPkFieldExplicitly = binding.resultFieldNames, binding.userOutputFields, binding.userDynamicFields, binding.aggregates, binding.userRequestedPkFieldExplicitly
		t.outputProjection = binding.projection
	}
	collectOutputFieldFeatures(t.userDynamicFields, t.translatedOutputFields, t.schema, t.featureSink())
	if err != nil {
		log.Warn(ctx, "translate output fields failed", mlog.Err(err), mlog.FieldSchema(t.schema.CollectionSchema))
		return err
	}
	if len(aggs) > 0 {
		log.Warn(ctx, "aggregates are not supported in search request", mlog.Strings("aggregates", lo.Map(aggs, func(agg agg.LogicalAggregate, _ int) string { return agg.OriginalName() })))
		return merr.WrapErrParameterInvalidMsg("aggregates are not supported in search request")
	}
	log.Debug(ctx, "translate output fields",
		mlog.Strings("output fields", t.translatedOutputFields))

	if t.GetIsAdvanced() {
		if len(t.request.GetSubReqs()) > defaultMaxSearchRequest {
			return merr.WrapErrParameterInvalidMsg("maximum of ann search requests is %d", defaultMaxSearchRequest)
		}
	}

	nq, err := t.checkNq(ctx)
	if err != nil {
		log.Info(ctx, "failed to check nq", mlog.Err(err))
		return err
	}
	t.Nq = nq

	if t.IgnoreGrowing, err = isIgnoreGrowing(t.request.SearchParams); err != nil {
		return err
	}

	outputFieldIDs, err := getOutputFieldIDs(t.schema, t.translatedOutputFields)
	if err != nil {
		log.Info(ctx, "fail to get output field ids", mlog.Err(err))
		return err
	}
	t.OutputFieldsId = outputFieldIDs

	// Currently, we get vectors by requery. Once we support getting vectors from search,
	// searches with small result size could no longer need requery.
	traceVal, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(PipelineTraceKey, t.request.GetSearchParams())
	t.traceEnabled = strings.EqualFold(traceVal, "true")
	timezone, err := resolveTimezone(ctx, t.request.GetSearchParams(), collectionInfo)
	if err != nil {
		return err
	}
	t.resolvedTimezoneStr = timezone
	// initSearchAggregation must run before init{,Advanced}SearchRequest so
	// that t.SearchRequest.GroupByFieldIds and t.aggCtx are populated before
	// queryInfo is built and captured — otherwise queryInfo.GroupByFieldIds
	// stays empty at reduce stage and DerivedTopK/DerivedGroupSize overrides
	// are skipped.
	if err = t.initSearchAggregation(); err != nil {
		log.Debug(ctx, "init search aggregation failed", mlog.Err(err))
		return err
	}

	if t.GetIsAdvanced() {
		err = t.initAdvancedSearchRequest(ctx)
	} else {
		err = t.initSearchRequest(ctx)
	}
	if err != nil {
		log.Debug(ctx, "init search request failed", mlog.Err(err))
		return err
	}
	if err = t.validateVirtualColumns(); err != nil {
		log.Debug(ctx, "virtual column is not available for the request", mlog.Err(err))
		return err
	}

	guaranteeTs := t.request.GetGuaranteeTimestamp()
	var consistencyLevel commonpb.ConsistencyLevel
	useDefaultConsistency := t.request.GetUseDefaultConsistency()
	if useDefaultConsistency {
		consistencyLevel = collectionInfo.ConsistencyLevel
		guaranteeTs = ParseGuaranteeTsFromConsistency(guaranteeTs, t.BeginTs(), consistencyLevel)
	} else {
		consistencyLevel = t.request.GetConsistencyLevel()
		// Compatibility logic, parse guarantee timestamp
		if consistencyLevel == 0 && guaranteeTs > 0 {
			guaranteeTs = parseGuaranteeTs(guaranteeTs, t.BeginTs())
		} else {
			// parse from guarantee timestamp and user input consistency level
			guaranteeTs = ParseGuaranteeTsFromConsistency(guaranteeTs, t.BeginTs(), consistencyLevel)
		}
	}

	// update actual consistency level
	accesslog.SetActualConsistencyLevel(ctx, consistencyLevel)

	// use collection schema updated timestamp if it's greater than calculate guarantee timestamp
	// this make query view updated happens before new read request happens
	// see also schema change design
	if collectionInfo.UpdateTimestamp > guaranteeTs {
		guaranteeTs = collectionInfo.UpdateTimestamp
	}

	t.GuaranteeTimestamp = guaranteeTs
	t.ConsistencyLevel = consistencyLevel
	if t.isIterator {
		if t.request.GetGuaranteeTimestamp() > 0 {
			t.MvccTimestamp = t.request.GetGuaranteeTimestamp()
		} else {
			// Choose one snapshot before any shard executes, including the
			// first page. Every retry and subsequent page retains this value.
			t.MvccTimestamp = t.BeginTs()
		}
		if t.MvccTimestamp != 0 {
			t.GuaranteeTimestamp = t.MvccTimestamp
		}
	}
	t.IsIterator = t.isIterator

	if deadline, ok := t.TraceCtx().Deadline(); ok {
		t.TimeoutTimestamp = tsoutil.ComposeTSByTime(deadline)
	}

	// Set username of this search request for feature like task scheduling.
	if username, _ := GetCurUserFromContext(ctx); username != "" {
		t.Username = username
	}

	ttlTimestamp := t.BeginTs()
	if t.isIterator && t.MvccTimestamp != 0 {
		ttlTimestamp = t.MvccTimestamp
	}
	// Extract physical time for entity-level TTL (issue #47413)
	physicalTimeMs, _ := tsoutil.ParseHybridTs(ttlTimestamp)
	t.EntityTtlPhysicalTime = uint64(physicalTimeMs * 1000)

	if collectionInfo.CollectionTTL != 0 {
		physicalTime := tsoutil.PhysicalTime(ttlTimestamp)
		expireTime := physicalTime.Add(-time.Duration(collectionInfo.CollectionTTL))
		t.CollectionTtlTimestamps = tsoutil.ComposeTSByTime(expireTime)
		// preventing overflow, abort
		if t.CollectionTtlTimestamps > ttlTimestamp {
			return merr.WrapErrServiceInternalMsg("ttl timestamp overflow, base timestamp: %d, ttl duration %v", ttlTimestamp, collectionInfo.CollectionTTL)
		}
	}

	t.resultBuf = typeutil.NewConcurrentSet[*internalpb.SearchResults]()
	if t.GetCollectSearchReadUsage() {
		if t.aggCtx != nil {
			t.SearchReadFieldIds = append(t.SearchReadFieldIds, t.aggCtx.ReadFieldIDs()...)
		}
		for _, order := range t.orderByFields {
			t.SearchReadFieldIds = append(t.SearchReadFieldIds, order.FieldID)
		}
	}

	if err = ValidateTask(t); err != nil {
		return err
	}

	log.Debug(ctx, "search PreExecute done.",
		mlog.Uint64("guarantee_ts", guaranteeTs),
		mlog.Bool("use_default_consistency", useDefaultConsistency),
		mlog.Any("consistency level", consistencyLevel),
		mlog.Uint64("timeout_ts", t.GetTimeoutTimestamp()),
		mlog.Uint64("collection_ttl_timestamps", t.CollectionTtlTimestamps),
		mlog.Uint64("entity_ttl_physical_time", t.EntityTtlPhysicalTime))
	return nil
}

func (t *SearchTask) checkNq(ctx context.Context) (int64, error) {
	var nq int64
	if t.GetIsAdvanced() {
		// In the context of Advanced Search, it is essential to verify that the number of vectors
		// for each individual search, denoted as nq, remains consistent.
		nq = t.request.GetNq()
		for _, req := range t.request.GetSubReqs() {
			subNq, err := getNqFromSubSearch(req)
			if err != nil {
				return 0, err
			}
			req.Nq = subNq
			if nq == 0 {
				nq = subNq
				continue
			}
			if subNq != nq {
				err = merr.WrapErrParameterInvalid(nq, subNq, "sub search request nq should be the same")
				return 0, err
			}
		}
		t.request.Nq = nq
	} else {
		var err error
		nq, err = getNq(t.request)
		if err != nil {
			return 0, err
		}
		t.request.Nq = nq
	}

	// Check if nq is valid:
	// https://milvus.io/docs/limitations.md
	if err := validateNQLimit(nq); err != nil {
		return 0, merr.WrapErrParameterInvalidMsg("%s [%d] is invalid, %v", NQKey, nq, err)
	}
	return nq, nil
}

func (t *SearchTask) initSearchAggregation() error {
	spec := t.request.GetSearchAggregation()
	if spec == nil {
		t.aggCtx = nil
		t.GroupByFieldIds = nil
		return nil
	}

	if t.GetIsAdvanced() {
		return merr.WrapErrParameterInvalidMsg("search aggregation is not supported for hybrid search")
	}

	// An aggregation response is built from buckets, not from rows, so a
	// virtual column has no value to return.
	if t.outputProjection != nil && len(t.outputProjection.virtualItems) > 0 {
		return merr.WrapErrParameterInvalidMsg("virtual column %s is not available with search_aggregation", t.outputProjection.virtualItems[0].name)
	}

	if t.request.GetHighlighter() != nil {
		return merr.WrapErrParameterInvalidMsg("highlighter and search_aggregation cannot be used simultaneously")
	}

	if groupByField, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldKey, t.request.GetSearchParams()); ok && strings.TrimSpace(groupByField) != "" {
		return merr.WrapErrParameterInvalidMsg("group_by_field and search_aggregation cannot be used simultaneously")
	}
	if groupByFields, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldsKey, t.request.GetSearchParams()); ok && strings.TrimSpace(groupByFields) != "" {
		return merr.WrapErrParameterInvalidMsg("group_by_fields and search_aggregation cannot be used simultaneously")
	}

	aggCtx, err := search_agg.BuildSearchAggregationContext(spec, t.schema.CollectionSchema, t.GetNq())
	if err != nil {
		return err
	}

	t.GroupByFieldIds = aggCtx.AllGroupByFieldIDs()
	for _, fieldID := range t.GetOutputFieldsId() {
		aggCtx.UserOutputFieldIDs[fieldID] = struct{}{}
	}

	// Append metric source / top_hits sort fields to OutputFieldsId so segcore
	// writes them into fields_data. Group-by fields are delivered separately
	// via SearchResultData.group_by_field_values and must NOT be appended here.
	if extra := aggCtx.ExtraOutputFieldIDs(); len(extra) > 0 {
		outputSet := typeutil.NewSet[int64](t.GetOutputFieldsId()...)
		outputSet.Insert(extra...)
		t.OutputFieldsId = outputSet.Collect()
	}

	t.aggCtx = aggCtx
	return nil
}

func (t *SearchTask) validatePartitionKeyIsolation(plan *planpb.PlanNode) error {
	if !t.partitionKeyIsolation {
		return nil
	}
	expr, err := exprutil.ParseExprFromPlan(plan)
	if err != nil {
		mlog.Warn(t.ctx, "failed to parse expr from plan when validating partition key isolation", mlog.Err(err))
		return err
	}
	return exprutil.ValidatePartitionKeyIsolation(expr)
}

func setQueryInfoIfMvEnable(queryInfo *planpb.QueryInfo, t *SearchTask) error {
	if t.enableMaterializedView {
		partitionKeyFieldSchema, err := typeutil.GetPartitionKeyFieldSchema(t.schema.CollectionSchema)
		if err != nil {
			mlog.Warn(t.ctx, "failed to get partition key field schema", mlog.Err(err))
			return err
		}
		if typeutil.IsFieldDataTypeSupportMaterializedView(partitionKeyFieldSchema) {
			if t.partitionKeyIsolation {
				queryInfo.Hints = "disable"
			}
			queryInfo.MaterializedViewInvolved = true
		} else {
			return merr.WrapErrParameterInvalidMsg("partition key field data type is not supported in materialized view")
		}
	}
	return nil
}

func (t *SearchTask) initAdvancedSearchRequest(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "init advanced search request")
	defer sp.End()
	t.partitionIDsSet = typeutil.NewConcurrentSet[UniqueID]()
	log := mlog.With(mlog.Int64("collID", t.GetCollectionID()), mlog.String("collName", t.collectionName))

	// Old SDK hybrid callers pass only singular group_by_field; output must
	// downgrade plural→singular the same way the non-advanced path does.
	_, hasGroupByField := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldKey, t.request.GetSearchParams())
	_, hasGroupByFields := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldsKey, t.request.GetSearchParams())
	t.legacyGroupByWire = hasGroupByField && !hasGroupByFields && t.request.GetSearchAggregation() == nil

	var err error
	var filterPlanSize int64
	// Every hybrid sub-request is part of one client request. Share the parser's
	// pre-materialization occurrence/decoded-memory budget across all of them;
	// the serialized-plan gate below also shares one filterPlanSize budget.
	membershipPreflightBudget := planparserv2.NewMembershipPreflightBudget()
	t.rerankMeta, err = selectHybridRerankMeta(t.request, t.schema)
	if err != nil {
		return err
	}
	// Only the legacy branch carries a rank_params strategy; function_chains and
	// function_score return earlier in selectHybridRerankMeta.
	if len(t.request.GetFunctionChains()) == 0 && t.request.GetFunctionScore() == nil {
		collectLegacyRankStrategy(t.request.GetSearchParams(), t.featureSink())
	}

	allFields := typeutil.GetAllFieldSchemas(t.schema.CollectionSchema)
	vectorOutputFields := lo.Filter(allFields, func(field *schemapb.FieldSchema, _ int) bool {
		return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsVectorType(field.GetDataType())
	})
	// TEXT type output fields need requery since TEXT data is stored as LOB references
	textOutputFields := lo.Filter(allFields, func(field *schemapb.FieldSchema, _ int) bool {
		return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsTextType(field.GetDataType())
	})

	if t.rankParams, err = parseRankParams(t.request.GetSearchParams(), t.schema.CollectionSchema, t.largeTopKEnabled); err != nil {
		log.Error(ctx, "parseRankParams failed", mlog.Err(err))
		return err
	}

	// Parse order_by_fields from main search params
	if t.orderByFields, err = parseOrderByFields(t.request.GetSearchParams(), t.schema.CollectionSchema, t.outputProjection); err != nil {
		log.Error(ctx, "parseOrderByFields failed", mlog.Err(err))
		return err
	}
	outerIndexHint, err := parseIndexHintParams(t.request.GetSearchParams())
	if err != nil {
		return err
	}
	subIndexHints := make([]parsedIndexHint, len(t.request.GetSubReqs()))
	for i, subReq := range t.request.GetSubReqs() {
		subIndexHints[i], err = parseIndexHintParams(subReq.GetSearchParams())
		if err != nil {
			return err
		}
	}

	// order_by is not supported for hybrid search
	if len(t.orderByFields) > 0 {
		return merr.WrapErrParameterInvalidMsg("order_by is not supported for hybrid search")
	}

	switch strings.ToLower(paramtable.Get().CommonCfg.HybridSearchRequeryPolicy.GetValue()) {
	case "always":
		t.needRequery = true
	case "outputvector":
		// hybrid group by not support non-requery due to pk-group by field binding not guaranteed
		// TEXT fields also need requery since data is stored as LOB references
		t.needRequery = len(vectorOutputFields) > 0 || len(textOutputFields) > 0 || t.rankParams.GetGroupByFieldId() >= 0
	case "outputfields":
		fallthrough
	default:
		t.needRequery = len(t.request.GetOutputFields()) > 0
	}
	t.needRequery = t.needRequery || (t.rerankMeta != nil && len(t.rerankMeta.GetInputFieldNames()) > 0)

	t.SubReqs = make([]*internalpb.SubSearchRequest, len(t.request.GetSubReqs()))
	t.queryInfos = make([]*planpb.QueryInfo, len(t.request.GetSubReqs()))
	t.hybridSubSearchInfos = make([]hybridSubSearchInfo, len(t.request.GetSubReqs()))
	t.hybridSubSearchBoosted = make([]bool, len(t.request.GetSubReqs()))
	t.hybridElementLevel = false
	queryFieldIDs := []int64{}
	// families collects the retrieval families of the subrequests; the
	// combination is marked once the loop has seen them all.
	families := 0
	hintRes := newHintResolver(t.schema.CollectionSchema)
	for index, subReq := range t.request.GetSubReqs() {
		// A subrequest's own chains (L0/L1 stages) are the one place a chain
		// is not on the top-level request, which collectSearchRequestFeatures
		// already covered.
		collectFunctionChainFeatures(subReq.GetFunctionChains(), t.featureSink())
		l2Chains, querynodeFunctionChains, err := splitFunctionChainsByStage(subReq.GetFunctionChains())
		if err != nil {
			return merr.Wrapf(err, "sub-search[%d] function chains", index)
		}
		if len(l2Chains) > 0 {
			return merr.WrapErrParameterInvalidMsg(
				"sub-search[%d] function chains only support L0 and L1 stages", index)
		}
		// The sub-search plan takes its boost scorers from the sub-request's
		// own function_score when set, otherwise from the top-level one.
		planFunctionScore := t.request.GetFunctionScore()
		subFunctionScore, err := t.hybridSubFunctionScore(index, subReq)
		if err != nil {
			return err
		}
		if subFunctionScore != nil {
			if err := validateHybridSubFunctionScore(index, subFunctionScore, subReq, t.request.GetFunctionScore()); err != nil {
				return err
			}
			collectFunctionScoreFeatures(subFunctionScore, t.featureSink())
			planFunctionScore = subFunctionScore
		}
		// For hybrid search, order_by_fields comes from main search params, not sub-search params
		plan, queryInfo, offset, subIsIterator, _, searchType, err := t.tryGeneratePlan(
			subReq.GetSearchParams(),
			subReq.GetDsl(),
			subReq.GetExprTemplateValues(),
			membershipPreflightBudget,
			planFunctionScore,
			planFunctionScore != nil || len(querynodeFunctionChains) > 0,
		)
		if err != nil {
			return err
		}
		if err := hintRes.applyHybridSubSearch(
			ctx,
			t.node,
			t.GetCollectionID(),
			plan,
			outerIndexHint,
			subIndexHints[index],
			effectiveFilterHint(queryInfo.GetHints(), queryInfo.GetSearchParams()),
		); err != nil {
			return err
		}
		collectIndexHintFeatures(plan, t.featureSink())
		if queryInfo.GetSearchIteratorV2Info() != nil {
			return merr.WrapErrParameterInvalid("", "",
				"search iterator v2 is not supported for hybrid search")
		}
		t.hybridSubSearchBoosted[index] = len(plan.GetScorers()) > 0

		convertedPlaceholder, placeholderType, err := t.convertPlaceholderIfNeeded(subReq.GetPlaceholderGroup(), queryInfo.GetQueryFieldId())
		if err != nil {
			return err
		}
		families |= collectSubSearchUnits(t.schema.CollectionSchema, queryInfo.GetQueryFieldId(), placeholderType, subReq.GetNq(), t.unitSink())
		if err := validateElementFilterVectorSearch(plan, t.schema.CollectionSchema, queryInfo.GetQueryFieldId(), placeholderType); err != nil {
			return err
		}

		subSearchInfo := classifyHybridSubSearch(t.schema.CollectionSchema, queryInfo.GetQueryFieldId(), placeholderType)
		annsField := typeutil.GetField(t.schema.CollectionSchema, queryInfo.GetQueryFieldId())
		if err := validateElementNullableVectorArraySearch(annsField, placeholderType); err != nil {
			return err
		}
		collapseConfig, elementScopeProvided, sanitizedSearchParams, err := parseAndRemoveElementScope(queryInfo.GetSearchParams())
		if err != nil {
			return err
		}
		if elementScopeProvided {
			if subSearchInfo.Kind != hybridSubSearchStructElement {
				return merr.WrapErrParameterInvalidMsg("%s is only supported for element-level search on struct array vector sub-fields", elementScopeKey)
			}
			if err := validateElementCollapseMetricType(collapseConfig, resolveElementCollapseMetricType(queryInfo.GetMetricType(), annsField)); err != nil {
				return err
			}
			queryInfo.SearchParams = sanitizedSearchParams
			subSearchInfo.ElementScopeProvided = true
			subSearchInfo.Collapse = collapseConfig
		}

		// ArrayOfVector hybrid validation is kind-specific: embedding-list
		// rejects range/iterator here, element-level rejects legacy iterator
		// here, and group-by is validated after same-struct inference below.

		// Hybrid search only supports plain top-K on ArrayOfVector fields. Both
		// element-level and embedding-list searches reject advanced controls here.
		if annsField != nil && annsField.GetDataType() == schemapb.DataType_ArrayOfVector {
			isStructElementSubSearch := subSearchInfo.Kind == hybridSubSearchStructElement
			isStructEmbListSubSearch := subSearchInfo.Kind == hybridSubSearchStructEmbList
			if isStructElementSubSearch || isStructEmbListSubSearch {
				searchKind := "element-level"
				if isStructEmbListSubSearch {
					searchKind = "embedding-list"
				}
				if isStructEmbListSubSearch && gjson.Get(queryInfo.GetSearchParams(), radiusKey).Exists() {
					return merr.WrapErrParameterInvalid("", "",
						"range search is not supported for vector array ("+searchKind+") fields in hybrid search, fieldName:"+annsField.GetName())
				}
				if subIsIterator {
					return merr.WrapErrParameterInvalid("", "",
						"search iterator is not supported for vector array ("+searchKind+") fields in hybrid search, fieldName:"+annsField.GetName())
				}
			}
		}
		t.hybridSubSearchInfos[index] = subSearchInfo

		ignoreGrowing := t.IgnoreGrowing
		if !ignoreGrowing {
			// fetch ignore_growing from sub search param if not set in search request
			if ignoreGrowing, err = isIgnoreGrowing(subReq.GetSearchParams()); err != nil {
				return err
			}
		}

		internalSubReq := &internalpb.SubSearchRequest{
			Dsl:                subReq.GetDsl(),
			PlaceholderGroup:   subReq.GetPlaceholderGroup(),
			DslType:            subReq.GetDslType(),
			SerializedExprPlan: nil,
			Nq:                 subReq.GetNq(),
			PartitionIDs:       nil,
			Topk:               queryInfo.GetTopk(),
			Offset:             offset,
			MetricType:         queryInfo.GetMetricType(),
			GroupByFieldId:     t.rankParams.GetGroupByFieldId(),
			GroupSize:          max(queryInfo.GetGroupSize(), queryInfo.GetMaxGroupSize()),
			IgnoreGrowing:      ignoreGrowing,
			SearchType:         searchType,
		}

		// set analyzer name for sub search
		if analyzer, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(AnalyzerKey, subReq.GetSearchParams()); ok {
			internalSubReq.AnalyzerName = analyzer
		}

		internalSubReq.FieldId = queryInfo.GetQueryFieldId()

		queryFieldIDs = append(queryFieldIDs, internalSubReq.FieldId)
		// set PartitionIDs for sub search
		if t.partitionKeyMode {
			// isolation has tighter constraint, check first
			if err := t.validatePartitionKeyIsolation(plan); err != nil {
				return err
			}
			mvErr := setQueryInfoIfMvEnable(queryInfo, t)
			if mvErr != nil {
				return mvErr
			}
			partitionIDs, err2 := t.tryParsePartitionIDsFromPlan(plan)
			if err2 != nil {
				return err2
			}
			if len(partitionIDs) > 0 {
				internalSubReq.PartitionIDs = partitionIDs
				t.partitionIDsSet.Upsert(partitionIDs...)
			}
		} else {
			internalSubReq.PartitionIDs = t.GetPartitionIDs()
		}

		var rerankInputFieldIDs []int64
		if t.rerankMeta != nil {
			rerankInputFieldIDs = t.rerankMeta.GetInputFieldIDs()
		}
		if t.needRequery {
			plan.OutputFieldIds = rerankInputFieldIDs
		} else {
			primaryFieldSchema, err := t.schema.GetPkField()
			if err != nil {
				return err
			}
			allFieldIDs := typeutil.NewSet(t.OutputFieldsId...)
			allFieldIDs.Insert(rerankInputFieldIDs...)
			allFieldIDs.Insert(primaryFieldSchema.FieldID)
			plan.OutputFieldIds = allFieldIDs.Collect()
			plan.DynamicFields = t.userDynamicFields
		}
		plan.DynamicFields = rerankDynamicFields(plan.DynamicFields, t.rerankMeta)
		// The scores of a hybrid result come from the fusion, so $distance is
		// never the final Scores.
		t.outputProjection.configureSearch(t.needRequery, false)
		plan.ProjectionItems = t.outputProjection.planItems(true)
		t.attachQueryNodeFunctionChains(plan, querynodeFunctionChains)

		internalSubReq.SerializedExprPlan, filterPlanSize, err = MarshalPlanWithMembershipFilterSizeLimit(plan, filterPlanSize)
		if err != nil {
			return err
		}
		if typeutil.IsFieldSparseFloatVector(t.schema.CollectionSchema, internalSubReq.FieldId) {
			metrics.ProxySearchSparseNumNonZeros.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), t.request.GetDbName(), t.collectionName, metrics.HybridSearchLabel, strconv.FormatInt(internalSubReq.FieldId, 10)).Observe(float64(typeutil.EstimateSparseVectorNNZFromPlaceholderGroup(internalSubReq.PlaceholderGroup, int(internalSubReq.GetNq()))))
		}
		internalSubReq.PlaceholderGroup = convertedPlaceholder
		t.SubReqs[index] = internalSubReq
		t.queryInfos[index] = queryInfo
		log.Debug(ctx, "proxy init search request",
			mlog.Int64s("plan.OutputFieldIds", plan.GetOutputFieldIds()),
			mlog.Stringer("plan", planparserv2.RedactPlanForLog(plan))) // may be very large if a large term is passed; membership blobs are redacted.
	}
	if err := hintRes.validateHybridOuterInherited(ctx, t.node, t.GetCollectionID(), outerIndexHint); err != nil {
		return err
	}
	collectHybridShape(len(t.request.GetSubReqs()), families, t.featureSink())

	t.hybridElementLevel = inferElementLevelHybrid(t.hybridSubSearchInfos)
	if err := t.validateHybridArrayOfVectorGroupBy(); err != nil {
		return err
	}
	for index, info := range t.hybridSubSearchInfos {
		if t.hybridElementLevel && info.ElementScopeProvided {
			return merr.WrapErrParameterInvalidMsg("%s is not allowed for same-struct element-level hybrid search", elementScopeKey)
		}
		if !t.hybridElementLevel && info.Kind == hybridSubSearchStructElement && !info.ElementScopeProvided {
			t.hybridSubSearchInfos[index].Collapse = defaultElementCollapseConfig()
		}
	}

	if embedding.HasNonBM25AndMinHashFunctions(t.schema.Functions, queryFieldIDs) {
		ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-AdvancedSearch-call-function-udf")
		defer sp.End()
		exec, err := embedding.NewFunctionExecutor(t.schema.CollectionSchema, nil, &models.ModelExtraInfo{ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), DBName: t.request.GetDbName()})
		if err != nil {
			return err
		}
		sp.AddEvent("Create-function-udf")
		if err := exec.ProcessSearch(ctx, t.SearchRequest); err != nil {
			return err
		}
		sp.AddEvent("Call-function-udf")
		for _, subReq := range t.SubReqs {
			// Only subrequests on a function output field were rewritten; the
			// others keep the placeholders validated during conversion.
			if !embedding.HasNonBM25AndMinHashFunctions(t.schema.Functions, []int64{subReq.GetFieldId()}) {
				continue
			}
			if err := t.validateFunctionOutputDimensions(subReq.GetPlaceholderGroup(), subReq.GetFieldId()); err != nil {
				return err
			}
		}
	}

	t.GroupByFieldId = t.rankParams.GetGroupByFieldId()
	t.GroupByFieldIds = t.rankParams.GetGroupByFieldIds()
	t.GroupSize = t.rankParams.GetGroupSize()

	if t.partitionKeyMode {
		t.PartitionIDs = t.partitionIDsSet.Collect()
	}

	logSearchPlaceholders(ctx, log, t.request, t.queryInfos)

	return nil
}

func (t *SearchTask) validateHybridArrayOfVectorGroupBy() error {
	groupByFieldIDs := t.rankParams.GetGroupByFieldIds()
	if len(groupByFieldIDs) == 0 {
		return nil
	}

	fieldName := func(index int) string {
		if index >= 0 && index < len(t.queryInfos) {
			if field := typeutil.GetField(t.schema.CollectionSchema, t.queryInfos[index].GetQueryFieldId()); field != nil {
				return field.GetName()
			}
		}
		return ""
	}

	hasStructElementSubSearch := false
	for index, info := range t.hybridSubSearchInfos {
		switch info.Kind {
		case hybridSubSearchStructEmbList:
			return merr.WrapErrParameterInvalid("", "",
				"group by search is not supported for vector array (embedding-list) fields in hybrid search, fieldName:"+fieldName(index))
		case hybridSubSearchStructElement:
			hasStructElementSubSearch = true
			if !t.hybridElementLevel {
				return merr.WrapErrParameterInvalid("", "",
					"group by search is only supported for same-struct element-level vector array fields in hybrid search, fieldName:"+fieldName(index))
			}
		}
	}
	if !hasStructElementSubSearch {
		return nil
	}

	pkField, err := t.schema.GetPkField()
	if err != nil {
		return err
	}
	if len(groupByFieldIDs) != 1 || pkField == nil || groupByFieldIDs[0] != pkField.GetFieldID() {
		return merr.WrapErrParameterInvalid("", "",
			"only group by primary key is supported for same-struct element-level vector array fields in hybrid search")
	}
	return nil
}

func (t *SearchTask) fillResult() {
	limit := t.GetTopk() - t.GetOffset()
	resultSizeInsufficient := false
	if t.aggCtx == nil {
		for _, topk := range t.result.Results.Topks {
			if topk < limit {
				resultSizeInsufficient = true
				break
			}
		}
	}
	t.resultSizeInsufficient = resultSizeInsufficient
	t.result.CollectionName = t.collectionName
}

func (t *SearchTask) getBM25SearchTexts(placeholder []byte) ([]string, error) {
	pb := &commonpb.PlaceholderGroup{}
	if err := proto.Unmarshal(placeholder, pb); err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("failed to unmarshal BM25 search placeholder group: %v", err)
	}

	if len(pb.Placeholders) != 1 || len(pb.Placeholders[0].Values) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("please provide varchar/text for BM25 Function based search")
	}

	holder := pb.Placeholders[0]
	if holder.Type != commonpb.PlaceholderType_VarChar {
		return nil, merr.WrapErrParameterInvalidMsg("please provide varchar/text for BM25 Function based search, got %s", holder.Type.String())
	}

	texts := funcutil.GetVarCharFromPlaceholder(holder)
	return texts, nil
}

func (t *SearchTask) createLexicalHighlighter(highlighter *commonpb.Highlighter, metricType string, annsField int64, placeholder []byte, analyzerName string) error {
	h, err := NewLexicalHighlighter(highlighter)
	if err != nil {
		return err
	}
	t.highlighter = h
	if h.highlightSearch {
		if metricType != metric.BM25 {
			return merr.WrapErrParameterInvalidMsg(`Search highlight only support with metric type "BM25" but was: %s`, t.GetMetricType())
		}
		function, ok := getBM25FunctionOfAnnsField(annsField, t.schema.GetFunctions())
		if !ok {
			return merr.WrapErrServiceInternal(`Search with highlight failed, input field of BM25 annsField not found`)
		}
		fieldId := function.InputFieldIds[0]
		fieldName := function.InputFieldNames[0]
		// set bm25 search text as highlight search texts
		texts, err := t.getBM25SearchTexts(placeholder)
		if err != nil {
			return err
		}
		err = h.addTaskWithSearchText(t.schema, fieldId, fieldName, analyzerName, texts)
		if err != nil {
			return err
		}
	}
	return h.initHighlightQueries(t, analyzerName)
}

func (t *SearchTask) addHighlightTask(highlighter *commonpb.Highlighter, metricType string, annsField int64, placeholder []byte, analyzerName string) error {
	if highlighter == nil {
		return nil
	}

	switch highlighter.GetType() {
	case commonpb.HighlightType_Lexical:
		return t.createLexicalHighlighter(highlighter, metricType, annsField, placeholder, analyzerName)
	case commonpb.HighlightType_Semantic:
		h, err := newSemanticHighlighter(t, &models.ModelExtraInfo{ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), DBName: t.request.GetDbName()})
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("Create SemanticHighlight failed: %v ", err)
		}
		t.highlighter = h
		return nil
	default:
		return merr.WrapErrParameterInvalidMsg("unsupported highlight type: %v", highlighter.GetType())
	}
}

func (t *SearchTask) initSearchRequest(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "init search request")
	defer sp.End()

	log := mlog.With(mlog.Int64("collID", t.GetCollectionID()), mlog.String("collName", t.collectionName))

	// Old SDK: group_by_field only, no group_by_fields, no agg → output as singular.
	_, hasGroupByField := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldKey, t.request.GetSearchParams())
	_, hasGroupByFields := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldsKey, t.request.GetSearchParams())
	t.legacyGroupByWire = hasGroupByField && !hasGroupByFields && t.request.GetSearchAggregation() == nil

	plan, queryInfo, offset, isIterator, orderByFields, searchType, err := t.tryGeneratePlan(
		t.request.GetSearchParams(),
		t.request.GetDsl(),
		t.request.GetExprTemplateValues(),
		nil,
		t.request.GetFunctionScore(),
		hasFunctionRerank(t.request),
	)
	if err != nil {
		return err
	}
	t.orderByFields = orderByFields

	t.SearchType = searchType

	if err := validateFunctionChainSearchRequest(t.request, false); err != nil {
		return err
	}
	var querynodeFunctionChains []*schemapb.FunctionChain
	if len(t.request.GetFunctionChains()) > 0 {
		l2Chains, qnChains, err := splitFunctionChainsByStage(t.request.GetFunctionChains())
		if err != nil {
			return err
		}
		if len(l2Chains) > 0 {
			meta, err := newFunctionChainRerankMeta(l2Chains, t.schema)
			if err != nil {
				return err
			}
			t.rerankMeta = meta
		}
		querynodeFunctionChains = qnChains

		if hasFunctionChainStage(qnChains, schemapb.FunctionChainStage_FunctionChainStageL1Rerank) && t.aggCtx != nil {
			return merr.WrapErrParameterInvalidMsg("L1 function chain is not supported with search_aggregation")
		}
	} else if t.request.FunctionScore != nil {
		t.rerankMeta, err = newRerankMeta(t.schema.CollectionSchema, t.request.FunctionScore)
		if err != nil {
			return err
		}
	}

	// Search iterators use the final result score to derive the ANN continuation
	// bound. Function rerank rewrites that score, so the next iterator request
	// would interpret a rerank score in the ANN metric domain.
	if isIterator && (t.rerankMeta != nil || len(querynodeFunctionChains) > 0) {
		return merr.WrapErrParameterInvalidMsg("function rerank is not supported with search iterator")
	}

	// order_by and function rerank cannot be used together
	if len(t.orderByFields) > 0 && (t.rerankMeta != nil || len(querynodeFunctionChains) > 0) {
		return merr.WrapErrParameterInvalidMsg("order_by and function rerank cannot be used together: they specify conflicting sort criteria")
	}

	if analyzer, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(AnalyzerKey, t.request.GetSearchParams()); ok {
		t.AnalyzerName = analyzer
	}

	t.isIterator = isIterator
	t.Offset = offset
	if t.aggCtx != nil {
		if t.isIterator {
			return merr.WrapErrParameterInvalidMsg("search iterator is not supported with search_aggregation")
		}
		if t.Offset > 0 {
			return merr.WrapErrParameterInvalidMsg("offset is not supported with search_aggregation")
		}
	}
	t.FieldId = queryInfo.GetQueryFieldId()
	// Convert and validate query vectors before doing the remaining request setup.
	var placeholderType commonpb.PlaceholderType
	t.PlaceholderGroup, placeholderType, err = t.convertPlaceholderIfNeeded(t.request.GetPlaceholderGroup(), t.FieldId)
	if err != nil {
		return err
	}

	if err := t.addHighlightTask(t.request.GetHighlighter(), queryInfo.GetMetricType(), queryInfo.GetQueryFieldId(), t.request.GetPlaceholderGroup(), t.GetAnalyzerName()); err != nil {
		return err
	}

	// add highlight field ids to output fields id
	if t.highlighter != nil {
		t.OutputFieldsId = append(t.OutputFieldsId, t.highlighter.RequiredFieldIDs()...)
	}

	if t.partitionKeyMode {
		// isolation has tighter constraint, check first
		if err := t.validatePartitionKeyIsolation(plan); err != nil {
			return err
		}
		mvErr := setQueryInfoIfMvEnable(queryInfo, t)
		if mvErr != nil {
			return mvErr
		}
		partitionIDs, err2 := t.tryParsePartitionIDsFromPlan(plan)
		if err2 != nil {
			return err2
		}
		if len(partitionIDs) > 0 {
			t.PartitionIDs = partitionIDs
		}
	}

	if t.aggCtx != nil {
		t.needRequery = false
	} else if t.usesOrderByPipeline() {
		// ORDER BY reads sort keys for all candidates before applying offset.
		t.needRequery = true
	} else {
		allFields := typeutil.GetAllFieldSchemas(t.schema.CollectionSchema)
		vectorOutputFields := lo.Filter(allFields, func(field *schemapb.FieldSchema, _ int) bool {
			return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsVectorType(field.GetDataType())
		})
		// TEXT type output fields need requery since TEXT data is stored as LOB references
		textOutputFields := lo.Filter(allFields, func(field *schemapb.FieldSchema, _ int) bool {
			return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsTextType(field.GetDataType())
		})
		switch strings.ToLower(paramtable.Get().CommonCfg.SearchRequeryPolicy.GetValue()) {
		case "always":
			t.needRequery = true
		case "outputfields":
			t.needRequery = len(t.request.GetOutputFields()) > 0
		case "outputvector":
			fallthrough
		default:
			t.needRequery = len(vectorOutputFields) > 0 || len(textOutputFields) > 0
		}
	}
	var rerankInputFieldIDs []int64
	if t.rerankMeta != nil {
		rerankInputFieldIDs = t.rerankMeta.GetInputFieldIDs()
	}
	if t.needRequery {
		plan.OutputFieldIds = rerankInputFieldIDs
	} else {
		primaryFieldSchema, err := t.schema.GetPkField()
		if err != nil {
			return err
		}
		allFieldIDs := typeutil.NewSet[int64](t.OutputFieldsId...)
		allFieldIDs.Insert(rerankInputFieldIDs...)
		allFieldIDs.Insert(primaryFieldSchema.FieldID)
		plan.OutputFieldIds = allFieldIDs.Collect()
		plan.DynamicFields = t.userDynamicFields
		// Merge highlight dynamic fields into plan.DynamicFields
		if t.highlighter != nil {
			highlightDynFields := t.highlighter.DynamicFieldNames()
			if len(highlightDynFields) > 0 {
				dynFieldSet := typeutil.NewSet[string](plan.DynamicFields...)
				dynFieldSet.Insert(highlightDynFields...)
				plan.DynamicFields = dynFieldSet.Collect()
			}
		}
	}
	plan.DynamicFields = rerankDynamicFields(plan.DynamicFields, t.rerankMeta)
	// $distance(x) of a single-field Search means $distance; resolve it
	// before the plan is given its projection items.
	if annsField, fieldErr := t.schema.SchemaHelper.GetFieldFromID(queryInfo.GetQueryFieldId()); fieldErr == nil {
		if err := t.outputProjection.resolveSingleSearchArguments(annsField.GetName()); err != nil {
			return err
		}
	}
	// The final Scores are the distances of the vector search unless a
	// rerank, a Boost scorer in the plan (it runs in segcore and leaves no
	// rerank on the proxy), a score-writing function chain or an aggregation
	// produces them. order_by does not change that: it moves the scores with
	// the rows (orderByOperator.reorderResults).
	scoresAreDistances := t.rerankMeta == nil && t.request.GetFunctionScore() == nil && len(plan.GetScorers()) == 0 &&
		t.aggCtx == nil && !chain.QueryNodeChainsWriteScore(t.request.GetFunctionChains())
	// The order_by pipeline always requeries, whatever the requery policy says.
	t.outputProjection.configureSearch(t.needRequery || len(t.orderByFields) > 0, scoresAreDistances)
	plan.ProjectionItems = t.outputProjection.planItems(true)
	t.attachQueryNodeFunctionChains(plan, querynodeFunctionChains)

	// Propagate agg-path overrides into queryInfo BEFORE plan serialization so
	// segcore sees the derived topK / groupSize and plural GroupByFieldIds.
	// strict_group_size is forced true: aggregation metrics need each top-K
	// group filled to groupSize for meaningful sample sizes.
	// Non-destructive: only overwrite queryInfo.GroupByFieldIds when aggCtx
	// populated t.SearchRequest.GroupByFieldIds. Non-agg plural group_by path
	// relies on parseSearchInfo having stamped it from the search_params
	// keyword; blind copy of an empty slice would clobber that.
	if ids := t.GetGroupByFieldIds(); len(ids) > 0 {
		queryInfo.GroupByFieldIds = ids
	}
	if t.aggCtx != nil {
		t.SearchType = internalpb.SearchType_DEFAULT
		t.Topk = t.aggCtx.DerivedTopK
		t.GroupSize = t.aggCtx.DerivedGroupSize
		queryInfo.Topk = t.aggCtx.DerivedTopK
		queryInfo.GroupSize = t.aggCtx.DerivedGroupSize
		queryInfo.StrictGroupSize = true
	}

	t.SerializedExprPlan, _, err = MarshalPlanWithMembershipFilterSizeLimit(plan, 0)
	if err != nil {
		return err
	}
	t.PkFilter = checkSegmentFilter(plan)
	if typeutil.IsFieldSparseFloatVector(t.schema.CollectionSchema, t.FieldId) {
		metrics.ProxySearchSparseNumNonZeros.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), t.request.GetDbName(), t.collectionName, metrics.SearchLabel, strconv.FormatInt(t.FieldId, 10)).Observe(float64(typeutil.EstimateSparseVectorNNZFromPlaceholderGroup(t.request.GetPlaceholderGroup(), int(t.request.GetNq()))))
	}
	collectSubSearchUnits(t.schema.CollectionSchema, t.FieldId, placeholderType, t.request.GetNq(), t.unitSink())
	t.searchElementLevel = classifyHybridSubSearch(t.schema.CollectionSchema, t.FieldId, placeholderType).Kind == hybridSubSearchStructElement
	if err := validateElementFilterVectorSearch(plan, t.schema.CollectionSchema, t.FieldId, placeholderType); err != nil {
		return err
	}

	// For ArrayOfVector fields, the placeholder type decides the search semantics:
	// - Element-level (plain vector placeholder): behaves like a normal single-vector
	//   search; supports range search, search iterator v2, and group by primary key.
	// - Embedding-list-level (multi-search-multi): does not support range search,
	//   iterator, or group by (other than the PK case above).
	annsField := typeutil.GetField(t.schema.CollectionSchema, t.FieldId)
	if annsField != nil && annsField.GetDataType() == schemapb.DataType_ArrayOfVector {
		if err := validateElementNullableVectorArraySearch(annsField, placeholderType); err != nil {
			return err
		}
		isEmbList := isEmbeddingListPlaceholderType(placeholderType)

		if isEmbList {
			if gjson.Get(queryInfo.GetSearchParams(), radiusKey).Exists() {
				return merr.WrapErrParameterInvalid("", "",
					"range search is not supported for multi-search-multi on embedding list fields")
			}
			if t.isIterator {
				return merr.WrapErrParameterInvalid("", "",
					"search iterator is not supported for multi-search-multi on embedding list fields")
			}
		} else if t.isIterator && queryInfo.GetSearchIteratorV2Info() == nil {
			return merr.WrapErrParameterInvalid("", "",
				"legacy search iterator is not supported for element-level search; use search iterator v2")
		}

		groupByFieldIDs := queryInfo.GetGroupByFieldIds()
		if len(groupByFieldIDs) == 0 && queryInfo.GetGroupByFieldId() > 0 {
			groupByFieldIDs = []int64{queryInfo.GetGroupByFieldId()}
		}
		if len(groupByFieldIDs) > 0 {
			if isEmbList {
				return merr.WrapErrParameterInvalid("", "",
					"group by is not supported for multi-search-multi on embedding list fields")
			}
			pkField, _ := t.schema.GetPkField()
			for _, groupByFieldID := range groupByFieldIDs {
				if pkField == nil || groupByFieldID != pkField.GetFieldID() {
					return merr.WrapErrParameterInvalid("", "",
						"only group by primary key is supported for element-level search")
				}
			}
		}
	}

	t.Topk = queryInfo.GetTopk()
	t.MetricType = queryInfo.GetMetricType()

	t.queryInfos = append(t.queryInfos, queryInfo)
	t.DslType = commonpb.DslType_BoolExprV1
	t.GroupByFieldId = queryInfo.GroupByFieldId
	t.GroupByFieldIds = queryInfo.GroupByFieldIds
	t.GroupSize = queryInfo.GroupSize
	if !t.planOnly && embedding.HasNonBM25AndMinHashFunctions(t.schema.Functions, []int64{queryInfo.GetQueryFieldId()}) {
		ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Search-call-function-udf")
		defer sp.End()
		exec, err := embedding.NewFunctionExecutor(t.schema.CollectionSchema, nil, &models.ModelExtraInfo{ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), DBName: t.request.GetDbName()})
		if err != nil {
			return err
		}
		sp.AddEvent("Create-function-udf")
		if err := exec.ProcessSearch(ctx, t.SearchRequest); err != nil {
			return err
		}
		sp.AddEvent("Call-function-udf")
		if err := t.validateFunctionOutputDimensions(t.PlaceholderGroup, t.FieldId); err != nil {
			return err
		}
	}

	logSearchPlaceholders(ctx, log, t.request, t.queryInfos)
	log.Debug(ctx, "proxy init search request",
		mlog.Int64s("plan.OutputFieldIds", plan.GetOutputFieldIds()),
		mlog.Stringer("plan", planparserv2.RedactPlanForLog(plan))) // may be very large if a large term is passed; membership blobs are redacted.

	return nil
}

// attachQueryNodeFunctionChains forwards the timezone only to plans with
// L0/L1 chains. Hybrid sub-searches make this decision independently.
func (t *SearchTask) attachQueryNodeFunctionChains(plan *planpb.PlanNode, chains []*schemapb.FunctionChain) {
	if len(chains) == 0 {
		return
	}
	plan.QuerynodeFunctionChains = chains
	if plan.PlanOptions == nil {
		plan.PlanOptions = &planpb.PlanOption{}
	}
	plan.PlanOptions.ResolvedTimezone = t.resolvedTimezoneStr
}

// rerankDynamicFields keeps hidden L2 inputs in the materialized dynamic
// root for ordinary Search and each Hybrid sub-search. Empty DynamicFields
// already fetches the whole root; userOutputFields still owns client projection.
func rerankDynamicFields(dynamic []string, meta rerankMeta) []string {
	if len(dynamic) == 0 || meta == nil || meta.GetInputPlan() == nil {
		return dynamic
	}
	inputPlan := meta.GetInputPlan()
	fields := typeutil.NewSet[string](dynamic...)
	for _, input := range inputPlan.Inputs {
		if input.FieldName == common.MetaFieldName && len(input.NestedPath) > 0 {
			fields.Insert(input.NestedPath[0])
		}
	}
	return fields.Collect()
}

// convertPlaceholderIfNeeded converts fp32 vectors to fp16/bf16 if the target field uses lower precision.
// Returns converted bytes and the original placeholder type (before any conversion).
func (t *SearchTask) convertPlaceholderIfNeeded(phgBytes []byte, fieldID int64) ([]byte, commonpb.PlaceholderType, error) {
	field, err := t.getSearchFieldSchema(fieldID)
	if err != nil {
		return nil, commonpb.PlaceholderType_None, err
	}
	return ConvertPlaceholderGroup(phgBytes, field)
}

func (t *SearchTask) validateFunctionOutputDimensions(phgBytes []byte, fieldID int64) error {
	field, err := t.getSearchFieldSchema(fieldID)
	if err != nil {
		return err
	}
	return validatePlaceholderGroupDimensions(phgBytes, field, merr.WrapErrFunctionFailedMsg)
}

func (t *SearchTask) getSearchFieldSchema(fieldID int64) (*schemapb.FieldSchema, error) {
	if t.schema == nil || t.schema.CollectionSchema == nil {
		return nil, merr.WrapErrServiceInternalMsg("collection schema is unavailable for search field %d", fieldID)
	}

	field := typeutil.GetFieldByID(t.schema.CollectionSchema, fieldID)
	if field == nil {
		return nil, merr.WrapErrServiceInternalMsg(
			"search field %d not found in collection schema %q", fieldID, t.schema.GetName())
	}
	return field, nil
}

func (t *SearchTask) tryGeneratePlan(
	params []*commonpb.KeyValuePair,
	dsl string,
	exprTemplateValues map[string]*schemapb.TemplateValue,
	membershipBudget *planparserv2.MembershipPreflightBudget,
	functionScore *schemapb.FunctionScore,
	functionRerank bool,
) (*planpb.PlanNode, *planpb.QueryInfo, int64, bool, []OrderByField, internalpb.SearchType, error) {
	annsFieldName, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(AnnsFieldKey, params)
	if !ok || len(annsFieldName) == 0 {
		vecFields := typeutil.GetVectorFieldSchemas(t.schema.CollectionSchema)
		if len(vecFields) == 0 {
			return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, merr.WrapErrParameterInvalidMsg(AnnsFieldKey + " not found in schema")
		}

		if enableMultipleVectorFields && len(vecFields) > 1 {
			return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, merr.WrapErrParameterInvalidMsg("multiple anns_fields exist, please specify a anns_field in search_params")
		}
		annsFieldName = vecFields[0].Name
	}
	searchInfo, err := parseSearchInfo(params, t.schema.CollectionSchema, t.rankParams, t.largeTopKEnabled, t.outputProjection)
	if err != nil {
		return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, err
	}
	collectSearchInfoFeatures(searchInfo.isIterator, searchInfo.isRangeSearch,
		searchInfo.planInfo.GetGroupByFieldId(), searchInfo.planInfo.GetSearchIteratorV2Info() != nil,
		t.featureSink())
	collectSearchParamUnits(searchInfo.planInfo.GetSearchParams(), searchInfo.requestedLimit, t.unitSink())
	// Only the sub-request's own keys here; PreExecute already scanned the
	// request-level list. On the plain path params is that same list, so this
	// would be a second scan of it for nothing.
	if t.IsAdvanced {
		collectSearchParamKeyFeatures(params, scopeHybridSub, t.featureSink())
	}
	if err := validateSearchHints(searchInfo.planInfo, t.featureSink()); err != nil {
		return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, err
	}
	if searchInfo.collectionID > 0 && searchInfo.collectionID != t.GetCollectionID() {
		return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, merr.WrapErrParameterInvalidMsg("collection id:%d in the request is not consistent to that in the search context,"+
			"alias or database may have been changed: %d", searchInfo.collectionID, t.GetCollectionID())
	}

	annField := typeutil.GetFieldByName(t.schema.CollectionSchema, annsFieldName)
	if searchInfo.planInfo.GetGroupByFieldId() != -1 && annField.GetDataType() == schemapb.DataType_BinaryVector {
		return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, merr.WrapErrParameterInvalidMsg("not support search_group_by operation based on binary vector column")
	}

	searchInfo.planInfo.QueryFieldId = annField.GetFieldID()

	visitorArgs := &planparserv2.ParserVisitorArgs{
		Timezone:         t.resolvedTimezoneStr,
		MembershipBudget: membershipBudget,
		OnParsedExpr:     exprFeatureObserver(t.featureSink()),
	}

	hasFilter := dsl != "" || len(exprTemplateValues) > 0
	searchType := internalpb.SearchType_DEFAULT
	// if function rerank is set, keep searchType DEFAULT; optimizations will be disabled in queryhook
	if !functionRerank {
		searchType = searchInfo.DetermineSearchType(hasFilter)
	}

	start := time.Now()
	plan, planErr := planparserv2.CreateSearchPlanArgs(t.schema.SchemaHelper, dsl, annsFieldName, searchInfo.planInfo, exprTemplateValues, functionScore, visitorArgs)
	if planErr != nil {
		mlog.Warn(t.ctx, "failed to create query plan", mlog.Err(planErr),
			mlog.Int("dsl_bytes", len(dsl)),
			mlog.String("anns field", annsFieldName), mlog.Any("query info", searchInfo.planInfo))
		metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), "search", metrics.FailLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
		return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, WrapPlanCreationError(planErr, "failed to create query plan")
	}
	// FilterOnly counts rows, while element_filter selects individual struct elements.
	if plan.GetVectorAnns().GetPredicates().GetElementFilterExpr() != nil {
		searchType = internalpb.SearchType_DEFAULT
	}
	collectExprTemplateFeatures(exprTemplateValues, t.featureSink())
	collectExecFeatureBits(plan, t.collectFeatures)
	metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), "search", metrics.SuccessLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	if !t.IsAdvanced {
		if err := applySearchIndexHint(
			t.ctx,
			t.node,
			t.GetCollectionID(),
			t.schema.CollectionSchema,
			plan,
			params,
			effectiveFilterHint(searchInfo.planInfo.GetHints(), searchInfo.planInfo.GetSearchParams()),
		); err != nil {
			return nil, nil, 0, false, nil, internalpb.SearchType_DEFAULT, err
		}
		collectIndexHintFeatures(plan, t.featureSink())
	}
	mlog.Debug(t.ctx, "create query plan",
		mlog.Int("dsl_bytes", len(dsl)),
		mlog.String("anns field", annsFieldName), mlog.Any("query info", searchInfo.planInfo))
	return plan, searchInfo.planInfo, searchInfo.offset, searchInfo.isIterator, searchInfo.orderByFields, searchType, nil
}

func (t *SearchTask) tryParsePartitionIDsFromPlan(plan *planpb.PlanNode) ([]int64, error) {
	expr, err := exprutil.ParseExprFromPlan(plan)
	if err != nil {
		mlog.Warn(t.ctx, "failed to parse expr", mlog.Err(err))
		return nil, err
	}
	partitionKeys := exprutil.ParseKeys(expr, exprutil.PartitionKey)
	hashedPartitionNames, err := AssignPartitionKeys(t.ctx, t.GetMetaCache(), t.request.GetDbName(), t.collectionName, t.schema.CollectionSchema, partitionKeys)
	if err != nil {
		mlog.Warn(t.ctx, "failed to assign partition keys", mlog.Err(err))
		return nil, err
	}

	if len(hashedPartitionNames) > 0 {
		// translate partition name to partition ids. Use regex-pattern to match partition name.
		PartitionIDs, err2 := GetPartitionIDs(t.ctx, t.GetMetaCache(), t.request.GetDbName(), t.collectionName, hashedPartitionNames)
		if err2 != nil {
			mlog.Warn(t.ctx, "failed to get partition ids", mlog.Err(err2))
			return nil, err2
		}
		return PartitionIDs, nil
	}
	return nil, nil
}

func (t *SearchTask) Execute(ctx context.Context) error {
	if t.viewQueryClient == nil {
		return merr.WrapErrServiceInternalMsg("view query client is not initialized")
	}
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Search-Execute")
	defer sp.End()
	log := mlog.WithLazy(mlog.Int64("nq", t.GetNq()))

	tr := timerecord.NewTimeRecorder(fmt.Sprintf("proxy execute search %d", t.ID()))
	defer tr.CtxElapse(ctx, "done")

	if err := t.executeByQueryView(ctx); err != nil {
		log.Warn(ctx, "search execute by query view failed", mlog.Err(err))
		return err
	}
	log.Debug(ctx, "Search Execute done.", mlog.Int64("collection", t.GetCollectionID()), mlog.Int64s("partitionIDs", t.GetPartitionIDs()))
	return nil
}

func (t *SearchTask) executeByQueryView(ctx context.Context) error {
	if t.resultBuf == nil {
		t.resultBuf = typeutil.NewConcurrentSet[*internalpb.SearchResults]()
	}

	legacy := t.viewQueryClient.Legacy()
	// Refresh applies to new requests, not retries or Hybrid sub-searches.
	enableReduceStream := !t.GetCollectSearchReadUsage() && paramtable.Get().ProxyCfg.EnableReduceStream.GetAsBool()
	reduceStreamChunkBytes := paramtable.Get().ProxyCfg.ReduceStreamChunkBytes.GetAsInt()
	t.preAllocFactor = paramtable.Get().ProxyCfg.ReduceStreamPreAllocFactor.GetAsFloat()
	searchRequest := t.SearchRequest
	if enableReduceStream && len(t.orderByFields) > 0 &&
		(t.GetGroupByFieldId() > 0 || len(t.GetGroupByFieldIds()) > 0) {
		// Batch ORDER BY reduces with offset zero. The stream would otherwise skip
		// groups in score order. Clone so final sorting still has the original offset.
		searchRequest = proto.Clone(searchRequest).(*internalpb.SearchRequest)
		searchRequest.Offset = 0
	}
	// Batch retries within each shard before returning. Streaming may fail after
	// a shard emits a Chunk, so Proxy bounds whole-request retries here.
	maxAttempts := 1
	if enableReduceStream {
		maxAttempts = max(1, legacy.MaxRetries())
	}

	var lastErr error
	var retryErrors []error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		result, err := legacy.Search(ctx, &queryclient.LegacySearchRequest{
			Req:                    searchRequest,
			BarrierMVCC:            t.MvccTimestamp,
			AllowStreaming:         enableReduceStream,
			ReduceStreamChunkBytes: reduceStreamChunkBytes,
			RetryErrors:            retryErrors,
			ReturnHitLocations:     t.aggCtx == nil && (t.needRequery || t.usesOrderByPipeline()),
		})
		if err != nil {
			if enableReduceStream && ctx.Err() != nil {
				return ctx.Err()
			}
			if enableReduceStream && viewerror.AsViewError(err).IsRetryable() {
				lastErr = err
				continue
			}
			return QueryViewLoadError(ctx, t.node, t.GetCollectionID(), t.GetPartitionIDs(), err)
		}
		if result == nil {
			return merr.WrapErrServiceInternalMsg("QueryView Search returned a nil result")
		}
		t.physicalHits = result.Hits
		if result.Stream == nil && result.SubStreams == nil {
			for _, searchResult := range result.Results {
				t.resultBuf.Insert(searchResult)
			}
			t.queryViewPlans = append([]queryclient.ShardPlan{}, result.Plans...)
			return nil
		}

		queryChannelsTs := make(map[string]uint64)
		var relatedDataSize int64
		var featureBits uint64
		var isTopkReduce, isRecallEvaluation bool
		storageCost := segcore.StorageCost{}
		metricType := t.GetMetricType()
		collectMetadata := func(r *internalpb.SearchResults) {
			featureBits |= r.GetFeatureBits()
			isTopkReduce = isTopkReduce || r.GetIsTopkReduce()
			isRecallEvaluation = isRecallEvaluation || r.GetIsRecallEvaluation()
			relatedDataSize += r.GetCostAggregation().GetTotalRelatedDataSize()
			for channel, timestamp := range r.GetChannelsMvcc() {
				queryChannelsTs[channel] = timestamp
			}
			storageCost.ScannedRemoteBytes += r.GetScannedRemoteBytes()
			storageCost.ScannedTotalBytes += r.GetScannedTotalBytes()
		}

		var reducedResult *milvuspb.SearchResults
		var reducedScoreInfo searchScoreInfo
		var reducedSubResults []*milvuspb.SearchResults
		var reducedSubScoreInfos []searchScoreInfo
		var recvErr, closeErr error
		if result.SubStreams != nil {
			reducedSubResults, reducedSubScoreInfos, recvErr = t.consumeHybridResultStreams(result.SubStreams, collectMetadata)
		} else {
			scoreInfo := newSearchScoreInfo(metricType, chain.QueryNodeChainsWriteScore(t.request.GetFunctionChains()))
			reducedResult, reducedScoreInfo, recvErr = t.consumeSearchResultStream(result.Stream, searchRequest, scoreInfo, collectMetadata)
			closeErr = result.Stream.Close()
		}
		retryable := recvErr != nil && (viewerror.AsViewError(recvErr).IsRetryable() || status.Code(recvErr) == codes.Unavailable)
		if recvErr != nil {
			if closeErr != nil {
				mlog.Warn(ctx, "failed to close Search result stream", mlog.Err(closeErr))
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if retryable {
				// Emitted output, exhausted shard retries, or shared Hybrid plans require a whole-attempt retry.
				retryErrors = append(retryErrors, recvErr)
				lastErr = recvErr
				continue
			}
			return QueryViewLoadError(ctx, t.node, t.GetCollectionID(), t.GetPartitionIDs(), recvErr)
		}
		if closeErr != nil {
			return closeErr
		}
		// Plans can change during pre-output shard retries. Read them only after Close.
		plans := result.GetPlans()
		for _, plan := range plans {
			featureBits |= queryclient.ExecutionSummaryFeatureBits(plan.ExecutionSummary)
			if _, received := queryChannelsTs[plan.ShardID.VChannel]; !received {
				queryChannelsTs[plan.ShardID.VChannel] = max(plan.Mvcc.GetGrowingTimetick(), plan.Mvcc.GetTransformingTimetick())
			}
		}

		t.reducedResult = reducedResult
		t.reducedScoreInfo = reducedScoreInfo
		t.reducedSubResults, t.reducedSubScoreInfos = reducedSubResults, reducedSubScoreInfos
		t.reducedFeatureBits = featureBits
		t.queryChannelsTs = queryChannelsTs
		t.relatedDataSize = relatedDataSize
		t.isTopkReduce = isTopkReduce
		t.isRecallEvaluation = isRecallEvaluation
		t.storageCost = storageCost
		t.queryViewPlans = append([]queryclient.ShardPlan{}, plans...)
		return nil
	}
	return QueryViewLoadError(ctx, t.node, t.GetCollectionID(), t.GetPartitionIDs(), lastErr)
}

// find the last bound based on reduced results and metric type
// only support nq == 1, for search iterator v2
func getLastBound(result *milvuspb.SearchResults, incomingLastBound *float32, metricType string) float32 {
	len := len(result.Results.Scores)
	if len > 0 && result.GetResults().GetNumQueries() == 1 {
		return result.Results.Scores[len-1]
	}
	// if no results found and incoming last bound is not nil, return it
	if incomingLastBound != nil {
		return *incomingLastBound
	}
	// if no results found and it is the first call, return the closest bound
	if metric.PositivelyRelated(metricType) {
		return math.MaxFloat32
	}
	return -math.MaxFloat32
}

// appendFinalSearchChunk appends one already-reduced, ordered CHUNK to the final unary Search response.
// It does not rank or reduce hits. It applies offset and limit per query across CHUNK boundaries,
// copies the selected result data and metadata, restores non-rewritten distances,
// and returns appended field-data bytes for maxOutputSize accounting.
func appendFinalSearchChunk(
	output *schemapb.SearchResultData,
	chunk *schemapb.SearchResultData,
	seenPerQuery []int64,
	offset int64,
	limit int64,
	initialRows int64,
	scoreInfo searchScoreInfo,
	preserveCandidates bool,
	currentSize int64,
	maxOutputSize int64,
) (int64, error) {
	if chunk.GetNumQueries() != output.GetNumQueries() {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK nq %d does not match final result nq %d", chunk.GetNumQueries(), output.GetNumQueries())
	}
	chunkTopks := chunk.GetTopks()
	if len(chunkTopks) != len(seenPerQuery) || len(chunkTopks) != len(output.Topks) {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK has %d per-query hit counts, expected %d counters and %d output counts", len(chunkTopks), len(seenPerQuery), len(output.Topks))
	}

	hitCount := typeutil.GetSizeOfIDs(chunk.GetIds())
	if len(chunk.GetScores()) != hitCount {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK score count %d does not match hit count %d", len(chunk.GetScores()), hitCount)
	}
	if chunk.GetElementIndices() != nil && len(chunk.GetElementIndices().GetData()) != hitCount {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK element index count %d does not match hit count %d", len(chunk.GetElementIndices().GetData()), hitCount)
	}

	var totalTopK, acceptedHits int64
	for q, count := range chunkTopks {
		if count < 0 {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNK contains a negative per-query hit count %d", count)
		}
		totalTopK += count
		if !preserveCandidates {
			// Only the overlap with this query's remaining page will be copied.
			skip := min(count, max(0, offset-seenPerQuery[q])) // #nosec G602 -- chunkTopks and seenPerQuery lengths are checked above.
			acceptedHits += min(count-skip, limit-output.Topks[q])
		}
	}
	if totalTopK != int64(hitCount) {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK Topks total %d does not match hit count %d", totalTopK, hitCount)
	}

	if len(output.GetOutputFields()) == 0 {
		output.OutputFields = append([]string(nil), chunk.GetOutputFields()...)
	}
	if output.GetPrimaryFieldName() == "" {
		output.PrimaryFieldName = chunk.GetPrimaryFieldName()
	}
	output.AllSearchCount += chunk.GetAllSearchCount()

	var fieldIndexComputer *typeutil.FieldDataIdxComputer
	if len(chunk.GetFieldsData()) > 0 {
		if len(output.GetFieldsData()) == 0 {
			output.FieldsData = typeutil.PrepareResultFieldData(chunk.GetFieldsData(), initialRows)
		}
		if len(output.GetFieldsData()) != len(chunk.GetFieldsData()) {
			return 0, merr.WrapErrServiceInternalMsg("Search CHUNK field count %d does not match final result field count %d", len(chunk.GetFieldsData()), len(output.GetFieldsData()))
		}
		maxRows := output.GetNumQueries() * limit
		if preserveCandidates {
			// Grouped Hybrid needs every candidate for fusion; TopK is not a bound here.
			acceptedHits, maxRows = totalTopK, math.MaxInt64
		}
		growStreamDenseVectors(output.FieldsData, chunk.GetFieldsData(), acceptedHits, maxRows)
		fieldIndexComputer = typeutil.NewFieldDataIdxComputer(chunk.GetFieldsData())
	} else if len(output.GetFieldsData()) > 0 && hitCount > 0 {
		return 0, merr.WrapErrServiceInternalMsg("Search CHUNK is missing fields present in earlier CHUNKs")
	}
	chunkGroups := chunk.GetGroupByFieldValues()
	if len(chunkGroups) == 0 && chunk.GetGroupByFieldValue() != nil {
		chunkGroups = []*schemapb.FieldData{chunk.GetGroupByFieldValue()}
	}
	var groupIndexComputer *typeutil.FieldDataIdxComputer
	if len(chunkGroups) > 0 {
		if len(output.GetGroupByFieldValues()) == 0 {
			output.GroupByFieldValues = typeutil.PrepareResultFieldData(chunkGroups, initialRows)
		}
		if len(output.GetGroupByFieldValues()) != len(chunkGroups) {
			return 0, merr.WrapErrServiceInternalMsg("Search Chunk group-by field count changed")
		}
		groupIndexComputer = typeutil.NewFieldDataIdxComputer(chunkGroups)
	} else if len(output.GetGroupByFieldValues()) > 0 && hitCount > 0 {
		return 0, merr.WrapErrServiceInternalMsg("Search Chunk is missing group-by fields")
	}

	negateScore := shouldRestoreDistance(scoreInfo.MetricType, scoreInfo.Rewritten)
	rowIndex := int64(0)
	var appendedSize int64
	for queryIndex := range seenPerQuery {
		seen := &seenPerQuery[queryIndex]
		count := chunkTopks[queryIndex]
		for i := int64(0); i < count; i++ {
			include := preserveCandidates || (*seen >= offset && output.Topks[queryIndex] < limit)
			*seen++
			if !include {
				rowIndex++
				continue
			}

			if fieldIndexComputer != nil {
				fieldIndexes := fieldIndexComputer.Compute(rowIndex)
				appendedSize += queryclient.AppendSearchFields(output.FieldsData, chunk.GetFieldsData(), rowIndex, fieldIndexes...)
			}
			if groupIndexComputer != nil {
				// A Chunk with no nulls may omit validity; keep it aligned across Chunks.
				for i, field := range chunkGroups {
					dst := output.GroupByFieldValues[i]
					valid := typeutil.GetFieldDataValidData(dst)
					if len(typeutil.GetFieldDataValidData(field)) == 0 {
						if len(valid) > 0 {
							typeutil.SetFieldDataValidData(dst, append(valid, true))
						}
					} else if len(valid) == 0 {
						valid = make([]bool, typeutil.GetSizeOfIDs(output.Ids))
						for j := range valid {
							valid[j] = true
						}
						typeutil.SetFieldDataValidData(dst, valid)
					}
				}
				fieldIndexes := groupIndexComputer.Compute(rowIndex)
				appendedSize += typeutil.AppendFieldData(output.GroupByFieldValues, chunkGroups, rowIndex, fieldIndexes...)
			}
			if currentSize+appendedSize > maxOutputSize {
				return appendedSize, merr.WrapErrParameterInvalidMsg(
					"search results exceed the maxOutputSize Limit %d", maxOutputSize)
			}
			typeutil.AppendPKs(output.Ids, typeutil.GetPK(chunk.GetIds(), rowIndex))
			score := chunk.GetScores()[rowIndex]
			if negateScore {
				score *= -1
			}
			output.Scores = append(output.Scores, score)
			if chunk.GetElementIndices() != nil {
				if output.ElementIndices == nil {
					output.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, initialRows)}
				}
				output.ElementIndices.Data = append(output.ElementIndices.Data, chunk.GetElementIndices().GetData()[rowIndex])
			}
			output.Topks[queryIndex]++
			rowIndex++
		}
	}
	return appendedSize, nil
}

func (t *SearchTask) consumeSearchResultStream(
	stream searchreducestream.ReduceStream,
	request *internalpb.SearchRequest,
	scoreInfo searchScoreInfo,
	collectMetadata func(*internalpb.SearchResults),
) (*milvuspb.SearchResults, searchScoreInfo, error) {
	preserveCandidates := t.GetIsAdvanced() && (t.GetGroupByFieldId() > 0 || len(t.GetGroupByFieldIds()) > 0 || request.GetGroupByFieldId() > 0 || len(request.GetGroupByFieldIds()) > 0)
	offset := request.GetOffset()
	limit := request.GetTopk() - offset
	groupByFieldIDs := request.GetGroupByFieldIds()
	if len(groupByFieldIDs) == 0 && request.GetGroupByFieldId() > 0 {
		groupByFieldIDs = []int64{request.GetGroupByFieldId()}
	}
	if len(groupByFieldIDs) > 0 {
		offset = 0 // The final ReduceStream applies group offset before emitting hits.
		if len(t.orderByFields) > 0 {
			limit = request.GetTopk()
		}
		limit *= max(1, request.GetGroupSize())
	} else if len(t.orderByFields) > 0 {
		offset = 0
		limit = request.GetTopk()
	}
	if limit <= 0 {
		return nil, scoreInfo, merr.WrapErrServiceInternalMsg("invalid final Search limit %d", limit)
	}

	initialRows := initialStreamResultRows(request.GetNq()*limit, t.preAllocFactor)
	data := &schemapb.SearchResultData{
		NumQueries: request.GetNq(),
		TopK:       limit,
		Ids:        &schemapb.IDs{},
		Scores:     make([]float32, 0, initialRows),
		Topks:      make([]int64, request.GetNq()),
	}
	var tags queryclient.HitRowTags
	seenPerQuery := make([]int64, request.GetNq())
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	var resultSize int64
	for {
		chunk, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return nil, scoreInfo, recvErr
		}
		if chunk == nil || chunk.GetResultData() == nil {
			return nil, scoreInfo, merr.WrapErrServiceInternalMsg("final ReduceStream returned a CHUNK without result data")
		}

		collectMetadata(chunk)
		if chunk.GetMetricType() != "" {
			scoreInfo = newSearchScoreInfo(chunk.GetMetricType(), scoreInfo.Rewritten)
		}
		var restore func()
		if t.physicalHits != nil {
			restore, recvErr = tags.Attach(chunk.ResultData, chunk.HitLocations)
			if recvErr != nil {
				return nil, scoreInfo, recvErr
			}
		}
		appendedSize, appendErr := appendFinalSearchChunk(
			data,
			chunk.GetResultData(),
			seenPerQuery,
			offset,
			limit,
			initialRows,
			scoreInfo,
			preserveCandidates,
			resultSize,
			maxOutputSize,
		)
		if restore != nil {
			restore()
		}
		if appendErr != nil {
			return nil, scoreInfo, appendErr
		}
		resultSize += appendedSize

		// Hits arrive in query order: earlier vectors are complete even if they had fewer hits.
		if !preserveCandidates && (len(data.Topks) == 0 || data.Topks[len(data.Topks)-1] == limit) {
			break
		}
	}
	if preserveCandidates {
		data.TopK = request.GetTopk()
	} else if len(data.GetTopks()) > 0 {
		data.TopK = data.GetTopks()[len(data.GetTopks())-1]
	}
	// Composite-key aggregation preserves Batch's accepted-hit walk order.
	if !preserveCandidates && len(groupByFieldIDs) > 0 && (t.aggCtx == nil || len(groupByFieldIDs) == 1) {
		var err error
		data, err = regroupFinalSearchResult(data, groupByFieldIDs)
		if err != nil {
			return nil, scoreInfo, err
		}
	}
	if t.physicalHits != nil {
		if err := t.physicalHits.Capture(data, &tags); err != nil {
			return nil, scoreInfo, err
		}
	}
	return &milvuspb.SearchResults{
		Status:  merr.Success(),
		Results: data,
	}, scoreInfo, nil
}

func (t *SearchTask) consumeHybridResultStreams(
	streams []searchreducestream.ReduceStream,
	collectMetadata func(*internalpb.SearchResults),
) (results []*milvuspb.SearchResults, scoreInfos []searchScoreInfo, err error) {
	var closeOnce, failOnce sync.Once
	var closeErr, receiveErr error
	closeStreams := func() {
		closeOnce.Do(func() {
			for _, stream := range streams {
				if stream != nil {
					closeErr = merr.Combine(closeErr, stream.Close())
				}
			}
		})
	}
	defer func() {
		closeStreams()
		if err == nil {
			err = closeErr
		} else if closeErr != nil {
			mlog.Warn(context.Background(), "failed to close Hybrid Search result streams", mlog.Err(closeErr))
		}
	}()
	requests, err := viewquery.BuildSubSearchRequests(t.SearchRequest)
	if err != nil {
		return nil, nil, err
	}
	if len(streams) != len(requests) {
		return nil, nil, merr.WrapErrServiceInternalMsg("Hybrid result stream count does not match sub-search count")
	}
	for _, stream := range streams {
		if stream == nil {
			return nil, nil, merr.WrapErrServiceInternalMsg("Hybrid result contains a nil sub-search stream")
		}
	}
	results = make([]*milvuspb.SearchResults, len(streams))
	scoreInfos = make([]searchScoreInfo, len(streams))
	rewritten := t.subSearchScoresRewritten()
	var metadataMu sync.Mutex
	var group errgroup.Group
	for index, stream := range streams {
		group.Go(func() error {
			var recvErr error
			scoreInfo := newSearchScoreInfo(requests[index].GetMetricType(), scoreRewrittenAt(rewritten, index))
			results[index], scoreInfos[index], recvErr = t.consumeSearchResultStream(stream, requests[index], scoreInfo, func(chunk *internalpb.SearchResults) {
				metadataMu.Lock()
				defer metadataMu.Unlock()
				collectMetadata(chunk)
			})
			if recvErr != nil {
				failOnce.Do(func() {
					receiveErr = recvErr
					closeStreams()
				})
			}
			return recvErr
		})
	}
	if group.Wait() != nil {
		return nil, nil, receiveErr
	}
	return results, scoreInfos, nil
}

// regroupFinalSearchResult arranges already-selected hits by group without ranking them again.
func regroupFinalSearchResult(data *schemapb.SearchResultData, groupByFieldIDs []int64) (*schemapb.SearchResultData, error) {
	if typeutil.GetSizeOfIDs(data.GetIds()) == 0 {
		return data, nil
	}
	extractKey := buildMultiGroupKeyExtractor(data, groupByFieldIDs)
	rows := make([]reduce.RowRef, 0, len(data.GetScores()))
	var start int64
	for _, count := range data.GetTopks() {
		groups := make(map[uint64][]*multiGroupEntry)
		var groupOrder []*multiGroupEntry
		for row := start; row < start+count; row++ {
			hash, values := extractKey(int(row))
			group := findMultiGroupEntry(groups[hash], values)
			if group == nil {
				group = &multiGroupEntry{values: values}
				groups[hash] = append(groups[hash], group)
				groupOrder = append(groupOrder, group)
			}
			group.refs = append(group.refs, reduce.RowRef{RowIdx: row})
		}
		for _, group := range groupOrder {
			rows = append(rows, group.refs...)
		}
		start += count
	}
	grouped := &schemapb.SearchResultData{
		NumQueries: data.GetNumQueries(), TopK: data.GetTopK(), Topks: data.GetTopks(),
		Ids: &schemapb.IDs{}, Scores: make([]float32, 0, len(rows)),
		FieldsData:   typeutil.PrepareResultFieldData(data.GetFieldsData(), int64(len(rows))),
		OutputFields: data.GetOutputFields(), PrimaryFieldName: data.GetPrimaryFieldName(),
		AllSearchCount: data.GetAllSearchCount(),
	}
	computer := typeutil.NewFieldDataIdxComputer(data.GetFieldsData())
	for _, row := range rows {
		typeutil.AppendPKs(grouped.Ids, typeutil.GetPK(data.GetIds(), row.RowIdx))
		grouped.Scores = append(grouped.Scores, data.GetScores()[row.RowIdx])
		if len(grouped.FieldsData) > 0 {
			typeutil.AppendFieldData(grouped.FieldsData, data.GetFieldsData(), row.RowIdx, computer.Compute(row.RowIdx)...)
		}
		if data.GetElementIndices() != nil {
			if grouped.ElementIndices == nil {
				grouped.ElementIndices = &schemapb.LongArray{}
			}
			grouped.ElementIndices.Data = append(grouped.ElementIndices.Data, data.GetElementIndices().GetData()[row.RowIdx])
		}
	}
	if err := reduce.WriteGroupByFieldValues(grouped, rows, []*schemapb.SearchResultData{data}, groupByFieldIDs); err != nil {
		return nil, merr.Wrap(err, "assemble final Search Group By fields")
	}
	return grouped, nil
}

func isEmbeddingListPlaceholderType(pt commonpb.PlaceholderType) bool {
	_, ok := embeddingListPlaceholderTypeToDataType[pt]
	return ok
}

func validateElementNullableVectorArraySearch(field *schemapb.FieldSchema, placeholderType commonpb.PlaceholderType) error {
	if field == nil || field.GetDataType() != schemapb.DataType_ArrayOfVector || !field.GetElementNullable() {
		return nil
	}
	if isEmbeddingListPlaceholderType(placeholderType) {
		return merr.WrapErrParameterInvalidMsg("embedding-list search is not supported for element-nullable vector array field %s", field.GetName())
	}
	return nil
}

func validateElementFilterVectorSearch(plan *planpb.PlanNode, schema *schemapb.CollectionSchema, fieldID int64, placeholderType commonpb.PlaceholderType) error {
	anns := plan.GetVectorAnns()
	if anns == nil {
		return nil
	}
	elementFilter := anns.GetPredicates().GetElementFilterExpr()
	if elementFilter == nil {
		return nil
	}

	field := typeutil.GetField(schema, fieldID)
	parentStructName, isStructSubField := getStructParentFieldName(schema, fieldID)
	_, isPlainVectorPlaceholderType := placeholderTypeToDataType[placeholderType]
	if field != nil &&
		field.GetDataType() == schemapb.DataType_ArrayOfVector &&
		isStructSubField &&
		parentStructName == elementFilter.GetStructName() &&
		isPlainVectorPlaceholderType {
		return nil
	}

	return merr.WrapErrParameterInvalidMsg(
		"element_filter is only supported for element-level search on vector sub-fields of the same struct array; use MATCH_ANY/MATCH_* for row-level vector search")
}

func (t *SearchTask) PostExecute(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Search-PostExecute")
	defer sp.End()

	tr := timerecord.NewTimeRecorder("SearchTask PostExecute")
	defer func() {
		tr.CtxElapse(ctx, "done")
	}()
	log := mlog.With(mlog.Int64("nq", t.GetNq()))

	execBits := t.reducedFeatureBits
	isTopkReduce := t.isTopkReduce
	isRecallEvaluation := t.isRecallEvaluation
	storageCost := t.storageCost
	metricType := t.reducedScoreInfo.MetricType
	if metricType == "" {
		metricType = t.GetMetricType()
	}
	collectMetadata := func(r *internalpb.SearchResults) {
		execBits |= r.GetFeatureBits()
		if r.GetIsTopkReduce() {
			isTopkReduce = true
		}
		if r.GetIsRecallEvaluation() {
			isRecallEvaluation = true
		}
		t.relatedDataSize += r.GetCostAggregation().GetTotalRelatedDataSize()
		for ch, ts := range r.GetChannelsMvcc() {
			t.queryChannelsTs[ch] = ts
		}
		storageCost.ScannedRemoteBytes += r.GetScannedRemoteBytes()
		storageCost.ScannedTotalBytes += r.GetScannedTotalBytes()
	}

	var (
		toReduceResults   []*internalpb.SearchResults
		reducedResult     = t.reducedResult
		reducedSubResults = t.reducedSubResults
		err               error
	)
	t.reducedResult = nil
	t.reducedSubResults = nil
	if reducedResult == nil && reducedSubResults == nil {
		t.queryChannelsTs = make(map[string]uint64)
		t.relatedDataSize = 0
		isTopkReduce = false
		isRecallEvaluation = false
		storageCost = segcore.StorageCost{}
		toReduceResults, err = t.collectSearchResults(ctx)
		if err != nil {
			log.Warn(ctx, "failed to collect search results", mlog.Err(err))
			return err
		}
		if t.GetCollectSearchReadUsage() {
			usage, err := querymeter.CollectSearchUsage(toReduceResults)
			if err != nil {
				return err
			}
			if meter := querymeter.SearchUsageFromContext(t.TraceCtx()); meter != nil {
				if err := meter.AddRead(usage); err != nil {
					return err
				}
			}
		}
		for _, r := range toReduceResults {
			collectMetadata(r)
		}
		metricType = getMetricType(toReduceResults)
	}

	t.isTopkReduce = isTopkReduce
	t.isRecallEvaluation = isRecallEvaluation

	// The execution features are counted once, after the pipeline: its requery
	// reads the output fields and adds what it fetched from remote storage to
	// the final cost, and that read is part of this user request even though
	// the query it runs is an internal task. Counted on the way out of every
	// branch, with whatever cost is known by then.
	execRecorded := false
	recordExec := func(cost segcore.StorageCost) {
		if !execRecorded {
			execRecorded = true
			recordExecFeatures(t.collectFeatures, execBits, cost.ScannedRemoteBytes)
		}
	}

	// call pipeline
	pipeline, err := newSearchPipeline(t)
	if err != nil {
		log.Warn(ctx, "Faild to create post process pipeline")
		recordExec(storageCost)
		return err
	}
	if reducedResult != nil {
		fillFieldNames(t.schema.CollectionSchema, reducedResult.GetResults())
		// RunFromReduced skips the reduce operator, which is where the Batch
		// path records the virtual columns of the reduced result.
		t.getVirtualColumnStash().capture([]*milvuspb.SearchResults{reducedResult}, []searchScoreInfo{t.reducedScoreInfo})
		t.result, t.storageCost, err = pipeline.RunFromReduced(ctx, sp, []*milvuspb.SearchResults{reducedResult}, []searchScoreInfo{t.reducedScoreInfo}, storageCost)
	} else if reducedSubResults != nil {
		for _, result := range reducedSubResults {
			fillFieldNames(t.schema.CollectionSchema, result.GetResults())
		}
		t.getVirtualColumnStash().capture(reducedSubResults, t.reducedSubScoreInfos)
		t.result, t.storageCost, err = pipeline.RunFromReduced(ctx, sp, reducedSubResults, t.reducedSubScoreInfos, storageCost)
	} else {
		t.result, t.storageCost, err = pipeline.Run(ctx, sp, toReduceResults, storageCost)
	}
	if err != nil {
		recordExec(storageCost)
		return err
	}
	recordExec(t.storageCost)
	t.fillResult()
	t.result.Results.OutputFields = t.userOutputFields
	reconstructStructFieldDataForSearch(t.result, t.schema.CollectionSchema)
	t.result.CollectionName = t.request.GetCollectionName()

	primaryFieldSchema, _ := t.schema.GetPkField()
	if t.userRequestedPkFieldExplicitly {
		t.result.Results.OutputFields = append(t.result.Results.OutputFields, primaryFieldSchema.GetName())
		var scalars *schemapb.ScalarField
		if primaryFieldSchema.GetDataType() == schemapb.DataType_Int64 {
			scalars = &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: t.result.Results.Ids.GetIntId(),
				},
			}
		} else {
			scalars = &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: t.result.Results.Ids.GetStrId(),
				},
			}
		}
		pkFieldData := &schemapb.FieldData{
			FieldName: primaryFieldSchema.GetName(),
			FieldId:   primaryFieldSchema.GetFieldID(),
			Type:      primaryFieldSchema.GetDataType(),
			IsDynamic: false,
			Field: &schemapb.FieldData_Scalars{
				Scalars: scalars,
			},
		}
		t.result.Results.FieldsData = append(t.result.Results.FieldsData, pkFieldData)
	}
	if !t.outputProjection.empty() {
		if t.result.Results.FieldsData, err = t.outputProjection.completeQueryNodeColumns(t.result.Results.FieldsData, true, typeutil.GetSizeOfIDs(t.result.GetResults().GetIds())); err != nil {
			log.Warn(ctx, "fail to complete virtual columns", mlog.Err(err))
			return err
		}
		t.outputProjection.appendSearchScoreColumns(t.result.Results)
		if err = t.outputProjection.appendSearchElementOffsets(t.result.Results); err != nil {
			log.Warn(ctx, "fail to build the element offset column", mlog.Err(err))
			return err
		}
		if err = t.outputProjection.appendSubRequestColumns(t.result.Results, t.getVirtualColumnStash()); err != nil {
			log.Warn(ctx, "fail to build per-sub-request virtual columns", mlog.Err(err))
			return err
		}
		t.result.Results.FieldsData = t.outputProjection.apply(t.result.Results.FieldsData)
		// The primary key requested only under an alias is not also listed
		// under its own name.
		if t.outputProjection.renamed(primaryFieldSchema.GetName()) {
			t.result.Results.OutputFields = lo.Without(t.result.Results.OutputFields, primaryFieldSchema.GetName())
		}
	}
	t.result.Results.PrimaryFieldName = primaryFieldSchema.GetName()
	if t.isIterator && len(t.queryInfos) == 1 && t.queryInfos[0] != nil {
		if iterInfo := t.queryInfos[0].GetSearchIteratorV2Info(); iterInfo != nil {
			bound := getLastBound(t.result, iterInfo.LastBound, metricType)
			hasPK, pkBytes, elemIdx := lastPageCursorState(t.result.Results)
			t.result.Results.SearchIteratorV2Results = &schemapb.SearchIteratorV2Results{
				Token:     iterInfo.GetToken(),
				LastBound: bound,
				Cursor: encodeSearchIterCursor(
					bound,
					primaryFieldSchema.GetDataType(),
					hasPK,
					pkBytes,
					elemIdx,
				),
			}
		}
	}
	if t.isIterator && !t.GetIsAdvanced() && len(t.queryInfos) > 0 && t.queryInfos[0] != nil {
		// An iterator rounds here instead of at the end of the pipeline, so
		// the Float virtual columns are rounded here with the scores.
		roundDecimal := t.queryInfos[0].GetRoundDecimal()
		roundSearchScores(t.result.GetResults(), roundDecimal)
		roundVirtualFloatColumns(t.result.GetResults(), t.outputProjection.floatColumnIDs(), roundDecimal)
	}
	// "$distance AS distance" selects the raw distance as the built-in
	// similarity value of every hit. This is the last change to Scores: the
	// $score columns and the iterator bound above are taken from the final
	// score.
	t.outputProjection.overwriteScoresWithDistance(t.result.Results)
	// The iterator cursor and the sub-request columns above read the element
	// indices; nothing after this point does.
	t.outputProjection.clearSearchElementIndices(t.result.Results)

	fieldsData := t.result.GetResults().GetFieldsData()
	for i, fieldData := range fieldsData {
		if fieldData.Type == schemapb.DataType_Geometry {
			if err := fieldvalidator.ValidateGeometryFieldSearchResult(&fieldsData[i]); err != nil {
				log.Warn(ctx, "fail to validate geometry field search result", mlog.Err(err))
				return err
			}
		}
	}
	// Validate Geometry on all group-by columns. All internal pipeline
	// stages emit plural; runs before the legacy-wire downgrade below.
	for i, gbv := range t.result.GetResults().GetGroupByFieldValues() {
		if gbv != nil && gbv.GetType() == schemapb.DataType_Geometry {
			if err := fieldvalidator.ValidateGeometryFieldSearchResult(&t.result.Results.GroupByFieldValues[i]); err != nil {
				log.Warn(ctx, "fail to validate geometry field search result", mlog.Err(err))
				return err
			}
		}
	}

	if t.isIterator && t.request.GetGuaranteeTimestamp() == 0 {
		// first page for iteration, need to set up sessionTs for iterator
		t.result.SessionTs = t.MvccTimestamp
	}

	metrics.ProxyReduceResultLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), metrics.SearchLabel).Observe(float64(tr.RecordSpan().Microseconds()) / 1000.0)

	timeFields := parseTimeFields(t.request.SearchParams)
	if timeFields != nil {
		log.Debug(ctx, "extracting fields for timestamptz", mlog.Strings("fields", timeFields))
		err = extractFieldsFromResults(t.result.GetResults().GetFieldsData(), t.resolvedTimezoneStr, timeFields)
		if err != nil {
			log.Warn(ctx, "fail to extract fields for timestamptz", mlog.Err(err))
			return err
		}
	} else {
		err = timestamptzUTC2IsoStr(t.result.GetResults().GetFieldsData(), t.resolvedTimezoneStr)
		if err != nil {
			log.Warn(ctx, "fail to translate timestamp", mlog.Err(err))
			return err
		}
	}

	// Legacy-wire downgrade: the old SDK only reads the singular channel
	// (GroupByFieldValue). All internal pipeline stages emit to the plural
	// channel; this is the single boundary that moves the 1-element plural
	// column back into the singular channel so old clients see the group-by
	// result. New-SDK requests leave the plural channel as-is.
	if t.legacyGroupByWire {
		if rd := t.result.GetResults(); rd != nil && len(rd.GetGroupByFieldValues()) == 1 {
			rd.GroupByFieldValue = rd.GroupByFieldValues[0]
			rd.GroupByFieldValues = nil
		}
	}

	log.Debug(ctx, "Search post execute done",
		mlog.Int64("collection", t.GetCollectionID()),
		mlog.Int64s("partitionIDs", t.GetPartitionIDs()))
	return nil
}

func (t *SearchTask) estimateResultSize(nq int64, topK int64) (int64, error) {
	vectorOutputFields := lo.Filter(t.schema.GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsVectorType(field.GetDataType())
	})
	for _, structArrayField := range t.schema.GetStructArrayFields() {
		for _, field := range structArrayField.GetFields() {
			if lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsVectorType(field.GetDataType()) {
				vectorOutputFields = append(vectorOutputFields, field)
			}
		}
	}
	// TEXT type output fields also need requery since TEXT data is stored as LOB references
	textOutputFields := lo.Filter(t.schema.GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsTextType(field.GetDataType())
	})
	// Currently, we get vectors and TEXT by requery. Once we support getting vectors from search,
	// searches with small result size could no longer need requery.
	if len(vectorOutputFields) > 0 || len(textOutputFields) > 0 {
		return math.MaxInt64, nil
	}
	// If no vector or TEXT field as output, no need to requery.
	return 0, nil

	//outputFields := lo.Filter(t.schema.GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
	//	return lo.Contains(t.translatedOutputFields, field.GetName())
	//})
	//sizePerRecord, err := typeutil.EstimateSizePerRecord(&schemapb.CollectionSchema{Fields: outputFields})
	//if err != nil {
	//	return 0, err
	//}
	//return int64(sizePerRecord) * nq * topK, nil
}

func (t *SearchTask) collectSearchResults(ctx context.Context) ([]*internalpb.SearchResults, error) {
	select {
	case <-t.TraceCtx().Done():
		mlog.Warn(ctx, "search task wait to finish timeout!")
		return nil, merr.Wrapf(t.TraceCtx().Err(), "search task wait to finish timeout, msgID=%d", t.ID())
	default:
		toReduceResults := make([]*internalpb.SearchResults, 0)
		mlog.Debug(ctx, "all searches are finished or canceled")
		t.resultBuf.Range(func(res *internalpb.SearchResults) bool {
			toReduceResults = append(toReduceResults, res)
			mlog.Debug(ctx, "proxy receives one search result",
				mlog.Int64("sourceID", res.GetBase().GetSourceID()))
			return true
		})
		return toReduceResults, nil
	}
}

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

// getVirtualColumnStash returns the request's stash for virtual columns
// computed on the QueryNodes, or nil when the request has none. The reduce
// operators fill it and the end operator reads it.
func (t *SearchTask) getVirtualColumnStash() *virtualColumnStash {
	if t.virtualColumnStash == nil {
		t.virtualColumnStash = newVirtualColumnStash(t.outputProjection.searchRowItemIDs(), t.outputProjection.hasSubRequestColumns())
		if t.virtualColumnStash != nil {
			t.virtualColumnStash.boosted = t.hybridSubSearchBoosted
		}
	}
	return t.virtualColumnStash
}

// validateVirtualColumns rejects virtual columns that have no value for this
// Search. A virtual column without a value is an error; it is never returned
// as 0 or NULL.
func (t *SearchTask) validateVirtualColumns() error {
	if t.outputProjection == nil || len(t.outputProjection.virtualItems) == 0 {
		return nil
	}
	if t.GetIsAdvanced() {
		targets := make([]subRequestTarget, len(t.queryInfos))
		for i, queryInfo := range t.queryInfos {
			fieldID := queryInfo.GetQueryFieldId()
			if field, err := t.schema.SchemaHelper.GetFieldFromID(fieldID); err == nil {
				targets[i].annsField = field.GetName()
			}
			_, isBM25 := getBM25FunctionOfAnnsField(fieldID, t.schema.GetFunctions())
			targets[i].isBM25 = isBM25 || queryInfo.GetMetricType() == metric.BM25
		}
		if err := t.outputProjection.resolveSubRequests(targets); err != nil {
			return err
		}
	}
	for _, item := range t.outputProjection.virtualItems {
		if item.argKind != planparserv2.VirtualColumnNoArg {
			if !t.GetIsAdvanced() {
				return merr.WrapErrParameterInvalidMsg("virtual column %s is only available in hybrid search", item.text())
			}
			continue
		}
		if item.isElementOffset() {
			if t.GetIsAdvanced() && !t.hybridElementLevel {
				return merr.WrapErrParameterInvalidMsg("virtual column %s is available in hybrid search only when every sub-request is an element-level search on the same struct array field: "+
					"other hybrid searches return rows, not elements", item.column)
			}
			if !t.GetIsAdvanced() && !t.searchElementLevel {
				return merr.WrapErrParameterInvalidMsg("virtual column %s is only available in an element-level search: "+
					"a single vector searched on a vector sub-field of a struct array field", item.column)
			}
			continue
		}
		if item.column != planparserv2.VirtualColumnDistance {
			continue
		}
		if t.GetIsAdvanced() {
			return merr.WrapErrParameterInvalidMsg("virtual column $distance is not available in hybrid search without an argument: " +
				"use $distance(x) to select a sub-request by vector field name or position")
		}
		if _, isBM25 := getBM25FunctionOfAnnsField(t.FieldId, t.schema.GetFunctions()); isBM25 || t.MetricType == metric.BM25 {
			return merr.WrapErrParameterInvalidMsg("virtual column $distance is not available in full-text search: BM25 is a relevance score, not a vector distance; use $score")
		}
	}
	return nil
}
