package dql

import (
	"context"
	"strconv"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	WithCache    = true
	WithoutCache = false
)

const (
	RetrieveTaskName = "RetrieveTask"
)

type QueryTask struct {
	input *queryclient.QueryRequest

	baseTask
	Condition
	*internalpb.RetrieveRequest

	ctx     context.Context
	result  *milvuspb.QueryResults
	request *milvuspb.QueryRequest
	// ids, when set with a plan, are exactly the pks the plan selects (the
	// search requery sets both); without a plan, PreExecute turns them into
	// the request's expression.
	ids            *schemapb.IDs
	collectionName string
	// executeStart times the request through cross-shard reduction.
	executeStart      time.Time
	queryParams       *queryParams
	schema            *schemaInfo
	boundReadSchema   *schemaInfo
	boundCollectionID int64

	translatedOutputFields []string
	userOutputFields       []string
	userDynamicFields      []string
	userAggregates         []agg.AggregateBase
	postProcessPlan        *chain.QueryPostProcessPlan

	resultBuf *typeutil.ConcurrentSet[*internalpb.RetrieveResults]

	plan             *planpb.PlanNode
	partitionKeyMode bool
	viewQueryClient  queryclient.Client
	queryViewPlans   []queryclient.ShardPlan
	scanMeta         frame.QueryMeta
	node             taskmodel.TaskNode

	reQuery bool
	// The Search requery and search-by-PK lookup must not count as public queries.
	internalTask bool
	// Collect features during unpacking and schema binding for each admitted attempt.
	features             featureusage.FeatureSet
	collectFeatures      bool
	allQueryCnt          int64
	totalRelatedDataSize int64
	mustUsePartitionKey  bool
	resolvedTimezoneStr  string
	storageCost          segcore.StorageCost
	readUsage            *internalpb.QueryReadUsage
	usageBytes           querymeter.ReadBytes
	aggregationFieldMap  *agg.AggregationFieldMap
}

// NewQueryTask holds the external request until admission. Search also
// uses the optional plan and schema pin for its internal lookups.
func NewQueryTask(ctx context.Context, node taskmodel.TaskNode, request *milvuspb.QueryRequest, plan *planpb.PlanNode, retrieveReq *internalpb.RetrieveRequest, cache metacache.Cache, mustUsePartitionKey bool) *QueryTask {
	return &QueryTask{
		viewQueryClient: viewQueryClientFromNode(node),
		baseTask: baseTask{
			MetaCache: cache,
		},
		ctx:                 ctx,
		Condition:           NewTaskCondition(ctx),
		node:                node,
		request:             request,
		plan:                plan,
		RetrieveRequest:     retrieveReq,
		mustUsePartitionKey: mustUsePartitionKey,
	}
}

// Result returns the query result after execution.
func (t *QueryTask) Result() *milvuspb.QueryResults {
	return t.result
}

// MarkInternal flags a query the Proxy synthesizes to serve another request
// (a search requery, the PK-search conversion). Its
// request options and expressions are not the user's, so the query-side
// feature counters must not see them.
func (t *QueryTask) MarkInternal() {
	t.internalTask = true
}

// BindReadSchema fixes an internal read to its parent operation's schema. A
// QueryView with that exact schema must be ready; public metadata refreshes must
// not silently switch a search requery to another version.
func (t *QueryTask) BindReadSchema(collectionID int64, schema *metacache.SchemaInfo) {
	t.boundCollectionID, t.boundReadSchema = collectionID, schema
}

// Request returns the original query request.
func (t *QueryTask) Request() *milvuspb.QueryRequest {
	return t.request
}

// StorageCost returns the storage cost reported by the last execution.
func (t *QueryTask) StorageCost() segcore.StorageCost {
	return t.storageCost
}

// UsageBytes returns the queried and returned bytes for the completed Query.
func (t *QueryTask) UsageBytes() querymeter.ReadBytes {
	return t.usageBytes
}

// ReadUsage returns the successful Query's planned reads for its parent RPC.
func (t *QueryTask) ReadUsage() *internalpb.QueryReadUsage {
	return t.readUsage
}

// ReQuery reports whether this task was built as a requery of an earlier search.
func (t *QueryTask) ReQuery() bool {
	return t.reQuery
}

// AllQueryCnt returns the total number of queries counted across shards.
func (t *QueryTask) AllQueryCnt() int64 {
	return t.allQueryCnt
}

// TotalRelatedDataSize returns the accumulated related data size.
func (t *QueryTask) TotalRelatedDataSize() int64 {
	return t.totalRelatedDataSize
}

// GetMetricLabel returns the metric label of this query.
func (t *QueryTask) GetMetricLabel() string {
	return t.getQueryLabel()
}

func (t *QueryTask) getQueryLabel() string {
	if label := t.GetQueryLabel(); label != "" {
		return label
	}
	return metrics.QueryLabel
}

type queryParams struct {
	limit               int64
	offset              int64
	reduceType          reduce.IReduceType
	isIterator          bool
	collectionID        int64
	groupByFields       []string
	orderByFields       []string
	extractTimeFields   []string
	queryIteratorCursor *planpb.QueryIteratorCursor
	calcDistance        *queryclient.CalcDistanceRequest
}

func (t *QueryTask) CanSkipAllocTimestamp() bool {
	if t.reQuery || t.standalone() {
		return true
	}
	guarantee := t.request.GetGuaranteeTimestamp()
	if isQueryIteratorRequest(t.request) {
		// Only the first iterator page uses BeginTs as its fixed BarrierMVCC.
		return guarantee != 0
	}
	if guarantee != 0 && !t.request.GetUseDefaultConsistency() {
		return true
	}
	return canSkipTimestampForTTL(t.ctx, t.GetMetaCache(), t.request)
}

func isQueryIteratorRequest(req *milvuspb.QueryRequest) bool {
	value, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(IteratorField, req.GetQueryParams())
	if !ok {
		return false
	}
	// parseQueryParams validates malformed values during PreExecute.
	iterator, _ := strconv.ParseBool(value)
	return iterator
}

// featureSink is where this task's feature hooks mark, or nil when the task
// does not count.
func (t *QueryTask) featureSink() *featureusage.FeatureSet {
	if !t.collectFeatures {
		return nil
	}
	return &t.features
}

// IsInternalTask identifies synthesized reads, including search-by-primary-key
// lookups that are scheduler tasks but not requery subtasks.
func (t *QueryTask) IsInternalTask() bool { return t.internalTask || t.reQuery }

func (t *QueryTask) IsSubTask() bool {
	return t.reQuery
}

func (t *QueryTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *QueryTask) ID() UniqueID {
	return t.Base.MsgID
}

func (t *QueryTask) SetID(uid UniqueID) {
	t.Base.MsgID = uid
}

func (t *QueryTask) Name() string {
	return RetrieveTaskName
}

func (t *QueryTask) Type() commonpb.MsgType {
	return t.Base.MsgType
}

func (t *QueryTask) BeginTs() Timestamp {
	return t.Base.Timestamp
}

func (t *QueryTask) EndTs() Timestamp {
	return t.Base.Timestamp
}

func (t *QueryTask) SetTs(ts Timestamp) {
	if t.reQuery && t.Base.Timestamp != 0 {
		return
	}
	t.Base.Timestamp = ts
}

func (t *QueryTask) OnEnqueue() error {
	if t.Base == nil {
		t.Base = commonpbutil.NewMsgBase()
	}
	t.Base.MsgType = commonpb.MsgType_Retrieve
	t.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func viewQueryClientFromNode(node taskmodel.TaskNode) queryclient.Client {
	if provider, ok := node.(interface{ ViewQueryClient() queryclient.Client }); ok {
		return provider.ViewQueryClient()
	}
	return nil
}

// StandaloneQueryClient resolves the read client supplied by the composition
// root. Search can still use a legacy-only client during its migration.
func StandaloneQueryClient(node taskmodel.TaskNode) queryclient.ViewQueryClient {
	client, _ := viewQueryClientFromNode(node).(queryclient.ViewQueryClient)
	return client
}

func (t *QueryTask) standalone() bool {
	_, ok := t.viewQueryClient.(queryclient.ViewQueryClient)
	return ok && !t.IsInternalTask()
}

// A queued attempt owns a fresh condition and a fresh task ID. The request
// goroutine retains ownership of readiness waits and backoff. Only the
// client's compile, scan, reduce and decode run on a dqQueue worker.
type queryAttempt struct {
	*QueryTask
	run func(context.Context) error
}

func (a *queryAttempt) PreExecute(context.Context) error  { return nil }
func (a *queryAttempt) Execute(ctx context.Context) error { return a.run(ctx) }
func (a *queryAttempt) PostExecute(context.Context) error { return nil }

// Run keeps admission on the public request goroutine. Search still schedules
// its internal lookups directly until its own compiler takes over.
func (t *QueryTask) Run(ctx context.Context, enqueue func(taskmodel.Task) error) error {
	if !t.standalone() {
		return enqueue(t)
	}
	if err := t.PreExecute(ctx); err != nil {
		return err
	}
	// Start every attempt from the features of the original request. A retired
	// schema may have classified the projection differently.
	requestFeatures := t.features
	t.input.RetryHooks.WrapAttempt = func(ctx context.Context, run func(context.Context) error) error {
		ctx, finish := extension.BeginDQLAttempt(ctx)
		defer finish()
		task := &QueryTask{
			baseTask: baseTask{MetaCache: t.GetMetaCache()}, Condition: NewTaskCondition(ctx), ctx: ctx,
			request: t.request, viewQueryClient: t.viewQueryClient, RetrieveRequest: &internalpb.RetrieveRequest{},
		}
		return enqueue(&queryAttempt{QueryTask: task, run: func(ctx context.Context) error {
			t.SetID(task.ID())
			if t.collectFeatures {
				t.features = requestFeatures
				defer t.features.HitAll()
			}
			return run(ctx)
		}})
	}
	if err := t.Execute(ctx); err != nil {
		return err
	}
	return t.PostExecute(ctx)
}

func (t *QueryTask) PreExecute(ctx context.Context) (err error) {
	if !t.standalone() {
		return t.preExecuteLegacy(ctx)
	}
	req := t.request
	if err := t.OnEnqueue(); err != nil {
		return err
	}
	t.collectFeatures = featureusage.Enabled()
	if t.collectFeatures {
		defer func() {
			if err != nil {
				t.features.HitAll()
			}
		}()
	}
	collectCommonRequestFeatures(req, t.featureSink())
	collectQueryFunctionChainFeature(req.GetFunctionChains(), t.featureSink())
	if err = ValidateCollectionName(req.GetCollectionName()); err != nil {
		return err
	}
	if err = common.CheckNamespaceUnsupported(req.Namespace); err != nil {
		return err
	}
	for _, name := range req.GetPartitionNames() {
		if err = ValidatePartitionTag(name, false); err != nil {
			return err
		}
	}
	ignore, err := isIgnoreGrowing(req.GetQueryParams())
	if err != nil {
		return err
	}
	// Keep the cursor text (including empty strings) until the PK type
	// and the result-window quota are known in the client.
	t.queryParams, err = unpackQueryParams(req.GetQueryParams(), nil, schemapb.DataType_VarChar)
	if err != nil {
		return err
	}
	params := t.queryParams
	collectQueryIteratorFeature(params.isIterator, t.featureSink())
	collectQueryParamKeyFeatures(req.GetQueryParams(), t.featureSink())
	input, err := t.projectionRequest()
	if err != nil {
		return err
	}
	input.DBName, input.CollectionName = req.GetDbName(), req.GetCollectionName()
	input.CollectionID, input.PartitionNames = params.collectionID, req.GetPartitionNames()
	input.Filter = queryclient.Filter{Expr: req.GetExpr(), TemplateValues: req.GetExprTemplateValues()}
	input.IDs, input.Limit, input.Offset, input.IgnoreGrowing = t.ids, params.limit, params.offset, ignore
	input.Time.ConsistencySpec = queryclient.ConsistencySpec{
		Level: req.GetConsistencyLevel(), UseDefaultConsistency: req.GetUseDefaultConsistency(), GuaranteeTimestamp: req.GetGuaranteeTimestamp(),
	}
	if cursor := params.queryIteratorCursor; cursor != nil {
		input.Iterator.LastPK = cursor.LastStrPk
		input.Iterator.LastElementOffset = cursor.GetLastElementOffset()
	}
	input.Timezone, _ = funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, req.GetQueryParams())
	input.Username, _ = GetCurUserFromContext(ctx)
	input.CollectReadUsage = t.GetCollectQueryReadUsage()
	input.CollectFeatureBits = t.collectFeatures
	input.MessageID = func() (int64, error) { return t.ID(), nil }
	input.Wire = queryclient.WireOptions{NotReturnAllMeta: req.GetNotReturnAllMeta(), TimeFields: params.extractTimeFields, MeasureReturnedBytes: input.CollectReadUsage}
	t.input = input
	t.observeQuery(ctx)
	return nil
}

func (t *QueryTask) observeQuery(ctx context.Context) {
	label, node := t.getQueryLabel(), paramtable.GetStringNodeID()
	var reduceStart time.Time
	t.input.Observer = queryclient.QueryObserver{
		OnParsedExpr: exprFeatureObserver(t.featureSink()),
		OnParse: func(elapsed time.Duration, err error) {
			result := metrics.SuccessLabel
			if err != nil {
				result = metrics.FailLabel
			} else {
				collectExprTemplateFeatures(t.request.GetExprTemplateValues(), t.featureSink())
			}
			metrics.ProxyParseExpressionLatency.WithLabelValues(node, label, result).Observe(float64(elapsed.Microseconds()) / 1000)
		},
		OnProjection: func(schema *schemaInfo, dynamic, fields []string, aggregates []agg.AggregateBase) {
			collectOutputFieldFeatures(dynamic, fields, schema, t.featureSink())
			collectQueryAggregationFeatures(aggregates, t.featureSink())
		},
		OnBound: func(b *frame.ReadBinding) {
			t.executeStart = time.Now()
			t.CollectionID, t.PartitionIDs, t.SchemaVersion = b.CollectionID, b.PartitionIDs, b.ReadSchema.GetVersion()
			t.ConsistencyLevel, t.GuaranteeTimestamp = b.ConsistencyLevel, b.GuaranteeTimestamp
			t.Base.Timestamp = b.BeginTs
			accesslog.SetActualConsistencyLevel(ctx, b.ConsistencyLevel)
		},
		OnScanned: func(meta frame.QueryMeta) {
			recordExecFeatures(t.collectFeatures, meta.FeatureBits, meta.ScanCost.ScannedRemoteBytes)
			metrics.ProxyDecodeResultLatency.WithLabelValues(node, label).Observe(0)
			reduceStart = time.Now()
		},
	}
	t.input.Wire.OnReduced = func() {
		metrics.ProxyReduceResultLatency.WithLabelValues(node, label).Observe(float64(time.Since(reduceStart).Microseconds()) / 1000)
	}
}

func (t *QueryTask) Execute(ctx context.Context) error {
	if !t.standalone() {
		return t.executeLegacy(ctx)
	}
	if t.input.RetryHooks.WrapAttempt == nil && t.collectFeatures {
		defer t.features.HitAll()
	}
	response, err := t.viewQueryClient.(queryclient.ViewQueryClient).Query(ctx, t.input)
	if err != nil {
		return err
	}
	t.result, t.readUsage, t.storageCost = response.Result, response.ReadUsage, response.ScanCost
	t.totalRelatedDataSize, t.allQueryCnt = response.RelatedDataSize, response.AllRetrieveCount
	if t.input.CollectReadUsage {
		t.usageBytes, err = querymeter.SplitReadBytes(t.readUsage, response.ReturnedBytes)
	}
	return err
}

func (t *QueryTask) PostExecute(ctx context.Context) error {
	if !t.standalone() {
		return t.postExecuteLegacy(ctx)
	}
	if !t.executeStart.IsZero() {
		metrics.ProxyQueryExecuteLatency.WithLabelValues(paramtable.GetStringNodeID(), t.getQueryLabel(), "query").
			Observe(float64(time.Since(t.executeStart).Microseconds()) / 1000)
	}
	return nil
}
