package dql

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/proxy/accesslog"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// The Search migration still uses prebuilt plans and retained shard reads.
// Keep that compatibility path isolated from standalone Query scheduling.
func MatchCountRule(outputs []string) bool {
	return len(outputs) == 1 && strings.ToLower(strings.TrimSpace(outputs[0])) == "count(*)"
}

func createCntPlan(expr string, schemaHelper *typeutil.SchemaHelper, exprTemplateValues map[string]*schemapb.TemplateValue) (*planpb.PlanNode, error) {
	if expr == "" {
		return &planpb.PlanNode{
			Node: &planpb.PlanNode_Query{
				Query: &planpb.QueryPlanNode{
					Predicates: nil,
					IsCount:    true,
				},
			},
		}, nil
	}
	start := time.Now()
	plan, err := planparserv2.CreateRetrievePlan(schemaHelper, expr, exprTemplateValues)
	if err != nil {
		metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), metrics.QueryLabel, metrics.FailLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
		return nil, WrapPlanCreationError(err, "failed to create query plan")
	}
	metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), metrics.QueryLabel, metrics.SuccessLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	plan.Node.(*planpb.PlanNode_Query).Query.IsCount = true

	return plan, nil
}

func (t *QueryTask) createPlan(ctx context.Context) error {
	return t.createPlanArgs(ctx, &planparserv2.ParserVisitorArgs{})
}

func (t *QueryTask) createPlanArgs(ctx context.Context, visitorArgs *planparserv2.ParserVisitorArgs) error {
	schema := t.schema
	var err error
	if t.plan == nil {
		start := time.Now()
		t.plan, err = planparserv2.CreateRetrievePlanArgs(schema.SchemaHelper, t.request.Expr, t.request.GetExprTemplateValues(), visitorArgs)
		if err != nil {
			metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), metrics.QueryLabel, metrics.FailLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
			return WrapPlanCreationError(err, "failed to create query plan")
		}
		collectExprTemplateFeatures(t.request.GetExprTemplateValues(), t.featureSink())
		collectExecFeatureBits(t.plan, t.collectFeatures)
		metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), metrics.QueryLabel, metrics.SuccessLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	}

	req, err := t.projectionRequest()
	if err != nil {
		return err
	}
	var p queryclient.QueryProjection
	err = p.Prepare(req, schema, t.plan)
	collectOutputFieldFeatures(p.DynamicFields, p.Fields, schema, t.featureSink())
	collectQueryAggregationFeatures(p.Aggregates, t.featureSink())
	if err != nil {
		return err
	}
	t.translatedOutputFields, t.userOutputFields, t.userDynamicFields, t.userAggregates = p.Fields, p.OutputFields, p.DynamicFields, p.Aggregates
	t.aggregationFieldMap, t.postProcessPlan = p.OutputMap, p.PostProcess
	t.OutputFieldsId = t.plan.GetOutputFieldIds()
	t.Aggregates = t.plan.GetQuery().GetAggregates()
	t.GroupByFieldIds = t.plan.GetQuery().GetGroupByFieldIds()
	t.OrderByFields = t.plan.GetQuery().GetOrderByFields()
	if agg.HasPercentile(t.Aggregates) && t.viewQueryClient == nil {
		return merr.Wrap(merr.ErrServiceUnimplemented, "percentile requires QueryView")
	}
	return nil
}

func (t *QueryTask) hasCountStar() bool {
	for _, agg := range t.userAggregates {
		if agg.Name() == "count" && agg.FieldID() == 0 {
			return true
		}
	}
	return false
}

func (t *QueryTask) preExecuteLegacy(ctx context.Context) error {
	t.collectFeatures = !t.internalTask && featureusage.Enabled()
	if t.collectFeatures {
		defer t.features.HitAll()
	}
	collectCommonRequestFeatures(t.request, t.featureSink())
	collectQueryFunctionChainFeature(t.request.GetFunctionChains(), t.featureSink())
	t.Base.MsgType = commonpb.MsgType_Retrieve
	t.Base.SourceID = paramtable.GetNodeID()

	collectionName := t.request.CollectionName
	t.collectionName = collectionName

	log := mlog.With(mlog.String("collectionName", collectionName),
		mlog.Strings("partitionNames", t.request.GetPartitionNames()),
		mlog.String("requestType", t.getQueryLabel()))

	if err := ValidateCollectionName(collectionName); err != nil {
		log.Warn(ctx, "Invalid collectionName.")
		return err
	}
	log.Debug(ctx, "Validate collectionName.")

	collID, err := t.GetMetaCache().GetCollectionID(ctx, t.request.GetDbName(), collectionName)
	if err != nil {
		log.Warn(ctx, "Failed to get collection id.", mlog.String("collectionName", collectionName), mlog.Err(err))
		return err
	}
	t.CollectionID = collID

	colInfo, err := t.GetMetaCache().GetCollectionInfo(ctx, t.request.GetDbName(), collectionName, t.CollectionID)
	if err != nil {
		log.Warn(ctx, "Failed to get collection info.", mlog.String("collectionName", collectionName),
			mlog.Int64("collectionID", t.CollectionID), mlog.Err(err))
		// The name was already resolved above (GetCollectionID succeeded), so a
		// not-found here means the collection was concurrently dropped between the
		// two lookups — a TOCTOU race, not the caller's input error. Leave it as the
		// default SystemError; do not stamp InputError.
		return err
	}
	log.Debug(ctx, "Get collection ID by name", mlog.Int64("collectionID", t.CollectionID))

	schema := t.boundReadSchema
	if t.boundReadSchema != nil {
		if t.boundCollectionID != t.CollectionID {
			return merr.WrapErrServiceUnavailableMsg("collection identity changed during internal query")
		}
	} else {
		schema = colInfo.Schema
	}
	t.schema = schema
	t.SchemaVersion = schema.GetVersion()
	if err := ValidateTextStorageV3Enabled(t.schema.CollectionSchema); err != nil {
		return err
	}
	if err := ValidateNoBlobField(t.schema.CollectionSchema); err != nil {
		return err
	}
	if err := common.CheckNamespaceUnsupported(t.request.Namespace); err != nil {
		return err
	}

	t.partitionKeyMode = schema.IsPartitionKeyCollection()
	if t.partitionKeyMode && len(t.request.GetPartitionNames()) != 0 {
		return merr.WrapErrParameterInvalidMsg("not support manually specifying the partition names if partition key mode is used")
	}
	if t.mustUsePartitionKey && !t.partitionKeyMode {
		return merr.WrapErrParameterInvalidMsg("must use partition key in the query request " +
			"because the mustUsePartitionKey config is true")
	}

	for _, tag := range t.request.PartitionNames {
		if err := ValidatePartitionTag(tag, false); err != nil {
			log.Warn(ctx, "invalid partition name", mlog.String("partition name", tag))
			return err
		}
	}
	log.Debug(ctx, "Validate partition names.")

	// fetch search_growing from query param
	if t.IgnoreGrowing, err = isIgnoreGrowing(t.request.GetQueryParams()); err != nil {
		return err
	}
	queryParams, err := parseQueryParams(t.request.GetQueryParams(), colInfo.QueryMode == common.QueryModeLargeTopK, getPrimaryKeyDataType(schema.CollectionSchema))
	if err != nil {
		return err
	}
	collectQueryIteratorFeature(queryParams.isIterator, t.featureSink())
	collectQueryParamKeyFeatures(t.request.GetQueryParams(), t.featureSink())
	if queryParams.collectionID > 0 && queryParams.collectionID != t.GetCollectionID() {
		return merr.WrapErrParameterInvalidMsg("Input collection id is not consistent to collectionID in the context," +
			"alias or database may have changed")
	}
	if queryParams.reduceType == reduce.IReduceInOrderForBest {
		t.ReduceStopForBest = true
	}
	t.ReduceType = int32(queryParams.reduceType)

	t.queryParams = queryParams

	// ORDER BY requires explicit limit to prevent segment-level OOM.
	// SortBuffer loads all matching rows into memory for sorting;
	// MaxOutputSize only guards proxy reduce, not segment sorting.
	if len(queryParams.orderByFields) > 0 && queryParams.limit == typeutil.Unlimited {
		return merr.WrapErrParameterInvalidMsg("ORDER BY requires explicit limit")
	}

	// ORDER BY with iterator is not yet supported. Current iterator relies on
	// PK-ordered pagination (plain query pipeline), while ORDER BY uses a
	// different pipeline that sorts by arbitrary fields. Future work will
	// enable iterator with user-specified ORDER BY fields.
	if len(queryParams.orderByFields) > 0 && queryParams.isIterator {
		return merr.WrapErrParameterInvalidMsg("ORDER BY with iterator is not supported")
	}

	t.Limit = queryParams.limit + queryParams.offset

	if t.ids != nil && t.plan == nil {
		pkField := ""
		for _, field := range schema.Fields {
			if field.IsPrimaryKey {
				pkField = field.Name
			}
		}
		t.request.Expr = IDs2Expr(pkField, t.ids)
	}

	timezone, err := resolveTimezone(ctx, t.request.GetQueryParams(), colInfo)
	if err != nil {
		return err
	}
	t.resolvedTimezoneStr = timezone

	visitorArgs := &planparserv2.ParserVisitorArgs{Timezone: t.resolvedTimezoneStr, OnParsedExpr: exprFeatureObserver(t.featureSink())}
	if err := t.createPlanArgs(ctx, visitorArgs); err != nil {
		return err
	}
	userPlanAlwaysTrue := planparserv2.IsAlwaysTruePlan(t.plan)

	t.plan.GetQuery().Limit = t.Limit
	if t.queryParams.queryIteratorCursor != nil {
		t.plan.GetQuery().QueryIteratorCursor = t.queryParams.queryIteratorCursor
	}

	// Aggregation queries have bounded result sizes:
	// - global aggregation (no GROUP BY) returns exactly one row
	// - GROUP BY aggregation returns at most one row per distinct group value
	// Both are safe without a limit, so exempt them from the limit requirement.
	hasAgg := len(t.userAggregates) > 0

	if userPlanAlwaysTrue && t.Limit == typeutil.Unlimited && !hasAgg {
		return merr.WrapErrParameterInvalidMsg("empty expression should be used with limit")
	}

	// convert partition names only when requery is false
	if !t.reQuery {
		partitionNames := t.request.GetPartitionNames()
		if t.partitionKeyMode {
			expr, err := exprutil.ParseExprFromPlan(t.plan)
			if err != nil {
				return err
			}
			partitionKeys := exprutil.ParseKeys(expr, exprutil.PartitionKey)
			hashedPartitionNames, err := AssignPartitionKeys(ctx, t.GetMetaCache(), t.request.GetDbName(), t.request.CollectionName, t.schema.CollectionSchema, partitionKeys)
			if err != nil {
				return err
			}

			partitionNames = append(partitionNames, hashedPartitionNames...)
		}
		t.PartitionIDs, err = GetPartitionIDs(ctx, t.GetMetaCache(), t.request.GetDbName(), t.request.CollectionName, partitionNames)
		if err != nil {
			return err
		}
	}

	// count(*) without GROUP BY is a single-value result, pagination is meaningless.
	// But count(*) with GROUP BY + limit is valid (limits the number of groups returned).
	if t.hasCountStar() && t.queryParams.limit != typeutil.Unlimited && len(t.GetGroupByFieldIds()) == 0 {
		return merr.WrapErrParameterInvalidMsg("count entities with pagination is not allowed")
	}

	t.SerializedExprPlan, _, err = MarshalPlanWithMembershipFilterSizeLimit(t.plan, 0)
	if err != nil {
		return err
	}
	t.PkFilter = checkSegmentFilter(t.plan)
	// Set username for this query request,
	if username, _ := GetCurUserFromContext(ctx); username != "" {
		t.Username = username
	}

	collectionInfo, err2 := t.GetMetaCache().GetCollectionInfo(ctx, t.request.GetDbName(), collectionName, t.CollectionID)
	if err2 != nil {
		log.Warn(ctx, "Proxy::QueryTask::PreExecute failed to GetCollectionInfo from cache",
			mlog.String("collectionName", collectionName), mlog.Int64("collectionID", t.CollectionID),
			mlog.Err(err2))
		return err2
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
	// Forward the resolved level: QueryView and the delegator plan the read by
	// it, so it must match the level the guarantee timestamp was computed from.
	t.ConsistencyLevel = consistencyLevel

	// update actual consistency level
	accesslog.SetActualConsistencyLevel(ctx, consistencyLevel)

	// use collection schema updated timestamp if it's greater than calculate guarantee timestamp
	// this make query view updated happens before new read request happens
	// see also schema change design
	if collectionInfo.UpdateTimestamp > guaranteeTs {
		guaranteeTs = collectionInfo.UpdateTimestamp
	}

	t.GuaranteeTimestamp = guaranteeTs
	// Extract physical time for entity-level TTL (issue #47413)
	physicalTimeMs, _ := tsoutil.ParseHybridTs(guaranteeTs)
	t.EntityTtlPhysicalTime = uint64(physicalTimeMs * 1000)
	// need modify mvccTs and guaranteeTs for iterator specially
	if t.queryParams.isIterator {
		if t.request.GetGuaranteeTimestamp() > 0 {
			t.MvccTimestamp = t.request.GetGuaranteeTimestamp()
		} else {
			// Choose one snapshot before any shard executes, including the
			// first page. Every retry and subsequent page retains this value.
			t.MvccTimestamp = t.BeginTs()
		}
		if t.MvccTimestamp != 0 {
			t.GuaranteeTimestamp = t.MvccTimestamp
			physicalTimeMs, _ = tsoutil.ParseHybridTs(t.MvccTimestamp)
			t.EntityTtlPhysicalTime = uint64(physicalTimeMs * 1000)
		}
	}
	t.IsIterator = queryParams.isIterator

	collectionTTL := metacache.GetCollectionTTL(t.schema.GetProperties())
	if collectionTTL != 0 {
		ttlTimestamp := t.GetBase().GetTimestamp()
		if t.queryParams.isIterator && t.MvccTimestamp != 0 {
			ttlTimestamp = t.MvccTimestamp
		}
		physicalTime := tsoutil.PhysicalTime(ttlTimestamp)
		expireTime := physicalTime.Add(-time.Duration(collectionTTL))
		t.CollectionTtlTimestamps = tsoutil.ComposeTSByTime(expireTime)
		// preventing overflow, abort
		if t.CollectionTtlTimestamps > ttlTimestamp {
			return merr.WrapErrServiceInternalMsg("ttl timestamp overflow, base timestamp: %d, ttl duration %v", ttlTimestamp, collectionTTL)
		}
	}
	deadline, ok := t.TraceCtx().Deadline()
	if ok {
		t.TimeoutTimestamp = tsoutil.ComposeTSByTime(deadline)
	}

	t.DbID = 0 // TODO
	log.Debug(ctx, "Query PreExecute done.",
		mlog.Uint64("guarantee_ts", guaranteeTs),
		mlog.Uint64("mvcc_ts", t.GetMvccTimestamp()),
		mlog.Uint64("timeout_ts", t.GetTimeoutTimestamp()),
		mlog.Uint64("collection_ttl_timestamps", t.CollectionTtlTimestamps))
	return nil
}

func (t *QueryTask) executeLegacy(ctx context.Context) error {
	if t.viewQueryClient == nil {
		return merr.WrapErrServiceInternalMsg("view query client is not initialized")
	}
	tr := timerecord.NewTimeRecorder(fmt.Sprintf("proxy execute query %d", t.ID()))
	defer tr.CtxElapse(ctx, "done")

	t.resultBuf = typeutil.NewConcurrentSet[*internalpb.RetrieveResults]()
	start := time.Now()
	if err := t.executeByQueryView(ctx); err != nil {
		return err
	}
	t.executeStart = start
	return nil
}

func (t *QueryTask) executeByQueryView(ctx context.Context) error {
	binding := &frame.ReadBinding{
		DBName: t.request.GetDbName(), ResolvedCollectionName: t.collectionName,
		CollectionID: t.GetCollectionID(), ReadSchema: t.schema.CollectionSchema, PartitionIDs: t.GetPartitionIDs(),
		ConsistencyLevel: t.GetConsistencyLevel(), GuaranteeTimestamp: t.GetGuaranteeTimestamp(),
		BarrierMVCC: t.MvccTimestamp, RetainedPlans: t.queryViewPlans, IsIterator: t.GetIsIterator(),
		CollectionTTLTimestamps: t.GetCollectionTtlTimestamps(), EntityTTLPhysicalTime: t.GetEntityTtlPhysicalTime(),
	}
	if binding.IsIterator && t.request.GetGuaranteeTimestamp() == 0 {
		binding.SessionTs = t.MvccTimestamp
	}
	plan := frame.CompiledQueryPlan{
		Request: t.RetrieveRequest, Binding: binding,
		ReduceStreamChunkBytes: paramtable.Get().ProxyCfg.ReduceStreamChunkBytes.GetAsInt(),
		MaxOutputSize:          paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64(),
	}
	switch {
	case agg.HasPercentile(t.Aggregates):
		plan.Purpose = frame.QueryPercentile
	case t.queryViewPlans != nil:
		plan.Purpose = frame.QueryRetained
	}
	scan := nodes.BatchQueryScanNode{
		ID: "query_scan", Plan: plan,
		Scanner:  queryclient.LegacyScanner{LegacyClient: t.viewQueryClient.Legacy()},
		Classify: loadErrorClassifier(t.node, t.GetCollectionID(), t.GetPartitionIDs()),
	}
	// Pin the selection and chunk size for the entire retry loop. Retained
	// reads, per-shard billing and percentile rescans all require a batch.
	var selected dag.Node[*frame.QueryBatch] = scan
	if plan.Purpose == frame.QueryOrdinary && !t.GetCollectQueryReadUsage() && paramtable.Get().ProxyCfg.EnableReduceStream.GetAsBool() {
		selected = nodes.StreamQueryNode(scan)
	}
	result, err := selected.Run(ctx, nil, nil)
	if err != nil {
		return err
	}
	batch := result.Output
	t.scanMeta = batch.QueryMeta
	if plan.Purpose == frame.QueryPercentile {
		t.queryViewPlans = batch.Plans
	}
	for _, r := range batch.Results {
		t.resultBuf.Insert(r)
	}
	return nil
}

func (t *QueryTask) readPercentileCandidates(ctx context.Context, scans []*planpb.Aggregate, readUsage *internalpb.QueryReadUsage) (*agg.FinalAggregationResult, error) {
	request := &internalpb.RetrieveRequest{
		GroupByFieldIds:       t.GroupByFieldIds,
		Aggregates:            scans,
		CollectQueryReadUsage: readUsage != nil,
	}
	output, err := t.viewQueryClient.Legacy().Query(ctx, &queryclient.LegacyQueryRequest{Req: request, Schema: t.schema.CollectionSchema, Plans: t.queryViewPlans, PercentileCandidates: true})
	if err != nil {
		return nil, err
	}
	for _, res := range output.Results {
		if readUsage != nil {
			if err := querymeter.AddReadUsage(readUsage, res.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return nil, err
			}
		}
		t.storageCost.ScannedRemoteBytes += res.GetScannedRemoteBytes()
		t.storageCost.ScannedTotalBytes += res.GetScannedTotalBytes()
		t.totalRelatedDataSize += res.GetCostAggregation().GetTotalRelatedDataSize()
	}
	reducer := agg.NewGroupAggReducer(t.GroupByFieldIds, scans, -1, t.schema.CollectionSchema)
	parts, err := reducer.DecodeInternalResults(output.Results)
	if err != nil {
		return nil, err
	}
	return reducer.ReduceForFinal(ctx, parts)
}

func (t *QueryTask) postExecuteLegacy(ctx context.Context) error {
	tr := timerecord.NewTimeRecorder("queryTask PostExecute")
	defer func() {
		tr.CtxElapse(ctx, "done")
	}()

	log := mlog.With(mlog.Int64("collection", t.GetCollectionID()),
		mlog.Int64s("partitionIDs", t.GetPartitionIDs()),
		mlog.String("requestType", t.getQueryLabel()))

	var err error

	batch := &frame.QueryBatch{QueryMeta: t.scanMeta}
	t.allQueryCnt = 0
	select {
	case <-t.TraceCtx().Done():
		log.Warn(ctx, "proxy", mlog.Int64("Query: wait to finish failed, timeout!, msgID:", t.ID()))
		return merr.Wrapf(t.TraceCtx().Err(), "Query wait to finish timeout, msgID=%d", t.ID())
	default:
		log.Debug(ctx, "all queries are finished or canceled")
		t.resultBuf.Range(func(res *internalpb.RetrieveResults) bool {
			batch.Results = append(batch.Results, res)
			t.allQueryCnt += res.GetAllRetrieveCount()
			log.Debug(ctx, "proxy receives one query result", mlog.Int64("sourceID", res.GetBase().GetSourceID()))
			return true
		})
	}
	// Locally materialized inputs may enter PostExecute without a scan.
	if batch.Binding == nil {
		batch = frame.NewQueryBatch(batch.Results, &frame.ReadBinding{ReadSchema: t.schema.CollectionSchema}, t.queryViewPlans, frame.QueryOrdinary)
	}
	batch.Public = !t.IsInternalTask()
	t.storageCost = batch.ScanCost
	t.totalRelatedDataSize = batch.RelatedDataSize
	readUsage := batch.ReadUsage
	if t.GetCollectQueryReadUsage() && readUsage == nil {
		readUsage = &internalpb.QueryReadUsage{}
		for _, result := range batch.Results {
			if err := querymeter.AddReadUsage(readUsage, result.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return err
			}
		}
	}
	recordExecFeatures(!t.internalTask && t.plan.GetPlanOptions().GetCollectFeatureBits(), batch.FeatureBits, t.storageCost.ScannedRemoteBytes)

	metrics.ProxyDecodeResultLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), t.getQueryLabel()).Observe(0.0)
	tr.CtxRecord(ctx, "reduceResultStart")

	// Use the same complete group ordering as segcore, QN, and Delegator.
	var orderByFields []*orderby.OrderByField
	if len(t.OrderByFields) > 0 {
		orderByFields, err = orderby.ConvertFromPlanOrderByFields(t.OrderByFields, t.schema.CollectionSchema)
		if err != nil {
			log.Warn(ctx, "fail to convert order by fields", mlog.Err(err))
			return err
		}
	}

	primaryFieldSchema, err := t.schema.GetPkField()
	if err != nil {
		log.Warn(ctx, "failed to get primary field schema", mlog.Err(err))
		return err
	}

	// calc_distance: keep the synthetic distance column through the ORDER BY
	// remap. The ORDER BY pipeline rebuilds FieldsData from this id list
	// (FieldIDRemapOperator) and would otherwise drop the QueryNode's synthetic
	// distance column (FieldId common.CalcDistanceFieldID) while PostExecute
	// still advertises its name in output_fields. Appending it last keeps the
	// column position aligned with the output_fields order.
	outputFieldIDs := queryclient.FilterSystemFields(t.GetOutputFieldsId())
	if t.queryParams.calcDistance != nil {
		outputFieldIDs = append(outputFieldIDs, common.CalcDistanceFieldID)
	}
	pipeline, err := NewQueryPipeline(
		t.schema.CollectionSchema,
		t.queryParams.limit,
		t.queryParams.offset,
		t.queryParams.reduceType,
		orderByFields,
		t.GetGroupByFieldIds(),
		t.GetAggregates(),
		t.aggregationFieldMap,
		outputFieldIDs,
		func(ctx context.Context, scans []*planpb.Aggregate) (*agg.FinalAggregationResult, error) {
			return t.readPercentileCandidates(ctx, scans, readUsage)
		},
		t.postProcessPlan,
	)
	if err != nil {
		log.Warn(ctx, "fail to create query pipeline", mlog.Err(err))
		return err
	}
	output, err := pipeline.reduce(ctx, batch)
	if err != nil {
		log.Warn(ctx, "fail to reduce query result", mlog.Err(err))
		return err
	}
	// The percentile rescan has now finished adding to the request-level usage.
	var calcDistanceOutputName string
	if t.queryParams.calcDistance != nil {
		calcDistanceOutputName = t.queryParams.calcDistance.OutputName
	}
	var maxOutputSize int64
	if t.postProcessPlan != nil {
		maxOutputSize = paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	}
	wire := nodes.QueryWireFinalizeNode{Wire: frame.QueryWireSpec{
		WireSpec: frame.WireSpec{
			IsIterator: t.queryParams.isIterator, GuaranteeTimestamp: t.request.GetGuaranteeTimestamp(), SessionTs: t.MvccTimestamp,
			Timezone: t.resolvedTimezoneStr, TimeFields: t.queryParams.extractTimeFields,
			MeasureReturnedBytes: readUsage != nil && !t.IsInternalTask(),
			OnReduced: func() {
				metrics.ProxyReduceResultLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), t.getQueryLabel()).Observe(float64(tr.RecordSpan().Microseconds()) / 1000.0)
			},
		},
		OutputFieldIDs: pipeline.outputFieldIDs, OutputFields: t.userOutputFields,
		CalcDistanceOutputName: calcDistanceOutputName, MaxOutputSize: maxOutputSize,
		Requery: t.reQuery, CollectionName: t.collectionName, PrimaryFieldName: primaryFieldSchema.GetName(),
	}}
	final := *output
	final.ReadUsage = readUsage
	response, err := wire.Finalize(ctx, &final)
	if err != nil {
		return err
	}
	t.result = response.Result
	t.readUsage = response.ReadUsage
	if wire.Wire.MeasureReturnedBytes {
		t.usageBytes, err = querymeter.SplitReadBytes(t.readUsage, response.ReturnedBytes)
		if err != nil {
			return err
		}
	}
	if !t.executeStart.IsZero() {
		metrics.ProxyQueryExecuteLatency.WithLabelValues(paramtable.GetStringNodeID(), t.getQueryLabel(), "query").
			Observe(float64(time.Since(t.executeStart).Microseconds()) / 1000.0)
	}
	log.Debug(ctx, "Query PostExecute done")
	return nil
}

// IDs2Expr converts ids slices to bool expresion with specified field name
func IDs2Expr(fieldName string, ids *schemapb.IDs) string {
	var idsStr string
	switch ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		idsStr = strings.Trim(strings.Join(strings.Fields(fmt.Sprint(ids.GetIntId().GetData())), ", "), "[]")
	case *schemapb.IDs_StrId:
		strs := lo.Map(ids.GetStrId().GetData(), func(str string, _ int) string {
			return fmt.Sprintf("\"%s\"", str)
		})
		idsStr = strings.Trim(strings.Join(strs, ", "), "[]")
	}

	return fieldName + " in [ " + idsStr + " ]"
}

func reduceRetrieveResults(ctx context.Context, retrieveResults []*internalpb.RetrieveResults, queryParams *queryParams) (*milvuspb.QueryResults, error) {
	mlog.Debug(ctx, "reduceInternalRetrieveResults", mlog.Int("len(retrieveResults)", len(retrieveResults)))
	var (
		ret     = &milvuspb.QueryResults{}
		loopEnd int
	)

	// Detect if this is an element-level query
	isElementLevel := len(retrieveResults) > 0 && retrieveResults[0].GetElementLevel()

	validRetrieveResults := []*internalpb.RetrieveResults{}
	for _, r := range retrieveResults {
		size := typeutil.GetSizeOfIDs(r.GetIds())
		if r == nil || len(r.GetFieldsData()) == 0 || size == 0 {
			continue
		}
		// Validate element-level consistency: if any result is element-level, all
		// must be. The flag and element_indices come from querynode results, never
		// from the request, so a mismatch is an internal contract violation.
		if isElementLevel && !r.GetElementLevel() {
			return nil, merr.WrapErrServiceInternalMsg("inconsistent element-level flag: expected all results to be element-level")
		}
		// Validate element_indices length matches ids length for element-level
		if isElementLevel && len(r.GetElementIndices()) != size {
			return nil, merr.WrapErrServiceInternalMsg("element_indices length (%d) does not match ids length (%d)", len(r.GetElementIndices()), size)
		}
		validRetrieveResults = append(validRetrieveResults, r)
		loopEnd += size
	}

	if len(validRetrieveResults) == 0 {
		return ret, nil
	}

	cursors := make([]int64, len(validRetrieveResults))
	idxComputers := make([]*typeutil.FieldDataIdxComputer, len(validRetrieveResults))
	for i, vr := range validRetrieveResults {
		idxComputers[i] = typeutil.NewFieldDataIdxComputer(vr.GetFieldsData())
	}

	// Used in element-level query to limit the number of elements returned
	elementLimit := -1
	if queryParams != nil && queryParams.limit != typeutil.Unlimited {
		// IReduceInOrderForBest will try to get as many results as possible
		// so loopEnd in this case will be set to the sum of all results' size
		// to get as many qualified results as possible
		if reduce.ShouldUseInputLimit(queryParams.reduceType) {
			if !isElementLevel {
				loopEnd = int(queryParams.limit)
			}
			elementLimit = int(queryParams.limit)
		}
	}

	// handle offset
	if queryParams != nil && queryParams.offset > 0 {
		var skipped int64
		for skipped < queryParams.offset {
			sel, drainOneResult := typeutil.SelectMinPK(validRetrieveResults, cursors)
			if sel == -1 || (reduce.ShouldStopWhenDrained(queryParams.reduceType) && drainOneResult) {
				return ret, nil
			}
			if isElementLevel {
				elemIndices := validRetrieveResults[sel].GetElementIndices()[cursors[sel]]
				indicesCount := int64(len(elemIndices.GetIndices()))
				if skipped+indicesCount > queryParams.offset {
					elemIndices.Indices = elemIndices.Indices[queryParams.offset-skipped:]
					break
				} else {
					skipped += indicesCount
				}
			} else {
				skipped++
			}
			cursors[sel]++
		}
	}

	ret.FieldsData = typeutil.PrepareResultFieldData(validRetrieveResults[0].GetFieldsData(), int64(loopEnd))
	var retSize int64
	var availableCount int // for element-level: element count; for doc-level: doc count
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	for j := 0; j < loopEnd && (elementLimit == -1 || availableCount < elementLimit); j++ {
		sel, drainOneResult := typeutil.SelectMinPK(validRetrieveResults, cursors)
		if sel == -1 || (reduce.ShouldStopWhenDrained(queryParams.reduceType) && drainOneResult) {
			break
		}

		// Get element indices for element-level query
		elemCount := 1 // default for doc-level
		if isElementLevel {
			elemIndices := validRetrieveResults[sel].GetElementIndices()[cursors[sel]]
			elemCount = len(elemIndices.GetIndices())
			ret.ElementIndices = append(ret.ElementIndices, nodes.ConvertInternalElementIndicesToMilvus(elemIndices))
		}

		fieldIdxs := idxComputers[sel].Compute(cursors[sel])
		retSize += typeutil.AppendFieldData(ret.FieldsData, validRetrieveResults[sel].GetFieldsData(), cursors[sel], fieldIdxs...)
		availableCount += elemCount

		// limit retrieve result to avoid oom
		if retSize > maxOutputSize {
			return nil, merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputSize)
		}

		cursors[sel]++
	}

	return ret, nil
}
