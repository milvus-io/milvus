package frontend

import (
	"context"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/featureusage"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryPlan holds the schema-bound request and projection used by one execution attempt.
type QueryPlan struct {
	*internalpb.RetrieveRequest
	request                *milvuspb.QueryRequest
	schema                 *schemaInfo
	plan                   *planpb.PlanNode
	queryParams            *queryParams
	maxOutputSize          int64
	translatedOutputFields []string
	userOutputFields       []string
	userDynamicFields      []string
	userAggregates         []agg.AggregateBase
	aggregationFieldMap    *agg.AggregationFieldMap
	resolvedTimezoneStr    string
	collectFeatures        bool
	features               featureusage.FeatureSet
	retained               bool
}
type queryParams struct {
	limit               int64
	offset              int64
	reduceType          reduce.IReduceType
	isIterator          bool
	collectionID        int64
	groupByFields       []string
	orderByFields       []string // NEW: ORDER BY field specifications (e.g., "price:desc")
	extractTimeFields   []string
	queryIteratorCursor *planpb.QueryIteratorCursor
}

func isSupportedGroupByFieldType(dt schemapb.DataType) bool {
	switch dt {
	case schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_VarChar,
		schemapb.DataType_Timestamptz:
		return true
	default:
		return false
	}
}

func validateGroupByFieldSchema(field *schemapb.FieldSchema) error {
	if field == nil {
		return merr.WrapErrParameterInvalidMsg("group by field schema is nil")
	}
	if !isSupportedGroupByFieldType(field.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg(
			"group by field %s has unsupported data type %s", field.GetName(), field.GetDataType().String(),
		)
	}
	return nil
}

func translateGroupByFieldIds(groupByFieldNames []string, schema *schemapb.CollectionSchema) ([]UniqueID, error) {
	if len(groupByFieldNames) == 0 {
		return nil, nil
	}

	fieldNameToSchema := make(map[string]*schemapb.FieldSchema, len(schema.Fields))
	for _, field := range schema.Fields {
		fieldNameToSchema[field.Name] = field
	}

	groupByFieldIds := make([]UniqueID, 0, len(groupByFieldNames))
	for _, groupByField := range groupByFieldNames {
		groupByField = strings.TrimSpace(groupByField)
		fieldSchema, found := fieldNameToSchema[groupByField]
		if !found {
			return nil, merr.WrapErrParameterInvalidMsg("field %s not exist", groupByField)
		}
		if err := validateGroupByFieldSchema(fieldSchema); err != nil {
			return nil, err
		}
		groupByFieldIds = append(groupByFieldIds, fieldSchema.GetFieldID())
	}
	return groupByFieldIds, nil
}

// validateOrderByFieldsWithGroupBy validates that ORDER BY fields are compatible with GROUP BY.
// When GROUP BY is used, ORDER BY can only reference columns in the GROUP BY clause.
// ORDER BY on aggregate expressions (e.g., count(*)) is not yet supported and is
// explicitly rejected. This restriction may be lifted in a future release.
func validateOrderByFieldsWithGroupBy(
	orderByFieldSpecs []string,
	groupByFields []string,
	aggregates []agg.AggregateBase,
) error {
	if len(orderByFieldSpecs) == 0 {
		return nil
	}

	// If no GROUP BY and no aggregates, any field is valid for ORDER BY
	hasGroupBy := len(groupByFields) > 0 || len(aggregates) > 0
	if !hasGroupBy {
		return nil
	}

	// Build set of valid ORDER BY targets (GROUP BY columns only)
	validTargets := make(map[string]bool)

	// Add GROUP BY fields as valid targets
	for _, field := range groupByFields {
		validTargets[strings.ToLower(strings.TrimSpace(field))] = true
	}

	// Validate each ORDER BY field
	for _, spec := range orderByFieldSpecs {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}

		// Extract field name (remove direction suffix like ":desc").
		// Only colon-separated format is supported (e.g., "price:desc").
		// Space-separated format (e.g., "price desc") is NOT supported.
		parts := strings.Split(spec, ":")
		fieldName := strings.ToLower(strings.TrimSpace(parts[0]))

		// Reject aggregate expressions — not yet supported
		if isAgg, _, _ := agg.MatchAggregationExpression(fieldName); isAgg {
			return merr.WrapErrParameterInvalidMsg(
				"ORDER BY on aggregate expression '%s' is not yet supported",
				fieldName,
			)
		}

		if !validTargets[fieldName] {
			return merr.WrapErrParameterInvalidMsg(
				"ORDER BY field '%s' is not valid: when using GROUP BY or aggregates, "+
					"ORDER BY can only reference GROUP BY columns. "+
					"Valid targets are: %v",
				fieldName, getValidTargetList(groupByFields, aggregates),
			)
		}
	}

	return nil
}

// getValidTargetList returns a formatted list of valid ORDER BY targets for error messages.
// The aggregates parameter is currently unused because ORDER BY on aggregate expressions
// (e.g., count(*)) is not yet supported. When enabled in the future, aggregate original
// names should be appended to the target list.
func getValidTargetList(groupByFields []string, _ []agg.AggregateBase) []string {
	targets := make([]string, 0, len(groupByFields))
	targets = append(targets, groupByFields...)
	return targets
}

// translateOrderByFields converts ORDER BY field specifications to planpb.OrderByField messages.
// Delegates parsing to orderby.ParseOrderByFields to ensure consistent behavior
// (direction validation, nullsFirst defaults) between C++ segcore and Go proxy pipeline.
func translateOrderByFields(orderByFieldSpecs []string, groupByFieldIDs []int64, schema *schemapb.CollectionSchema) ([]*planpb.OrderByField, error) {
	parsed, err := orderby.ParseOrderByFields(orderByFieldSpecs, schema)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg(err.Error())
	}
	parsed, err = orderby.AppendGroupByTieBreakers(parsed, groupByFieldIDs, schema)
	if err != nil {
		return nil, err
	}
	if len(parsed) == 0 {
		return nil, nil
	}

	result := make([]*planpb.OrderByField, len(parsed))
	for i, f := range parsed {
		result[i] = &planpb.OrderByField{
			FieldId:    f.FieldID,
			Ascending:  f.Ascending,
			NullsFirst: f.NullsFirst,
		}
	}
	return result, nil
}

// translateToOutputFieldIDs translates output fields name to output fields id.
// If no output fields specified, return only pk field
func translateToOutputFieldIDs(outputFields []string, schema *schemapb.CollectionSchema) ([]UniqueID, error) {
	outputFieldIDs := make([]UniqueID, 0, len(outputFields)+1)
	if len(outputFields) == 0 {
		for _, field := range schema.Fields {
			if field.IsPrimaryKey {
				outputFieldIDs = append(outputFieldIDs, field.FieldID)
			}
		}
	} else {
		var pkFieldID UniqueID
		for _, field := range schema.Fields {
			if field.IsPrimaryKey {
				pkFieldID = field.FieldID
			}
		}
		for _, reqField := range outputFields {
			var fieldFound bool
			for _, field := range schema.Fields {
				if reqField == field.Name {
					outputFieldIDs = append(outputFieldIDs, field.FieldID)
					fieldFound = true
					break
				}
			}

			if !fieldFound {
			structFieldLoop:
				for _, structField := range schema.StructArrayFields {
					for _, field := range structField.Fields {
						if reqField == field.Name {
							outputFieldIDs = append(outputFieldIDs, field.FieldID)
							fieldFound = true
							break structFieldLoop
						}
					}
				}
			}

			if !fieldFound {
				return nil, merr.WrapErrParameterInvalidMsg("field %s not exist", reqField)
			}
		}

		// pk field needs to be in output field list
		var pkFound bool
		for _, outputField := range outputFieldIDs {
			if outputField == pkFieldID {
				pkFound = true
				break
			}
		}

		if !pkFound {
			outputFieldIDs = append(outputFieldIDs, pkFieldID)
		}
	}
	return outputFieldIDs, nil
}

func filterSystemFields(outputFieldIDs []UniqueID) []UniqueID {
	filtered := make([]UniqueID, 0, len(outputFieldIDs))
	for _, outputFieldID := range outputFieldIDs {
		if !common.IsSystemField(outputFieldID) {
			filtered = append(filtered, outputFieldID)
		}
	}
	return filtered
}

// parseQueryParams get limit and offset from queryParamsPair, both are optional.
func parseQueryParams(queryParamsPair []*commonpb.KeyValuePair, largeTopKEnabled bool, pkDataType schemapb.DataType) (*queryParams, error) {
	var (
		limit             int64
		offset            int64
		reduceStopForBest bool
		isIterator        bool
		err               error
		collectionID      int64
		extractTimeFields []string
	)
	reduceStopForBestStr, err := funcutil.GetAttrByKeyFromRepeatedKV(ReduceStopForBestKey, queryParamsPair)
	// if reduce_stop_for_best is provided
	if err == nil {
		reduceStopForBest, err = strconv.ParseBool(reduceStopForBestStr)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("true or false", reduceStopForBestStr,
				"value for reduce_stop_for_best is invalid")
		}
	}

	isIteratorStr, err := funcutil.GetAttrByKeyFromRepeatedKV(IteratorField, queryParamsPair)
	// if reduce_stop_for_best is provided
	if err == nil {
		isIterator, err = strconv.ParseBool(isIteratorStr)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("true or false", isIteratorStr,
				"value for iterator field is invalid")
		}
	}

	collectionIdStr, err := funcutil.GetAttrByKeyFromRepeatedKV(CollectionID, queryParamsPair)
	if err == nil {
		collectionID, err = strconv.ParseInt(collectionIdStr, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("int value for collection_id", CollectionID,
				"value for collection id is invalid")
		}
	}

	reduceType := reduce.IReduceNoOrder
	if isIterator {
		if reduceStopForBest {
			reduceType = reduce.IReduceInOrderForBest
		} else {
			reduceType = reduce.IReduceInOrder
		}
	}

	limit = typeutil.Unlimited
	isLimitProvided := false
	limitStr, err := funcutil.GetAttrByKeyFromRepeatedKV(LimitKey, queryParamsPair)
	// if limit is provided
	if err == nil {
		isLimitProvided = true
		limit, err = strconv.ParseInt(limitStr, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("%s [%s] is invalid", LimitKey, limitStr)
		}
	}
	if isLimitProvided {
		offsetStr, err := funcutil.GetAttrByKeyFromRepeatedKV(OffsetKey, queryParamsPair)
		// if offset is provided
		if err == nil {
			offset, err = strconv.ParseInt(offsetStr, 0, 64)
			if err != nil {
				return nil, merr.WrapErrParameterInvalidMsg("%s [%s] is invalid", OffsetKey, offsetStr)
			}
		}
		// validate max result window.
		if err = ValidateMaxQueryResultWindow(offset, limit, largeTopKEnabled); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("invalid max query result window, %v", err)
		}
	}

	extractTimeFieldsStr, err := funcutil.GetAttrByKeyFromRepeatedKV(TimefieldsKey, queryParamsPair)
	if err == nil {
		extractTimeFields = strings.FieldsFunc(extractTimeFieldsStr, func(r rune) bool {
			return r == ',' || r == ' '
		})
	}

	// parse group by fields
	groupByFieldsStr, err := funcutil.GetAttrByKeyFromRepeatedKV(GroupByFieldsKey, queryParamsPair)
	var groupByFields []string
	if err == nil {
		splitFields := strings.Split(groupByFieldsStr, ",")
		for _, field := range splitFields {
			trimmed := strings.TrimSpace(field)
			if trimmed != "" {
				groupByFields = append(groupByFields, trimmed)
			}
		}
	}

	// parse order by fields (e.g., "price:desc,rating:asc"). Only colon-separated format is supported.
	orderByFieldsStr, err := funcutil.GetAttrByKeyFromRepeatedKV(OrderByFieldsKey, queryParamsPair)
	var orderByFields []string
	if err == nil {
		splitFields := strings.Split(orderByFieldsStr, ",")
		for _, field := range splitFields {
			trimmed := strings.TrimSpace(field)
			if trimmed != "" {
				orderByFields = append(orderByFields, trimmed)
			}
		}
	}

	queryIteratorCursor, err := parseQueryIteratorCursor(queryParamsPair, isIterator, pkDataType)
	if err != nil {
		return nil, err
	}

	return &queryParams{
		limit:               limit,
		offset:              offset,
		reduceType:          reduceType,
		isIterator:          isIterator,
		collectionID:        collectionID,
		groupByFields:       groupByFields,
		orderByFields:       orderByFields,
		queryIteratorCursor: queryIteratorCursor,
		extractTimeFields:   extractTimeFields,
	}, nil
}

func parseQueryIteratorCursor(queryParamsPair []*commonpb.KeyValuePair, isIterator bool, pkDataType schemapb.DataType) (*planpb.QueryIteratorCursor, error) {
	lastPK, hasLastPK := funcutil.TryGetAttrByKeyFromRepeatedKV(QueryIterLastPKKey, queryParamsPair)
	lastOffsetStr, hasLastOffset := funcutil.TryGetAttrByKeyFromRepeatedKV(QueryIterLastOffsetKey, queryParamsPair)
	if !hasLastPK && !hasLastOffset {
		return nil, nil
	}
	if !isIterator {
		return nil, merr.WrapErrParameterInvalidMsg(
			"invalid query iterator cursor params: %s and %s can only be used when iterator=true",
			QueryIterLastPKKey, QueryIterLastOffsetKey)
	}
	if !hasLastPK || !hasLastOffset {
		return nil, merr.WrapErrParameterInvalidMsg(
			"incomplete query iterator cursor params: %s and %s must be provided together, has_last_pk=%t, has_last_element_offset=%t",
			QueryIterLastPKKey, QueryIterLastOffsetKey, hasLastPK, hasLastOffset)
	}

	lastOffset, err := strconv.ParseInt(lastOffsetStr, 0, 64)
	if err != nil || lastOffset < 0 {
		return nil, merr.WrapErrParameterInvalid("non-negative int value", lastOffsetStr,
			"value for query iterator last element offset is invalid")
	}

	cursor := &planpb.QueryIteratorCursor{
		LastElementOffset: lastOffset,
	}
	switch pkDataType {
	case schemapb.DataType_Int64:
		lastIntPK, err := strconv.ParseInt(lastPK, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("int64 primary key", lastPK,
				"value for query iterator last primary key is invalid")
		}
		cursor.LastIntPk = &lastIntPK
	case schemapb.DataType_VarChar:
		cursor.LastStrPk = &lastPK
	default:
		return nil, merr.WrapErrParameterInvalidMsg("unsupported primary key type %s for query iterator cursor", pkDataType.String())
	}
	return cursor, nil
}

func getPrimaryKeyDataType(schema *schemapb.CollectionSchema) schemapb.DataType {
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() {
			return field.GetDataType()
		}
	}
	return schemapb.DataType_None
}

func (t *QueryPlan) createPlanArgs(ctx context.Context, visitorArgs *planparserv2.ParserVisitorArgs) error {
	schema := t.schema
	var err error
	if t.plan == nil {
		start := time.Now()
		t.plan, err = planparserv2.CreateRetrievePlanArgs(schema.SchemaHelper, t.request.Expr, t.request.GetExprTemplateValues(), visitorArgs)
		if err != nil {
			metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(t.GetBase().GetSourceID(), 10), metrics.QueryLabel, metrics.FailLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
			return WrapPlanCreationError(err, "failed to create query plan")
		}
		CollectExprTemplateFeatures(t.request.GetExprTemplateValues(), t.featureSink())
		CollectExecFeatureBits(t.plan, t.collectFeatures)
		metrics.ProxyParseExpressionLatency.WithLabelValues(strconv.FormatInt(t.GetBase().GetSourceID(), 10), metrics.QueryLabel, metrics.SuccessLabel).Observe(float64(time.Since(start).Microseconds()) / 1000.0)
	}
	// parse output fields names
	originalOuputFields := t.request.GetOutputFields()
	t.translatedOutputFields, t.userOutputFields, t.userDynamicFields, t.userAggregates, _, err = TranslateOutputFields(t.request.GetOutputFields(), t.schema, false)
	CollectOutputFieldFeatures(t.userDynamicFields, t.translatedOutputFields, t.schema, t.featureSink())
	CollectQueryAggregationFeatures(t.userAggregates, t.featureSink())
	if err != nil {
		return err
	}

	// parse aggregates
	t.plan.GetQuery().Aggregates = agg.AggregatesToPB(t.userAggregates)
	t.Aggregates = t.plan.GetQuery().GetAggregates()
	// parse group by field ids
	groupByFieldsIDs, err := translateGroupByFieldIds(t.queryParams.groupByFields, t.schema.CollectionSchema)
	if err != nil {
		return err
	}
	t.plan.GetQuery().GroupByFieldIds = groupByFieldsIDs
	t.GroupByFieldIds = groupByFieldsIDs

	// Validate ORDER BY fields compatibility with GROUP BY
	// When GROUP BY is used, ORDER BY can only reference groupBy columns or aggregate results
	if err := validateOrderByFieldsWithGroupBy(
		t.queryParams.orderByFields,
		t.queryParams.groupByFields,
		t.userAggregates,
	); err != nil {
		return err
	}

	// parse order by fields
	orderByFields, err := translateOrderByFields(t.queryParams.orderByFields, groupByFieldsIDs, t.schema.CollectionSchema)
	if err != nil {
		return err
	}
	t.plan.GetQuery().OrderByFields = orderByFields
	// Also populate on RetrieveRequest so QN/Delegator can read directly
	// without re-parsing serialized_expr_plan.
	t.OrderByFields = orderByFields
	if agg.HasPercentile(t.Aggregates) {
		if err := t.bindPercentiles(); err != nil {
			return err
		}
	}

	hasAgg := len(t.GroupByFieldIds) > 0 || len(t.Aggregates) > 0
	// parse output field ids
	if hasAgg {
		emptyOutputFields := make([]UniqueID, 0)
		t.OutputFieldsId = emptyOutputFields
		t.plan.OutputFieldIds = emptyOutputFields
		aggFieldMap, err := agg.NewAggregationFieldMap(originalOuputFields, t.queryParams.groupByFields, t.userAggregates)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg(err.Error())
		}
		t.aggregationFieldMap = aggFieldMap
	} else {
		outputFieldIDs, err := translateToOutputFieldIDs(t.translatedOutputFields, schema.CollectionSchema)
		if err != nil {
			return err
		}
		outputFieldIDs = append(outputFieldIDs, common.TimeStampField)
		t.OutputFieldsId = outputFieldIDs
		t.plan.OutputFieldIds = outputFieldIDs
		t.plan.DynamicFields = t.userDynamicFields
	}

	if err := t.prepareQueryFunctionChains(); err != nil {
		return err
	}

	mlog.Debug(ctx, "translate output fields to field ids",
		mlog.Int64s("OutputFieldsID", t.OutputFieldsId),
		mlog.String("requestType", t.GetQueryLabel()))
	return nil
}

// Percentiles on the same input share one physical summary.
func (t *QueryPlan) bindPercentiles() error {
	bucketOverrides := make(map[int64]uint32)
	for _, aggregate := range t.userAggregates {
		p, ok := aggregate.(*agg.PercentileAggregate)
		if !ok || p.Buckets == 0 {
			continue
		}
		if previous := bucketOverrides[p.FieldID()]; previous != 0 && previous != p.Buckets {
			return merr.WrapErrParameterInvalidMsg("percentile expressions on the same field must use the same bucket count (got %d and %d at %s)", previous, p.Buckets, p.OriginalName())
		}
		bucketOverrides[p.FieldID()] = p.Buckets
	}
	defaultBuckets := paramtable.Get().CommonCfg.PercentileBuckets.GetAsInt()
	for _, a := range t.Aggregates {
		if a.Op != planpb.AggregateOp_percentile {
			continue
		}
		buckets := bucketOverrides[a.GetFieldId()]
		if buckets == 0 {
			if defaultBuckets < 1 || defaultBuckets > planparserv2.MaxPercentileBuckets {
				return merr.WrapErrServiceInternalMsg("configured percentile bucket count must be between 1 and %d", planparserv2.MaxPercentileBuckets)
			}
			buckets = uint32(defaultBuckets)
		}
		a.Percentile = &planpb.PercentileScan{Buckets: buckets}
	}
	if t.plan.GetQuery().GetPredicates().GetRandomSampleExpr() != nil && agg.HasExactPercentile(t.userAggregates) {
		return merr.WrapErrParameterInvalidMsg("random_sample is not supported with exact percentile")
	}

	if t.queryParams.isIterator {
		return merr.WrapErrParameterInvalidMsg("percentile is not supported by Query iterator")
	}
	return nil
}

func (t *QueryPlan) hasCountStar() bool {
	for _, agg := range t.userAggregates {
		if agg.Name() == "count" && agg.FieldID() == 0 {
			return true
		}
	}
	return false
}

func (t *QueryPlan) featureSink() *featureusage.FeatureSet {
	if !t.collectFeatures {
		return nil
	}
	return &t.features
}

func (t *QueryPlan) prepareQueryFunctionChains() error {
	if len(t.request.GetFunctionChains()) == 0 {
		return nil
	}
	if t.plan.GetQuery() == nil || t.schema == nil || t.queryParams == nil {
		return merr.WrapErrServiceInternalMsg("Query chain preparation requires a query plan, schema and query params")
	}
	query := t.plan.GetQuery()
	if query.GetIsCount() || len(query.GetAggregates()) > 0 || len(query.GetGroupByFieldIds()) > 0 ||
		len(query.GetOrderByFields()) > 0 || t.queryParams.isIterator {
		return merr.WrapErrParameterInvalidMsg("Query chains do not support count, aggregation, group-by, order-by or iterator")
	}
	chains := t.request.GetFunctionChains()
	seen := make(map[schemapb.FunctionChainStage]struct{}, len(chains))
	forwarded := make([]*schemapb.FunctionChain, 0, len(chains))
	for i, pb := range chains {
		if pb == nil {
			return merr.WrapErrParameterInvalidMsg("query function chain[%d] is nil", i)
		}
		stage := pb.GetStage()
		if stage != schemapb.FunctionChainStage_FunctionChainStageQueryScan {
			return merr.WrapErrParameterInvalidMsg("function chain stage %s is not supported in Query", stage.String())
		}
		if _, exists := seen[stage]; exists {
			return merr.WrapErrParameterInvalidMsg("query function chain stage %s appears more than once", stage.String())
		}
		seen[stage] = struct{}{}
		if len(pb.GetOps()) == 0 {
			return merr.WrapErrParameterInvalidMsg("query function chain[%d] must contain at least one op", i)
		}
		forwarded = append(forwarded, proto.Clone(pb).(*schemapb.FunctionChain))
	}
	t.plan.QuerynodeFunctionChains = forwarded
	return nil
}

// BindQuery resolves a read against one published collection schema. Bound plans are private to a single execution attempt.
func BindQuery(ctx context.Context, req *model.QueryRequest, colInfo *model.CollectionMeta, metadata model.MetadataProvider, runtime model.RuntimeConfig, nodeID int64, timestamp uint64, observer model.QueryObserver, count bool, retained *planpb.PlanNode, partitions []int64) (*QueryPlan, error) {
	t := &QueryPlan{RetrieveRequest: &internalpb.RetrieveRequest{
		Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Retrieve, SourceID: nodeID, Timestamp: timestamp, MsgID: int64(timestamp)}, ReqID: nodeID, QueryLabel: req.Options.QueryLabel,
		CollectQueryReadUsage: req.Options.CollectReadUsage, Username: req.Options.Username, MvccTimestamp: req.BarrierMVCC,
		PartitionIDs: partitions, DbID: colInfo.DBID, CollectionID: colInfo.CollectionID,
	}, request: req.Req, schema: colInfo.Schema, retained: retained != nil}
	if t.QueryLabel == "" {
		t.QueryLabel = metrics.QueryLabel
	}
	if t.retained {
		t.plan = proto.CloneOf(retained)
	}
	if req.IDs != nil && !t.retained {
		pk, err := t.schema.GetPkField()
		if err != nil {
			return nil, err
		}
		t.plan = planparserv2.CreateRequeryPlan(pk, req.IDs)
	}
	if err := t.bind(ctx, req, colInfo, bindPartitions(metadata, colInfo), runtime, observer, count); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *QueryPlan) bind(ctx context.Context, req *model.QueryRequest, colInfo *model.CollectionMeta, metadata model.MetadataProvider, runtime model.RuntimeConfig, observer model.QueryObserver, count bool) error {
	t.collectFeatures = count && !req.Options.SkipFeatureCount && featureusage.Enabled()
	if t.collectFeatures {
		defer t.features.HitAll()
	}
	CollectCommonRequestFeatures(t.request, t.featureSink())
	CollectQueryFunctionChainFeature(t.request.GetFunctionChains(), t.featureSink())

	schema := t.schema
	var err error
	t.SchemaVersion = schema.GetVersion()
	if err := typeutil.ValidateTextRequiresStorageV3(t.schema.CollectionSchema, runtime.UseLoonFFI); err != nil {
		return merr.WrapErrParameterInvalidMsg("%s", err.Error())
	}
	if err := ValidateNoBlobField(t.schema.CollectionSchema); err != nil {
		return err
	}
	if err := common.CheckNamespaceUnsupported(t.request.Namespace); err != nil {
		return err
	}

	if schema.IsPartitionKeyCollection() && len(t.request.GetPartitionNames()) != 0 {
		return merr.WrapErrParameterInvalidMsg("not support manually specifying the partition names if partition key mode is used")
	}
	mustUsePartitionKey := req.Options.MustUsePartitionKey
	// Retained lookups and DML reads produce inputs for another operation.
	if !t.retained && !req.RequireComplete && t.QueryLabel != metrics.UpsertQueryLabel {
		mustUsePartitionKey = mustUsePartitionKey || runtime.MustUsePartitionKey
		t.maxOutputSize = runtime.MaxOutputSize
	}
	if mustUsePartitionKey && !schema.IsPartitionKeyCollection() {
		return merr.WrapErrParameterInvalidMsg("must use partition key in the query request " +
			"because the mustUsePartitionKey config is true")
	}

	// Upsert reads target the write partition, even when Query accepts patterns.
	explicitUpsert := !t.retained && t.QueryLabel == metrics.UpsertQueryLabel && len(t.request.PartitionNames) > 0
	for _, tag := range t.request.PartitionNames {
		if err := ValidatePartitionTag(tag, explicitUpsert); err != nil {
			mlog.Warn(ctx, "invalid partition name", mlog.String("partition name", tag))
			return err
		}
	}
	mlog.Debug(ctx, "Validate partition names.")

	// fetch search_growing from query param
	if t.IgnoreGrowing, err = IgnoreGrowing(t.request.GetQueryParams()); err != nil {
		return err
	}
	queryParams, err := parseQueryParams(t.request.GetQueryParams(), colInfo.QueryMode == common.QueryModeLargeTopK, getPrimaryKeyDataType(schema.CollectionSchema))
	if err != nil {
		return err
	}
	CollectQueryIteratorFeature(queryParams.isIterator, t.featureSink())
	CollectQueryParamKeyFeatures(t.request.GetQueryParams(), t.featureSink())
	if queryParams.collectionID > 0 && queryParams.collectionID != t.GetCollectionID() {
		if req.RequireComplete || req.ValidateReadSchema != nil {
			return merr.WrapErrCollectionNotFound(queryParams.collectionID)
		}
		return merr.WrapErrParameterInvalidMsg("Input collection id is not consistent to collectionID in the context," +
			"alias or database may have changed")
	}
	if req.ValidateReadSchema != nil {
		if err := req.ValidateReadSchema(t.schema); err != nil {
			return err
		}
	}
	for _, field := range req.Options.ExtraReadFields {
		id, ok := t.schema.MapFieldID(field)
		if !ok {
			return merr.WrapErrServiceInternalMsg("missing additional query read field %q", field)
		}
		t.QueryReadFieldIds = append(t.QueryReadFieldIds, id)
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

	if req.RequireComplete {
		queryParams.limit = typeutil.Unlimited
		queryParams.offset = 0
	}
	t.Limit = queryParams.limit + queryParams.offset

	timezone, err := ResolveTimezone(ctx, t.request.GetQueryParams(), colInfo)
	if err != nil {
		return err
	}
	t.resolvedTimezoneStr = timezone

	visitorArgs := &planparserv2.ParserVisitorArgs{Timezone: t.resolvedTimezoneStr, OnParsedExpr: ExprFeatureObserver(t.featureSink())}
	if err := t.createPlanArgs(ctx, visitorArgs); err != nil {
		return err
	}
	if req.RequireComplete && planparserv2.PlanContainsMembershipFilterUnsafeForDelete(t.plan) {
		return merr.WrapErrParameterInvalidMsg("membership_match with an approximate bloom filter blob cannot be used in delete expressions")
	}
	userPlanAlwaysTrue := planparserv2.IsAlwaysTruePlan(t.plan)
	if req.RequireComplete && userPlanAlwaysTrue {
		return merr.WrapErrParameterInvalidMsg("delete plan can't be empty or always true : %s", t.request.GetExpr())
	}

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

	if explicitUpsert {
		partitions, err := metadata.GetPartitions(ctx, t.request.GetDbName(), t.request.CollectionName)
		if err != nil {
			return err
		}
		t.PartitionIDs = make([]int64, len(t.request.PartitionNames))
		for i, name := range t.request.PartitionNames {
			id, ok := partitions[name]
			if !ok {
				return merr.WrapErrAsInputError(merr.WrapErrPartitionNotFound(name))
			}
			t.PartitionIDs[i] = id
		}
	} else if !t.retained {
		partitionNames := t.request.GetPartitionNames()
		if schema.IsPartitionKeyCollection() {
			expr, err := exprutil.ParseExprFromPlan(t.plan)
			if err != nil {
				return err
			}
			partitionKeys := exprutil.ParseKeys(expr, exprutil.PartitionKey)
			hashedPartitionNames, err := AssignPartitionKeys(ctx, metadata, t.request.GetDbName(), t.request.CollectionName, t.schema.CollectionSchema, partitionKeys)
			if err != nil {
				return err
			}

			partitionNames = append(partitionNames, hashedPartitionNames...)
		}
		t.PartitionIDs, err = GetPartitionIDs(ctx, metadata, t.request.GetDbName(), t.request.CollectionName, partitionNames, runtime.PartitionNameRegexp)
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
	t.PkFilter = CheckSegmentFilter(t.plan)

	guaranteeTs := t.request.GetGuaranteeTimestamp()
	var consistencyLevel commonpb.ConsistencyLevel
	useDefaultConsistency := t.request.GetUseDefaultConsistency()
	if useDefaultConsistency {
		consistencyLevel = colInfo.ConsistencyLevel
		guaranteeTs = ParseGuaranteeTsFromConsistency(guaranteeTs, t.GetBase().GetTimestamp(), consistencyLevel)
	} else {
		consistencyLevel = t.request.GetConsistencyLevel()
		// Compatibility logic, parse guarantee timestamp
		if consistencyLevel == 0 && guaranteeTs > 0 {
			guaranteeTs = ParseGuaranteeTs(guaranteeTs, t.GetBase().GetTimestamp())
		} else {
			// parse from guarantee timestamp and user input consistency level
			guaranteeTs = ParseGuaranteeTsFromConsistency(guaranteeTs, t.GetBase().GetTimestamp(), consistencyLevel)
		}
	}
	// Forward the resolved level: QueryView and the delegator plan the read by
	// it, so it must match the level the guarantee timestamp was computed from.
	t.ConsistencyLevel = consistencyLevel

	// update actual consistency level
	if observer != nil {
		observer.OnConsistencyResolved(ctx, consistencyLevel)
	}

	// use collection schema updated timestamp if it's greater than calculate guarantee timestamp
	// this make query view updated happens before new read request happens
	// see also schema change design
	if colInfo.UpdateTimestamp > guaranteeTs {
		guaranteeTs = colInfo.UpdateTimestamp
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
			t.MvccTimestamp = t.GetBase().GetTimestamp()
		}
		if t.MvccTimestamp != 0 {
			t.GuaranteeTimestamp = t.MvccTimestamp
			physicalTimeMs, _ = tsoutil.ParseHybridTs(t.MvccTimestamp)
			t.EntityTtlPhysicalTime = uint64(physicalTimeMs * 1000)
		}
	}
	t.IsIterator = queryParams.isIterator

	collectionTTL := colInfo.CollectionTTL
	if collectionTTL != 0 {
		ttlTimestamp := t.GetBase().GetTimestamp()
		if t.queryParams.isIterator && t.MvccTimestamp != 0 {
			ttlTimestamp = t.MvccTimestamp
		}
		physicalTime := tsoutil.PhysicalTime(ttlTimestamp)
		expireTime := physicalTime.Add(-collectionTTL)
		t.CollectionTtlTimestamps = tsoutil.ComposeTSByTime(expireTime)
		// preventing overflow, abort
		if t.CollectionTtlTimestamps > ttlTimestamp {
			return merr.WrapErrServiceInternalMsg("ttl timestamp overflow, base timestamp: %d, ttl duration %v", ttlTimestamp, collectionTTL)
		}
	}
	deadline, ok := ctx.Deadline()
	if ok {
		t.TimeoutTimestamp = tsoutil.ComposeTSByTime(deadline)
	}

	mlog.Debug(ctx, "Query plan bound",
		mlog.Uint64("guarantee_ts", guaranteeTs),
		mlog.Uint64("mvcc_ts", t.GetMvccTimestamp()),
		mlog.Uint64("timeout_ts", t.GetTimeoutTimestamp()),
		mlog.Uint64("collection_ttl_timestamps", t.CollectionTtlTimestamps))

	return nil
}
