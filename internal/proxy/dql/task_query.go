package dql

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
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
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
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
	baseTask
	Condition
	*internalpb.RetrieveRequest
	preAllocFactor float64 // Captured once per request, including retries.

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
	userAggregates         []agg.LogicalAggregate
	postProcessPlan        *chain.QueryPostProcessPlan // Proxy-local; never serialized to QueryNode.

	resultBuf *typeutil.ConcurrentSet[*internalpb.RetrieveResults]

	plan             *planpb.PlanNode
	partitionKeyMode bool
	viewQueryClient  queryclient.Client
	queryViewPlans   []queryclient.ShardPlan
	// Output snapshots for internal partial-update reads. Only successful shard responses are recorded.
	actualChannelsMvcc *typeutil.ConcurrentMap[string, uint64]
	node               taskmodel.TaskNode

	reQuery bool
	// internalTask marks a queryTask the Proxy synthesizes for itself: the
	// requery that fetches vectors after a search, the retrieval an upsert does
	// to read the rows it replaces, and the retrieval a search-by-primary-key
	// turns into. The feature usage counters describe what users ask for, so
	// they are skipped for these; counting them would report one user request
	// as two, and would move counters the user never set (the synthesized
	// request pins its own consistency level and output fields).
	internalTask bool
	// features accumulates this request's counters during PreExecute and is
	// flushed once when it returns, however it returns, so a request the Proxy
	// rejects part-way is counted as completely as one it accepts -- the same
	// rule as the search task. collectFeatures is decided once at the top of
	// PreExecute; when it is false featureSink is nil and every hook returns
	// on its first line.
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
	aggregateOrder       *groupedAggregateOrder
}

// NewQueryTask constructs a query task. The retrieve request carries the
// per-invocation differences (partition IDs, consistency level, query label);
// everything derived from the host node comes from the taskmodel.TaskNode
// contract and paramtable. cache is the meta cache the task reads from, and
// mustUsePartitionKey carries the proxy.mustUsePartitionKey policy. The caller
// decides its value: external Query requests pass the configured flag, while
// internal reads (e.g. the upsert requery) pass false to keep the previous
// behavior where such reads are not gated by the partition-key check.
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
// (a search requery, an upsert read-back, the PK-search conversion). Its
// request options and expressions are not the user's, so the query-side
// feature counters must not see them.
func (t *QueryTask) MarkInternal() {
	t.internalTask = true
}

// BindReadSchema fixes an internal read to its parent operation's schema. A
// QueryView with that exact schema must be ready; public metadata refreshes must
// not silently switch a requery or an upsert's read/merge operation.
func (t *QueryTask) BindReadSchema(collectionID int64, schema *metacache.SchemaInfo) {
	t.boundCollectionID, t.boundReadSchema = collectionID, schema
}

// SetActualChannelsMvcc installs the output snapshot for internal partial-update
// reads.
func (t *QueryTask) SetActualChannelsMvcc(channelReadTs *typeutil.ConcurrentMap[string, uint64]) {
	t.actualChannelsMvcc = channelReadTs
}

// RecordChannelMvcc records the MVCC timestamp observed on a channel during a
// shard read. It is a no-op when the output snapshot has not been installed.
func (t *QueryTask) RecordChannelMvcc(channel string, ts uint64) {
	if t.actualChannelsMvcc != nil {
		t.actualChannelsMvcc.Insert(channel, ts)
	}
}

// HasRecordedChannelMvcc reports whether an output MVCC snapshot is installed.
func (t *QueryTask) HasRecordedChannelMvcc() bool {
	return t.actualChannelsMvcc != nil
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
	orderByFields       []string // NEW: ORDER BY field specifications (e.g., "price:desc")
	extractTimeFields   []string
	queryIteratorCursor *planpb.QueryIteratorCursor
	calcDistance        *calcDistanceSpec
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

// splitQueryOrderByFields separates sort keys without splitting the arguments
// of expressions like approx_percentile(price, 0.95, 512):desc.
func splitQueryOrderByFields(value string) ([]string, error) {
	var fields []string
	start, depth := 0, 0
	for i := 0; i <= len(value); i++ {
		if i == len(value) || (depth == 0 && value[i] == ',') {
			if field := strings.TrimSpace(value[start:i]); field != "" {
				fields = append(fields, field)
			}
			start = i + 1
			continue
		}
		switch value[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return nil, merr.WrapErrParameterInvalidMsg("unexpected ')' in ORDER BY")
			}
		}
	}
	if depth != 0 {
		return nil, merr.WrapErrParameterInvalidMsg("unclosed '(' in ORDER BY")
	}
	return fields, nil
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
	if reduceStopForBestStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(ReduceStopForBestKey, queryParamsPair); ok {
		reduceStopForBest, err = strconv.ParseBool(reduceStopForBestStr)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("true or false", reduceStopForBestStr,
				"value for reduce_stop_for_best is invalid")
		}
	}

	if isIteratorStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(IteratorField, queryParamsPair); ok {
		isIterator, err = strconv.ParseBool(isIteratorStr)
		if err != nil {
			return nil, merr.WrapErrParameterInvalid("true or false", isIteratorStr,
				"value for iterator field is invalid")
		}
	}

	if collectionIdStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(CollectionID, queryParamsPair); ok {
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
	if limitStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(LimitKey, queryParamsPair); ok {
		isLimitProvided = true
		limit, err = strconv.ParseInt(limitStr, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("%s [%s] is invalid", LimitKey, limitStr)
		}
	}
	if isLimitProvided {
		if offsetStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(OffsetKey, queryParamsPair); ok {
			offset, err = strconv.ParseInt(offsetStr, 0, 64)
			if err != nil {
				return nil, merr.WrapErrParameterInvalidMsg("%s [%s] is invalid", OffsetKey, offsetStr)
			}
		}
		// validate max result window.
		if err = validateMaxQueryResultWindow(offset, limit, largeTopKEnabled); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("invalid max query result window, %v", err)
		}
	}

	if extractTimeFieldsStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(TimefieldsKey, queryParamsPair); ok {
		extractTimeFields = strings.FieldsFunc(extractTimeFieldsStr, func(r rune) bool {
			return r == ',' || r == ' '
		})
	}

	// parse group by fields
	var groupByFields []string
	if groupByFieldsStr, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldsKey, queryParamsPair); ok {
		splitFields := strings.Split(groupByFieldsStr, ",")
		for _, field := range splitFields {
			trimmed := strings.TrimSpace(field)
			if trimmed != "" {
				groupByFields = append(groupByFields, trimmed)
			}
		}
	}

	orderByFieldsStr, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(OrderByFieldsKey, queryParamsPair)
	orderByFields, err := splitQueryOrderByFields(orderByFieldsStr)
	if err != nil {
		return nil, err
	}

	queryIteratorCursor, err := parseQueryIteratorCursor(queryParamsPair, isIterator, pkDataType)
	if err != nil {
		return nil, err
	}

	calcDistance, err := parseCalcDistance(queryParamsPair)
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
		calcDistance:        calcDistance,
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
	// parse group by field ids
	groupByFieldsIDs, err := translateGroupByFieldIds(t.queryParams.groupByFields, t.schema.CollectionSchema)
	if err != nil {
		return err
	}
	t.plan.GetQuery().GroupByFieldIds = groupByFieldsIDs
	t.GroupByFieldIds = groupByFieldsIDs

	outputFields := t.request.GetOutputFields()
	t.aggregateOrder, err = planGroupedAggregateOrder(t.queryParams.orderByFields, outputFields, t.queryParams.groupByFields, groupByFieldsIDs, schema)
	if err != nil {
		return err
	}
	if t.aggregateOrder != nil {
		// Aggregate ranking and pagination require all partial groups.
		outputFields = t.aggregateOrder.fields
		t.OrderByFields = nil
		t.Limit = typeutil.Unlimited
	}
	t.translatedOutputFields, t.userOutputFields, t.userDynamicFields, t.userAggregates, _, err = translateOutputFields(outputFields, schema, false)
	collectOutputFieldFeatures(t.userDynamicFields, t.translatedOutputFields, t.schema, t.featureSink())
	collectQueryAggregationFeatures(t.userAggregates, t.featureSink())
	if err != nil {
		return err
	}
	aggregates := t.userAggregates
	if t.aggregateOrder == nil {
		if len(groupByFieldsIDs) == 0 && len(aggregates) > 0 && len(t.queryParams.orderByFields) > 0 {
			return merr.WrapErrParameterInvalidMsg("ORDER BY can only reference GROUP BY columns, and the query has no GROUP BY")
		}
		t.OrderByFields, err = translateOrderByFields(t.queryParams.orderByFields, groupByFieldsIDs, schema.CollectionSchema)
		if err != nil {
			return err
		}
	}
	aggregationPlan, err := agg.CompileAggregationPlan(aggregates)
	if err != nil {
		return merr.Wrap(err, "compile aggregate plan")
	}
	t.Aggregates = aggregationPlan.Physical
	t.plan.GetQuery().Aggregates = t.Aggregates
	t.plan.GetQuery().OrderByFields = t.OrderByFields
	if agg.RequiresSelection(t.Aggregates) {
		if t.viewQueryClient == nil {
			return merr.Wrap(merr.ErrServiceUnimplemented, "percentile requires QueryView")
		}
		bucketOverrides := make(map[int64]uint32)
		for _, aggregate := range aggregates {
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
		if t.plan.GetQuery().GetPredicates().GetRandomSampleExpr() != nil && agg.HasExactPercentile(aggregates) {
			return merr.WrapErrParameterInvalidMsg("random_sample is not supported with exact percentile")
		}

		if t.queryParams.isIterator {
			return merr.WrapErrParameterInvalidMsg("percentile is not supported by Query iterator")
		}
	}

	hasAgg := len(t.GroupByFieldIds) > 0 || len(t.Aggregates) > 0
	// parse output field ids
	if hasAgg {
		// Keep response names aligned with the visible columns, including
		// repeated expressions. Only aggregate ordering adds hidden columns.
		visible := len(outputFields)
		if t.aggregateOrder != nil {
			visible = t.aggregateOrder.visible
		} else {
			outputFields = slices.Clone(outputFields)
		}
		for i, name := range outputFields {
			outputFields[i] = strings.TrimSpace(name)
		}
		t.userOutputFields = outputFields[:visible:visible]
		emptyOutputFields := make([]UniqueID, 0)
		t.OutputFieldsId = emptyOutputFields
		t.plan.OutputFieldIds = emptyOutputFields
		aggFieldMap, err := aggregationPlan.OrderedFieldMap(outputFields, t.queryParams.groupByFields, visible)
		if err != nil {
			return merr.Wrap(err, "bind aggregate outputs")
		}
		t.aggregationFieldMap = aggFieldMap
		if t.aggregateOrder != nil {
			t.aggregateOrder.bind(aggFieldMap)
		}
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
		mlog.String("requestType", t.getQueryLabel()))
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

func (t *QueryTask) CanSkipAllocTimestamp() bool {
	if t.reQuery {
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

func (t *QueryTask) PreExecute(ctx context.Context) error {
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
	// Segment ORDER BY materializes matching rows in its sort buffer. The
	// grouped aggregate order runs solely on the final Proxy aggregate rows.
	if len(t.OrderByFields) > 0 && queryParams.limit == typeutil.Unlimited {
		return merr.WrapErrParameterInvalidMsg("ORDER BY requires explicit limit")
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
	hasAgg := len(t.GetAggregates()) > 0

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

	// calc_distance: resolve the spec into the plan before the expr plan is
	// serialized below. Runs after GetPartitionIDs so the internal
	// reference-vector query reuses t.PartitionIDs.
	if err := t.prepareCalcDistance(ctx); err != nil {
		return err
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

func (t *QueryTask) Execute(ctx context.Context) error {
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
	legacy := t.viewQueryClient.Legacy()
	// Refresh applies to new requests, not retries. Retained-plan requery stays on Batch.
	// Percentile also needs Batch in the first round to retain its per-shard summaries and plans.
	enableReduceStream := t.queryViewPlans == nil && !agg.RequiresSelection(t.Aggregates) &&
		paramtable.Get().ProxyCfg.EnableReduceStream.GetAsBool()
	reduceStreamChunkBytes := paramtable.Get().ProxyCfg.ReduceStreamChunkBytes.GetAsInt()
	t.preAllocFactor = paramtable.Get().ProxyCfg.ReduceStreamPreAllocFactor.GetAsFloat()
	request := &queryclient.LegacyQueryRequest{
		Req: t.RetrieveRequest, Plans: t.queryViewPlans, Schema: t.schema.CollectionSchema,
		BarrierMVCC: t.MvccTimestamp, AllowStreaming: enableReduceStream,
		ReduceStreamChunkBytes: reduceStreamChunkBytes,
	}
	// Batch retries within each shard before returning. Streaming may fail after
	// a shard emits a Chunk, so Proxy bounds whole-request retries here.
	maxAttempts := 1
	if enableReduceStream {
		maxAttempts = max(1, legacy.MaxRetries())
	}

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		result, err := legacy.Query(ctx, request)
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
			return merr.WrapErrServiceInternalMsg("QueryView Query returned a nil result")
		}
		if result.Stream == nil {
			if agg.RequiresSelection(t.Aggregates) {
				t.queryViewPlans = result.GetPlans()
			}
			for _, retrieveResult := range result.Results {
				t.resultBuf.Insert(retrieveResult)
			}
		} else {
			streamResults, recvErr := t.receiveQueryResults(result.Stream)
			retryable := recvErr != nil && (viewerror.AsViewError(recvErr).IsRetryable() || status.Code(recvErr) == codes.Unavailable)
			closeErr := result.Stream.Close()
			if recvErr != nil {
				if closeErr != nil {
					mlog.Warn(ctx, "failed to close Query result stream", mlog.Err(closeErr))
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if retryable {
					// Shard-local recovery is exhausted or has emitted output; discard the whole attempt.
					request.RetryErrors = append(request.RetryErrors, recvErr)
					lastErr = recvErr
					continue
				}
				return QueryViewLoadError(ctx, t.node, t.GetCollectionID(), t.GetPartitionIDs(), recvErr)
			}
			if closeErr != nil {
				return closeErr
			}
			for _, plan := range result.GetPlans() {
				streamResults[0].FeatureBits |= queryclient.ExecutionSummaryFeatureBits(plan.ExecutionSummary)
			}
			t.resultBuf.Upsert(streamResults...)
		}

		// Both frontiers belong to the final successful Strong WAL snapshot,
		// including successful empty shards.
		for _, plan := range result.GetPlans() {
			if t.actualChannelsMvcc != nil {
				t.RecordChannelMvcc(plan.ShardID.VChannel, max(plan.Mvcc.GetGrowingTimetick(), plan.Mvcc.GetTransformingTimetick()))
			}
		}
		return nil
	}
	return QueryViewLoadError(ctx, t.node, t.GetCollectionID(), t.GetPartitionIDs(), lastErr)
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

func (t *QueryTask) PostExecute(ctx context.Context) error {
	tr := timerecord.NewTimeRecorder("queryTask PostExecute")
	defer func() {
		tr.CtxElapse(ctx, "done")
	}()

	log := mlog.With(mlog.Int64("collection", t.GetCollectionID()),
		mlog.Int64s("partitionIDs", t.GetPartitionIDs()),
		mlog.String("requestType", t.getQueryLabel()))

	var err error

	toReduceResults := make([]*internalpb.RetrieveResults, 0)
	t.allQueryCnt = 0
	t.totalRelatedDataSize = 0
	t.storageCost = segcore.StorageCost{}
	var execBits uint64
	collectResult := func(res *internalpb.RetrieveResults) {
		toReduceResults = append(toReduceResults, res)
		t.allQueryCnt += res.GetAllRetrieveCount()
		t.storageCost.ScannedRemoteBytes += res.GetScannedRemoteBytes()
		t.storageCost.ScannedTotalBytes += res.GetScannedTotalBytes()
		t.totalRelatedDataSize += res.GetCostAggregation().GetTotalRelatedDataSize()
		execBits |= res.GetFeatureBits()
		log.Debug(ctx, "proxy receives one query result", mlog.Int64("sourceID", res.GetBase().GetSourceID()))
	}
	select {
	case <-t.TraceCtx().Done():
		log.Warn(ctx, "proxy", mlog.Int64("Query: wait to finish failed, timeout!, msgID:", t.ID()))
		return merr.Wrapf(t.TraceCtx().Err(), "Query wait to finish timeout, msgID=%d", t.ID())
	default:
		log.Debug(ctx, "all queries are finished or canceled")
		t.resultBuf.Range(func(res *internalpb.RetrieveResults) bool {
			collectResult(res)
			return true
		})
	}
	var readUsage *internalpb.QueryReadUsage
	if t.GetCollectQueryReadUsage() {
		readUsage = &internalpb.QueryReadUsage{}
		for _, result := range toReduceResults {
			if err := querymeter.AddReadUsage(readUsage, result.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return err
			}
		}
	}
	recordExecFeatures(!t.internalTask && t.plan.GetPlanOptions().GetCollectFeatureBits(), execBits, t.storageCost.ScannedRemoteBytes)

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
	outputFieldIDs := filterSystemFields(t.GetOutputFieldsId())
	if t.queryParams.calcDistance != nil {
		outputFieldIDs = append(outputFieldIDs, common.CalcDistanceFieldID)
	}
	rescan := func(ctx context.Context, scans []*planpb.Aggregate) (*agg.FinalAggregationResult, error) {
		return t.readPercentileCandidates(ctx, scans, readUsage)
	}
	var pipeline *QueryPipeline
	if t.aggregateOrder != nil {
		// GROUP BY already excludes calc_distance and Query function chains.
		pipeline, err = t.aggregateOrder.pipeline("proxy-query-aggregate-order", t.schema.CollectionSchema, t.GetGroupByFieldIds(), t.GetAggregates(),
			t.aggregationFieldMap, t.queryParams.limit, t.queryParams.offset, rescan)
	} else {
		pipeline, err = NewQueryPipeline(
			t.schema.CollectionSchema,
			t.queryParams.limit,
			t.queryParams.offset,
			t.queryParams.reduceType,
			orderByFields,
			t.GetGroupByFieldIds(),
			t.GetAggregates(),
			t.aggregationFieldMap,
			outputFieldIDs,
			rescan,
			t.postProcessPlan,
		)
	}
	if err != nil {
		log.Warn(ctx, "fail to create query pipeline", mlog.Err(err))
		return err
	}
	t.result, err = pipeline.Execute(ctx, toReduceResults)
	if err != nil {
		log.Warn(ctx, "fail to reduce query result", mlog.Err(err))
		return err
	}

	// FieldName/Type/IsDynamic setting and timestamp column removal are now
	// handled by complementFieldOperator in the pipeline (for non-aggregation queries).
	// Only geometry WKB→WKT conversion still needs to happen here.
	for i, fieldData := range t.result.FieldsData {
		if fieldData.Type == schemapb.DataType_Geometry {
			if err := fieldvalidator.ValidateGeometryFieldSearchResult(&t.result.FieldsData[i]); err != nil {
				log.Warn(ctx, "fail to validate geometry field search result", mlog.Err(err))
				return err
			}
		}
	}
	t.result.OutputFields = t.userOutputFields
	if t.queryParams.calcDistance != nil {
		// Append the resolved distance column name only when the column actually
		// survived the reduce. In a mixed-version cluster an old QueryNode drops
		// the calc_distance plan field and produces no reserved-FieldId column;
		// advertising the name without data would break SDK reconstruction, so
		// the clean result is "no distance column" (design doc §Upgrade note).
		// Zero-row results go through FillRetrieveResultIfEmpty, which classifies
		// the reserved FieldId (a negative id) as a system field and fabricates a
		// nameless Int64 column; rewrite it into the Float32 distance column with
		// the resolved name, idempotently: on non-empty results the QueryNode
		// already emits exactly this column, so the rewrite is a no-op there.
		if rewriteCalcDistanceColumn(t.result, t.queryParams.calcDistance.distanceOutputName) {
			t.result.OutputFields = append(t.result.OutputFields, t.queryParams.calcDistance.distanceOutputName)
		}
	}
	if !t.reQuery {
		reconstructStructFieldDataForQuery(t.result, t.schema.CollectionSchema)
	}

	t.result.CollectionName = t.collectionName
	t.result.PrimaryFieldName = primaryFieldSchema.GetName()
	metrics.ProxyReduceResultLatency.WithLabelValues(strconv.FormatInt(paramtable.GetNodeID(), 10), t.getQueryLabel()).Observe(float64(tr.RecordSpan().Microseconds()) / 1000.0)

	if t.queryParams.isIterator && t.request.GetGuaranteeTimestamp() == 0 {
		// first page for iteration, need to set up sessionTs for iterator
		t.result.SessionTs = t.MvccTimestamp
	}
	if err := t.formatTimeFields(ctx); err != nil {
		return err
	}
	if t.postProcessPlan != nil || t.aggregationFieldMap != nil {
		maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
		if maxOutputSize > 0 && int64(proto.Size(t.result)) > maxOutputSize {
			return merr.WrapErrParameterInvalidMsg("query results exceed the maxOutputSize Limit %d", maxOutputSize)
		}
	}

	t.readUsage = readUsage
	if readUsage != nil && !t.internalTask {
		returnedBytes, err := storage.LogicalQueryResultBytes(t.result, t.schema.CollectionSchema)
		if err != nil {
			return err
		}
		t.usageBytes, err = querymeter.SplitReadBytes(readUsage, returnedBytes)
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

func (t *QueryTask) formatTimeFields(ctx context.Context) error {
	if t.reQuery {
		return nil
	}
	if len(t.queryParams.extractTimeFields) > 0 {
		mlog.Debug(ctx, "extracting fields for timestamptz", mlog.Strings("fields", t.queryParams.extractTimeFields))
		if err := extractFieldsFromResults(t.result.GetFieldsData(), t.resolvedTimezoneStr, t.queryParams.extractTimeFields); err != nil {
			mlog.Warn(ctx, "fail to extract fields for timestamptz", mlog.Err(err))
			return err
		}
		return nil
	}

	mlog.Debug(ctx, "translate timestamp to ISO string", mlog.String("timezone", t.resolvedTimezoneStr))
	if err := timestamptzUTC2IsoStr(t.result.GetFieldsData(), t.resolvedTimezoneStr); err != nil {
		mlog.Warn(ctx, "fail to translate timestamp", mlog.Err(err))
		return err
	}
	return nil
}

// receiveQueryChunk returns (nil, nil) only at the end of the stream.
func receiveQueryChunk(stream queryreducestream.ReduceStream) (*internalpb.RetrieveResults, error) {
	chunk, err := stream.Recv()
	switch {
	case errors.Is(err, io.EOF):
		return nil, nil
	case err != nil:
		return nil, err
	case chunk == nil:
		return nil, merr.WrapErrServiceInternalMsg("final Query ReduceStream returned a nil Chunk")
	}
	return chunk, merr.Error(chunk.GetStatus())
}

func (t *QueryTask) receiveQueryResults(stream queryreducestream.ReduceStream) ([]*internalpb.RetrieveResults, error) {
	if t.aggregateOrder == nil {
		result, err := t.consumeQueryResultStream(stream)
		if err != nil {
			return nil, err
		}
		return []*internalpb.RetrieveResults{result}, nil
	}

	// The final group reducer has already merged the groups and enforced
	// groupBy.maxGroups. Hidden columns and groups outside the client page do
	// not count against the output byte quota; PostExecute checks the final
	// page instead.
	collectUsage := t.GetCollectQueryReadUsage()
	var readUsage *internalpb.QueryReadUsage
	var chunks []*internalpb.RetrieveResults
	for {
		chunk, err := receiveQueryChunk(stream)
		if err != nil {
			return nil, err
		}
		if chunk == nil {
			if len(chunks) == 0 {
				if collectUsage {
					return nil, querymeter.WrapErrMissingReadUsage()
				}
				return []*internalpb.RetrieveResults{{Status: merr.Success()}}, nil
			}
			merged, err := joinGroupChunks(chunks)
			if err != nil {
				return nil, err
			}
			if collectUsage {
				cost := merged.GetCostAggregation()
				merged.CostAggregation = &internalpb.CostAggregation{
					ResponseTime:         cost.GetResponseTime(),
					ServiceTime:          cost.GetServiceTime(),
					TotalNQ:              cost.GetTotalNQ(),
					TotalRelatedDataSize: cost.GetTotalRelatedDataSize(),
					QueryReadUsage:       readUsage,
				}
			}
			return []*internalpb.RetrieveResults{merged}, nil
		}
		if len(chunks) == 0 && collectUsage {
			// The final reducer transfers ownership of the aggregated QueryReadUsage on Chunk 0.
			readUsage = chunk.GetCostAggregation().GetQueryReadUsage()
			if readUsage == nil {
				return nil, querymeter.WrapErrMissingReadUsage()
			}
		}
		chunks = append(chunks, chunk)
	}
}

// joinGroupChunks moves all rows and chunk metadata into the first chunk so
// PostExecute neither re-groups rows nor expects per-chunk QueryReadUsage on
// continuation chunks. Each group occurs in one chunk only.
func joinGroupChunks(chunks []*internalpb.RetrieveResults) (*internalpb.RetrieveResults, error) {
	if len(chunks) == 1 {
		return chunks[0], nil
	}
	fields := typeutil.PrepareResultFieldData(chunks[0].GetFieldsData(), int64(lo.SumBy(chunks, queryutil.GetRowCount)))
	for i, chunk := range chunks {
		if len(chunk.GetFieldsData()) != len(fields) {
			return nil, merr.WrapErrServiceInternalMsg(
				"final Query Chunk field count %d does not match %d", len(chunk.GetFieldsData()), len(fields))
		}
		rows := lo.RangeFrom(int64(0), queryutil.GetRowCount(chunk))
		for colIdx, column := range chunk.GetFieldsData() {
			typeutil.AppendFieldDataByColumn(fields[colIdx], column, rows)
		}
		chunk.FieldsData = nil
		if i > 0 {
			mergeQueryChunkMetadata(chunks[0], chunk)
		}
	}
	chunks[0].FieldsData = fields
	return chunks[0], nil
}

func mergeQueryChunkMetadata(dst, src *internalpb.RetrieveResults) {
	if dst.GetBase() == nil && src.GetBase() != nil {
		dst.Base = proto.Clone(src.GetBase()).(*commonpb.MsgBase)
	}
	if dst.GetReqID() == 0 {
		dst.ReqID = src.GetReqID()
	}
	dst.SealedSegmentIDsRetrieved = append(dst.SealedSegmentIDsRetrieved, src.GetSealedSegmentIDsRetrieved()...)
	dst.ChannelIDsRetrieved = append(dst.ChannelIDsRetrieved, src.GetChannelIDsRetrieved()...)
	dst.GlobalSealedSegmentIDs = append(dst.GlobalSealedSegmentIDs, src.GetGlobalSealedSegmentIDs()...)
	dst.AllRetrieveCount += src.GetAllRetrieveCount()
	dst.HasMoreResult = dst.GetHasMoreResult() || src.GetHasMoreResult()
	dst.ScannedRemoteBytes += src.GetScannedRemoteBytes()
	dst.ScannedTotalBytes += src.GetScannedTotalBytes()
	dst.FeatureBits |= src.GetFeatureBits()
	dst.MvccTimestamp = max(dst.GetMvccTimestamp(), src.GetMvccTimestamp())
	if cost := src.GetCostAggregation(); cost != nil {
		totalRelatedDataSize := dst.GetCostAggregation().GetTotalRelatedDataSize() + cost.GetTotalRelatedDataSize()
		selected := dst.GetCostAggregation()
		if selected == nil || selected.GetResponseTime() < cost.GetResponseTime() {
			selected = cost
		}
		dst.CostAggregation = &internalpb.CostAggregation{
			ResponseTime:         selected.GetResponseTime(),
			ServiceTime:          selected.GetServiceTime(),
			TotalNQ:              selected.GetTotalNQ(),
			TotalRelatedDataSize: totalRelatedDataSize,
		}
	}
}

func (t *QueryTask) consumeQueryResultStream(stream queryreducestream.ReduceStream) (*internalpb.RetrieveResults, error) {
	output := &internalpb.RetrieveResults{
		Status: merr.Success(),
		Ids:    &schemapb.IDs{},
	}
	maxOutputSize := paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64()
	var outputSize int64
	// For bounded Query, the internal limit includes the offset. The shared
	// pipeline, not the stream, applies the offset when it slices the page.
	limit := t.GetLimit()
	if len(t.GetGroupByFieldIds()) > 0 && len(t.GetOrderByFields()) > 0 {
		// Grouped Chunks are unordered. Retain every group for final ordering and pagination.
		limit = typeutil.Unlimited
	}
	// ORDER BY can separate duplicate PKs. Drain finalized vchannel candidates
	// so cross-vchannel integrity checks also cover rows beyond the client page.
	drainOrderBy := len(t.GetOrderByFields()) > 0 && len(t.GetGroupByFieldIds()) == 0
	collectUsage := t.GetCollectQueryReadUsage()
	var readUsage *internalpb.QueryReadUsage
	seenFirstChunk := false
	var collected int64
	var reusedChunk *internalpb.RetrieveResults
	appendChunkRows := func(src *internalpb.RetrieveResults, srcRowCount, srcIDCount int, srcComputed map[string]*schemapb.FieldData, trackQuota bool) error {
		var computedSize interface{ RowSize(int64) int64 }
		if trackQuota && len(src.GetComputedResults()) > 0 {
			computedSize = queryutil.NewRowSizeCalculator(&internalpb.RetrieveResults{ComputedResults: src.GetComputedResults()})
		}
		indexComputer := typeutil.NewFieldDataIdxComputer(src.GetFieldsData())
		for row := 0; row < srcRowCount && (!trackQuota || limit <= 0 || collected < limit); row++ {
			previous := queryutil.GetRowCount(output)
			for _, column := range output.GetComputedResults() {
				queryutil.AppendComputedField(column, srcComputed[column.GetFieldName()], int64(row), previous)
			}
			fieldIndexes := indexComputer.Compute(int64(row))
			appended := typeutil.AppendFieldData(output.FieldsData, src.GetFieldsData(), int64(row), fieldIndexes...)
			if srcIDCount > 0 {
				typeutil.AppendPKs(output.Ids, typeutil.GetPK(src.GetIds(), int64(row)))
			}
			if src.GetElementLevel() {
				indices := src.GetElementIndices()[row]
				output.ElementIndices = append(output.ElementIndices, indices)
				if trackQuota {
					outputSize += int64(proto.Size(indices))
					collected += int64(len(indices.GetIndices()))
				}
			} else if trackQuota {
				collected++
			}
			if trackQuota {
				if computedSize != nil {
					outputSize += computedSize.RowSize(int64(row))
				}
				outputSize += appended
				if outputSize > maxOutputSize {
					return merr.WrapErrParameterInvalidMsg(
						"query results exceed the maxOutputSize Limit %d", maxOutputSize)
				}
				if limit > 0 && collected >= limit {
					break
				}
			}
		}
		return nil
	}
	materializeReused := func() error {
		src := reusedChunk
		reusedChunk = nil
		srcRowCount := queryutil.GetRowCount(src)
		srcIDCount := typeutil.GetSizeOfIDs(src.GetIds())
		capacity := limit
		if capacity <= 0 {
			capacity = int64(srcRowCount)
		}
		var srcComputed map[string]*schemapb.FieldData
		if len(output.GetComputedResults()) > 0 {
			reusedComputed, err := queryutil.PrepareComputedResults([]*internalpb.RetrieveResults{output})
			if err != nil {
				return err
			}
			_, sources, err := queryutil.IndexComputedResults([]*internalpb.RetrieveResults{{ComputedResults: reusedComputed}, src})
			if err != nil {
				return err
			}
			output.ComputedResults = reusedComputed
			srcComputed = sources[1]
		}
		output.Ids = &schemapb.IDs{}
		output.ElementIndices = nil
		output.FieldsData = typeutil.PrepareResultFieldData(src.GetFieldsData(), initialStreamResultRows(capacity, t.preAllocFactor))
		if limit > 0 && !src.GetElementLevel() {
			growStreamDenseVectors(output.FieldsData, src.GetFieldsData(), min(int64(srcRowCount), limit), limit)
		}
		return appendChunkRows(src, srcRowCount, srcIDCount, srcComputed, false)
	}
	for drainOrderBy || limit <= 0 || collected < limit {
		chunk, err := receiveQueryChunk(stream)
		if err != nil {
			return nil, err
		}
		if chunk == nil {
			break
		}
		if !seenFirstChunk {
			seenFirstChunk = true
			if collectUsage {
				// The final reducer transfers ownership of the aggregated QueryReadUsage on Chunk 0.
				readUsage = chunk.GetCostAggregation().GetQueryReadUsage()
				if readUsage == nil {
					return nil, querymeter.WrapErrMissingReadUsage()
				}
			}
		}

		computed, err := queryutil.PrepareComputedResults([]*internalpb.RetrieveResults{chunk})
		if err != nil {
			return nil, err
		}
		// Check only headers against accumulated output; never rescan earlier rows.
		_, computedSources, err := queryutil.IndexComputedResults([]*internalpb.RetrieveResults{output, chunk})
		if err != nil {
			return nil, err
		}
		if len(output.GetComputedResults()) == 0 {
			output.ComputedResults = computed
		}
		rowCount := queryutil.GetRowCount(chunk)
		if rowCount == 0 && len(output.GetFieldsData()) == 0 && chunk.GetElementLevel() {
			output.ElementLevel = true
		}
		if rowCount > 0 {
			if len(chunk.GetFieldsData()) == 0 {
				return nil, merr.WrapErrServiceInternalMsg("final Query Chunk contains rows without field data")
			}
			idCount := typeutil.GetSizeOfIDs(chunk.GetIds())
			if idCount > 0 && idCount != rowCount {
				return nil, merr.WrapErrServiceInternalMsg(
					"final Query Chunk ID count %d does not match row count %d", idCount, rowCount)
			}
			if chunk.GetElementLevel() && len(chunk.GetElementIndices()) != rowCount {
				return nil, merr.WrapErrServiceInternalMsg(
					"final Query Chunk element index count %d does not match row count %d", len(chunk.GetElementIndices()), rowCount)
			}
			if (len(output.GetFieldsData()) > 0 || output.GetElementLevel()) && output.GetElementLevel() != chunk.GetElementLevel() {
				return nil, merr.WrapErrServiceInternalMsg("final Query Chunks have inconsistent element-level flags")
			}
			firstRows := len(output.GetFieldsData()) == 0
			adopted := false
			if firstRows {
				chunkUnits, chunkSize := queryChunkAppendBytes(chunk, rowCount)
				if limit <= 0 || chunkUnits <= limit {
					if outputSize+chunkSize > maxOutputSize {
						return nil, merr.WrapErrParameterInvalidMsg(
							"query results exceed the maxOutputSize Limit %d", maxOutputSize)
					}
					output.ElementLevel = chunk.GetElementLevel()
					output.FieldsData = chunk.GetFieldsData()
					if idCount > 0 {
						output.Ids = chunk.GetIds()
					}
					if len(output.GetComputedResults()) > 0 {
						reordered := make([]*schemapb.FieldData, len(output.GetComputedResults()))
						for i, col := range output.GetComputedResults() {
							reordered[i] = computedSources[1][col.GetFieldName()]
						}
						output.ComputedResults = reordered
					}
					if chunk.GetElementLevel() {
						output.ElementIndices = chunk.GetElementIndices()
					}
					outputSize += chunkSize
					collected += chunkUnits
					reusedChunk = chunk
					adopted = true
				} else {
					output.ElementLevel = chunk.GetElementLevel()
					capacity := limit
					if capacity <= 0 {
						capacity = int64(rowCount)
					}
					output.FieldsData = typeutil.PrepareResultFieldData(chunk.GetFieldsData(), initialStreamResultRows(capacity, t.preAllocFactor))
				}
			}
			if !adopted {
				if len(output.GetFieldsData()) != len(chunk.GetFieldsData()) {
					return nil, merr.WrapErrServiceInternalMsg(
						"final Query Chunk field count %d does not match %d", len(chunk.GetFieldsData()), len(output.GetFieldsData()))
				}
				// ORDER BY keeps receiving Chunks for duplicate validation after the
				// requested window is full, but must not append rows from those Chunks.
				if limit <= 0 || collected < limit {
					if reusedChunk != nil {
						if err := materializeReused(); err != nil {
							return nil, err
						}
					}
					if limit > 0 && !chunk.GetElementLevel() {
						growStreamDenseVectors(output.FieldsData, chunk.GetFieldsData(), min(int64(rowCount), limit-collected), limit)
					}
					var chunkComputed map[string]*schemapb.FieldData
					if len(computedSources) > 1 {
						chunkComputed = computedSources[1]
					}
					if err := appendChunkRows(chunk, rowCount, idCount, chunkComputed, true); err != nil {
						return nil, err
					}
				}
			}
		}

		mergeQueryChunkMetadata(output, chunk)
	}
	if collectUsage {
		if !seenFirstChunk {
			return nil, querymeter.WrapErrMissingReadUsage()
		}
		if output.CostAggregation == nil {
			output.CostAggregation = &internalpb.CostAggregation{}
		}
		output.CostAggregation.QueryReadUsage = readUsage
	}
	if reusedChunk == nil {
		// Match queryutil.buildMergedVectorField and single-Chunk reuse:
		// PrepareResultFieldData + AppendFieldData leaves outer VectorField.Dim == 0
		// for SparseFloatVector while updating only inner SparseFloatArray.Dim.
		for _, fd := range output.GetFieldsData() {
			if vf := fd.GetVectors(); vf != nil {
				if sparse := vf.GetSparseFloatVector(); sparse != nil {
					vf.Dim = sparse.GetDim()
				}
			}
		}
	}
	return output, nil
}

// queryChunkAppendBytes matches the units and quota bytes accounted by the
// row-by-row append path so a single-Chunk Query result can be reused directly.
func queryChunkAppendBytes(chunk *internalpb.RetrieveResults, rowCount int) (units int64, size int64) {
	if chunk.GetElementLevel() {
		for _, indices := range chunk.GetElementIndices() {
			size += int64(proto.Size(indices))
			units += int64(len(indices.GetIndices()))
		}
	} else {
		units = int64(rowCount)
	}
	if len(chunk.GetComputedResults()) > 0 {
		computedSize := queryutil.NewRowSizeCalculator(&internalpb.RetrieveResults{ComputedResults: chunk.GetComputedResults()})
		for row := 0; row < rowCount; row++ {
			size += computedSize.RowSize(int64(row))
		}
	}
	rows := int64(rowCount)
	for _, fieldData := range chunk.GetFieldsData() {
		switch fieldType := fieldData.GetField().(type) {
		case *schemapb.FieldData_Scalars:
			switch fieldType.Scalars.GetData().(type) {
			case *schemapb.ScalarField_BoolData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof(false))
			case *schemapb.ScalarField_IntData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof(int32(0)))
			case *schemapb.ScalarField_LongData, *schemapb.ScalarField_TimestamptzData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof(int64(0)))
			case *schemapb.ScalarField_FloatData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof(float32(0)))
			case *schemapb.ScalarField_DoubleData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof(float64(0)))
			case *schemapb.ScalarField_StringData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof(""))
			case *schemapb.ScalarField_ArrayData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof((*schemapb.ScalarField)(nil)))
			case *schemapb.ScalarField_JsonData, *schemapb.ScalarField_GeometryData, *schemapb.ScalarField_BytesData, *schemapb.ScalarField_MolData:
				/* #nosec G103 */
				size += rows * int64(unsafe.Sizeof([]byte(nil)))
			}
		case *schemapb.FieldData_Vectors:
			valid := typeutil.GetFieldDataValidData(fieldData)
			validRows := rows
			if len(valid) > 0 {
				validRows = 0
				for i := 0; i < rowCount && i < len(valid); i++ {
					if valid[i] {
						validRows++
					}
				}
			}
			switch srcVector := fieldType.Vectors.GetData().(type) {
			case *schemapb.VectorField_BinaryVector, *schemapb.VectorField_Float16Vector, *schemapb.VectorField_Bfloat16Vector, *schemapb.VectorField_Int8Vector:
				/* #nosec G103 */
				size += validRows * int64(unsafe.Sizeof([]byte(nil)))
			case *schemapb.VectorField_FloatVector:
				/* #nosec G103 */
				size += validRows * int64(unsafe.Sizeof([]float32(nil)))
			case *schemapb.VectorField_SparseFloatVector:
				contents := srcVector.SparseFloatVector.GetContents()
				if typeutil.IsCompactNullableVectorFieldData(fieldData) {
					for _, row := range contents {
						if typeutil.SparseFloatRowDim(row) > 0 {
							size += int64(len(row))
						}
					}
				} else {
					for i := 0; i < rowCount && i < len(contents); i++ {
						if len(valid) == 0 || (i < len(valid) && valid[i]) {
							if typeutil.SparseFloatRowDim(contents[i]) > 0 {
								size += int64(len(contents[i]))
							}
						}
					}
				}
			}
		}
	}
	return units, size
}

// IsInternalTask identifies synthesized reads, including search-by-primary-key
// lookups that are scheduler tasks but not requery subtasks.
func (t *QueryTask) IsInternalTask() bool { return t.internalTask || t.reQuery }

func (t *QueryTask) IsSubTask() bool {
	return t.reQuery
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
			ret.ElementIndices = append(ret.ElementIndices, convertInternalElementIndicesToMilvus(elemIndices))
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

// convertInternalElementIndicesToMilvus converts internalpb.ElementIndices (int32) to milvuspb.ElementIndices (int64)
func convertInternalElementIndicesToMilvus(src *internalpb.ElementIndices) *milvuspb.ElementIndices {
	if src == nil {
		return nil
	}
	indices := src.GetIndices()
	data := make([]int64, len(indices))
	for i, v := range indices {
		data[i] = int64(v)
	}
	return &milvuspb.ElementIndices{
		Indices: &schemapb.LongArray{Data: data},
	}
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
