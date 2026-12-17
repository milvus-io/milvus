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

package queryclient

import (
	"cmp"
	"context"
	"strings"
	"time"

	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/exprutil"
	"github.com/milvus-io/milvus/internal/util/function/rerank"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	searchagg "github.com/milvus-io/milvus/internal/util/searchutil/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// searchCompiler contains only the schema-bound state of one ANN compilation.
// No scheduler, retry, or external request state crosses the plan boundary.
type searchCompiler struct {
	client *viewQueryClient
	*internalpb.SearchRequest
	ctx                            context.Context
	request                        *SearchRequest
	binding                        *frame.ReadBinding
	analyzer                       frame.AnalyzerClient
	schema                         *schemautil.SchemaInfo
	collectionName                 string
	needRequery                    bool
	isIterator                     bool
	userRequestedPkFieldExplicitly bool
	partitionKeyMode               bool
	partitionKeyIsolation          bool
	enableMaterializedView         bool
	largeTopKEnabled               bool
	highlighter                    Highlighter
	translatedOutputFields         []string
	userOutputFields               []string
	userDynamicFields              []string
	rerankMeta                     rerankMeta
	rankParams                     *rankParams
	aggCtx                         *searchagg.SearchAggregationContext
	orderByFields                  []frame.OrderByField
	queryInfos                     []*planpb.QueryInfo
	hybridSubSearchInfos           []hybridSubSearchInfo
	hybridElementLevel             bool
	resolvedTimezoneStr            string
	predicates                     []*planpb.Expr
}

func (t *searchCompiler) prepare(ctx context.Context, meta *CollectionMetadata) error {
	req := t.request
	node := paramtable.GetNodeID()
	t.SearchRequest = &internalpb.SearchRequest{
		Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Search, SourceID: node}, ReqID: node,
		IsAdvanced: len(req.SubRequests) > 0, CollectionID: meta.CollectionID,
		SchemaVersion: meta.Schema.GetVersion(), IgnoreGrowing: req.IgnoreGrowing,
		CollectSearchReadUsage: req.CollectReadUsage, Username: req.Username,
	}
	t.ctx, t.schema, t.collectionName = ctx, meta.Schema, req.CollectionName
	t.largeTopKEnabled = meta.QueryMode == common.QueryModeLargeTopK
	t.partitionKeyIsolation = meta.PartitionKeyIsolation
	t.partitionKeyMode = t.schema.IsPartitionKeyCollection()
	t.enableMaterializedView = paramtable.Get().CommonCfg.EnableMaterializedView.GetAsBool()
	collectionName := req.CollectionName
	if !typeutil.HasVectorField(t.schema.CollectionSchema) {
		return merr.WrapErrParameterInvalidMsg("collection %s has no vector field, search is not supported", collectionName)
	}
	if err := ValidateTextStorageV3Enabled(t.schema.CollectionSchema); err != nil {
		return err
	}
	if err := ValidateNoBlobField(t.schema.CollectionSchema); err != nil {
		return err
	}

	var err error
	var aggs []agg.AggregateBase
	t.translatedOutputFields, t.userOutputFields, t.userDynamicFields, aggs, t.userRequestedPkFieldExplicitly, err = TranslateOutputFields(t.request.OutputFields, t.schema, true)

	if o := req.Observer.OnProjection; o != nil {
		o(t.schema, t.userDynamicFields, t.translatedOutputFields)
	}
	if err != nil {
		return err
	}
	if len(aggs) > 0 {
		return merr.WrapErrParameterInvalidMsg("aggregates are not supported in search request")
	}
	if t.GetIsAdvanced() {
		if len(t.request.SubRequests) > defaultMaxSearchRequest {
			return merr.WrapErrParameterInvalidMsg("maximum of ann search requests is %d", defaultMaxSearchRequest)
		}
	}

	nq, err := t.checkNq(ctx)
	if err != nil {
		mlog.Info(ctx, "failed to check nq", mlog.Err(err))
		return err
	}
	t.Nq = nq

	outputFieldIDs, err := getOutputFieldIDs(t.schema, t.translatedOutputFields)
	if err != nil {
		mlog.Info(ctx, "fail to get output field ids", mlog.Err(err))
		return err
	}
	t.OutputFieldsId = outputFieldIDs

	t.resolvedTimezoneStr = req.Timezone
	if t.resolvedTimezoneStr == "" {
		zone, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(common.TimezoneKey, meta.Properties)
		t.resolvedTimezoneStr = cmp.Or(zone, common.DefaultTimezone)
	} else if !timestamptz.IsTimezoneValid(t.resolvedTimezoneStr) {
		return merr.WrapErrParameterInvalidMsg("unknown or invalid IANA Time Zone ID: %s", t.resolvedTimezoneStr)
	}
	if err = t.initSearchAggregation(); err != nil {
		return err
	}
	if t.IsAdvanced {
		err = t.initAdvancedSearchRequest(ctx)
	} else {
		err = t.initSearchRequest(ctx)
	}
	if err != nil {
		return err
	}
	if t.GetCollectSearchReadUsage() {
		if t.aggCtx != nil {
			t.SearchReadFieldIds = append(t.SearchReadFieldIds, t.aggCtx.ReadFieldIDs()...)
		}
		for _, order := range t.orderByFields {
			t.SearchReadFieldIds = append(t.SearchReadFieldIds, order.FieldID)
		}
	}

	return t.validateEntries()
}

func (t *searchCompiler) bind(ctx context.Context, b *boundRead, optimized, recall bool) {
	t.binding = b.ReadBinding
	t.Base.Timestamp = b.BeginTs
	if t.request.MessageID != nil {
		t.Base.MsgID = t.request.MessageID()
	}
	t.PartitionIDs = b.PartitionIDs
	for i, path := range t.SubReqs {
		if len(b.subPartitions) != 0 {
			path.PartitionIDs = b.subPartitions[i]
		} else {
			path.PartitionIDs = b.PartitionIDs
		}
	}
	t.IsTopkReduce, t.IsRecallEvaluation = optimized, recall
	t.ConsistencyLevel, t.GuaranteeTimestamp = b.ConsistencyLevel, b.GuaranteeTimestamp
	t.CollectionTtlTimestamps, t.EntityTtlPhysicalTime = b.CollectionTTLTimestamps, b.EntityTTLPhysicalTime
	t.IsIterator = b.IsIterator
	if b.IsIterator || t.request.Time.BarrierMVCC != 0 {
		t.MvccTimestamp = b.BarrierMVCC
	}
	if deadline, ok := ctx.Deadline(); ok {
		t.TimeoutTimestamp = tsoutil.ComposeTSByTime(deadline)
	}
	if o := t.request.Observer.OnCompiled; o != nil {
		o(t.binding, t.SearchRequest, t.queryInfos)
	}
}

func (t *searchCompiler) validateEntries() error {
	limit := paramtable.Get().ProxyCfg.MaxResultEntries.GetAsInt64()
	if limit <= 0 {
		return nil
	}
	validate := func(nq, topk, size int64) error {
		if nq*topk*max(1, size) > limit {
			return merr.WrapErrParameterInvalidMsg("number of result entries is too large")
		}
		return nil
	}
	if !t.IsAdvanced {
		return validate(t.Nq, t.Topk, t.GroupSize)
	}
	for _, path := range t.SubReqs {
		if err := validate(path.Nq, path.Topk, t.rankParams.GetGroupSize()); err != nil {
			return err
		}
	}
	return nil
}

func (t *searchCompiler) checkNq(_ context.Context) (int64, error) {
	nq := t.request.NQ
	if t.IsAdvanced {
		for i := range t.request.SubRequests {
			path := &t.request.SubRequests[i]
			subNq, err := resolveNq(path.NQ, path.PlaceholderGroup, "failed to unmarshal placeholder group for sub search")
			if err != nil {
				return 0, err
			}
			path.NQ = subNq
			if nq == 0 {
				nq = subNq
				continue
			}
			if subNq != nq {
				err = merr.WrapErrParameterInvalid(nq, subNq, "sub search request nq should be the same")
				return 0, err
			}
		}
	} else {
		var err error
		nq, err = resolveNq(nq, t.request.PlaceholderGroup, "failed to unmarshal placeholder group")
		if err != nil {
			return 0, err
		}
	}
	t.request.NQ = nq
	if err := validateNQLimit(nq); err != nil {
		return 0, merr.WrapErrParameterInvalidMsg("%s [%d] is invalid, %v", NQKey, nq, err)
	}
	return nq, nil
}

func (t *searchCompiler) initSearchAggregation() error {
	spec := t.request.SearchAgg
	if spec == nil {
		t.aggCtx = nil
		t.GroupByFieldIds = nil
		return nil
	}

	if t.GetIsAdvanced() {
		return merr.WrapErrParameterInvalidMsg("search aggregation is not supported for hybrid search")
	}

	if t.request.Highlight != nil {
		return merr.WrapErrParameterInvalidMsg("highlighter and search_aggregation cannot be used simultaneously")
	}

	if group := t.request.GroupBy; group != nil && len(group.Fields) > 0 {
		if t.request.Wire.LegacyGroupByWire {
			return merr.WrapErrParameterInvalidMsg("group_by_field and search_aggregation cannot be used simultaneously")
		}

		return merr.WrapErrParameterInvalidMsg("group_by_fields and search_aggregation cannot be used simultaneously")
	}

	aggCtx, err := searchagg.BuildSearchAggregationContext(spec, t.schema.CollectionSchema, t.GetNq())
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

func setQueryInfoIfMvEnable(queryInfo *planpb.QueryInfo, t *searchCompiler) error {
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

func validateHybridSubFunctionScore(index int, functionScore *schemapb.FunctionScore, subReq *SubSearchRequest, topLevel *schemapb.FunctionScore) error {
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
	if len(subReq.FunctionChains) > 0 {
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

func (t *searchCompiler) initAdvancedSearchRequest(ctx context.Context) error {
	log := mlog.With(mlog.Int64("collID", t.GetCollectionID()), mlog.String("collName", t.collectionName))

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

	allFields := typeutil.GetAllFieldSchemas(t.schema.CollectionSchema)
	vectorOutputFields := lo.Filter(allFields, func(field *schemapb.FieldSchema, _ int) bool {
		return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsVectorType(field.GetDataType())
	})
	// TEXT type output fields need requery since TEXT data is stored as LOB references
	textOutputFields := lo.Filter(allFields, func(field *schemapb.FieldSchema, _ int) bool {
		return lo.Contains(t.translatedOutputFields, field.GetName()) && typeutil.IsTextType(field.GetDataType())
	})

	if t.rankParams, err = bindRankParams(t.request, t.schema.CollectionSchema, t.largeTopKEnabled); err != nil {
		log.Error(ctx, "failed to bind hybrid rank parameters", mlog.Err(err))
		return err
	}

	// Parse order_by_fields from main search params
	if t.orderByFields, err = bindOrderByFields(t.request.OrderBy, t.schema.CollectionSchema); err != nil {
		log.Error(ctx, "parseOrderByFields failed", mlog.Err(err))
		return err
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
		t.needRequery = len(t.request.OutputFields) > 0
	}
	t.needRequery = t.needRequery || (t.rerankMeta != nil && len(t.rerankMeta.GetInputFieldNames()) > 0)

	t.SubReqs = make([]*internalpb.SubSearchRequest, len(t.request.SubRequests))
	t.queryInfos = make([]*planpb.QueryInfo, len(t.request.SubRequests))
	t.hybridSubSearchInfos = make([]hybridSubSearchInfo, len(t.request.SubRequests))
	t.hybridElementLevel = false

	for index := range t.request.SubRequests {
		subReq := &t.request.SubRequests[index]
		l2Chains, querynodeFunctionChains, err := splitFunctionChainsByStage(subReq.FunctionChains)
		if err != nil {
			return merr.Wrapf(err, "sub-search[%d] function chains", index)
		}
		if len(l2Chains) > 0 {
			return merr.WrapErrParameterInvalidMsg(
				"sub-search[%d] function chains only support L0 and L1 stages", index)
		}
		// The sub-search plan takes its boost scorers from the sub-request's
		// own function_score when set, otherwise from the top-level one.
		planFunctionScore := t.request.FunctionScore

		subFunctionScore := subReq.FunctionScore
		if subFunctionScore != nil {
			if err := validateHybridSubFunctionScore(index, subFunctionScore, subReq, t.request.FunctionScore); err != nil {
				return err
			}

			planFunctionScore = subFunctionScore
		}
		// For hybrid search, order_by_fields comes from main search params, not sub-search params
		plan, info, err := t.compilePath(
			subReq,
			membershipPreflightBudget,
			planFunctionScore,
			planFunctionScore != nil || len(querynodeFunctionChains) > 0,
		)
		if err != nil {
			return err
		}
		queryInfo := info.planInfo
		if queryInfo.GetSearchIteratorV2Info() != nil {
			return merr.WrapErrParameterInvalid("", "",
				"search iterator v2 is not supported for hybrid search")
		}

		convertedPlaceholder, placeholderType, err := t.convertPlaceholderIfNeeded(subReq.PlaceholderGroup, queryInfo.GetQueryFieldId())
		if err != nil {
			return err
		}

		t.observePath(subReq, info, placeholderType)
		if err := validateElementFilterVectorSearch(plan, t.schema.CollectionSchema, queryInfo.GetQueryFieldId(), placeholderType); err != nil {
			return err
		}

		subSearchInfo := classifyHybridSubSearch(t.schema.CollectionSchema, queryInfo.GetQueryFieldId(), placeholderType)
		annsField := typeutil.GetField(t.schema.CollectionSchema, queryInfo.GetQueryFieldId())
		if err := validateElementNullableVectorArraySearch(annsField, placeholderType); err != nil {
			return err
		}

		if collapseConfig := subReq.ElementScope; collapseConfig != nil {
			if subSearchInfo.Kind != hybridSubSearchStructElement {
				return merr.WrapErrParameterInvalidMsg("%s is only supported for element-level search on struct array vector sub-fields", elementScopeKey)
			}
			if err := frame.ValidateElementCollapseMetricType(*collapseConfig, resolveElementCollapseMetricType(queryInfo.GetMetricType(), annsField)); err != nil {
				return err
			}

			subSearchInfo.ElementScopeProvided = true
			subSearchInfo.Collapse = *collapseConfig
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
				if info.isIterator {
					return merr.WrapErrParameterInvalid("", "",
						"search iterator is not supported for vector array ("+searchKind+") fields in hybrid search, fieldName:"+annsField.GetName())
				}
			}
		}
		t.hybridSubSearchInfos[index] = subSearchInfo

		internalSubReq := &internalpb.SubSearchRequest{
			Dsl:                subReq.Expr,
			PlaceholderGroup:   subReq.PlaceholderGroup,
			DslType:            subReq.DSLType,
			SerializedExprPlan: nil,
			Nq:                 subReq.NQ,
			PartitionIDs:       nil,
			Topk:               queryInfo.GetTopk(),
			Offset:             info.offset,
			MetricType:         queryInfo.GetMetricType(),
			GroupByFieldId:     t.rankParams.GetGroupByFieldId(),
			GroupSize:          max(queryInfo.GetGroupSize(), queryInfo.GetMaxGroupSize()),
			IgnoreGrowing:      t.IgnoreGrowing || subReq.IgnoreGrowing,
			SearchType:         info.searchType,
		}

		internalSubReq.AnalyzerName = subReq.Analyzer
		internalSubReq.FieldId = queryInfo.GetQueryFieldId()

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
		t.retainRerankDynamicFields(plan)
		plan.QuerynodeFunctionChains = querynodeFunctionChains

		internalSubReq.SerializedExprPlan, filterPlanSize, err = MarshalPlanWithMembershipFilterSizeLimit(plan, filterPlanSize)
		if err != nil {
			return err
		}

		internalSubReq.PlaceholderGroup = convertedPlaceholder
		t.SubReqs[index] = internalSubReq
		t.queryInfos[index] = queryInfo
		log.Debug(ctx, "compiled search request",
			mlog.Int64s("plan.OutputFieldIds", plan.GetOutputFieldIds()),
			mlog.Stringer("plan", planparserv2.RedactPlanForLog(plan))) // may be very large if a large term is passed; membership blobs are redacted.
	}

	t.hybridElementLevel = frame.InferElementLevelHybrid(t.hybridSubSearchInfos)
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

	t.GroupByFieldId = t.rankParams.GetGroupByFieldId()
	t.GroupByFieldIds = t.rankParams.groupByFieldIds
	t.GroupSize = t.rankParams.GetGroupSize()

	return nil
}

func (t *searchCompiler) validateHybridArrayOfVectorGroupBy() error {
	groupByFieldIDs := t.rankParams.groupByFieldIds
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

func (t *searchCompiler) initSearchRequest(ctx context.Context) error {
	log := mlog.With(mlog.Int64("collID", t.GetCollectionID()), mlog.String("collName", t.collectionName))

	plan, info, err := t.compilePath(
		&t.request.SubSearchRequest,
		nil,
		t.request.FunctionScore,
		hasFunctionRerank(t.request),
	)
	if err != nil {
		return err
	}
	queryInfo := info.planInfo
	t.orderByFields = info.orderByFields
	t.SearchType = info.searchType

	if err := validateFunctionChainSearchRequest(t.request, false); err != nil {
		return err
	}
	var querynodeFunctionChains []*schemapb.FunctionChain
	if len(t.request.FunctionChains) > 0 {
		l2Chains, qnChains, err := splitFunctionChainsByStage(t.request.FunctionChains)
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
	if info.isIterator && (t.rerankMeta != nil || len(querynodeFunctionChains) > 0) {
		return merr.WrapErrParameterInvalidMsg("function rerank is not supported with search iterator")
	}

	// order_by and function rerank cannot be used together
	if len(t.orderByFields) > 0 && (t.rerankMeta != nil || len(querynodeFunctionChains) > 0) {
		return merr.WrapErrParameterInvalidMsg("order_by and function rerank cannot be used together: they specify conflicting sort criteria")
	}

	t.AnalyzerName = t.request.Analyzer
	t.isIterator = info.isIterator
	t.Offset = info.offset
	if t.aggCtx != nil {
		if t.isIterator {
			return merr.WrapErrParameterInvalidMsg("search iterator is not supported with search_aggregation")
		}
		if t.Offset > 0 {
			return merr.WrapErrParameterInvalidMsg("offset is not supported with search_aggregation")
		}
	}
	t.FieldId = queryInfo.GetQueryFieldId()
	var placeholderType commonpb.PlaceholderType
	t.PlaceholderGroup, placeholderType, err = t.convertPlaceholderIfNeeded(t.request.PlaceholderGroup, t.FieldId)
	if err != nil {
		return err
	}

	if err := t.addHighlightTask(t.request.Highlight, queryInfo.GetMetricType(), queryInfo.GetQueryFieldId(), t.request.PlaceholderGroup, t.GetAnalyzerName()); err != nil {
		return err
	}

	// add highlight field ids to output fields id
	if t.highlighter != nil {
		t.OutputFieldsId = append(t.OutputFieldsId, t.highlighter.RequiredFieldIDs()...)
	}

	if t.aggCtx != nil {
		t.needRequery = false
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
			t.needRequery = len(t.request.OutputFields) > 0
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
	t.retainRerankDynamicFields(plan)
	plan.QuerynodeFunctionChains = querynodeFunctionChains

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

	t.PkFilter = common.PkFilterNoPkFilter
	if p := plan.GetVectorAnns().GetPredicates(); p != nil && exprutil.HasOptimizablePkPredicate(p) {
		t.PkFilter = common.PkFilterHasPkFilter
	}
	t.observePath(&t.request.SubSearchRequest, info, placeholderType)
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
		isEmbList := IsEmbeddingListPlaceholderType(placeholderType)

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

	log.Debug(ctx, "compiled search request",
		mlog.Int64s("plan.OutputFieldIds", plan.GetOutputFieldIds()),
		mlog.Stringer("plan", planparserv2.RedactPlanForLog(plan))) // may be very large if a large term is passed; membership blobs are redacted.

	return nil
}

func (t *searchCompiler) observePath(path *SubSearchRequest, info *SearchInfo, pt commonpb.PlaceholderType) {
	if observe := t.request.Observer.OnPath; observe != nil {
		observe(SearchPathInfo{
			Schema: t.schema.CollectionSchema, Plan: info.planInfo,
			RequestedLimit: info.requestedLimit, Iterator: info.isIterator,
			RangeSearch: info.isRangeSearch, IterativeFilter: info.iterativeFilter,
			Placeholder: pt, PlaceholderGroup: path.PlaceholderGroup, NQ: path.NQ,
		})
	}
}

// retainRerankDynamicFields keeps hidden L2 inputs in the materialized dynamic
// root for ordinary Search and each Hybrid sub-search. Empty DynamicFields
// already fetches the whole root; userOutputFields still owns client projection.
func (t *searchCompiler) retainRerankDynamicFields(plan *planpb.PlanNode) {
	if len(plan.DynamicFields) == 0 || t.rerankMeta == nil {
		return
	}
	inputPlan := t.rerankMeta.GetInputPlan()
	if inputPlan == nil {
		return
	}
	fields := typeutil.NewSet[string](plan.DynamicFields...)
	for _, input := range inputPlan.Inputs {
		if input.FieldName == common.MetaFieldName && len(input.NestedPath) > 0 {
			fields.Insert(input.NestedPath[0])
		}
	}
	plan.DynamicFields = fields.Collect()
}

// convertPlaceholderIfNeeded converts fp32 vectors to fp16/bf16 if the target field uses lower precision.
// Returns converted bytes and the original placeholder type (before any conversion).
func (t *searchCompiler) convertPlaceholderIfNeeded(phgBytes []byte, fieldID int64) ([]byte, commonpb.PlaceholderType, error) {
	var schema *schemapb.CollectionSchema
	if t.schema != nil {
		schema = t.schema.CollectionSchema
	}
	field, err := frame.SearchFieldSchema(schema, fieldID)
	if err != nil {
		return nil, commonpb.PlaceholderType_None, err
	}
	return ConvertPlaceholderGroup(phgBytes, field)
}

func (t *searchCompiler) compilePath(
	path *SubSearchRequest,
	membershipBudget *planparserv2.MembershipPreflightBudget,
	functionScore *schemapb.FunctionScore,
	functionRerank bool,
) (*planpb.PlanNode, *SearchInfo, error) {
	annsFieldName := path.AnnsField
	if annsFieldName == "" {
		vecFields := typeutil.GetVectorFieldSchemas(t.schema.CollectionSchema)
		if len(vecFields) == 0 {
			return nil, nil, merr.WrapErrParameterInvalidMsg(AnnsFieldKey + " not found in schema")
		}

		if len(vecFields) > 1 {
			return nil, nil, merr.WrapErrParameterInvalidMsg("multiple anns_fields exist, please specify a anns_field in search_params")
		}
		annsFieldName = vecFields[0].Name
	}

	offset, iter, order := t.request.Offset, t.request.Iterator, t.request.OrderBy
	if t.IsAdvanced {
		offset, iter, order = 0, path.PathIterator, path.PathOrderBy
	}
	searchInfo, err := bindSearchInfo(path, t.schema.CollectionSchema, t.rankParams, t.largeTopKEnabled, offset, iter, order, t.request.GroupBy)
	if err != nil {
		return nil, nil, err
	}

	if searchInfo.collectionID > 0 && searchInfo.collectionID != t.GetCollectionID() {
		return nil, nil, merr.WrapErrParameterInvalidMsg("collection id:%d in the request is not consistent to that in the search context,"+
			"alias or database may have been changed: %d", searchInfo.collectionID, t.GetCollectionID())
	}

	annField := typeutil.GetFieldByName(t.schema.CollectionSchema, annsFieldName)
	if searchInfo.planInfo.GetGroupByFieldId() != -1 && annField.GetDataType() == schemapb.DataType_BinaryVector {
		return nil, nil, merr.WrapErrParameterInvalidMsg("not support search_group_by operation based on binary vector column")
	}

	searchInfo.planInfo.QueryFieldId = annField.GetFieldID()

	visitorArgs := &planparserv2.ParserVisitorArgs{
		Timezone:         t.resolvedTimezoneStr,
		MembershipBudget: membershipBudget,
		OnParsedExpr:     t.request.Observer.OnParsedExpr,
	}

	dsl, exprTemplateValues := path.Expr, path.TemplateValues
	hasFilter := dsl != "" || len(exprTemplateValues) > 0
	// Reranked paths keep DEFAULT to disable query hook optimizations.
	if !functionRerank {
		searchInfo.searchType = searchInfo.DetermineSearchType(hasFilter)
	}

	start := time.Now()
	plan, planErr := planparserv2.CreateSearchPlanArgs(t.schema.SchemaHelper, dsl, annsFieldName, searchInfo.planInfo, exprTemplateValues, functionScore, visitorArgs)

	if o := t.request.Observer.OnParse; o != nil {
		o(time.Since(start), planErr, exprTemplateValues)
	}
	if planErr != nil {
		mlog.Warn(t.ctx, "failed to create query plan", mlog.Err(planErr),
			mlog.Int("dsl_bytes", len(dsl)),
			mlog.String("anns field", annsFieldName), mlog.Any("query info", searchInfo.planInfo))

		return nil, nil, WrapPlanCreationError(planErr, "failed to create query plan")
	}

	collectExecFeatureBits(plan, t.request.CollectFeatureBits)
	t.predicates = append(t.predicates, plan.GetVectorAnns().GetPredicates())
	if t.partitionKeyMode {
		if err := setQueryInfoIfMvEnable(searchInfo.planInfo, t); err != nil {
			return nil, nil, err
		}
	}
	mlog.Debug(t.ctx, "create query plan",
		mlog.Int("dsl_bytes", len(dsl)),
		mlog.String("anns field", annsFieldName), mlog.Any("query info", searchInfo.planInfo))
	return plan, searchInfo, nil
}

func IsEmbeddingListPlaceholderType(pt commonpb.PlaceholderType) bool {
	_, list := frame.PlaceholderVectorType(pt)
	return list
}

func validateElementNullableVectorArraySearch(field *schemapb.FieldSchema, placeholderType commonpb.PlaceholderType) error {
	if field == nil || field.GetDataType() != schemapb.DataType_ArrayOfVector || !field.GetElementNullable() {
		return nil
	}
	if IsEmbeddingListPlaceholderType(placeholderType) {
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
	dt, list := frame.PlaceholderVectorType(placeholderType)
	isPlainVectorPlaceholderType := !list && dt != schemapb.DataType_None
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
