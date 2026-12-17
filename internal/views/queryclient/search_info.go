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
	"strings"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type rankParams struct {
	limit             int64
	offset            int64
	roundDecimal      int64
	groupByFieldIds   []int64
	groupByFieldNames []string
	groupSize         int64
	strictGroupSize   bool
	// Preserve the dynamic key when grouping by a path under $meta.
	jsonPath   string
	jsonType   schemapb.DataType
	strictCast bool
}

// GetGroupByFieldId returns the first group-by field id, or -1 when none is set.
// Kept as a single-field convenience for call sites that have not yet migrated
// to the multi-field plural accessor.
func (r *rankParams) GetGroupByFieldId() int64 {
	if r != nil && len(r.groupByFieldIds) > 0 {
		return r.groupByFieldIds[0]
	}
	return -1
}

// GetGroupByFieldName returns the first group-by field name, or "" when none is set.
func (r *rankParams) GetGroupByFieldName() string {
	if r != nil && len(r.groupByFieldNames) > 0 {
		return r.groupByFieldNames[0]
	}
	return ""
}

func (r *rankParams) GetGroupSize() int64 {
	if r != nil {
		return r.groupSize
	}
	return 1
}

// GetSubSearchGroupSize returns how many entities per group each hybrid
// sub-search keeps. It is larger than the requested group size so that the
// reranker sees the score of an entity on every route. With group_size=1, one
// route may keep A1 and another A2 of the same group; each then misses the
// other route's score. The final group_by still uses GetGroupSize, and
// strict_group_size still fills each group only to GetGroupSize, so the
// larger value does not make the search scan more rows.
func (r *rankParams) GetSubSearchGroupSize() int64 {
	groupSize := r.GetGroupSize()
	if r == nil || groupSize <= 0 {
		return groupSize
	}
	factor := paramtable.Get().ProxyCfg.HybridSearchGroupSizeFactor.GetAsInt64()
	if factor <= 1 {
		return groupSize
	}
	return groupSize * factor
}

type SearchInfo struct {
	searchType      internalpb.SearchType
	planInfo        *planpb.QueryInfo
	offset          int64
	isIterator      bool
	collectionID    int64
	orderByFields   []frame.OrderByField
	iterativeFilter bool
	// isRangeSearch is reported so the caller can count the feature; the parse
	// happens here and nothing else reconstructs it.
	isRangeSearch bool
	// requestedLimit is the limit the client asked for, before an iterator
	// clamps it or the offset is added, reported for the limit distribution.
	requestedLimit int64
}

// DetermineSearchType classifies the search based on the parsed search info
// and whether a filter expression is present. The caller supplies hasFilter
// because the DSL and templates are bound after the search options.
func (s *SearchInfo) DetermineSearchType(hasFilter bool) internalpb.SearchType {
	isRangeSearch := gjson.Get(s.planInfo.GetSearchParams(), radiusKey).Exists()
	hasGroupBy := s.planInfo.GetGroupByFieldId() > 0 || len(s.planInfo.GetGroupByFieldIds()) > 0
	if isRangeSearch || hasGroupBy || s.isIterator || s.iterativeFilter {
		return internalpb.SearchType_DEFAULT
	}
	if hasFilter {
		return internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER
	}
	return internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER
}

func bindOrderByFields(fields []OrderByField, schema *schemapb.CollectionSchema) ([]frame.OrderByField, error) {
	if len(fields) == 0 {
		return nil, nil
	}
	// Build field name to schema map and find dynamic field
	fieldSchemaMap := make(map[string]*schemapb.FieldSchema)
	var dynamicField *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		fieldSchemaMap[field.GetName()] = field
		if field.GetIsDynamic() {
			dynamicField = field
		}
	}

	out := make([]frame.OrderByField, 0, len(fields))
	for _, spec := range fields {
		field, err := bindOrderByField(spec, fieldSchemaMap, dynamicField, schema)
		if err != nil {
			return nil, err
		}
		out = append(out, field)
	}
	return out, nil
}

// The sorter uses physical column names and JSON pointers. The retained
// read needs the original dynamic key or the root of a regular JSON column.
func bindOrderByField(spec OrderByField, fields map[string]*schemapb.FieldSchema, dynamic *schemapb.FieldSchema, schema *schemapb.CollectionSchema) (frame.OrderByField, error) {
	fieldSpec := spec.Name
	root, nested := searchFieldRoot(fieldSpec)
	field := fields[root]
	key := frame.OrderByField{FieldName: root, OutputFieldName: root, Ascending: !spec.Descending, NullsFirst: spec.NullsFirst}
	switch {
	case field == nil && dynamic == nil:
		if nested {
			return key, merr.WrapErrParameterInvalidMsg("order_by field '%s' not found in schema and no dynamic field available", root)
		}
		return key, merr.WrapErrParameterInvalidMsg("order_by field '%s' does not exist in collection schema", fieldSpec)
	case field == nil:
		field = dynamic
	case !nested:
		if !isSortableFieldType(field.GetDataType()) {
			return key, merr.WrapErrParameterInvalidMsg("order_by field '%s' has unsortable type %s; supported types: bool, int8/16/32/64, float, double, string, varchar; for JSON fields use path syntax like field[\"key\"]",
				fieldSpec, field.GetDataType().String())
		}
		key.FieldID = field.GetFieldID()
		return key, nil
	case field.GetIsDynamic():
		// Explicit $meta["key"] is a valid Query projection.
		key.OutputFieldName = fieldSpec
	case !typeutil.IsJSONType(field.GetDataType()):
		return key, merr.WrapErrParameterInvalidMsg("order_by field '%s' has brackets but is not a JSON type", fieldSpec)
	}
	key.FieldID = field.GetFieldID()
	key.IsDynamicField = field.GetIsDynamic()
	if key.IsDynamicField {
		key.FieldName = common.MetaFieldName
	}
	path, err := typeutil2.ParseAndVerifyNestedPath(fieldSpec, schema, key.FieldID)
	if err != nil {
		if !nested {
			return key, merr.WrapErrParameterInvalidErr(err, "invalid dynamic field key '%s'", fieldSpec)
		}
		return key, merr.WrapErrParameterInvalidErr(err, "invalid JSON path in order_by field '%s'", fieldSpec)
	}
	key.JSONPath = path
	return key, nil
}

func searchFieldRoot(name string) (string, bool) {
	if root, _, ok := strings.Cut(name, "["); ok && strings.Contains(name, "]") {
		return root, true
	}
	return name, false
}

// isSortableFieldType returns true if the data type can be used for order_by
// Note: JSON type is not directly sortable. Use JSON path syntax (e.g., metadata["price"])
// to sort by specific JSON subfields, or use dynamic fields for schema-less data.
func isSortableFieldType(dataType schemapb.DataType) bool {
	switch dataType {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8,
		schemapb.DataType_Int16,
		schemapb.DataType_Int32,
		schemapb.DataType_Int64,
		schemapb.DataType_Float,
		schemapb.DataType_Double,
		schemapb.DataType_String,
		schemapb.DataType_VarChar:
		return true
	default:
		// Vectors, Arrays, JSON (without path), etc. are not sortable
		return false
	}
}

func bindSearchInfo(path *SubSearchRequest, schema *schemapb.CollectionSchema, rank *rankParams, largeTopKEnabled bool, offset int64, iter *IteratorSpec, order []OrderByField, group *GroupByRequest) (*SearchInfo, error) {
	topK := path.TopK
	if rank != nil && topK == 0 {
		topK = rank.limit + rank.offset
	}
	requestedLimit := topK
	isIterator := iter != nil
	if err := validateLimit(topK, largeTopKEnabled); err != nil {
		if isIterator {
			// 1. if the request is from iterator, we set topK to QuotaLimit as the iterator can resolve too large topK problem
			// 2. GetAsInt64 has cached inside, no need to worry about cpu cost for parsing here
			if largeTopKEnabled {
				topK = paramtable.Get().QuotaConfig.LargeTopKLimit.GetAsInt64()
			} else {
				topK = paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64()
			}
		} else {
			return nil, merr.WrapErrParameterInvalidMsg("%s [%d] is invalid, %v", TopKKey, topK, err)
		}
	}

	if offset != 0 {
		if err := validateLimit(offset, largeTopKEnabled); err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("offset [%d] is invalid, %v", offset, err)
		}
	}
	queryTopK := topK + offset
	if err := validateLimit(queryTopK, largeTopKEnabled); err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("offset+topk [%d] is invalid, %v", queryTopK, err)
	}
	if path.RoundDecimal < -1 || path.RoundDecimal > 6 {
		return nil, merr.WrapErrParameterInvalidMsg("round_decimal [%d] is invalid, should be -1 or an integer in range [0, 6]", path.RoundDecimal)
	}
	metricType, hints, roundDecimal, searchParamStr := path.MetricType, path.Hints, path.RoundDecimal, string(path.Params)
	params := rank
	var maxGroupSize int64
	if rank != nil {
		maxGroupSize = rank.GetSubSearchGroupSize()
	} else {
		var err error
		params, err = bindGroup(group, schema)
		if err != nil {
			return nil, err
		}
	}
	groupByFieldId, groupByFieldIds, groupSize, strictGroupSize := params.GetGroupByFieldId(), params.groupByFieldIds, params.groupSize, params.strictGroupSize
	jsonPath, jsonType, strictCast := params.jsonPath, params.jsonType, params.strictCast
	if isIterator && groupByFieldId > 0 {
		return nil, merr.WrapErrParameterInvalid("", "",
			"Not allowed to do groupBy when doing iteration")
	}

	isRangeSearch := gjson.Get(searchParamStr, radiusKey).Exists()
	isIterativeFilter := (hints == iterativeFilterKey) || strings.Contains(searchParamStr, iterativeFilterKey)
	if !isRangeSearch && gjson.Get(searchParamStr, rangeFilterKey).Exists() {
		return nil, merr.WrapErrParameterInvalid("range_filter", "",
			"range_filter requires radius to be set; range_filter alone is not a valid range search parameter")
	}
	if isRangeSearch && groupByFieldId > 0 {
		return nil, merr.WrapErrParameterInvalid("", "",
			"Not allowed to do range-search when doing search-group-by")
	}

	var planSearchIteratorV2Info *planpb.SearchIteratorV2Info
	if isIterator && iter.SearchV2 != nil {
		if offset > 0 {
			return nil, merr.WrapErrParameterInvalidMsg("Setting an offset is not permitted when using a search iterator v2")
		}
		planSearchIteratorV2Info = proto.CloneOf(iter.SearchV2)
		if token := planSearchIteratorV2Info.GetToken(); token == "" {
			generated, err := uuid.NewRandom()
			if err != nil {
				return nil, err
			}
			planSearchIteratorV2Info.Token = generated.String()
		} else if !isValidSearchIterToken(token) {
			return nil, merr.WrapErrParameterInvalidMsg("invalid token format")
		}
		queryTopK = int64(iter.SearchV2.BatchSize)
		if err := validateLimit(queryTopK, largeTopKEnabled); err != nil {
			return nil, merr.Wrap(err, "batch size is invalid")
		}
	}
	orderByFields, err := bindOrderByFields(order, schema)
	if err != nil {
		return nil, err
	}
	if len(groupByFieldIds) > 1 && len(orderByFields) > 0 {
		return nil, merr.WrapErrParameterInvalidMsg(
			"order_by_fields is not supported with multi-field group_by_fields")
	}

	// 8. validate iterator + order_by combination is not allowed
	if isIterator && len(orderByFields) > 0 {
		return nil, merr.WrapErrParameterInvalid("", "",
			"order_by is not supported when using search iterator")
	}

	return &SearchInfo{
		planInfo: &planpb.QueryInfo{
			Topk:                 queryTopK,
			MetricType:           metricType,
			SearchParams:         searchParamStr,
			RoundDecimal:         roundDecimal,
			GroupByFieldId:       groupByFieldId,
			GroupByFieldIds:      groupByFieldIds,
			GroupSize:            groupSize,
			MaxGroupSize:         maxGroupSize,
			StrictGroupSize:      strictGroupSize,
			Hints:                hints,
			SearchIteratorV2Info: planSearchIteratorV2Info,
			JsonPath:             jsonPath,
			JsonType:             jsonType,
			StrictCast:           strictCast,
		},
		offset:          offset,
		isIterator:      isIterator,
		collectionID:    path.PathCollectionID,
		orderByFields:   orderByFields,
		iterativeFilter: isIterativeFilter,
		isRangeSearch:   isRangeSearch,
		requestedLimit:  requestedLimit,
	}, nil
}

func getOutputFieldIDs(schema *schemautil.SchemaInfo, outputFields []string) (outputFieldIDs []int64, err error) {
	outputFieldIDs = make([]int64, 0, len(outputFields))
	for _, name := range outputFields {
		id, ok := schema.MapFieldID(name)
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("Field %s not exist", name)
		}
		outputFieldIDs = append(outputFieldIDs, id)
	}
	return outputFieldIDs, nil
}

// resolveNq returns the number of query rows of a search. The placeholder
// group is what the query nodes execute, so its row count is the answer; the
// nq a client declares is optional (older clients and the RESTful API leave it
// at 0) and has to agree with that count when both are present. A request
// whose nq disagreed used to be forwarded and fail on a query node while
// reducing results.
//
// A declared nq with no placeholder group at all is passed through unchanged:
// that request carries nothing to search with and the query nodes refuse it.
func resolveNq(declared int64, placeholderGroup []byte, malformedMsg string) (int64, error) {
	if declared != 0 && len(placeholderGroup) == 0 {
		return declared, nil
	}
	rows, err := countPlaceholderGroupNQ(placeholderGroup, malformedMsg)
	if err != nil {
		return 0, err
	}
	if err := validateDeclaredNq(declared, rows); err != nil {
		return 0, err
	}
	return rows, nil
}

func countPlaceholderGroupNQ(placeholderGroup []byte, malformedMsg string) (int64, error) {
	rows, err := funcutil.CountPlaceholderGroupValues(placeholderGroup)
	if err != nil {
		// Let the decoder name what is wrong with the bytes. Should it accept
		// them after all, its count stands.
		group := &commonpb.PlaceholderGroup{}
		if err := proto.Unmarshal(placeholderGroup, group); err != nil {
			return 0, merr.WrapErrParameterInvalidErr(err, "%s", malformedMsg)
		}
		rows = 0
		for _, placeholder := range group.GetPlaceholders() {
			rows += int64(len(placeholder.GetValues()))
		}
	}
	return rows, nil
}

func validateDeclaredNq(declared, rows int64) error {
	if declared != 0 && declared != rows {
		return merr.WrapErrParameterInvalidMsg(
			"nq %d does not match the %d query rows in the placeholder group", declared, rows)
	}
	return nil
}

// checkGroupByFieldType refuses a group-by field of a type the group-by
// operator cannot hold as a key.
//
// The name used to resolve to a field id with no look at the type, so a
// request grouping by a vector field was accepted here and either degenerated
// into an ungrouped search or surfaced as an execution error deep in the
// query, depending on the path. The supported list mirrors the switch in
// SearchGroupByOperator.cpp: bool, the integer widths, timestamptz, varchar,
// and json, whose inner value is checked at execution where the path is known.
func checkGroupByFieldType(field *schemapb.FieldSchema) error {
	switch field.GetDataType() {
	case schemapb.DataType_Bool,
		schemapb.DataType_Int8, schemapb.DataType_Int16,
		schemapb.DataType_Int32, schemapb.DataType_Int64,
		schemapb.DataType_Timestamptz,
		schemapb.DataType_VarChar,
		schemapb.DataType_JSON:
		// DataType_String is deliberately absent: the executor's switch has a
		// VARCHAR case and no STRING case, so admitting it here would only
		// move the failure back into the execution layer.
		return nil
	case schemapb.DataType_BinaryVector:
		// The executor's own words for this case, kept verbatim: clients pin
		// on them, and moving the check earlier should not change what the
		// caller reads.
		return merr.WrapErrParameterInvalidMsg(
			"not support search_group_by operation based on binary vector column")
	default:
		return merr.WrapErrParameterInvalidMsg(
			"unsupported data type for group by: field %s is a %s",
			field.GetName(), field.GetDataType().String())
	}
}

func parseGroupByField(name string, schema *schemapb.CollectionSchema) (int64, string, error) {
	if name == "" {
		return -1, "", nil
	}
	// A bracketed JSON key uses the root column. Unknown roots resolve
	// to the dynamic field, keeping the entire path for the worker.
	root, nested := searchFieldRoot(name)
	var dynamic *schemapb.FieldSchema
	for _, field := range schema.GetFields() {
		if field.GetIsDynamic() {
			dynamic = field
		}
		if field.GetName() != root {
			continue
		}
		if err := checkGroupByFieldType(field); err != nil {
			return -1, "", err
		}
		if nested && typeutil.IsJSONType(field.DataType) {
			return field.FieldID, name, nil
		}
		return field.FieldID, "", nil
	}
	if dynamic != nil {
		return dynamic.FieldID, name, nil
	}
	return -1, "", merr.WrapErrAsInputError(merr.WrapErrFieldNotFound(name, "groupBy field not found in schema"))
}

func bindGroup(group *GroupByRequest, schema *schemapb.CollectionSchema) (*rankParams, error) {
	ret := &rankParams{groupSize: 1}
	if group == nil {
		return ret, nil
	}
	groupByFieldNames := group.Fields
	// Resolve each name to fieldId (and optional jsonPath).
	// Multi-field + jsonPath is rejected because this layer carries a single jsonPath.
	jsonGroupFields := 0
	for _, name := range groupByFieldNames {
		fieldId, jsonPath, err := parseGroupByField(name, schema)
		if err != nil {
			return nil, err
		}
		ret.groupByFieldIds = append(ret.groupByFieldIds, fieldId)
		ret.groupByFieldNames = append(ret.groupByFieldNames, name)
		// The plan carries a single json_path/json_type, and the executor
		// asserts at most one JSON group-by field; two bare JSON fields used
		// to pass here (neither produces a jsonPath) and fail only deep in
		// execution.
		if field := typeutil.GetFieldByID(schema, fieldId); field != nil && typeutil.IsJSONType(field.GetDataType()) {
			jsonGroupFields++
			if jsonGroupFields > 1 {
				return nil, merr.WrapErrParameterInvalidMsg("at most one JSON field can be grouped by, field:%s", name)
			}
		}
		if jsonPath != "" {
			if len(groupByFieldNames) > 1 {
				return nil, merr.WrapErrParameterInvalidMsg("group_by with json path is not supported for multi-field group_by, field:%s", name)
			}
			ret.jsonPath = jsonPath
		}
	}

	if group.GroupSize < 0 || group.GroupSize > paramtable.Get().QuotaConfig.MaxGroupSize.GetAsInt64() {
		return nil, merr.WrapErrParameterInvalidMsg("invalid group size: %d", group.GroupSize)
	}
	ret.groupSize = max(1, group.GroupSize)
	ret.strictGroupSize, ret.jsonType, ret.strictCast = group.StrictGroupSize, group.JSONType, group.StrictCast
	if group.JSONPath != "" {
		ret.jsonPath = group.JSONPath
	}
	if ret.jsonPath != "" {
		var err error
		ret.jsonPath, err = typeutil2.ParseAndVerifyNestedPath(ret.jsonPath, schema, ret.GetGroupByFieldId())
		if err != nil {
			return nil, err
		}
	}
	return ret, nil
}

func bindRankParams(req *SearchRequest, schema *schemapb.CollectionSchema, large bool) (*rankParams, error) {
	if err := ValidateMaxQueryResultWindow(req.Offset, req.TopK, large); err != nil {
		return nil, merr.Wrap(err, "invalid max query result window")
	}
	if req.RoundDecimal < -1 || req.RoundDecimal > 6 {
		return nil, merr.WrapErrParameterInvalidMsg("round_decimal [%d] is invalid, should be -1 or an integer in range [0, 6]", req.RoundDecimal)
	}
	rank, err := bindGroup(req.GroupBy, schema)
	if err != nil {
		return nil, err
	}
	rank.limit, rank.offset, rank.roundDecimal = req.TopK, req.Offset, req.RoundDecimal
	return rank, nil
}

// validateLimit checks that a search/query limit is within the configured range.
func validateLimit(limit int64, largeTopKEnabled bool) error {
	topKLimit := paramtable.Get().QuotaConfig.TopKLimit.GetAsInt64()
	if largeTopKEnabled {
		topKLimit = paramtable.Get().QuotaConfig.LargeTopKLimit.GetAsInt64()
	}
	if limit <= 0 || limit > topKLimit {
		return merr.WrapErrParameterInvalidMsg("it should be in range [1, %d], but got %d", topKLimit, limit)
	}
	return nil
}

func validateNQLimit(limit int64) error {
	nqLimit := paramtable.Get().QuotaConfig.NQLimit.GetAsInt64()
	if limit <= 0 || limit > nqLimit {
		return merr.WrapErrParameterInvalidMsg("nq (number of search vector per search request) should be in range [1, %d], but got %d", nqLimit, limit)
	}
	return nil
}

func getBM25FunctionOfAnnsField(fieldID int64, functions []*schemapb.FunctionSchema) (*schemapb.FunctionSchema, bool) {
	return lo.Find(functions, func(function *schemapb.FunctionSchema) bool {
		return function.GetType() == schemapb.FunctionType_BM25 && len(function.OutputFieldIds) > 0 && function.OutputFieldIds[0] == fieldID
	})
}
