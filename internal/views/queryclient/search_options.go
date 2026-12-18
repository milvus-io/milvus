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
	"math"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	radiusKey               = "radius"
	rangeFilterKey          = "range_filter"
	iterativeFilterKey      = "iterative_filter"
	defaultMaxSearchRequest = 1024
)

const (
	SumScorer string = "sum"
	MaxScorer string = "max"
	AvgScorer string = "avg"

	IteratorField   = "iterator"
	CollectionID    = "collection_id"
	GroupByFieldKey = "group_by_field"
	GroupSizeKey    = "group_size"
	StrictGroupSize = "strict_group_size"
	JSONPath        = "json_path"
	JSONType        = "json_type"
	StrictCastKey   = "strict_cast"
	RankGroupScorer = "rank_group_scorer"
	AnnsFieldKey    = "anns_field"
	AnalyzerKey     = "analyzer_name"
	TopKKey         = "topk"
	NQKey           = "nq"
	MetricTypeKey   = common.MetricTypeKey
	ParamsKey       = common.ParamsKey

	RoundDecimalKey = "round_decimal"
	OffsetKey       = "offset"
	LimitKey        = "limit"

	SearchIterV2Key        = "search_iter_v2"
	SearchIterBatchSizeKey = "search_iter_batch_size"
	SearchIterLastBoundKey = "search_iter_last_bound"
	SearchIterIdKey        = "search_iter_id"
	SearchIterCursorKey    = "search_iter_cursor"

	GroupByFieldsKey = "group_by_fields"
	OrderByFieldsKey = "order_by_fields"

	RankTypeKey = "strategy"
)

const (
	orderByNullsFirst = "nulls_first"
	orderByNullsLast  = "nulls_last"
)

// UnpackSearchOptions is a schema-independent helper for hosts receiving
// SDK option pairs. The client itself accepts the typed request directly.
// No option pairs are retained or read during retries.
func UnpackSearchOptions(r *SearchRequest, kv []*commonpb.KeyValuePair, hybrid bool) error {
	var err error
	if raw, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(OffsetKey, kv); ok {
		r.Offset, err = strconv.ParseInt(raw, 0, 64)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("%s [%s] is invalid", OffsetKey, raw)
		}
	}
	if hybrid {
		raw, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(LimitKey, kv)
		if !ok {
			return merr.WrapErrParameterInvalidMsg("limit not found in rank_params")
		}
		r.TopK, err = strconv.ParseInt(raw, 0, 64)
		if err != nil {
			return merr.WrapErrParameterInvalidMsg("%s [%s] is invalid", LimitKey, raw)
		}
		r.RoundDecimal, err = unpackRoundDecimal(kv)
		if err != nil {
			return err
		}
		r.OrderBy, err = unpackOrder(kv)
		if err != nil {
			return err
		}
		for _, item := range kv {
			switch strings.ToLower(item.GetKey()) {
			case ParamsKey, RankTypeKey:
				if r.Rerank == nil {
					r.Rerank = &RerankRequest{}
				}
				if strings.EqualFold(item.GetKey(), RankTypeKey) {
					r.Rerank.Strategy = item.GetValue()
				} else {
					r.Rerank.Params = []byte(item.GetValue())
				}
			}
		}
	} else {
		// Explicit zero is not an unpinned read for search-by-PK. Reject a
		// malformed or impossible identity before looking up source vectors.
		if raw, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(CollectionID, kv); ok && typeutil.GetSizeOfIDs(r.IDs) > 0 {
			id, err := strconv.ParseInt(raw, 0, 64)
			if err != nil {
				return merr.WrapErrParameterInvalid("int value for collection_id", raw, "value for collection id is invalid")
			}
			if id <= 0 {
				return merr.WrapErrParameterInvalidMsg("collection id %d is invalid", id)
			}
		}
		if err = unpackPath(&r.SubSearchRequest, kv, 0, r.Offset); err != nil {
			return err
		}
		r.OrderBy, r.Iterator = r.PathOrderBy, r.PathIterator
		r.PathOrderBy, r.PathIterator = nil, nil
		r.CollectionID = r.PathCollectionID
	}
	r.GroupBy, err = unpackGroup(kv)
	if err != nil {
		return err
	}
	_, legacy := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldKey, kv)
	_, plural := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupByFieldsKey, kv)
	r.Wire.LegacyGroupByWire = legacy && !plural && r.SearchAgg == nil
	return nil
}

// UnpackSubSearchOptions applies the hybrid result window when an ANN path
// omits its own topk, retaining the caller's precision for that path.
func UnpackSubSearchOptions(path *SubSearchRequest, kv []*commonpb.KeyValuePair, window int64) error {
	if err := unpackPath(path, kv, window, 0); err != nil {
		return err
	}
	cfg, present, sanitized, err := parseAndRemoveElementScope(string(path.Params))
	if err != nil {
		return err
	}
	if present {
		path.ElementScope = &cfg
		path.Params = []byte(sanitized)
	}
	return nil
}

func unpackPath(path *SubSearchRequest, kv []*commonpb.KeyValuePair, window, offset int64) error {
	value := func(key string) string { x, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(key, kv); return x }
	raw, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(TopKKey, kv)
	n, err := strconv.ParseInt(raw, 0, 64)
	if !ok || err != nil {
		if window <= 0 {
			if !ok {
				return merr.WrapErrParameterMissingMsg("topk is required")
			}
			return merr.WrapErrParameterInvalidMsg("topk [%s] is invalid", raw)
		}
		n = window
	}
	path.TopK = n
	path.AnnsField = value(AnnsFieldKey)
	path.MetricType = value(MetricTypeKey)
	path.Hints = value(common.HintsKey)
	path.Analyzer = value(AnalyzerKey)
	path.Params = []byte(value(ParamsKey))
	path.PathCollectionID, _ = strconv.ParseInt(value(CollectionID), 0, 64)
	path.RoundDecimal, err = unpackRoundDecimal(kv)
	if err != nil {
		return err
	}
	iter := value(IteratorField)
	isIterator := iter == "True" || iter == "true"
	v2, err := unpackIterator(kv, isIterator, offset)
	if err != nil {
		return merr.Combine(merr.Wrap(err, "parse iterator v2 info failed"), merr.ErrParameterInvalid)
	}
	if isIterator {
		path.PathIterator = &IteratorSpec{SearchV2: v2}
	}
	path.PathOrderBy, err = unpackOrder(kv)
	return err
}

func unpackRoundDecimal(kv []*commonpb.KeyValuePair) (int64, error) {
	raw, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(RoundDecimalKey, kv)
	if !ok {
		return -1, nil
	}
	n, err := strconv.ParseInt(raw, 0, 64)
	if err != nil || n < -1 || n > 6 {
		return 0, merr.WrapErrParameterInvalidMsg("%s [%s] is invalid, should be -1 or an integer in range [0, 6]", RoundDecimalKey, raw)
	}
	return n, nil
}

func unpackOrder(searchParamsPair []*commonpb.KeyValuePair) ([]OrderByField, error) {
	orderByStr, err := funcutil.GetAttrByKeyFromRepeatedKV(OrderByFieldsKey, searchParamsPair)
	if err != nil || orderByStr == "" {
		return nil, nil
	}

	var orderByFields []OrderByField
	pairs := strings.Split(orderByStr, ",")
	for _, pair := range pairs {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}

		fieldSpec, direction, nullOrdering, err := splitOrderByFieldOptions(pair)
		if err != nil {
			return nil, err
		}
		if fieldSpec == "" {
			return nil, merr.WrapErrParameterInvalidMsg("empty field name in order_by_fields")
		}

		ascending := true
		if direction != "" {
			switch strings.ToLower(direction) {
			case "asc", "ascending":
				ascending = true
			case "desc", "descending":
				ascending = false
			default:
				return nil, merr.WrapErrParameterInvalidMsg("invalid order direction '%s' for field '%s', expected 'asc' or 'desc'", direction, fieldSpec)
			}
		}

		nullsFirst := !ascending
		if nullOrdering != "" {
			switch strings.ToLower(nullOrdering) {
			case orderByNullsFirst:
				nullsFirst = true
			case orderByNullsLast:
				nullsFirst = false
			default:
				return nil, merr.WrapErrParameterInvalidMsg("invalid null ordering '%s', expected '%s' or '%s'", nullOrdering, orderByNullsFirst, orderByNullsLast)
			}
		}

		orderByFields = append(orderByFields, OrderByField{Name: fieldSpec, Descending: !ascending, NullsFirst: nullsFirst})
	}
	return orderByFields, nil
}

func splitOrderByFieldOptions(pair string) (fieldSpec, direction, nullOrdering string, err error) {
	bracketDepth := 0
	colonIdxs := make([]int, 0, 2)
	for i, ch := range pair {
		switch ch {
		case '[':
			bracketDepth++
		case ']':
			bracketDepth--
		case ':':
			if bracketDepth == 0 {
				colonIdxs = append(colonIdxs, i)
				if len(colonIdxs) > 2 {
					return "", "", "", merr.WrapErrParameterInvalidMsg("too many order_by field options in '%s'", pair)
				}
			}
		}
	}

	switch len(colonIdxs) {
	case 0:
		return strings.TrimSpace(pair), "", "", nil
	case 1:
		return strings.TrimSpace(pair[:colonIdxs[0]]), strings.TrimSpace(pair[colonIdxs[0]+1:]), "", nil
	default:
		return strings.TrimSpace(pair[:colonIdxs[0]]), strings.TrimSpace(pair[colonIdxs[0]+1 : colonIdxs[1]]), strings.TrimSpace(pair[colonIdxs[1]+1:]), nil
	}
}

func isValidSearchIterToken(token string) bool {
	_, err := uuid.Parse(token)
	return err == nil
}

func unpackIterator(searchParamsPair []*commonpb.KeyValuePair, isIterator bool, offset int64) (*planpb.SearchIteratorV2Info, error) {
	isIteratorV2Str, _ := funcutil.GetAttrByKeyFromRepeatedKV(SearchIterV2Key, searchParamsPair)
	isIteratorV2, _ := strconv.ParseBool(isIteratorV2Str)
	if !isIteratorV2 {
		return nil, nil
	}

	// iteratorV1 and iteratorV2 should be set together for compatibility
	if !isIterator {
		return nil, merr.WrapErrParameterMissingMsg("both %s and %s must be set in the SDK", IteratorField, SearchIterV2Key)
	}

	// disable groupBy when doing iteratorV2
	// same behavior with V1

	// disable offset when doing iteratorV2
	if isIteratorV2 && offset > 0 {
		return nil, merr.WrapErrParameterInvalid("", "",
			"Setting an offset is not permitted when using a search iterator v2")
	}

	// parse token, generate if not exist
	token, _ := funcutil.GetAttrByKeyFromRepeatedKV(SearchIterIdKey, searchParamsPair)
	if token == "" {
		generatedToken, err := uuid.NewRandom()
		if err != nil {
			return nil, err
		}
		token = generatedToken.String()
	} else if !isValidSearchIterToken(token) {
		return nil, merr.WrapErrParameterInvalidMsg("invalid token format")
	}

	// parse batch size, required non-zero value
	batchSizeStr, _ := funcutil.GetAttrByKeyFromRepeatedKV(SearchIterBatchSizeKey, searchParamsPair)
	if batchSizeStr == "" {
		return nil, merr.WrapErrParameterMissingMsg("batch size is required")
	}
	batchSize, err := strconv.ParseInt(batchSizeStr, 0, 64)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidMsg("batch size is invalid, %d", batchSize)
	}
	// use the same validation logic as topk
	if batchSize <= 0 || batchSize > math.MaxUint32 {
		return nil, merr.WrapErrParameterInvalidMsg("batch size is invalid, %v", err)
	}

	// prepare plan iterator v2 info proto
	planIteratorV2Info := &planpb.SearchIteratorV2Info{
		Token:     token,
		BatchSize: uint32(batchSize),
	}

	// append optional last bound if applicable
	lastBoundStr, _ := funcutil.GetAttrByKeyFromRepeatedKV(SearchIterLastBoundKey, searchParamsPair)
	if lastBoundStr != "" {
		lastBound, err := strconv.ParseFloat(lastBoundStr, 32)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("failed to parse input last bound, %v", err)
		}
		lastBoundFloat32 := float32(lastBound)
		planIteratorV2Info.LastBound = &lastBoundFloat32 // escape pointer
	}

	// Decode the cursor returned by the previous page when the SDK forwards it.
	// Unlike search_iter_id (which many SDKs cache once on page 1 and keep
	// constant), search_iter_cursor is updated per page and carries exact
	// (last_bound, last_primary_key[, last_element_index]) tie state.
	cursor, _ := funcutil.GetAttrByKeyFromRepeatedKV(SearchIterCursorKey, searchParamsPair)
	if cursor != "" {
		bound, pkType, hasPK, pkBytes, elemIdx, ok := frame.DecodeSearchIterCursor(cursor)
		if !ok {
			return nil, merr.WrapErrParameterInvalidMsg("invalid cursor format")
		}
		planIteratorV2Info.LastBound = &bound
		if hasPK {
			planIteratorV2Info.LastPrimaryKey = pkBytes
			pkTypeInt := int32(pkType)
			planIteratorV2Info.PrimaryKeyType = &pkTypeInt
		}
		if elemIdx != nil {
			planIteratorV2Info.LastElementIndex = elemIdx
		}
	}

	return planIteratorV2Info, nil
}

func unpackGroup(searchParamsPair []*commonpb.KeyValuePair) (*GroupByRequest, error) {
	ret := &GroupByRequest{}
	// 1. parse group-by field name(s).
	// `group_by_field` (singular, legacy SDK) wins over `group_by_fields` (plural, new SDK).
	// When both are set the plural list is silently ignored to preserve old-client behavior.
	var groupByFieldNames []string
	if legacy, err := funcutil.GetAttrByKeyFromRepeatedKV(GroupByFieldKey, searchParamsPair); err == nil {
		if trimmed := strings.TrimSpace(legacy); trimmed != "" {
			groupByFieldNames = []string{trimmed}
		}
	}
	if len(groupByFieldNames) == 0 {
		if plural, err := funcutil.GetAttrByKeyFromRepeatedKV(GroupByFieldsKey, searchParamsPair); err == nil {
			for _, f := range strings.Split(plural, ",") {
				if trimmed := strings.TrimSpace(f); trimmed != "" {
					groupByFieldNames = append(groupByFieldNames, trimmed)
				}
			}
		}
	}

	ret.Fields = groupByFieldNames
	ret.Scorer = getGroupScorerStr(searchParamsPair)
	ret.GroupSize = 1
	if raw, ok := funcutil.TryGetAttrByKeyFromRepeatedKV(GroupSizeKey, searchParamsPair); ok {
		size, err := strconv.ParseInt(raw, 0, 64)
		if err != nil {
			return nil, merr.WrapErrParameterInvalidMsg("failed to parse input group size:%s", raw)
		}
		if size <= 0 {
			return nil, merr.WrapErrParameterInvalidMsg("input group size:%d is negative, failed to do search_groupby", size)
		}
		ret.GroupSize = size
	}
	if limit := paramtable.Get().QuotaConfig.MaxGroupSize.GetAsInt64(); ret.GroupSize > limit {
		return nil, merr.WrapErrParameterInvalidMsg("input group size:%d exceeds configured max group size:%d", ret.GroupSize, limit)
	}
	// Older SDKs silently default invalid booleans and unknown JSON types.
	value := func(key string) string {
		v, _ := funcutil.TryGetAttrByKeyFromRepeatedKV(key, searchParamsPair)
		return v
	}
	ret.StrictGroupSize, _ = strconv.ParseBool(value(StrictGroupSize))
	ret.StrictCast, _ = strconv.ParseBool(value(StrictCastKey))
	ret.JSONPath = value(JSONPath)
	ret.JSONType = schemapb.DataType(schemapb.DataType_value[value(JSONType)])
	return ret, nil
}

func getGroupScorerStr(params []*commonpb.KeyValuePair) string {
	groupScorerStr, err := funcutil.GetAttrByKeyFromRepeatedKV(RankGroupScorer, params)
	if err != nil {
		groupScorerStr = MaxScorer
	}
	return groupScorerStr
}
