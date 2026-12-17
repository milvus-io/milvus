package dql

import (
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// parseQueryParams get limit and offset from queryParamsPair, both are optional.
func parseQueryParams(queryParamsPair []*commonpb.KeyValuePair, largeTopKEnabled bool, pkDataType schemapb.DataType) (*queryParams, error) {
	return unpackQueryParams(queryParamsPair, &largeTopKEnabled, pkDataType)
}

func unpackQueryParams(queryParamsPair []*commonpb.KeyValuePair, largeTopKEnabled *bool, pkDataType schemapb.DataType) (*queryParams, error) {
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
		// A schema-unbound request defers the upper bound to the client.
		// An explicit negative limit cannot stand for an omitted limit.
		if largeTopKEnabled != nil || limit <= 0 || offset < 0 {
			if err = validateMaxQueryResultWindow(offset, limit, largeTopKEnabled != nil && *largeTopKEnabled); err != nil {
				return nil, merr.Wrap(err, "invalid max query result window")
			}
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

func (t *QueryTask) projectionRequest() (*queryclient.QueryRequest, error) {
	params := t.queryParams
	order, err := orderby.ParseFieldSpecs(params.orderByFields)
	if err != nil {
		return nil, err
	}
	req := &queryclient.QueryRequest{
		ReadRequest: queryclient.ReadRequest{OutputFields: t.request.GetOutputFields()},
		GroupBy:     params.groupByFields, OrderBy: order, CalcDistance: params.calcDistance,
	}
	if params.isIterator {
		req.Iterator = &queryclient.IteratorSpec{ReduceStopForBest: params.reduceType == reduce.IReduceInOrderForBest}
	}
	if chains := t.request.GetFunctionChains(); len(chains) > 0 {
		req.PostProcess = &queryclient.PostProcessRequest{FunctionChains: chains}
	}
	return req, nil
}
