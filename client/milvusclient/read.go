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

package milvusclient

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
	"github.com/milvus-io/milvus/client/v3/internal/typeutil"
)

func (c *Client) Search(ctx context.Context, option SearchOption, callOptions ...grpc.CallOption) ([]ResultSet, error) {
	resultSets, _, err := c.search(ctx, option, nil, callOptions...)
	return resultSets, err
}

// SearchWithExplain executes a vector search with execution explain enabled.
// Servers without execution explain support return a nil *ExplainResult with a
// nil error; ExplainLevelDetail requires server support for detailed explain.
func (c *Client) SearchWithExplain(ctx context.Context, option SearchOption, explain ExplainOption, callOptions ...grpc.CallOption) ([]ResultSet, *ExplainResult, error) {
	return c.search(ctx, option, &explain, callOptions...)
}

func (c *Client) search(ctx context.Context, option SearchOption, explain *ExplainOption, callOptions ...grpc.CallOption) ([]ResultSet, *ExplainResult, error) {
	startTime := time.Now()
	req, err := option.Request()
	if err != nil {
		c.recordOperation("Search", "", startTime, err)
		return nil, nil, err
	}
	if explain != nil {
		params, err := withExplainParams(req.GetSearchParams(), *explain)
		if err != nil {
			c.recordOperation("Search", req.GetCollectionName(), startTime, err)
			return nil, nil, err
		}
		req = proto.Clone(req).(*milvuspb.SearchRequest)
		req.SearchParams = params
	}
	collectionName := req.GetCollectionName()
	defer func() {
		c.recordOperation("Search", collectionName, startTime, err)
	}()
	db := c.getCurrentDB()
	req.DbName = db
	req.GuaranteeTimestamp = c.guaranteeTimestamp(newCollectionCacheKey(db, collectionName), req.GetConsistencyLevel(), req.GetUseDefaultConsistency())

	collection, err := c.getCollectionInDB(ctx, db, collectionName)
	if err != nil {
		return nil, nil, err
	}

	var resultSets []ResultSet
	var explainRes *ExplainResult

	err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Search(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}
		resultSets, err = c.handleSearchResult(collection.Schema, req.GetOutputFields(), int(resp.GetResults().GetNumQueries()), resp)
		if err == nil && explain != nil {
			explainRes = explainResultFromPB(resp.GetExplain())
		}

		return err
	})

	return resultSets, explainRes, err
}

func (c *Client) handleSearchResult(schema *entity.Schema, outputFields []string, nq int, resp *milvuspb.SearchResults) ([]ResultSet, error) {
	sr := make([]ResultSet, 0, nq)
	results := resp.GetResults()
	aggBuckets, err := parseAggregationBuckets(results)
	if err != nil {
		return nil, err
	}
	isAggregationResult := len(results.GetAggTopks()) > 0 || len(results.GetAggBuckets()) > 0
	offset := 0
	fieldDataList := results.GetFieldsData()
	gb := results.GetGroupByFieldValue()
	queryCount := int(results.GetNumQueries())

	parseWholeResult := queryCount > 0 && len(results.GetTopks()) >= queryCount
	// element_indices is returned only for element-level searches, one per hit.
	elementIndices := results.GetElementIndices().GetData()
	var elementIndicesErr error
	if len(elementIndices) > 0 {
		hitCount := 0
		for _, topk := range results.GetTopks() {
			hitCount += int(topk)
		}
		if hitCount != len(elementIndices) {
			elementIndicesErr = errors.Newf("search result has %d element indices for %d hits", len(elementIndices), hitCount)
		}
	}
	totalResultCount := 0
	if parseWholeResult {
		for _, topk := range results.GetTopks()[:queryCount] {
			if topk < 0 {
				parseWholeResult = false
				break
			}
			totalResultCount += int(topk)
		}
	}

	// highlight results are returned once per field, with one entry per hit
	// across all queries of the response
	var parsedHighlights []*entity.HighlightResult
	if hls := results.GetHighlightResults(); len(hls) > 0 {
		parsedHighlights = make([]*entity.HighlightResult, 0, len(hls))
		for _, hl := range hls {
			parsedHighlights = append(parsedHighlights, &entity.HighlightResult{
				FieldName: hl.GetFieldName(),
				Datas: lo.Map(hl.GetDatas(), func(data *commonpb.HighlightData, _ int) *entity.HighlightData {
					return &entity.HighlightData{
						Fragments: data.GetFragments(),
						Scores:    data.GetScores(),
					}
				}),
			})
		}
	}

	var fields []column.Column
	var fieldsErr error
	var groupBy column.Column
	var groupByErr error
	if parseWholeResult && (!isAggregationResult || totalResultCount > 0) {
		fields, fieldsErr = c.parseSearchResult(schema, outputFields, fieldDataList, 0, 0, totalResultCount)
		if gb != nil {
			groupBy, groupByErr = column.FieldDataColumn(gb, 0, totalResultCount)
		}
	}

	for i := 0; i < queryCount; i++ {
		func() {
			var rc int
			entry := ResultSet{
				sch: schema,
			}
			defer func() {
				offset += rc
				sr = append(sr, entry)
			}()

			if i >= len(results.Topks) {
				entry.Err = errors.Newf("topk not returned for nq %d", i)
				return
			}
			if i < len(aggBuckets) {
				entry.AggregationBuckets = aggBuckets[i]
			}
			rc = int(results.GetTopks()[i]) // result entry count for current query
			entry.ResultCount = rc
			entry.SessionTs = resp.GetSessionTs()
			if rc == 0 && isAggregationResult {
				return
			}
			if rc > 0 {
				entry.HighlightResults = make([]*entity.HighlightResult, 0, len(parsedHighlights))
				for _, hl := range parsedHighlights {
					end := offset + rc
					if end > len(hl.Datas) {
						end = len(hl.Datas)
					}
					if offset > len(hl.Datas) {
						continue
					}
					entry.HighlightResults = append(entry.HighlightResults, &entity.HighlightResult{
						FieldName: hl.FieldName,
						Datas:     hl.Datas[offset:end],
					})
				}
			}
			entry.Scores = results.GetScores()[offset : offset+rc]
			if len(elementIndices) > 0 {
				if elementIndicesErr != nil {
					entry.Err = elementIndicesErr
					return
				}
				entry.ElementOffsets = elementIndices[offset : offset+rc]
			}

			// set recall if returned
			if i < len(results.Recalls) {
				entry.Recall = results.Recalls[i]
			}

			entry.IDs, entry.Err = column.IDColumns(schema, results.GetIds(), offset, offset+rc)
			if entry.Err != nil {
				return
			}
			// parse group-by values
			if gb != nil {
				if parseWholeResult {
					if groupByErr != nil {
						entry.Err = groupByErr
						return
					}
					entry.GroupByValue = groupBy.Slice(offset, offset+rc)
				} else {
					entry.GroupByValue, entry.Err = column.FieldDataColumn(gb, offset, offset+rc)
				}
				if entry.Err != nil {
					return
				}
			}
			if parseWholeResult {
				if fieldsErr != nil {
					entry.Err = fieldsErr
					return
				}
				entry.Fields = column.SliceColumns(fields, offset, offset+rc)
			} else {
				entry.Fields, entry.Err = c.parseSearchResult(schema, outputFields, fieldDataList, i, offset, offset+rc)
			}
		}()
	}
	return sr, nil
}

func (c *Client) parseSearchResult(sch *entity.Schema, outputFields []string, fieldDataList []*schemapb.FieldData, _, from, to int) ([]column.Column, error) {
	var wildcard bool
	// serveral cases shall be handled here
	// 1. output fields contains "*" wildcard => the schema shall be checked
	// 2. dynamic schema $meta column, with field name not exist in schema
	// 3. explicitly specified json column name
	// 4. partial load field

	// translate "*" into possible field names
	// if partial load enabled, result set could miss some column
	outputFields, wildcard = expandWildcard(sch, outputFields)
	// duplicated field name will be merged into one column
	outputSet := typeutil.NewSet(outputFields...)

	// setup schema valid field name to get possible dynamic field name
	schemaFieldSet := typeutil.NewSet(lo.Map(sch.Fields, func(f *entity.Field, _ int) string {
		return f.Name
	})...)
	schemaFields := make(map[string]*entity.Field, len(sch.Fields))
	var dynamicSchemaField *entity.Field
	for _, field := range sch.Fields {
		schemaFields[field.Name] = field
		if field.IsDynamic {
			dynamicSchemaField = field
		}
	}
	dynamicNames := outputSet.Complement(schemaFieldSet)
	structOutputParents := make(map[string]string)
	structOutputSelections := make(map[string]map[string]struct{})
	for _, field := range sch.Fields {
		if field.DataType != entity.FieldTypeArray || field.ElementType != entity.FieldTypeStruct || field.StructSchema == nil {
			continue
		}
		_, parentRequested := outputSet[field.Name]
		for _, subField := range field.StructSchema.Fields {
			outputName := field.Name + "[" + subField.Name + "]"
			if _, requested := outputSet[outputName]; !requested {
				continue
			}
			delete(dynamicNames, outputName)
			structOutputParents[outputName] = field.Name
			if parentRequested {
				continue
			}
			selection := structOutputSelections[field.Name]
			if selection == nil {
				selection = make(map[string]struct{})
				structOutputSelections[field.Name] = selection
			}
			selection[subField.Name] = struct{}{}
		}
	}

	columns := make([]column.Column, 0, len(outputFields))
	var dynamicColumn *column.ColumnJSONBytes
	for _, fieldData := range fieldDataList {
		col, err := column.FieldDataColumn(fieldData, from, to)
		if err != nil {
			return nil, err
		}
		if field := schemaFields[fieldData.GetFieldName()]; field != nil && field.Nullable && !col.Nullable() {
			col.SetNullable(true)
			if err := col.ValidateNullable(); err != nil {
				return nil, errors.Wrapf(err, "restore nullable state for field %q", fieldData.GetFieldName())
			}
		}
		if field := schemaFields[fieldData.GetFieldName()]; field != nil && field.DataType == entity.FieldTypeArray &&
			field.ElementType == entity.FieldTypeStruct && field.StructSchema != nil {
			if err := column.ApplyStructSchema(col, field.StructSchema); err != nil {
				return nil, errors.Wrapf(err, "restore struct schema for field %q", fieldData.GetFieldName())
			}
		}

		// if output data contains dynamic json, setup dynamicColumn
		if fieldData.GetIsDynamic() {
			var ok bool
			dynamicColumn, ok = col.(*column.ColumnJSONBytes)
			if !ok {
				return nil, errors.New("dynamic field not json")
			}

			// return json column only explicitly specified in output fields and not in wildcard mode
			if _, ok := outputSet[fieldData.GetFieldName()]; !ok && !wildcard {
				continue
			}
		}

		// remove processed field, remove from possible dynamic set
		delete(dynamicNames, fieldData.GetFieldName())

		columns = append(columns, col)
	}
	if len(fieldDataList) == 0 {
		seen := make(map[string]struct{}, len(outputFields))
		for _, fieldName := range outputFields {
			parentName := fieldName
			if name, ok := structOutputParents[fieldName]; ok {
				parentName = name
			}
			if _, ok := seen[parentName]; ok {
				continue
			}
			seen[parentName] = struct{}{}

			field := schemaFields[parentName]
			if field == nil || field.DataType != entity.FieldTypeArray || field.ElementType != entity.FieldTypeStruct {
				continue
			}
			col, err := newEmptyStructArrayColumn(field, structOutputSelections[parentName])
			if err != nil {
				return nil, err
			}
			columns = append(columns, col)
		}
		if sch.EnableDynamicField && (dynamicSchemaField != nil || len(dynamicNames) > 0) {
			dynamicFieldName := ""
			dynamicFieldNullable := false
			dynamicFieldRequested := false
			if dynamicSchemaField != nil {
				dynamicFieldName = dynamicSchemaField.Name
				dynamicFieldNullable = dynamicSchemaField.Nullable
				_, dynamicFieldRequested = outputSet[dynamicFieldName]
			}
			if dynamicFieldRequested || len(dynamicNames) > 0 {
				dynamicColumn = column.NewColumnJSONBytes(dynamicFieldName, nil).WithIsDynamic(true)
				if dynamicFieldNullable {
					dynamicColumn.SetNullable(true)
					if err := dynamicColumn.ValidateNullable(); err != nil {
						return nil, errors.Wrapf(err, "create empty dynamic field %q", dynamicFieldName)
					}
				}
				if dynamicFieldRequested {
					columns = append(columns, dynamicColumn)
				}
			}
		}
	}

	// extra name found and not json output
	if len(dynamicNames) > 0 && dynamicColumn == nil {
		var extraFields []string
		for output := range dynamicNames {
			extraFields = append(extraFields, output)
		}
		return nil, errors.Newf("extra output fields %v found and result does not contain dynamic field", extraFields)
	}
	// add dynamic column for extra fields
	for outputField := range dynamicNames {
		column := column.NewColumnDynamic(dynamicColumn, outputField)
		columns = append(columns, column)
	}

	return columns, nil
}

func newEmptyStructArrayColumn(field *entity.Field, selectedSubFields map[string]struct{}) (column.Column, error) {
	if field.StructSchema == nil {
		return nil, errors.Newf("struct array field %q has no struct schema", field.Name)
	}

	selectedSchema := entity.NewStructSchema()
	for _, subField := range field.StructSchema.Fields {
		if selectedSubFields != nil {
			if _, ok := selectedSubFields[subField.Name]; !ok {
				continue
			}
		}
		selectedSchema.WithField(subField)
	}
	col, err := column.NewColumnStructArrayFromSchema(field.Name, selectedSchema)
	if err != nil {
		return nil, errors.Wrapf(err, "create empty struct array field %q", field.Name)
	}
	col.SetNullable(field.Nullable)
	if err := col.ValidateNullable(); err != nil {
		return nil, errors.Wrapf(err, "create empty struct array field %q", field.Name)
	}
	return col, nil
}

func (c *Client) Query(ctx context.Context, option QueryOption, callOptions ...grpc.CallOption) (ResultSet, error) {
	resultSet, _, err := c.query(ctx, option, nil, callOptions...)
	return resultSet, err
}

// QueryWithExplain executes a query with execution explain enabled.
// Servers without execution explain support return a nil *ExplainResult with a
// nil error; ExplainLevelDetail requires server support for detailed explain.
func (c *Client) QueryWithExplain(ctx context.Context, option QueryOption, explain ExplainOption, callOptions ...grpc.CallOption) (ResultSet, *ExplainResult, error) {
	return c.query(ctx, option, &explain, callOptions...)
}

func (c *Client) query(ctx context.Context, option QueryOption, explain *ExplainOption, callOptions ...grpc.CallOption) (ResultSet, *ExplainResult, error) {
	startTime := time.Now()
	var resultSet ResultSet
	var explainRes *ExplainResult
	req, err := option.Request()
	if err != nil {
		c.recordOperation("Query", "", startTime, err)
		return resultSet, nil, err
	}
	if explain != nil {
		params, err := withExplainParams(req.GetQueryParams(), *explain)
		if err != nil {
			c.recordOperation("Query", req.GetCollectionName(), startTime, err)
			return resultSet, nil, err
		}
		req = proto.Clone(req).(*milvuspb.QueryRequest)
		req.QueryParams = params
	}
	collectionName := req.GetCollectionName()
	defer func() {
		c.recordOperation("Query", collectionName, startTime, err)
	}()
	db := c.getCurrentDB()
	req.DbName = db
	req.GuaranteeTimestamp = c.guaranteeTimestamp(newCollectionCacheKey(db, collectionName), req.GetConsistencyLevel(), req.GetUseDefaultConsistency())

	collection, err := c.getCollectionInDB(ctx, db, collectionName)
	if err != nil {
		return resultSet, nil, err
	}

	err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.Query(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		outputFields := resp.GetOutputFields()
		if len(outputFields) == 0 {
			outputFields = req.GetOutputFields()
		}
		resultSet, err = c.parseQueryResult(collection.Schema, outputFields, resp)
		if err == nil && explain != nil {
			explainRes = explainResultFromPB(resp.GetExplain())
		}
		return err
	})
	return resultSet, explainRes, err
}

// parseQueryResult converts a Query RPC response into a ResultSet, including the matched
// element offsets of element-level queries.
func (c *Client) parseQueryResult(sch *entity.Schema, outputFields []string, resp *milvuspb.QueryResults) (ResultSet, error) {
	columns, err := c.parseSearchResult(sch, outputFields, resp.GetFieldsData(), 0, 0, -1)
	if err != nil {
		return ResultSet{}, err
	}
	resultSet := ResultSet{
		sch:       sch,
		Fields:    columns,
		SessionTs: resp.GetSessionTs(),
	}
	if len(columns) > 0 {
		resultSet.ResultCount = columns[0].Len()
	}
	// element_indices is returned only for element-level queries, one list per row.
	if elementIndices := resp.GetElementIndices(); len(elementIndices) > 0 {
		if len(elementIndices) != resultSet.ResultCount {
			return ResultSet{}, errors.Newf("query result has %d element index lists for %d rows", len(elementIndices), resultSet.ResultCount)
		}
		resultSet.QueryElementOffsets = lo.Map(elementIndices, func(indices *milvuspb.ElementIndices, _ int) []int64 {
			return indices.GetIndices().GetData()
		})
	}
	return resultSet, nil
}

func (c *Client) Get(ctx context.Context, option QueryOption, callOptions ...grpc.CallOption) (ResultSet, error) {
	return c.Query(ctx, option, callOptions...)
}

// GetWithExplain fetches rows by primary key with execution explain enabled.
// Servers without execution explain support return a nil *ExplainResult with a
// nil error; ExplainLevelDetail requires server support for detailed explain.
func (c *Client) GetWithExplain(ctx context.Context, option QueryOption, explain ExplainOption, callOptions ...grpc.CallOption) (ResultSet, *ExplainResult, error) {
	return c.QueryWithExplain(ctx, option, explain, callOptions...)
}

func (c *Client) HybridSearch(ctx context.Context, option HybridSearchOption, callOptions ...grpc.CallOption) ([]ResultSet, error) {
	resultSets, _, err := c.hybridSearch(ctx, option, nil, callOptions...)
	return resultSets, err
}

// HybridSearchWithExplain executes a hybrid search with execution explain enabled.
// Servers without execution explain support return a nil *ExplainResult with a
// nil error; ExplainLevelDetail requires server support for detailed explain.
func (c *Client) HybridSearchWithExplain(ctx context.Context, option HybridSearchOption, explain ExplainOption, callOptions ...grpc.CallOption) ([]ResultSet, *ExplainResult, error) {
	return c.hybridSearch(ctx, option, &explain, callOptions...)
}

func (c *Client) hybridSearch(ctx context.Context, option HybridSearchOption, explain *ExplainOption, callOptions ...grpc.CallOption) ([]ResultSet, *ExplainResult, error) {
	startTime := time.Now()
	req, err := option.HybridRequest()
	if err != nil {
		c.recordOperation("HybridSearch", "", startTime, err)
		return nil, nil, err
	}
	if explain != nil {
		params, err := withExplainParams(req.GetRankParams(), *explain)
		if err != nil {
			c.recordOperation("HybridSearch", req.GetCollectionName(), startTime, err)
			return nil, nil, err
		}
		req = proto.Clone(req).(*milvuspb.HybridSearchRequest)
		req.RankParams = params
	}
	collectionName := req.GetCollectionName()
	defer func() {
		c.recordOperation("HybridSearch", collectionName, startTime, err)
	}()
	db := c.getCurrentDB()
	req.DbName = db
	req.GuaranteeTimestamp = c.guaranteeTimestamp(newCollectionCacheKey(db, collectionName), req.GetConsistencyLevel(), req.GetUseDefaultConsistency())

	collection, err := c.getCollectionInDB(ctx, db, collectionName)
	if err != nil {
		return nil, nil, err
	}

	var resultSets []ResultSet
	var explainRes *ExplainResult

	err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.HybridSearch(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		resultSets, err = c.handleSearchResult(collection.Schema, req.GetOutputFields(), int(resp.GetResults().GetNumQueries()), resp)
		if err == nil && explain != nil {
			explainRes = explainResultFromPB(resp.GetExplain())
		}

		return err
	})
	return resultSets, explainRes, err
}

func (c *Client) RunAnalyzer(ctx context.Context, option RunAnalyzerOption, callOptions ...grpc.CallOption) ([]*entity.AnalyzerResult, error) {
	startTime := time.Now()
	req, err := option.Request()
	if err != nil {
		c.recordOperation("RunAnalyzer", "", startTime, err)
		return nil, err
	}
	defer func() {
		c.recordOperation("RunAnalyzer", "", startTime, err)
	}()

	var result []*entity.AnalyzerResult
	err = c.callService(func(milvusService milvuspb.MilvusServiceClient) error {
		resp, err := milvusService.RunAnalyzer(ctx, req, callOptions...)
		err = merr.CheckRPCCall(resp, err)
		if err != nil {
			return err
		}

		result = lo.Map(resp.Results, func(result *milvuspb.AnalyzerResult, _ int) *entity.AnalyzerResult {
			return &entity.AnalyzerResult{
				Tokens: lo.Map(result.Tokens, func(token *milvuspb.AnalyzerToken, _ int) *entity.Token {
					return &entity.Token{
						Text:           token.GetToken(),
						StartOffset:    token.GetStartOffset(),
						EndOffset:      token.GetEndOffset(),
						Position:       token.GetPosition(),
						PositionLength: token.GetPositionLength(),
						Hash:           token.GetHash(),
					}
				}),
			}
		})
		return err
	})

	return result, err
}

func expandWildcard(schema *entity.Schema, outputFields []string) ([]string, bool) {
	wildcard := false
	for _, outputField := range outputFields {
		if outputField == "*" {
			wildcard = true
		}
	}
	if !wildcard {
		return outputFields, false
	}

	set := make(map[string]struct{})
	result := make([]string, 0, len(schema.Fields))
	for _, field := range schema.Fields {
		result = append(result, field.Name)
		set[field.Name] = struct{}{}
	}

	// add dynamic fields output
	for _, output := range outputFields {
		if output == "*" {
			continue
		}
		_, ok := set[output]
		if !ok {
			result = append(result, output)
		}
	}
	return result, true
}
