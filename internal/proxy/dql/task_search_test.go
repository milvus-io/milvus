// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dql

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestSearchTaskPreExecuteTextRequiresStorageV3(t *testing.T) {
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "false")
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
	})

	const (
		dbName         = "db"
		collectionName = "text_collection"
		collectionID   = int64(100)
	)
	schema := mustNewSchemaInfo(newTextSchemaForStorageV3Test(collectionName))
	cache := newTestCache()
	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)

	task := &SearchTask{
		baseTask:      baseTask{MetaCache: cache},
		ctx:           context.Background(),
		SearchRequest: &internalpb.SearchRequest{},
		request: &milvuspb.SearchRequest{
			DbName:         dbName,
			CollectionName: collectionName, SearchParams: getValidSearchParams(), Nq: 1,
		},
	}
	require.NoError(t, task.OnEnqueue())

	err := compileSearch(context.Background(), t, task)
	assert.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "TEXT field requires StorageV3")
}

func TestSearchTaskPreExecuteUsesTimezoneForTimestamptzFilter(t *testing.T) {
	mockey.PatchConvey("TestSearchTaskPreExecuteUsesTimezoneForTimestamptzFilter", t, func() {
		const (
			dbName         = "db"
			collectionName = "timestamptz_collection"
			collectionID   = int64(100)
		)
		schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: testInt64Field, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID:  101,
					Name:     testFloatVecField,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: strconv.Itoa(testVecDim)},
					},
				},
				{FieldID: 102, Name: "ts", DataType: schemapb.DataType_Timestamptz},
			},
		})

		mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
		mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{
			Schema:           schema,
			UpdateTimestamp:  100,
			ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		}, nil)
		mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
		mockTest(t, isIgnoreGrowing, false, nil)

		searchParams := append([]*commonpb.KeyValuePair{}, getValidSearchParams()...)
		searchParams = append(searchParams, &commonpb.KeyValuePair{
			Key:   common.TimezoneKey,
			Value: "Asia/Shanghai",
		})
		task := &SearchTask{
			baseTask:      baseTask{MetaCache: newTestCache()},
			Condition:     NewTaskCondition(context.Background()),
			SearchRequest: &internalpb.SearchRequest{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_Search}},
			ctx:           context.Background(),
			request: &milvuspb.SearchRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				Nq:             1,
				Dsl:            "ts > ISO '2025-01-01T00:00:00'",
				SearchParams:   searchParams,
			},
			result: &milvuspb.SearchResults{Status: merr.Success()},
		}

		err := compileSearch(context.Background(), t, task)
		assert.NoError(t, err)

		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		rangeExpr := plan.GetVectorAnns().GetPredicates().GetUnaryRangeExpr()
		require.NotNil(t, rangeExpr)
		shanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)
		assert.Equal(t, time.Date(2025, 1, 1, 0, 0, 0, 0, shanghai).UnixMicro(), rangeExpr.GetValue().GetInt64Val())
	})
}

func TestSearchTaskExecuteResults(t *testing.T) {
	ctx := t.Context()

	cache := newTestCache()
	schemaByColl := make(map[string]*schemaInfo)
	mockTestTo(t, (*metacache.MetaCache).GetCollectionID, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (int64, error) {
		if _, ok := schemaByColl[collName]; !ok {
			return 0, merr.WrapErrCollectionNotFound(collName)
		}
		return UniqueID(1000), nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionSchema, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (*schemaInfo, error) {
		si, ok := schemaByColl[collName]
		if !ok {
			return nil, merr.WrapErrCollectionNotFound(collName)
		}
		return si, nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionInfo, func(_ *metacache.MetaCache, _ context.Context, _, collName string, _ int64) (*collectionInfo, error) {
		return &collectionInfo{CollID: 1000, Schema: schemaByColl[collName]}, nil
	})
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": 1}, nil)

	registerColl := func(collName string, schema *schemapb.CollectionSchema) {
		schemaByColl[collName] = mustNewSchemaInfo(schema)
	}

	getSearchTask := func(t *testing.T, collName string) *SearchTask {
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{
				IsTopkReduce: true,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
				SearchParams:   getBaseSearchParams(),
			},
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}
	t.Run("Test empty result", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))
		qt := getSearchTask(t, collName)

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{{}}, nil)
		assert.NoError(t, err)
		assert.Equal(t, qt.result.GetStatus().GetErrorCode(), commonpb.ErrorCode_Success)
		assert.Equal(t, qt.response.ResultSizeInsufficient, true)
		assert.Equal(t, qt.response.IsTopkReduce, false)
	})

	t.Run("canceled before reduce", func(t *testing.T) {
		task := getSearchTask(t, "collection")
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		task.ctx = canceledCtx
		require.ErrorIs(t, compileSearch(canceledCtx, t, task), context.Canceled)
	})

	t.Run("result metadata and timestamp formatting", func(t *testing.T) {
		const name = "test_result_metadata"
		registerColl(name, createColl(t, name, nil))
		task := getSearchTask(t, name)
		require.Nil(t, task.ResultSchema())
		require.Zero(t, task.StorageCost())
		require.Zero(t, task.RelatedDataSize())
		task.request.UseDefaultConsistency = true

		task.request.SearchParams = append(task.request.SearchParams, &commonpb.KeyValuePair{Key: TimefieldsKey, Value: "year"})
		require.NoError(t, runSearchTest(ctx, t, task, []*internalpb.SearchResults{{IsTopkReduce: true, IsRecallEvaluation: true}}, nil))
		require.True(t, task.response.IsTopkReduce)
		require.True(t, task.response.IsRecallEvaluation)
		require.Same(t, schemaByColl[name].CollectionSchema, task.ResultSchema())
	})

	getSearchTaskWithRerank := func(t *testing.T, collName string, funcInput string) *SearchTask {
		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{funcInput},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{
				IsTopkReduce: true,
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
				SearchParams:   getBaseSearchParams(),
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{functionSchema},
				},
			},
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	t.Run("Test empty result with rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getSearchTaskWithRerank(t, collName, testFloatField)

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{{}}, nil)
		assert.NoError(t, err)
		assert.Equal(t, qt.response.ResultSizeInsufficient, true)
		assert.Equal(t, qt.response.IsTopkReduce, false)
	})

	t.Run("Test search rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result_with_rerank" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getSearchTaskWithRerank(t, collName, testFloatField)

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{genTestSearchResultData(1, 10, schemapb.DataType_Float, testFloatField, fieldNameId[testFloatField], false)}, nil)
		assert.NoError(t, err)
		assert.Equal(t, []int64{10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, []int64{9, 8, 7, 6, 5, 4, 3, 2, 1, 0}, qt.result.Results.Ids.GetIntId().Data)
	})

	t.Run("Test search function chain limit rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_function_chain_rerank" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getSearchTask(t, collName)
		qt.request.FunctionChains = []*schemapb.FunctionChain{{Stage: schemapb.FunctionChainStage_FunctionChainStageL2Rerank, Ops: []*schemapb.FunctionChainOp{{Op: "limit", Params: map[string]*schemapb.FunctionParamValue{"limit": {Value: &schemapb.FunctionParamValue_Int64Value{Int64Value: 3}}}}}}}

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{genTestSearchResultData(1, 10, schemapb.DataType_Float, testFloatField, fieldNameId[testFloatField], false)}, nil)
		assert.NoError(t, err)
		assert.Equal(t, []int64{3}, qt.result.Results.Topks)
		assert.Equal(t, int64(3), qt.result.Results.TopK)
		assert.Len(t, qt.result.Results.Scores, 3)
		assert.Len(t, qt.result.Results.Ids.GetIntId().Data, 3)
	})

	getHybridSearchTaskWithRerank := func(t *testing.T, collName string, funcInput string, data [][]string) *SearchTask {
		subReqs := []*milvuspb.SubSearchRequest{}
		for _, item := range data {
			placeholderValue := &commonpb.PlaceholderValue{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_VarChar,
				Values: lo.Map(item, func(str string, _ int) []byte { return []byte(str) }),
			}
			holder := &commonpb.PlaceholderGroup{
				Placeholders: []*commonpb.PlaceholderValue{placeholderValue},
			}
			holderByte, _ := proto.Marshal(holder)
			subReq := &milvuspb.SubSearchRequest{
				PlaceholderGroup: holderByte,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: testFloatVecField},
					{Key: TopKKey, Value: "10"},
				},
				Nq: int64(len(item)),
			}
			subReqs = append(subReqs, subReq)
		}
		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{funcInput},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				SubReqs:        subReqs,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{functionSchema},
				},
				OutputFields: []string{testInt32Field},
			},
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	t.Run("Test hybridsearch all empty result with rerank", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_collection_empty_result_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence"}, {"sentence"}})

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{{}, {}}, nil)
		assert.NoError(t, err)
	})

	t.Run("Test hybridsearch search rerank with empty", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_hybridsearch_rerank_with_empty" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence", "sentence"}, {"sentence", "sentence"}})
		require.NoError(t, compileSearch(ctx, t, qt))
		assert.Equal(t, qt.Nq, int64(2))

		// All data are from the same subsearch

		// rerank inputs
		f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Float, testFloatField, 20)
		f1.FieldId = fieldNameId[testFloatField]
		// search output field
		f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int32, testInt32Field, 20)
		f2.FieldId = fieldNameId[testInt32Field]
		// pk
		f3 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, 20)
		f3.FieldId = fieldNameId[testInt64Field]

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true), genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true)}, []*schemapb.FieldData{f1, f2, f3})
		assert.NoError(t, err)
		assert.Equal(t, []int64{10, 10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, int64(2), qt.result.Results.NumQueries)
		assert.Equal(t, []int64{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, qt.result.Results.Ids.GetIntId().Data)
		assert.Equal(t, testInt32Field, qt.result.Results.FieldsData[0].FieldName)
	})

	t.Run("Test hybridsearch search rerank ", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_hybridsearch_result_with_rerank" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence", "sentence"}, {"sentence", "sentence"}})
		require.NoError(t, compileSearch(ctx, t, qt))
		assert.Equal(t, qt.Nq, int64(2))

		data1 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true)
		data1.SubResults[0].ReqIndex = 0
		data2 := genTestSearchResultData(2, 10, schemapb.DataType_Int64, testInt64Field, fieldNameId[testInt64Field], true)
		data1.SubResults[0].ReqIndex = 2

		// rerank inputs
		f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Float, testFloatField, 20)
		f1.FieldId = fieldNameId[testFloatField]
		// search output field
		f2 := testutils.GenerateScalarFieldData(schemapb.DataType_Int32, testInt32Field, 20)
		f2.FieldId = fieldNameId[testInt32Field]
		// pk
		f3 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, 20)
		f3.FieldId = fieldNameId[testInt64Field]

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{data2}, []*schemapb.FieldData{f1, f2, f3})
		assert.NoError(t, err)
		assert.Equal(t, []int64{10, 10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, int64(2), qt.result.Results.NumQueries)
		assert.Equal(t, []int64{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, qt.result.Results.Ids.GetIntId().Data)
		assert.Equal(t, testInt32Field, qt.result.Results.FieldsData[0].FieldName)
	})

	// rrf/weigted rank
	t.Run("Test rank function", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		collName := "test_rank_function" + funcutil.GenRandomStr()
		schema, fieldNameId := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		qt := getHybridSearchTaskWithRerank(t, collName, testFloatField, [][]string{{"sentence", "sentence"}, {"sentence", "sentence"}})
		qt.request.FunctionScore = nil
		qt.request.SearchParams = []*commonpb.KeyValuePair{{Key: "limit", Value: "10"}}
		qt.request.OutputFields = []string{"*"}

		data1 := genTestSearchResultData(2, 10, schemapb.DataType_Int32, testInt32Field, fieldNameId[testInt32Field], true)
		data1.SubResults[0].ReqIndex = 0
		data2 := genTestSearchResultData(2, 10, schemapb.DataType_Int32, testInt32Field, fieldNameId[testInt32Field], true)
		data1.SubResults[0].ReqIndex = 2

		f1 := testutils.GenerateScalarFieldData(schemapb.DataType_Int32, testInt32Field, 20)
		f1.FieldId = fieldNameId[testInt32Field]
		f2 := testutils.GenerateVectorFieldData(schemapb.DataType_FloatVector, testFloatVecField, 20, testVecDim)
		f2.FieldId = fieldNameId[testFloatVecField]
		f3 := testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, 20)
		f3.FieldId = fieldNameId[testInt64Field]
		f4 := testutils.GenerateScalarFieldData(schemapb.DataType_Float, testFloatField, 20)
		f4.FieldId = fieldNameId[testFloatField]

		err := runSearchTest(ctx, t, qt, []*internalpb.SearchResults{data2}, []*schemapb.FieldData{f1, f2, f3, f4})
		assert.NoError(t, err)
		assert.Equal(t, []int64{10, 10}, qt.result.Results.Topks)
		assert.Equal(t, int64(10), qt.result.Results.TopK)
		assert.Equal(t, int64(2), qt.result.Results.NumQueries)
		assert.Equal(t, []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}, qt.result.Results.Ids.GetIntId().Data)
		for _, field := range qt.result.Results.FieldsData {
			switch field.FieldName {
			case testInt32Field:
				assert.True(t, len(field.GetScalars().GetIntData().Data) != 0)
			case testBoolField:
				assert.True(t, len(field.GetScalars().GetBoolData().Data) != 0)
			case testFloatField:
				assert.True(t, len(field.GetScalars().GetFloatData().Data) != 0)
			case testFloatVecField:
				assert.True(t, len(field.GetVectors().GetFloatVector().Data) != 0)
			case testInt64Field:
				assert.True(t, len(field.GetScalars().GetLongData().Data) != 0)
			}
		}
	})
}

func createCollWithFields(t *testing.T, collName string, rc types.MixCoordClient) (*schemapb.CollectionSchema, map[string]int64) {
	fieldName2Types := map[string]schemapb.DataType{
		testInt64Field:    schemapb.DataType_Int64,
		testFloatField:    schemapb.DataType_Float,
		testFloatVecField: schemapb.DataType_FloatVector,
		testInt32Field:    schemapb.DataType_Int32,
		testBoolField:     schemapb.DataType_Bool,
	}
	schema := constructCollectionSchemaByDataType(collName, fieldName2Types, testInt64Field, true)
	return schema, fieldNameIDMap(schema)
}

func createColl(t *testing.T, name string, rc types.MixCoordClient) *schemapb.CollectionSchema {
	return constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, name)
}

func fieldNameIDMap(schema *schemapb.CollectionSchema) map[string]int64 {
	fieldNameId := make(map[string]int64)
	for _, field := range schema.Fields {
		fieldNameId[field.Name] = field.FieldID
	}
	return fieldNameId
}

func getBaseSearchParams() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{
			Key:   AnnsFieldKey,
			Value: testFloatVecField,
		},
		{
			Key:   TopKKey,
			Value: "10",
		},
		{
			Key:   "analyzer_name",
			Value: "test_analyzer",
		}, // invalid analyzer
	}
}

func getValidSearchParams() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{
			Key:   AnnsFieldKey,
			Value: testFloatVecField,
		},
		{
			Key:   TopKKey,
			Value: "10",
		},
		{
			Key:   common.MetricTypeKey,
			Value: metric.L2,
		},
		{
			Key:   ParamsKey,
			Value: `{"nprobe": 10}`,
		},
		{
			Key:   RoundDecimalKey,
			Value: "-1",
		},
		{
			Key:   IgnoreGrowingKey,
			Value: "false",
		},
	}
}

func resetSearchParamsValue(kvs []*commonpb.KeyValuePair, keyName string, newVal string) {
	for _, kv := range kvs {
		if kv.GetKey() == keyName {
			kv.Value = newVal
		}
	}
}

func getInvalidSearchParams(invalidName string) []*commonpb.KeyValuePair {
	kvs := getValidSearchParams()
	for _, kv := range kvs {
		if kv.GetKey() == invalidName {
			kv.Value = "invalid"
		}
	}
	return kvs
}

func TestSearchTask_PreExecute(t *testing.T) {
	var err error
	ctx := context.TODO()
	cache := newTestCache()
	schemaByColl := make(map[string]*schemaInfo)
	mockTestTo(t, (*metacache.MetaCache).GetCollectionID, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (int64, error) {
		if _, ok := schemaByColl[collName]; !ok {
			return 0, merr.WrapErrCollectionNotFound(collName)
		}
		return UniqueID(1000), nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionSchema, func(_ *metacache.MetaCache, _ context.Context, _, collName string) (*schemaInfo, error) {
		si, ok := schemaByColl[collName]
		if !ok {
			return nil, merr.WrapErrCollectionNotFound(collName)
		}
		return si, nil
	})
	mockTestTo(t, (*metacache.MetaCache).GetCollectionInfo, func(_ *metacache.MetaCache, _ context.Context, _, collName string, _ int64) (*collectionInfo, error) {
		return &collectionInfo{CollID: 1000, Schema: schemaByColl[collName], UpdateTimestamp: 999}, nil
	})
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": 1}, nil)

	registerColl := func(collName string, schema *schemapb.CollectionSchema) {
		schemaByColl[collName] = mustNewSchemaInfo(schema)
	}

	getSearchTask := func(t *testing.T, collName string) *SearchTask {
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
			},
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}

	getSearchTaskWithNq := func(t *testing.T, collName string, nq int64) *SearchTask {
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             nq,
			},
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}

	getSearchTaskWithRerank := func(t *testing.T, collName string, funcInput string) *SearchTask {
		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{funcInput},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}
		task := &SearchTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{},
			request: &milvuspb.SearchRequest{
				CollectionName: collName,
				Nq:             1,
				SubReqs:        []*milvuspb.SubSearchRequest{},
				FunctionScore: &schemapb.FunctionScore{
					Functions: []*schemapb.FunctionSchema{functionSchema},
				},
			},
		}
		require.NoError(t, task.OnEnqueue())
		task.SetTs(tsoutil.ComposeTSByTime(time.Now()))
		return task
	}

	t.Run("reject aggregate projection", func(t *testing.T) {
		const name = "test_aggregate_projection"
		registerColl(name, createColl(t, name, nil))
		task := getSearchTask(t, name)
		task.request.SearchParams = getValidSearchParams()
		task.request.OutputFields = []string{"count(*)"}
		require.ErrorContains(t, compileSearch(ctx, t, task), "aggregates are not supported")
	})

	t.Run("reject excess subrequests", func(t *testing.T) {
		const name = "test_subrequest_limit"
		registerColl(name, createColl(t, name, nil))
		task := getSearchTask(t, name)
		task.request.SubReqs = make([]*milvuspb.SubSearchRequest, defaultMaxSearchRequest+1)
		require.ErrorContains(t, compileSearch(ctx, t, task), "maximum of ann search requests")
	})

	t.Run("collection without vector field", func(t *testing.T) {
		collName := "test_no_vector_field" + funcutil.GenRandomStr()
		registerColl(collName, constructCollectionSchemaByDataType(collName, map[string]schemapb.DataType{
			testInt64Field: schemapb.DataType_Int64,
			testFloatField: schemapb.DataType_Float,
		}, testInt64Field, true))
		task := getSearchTask(t, collName)
		task.request.SearchParams = getValidSearchParams()
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "has no vector field, search is not supported")
	})

	t.Run("bad nq 0", func(t *testing.T) {
		collName := "test_bad_nq0_error" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))
		// Nq must be in range [1, 16384].
		task := getSearchTaskWithNq(t, collName, 0)
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	})

	t.Run("bad nq 16385", func(t *testing.T) {
		collName := "test_bad_nq16385_error" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		// Nq must be in range [1, 16384].
		task := getSearchTaskWithNq(t, collName, 16384+1)
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	})

	t.Run("reject large num of result entries", func(t *testing.T) {
		collName := "test_large_num_of_result_entries" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		task := getSearchTask(t, collName)
		task.Nq = 1000
		task.Topk = 1001
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)

		task.Nq = 100
		task.Topk = 100
		task.GroupSize = 200
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)

		task.IsAdvanced = true
		task.SubReqs = []*internalpb.SubSearchRequest{
			{
				Topk:      100,
				Nq:        100,
				GroupSize: 200,
			},
		}
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	})

	t.Run("collection not exist", func(t *testing.T) {
		collName := "test_collection_not_exist" + funcutil.GenRandomStr()
		task := getSearchTask(t, collName)
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	})

	t.Run("invalid IgnoreGrowing param", func(t *testing.T) {
		collName := "test_invalid_param" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		task := getSearchTask(t, collName)
		task.request.SearchParams = getInvalidSearchParams(IgnoreGrowingKey)
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	})

	t.Run("group by field IDs", func(t *testing.T) {
		collName := "search_group_by_metadata" + funcutil.GenRandomStr()
		schema, fieldIDs := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		for _, tc := range []struct {
			name, key, value string
			want             []int64
		}{
			{"none", "", "", nil},
			{"legacy", GroupByFieldKey, testInt32Field, []int64{fieldIDs[testInt32Field]}},
			{"composite", GroupByFieldsKey, testInt32Field + "," + testBoolField, []int64{fieldIDs[testInt32Field], fieldIDs[testBoolField]}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				task := getSearchTask(t, collName)
				task.request.SearchParams = getValidSearchParams()
				task.request.DslType = commonpb.DslType_BoolExprV1
				if tc.key != "" {
					task.request.SearchParams = append(task.request.SearchParams, &commonpb.KeyValuePair{Key: tc.key, Value: tc.value})
				}
				require.NoError(t, compileSearch(ctx, t, task))
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(task.GetSerializedExprPlan(), plan))
				assert.Equal(t, tc.want, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldIds())
				assert.Equal(t, tc.want, task.GetGroupByFieldIds())
				assert.Equal(t, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldId(), task.GetGroupByFieldId())

				t.Run("hybrid", func(t *testing.T) {
					hybrid := getSearchTask(t, collName)
					hybrid.request.SearchParams = []*commonpb.KeyValuePair{{Key: LimitKey, Value: "10"}}
					if tc.key != "" {
						hybrid.request.SearchParams = append(hybrid.request.SearchParams, &commonpb.KeyValuePair{Key: tc.key, Value: tc.value})
					}
					for range 2 {
						hybrid.request.SubReqs = append(hybrid.request.SubReqs, &milvuspb.SubSearchRequest{
							DslType:      commonpb.DslType_BoolExprV1,
							Nq:           1,
							SearchParams: getValidSearchParams(),
						})
					}
					require.NoError(t, compileSearch(ctx, t, hybrid))
					require.Len(t, hybrid.GetSubReqs(), 2)
					assert.Equal(t, tc.want, hybrid.GetGroupByFieldIds())
					assert.Equal(t, task.GetGroupByFieldId(), hybrid.GetGroupByFieldId())
					for _, sub := range hybrid.GetSubReqs() {
						require.NoError(t, proto.Unmarshal(sub.GetSerializedExprPlan(), plan))
						assert.Equal(t, tc.want, plan.GetVectorAnns().GetQueryInfo().GetGroupByFieldIds())
						assert.Equal(t, hybrid.GetGroupByFieldId(), sub.GetGroupByFieldId())
					}
				})
			})
		}
	})

	t.Run("search with timeout", func(t *testing.T) {
		collName := "search_with_timeout" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		task := getSearchTask(t, collName)
		task.request.SearchParams = getValidSearchParams()
		task.request.DslType = commonpb.DslType_BoolExprV1

		ctxTimeout, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, task.TimeoutTimestamp)

		task.ctx = ctxTimeout
		assert.NoError(t, compileSearch(ctxTimeout, t, task))
		assert.Greater(t, task.TimeoutTimestamp, typeutil.ZeroTimestamp)

		{
			setReadOption(t, &paramtable.Get().ProxyCfg.MustUsePartitionKey, true)
			err = compileSearch(ctx, t, task)
			assert.Error(t, err)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			setReadOption(t, &paramtable.Get().ProxyCfg.MustUsePartitionKey, false)
		}

		// field not exist
		task.ctx = context.TODO()
		task.request.OutputFields = []string{testInt64Field + funcutil.GenRandomStr()}
		assert.Error(t, compileSearch(ctx, t, task))

		// contain vector field
		task.request.OutputFields = []string{testFloatVecField}
		assert.NoError(t, compileSearch(ctx, t, task))
	})

	t.Run("search consistent iterator pre_ts", func(t *testing.T) {
		collName := "search_with_timeout" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		snapshot := tsoutil.ComposeTSByTime(time.Now().Add(-time.Minute))
		st.request.GuaranteeTimestamp = snapshot
		st.request.DslType = commonpb.DslType_BoolExprV1

		ctxTimeout, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)

		st.ctx = ctxTimeout
		assert.NoError(t, compileSearch(ctx, t, st))
		assert.True(t, st.IsIterator)
		assert.Equal(t, snapshot, st.GetMvccTimestamp())
		assert.Equal(t, snapshot, st.GetGuaranteeTimestamp())
	})

	t.Run("search consistent iterator post_ts", func(t *testing.T) {
		collName := "search_with_timeout" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		st.request.DslType = commonpb.DslType_BoolExprV1

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, compileSearch(ctx, t, st))
		assert.True(t, st.IsIterator)
		assert.Equal(t, enqueueTs, st.GetMvccTimestamp())
		st.SetTs(enqueueTs)
		require.NoError(t, runSearchTest(ctx, t, st, []*internalpb.SearchResults{{}}, nil))
		assert.Equal(t, enqueueTs, st.result.GetSessionTs())
	})

	t.Run("search inconsistent collection_id", func(t *testing.T) {
		collName := "search_inconsistent_collection" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   IteratorField,
			Value: "True",
		})
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   CollectionID,
			Value: "8080",
		})
		st.request.DslType = commonpb.DslType_BoolExprV1

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.Error(t, compileSearch(ctx, t, st))
	})

	t.Run("search_with_schema_updated", func(t *testing.T) {
		collName := "collection_updated" + funcutil.GenRandomStr()
		registerColl(collName, createColl(t, collName, nil))

		st := getSearchTask(t, collName)
		st.request.SearchParams = getValidSearchParams()
		st.request.DslType = commonpb.DslType_BoolExprV1
		st.request.UseDefaultConsistency = false
		st.request.ConsistencyLevel = commonpb.ConsistencyLevel_Eventually

		collInfo, err := cache.GetCollectionInfo(ctx, "", collName, 0)
		assert.NoError(t, err)

		assert.NoError(t, compileSearch(ctx, t, st))
		assert.Equal(t, collInfo.UpdateTimestamp, st.GuaranteeTimestamp)
	})
	t.Run("search with rerank", func(t *testing.T) {
		collName := "search_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		st := getSearchTaskWithRerank(t, collName, testFloatField)
		st.request.SearchParams = getValidSearchParams()
		st.request.DslType = commonpb.DslType_BoolExprV1

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, compileSearch(ctx, t, st))
		assert.NotNil(t, st.input.FunctionScore)
		assert.Equal(t, false, st.GetIsAdvanced())

		// Verify EntityTtlPhysicalTime is set (issue #47413)
		assert.NotZero(t, st.GetEntityTtlPhysicalTime(),
			"EntityTtlPhysicalTime should be set from GuaranteeTimestamp")
		expectedPhysicalMs, _ := tsoutil.ParseHybridTs(st.GetGuaranteeTimestamp())
		assert.Equal(t, uint64(expectedPhysicalMs*1000), st.GetEntityTtlPhysicalTime(),
			"EntityTtlPhysicalTime should equal physical time in microseconds")
	})

	t.Run("advance search with rerank", func(t *testing.T) {
		collName := "search_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		st := getSearchTaskWithRerank(t, collName, testFloatField)
		st.request.SearchParams = getValidSearchParams()
		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   LimitKey,
			Value: "10",
		})
		st.request.DslType = commonpb.DslType_BoolExprV1
		st.request.SubReqs = append(st.request.SubReqs, &milvuspb.SubSearchRequest{Nq: 1})
		st.request.SubReqs = append(st.request.SubReqs, &milvuspb.SubSearchRequest{Nq: 1})
		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, compileSearch(ctx, t, st))
		assert.NotNil(t, st.input.FunctionScore)
		assert.Equal(t, true, st.GetIsAdvanced())
	})

	t.Run("search with rerank grouping", func(t *testing.T) {
		collName := "search_with_rerank" + funcutil.GenRandomStr()
		schema, _ := createCollWithFields(t, collName, nil)
		registerColl(collName, schema)
		st := getSearchTaskWithRerank(t, collName, testFloatField)
		st.request.SearchParams = getValidSearchParams()
		st.request.DslType = commonpb.DslType_BoolExprV1

		st.request.SearchParams = append(st.request.SearchParams, &commonpb.KeyValuePair{
			Key:   GroupByFieldKey,
			Value: testInt64Field,
		})

		_, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		require.Equal(t, typeutil.ZeroTimestamp, st.TimeoutTimestamp)
		enqueueTs := tsoutil.ComposeTSByTime(time.Now())
		st.SetTs(enqueueTs)
		assert.NoError(t, compileSearch(ctx, t, st))
	})
}

func TestSearchTask_WithFunctions(t *testing.T) {
	paramtable.Init()
	paramtable.Get().CredentialCfg.Credential.GetFunc = func() map[string]string {
		return map[string]string{
			"mock.apikey": "mock",
		}
	}
	ts := embedding.CreateOpenAIEmbeddingServer()
	defer ts.Close()
	paramtable.Get().FunctionCfg.TextEmbeddingProviders.GetFunc = func() map[string]string {
		return map[string]string{
			"openai.url": ts.URL,
		}
	}
	collectionName := "TestSearchTask_function"
	schema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "TestSearchTask_function",
		AutoID:      true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			{
				FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "200"},
				},
			},
			{
				FieldID: 102, Name: "vector1", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
			{
				FieldID: 103, Name: "vector2", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
			{
				FieldID: 104, Name: "ts", DataType: schemapb.DataType_Int64,
			},
			{
				FieldID: 105, Name: "vector3", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "func1",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{101},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{102},
				OutputFieldNames: []string{"vector1"},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "4"},
				},
			},
			{
				Name:             "func2",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{101},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{103},
				OutputFieldNames: []string{"vector2"},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "4"},
				},
			},
		},
	}

	var err error
	ctx := context.TODO()

	collectionID := UniqueID(1000)
	mockCache := newTestCache()
	info := mustNewSchemaInfo(schema)
	mockTest(t, (*metacache.MetaCache).GetCollectionID, collectionID, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, info, nil)
	mockTest(t, (*metacache.MetaCache).GetPartitions, map[string]int64{"_default": UniqueID(1)}, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: info}, nil)

	getSearchTask := func(t *testing.T, collName string, data []string, withRerank bool) *SearchTask {
		placeholderValue := &commonpb.PlaceholderValue{
			Tag:    "$0",
			Type:   commonpb.PlaceholderType_VarChar,
			Values: lo.Map(data, func(str string, _ int) []byte { return []byte(str) }),
		}
		holder := &commonpb.PlaceholderGroup{
			Placeholders: []*commonpb.PlaceholderValue{placeholderValue},
		}
		holderByte, _ := proto.Marshal(holder)

		functionSchema := &schemapb.FunctionSchema{
			Name:            "test",
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{"ts"},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"},
				{Key: "origin", Value: "4"},
				{Key: "scale", Value: "4"},
				{Key: "offset", Value: "4"},
				{Key: "decay", Value: "0.5"},
				{Key: "function", Value: "gauss"},
			},
		}

		task := &SearchTask{
			baseTask: baseTask{MetaCache: mockCache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collectionName,
				Nq:             int64(len(data)),
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "vector1"},
					{Key: TopKKey, Value: "10"},
				},
				SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
					PlaceholderGroup: holderByte,
				},
			},
		}
		if withRerank {
			task.request.FunctionScore = &schemapb.FunctionScore{
				Functions: []*schemapb.FunctionSchema{functionSchema},
			}
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	{
		task := getSearchTask(t, collectionName, []string{"sentence"}, false)
		err = compileSearch(ctx, t, task)
		assert.NoError(t, err)
		pb := &commonpb.PlaceholderGroup{}
		proto.Unmarshal(task.PlaceholderGroup, pb)
		assert.Equal(t, len(pb.Placeholders), 1)
		assert.Equal(t, len(pb.Placeholders[0].Values), 1)
		assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
	}

	{
		task := getSearchTask(t, collectionName, []string{"sentence 1", "sentence 2"}, false)
		err = compileSearch(ctx, t, task)
		assert.NoError(t, err)
		pb := &commonpb.PlaceholderGroup{}
		proto.Unmarshal(task.PlaceholderGroup, pb)
		assert.Equal(t, len(pb.Placeholders), 1)
		assert.Equal(t, len(pb.Placeholders[0].Values), 2)
		assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
	}

	// process failed
	{
		task := getSearchTask(t, collectionName, []string{"sentence"}, false)
		task.request.Nq = 10000
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	}

	getHybridSearchTask := func(t *testing.T, collName string, data [][]string) *SearchTask {
		subReqs := []*milvuspb.SubSearchRequest{}
		for _, item := range data {
			placeholderValue := &commonpb.PlaceholderValue{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_VarChar,
				Values: lo.Map(item, func(str string, _ int) []byte { return []byte(str) }),
			}
			holder := &commonpb.PlaceholderGroup{
				Placeholders: []*commonpb.PlaceholderValue{placeholderValue},
			}
			holderByte, _ := proto.Marshal(holder)
			subReq := &milvuspb.SubSearchRequest{
				PlaceholderGroup: holderByte,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: AnnsFieldKey, Value: "vector1"},
					{Key: TopKKey, Value: "10"},
				},
				Nq: int64(len(item)),
			}
			subReqs = append(subReqs, subReq)
		}
		task := &SearchTask{
			baseTask: baseTask{MetaCache: mockCache},
			ctx:      ctx,

			SearchRequest: &internalpb.SearchRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_Search,
					Timestamp: uint64(time.Now().UnixNano()),
				},
			},
			request: &milvuspb.SearchRequest{
				CollectionName: collectionName,
				SubReqs:        subReqs,
				SearchParams: []*commonpb.KeyValuePair{
					{Key: LimitKey, Value: "10"},
				},
			},
		}
		require.NoError(t, task.OnEnqueue())
		return task
	}

	{
		task := getHybridSearchTask(t, collectionName, [][]string{
			{"sentence1"},
			{"sentence2"},
		})
		err = compileSearch(ctx, t, task)
		assert.NoError(t, err)
		assert.Equal(t, len(task.SubReqs), 2)
		for _, sub := range task.SubReqs {
			pb := &commonpb.PlaceholderGroup{}
			proto.Unmarshal(sub.PlaceholderGroup, pb)
			assert.Equal(t, len(pb.Placeholders), 1)
			assert.Equal(t, len(pb.Placeholders[0].Values), 1)
			assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
		}
	}

	{
		task := getHybridSearchTask(t, collectionName, [][]string{
			{"sentence1", "sentence1"},
			{"sentence2", "sentence2"},
			{"sentence3", "sentence3"},
		})
		err = compileSearch(ctx, t, task)
		assert.NoError(t, err)
		assert.Equal(t, len(task.SubReqs), 3)
		for _, sub := range task.SubReqs {
			pb := &commonpb.PlaceholderGroup{}
			proto.Unmarshal(sub.PlaceholderGroup, pb)
			assert.Equal(t, len(pb.Placeholders), 1)
			assert.Equal(t, len(pb.Placeholders[0].Values), 2)
			assert.Equal(t, pb.Placeholders[0].Type, commonpb.PlaceholderType_FloatVector)
		}
	}
	// process failed
	{
		task := getHybridSearchTask(t, collectionName, [][]string{
			{"sentence1", "sentence1"},
			{"sentence2", "sentence2"},
			{"sentence3", "sentence3"},
		})
		task.request.SubReqs[0].Nq = 10000
		err = compileSearch(ctx, t, task)
		assert.Error(t, err)
	}

	t.Run("hybrid revalidates only function outputs", func(t *testing.T) {
		task := getHybridSearchTask(t, collectionName, [][]string{{"sentence1"}})
		task.request.SubReqs = append(task.request.SubReqs, &milvuspb.SubSearchRequest{
			PlaceholderGroup: mustMarshalPlaceholderGroup(t, commonpb.PlaceholderType_FloatVector, [][]byte{make([]byte, 4*4)}),
			SearchParams: []*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vector3"},
				{Key: TopKKey, Value: "10"},
			},
			Nq: 1,
		})
		var validated []int64
		mockValidate := mockey.Mock(frame.ValidateFunctionOutputDimensions).
			To(func(_ *schemapb.CollectionSchema, _ []byte, fieldID int64) error {
				validated = append(validated, fieldID)
				return nil
			}).
			Build()
		defer mockValidate.UnPatch()

		require.NoError(t, compileSearch(ctx, t, task))
		assert.Equal(t, []int64{102}, validated)
	})

	invalidFunctionOutput := mustMarshalPlaceholderGroup(
		t,
		commonpb.PlaceholderType_FloatVector,
		[][]byte{make([]byte, 3*4)},
	)
	mockProcessSearch := mockey.Mock((*embedding.FunctionExecutor).ProcessSearch).
		To(func(_ *embedding.FunctionExecutor, _ context.Context, req *internalpb.SearchRequest) error {
			if req.GetIsAdvanced() {
				req.SubReqs[0].PlaceholderGroup = invalidFunctionOutput
			} else {
				req.PlaceholderGroup = invalidFunctionOutput
			}
			return nil
		}).
		Build()
	defer mockProcessSearch.UnPatch()

	t.Run("invalid function output dimension", func(t *testing.T) {
		task := getSearchTask(t, collectionName, []string{"sentence"}, false)

		err := compileSearch(ctx, t, task)

		assert.ErrorIs(t, err, merr.ErrFunctionFailed)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Contains(t, err.Error(), "vector dimension mismatch")
	})

	t.Run("invalid hybrid function output dimension", func(t *testing.T) {
		task := getHybridSearchTask(t, collectionName, [][]string{{"sentence1"}, {"sentence2"}})

		err := compileSearch(ctx, t, task)

		assert.ErrorIs(t, err, merr.ErrFunctionFailed)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Contains(t, err.Error(), "vector dimension mismatch")
	})
}

func mustMarshalPlaceholderGroup(t *testing.T, placeholderType commonpb.PlaceholderType, values [][]byte) []byte {
	t.Helper()
	bytes, err := proto.Marshal(&commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{
			{
				Tag:    "$0",
				Type:   placeholderType,
				Values: values,
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal placeholder group: %v", err)
	}
	return bytes
}

func getMixCoord() *mocks.MixCoord {
	mixc := &mocks.MixCoord{}
	mixc.EXPECT().Start().Return(nil)
	mixc.EXPECT().Stop().Return(nil)
	return mixc
}

func getQueryNode() *mocks.MockQueryNode {
	qn := &mocks.MockQueryNode{}

	return qn
}

func TestSearchTaskV2_Execute(t *testing.T) {
	ctx := context.TODO()
	collectionName := t.Name() + funcutil.GenRandomStr()

	cache := newTestCache()
	schema := mustNewSchemaInfo(constructCollectionSchema(testInt64Field, testFloatVecField, testVecDim, collectionName))
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionID, UniqueID(1000), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{CollID: 1000, Schema: schema}, nil)

	task := &SearchTask{
		baseTask: baseTask{MetaCache: cache},
		ctx:      ctx,
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_Search,
				Timestamp: uint64(time.Now().UnixNano()),
			},
		},
		request: &milvuspb.SearchRequest{
			CollectionName: collectionName,
		},
		result: &milvuspb.SearchResults{
			Status: &commonpb.Status{},
		},
	}
	require.NoError(t, task.OnEnqueue())
}

func TestSearchTask_Ts(t *testing.T) {
	task := &SearchTask{
		SearchRequest: &internalpb.SearchRequest{},
	}
	require.NoError(t, task.OnEnqueue())

	ts := Timestamp(time.Now().Nanosecond())
	task.SetTs(ts)
	assert.Equal(t, ts, task.BeginTs())
	assert.Equal(t, ts, task.EndTs())
}

type GetPartitionIDsSuite struct {
	suite.Suite

	mockMetaCache *metacache.MetaCache
	patches       []*mockey.Mocker
}

func (s *GetPartitionIDsSuite) SetupTest() {
	s.mockMetaCache = newTestCache()
	s.patches = nil
}

func (s *GetPartitionIDsSuite) TearDownTest() {
	paramtable.Get().Reset(paramtable.Get().ProxyCfg.PartitionNameRegexp.Key)
	for _, p := range s.patches {
		p.UnPatch()
	}
}

// mockGetPartitions registers a GetPartitions patch for this suite test. Each
// call replaces the previous GetPartitions patch, so sequential calls with
// different returns do not trip mockey's re-mock guard.
func (s *GetPartitionIDsSuite) mockGetPartitions(partitions map[string]int64, err error) {
	for _, p := range s.patches {
		p.UnPatch()
	}
	s.patches = nil
	s.patches = append(s.patches, mockTest(s.T(), (*metacache.MetaCache).GetPartitions, partitions, err))
}

func (s *GetPartitionIDsSuite) TestPlainPartitionNames() {
	paramtable.Get().Save(paramtable.Get().ProxyCfg.PartitionNameRegexp.Key, "false")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.mockGetPartitions(map[string]int64{"partition_1": 100, "partition_2": 200}, nil)

	result, err := GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})

	s.NoError(err)
	s.ElementsMatch([]int64{100, 200}, result)

	s.mockGetPartitions(map[string]int64{"partition_1": 100}, nil)

	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)

	s.mockGetPartitions(nil, merr.ErrServiceUnavailable)
	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)
}

func (s *GetPartitionIDsSuite) TestRegexpPartitionNames() {
	paramtable.Get().Save(paramtable.Get().ProxyCfg.PartitionNameRegexp.Key, "true")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.mockGetPartitions(map[string]int64{"partition_1": 100, "partition_2": 200}, nil)

	result, err := GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})

	s.NoError(err)
	s.ElementsMatch([]int64{100, 200}, result)

	s.mockGetPartitions(map[string]int64{"partition_1": 100, "partition_2": 200}, nil)

	result, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_.*"})

	s.NoError(err)
	s.ElementsMatch([]int64{100, 200}, result)

	s.mockGetPartitions(map[string]int64{"partition_1": 100}, nil)

	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)

	s.mockGetPartitions(nil, merr.ErrServiceUnavailable)
	_, err = GetPartitionIDs(ctx, s.mockMetaCache, "default_db", "test_collection", []string{"partition_1", "partition_2"})
	s.Error(err)
}

func TestGetPartitionIDs(t *testing.T) {
	suite.Run(t, new(GetPartitionIDsSuite))
}

func TestReadTasksAlwaysUseLocalQueueIDs(t *testing.T) {
	require.True(t, (&QueryTask{}).CanSkipAllocTimestamp())
	require.True(t, (&SearchTask{}).CanSkipAllocTimestamp())
}

func compiledSearchInfo(t *testing.T, task *SearchTask) *planpb.QueryInfo {
	t.Helper()
	raw := task.SerializedExprPlan
	if len(task.SubReqs) > 0 {
		raw = task.SubReqs[0].SerializedExprPlan
	}
	plan := &planpb.PlanNode{}
	require.NoError(t, proto.Unmarshal(raw, plan))
	info := plan.GetVectorAnns().GetQueryInfo()
	require.NotNil(t, info)
	return info
}

type MaterializedViewTestSuite struct {
	suite.Suite
	mockMetaCache *metacache.MetaCache
	patches       []*mockey.Mocker

	ctx             context.Context
	cancelFunc      context.CancelFunc
	dbName          string
	colName         string
	colID           UniqueID
	collectionInfo  *collectionInfo
	fieldName2Types map[string]schemapb.DataType
}

func (s *MaterializedViewTestSuite) SetupSuite() {
	s.ctx, s.cancelFunc = context.WithCancel(context.Background())
	s.dbName = "TestMvDbName"
	s.colName = "TestMvColName"
	s.colID = UniqueID(123)
	s.fieldName2Types = map[string]schemapb.DataType{
		testInt64Field:    schemapb.DataType_Int64,
		testVarCharField:  schemapb.DataType_VarChar,
		testFloatVecField: schemapb.DataType_FloatVector,
	}
}

func (s *MaterializedViewTestSuite) TearDownSuite() {
	s.cancelFunc()
}

func (s *MaterializedViewTestSuite) SetupTest() {
	s.mockMetaCache = newTestCache()
	s.patches = nil
	s.collectionInfo = &collectionInfo{
		CollID:                s.colID,
		PartitionKeyIsolation: true,
	}
	s.patches = append(s.patches,
		mockTest(s.T(), (*metacache.MetaCache).GetCollectionID, s.colID, nil),
		mockTest(s.T(), (*metacache.MetaCache).GetCollectionInfo, s.collectionInfo, nil),
	)
}

func (s *MaterializedViewTestSuite) TearDownTest() {
	for _, p := range s.patches {
		p.UnPatch()
	}
}

// mockCache registers a cache-method patch for this suite test.
func (s *MaterializedViewTestSuite) mockCache(m *mockey.Mocker) {
	s.patches = append(s.patches, m)
}

func (s *MaterializedViewTestSuite) getSearchTask() *SearchTask {
	task := &SearchTask{
		baseTask: baseTask{MetaCache: s.mockMetaCache},
		ctx:      s.ctx,

		SearchRequest: &internalpb.SearchRequest{},
		request: &milvuspb.SearchRequest{
			DbName:         s.dbName,
			CollectionName: s.colName,
			Nq:             1,
			SearchParams:   getBaseSearchParams(),
		},
	}
	s.NoError(task.OnEnqueue())
	return task
}

func (s *MaterializedViewTestSuite) getHybridSearchTask(dsl string) *SearchTask {
	placeholderGroup, err := proto.Marshal(constructPlaceholderGroup(1, testVecDim))
	s.NoError(err)

	subReqs := make([]*milvuspb.SubSearchRequest, 0, 2)
	for i := 0; i < 2; i++ {
		subReqs = append(subReqs, &milvuspb.SubSearchRequest{
			Dsl:              dsl,
			DslType:          commonpb.DslType_BoolExprV1,
			PlaceholderGroup: placeholderGroup,
			Nq:               1,
			SearchParams:     getValidSearchParams(),
		})
	}

	task := &SearchTask{
		baseTask: baseTask{MetaCache: s.mockMetaCache},
		ctx:      s.ctx,

		SearchRequest: &internalpb.SearchRequest{},
		request: &milvuspb.SearchRequest{
			DbName:         s.dbName,
			CollectionName: s.colName,
			Nq:             1,
			SearchParams: []*commonpb.KeyValuePair{
				{Key: LimitKey, Value: "5"},
			},
			SubReqs: subReqs,
		},
	}
	s.NoError(task.OnEnqueue())
	return task
}

func (s *MaterializedViewTestSuite) TestMvNotEnabledWithNoPartitionKey() {
	task := s.getSearchTask()
	setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, false)

	schema := constructCollectionSchemaByDataType(s.colName, s.fieldName2Types, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	err := compileSearch(s.ctx, s.T(), task)
	s.NoError(err)
	s.Equal(false, compiledSearchInfo(s.T(), task).MaterializedViewInvolved)
	s.Equal("", compiledSearchInfo(s.T(), task).Hints)
}

func (s *MaterializedViewTestSuite) TestMvNotEnabledWithPartitionKey() {
	task := s.getSearchTask()
	setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, false)
	task.request.Dsl = testInt64Field + " == 1"
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	err := compileSearch(s.ctx, s.T(), task)
	s.NoError(err)
	s.Equal(false, compiledSearchInfo(s.T(), task).MaterializedViewInvolved)
	s.Equal("", compiledSearchInfo(s.T(), task).Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledNoPartitionKey() {
	task := s.getSearchTask()
	setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, true)
	schema := constructCollectionSchemaByDataType(s.colName, s.fieldName2Types, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	err := compileSearch(s.ctx, s.T(), task)
	s.NoError(err)
	s.Equal(false, compiledSearchInfo(s.T(), task).MaterializedViewInvolved)
	s.Equal("", compiledSearchInfo(s.T(), task).Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnInt64() {
	task := s.getSearchTask()
	setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, true)
	task.request.Dsl = testInt64Field + " == 1"
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testInt64Field, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	err := compileSearch(s.ctx, s.T(), task)
	s.NoError(err)
	s.Equal(true, compiledSearchInfo(s.T(), task).MaterializedViewInvolved)
	s.Equal("disable", compiledSearchInfo(s.T(), task).Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarChar() {
	task := s.getSearchTask()
	setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, true)
	task.request.Dsl = testVarCharField + " == \"a\""
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	err := compileSearch(s.ctx, s.T(), task)
	s.NoError(err)
	s.Equal(true, compiledSearchInfo(s.T(), task).MaterializedViewInvolved)
	s.Equal("disable", compiledSearchInfo(s.T(), task).Hints)
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarCharWithIsolation() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	isAdanceds := []bool{true, false}
	for _, isAdvanced := range isAdanceds {
		task := s.getSearchTask()
		setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, true)
		task.request.Dsl = testVarCharField + " == \"a\""
		task.IsAdvanced = isAdvanced
		err := compileSearch(s.ctx, s.T(), task)
		s.NoError(err)
		s.Equal(true, compiledSearchInfo(s.T(), task).MaterializedViewInvolved)
		s.Equal("disable", compiledSearchInfo(s.T(), task).Hints)
	}
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarCharWithIsolationInvalid() {
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	isAdanceds := []bool{true, false}
	for _, isAdvanced := range isAdanceds {
		task := s.getSearchTask()
		setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, true)
		task.IsAdvanced = isAdvanced
		task.request.Dsl = testVarCharField + " in [\"a\", \"b\", \"c\"]"
		s.ErrorContains(compileSearch(s.ctx, s.T(), task), "partition key isolation does not support IN")
	}
}

func (s *MaterializedViewTestSuite) TestHybridSearchPartitionKeyIsolationWithoutMaterializedView() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))

	testCases := []struct {
		name     string
		dsl      string
		errorMsg string
	}{
		{
			name:     "missing partition key filter",
			dsl:      "",
			errorMsg: "partition key not found in expr or the expr is invalid when validating partition key isolation",
		},
		{
			name:     "multiple partition key values",
			dsl:      testVarCharField + " in [\"a\", \"b\"]",
			errorMsg: "partition key isolation does not support IN",
		},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			task := s.getHybridSearchTask(tc.dsl)
			setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, false)

			s.ErrorContains(compileSearch(s.ctx, s.T(), task), tc.errorMsg)
		})
	}
}

func (s *MaterializedViewTestSuite) TestMvEnabledPartitionKeyOnVarCharWithIsolationInvalidOr() {
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1", "partition_2"}, nil))
	s.mockCache(mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 1, "partition_2": 2}, nil))
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schemaInfo := mustNewSchemaInfo(schema)
	s.collectionInfo.Schema = schemaInfo

	isAdanceds := []bool{true, false}
	for _, isAdvanced := range isAdanceds {
		task := s.getSearchTask()
		setReadOption(s.T(), &paramtable.Get().CommonCfg.EnableMaterializedView, true)
		task.IsAdvanced = isAdvanced
		task.request.Dsl = testVarCharField + " == \"a\" || " + testVarCharField + "  == \"b\" || " + testVarCharField + " == \"c\""
		s.ErrorContains(compileSearch(s.ctx, s.T(), task), "partition key isolation does not support IN")
	}
}

func TestMaterializedView(t *testing.T) {
	suite.Run(t, new(MaterializedViewTestSuite))
}

func genTestSearchResultData(nq int64, topk int64, dType schemapb.DataType, fieldName string, fieldId int64, IsAdvanced bool) *internalpb.SearchResults {
	result := &internalpb.SearchResults{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_SearchResult,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  0,
		},
		Status: &commonpb.Status{
			ErrorCode: commonpb.ErrorCode_Success,
			Reason:    "",
		},
		MetricType:               "COSINE",
		NumQueries:               nq,
		TopK:                     topk,
		SealedSegmentIDsSearched: nil,
		ChannelIDsSearched:       nil,
		GlobalSealedSegmentIDs:   nil,
		SlicedBlob:               nil,
		SlicedNumCount:           1,
		SlicedOffset:             0,
		IsAdvanced:               IsAdvanced,
	}

	tops := make([]int64, nq)
	for i := 0; i < int(nq); i++ {
		tops[i] = topk
	}

	resultData := &schemapb.SearchResultData{
		NumQueries: nq,
		TopK:       topk,
		Scores:     testutils.GenerateFloat32Array(int(nq * topk)),
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{
					Data: testutils.GenerateInt64Array(int(nq * topk)),
				},
			},
		},
		Topks: tops,
		FieldsData: []*schemapb.FieldData{
			testutils.GenerateScalarFieldData(dType, fieldName, int(nq*topk)),
			testutils.GenerateScalarFieldData(schemapb.DataType_Int64, testInt64Field, int(nq*topk)),
		},
		AllSearchCount: nq * topk,
	}
	resultData.FieldsData[0].FieldId = fieldId
	sliceBlob, _ := proto.Marshal(resultData)
	if !IsAdvanced {
		result.SlicedBlob = sliceBlob
	} else {
		result.SubResults = []*internalpb.SubSearchResults{
			{
				SlicedBlob:     sliceBlob,
				SlicedNumCount: 1,
				SlicedOffset:   0,
				MetricType:     "COSINE",
			},
		}
	}
	return result
}
