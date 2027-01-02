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

package ddl

import (
	"context"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMain(m *testing.M) {
	paramtable.Init()
	gin.SetMode(gin.TestMode)
	streaming.SetupNoopWALForTest()
	code := m.Run()
	os.Exit(code)
}

func sortKeyValuePairs(pairs []*commonpb.KeyValuePair) {
	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].Key > pairs[j].Key
	})
}

func TestIndexSchemaVisibility(t *testing.T) {
	const (
		dbName         = "db"
		collectionName = "docs"
		collectionID   = int64(200)
	)
	ctx := context.Background()
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}
	vec := &schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector}
	tag := &schemapb.FieldSchema{FieldID: 102, Name: "tag", DataType: schemapb.DataType_Int64}
	bm25 := &schemapb.FieldSchema{FieldID: 155, Name: "bm25", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true}
	before := &schemapb.CollectionSchema{
		Name: collectionName, Version: 97, Fields: []*schemapb.FieldSchema{pk, vec, tag},
	}
	after := &schemapb.CollectionSchema{
		Name: collectionName, Version: 98, Fields: []*schemapb.FieldSchema{pk, vec, tag, bm25},
	}
	tagIndex := &indexpb.IndexInfo{CollectionID: collectionID, FieldID: tag.FieldID, IndexID: 1, IndexName: "idx_tag"}
	bm25Index := &indexpb.IndexInfo{CollectionID: collectionID, FieldID: bm25.FieldID, IndexID: 2, IndexName: "idx_bm25"}
	vecIndex := &indexpb.IndexInfo{CollectionID: collectionID, FieldID: vec.FieldID, IndexID: 3, IndexName: "idx_vec", IndexedRows: 12}
	all := []*indexpb.IndexInfo{tagIndex, bm25Index, vecIndex}
	onlyBM25 := []*indexpb.IndexInfo{bm25Index}
	byField := map[string]*indexpb.IndexInfo{"tag": tagIndex, "bm25": bm25Index, "vec": vecIndex}

	metacache.MockPublishedSchemaForTest(t)
	schemaCoord := mocks.NewMockMixCoordClient(t)
	cache, err := metacache.NewMetaCache(schemaCoord)
	require.NoError(t, err)
	defer cache.Close()
	cacheSchema := func(schema *schemapb.CollectionSchema) {
		t.Helper()
		schemaCoord.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status: merr.Success(), DbName: dbName, CollectionID: collectionID, Schema: schema,
		}, nil).Once()
		id, err := cache.GetCollectionID(ctx, dbName, collectionName)
		require.NoError(t, err)
		require.Equal(t, collectionID, id)
	}

	type testCase struct {
		name       string
		fieldName  string
		indexName  string
		infos      []*indexpb.IndexInfo
		wantFields []string
		wantErr    error
	}
	run := func(tc testCase) {
		check := func(t *testing.T, err error, status *commonpb.Status, descriptions []*milvuspb.IndexDescription) {
			t.Helper()
			assert.ErrorIs(t, err, tc.wantErr)
			assert.ErrorIs(t, merr.Error(status), tc.wantErr)
			require.Len(t, descriptions, len(tc.wantFields))
			for i, name := range tc.wantFields {
				want := byField[name]
				assert.Equal(t, name, descriptions[i].GetFieldName())
				assert.Equal(t, want.GetIndexName(), descriptions[i].GetIndexName())
				assert.Equal(t, want.GetIndexID(), descriptions[i].GetIndexID())
				assert.Equal(t, want.GetIndexedRows(), descriptions[i].GetIndexedRows())
			}
		}

		t.Run("DescribeIndex/"+tc.name, func(t *testing.T) {
			mixCoord := mocks.NewMockMixCoordClient(t)
			node := &mockTaskNode{metaCache: cache, mixCoord: mixCoord}
			// Unknown fields are rejected before contacting DataCoord.
			if !errors.Is(tc.wantErr, merr.ErrParameterInvalid) {
				mixCoord.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{
					CollectionID: collectionID, IndexName: tc.indexName,
				}).Return(&indexpb.DescribeIndexResponse{Status: merr.Success(), IndexInfos: tc.infos}, nil).Once()
			}
			describe := NewDescribeIndexTask(ctx, node, &milvuspb.DescribeIndexRequest{
				DbName: dbName, CollectionName: collectionName, IndexName: tc.indexName, FieldName: tc.fieldName,
			})
			require.NoError(t, describe.PreExecute(ctx))
			err := describe.Execute(ctx)
			check(t, err, describe.Result().GetStatus(), describe.Result().GetIndexDescriptions())
		})

		if tc.fieldName != "" {
			return // GetIndexStatistics does not accept a field filter.
		}
		t.Run("GetIndexStatistics/"+tc.name, func(t *testing.T) {
			mixCoord := mocks.NewMockMixCoordClient(t)
			node := &mockTaskNode{metaCache: cache, mixCoord: mixCoord}
			mixCoord.EXPECT().GetIndexStatistics(mock.Anything, &indexpb.GetIndexStatisticsRequest{
				CollectionID: collectionID, IndexName: tc.indexName,
			}).Return(&indexpb.GetIndexStatisticsResponse{Status: merr.Success(), IndexInfos: tc.infos}, nil).Once()
			stats := NewGetIndexStatisticsTask(ctx, node, &milvuspb.GetIndexStatisticsRequest{
				DbName: dbName, CollectionName: collectionName, IndexName: tc.indexName,
			})
			require.NoError(t, stats.PreExecute(ctx))
			err := stats.Execute(ctx)
			check(t, err, stats.Result().GetStatus(), stats.Result().GetIndexDescriptions())
		})
	}

	cacheSchema(before)
	run(testCase{name: "list before publication", infos: all, wantFields: []string{"tag", "vec"}})
	run(testCase{name: "named before publication", indexName: bm25Index.IndexName, infos: onlyBM25, wantErr: merr.ErrIndexNotFound})
	run(testCase{name: "no visible indexes", infos: onlyBM25, wantErr: merr.ErrIndexNotFound})
	run(testCase{name: "visible field", fieldName: "vec", infos: all, wantFields: []string{"vec"}})
	run(testCase{name: "other visible fields", fieldName: "pk", infos: all})
	run(testCase{name: "empty successful response", fieldName: "vec", infos: []*indexpb.IndexInfo{}})
	run(testCase{name: "field filter with no visible indexes", fieldName: "vec", infos: onlyBM25, wantErr: merr.ErrIndexNotFound})
	run(testCase{name: "hidden index on another field", fieldName: "vec", indexName: bm25Index.IndexName, infos: onlyBM25, wantErr: merr.ErrIndexNotFound})
	run(testCase{name: "unpublished field", fieldName: "bm25", wantErr: merr.ErrParameterInvalid})
	run(testCase{name: "named unpublished field", fieldName: "bm25", indexName: bm25Index.IndexName, wantErr: merr.ErrParameterInvalid})

	cache.InvalidateCollectionMeta(ctx, dbName, collectionName, collectionID, false)
	cacheSchema(after)
	run(testCase{name: "list after publication", infos: all, wantFields: []string{"tag", "bm25", "vec"}})
	run(testCase{name: "named after publication", indexName: bm25Index.IndexName, infos: onlyBM25, wantFields: []string{"bm25"}})
	run(testCase{name: "published field", fieldName: "bm25", infos: all, wantFields: []string{"bm25"}})
}

func TestIndexReadsAcrossAliasReassignment(t *testing.T) {
	const (
		db         = "db"
		alias      = "live"
		docsID     = int64(200)
		articlesID = int64(201)
	)
	ctx := context.Background()
	metacache.MockPublishedSchemaForTest(t)
	coord := mocks.NewMockMixCoordClient(t)
	cache, err := metacache.NewMetaCache(coord)
	require.NoError(t, err)
	defer cache.Close()

	// Both targets use field ID 101 with different names. Only docs has field 155.
	docs := &schemapb.CollectionSchema{Name: "docs", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		{FieldID: 155, Name: "bm25", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
	}}
	articles := &schemapb.CollectionSchema{Name: "articles", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "other_vec", DataType: schemapb.DataType_FloatVector},
	}}
	byAlias := mock.MatchedBy(func(req *milvuspb.DescribeCollectionRequest) bool {
		return req.GetDbName() == db && req.GetCollectionName() == alias && req.GetCollectionID() == 0
	})
	coord.EXPECT().DescribeCollection(mock.Anything, byAlias).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), DbName: db, CollectionID: docsID, Schema: docs, Aliases: []string{alias},
	}, nil).Once()
	node := &mockTaskNode{metaCache: cache, mixCoord: coord}
	describe := NewDescribeIndexTask(ctx, node, &milvuspb.DescribeIndexRequest{DbName: db, CollectionName: alias})
	stats := NewGetIndexStatisticsTask(ctx, node, &milvuspb.GetIndexStatisticsRequest{DbName: db, CollectionName: alias})
	require.NoError(t, describe.PreExecute(ctx))
	require.NoError(t, stats.PreExecute(ctx))
	require.Equal(t, docsID, describe.collectionID)
	require.Equal(t, docsID, stats.collectionID)

	// AlterAlias invalidates both targets before the in-flight tasks execute.
	cache.InvalidateCollectionMeta(ctx, db, alias, articlesID, true)
	cache.InvalidateCollectionMeta(ctx, db, "", docsID, true)
	coord.EXPECT().DescribeCollection(mock.Anything, byAlias).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), DbName: db, CollectionID: articlesID, Schema: articles, Aliases: []string{alias},
	}, nil).Once()
	current, err := cache.GetCollectionID(ctx, db, alias)
	require.NoError(t, err)
	require.Equal(t, articlesID, current)

	coord.EXPECT().DescribeCollection(mock.Anything, mock.MatchedBy(func(req *milvuspb.DescribeCollectionRequest) bool {
		return req.GetDbName() == db && req.GetCollectionName() == "" && req.GetCollectionID() == docsID
	})).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), DbName: db, CollectionID: docsID, Schema: docs,
	}, nil).Once()
	infos := []*indexpb.IndexInfo{
		{CollectionID: docsID, IndexID: 1, IndexName: "docs_vec", FieldID: 101},
		{CollectionID: docsID, IndexID: 2, IndexName: "docs_bm25", FieldID: 155},
	}
	coord.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: docsID}).Return(
		&indexpb.DescribeIndexResponse{Status: merr.Success(), IndexInfos: infos}, nil).Once()
	coord.EXPECT().GetIndexStatistics(mock.Anything, &indexpb.GetIndexStatisticsRequest{CollectionID: docsID}).Return(
		&indexpb.GetIndexStatisticsResponse{Status: merr.Success(), IndexInfos: infos}, nil).Once()

	check := func(descriptions []*milvuspb.IndexDescription) {
		t.Helper()
		assert.Len(t, descriptions, 2)
		fields := map[string]string{}
		for _, desc := range descriptions {
			fields[desc.GetIndexName()] = desc.GetFieldName()
		}
		assert.Equal(t, map[string]string{"docs_vec": "vec", "docs_bm25": "bm25"}, fields)
	}
	require.NoError(t, describe.Execute(ctx))
	check(describe.Result().GetIndexDescriptions())
	require.NoError(t, stats.Execute(ctx))
	check(stats.Result().GetIndexDescriptions())
}

func TestIndexReadsWhenOriginalCollectionIsDropped(t *testing.T) {
	const collectionID = int64(200)
	ctx := context.Background()
	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, "db", "live").Return(collectionID, nil).Twice()
	cache.EXPECT().GetCollectionInfo(mock.Anything, "db", "", collectionID).
		Return(nil, merr.WrapErrCollectionNotFound(collectionID)).Twice()
	node := &mockTaskNode{metaCache: cache, mixCoord: mocks.NewMockMixCoordClient(t)}
	describe := NewDescribeIndexTask(ctx, node, &milvuspb.DescribeIndexRequest{DbName: "db", CollectionName: "live"})
	stats := NewGetIndexStatisticsTask(ctx, node, &milvuspb.GetIndexStatisticsRequest{DbName: "db", CollectionName: "live"})
	require.NoError(t, describe.PreExecute(ctx))
	require.NoError(t, stats.PreExecute(ctx))

	// Do not resolve the alias again or send an index RPC for a dropped target.
	require.ErrorIs(t, describe.Execute(ctx), merr.ErrCollectionNotFound)
	require.ErrorIs(t, stats.Execute(ctx), merr.ErrCollectionNotFound)
}

func TestGetIndexStateTask_Execute(t *testing.T) {
	dbName := funcutil.GenRandomStr()
	collectionName := funcutil.GenRandomStr()
	collectionID := UniqueID(1)
	fieldName := funcutil.GenRandomStr()
	indexName := ""
	ctx := context.Background()
	queryCoord := NewMixCoordMock()

	cache, err := initMetaCache(ctx, queryCoord)
	assert.NoError(t, err)

	gist := &GetIndexStateTask{
		baseTask: baseTask{MetaCache: cache},
		GetIndexStateRequest: &milvuspb.GetIndexStateRequest{
			Base:           &commonpb.MsgBase{},
			DbName:         dbName,
			CollectionName: collectionName,
			FieldName:      fieldName,
			IndexName:      indexName,
		},
		ctx:      ctx,
		mixCoord: queryCoord,
		result: &milvuspb.GetIndexStateResponse{
			Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_UnexpectedError, Reason: "mock-1"},
			State:  commonpb.IndexState_Unissued,
		},
		collectionID: collectionID,
	}

	// failed to get collection id.
	assert.Error(t, gist.Execute(ctx))
}

func TestDropIndexTask_PreExecute(t *testing.T) {
	collectionName := "collection1"
	collectionID := UniqueID(1)
	fieldName := "field1"
	indexName := "_default_idx_101"

	paramtable.Init()
	qc := NewMixCoordMock()
	ctx := context.Background()

	mockCache := NewMockCache(t)
	mockCache.On("GetCollectionID",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(collectionID, nil)
	dit := DropIndexTask{
		baseTask: baseTask{MetaCache: mockCache},
		ctx:      ctx,
		DropIndexRequest: &milvuspb.DropIndexRequest{
			Base: &commonpb.MsgBase{
				MsgType:   0,
				MsgID:     0,
				Timestamp: 0,
				SourceID:  0,
				TargetID:  0,
			},
			CollectionName: collectionName,
			FieldName:      fieldName,
			IndexName:      indexName,
		},
		mixCoord:     qc,
		result:       nil,
		collectionID: collectionID,
	}

	t.Run("normal", func(t *testing.T) {
		err := dit.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("get collectionID error", func(t *testing.T) {
		mockCache := NewMockCache(t)
		mockCache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(0), errors.New("error"))
		dit.MetaCache = mockCache
		err := dit.PreExecute(ctx)
		assert.Error(t, err)
	})

	dit.MetaCache = mockCache
	mockCache.On("GetCollectionID",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(collectionID, nil)
	t.Run("coll has been loaded", func(t *testing.T) {
		qc := getMockQueryCoord()
		qc.ExpectedCalls = nil
		qc.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(merr.Success(), nil)
		qc.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
			Status: merr.Success(),
			Shards: []*querypb.ShardLeadersList{
				{
					ChannelName: "channel-1",
					NodeIds:     []int64{1, 2, 3},
					NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
					Serviceable: []bool{true, true, true},
				},
			},
		}, nil)
		qc.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
			Status:        merr.Success(),
			CollectionIDs: []int64{collectionID},
		}, nil)
		dit.mixCoord = qc

		err := dit.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func getMockQueryCoord() *mocks.MockMixCoordClient {
	qc := &mocks.MockMixCoordClient{}
	successStatus := &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}
	qc.EXPECT().LoadCollection(mock.Anything, mock.Anything).Return(successStatus, nil)
	qc.EXPECT().GetShardLeaders(mock.Anything, mock.Anything).Return(&querypb.GetShardLeadersResponse{
		Status: successStatus,
		Shards: []*querypb.ShardLeadersList{
			{
				ChannelName: "channel-1",
				NodeIds:     []int64{1, 2, 3},
				NodeAddrs:   []string{"localhost:9000", "localhost:9001", "localhost:9002"},
				Serviceable: []bool{true, true, true},
			},
		},
	}, nil)
	qc.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{}, nil).Maybe()
	return qc
}

func TestCreateIndexTask_PreExecute(t *testing.T) {
	collectionName := "collection1"
	collectionID := UniqueID(1)
	fieldName := newTestSchema().Fields[0].Name

	dc := NewMixCoordMock()
	ctx := context.Background()

	mockCache := NewMockCache(t)
	mockCache.On("GetCollectionID",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(collectionID, nil)
	mockCache.On("GetCollectionSchema",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(mustNewSchemaInfo(newTestSchema()), nil)
	mockCache.On("GetCollectionInfo",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
		mock.AnythingOfType("int64"),
	).Return(&collectionInfo{}, nil)
	cit := CreateIndexTask{
		baseTask: baseTask{MetaCache: mockCache},
		ctx:      ctx,
		req: &milvuspb.CreateIndexRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_CreateIndex,
			},
			CollectionName: collectionName,
			FieldName:      fieldName,
		},
		mixCoord:     dc,
		result:       nil,
		collectionID: collectionID,
	}

	t.Run("normal", func(t *testing.T) {
		err := cit.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func Test_sparse_parseIndexParams(t *testing.T) {
	cit := &CreateIndexTask{
		Condition: nil,
		req: &milvuspb.CreateIndexRequest{
			Base:           nil,
			DbName:         "",
			CollectionName: "",
			FieldName:      "",
			ExtraParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "SPARSE_INVERTED_INDEX",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "IP",
				},
				{
					Key:   common.ParamsKey,
					Value: "{\"drop_ratio_build\": 0.3}",
				},
			},
			IndexName: "",
		},
		ctx:            nil,
		mixCoord:       nil,
		result:         nil,
		isAutoIndex:    false,
		newIndexParams: nil,
		newTypeParams:  nil,
		collectionID:   0,
		fieldSchema: &schemapb.FieldSchema{
			FieldID:      101,
			Name:         "FieldID",
			IsPrimaryKey: false,
			Description:  "field no.1",
			DataType:     schemapb.DataType_SparseFloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.MetricTypeKey,
					Value: "IP",
				},
			},
		},
	}

	t.Run("parse index params", func(t *testing.T) {
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)

		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "SPARSE_INVERTED_INDEX",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "IP",
				},
				{
					Key:   "drop_ratio_build",
					Value: "0.3",
				},
			}, cit.newIndexParams)
		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{}, cit.newTypeParams)
	})
}

func Test_deduplicate_parseIndexParams(t *testing.T) {
	createTestIndexTask := func() *CreateIndexTask {
		return &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "MHJACCARD"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:  101,
				Name:     "FieldID",
				DataType: schemapb.DataType_BinaryVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "MHJACCARD"},
					{Key: DimKey, Value: "128"},
				},
			},
		}
	}

	t.Run("disable autoindex", func(t *testing.T) {
		cit1 := createTestIndexTask()
		paramtable.Init()
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "false")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		err := cit1.parseIndexParams(context.TODO())
		assert.NoError(t, err)

		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "MINHASH_LSH",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "MHJACCARD",
				},
			}, cit1.newIndexParams)
		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   DimKey,
					Value: "128",
				},
			}, cit1.newTypeParams)
	})

	t.Run("enable autoindex", func(t *testing.T) {
		cit1 := createTestIndexTask()
		paramtable.Init()
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		err := cit1.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("disable autoindex", func(t *testing.T) {
		cit1 := createTestIndexTask()
		paramtable.Init()
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.EnableDeduplicateIndex.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.EnableDeduplicateIndex.Key)

		err := cit1.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "MINHASH_LSH",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "MHJACCARD",
				},
			}, cit1.newIndexParams)
		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   DimKey,
					Value: "128",
				},
			}, cit1.newTypeParams)
	})
}

// The struct sub-field origin marker stays out of the index type params, so
// it reaches neither index meta, DescribeIndex nor the index build.
func Test_parseIndexParamsSkipsStructSubFieldOriginMarker(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			ExtraParams: []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: "MHJACCARD"}},
		},
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "FieldID",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: DimKey, Value: "128"},
				{Key: common.StructSubFieldAddedKey, Value: "true"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
			},
		},
	}
	assert.NoError(t, cit.parseIndexParams(context.TODO()))
	assert.ElementsMatch(t, []*commonpb.KeyValuePair{{Key: DimKey, Value: "128"}}, cit.newTypeParams)
}

func Test_parseIndexParamsAllowsParsableParamsWithinSize(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxIndexParamsSize.Key, strconv.Itoa(100*1024))
	defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxIndexParamsSize.Key)

	params, err := json.Marshal(map[string]any{
		"custom_param": strings.Repeat("A", 1024),
	})
	assert.NoError(t, err)

	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.ParamsKey, Value: string(params)},
			},
		},
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "FieldID",
			DataType: schemapb.DataType_VarChar,
		},
	}

	err = cit.parseIndexParams(context.TODO())
	assert.NoError(t, err)
	assert.Contains(t, cit.newIndexParams, &commonpb.KeyValuePair{Key: "custom_param", Value: strings.Repeat("A", 1024)})
}

func Test_parseIndexParamsRejectsConfiguredMaxIndexParamsSize(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxIndexParamsSize.Key, "64")
	defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxIndexParamsSize.Key)

	params, err := json.Marshal(map[string]any{
		"custom_param": strings.Repeat("A", 128),
	})
	assert.NoError(t, err)

	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.ParamsKey, Value: string(params)},
			},
		},
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "FieldID",
			DataType: schemapb.DataType_VarChar,
		},
	}

	err = cit.parseIndexParams(context.TODO())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "index params size")
	assert.Contains(t, err.Error(), "64")
}

func Test_parseIndexParamsRejectsOversizedParams(t *testing.T) {
	params, err := json.Marshal(map[string]any{
		"malicious_padding": strings.Repeat("A", 100*1024),
	})
	assert.NoError(t, err)

	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.ParamsKey, Value: string(params)},
			},
		},
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "FieldID",
			DataType: schemapb.DataType_VarChar,
		},
	}

	err = cit.parseIndexParams(context.TODO())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "index params size")
}

func Test_parseIndexParamsRejectsOversizedRawParams(t *testing.T) {
	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
				{Key: common.ParamsKey, Value: strings.Repeat(" ", 100*1024) + `{"custom_param":"A"}`},
			},
		},
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "FieldID",
			DataType: schemapb.DataType_VarChar,
		},
	}

	err := cit.parseIndexParams(context.TODO())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "index params size")
}

func Test_parseIndexParamsRejectsFinalIndexParamsOverLimit(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxIndexParamsSize.Key, "128")
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "false")
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 18,"efConstruction": 240,"index_type": "HNSW", "metric_type": "COSINE", "large_config": "`+strings.Repeat("A", 128)+`"}`)
	defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxIndexParamsSize.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)

	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.MetricTypeKey, Value: "L2"},
			},
		},
		fieldSchema: &schemapb.FieldSchema{
			FieldID:  101,
			Name:     "FieldID",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "128"},
			},
		},
	}

	err := cit.parseIndexParams(context.TODO())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "index params size")
}

func Test_parseIndexParams_DiskANNPrecedence(t *testing.T) {
	params := paramtable.Get()
	genericKey := "knowhere.DISKANN.build.pq_code_budget_gb_ratio"
	for _, key := range []string{
		genericKey, params.KnowhereConfig.Enable.Key,
		params.CommonCfg.PQCodeBudgetGBRatio.Key, params.AutoIndexConfig.Enable.Key,
		params.AutoIndexConfig.IndexParams.Key, params.AutoIndexConfig.ExtraParams.Key,
	} {
		k := key
		t.Cleanup(func() { params.Reset(k) })
	}
	require.NoError(t, params.Reset(genericKey))
	require.NoError(t, params.Save(params.CommonCfg.PQCodeBudgetGBRatio.Key, "0.25"))
	require.NoError(t, params.Save(params.KnowhereConfig.Enable.Key, "true"))
	require.NoError(t, params.Save(params.AutoIndexConfig.IndexParams.Key,
		`{"index_type":"DISKANN","max_degree":56,"search_list_size":100}`))
	require.NoError(t, params.Save(params.AutoIndexConfig.ExtraParams.Key,
		`{"build_ratio":"{\"pq_code_budget_gb\":0.1875,\"num_threads\":1}","prepare_ratio":"{\"search_cache_budget_gb\":0.225}"}`))

	runParse := func(auto bool, rawParams string) (map[string]string, error) {
		require.NoError(t, params.Save(params.AutoIndexConfig.Enable.Key, strconv.FormatBool(auto)))
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
			req: &milvuspb.CreateIndexRequest{ExtraParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "DISKANN"},
				{Key: common.MetricTypeKey, Value: "L2"},
				{Key: common.ParamsKey, Value: rawParams},
			}},
		}
		err := task.parseIndexParams(context.Background())
		return funcutil.KeyValuePair2Map(task.newIndexParams), err
	}

	t.Run("explicit Knowhere params preserved while thread ratio stays server-controlled", func(t *testing.T) {
		got, err := runParse(false, `{"max_degree":32,"search_list_size":64,"pq_code_budget_gb_ratio":0.0625,"search_cache_budget_gb_ratio":0.5,"num_build_thread_ratio":0.5}`)
		require.NoError(t, err)
		assert.Equal(t, "32", got[indexparams.MaxDegreeKey])
		assert.Equal(t, "64", got[indexparams.SearchListSizeKey])
		assert.Equal(t, "0.0625", got[indexparams.PQCodeBudgetRatioKey])
		assert.Equal(t, "0.5", got[indexparams.SearchCacheBudgetRatioKey])
		assert.Equal(t, params.CommonCfg.BuildNumThreadsRatio.GetValue(), got[indexparams.NumBuildThreadRatioKey])
	})

	t.Run("missing params prefer common over knowhere YAML", func(t *testing.T) {
		got, err := runParse(false, `{}`)
		require.NoError(t, err)
		assert.Equal(t, "0.25", got[indexparams.PQCodeBudgetRatioKey])
	})

	t.Run("AutoIndex overrides explicit caller params", func(t *testing.T) {
		got, err := runParse(true, `{"max_degree":32,"pq_code_budget_gb_ratio":0.0625}`)
		require.NoError(t, err)
		assert.Equal(t, "56", got[indexparams.MaxDegreeKey])
		assert.Equal(t, "0.187500", got[indexparams.PQCodeBudgetRatioKey])
	})

	t.Run("invalid explicit PQ ratio reaches Knowhere ConfigCheck", func(t *testing.T) {
		_, err := runParse(false, `{"pq_code_budget_gb_ratio":0}`)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "PQ navigation requires positive")
	})
}

func Test_parseIndexParams(t *testing.T) {
	cit := &CreateIndexTask{
		Condition: nil,
		req: &milvuspb.CreateIndexRequest{
			Base:           nil,
			DbName:         "",
			CollectionName: "",
			FieldName:      "",
			ExtraParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "HNSW",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "IP",
				},
				{
					Key:   common.ParamsKey,
					Value: "{\"M\": 48, \"efConstruction\": 64}",
				},
				{
					Key:   DimKey,
					Value: "128",
				},
			},
			IndexName: "",
		},
		ctx:            nil,
		mixCoord:       nil,
		result:         nil,
		isAutoIndex:    false,
		newIndexParams: nil,
		newTypeParams:  nil,
		collectionID:   0,
		fieldSchema: &schemapb.FieldSchema{
			FieldID:      101,
			Name:         "FieldID",
			IsPrimaryKey: false,
			Description:  "field no.1",
			DataType:     schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   DimKey,
					Value: "128",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "L2",
				},
			},
		},
	}

	t.Run("parse index params", func(t *testing.T) {
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)

		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "HNSW",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "IP",
				},
				{
					Key:   "M",
					Value: "48",
				},
				{
					Key:   "efConstruction",
					Value: "64",
				},
			}, cit.newIndexParams)
		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   DimKey,
					Value: "128",
				},
			}, cit.newTypeParams)
	})

	cit2 := &CreateIndexTask{
		Condition: nil,
		req: &milvuspb.CreateIndexRequest{
			Base:           nil,
			DbName:         "",
			CollectionName: "",
			FieldName:      "",
			ExtraParams: []*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "IVF_FLAT",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "L2",
				},
				{
					Key:   common.ParamsKey,
					Value: "{\"nlist\": 100}",
				},
				{
					Key:   DimKey,
					Value: "128",
				},
			},
			IndexName: "",
		},
		ctx:            nil,
		mixCoord:       nil,
		result:         nil,
		isAutoIndex:    false,
		newIndexParams: nil,
		newTypeParams:  nil,
		collectionID:   0,
		fieldSchema: &schemapb.FieldSchema{
			FieldID:      101,
			Name:         "FieldID",
			IsPrimaryKey: false,
			Description:  "field no.1",
			DataType:     schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   DimKey,
					Value: "128",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "L2",
				},
			},
		},
	}
	t.Run("parse index params 2", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		indexParams := map[string]any{
			common.IndexTypeKey: "HNSW",
			"M":                 10,
			"efConstruction":    100,
		}
		indexParamsStr, err := json.Marshal(indexParams)
		assert.NoError(t, err)
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, string(indexParamsStr))
		err = cit2.parseIndexParams(context.TODO())
		assert.NoError(t, err)

		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   common.IndexTypeKey,
					Value: "HNSW",
				},
				{
					Key:   common.MetricTypeKey,
					Value: "L2",
				},
				{
					Key:   "M",
					Value: "10",
				},
				{
					Key:   "efConstruction",
					Value: "100",
				},
				{
					Key:   "nlist",
					Value: "100",
				},
			}, cit2.newIndexParams)
		assert.ElementsMatch(t,
			[]*commonpb.KeyValuePair{
				{
					Key:   DimKey,
					Value: "128",
				},
			}, cit2.newTypeParams)
	})
	t.Run("create index on json field", func(t *testing.T) {
		cit3 := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				Base:           nil,
				DbName:         "",
				CollectionName: "",
				FieldName:      "",
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: "IP",
					},
					{
						Key:   common.ParamsKey,
						Value: "{\"M\": 48, \"efConstruction\": 64}",
					},
					{
						Key:   DimKey,
						Value: "128",
					},
				},
				IndexName: "",
			},
			ctx:            nil,
			mixCoord:       nil,
			result:         nil,
			isAutoIndex:    false,
			newIndexParams: nil,
			newTypeParams:  nil,
			collectionID:   0,
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_JSON,
			},
		}
		err := cit3.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("create index on VarChar field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: indexparamcheck.IndexINVERTED,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("create scalar index on TEXT field", func(t *testing.T) {
		for name, extraParams := range map[string][]*commonpb.KeyValuePair{
			"explicit inverted": {
				{
					Key:   common.IndexTypeKey,
					Value: indexparamcheck.IndexINVERTED,
				},
			},
			"explicit autoindex": {
				{
					Key:   common.IndexTypeKey,
					Value: AutoIndexName,
				},
			},
			"default scalar index": {},
		} {
			t.Run(name, func(t *testing.T) {
				cit := &CreateIndexTask{
					req: &milvuspb.CreateIndexRequest{
						ExtraParams: extraParams,
						IndexName:   "",
					},
					fieldSchema: &schemapb.FieldSchema{
						FieldID:      101,
						Name:         "FieldID",
						IsPrimaryKey: false,
						DataType:     schemapb.DataType_Text,
					},
				}
				err := cit.parseIndexParams(context.TODO())
				assert.Error(t, err)
				assert.Contains(t, err.Error(), "TEXT fields require an explicit NGRAM index")
			})
		}
	})

	t.Run("create index on VarChar field without index type", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{},
				IndexName:   "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		sortKeyValuePairs(cit.newIndexParams)
		assert.Equal(t, cit.newIndexParams, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
			{Key: common.HybridLowCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexLowCardinalityIndexType.GetValue()},
			{Key: common.HybridHighCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexHighCardinalityIndexType.GetValue()},
			{Key: common.BitmapCardinalityLimitKey, Value: strconv.Itoa(paramtable.DefaultBitmapCardinalityLimit)},
		})
	})

	t.Run("create index on Arithmetic field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: indexparamcheck.IndexINVERTED,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("create index on Arithmetic field without index type", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{},
				IndexName:   "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		sortKeyValuePairs(cit.newIndexParams)
		assert.Equal(t, cit.newIndexParams, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
			{Key: common.HybridLowCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexLowCardinalityIndexType.GetValue()},
			{Key: common.HybridHighCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexHighCardinalityIndexType.GetValue()},
			{Key: common.BitmapCardinalityLimitKey, Value: strconv.Itoa(paramtable.DefaultBitmapCardinalityLimit)},
		})
	})

	t.Run("create Trie index on VarChar field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "Trie",
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("reject retired marisa-trie index on VarChar field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "marisa-trie",
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("reject retired Asceneding index on Arithmetic field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "Asceneding",
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("create unsupported index on Arithmetic field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "invalid_type",
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_Int64,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("create index on array field", func(t *testing.T) {
		for _, tc := range []struct {
			elementType schemapb.DataType
			supported   bool
		}{
			{schemapb.DataType_Bool, true},
			{schemapb.DataType_Int8, true},
			{schemapb.DataType_Int16, true},
			{schemapb.DataType_Int32, true},
			{schemapb.DataType_Int64, true},
			{schemapb.DataType_Float, true},
			{schemapb.DataType_Double, true},
			{schemapb.DataType_VarChar, true},
			{schemapb.DataType_JSON, false},
			{schemapb.DataType_Array, false},
			{schemapb.DataType_ArrayOfStruct, false},
			{schemapb.DataType_FloatVector, false},
			{schemapb.DataType_Geometry, false},
			{schemapb.DataType_Timestamptz, false},
		} {
			t.Run(tc.elementType.String(), func(t *testing.T) {
				cit := &CreateIndexTask{
					req: &milvuspb.CreateIndexRequest{
						ExtraParams: []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexparamcheck.IndexSTLSORT},
						},
					},
					fieldSchema: &schemapb.FieldSchema{
						FieldID: 101, Name: "values", DataType: schemapb.DataType_Array,
						ElementType: tc.elementType,
					},
				}
				err := cit.parseIndexParams(context.Background())
				if tc.supported {
					assert.NoError(t, err)
					assert.Equal(t, indexparamcheck.IndexSTLSORT, common.GetIndexType(cit.newIndexParams))
					assert.False(t, cit.isAutoIndex)
				} else {
					assert.Error(t, err)
				}
			})
		}
	})

	t.Run("pass vector index type on scalar field", func(t *testing.T) {
		cit4 := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				Base:           nil,
				DbName:         "",
				CollectionName: "",
				FieldName:      "",
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: "IP",
					},
					{
						Key:   common.ParamsKey,
						Value: "{\"M\": 48, \"efConstruction\": 64}",
					},
					{
						Key:   DimKey,
						Value: "128",
					},
				},
				IndexName: "",
			},
			ctx:            nil,
			mixCoord:       nil,
			result:         nil,
			isAutoIndex:    false,
			newIndexParams: nil,
			newTypeParams:  nil,
			collectionID:   0,
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_VarChar,
			},
		}
		err := cit4.parseIndexParams(context.TODO())
		assert.Error(t, err)

		cit5 := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				Base:           nil,
				DbName:         "",
				CollectionName: "",
				FieldName:      "",
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: "IP",
					},
					{
						Key:   common.ParamsKey,
						Value: "{\"M\": 48, \"efConstruction\": 64}",
					},
					{
						Key:   DimKey,
						Value: "128",
					},
				},
				IndexName: "",
			},
			ctx:            nil,
			mixCoord:       nil,
			result:         nil,
			isAutoIndex:    false,
			newIndexParams: nil,
			newTypeParams:  nil,
			collectionID:   0,
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_Int64,
			},
		}
		err = cit5.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("enable scalar auto index", func(t *testing.T) {
		err := paramtable.Get().Save(paramtable.Get().AutoIndexConfig.ScalarAutoIndexEnable.Key, "true")
		assert.NoError(t, err)

		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "",
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_Int64,
			},
		}

		err = cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		sortKeyValuePairs(cit.newIndexParams)
		assert.Equal(t, cit.newIndexParams, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
			{Key: common.HybridLowCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexLowCardinalityIndexType.GetValue()},
			{Key: common.HybridHighCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexHighCardinalityIndexType.GetValue()},
			{Key: common.BitmapCardinalityLimitKey, Value: strconv.Itoa(paramtable.DefaultBitmapCardinalityLimit)},
		})
	})

	t.Run("create auto index on numeric field", func(t *testing.T) {
		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: AutoIndexName,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_Int64,
			},
		}

		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		sortKeyValuePairs(cit.newIndexParams)
		assert.Equal(t, cit.newIndexParams, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
			{Key: common.HybridLowCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexLowCardinalityIndexType.GetValue()},
			{Key: common.HybridHighCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexHighCardinalityIndexType.GetValue()},
			{Key: common.BitmapCardinalityLimitKey, Value: strconv.Itoa(paramtable.DefaultBitmapCardinalityLimit)},
		})
	})

	t.Run("create auto index on varchar field", func(t *testing.T) {
		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: AutoIndexName,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_VarChar,
			},
		}

		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		sortKeyValuePairs(cit.newIndexParams)
		assert.Equal(t, cit.newIndexParams, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexHybrid},
			{Key: common.HybridLowCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexLowCardinalityIndexType.GetValue()},
			{Key: common.HybridHighCardinalityIndexTypeKey, Value: paramtable.Get().DataCoordCfg.HybridIndexHighCardinalityIndexType.GetValue()},
			{Key: common.BitmapCardinalityLimitKey, Value: strconv.Itoa(paramtable.DefaultBitmapCardinalityLimit)},
		})
	})

	t.Run("create auto index on json field", func(t *testing.T) {
		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: AutoIndexName,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldID",
				IsPrimaryKey: false,
				Description:  "field no.1",
				DataType:     schemapb.DataType_JSON,
			},
		}

		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("create auto index and mmap enable", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: AutoIndexName,
					},
					{
						Key:   common.MmapEnabledKey,
						Value: "true",
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldVector",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_FloatVector,
			},
		}

		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("verify merge params with yaml", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save("knowhere.HNSW.build.M", "3000")
		paramtable.Get().Save("knowhere.HNSW.build.efConstruction", "120")
		defer paramtable.Get().Reset("knowhere.HNSW.build.M")
		defer paramtable.Get().Reset("knowhere.HNSW.build.efConstruction")

		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.L2,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldVector",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "768"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		// Out of range in json: param 'M' (3000) should be in range [2, 2048]
		assert.Error(t, err)
	})

	t.Run("check_duplicated_extraparam", func(t *testing.T) {
		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.L2,
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.COSINE,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldVector",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "768"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("create index with json field", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.ScalarAutoIndexEnable.Key, "false")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.ScalarAutoIndexEnable.Key)
		cit = &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.JSONCastTypeKey,
						Value: "double",
					},
					{
						Key:   common.IndexTypeKey,
						Value: "INVERTED",
					},
				},
				IndexName: "",
				FieldName: "FieldJSON",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldJSON",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_JSON,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		jsonPath, err := funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, cit.newIndexParams)
		assert.NoError(t, err)
		assert.Equal(t, jsonPath, "FieldJSON")

		cit = &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.JSONCastTypeKey,
						Value: "double",
					},
					{
						Key:   common.IndexTypeKey,
						Value: "INVERTED",
					},
				},
				IndexName: "",
				FieldName: "DynamicField",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldJSON",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_JSON,
				IsDynamic:    true,
			},
		}
		err = cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		jsonPath, err = funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, cit.newIndexParams)
		assert.NoError(t, err)
		assert.Equal(t, jsonPath, "DynamicField")

		cit = &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.JSONCastTypeKey,
						Value: "json",
					},
					{
						Key:   common.IndexTypeKey,
						Value: AutoIndexName,
					},
				},
				IndexName: "",
				FieldName: "FieldJSON",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldJSON",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_JSON,
			},
		}
		err = cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		indexType, err := funcutil.GetAttrByKeyFromRepeatedKV(common.IndexTypeKey, cit.newIndexParams)
		assert.NoError(t, err)
		assert.Equal(t, indexparamcheck.IndexINVERTED, indexType)
	})
}

func Test_checkEmbeddingListIndex(t *testing.T) {
	t.Run("check embedding list index", func(t *testing.T) {
		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.MaxSim,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "EmbListFloat",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_ArrayOfVector,
				ElementType:  schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("metric type wrong", func(t *testing.T) {
		cit := &CreateIndexTask{
			Condition: nil,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: "HNSW",
					},
					{
						Key:   common.MetricTypeKey,
						Value: metric.MaxSim,
					},
				},
				IndexName: "",
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:      101,
				Name:         "FieldFloat",
				IsPrimaryKey: false,
				DataType:     schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.True(t, strings.Contains(err.Error(), "float vector index does not support metric type: MAX_SIM"))
	})
}

func Test_arrayOfVector_nonEmbListMetric_indexCompat(t *testing.T) {
	// When an ArrayOfVector field uses a non-EmbList metric (e.g., COSINE),
	// each embedding is indexed independently. The index should only need to
	// support the element vector type, not the EmbeddingList capability.
	// This means indexes like IVF_PQ that don't have the EMB_LIST flag
	// should still work with ArrayOfVector + COSINE.
	t.Run("element-nullable ArrayOfVector accepts element-level index", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			Name: "vec_field", DataType: schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
		}
		params := map[string]string{common.IndexTypeKey: "IVF_FLAT", common.MetricTypeKey: metric.COSINE, "nlist": "128"}
		require.NoError(t, checkTrain(context.TODO(), field, params, testVecIndexDataTypeCheck))
	})
	t.Run("ArrayOfVector with COSINE should accept IVF_FLAT", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
					{Key: common.MetricTypeKey, Value: metric.COSINE},
					{Key: "nlist", Value: "128"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:     101,
				Name:        "vec_field",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("ArrayOfVector with MaxSimCosine should accept HNSW", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "HNSW"},
					{Key: common.MetricTypeKey, Value: metric.MaxSimCosine},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:     101,
				Name:        "vec_field",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("ArrayOfVector with float element should reject MaxSimHamming", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "HNSW_SQ"},
					{Key: common.MetricTypeKey, Value: metric.MaxSimHamming},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:     101,
				Name:        "vec_field",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "array of vector with float element type does not support metric type")
	})

	t.Run("ArrayOfVector with binary element should accept MaxSimHamming", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "HNSW"},
					{Key: common.MetricTypeKey, Value: metric.MaxSimHamming},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID:     101,
				Name:        "vec_field",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_BinaryVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})
}

func Test_ngram_parseIndexParams(t *testing.T) {
	t.Run("valid ngram index params", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
					{Key: common.ParamsKey, Value: "{\"min_gram\": \"2\", \"max_gram\": \"3\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "NGRAM"},
			{Key: indexparamcheck.MinGramKey, Value: "2"},
			{Key: indexparamcheck.MaxGramKey, Value: "3"},
		}, cit.newIndexParams)
		assert.Empty(t, cit.newTypeParams)
	})

	t.Run("ngram on non varchar field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
					{Key: common.ParamsKey, Value: "{\"min_gram\": \"2\", \"max_gram\": \"3\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldInt", DataType: schemapb.DataType_Int64,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("ngram missing params", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
					{Key: common.ParamsKey, Value: "{\"min_gram\": \"2\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("ngram non-integer params", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
					{Key: common.ParamsKey, Value: "{\"min_gram\": \"a\", \"max_gram\": \"3\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("ngram invalid range", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "NGRAM"},
					{Key: common.ParamsKey, Value: "{\"min_gram\": \"5\", \"max_gram\": \"3\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})
}

func Test_fmindex_parseIndexParams(t *testing.T) {
	t.Run("varchar autoindex follows configured scalar policy", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: AutoIndexName},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		resolvedType, err := funcutil.GetAttrByKeyFromRepeatedKV(common.IndexTypeKey, cit.newIndexParams)
		assert.NoError(t, err)
		assert.Equal(t, paramtable.Get().AutoIndexConfig.ScalarVarcharIndexType.GetValue(), resolvedType)
	})

	t.Run("valid fmindex index params without sample rate", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
					{Key: common.ParamsKey, Value: "{}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.Contains(t, cit.newIndexParams, &commonpb.KeyValuePair{
			Key: common.IndexTypeKey, Value: "FMINDEX",
		})
	})

	t.Run("valid fmindex index params with sample rate", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
					{Key: common.ParamsKey, Value: "{\"fm_sa_sample_rate\": \"32\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("fmindex on non varchar field", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
					{Key: common.ParamsKey, Value: "{}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldInt", DataType: schemapb.DataType_Int64,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("fmindex on json field rejected", func(t *testing.T) {
		// FMINDEX is VARCHAR-only in this release; JSON is a follow-up.
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
					{Key: common.ParamsKey, Value: "{}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldJSON", DataType: schemapb.DataType_JSON,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("fmindex non-integer sample rate", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
					{Key: common.ParamsKey, Value: "{\"fm_sa_sample_rate\": \"a\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("fmindex sample rate out of range", func(t *testing.T) {
		cit := &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "FMINDEX"},
					{Key: common.ParamsKey, Value: "{\"fm_sa_sample_rate\": \"257\"}"},
				},
			},
			fieldSchema: &schemapb.FieldSchema{
				FieldID: 101, Name: "FieldID", DataType: schemapb.DataType_VarChar,
			},
		}
		err := cit.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})
}

func Test_wrapUserIndexParams(t *testing.T) {
	params := indexparamcheck.WrapUserIndexParams("L2")
	assert.Equal(t, 2, len(params))
	assert.Equal(t, "index_type", params[0].Key)
	assert.Equal(t, AutoIndexName, params[0].Value)
	assert.Equal(t, "metric_type", params[1].Key)
	assert.Equal(t, "L2", params[1].Value)
}

func Test_parseIndexParams_AutoIndex_WithType(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW"}`)
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.SparseIndexParams.Key, `{"drop_ratio_build": 0.2, "index_type": "SPARSE_INVERTED_INDEX"}`)
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.BinaryIndexParams.Key, `{"nlist": 1024, "index_type": "BIN_IVF_FLAT"}`)

	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.SparseIndexParams.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.BinaryIndexParams.Key)

	floatFieldSchema := &schemapb.FieldSchema{
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "128"},
		},
	}
	sparseFloatFieldSchema := &schemapb.FieldSchema{
		DataType: schemapb.DataType_SparseFloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "64"},
		},
	}
	binaryFieldSchema := &schemapb.FieldSchema{
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "4096"},
		},
	}

	t.Run("case 1, float vector parameters", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: floatFieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: "M", Value: "30"},
			{Key: "efConstruction", Value: "360"},
		}, task.newIndexParams)
	})

	t.Run("case 2, sparse vector parameters", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: sparseFloatFieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "IP"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
			{Key: common.MetricTypeKey, Value: "IP"},
			{Key: "drop_ratio_build", Value: "0.2"},
		}, task.newIndexParams)
	})

	t.Run("case 3, binary vector parameters", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: binaryFieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "JACCARD"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "BIN_IVF_FLAT"},
			{Key: common.MetricTypeKey, Value: "JACCARD"},
			{Key: "nlist", Value: "1024"},
		}, task.newIndexParams)
	})
}

func Test_parseIndexParams_LargeTopKQueryMode(t *testing.T) {
	paramtable.Init()

	t.Run("cloud autoindex with large_topk query mode selects IVF_FLAT", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW"}`)
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key, `{"nlist": 128, "index_type": "IVF_FLAT", "metric_type": "COSINE"}`)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key)

		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			collectionProperties: []*commonpb.KeyValuePair{
				{Key: common.QueryModeKey, Value: common.QueryModeLargeTopK},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		// Should use IVF_FLAT from LargeTopK config, with user metric type overriding
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "IVF_FLAT"},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: "nlist", Value: "128"},
		}, task.newIndexParams)
	})

	t.Run("cloud autoindex without large_topk uses default HNSW", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW"}`)
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key, `{"nlist": 128, "index_type": "IVF_FLAT", "metric_type": "COSINE"}`)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key)

		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			collectionProperties: []*commonpb.KeyValuePair{},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		// Should use default HNSW params
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: "M", Value: "30"},
			{Key: "efConstruction", Value: "360"},
		}, task.newIndexParams)
	})

	t.Run("non-cloud autoindex with large_topk query mode uses default HNSW", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "false")
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW", "metric_type": "IP"}`)
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key, `{"nlist": 128, "index_type": "IVF_FLAT", "metric_type": "COSINE"}`)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key)

		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			collectionProperties: []*commonpb.KeyValuePair{
				{Key: common.QueryModeKey, Value: common.QueryModeLargeTopK},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: make([]*commonpb.KeyValuePair, 0),
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		// non-cloud mode does not support LargeTopK override, should use default HNSW
		found := false
		for _, kv := range task.newIndexParams {
			if kv.Key == common.IndexTypeKey {
				assert.Equal(t, "HNSW", kv.Value)
				found = true
			}
		}
		assert.True(t, found, "index_type should be set to HNSW")
	})

	t.Run("no query_mode property uses default", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW"}`)
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key, `{"nlist": 128, "index_type": "IVF_FLAT", "metric_type": "COSINE"}`)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.LargeTopKIndexParams.Key)

		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			collectionProperties: []*commonpb.KeyValuePair{},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		// Should use default HNSW params
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "L2"},
			{Key: "M", Value: "30"},
			{Key: "efConstruction", Value: "360"},
		}, task.newIndexParams)
	})
}

func Test_parseIndexParams_AutoIndex(t *testing.T) {
	paramtable.Init()

	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "false")
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW", "metric_type": "IP"}`)
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.BinaryIndexParams.Key, `{"nlist": 1024, "index_type": "BIN_IVF_FLAT", "metric_type": "JACCARD"}`)
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.SparseIndexParams.Key, `{"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "IP"}`)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.BinaryIndexParams.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.SparseIndexParams.Key)

	autoIndexConfig := paramtable.Get().AutoIndexConfig.IndexParams.GetAsJSONMap()
	autoIndexConfigBinary := paramtable.Get().AutoIndexConfig.BinaryIndexParams.GetAsJSONMap()
	autoIndexConfigSparse := paramtable.Get().AutoIndexConfig.SparseIndexParams.GetAsJSONMap()
	fieldSchema := &schemapb.FieldSchema{
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "8"},
		},
	}

	fieldSchemaBinary := &schemapb.FieldSchema{
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "8"},
		},
	}

	fieldSchemaSparse := &schemapb.FieldSchema{
		DataType: schemapb.DataType_SparseFloatVector,
	}

	t.Run("case 1, empty parameters binary", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchemaBinary,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: make([]*commonpb.KeyValuePair, 0),
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.False(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: autoIndexConfigBinary[common.MetricTypeKey]},
		}, task.newExtraParams)
	})

	t.Run("case 1, empty parameters sparse", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchemaSparse,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: make([]*commonpb.KeyValuePair, 0),
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.False(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: autoIndexConfigSparse[common.MetricTypeKey]},
		}, task.newExtraParams)
	})

	t.Run("case 1, empty parameters float vector", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: make([]*commonpb.KeyValuePair, 0),
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.False(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: autoIndexConfig[common.MetricTypeKey]},
		}, task.newExtraParams)
	})

	t.Run("case 2, only metric type passed", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
		}, task.newExtraParams)
	})

	t.Run("case 3, AutoIndex & metric_type passed", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
					{Key: common.IndexTypeKey, Value: AutoIndexName},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: "L2"},
		}, task.newExtraParams)
	})

	t.Run("case 4, duplicate and useless parameters passed", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: "not important", Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("case 5, duplicate and useless parameters passed", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "L2"},
					{Key: "not important", Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("case 6, autoindex & duplicate", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: fieldSchema,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: AutoIndexName},
					{Key: common.MetricTypeKey, Value: "L2"},
					{Key: "not important", Value: "L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})
}

func newTestSchema() *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{FieldID: 0, Name: "FieldID", IsPrimaryKey: false, Description: "field no.1", DataType: schemapb.DataType_Int64},
	}

	for name, value := range schemapb.DataType_value {
		dataType := schemapb.DataType(value)
		if !typeutil.IsIntegerType(dataType) && !typeutil.IsFloatingType(dataType) && !typeutil.IsVectorType(dataType) && !typeutil.IsStringType(dataType) {
			continue
		}
		newField := &schemapb.FieldSchema{
			FieldID: int64(100 + value), Name: name + "Field", IsPrimaryKey: false, Description: "", DataType: dataType,
		}
		fields = append(fields, newField)
	}

	return &schemapb.CollectionSchema{
		Name:               "test",
		Description:        "schema for test used",
		AutoID:             true,
		Fields:             fields,
		EnableDynamicField: true,
	}
}

// A config-injected metric is not a user choice: for a BM25 function output
// field, AutoIndex requests without a user metric must resolve to metric BM25
// (same rule as the add_function_field bound-index resolution) so they reach
// datacoord's dedup instead of failing the BM25 metric check at the proxy.
func Test_parseIndexParams_AutoIndexBM25FunctionOutput(t *testing.T) {
	paramtable.Init()

	sparseOutputField := &schemapb.FieldSchema{
		DataType:         schemapb.DataType_SparseFloatVector,
		IsFunctionOutput: true,
	}
	bm25Function := &schemapb.FunctionSchema{Type: schemapb.FunctionType_BM25}

	t.Run("empty params resolve with BM25 metric forced", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema:    sparseOutputField,
			functionSchema: bm25Function,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: make([]*commonpb.KeyValuePair, 0),
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.False(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}, task.newExtraParams)
		newIndexParams := funcutil.KeyValuePair2Map(task.newIndexParams)
		assert.Equal(t, "BM25", newIndexParams[common.MetricTypeKey])
		assert.Equal(t, "1.2", newIndexParams["bm25_k1"])
	})

	t.Run("AUTOINDEX without metric resolves with BM25 metric forced", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema:    sparseOutputField,
			functionSchema: bm25Function,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: AutoIndexName},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}, task.newExtraParams)
	})

	t.Run("user-specified BM25 metric unchanged", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema:    sparseOutputField,
			functionSchema: bm25Function,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: AutoIndexName},
					{Key: common.MetricTypeKey, Value: "BM25"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}, task.newExtraParams)
	})

	t.Run("cloud mode forces metric in build params but keeps raw user params", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		task := &CreateIndexTask{
			fieldSchema:    sparseOutputField,
			functionSchema: bm25Function,
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: make([]*commonpb.KeyValuePair, 0),
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		newIndexParams := funcutil.KeyValuePair2Map(task.newIndexParams)
		assert.Equal(t, "BM25", newIndexParams[common.MetricTypeKey])
		// the cloud branch keeps the caller's raw extra params.
		assert.Empty(t, task.newExtraParams)
	})
}

func Test_parseIndexParams_AutoIndexSparseMetricSpecificConfigs(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	cfg := &params.AutoIndexConfig
	assert.NoError(t, params.Save(cfg.SparseIPIndexParams.Key,
		`{"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "IP", "drop_ratio_build": 0.1}`))
	assert.NoError(t, params.Save(cfg.SparseBM25IndexParams.Key,
		`{"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "BM25", "drop_ratio_build": 0.3}`))
	t.Cleanup(func() {
		params.Reset(cfg.Enable.Key)
		params.Reset(cfg.SparseIPIndexParams.Key)
		params.Reset(cfg.SparseBM25IndexParams.Key)
	})

	for _, cloudEnabled := range []bool{false, true} {
		mode := "oss"
		if cloudEnabled {
			mode = "cloud"
		}
		t.Run(mode, func(t *testing.T) {
			assert.NoError(t, params.Save(cfg.Enable.Key, strconv.FormatBool(cloudEnabled)))

			t.Run("IP", func(t *testing.T) {
				task := &CreateIndexTask{
					fieldSchema: &schemapb.FieldSchema{DataType: schemapb.DataType_SparseFloatVector},
					req:         &milvuspb.CreateIndexRequest{},
				}
				err := task.parseIndexParams(context.TODO())
				assert.NoError(t, err)
				indexParams := funcutil.KeyValuePair2Map(task.newIndexParams)
				assert.Equal(t, metric.IP, indexParams[common.MetricTypeKey])
				assert.Equal(t, "0.1", indexParams["drop_ratio_build"])
			})

			t.Run("BM25", func(t *testing.T) {
				task := &CreateIndexTask{
					fieldSchema: &schemapb.FieldSchema{
						DataType:         schemapb.DataType_SparseFloatVector,
						IsFunctionOutput: true,
					},
					functionSchema: &schemapb.FunctionSchema{Type: schemapb.FunctionType_BM25},
					req:            &milvuspb.CreateIndexRequest{},
				}
				err := task.parseIndexParams(context.TODO())
				assert.NoError(t, err)
				indexParams := funcutil.KeyValuePair2Map(task.newIndexParams)
				assert.Equal(t, metric.BM25, indexParams[common.MetricTypeKey])
				assert.Equal(t, "0.3", indexParams["drop_ratio_build"])
			})
		})
	}
}

func TestAdjustAutoIndexParamsByDataType(t *testing.T) {
	t.Run("nil config", func(t *testing.T) {
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(nil, schemapb.DataType_FloatVector)
		assert.Nil(t, result)
	})

	t.Run("no refine_type", func(t *testing.T) {
		config := map[string]string{
			"index_type": "HNSW_SQ",
			"M":          "18",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_BFloat16Vector)
		assert.Equal(t, config, result)
	})

	t.Run("fp32 vector keeps any refine_type", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "FP16",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_FloatVector)
		assert.Contains(t, result, "refine_type")
		assert.Equal(t, "FP16", result["refine_type"])
	})

	t.Run("fp16 vector keeps fp16 refine_type", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "FP16",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_Float16Vector)
		assert.Equal(t, config, result) // same object, no copy needed
	})

	t.Run("fp16 vector adjusts bf16 refine_type to FP16", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "BF16",
			"M":           "18",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_Float16Vector)
		assert.Contains(t, result, "refine_type")
		assert.Equal(t, "FP16", result["refine_type"])
		assert.Contains(t, result, "index_type")
		assert.Contains(t, result, "M")
	})

	t.Run("bf16 vector keeps bf16 refine_type", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "BF16",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_BFloat16Vector)
		assert.Equal(t, config, result) // same object, no copy needed
	})

	t.Run("bf16 vector adjusts fp16 refine_type to BF16", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "FP16",
			"M":           "18",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_BFloat16Vector)
		assert.Contains(t, result, "refine_type")
		assert.Equal(t, "BF16", result["refine_type"])
		assert.Contains(t, result, "index_type")
		assert.Contains(t, result, "M")
	})

	t.Run("fp16 vector keeps other refine_type unchanged", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "SQ8",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_Float16Vector)
		assert.Equal(t, config, result) // not modified
	})

	t.Run("bf16 vector keeps other refine_type unchanged", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "SQ8",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_BFloat16Vector)
		assert.Equal(t, config, result) // not modified
	})

	t.Run("original config not modified", func(t *testing.T) {
		config := map[string]string{
			"index_type":  "HNSW_SQ",
			"refine_type": "FP16",
		}
		result := indexparamcheck.AdjustAutoIndexParamsByDataType(config, schemapb.DataType_BFloat16Vector)
		// Original config should still have original refine_type
		assert.Equal(t, "FP16", config["refine_type"])
		// Result should have replaced refine_type
		assert.Equal(t, "BF16", result["refine_type"])
	})
}

func Test_parseIndexParams_AutoIndex_ArrayOfVector(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IndexParams.Key, `{"M": 30,"efConstruction": 360,"index_type": "HNSW"}`)
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.SparseIndexParams.Key, `{"drop_ratio_build": 0.2, "index_type": "SPARSE_INVERTED_INDEX"}`)
	paramtable.Get().Save(paramtable.Get().AutoIndexConfig.IntVectorIndexParams.Key, `{"nlist": 128, "index_type": "IVF_FLAT"}`)

	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IndexParams.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.SparseIndexParams.Key)
	defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.IntVectorIndexParams.Key)

	t.Run("ArrayOfVector with FloatVector element uses dense float autoindex", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "MAX_SIM_L2"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.True(t, task.userAutoIndexMetricTypeSpecified)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "MAX_SIM_L2"},
			{Key: "M", Value: "30"},
			{Key: "efConstruction", Value: "360"},
		}, task.newIndexParams)
	})

	t.Run("ArrayOfVector with SparseFloatVector element is not supported", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_SparseFloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "64"},
				},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "MAX_SIM_IP"},
				},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("ArrayOfVector with Int8Vector element is not supported", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_Int8Vector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.MetricTypeKey, Value: "MAX_SIM_L2"},
				},
			},
			// The cgo-backed check rejects Int8Vector elements for HNSW.
			checkVecIndexWithDataType: func(_ string, _ schemapb.DataType, elementType schemapb.DataType) bool {
				return elementType != schemapb.DataType_Int8Vector
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("ArrayOfVector without user metric maps config metric to EmbList", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.NoError(t, err)
		assert.False(t, task.userAutoIndexMetricTypeSpecified)
		// Config default metric (COSINE) should be mapped to MAX_SIM_COSINE
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: metric.MaxSimCosine},
			{Key: "M", Value: "30"},
			{Key: "efConstruction", Value: "360"},
		}, task.newIndexParams)
	})

	t.Run("ArrayOfVector sparse without user metric is not supported", func(t *testing.T) {
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_SparseFloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "64"},
				},
			},
			req: &milvuspb.CreateIndexRequest{
				ExtraParams: []*commonpb.KeyValuePair{},
			},
		}
		err := task.parseIndexParams(context.TODO())
		assert.Error(t, err)
	})

	t.Run("element-nullable ArrayOfVector autoindex keeps an element-level metric", func(t *testing.T) {
		for _, enabled := range []string{"true", "false"} {
			paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, enabled)
			task := &CreateIndexTask{
				fieldSchema: &schemapb.FieldSchema{
					Name: "vectors", DataType: schemapb.DataType_ArrayOfVector,
					ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				},
				req: &milvuspb.CreateIndexRequest{},
			}
			require.NoError(t, task.parseIndexParams(context.TODO()))
			metricType, err := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, task.newIndexParams)
			require.NoError(t, err)
			require.NotContains(t, indexparamcheck.EmbListMetrics, metricType)
		}
	})

	t.Run("element-nullable ArrayOfVector rejects MAX_SIM", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		task := &CreateIndexTask{
			fieldSchema: &schemapb.FieldSchema{
				Name: "vectors", DataType: schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector, ElementNullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
			req: &milvuspb.CreateIndexRequest{ExtraParams: []*commonpb.KeyValuePair{{Key: common.MetricTypeKey, Value: metric.MaxSimCosine}}},
		}
		require.ErrorContains(t, task.parseIndexParams(context.TODO()), "only support element-level metrics")
	})
}

func Test_mapVectorMetricToEmbListMetric(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{metric.COSINE, metric.MaxSimCosine},
		{metric.L2, metric.MaxSimL2},
		{metric.IP, metric.MaxSimIP},
		{metric.HAMMING, metric.MaxSimHamming},
		{metric.JACCARD, metric.MaxSimJaccard},
		// case insensitive
		{"cosine", metric.MaxSimCosine},
		{"ip", metric.MaxSimIP},
		{"l2", metric.MaxSimL2},
		// already EmbList metric - pass through
		{metric.MaxSimIP, metric.MaxSimIP},
		{metric.MaxSim, metric.MaxSim},
		// unknown metric - pass through
		{"UNKNOWN", "UNKNOWN"},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			assert.Equal(t, tt.expected, mapVectorMetricToEmbListMetric(tt.input))
		})
	}
}

func newPrimaryKeyIndexTask(t *testing.T, field *schemapb.FieldSchema, extra ...*commonpb.KeyValuePair) *CreateIndexTask {
	schema := &schemapb.CollectionSchema{
		Name: "pk_index_test",
		Fields: []*schemapb.FieldSchema{
			field,
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
		},
	}
	mockCache := NewMockCache(t)
	mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(UniqueID(1), nil).Maybe()
	mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(mustNewSchemaInfo(schema), nil).Maybe()
	mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{}, nil).Maybe()
	return &CreateIndexTask{
		baseTask: baseTask{MetaCache: mockCache},
		ctx:      context.Background(),
		req: &milvuspb.CreateIndexRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateIndex},
			CollectionName: "pk_index_test",
			FieldName:      field.GetName(),
			ExtraParams: append([]*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
				{Key: common.IndexUniqueKey, Value: "true"},
			}, extra...),
		},
	}
}

func newCustomIndexTask(t *testing.T, field *schemapb.FieldSchema, extra ...*commonpb.KeyValuePair) *CreateIndexTask {
	schema := &schemapb.CollectionSchema{Name: "pk_index_test", Fields: []*schemapb.FieldSchema{field}}
	mockCache := NewMockCache(t)
	mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(int64(1), nil).Maybe()
	mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(mustNewSchemaInfo(schema), nil).Maybe()
	mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{}, nil).Maybe()
	return &CreateIndexTask{
		baseTask: baseTask{MetaCache: mockCache},
		ctx:      context.Background(),
		req: &milvuspb.CreateIndexRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateIndex},
			CollectionName: "pk_index_test",
			FieldName:      field.GetName(),
			ExtraParams:    extra,
		},
	}
}

func TestCreateIndexTask_PrimaryKeyIndex(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}

	t.Run("switch off", func(t *testing.T) {
		params.Save(params.StreamingCfg.PKIndexEnabled.Key, "false")
		defer params.Reset(params.StreamingCfg.PKIndexEnabled.Key)
		cit := newPrimaryKeyIndexTask(t, pk)
		err := cit.PreExecute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	params.Save(params.StreamingCfg.PKIndexEnabled.Key, "true")
	defer params.Reset(params.StreamingCfg.PKIndexEnabled.Key)

	t.Run("scalar auto index keeps the index type", func(t *testing.T) {
		params.Save(params.AutoIndexConfig.ScalarAutoIndexEnable.Key, "true")
		defer params.Reset(params.AutoIndexConfig.ScalarAutoIndexEnable.Key)
		cit := newPrimaryKeyIndexTask(t, pk)
		assert.NoError(t, cit.PreExecute(context.Background()))
		assert.False(t, cit.isAutoIndex)
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			{Key: common.IndexUniqueKey, Value: "true"},
		}, cit.newIndexParams)
	})

	t.Run("json params unique true and uppercase TRUE canonicalized", func(t *testing.T) {
		cit := newCustomIndexTask(t, pk,
			&commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			&commonpb.KeyValuePair{Key: common.ParamsKey, Value: `{"unique": true}`},
		)
		assert.NoError(t, cit.PreExecute(context.Background()))
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			{Key: common.IndexUniqueKey, Value: "true"},
		}, cit.newIndexParams)

		citUpper := newCustomIndexTask(t, pk,
			&commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			&commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "TRUE"},
		)
		assert.NoError(t, citUpper.PreExecute(context.Background()))
		assert.ElementsMatch(t, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			{Key: common.IndexUniqueKey, Value: "true"},
		}, citUpper.newIndexParams)
	})

	t.Run("unique missing, false, or invalid rejected", func(t *testing.T) {
		citMissing := newCustomIndexTask(t, pk,
			&commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
		)
		assert.ErrorIs(t, citMissing.PreExecute(context.Background()), merr.ErrParameterInvalid)

		citFalse := newCustomIndexTask(t, pk,
			&commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			&commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "false"},
		)
		assert.ErrorIs(t, citFalse.PreExecute(context.Background()), merr.ErrParameterInvalid)

		citJSONFalse := newCustomIndexTask(t, pk,
			&commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			&commonpb.KeyValuePair{Key: common.ParamsKey, Value: `{"unique": false}`},
		)
		assert.ErrorIs(t, citJSONFalse.PreExecute(context.Background()), merr.ErrParameterInvalid)

		citInvalid := newCustomIndexTask(t, pk,
			&commonpb.KeyValuePair{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
			&commonpb.KeyValuePair{Key: common.IndexUniqueKey, Value: "not_a_bool"},
		)
		assert.ErrorIs(t, citInvalid.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("non-KV index types reject unique param", func(t *testing.T) {
		vecField := &schemapb.FieldSchema{
			FieldID:    101,
			Name:       "vec",
			DataType:   schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		}
		for _, tc := range []struct {
			name   string
			field  *schemapb.FieldSchema
			params []*commonpb.KeyValuePair
		}{
			{
				name:  "INVERTED with unique=true",
				field: pk,
				params: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
			},
			{
				name:  "STL_SORT with unique=false",
				field: pk,
				params: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: indexparamcheck.IndexSTLSORT},
					{Key: common.IndexUniqueKey, Value: "false"},
				},
			},
			{
				name:  "omitted index_type with unique=true",
				field: pk,
				params: []*commonpb.KeyValuePair{
					{Key: common.IndexUniqueKey, Value: "true"},
				},
			},
			{
				name:  "HNSW with unique=true",
				field: vecField,
				params: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "HNSW"},
					{Key: common.MetricTypeKey, Value: "L2"},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cit := newCustomIndexTask(t, tc.field, tc.params...)
				assert.ErrorIs(t, cit.PreExecute(context.Background()), merr.ErrParameterInvalid)
			})
		}
	})

	t.Run("varchar primary key", func(t *testing.T) {
		cit := newPrimaryKeyIndexTask(t, &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}})
		assert.NoError(t, cit.PreExecute(context.Background()))
	})

	t.Run("not the primary key", func(t *testing.T) {
		cit := newPrimaryKeyIndexTask(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
		assert.ErrorIs(t, cit.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("vector field rejected even with cloud auto index enabled", func(t *testing.T) {
		params.Save(params.AutoIndexConfig.Enable.Key, "true")
		defer params.Reset(params.AutoIndexConfig.Enable.Key)
		vecField := &schemapb.FieldSchema{
			FieldID:    100,
			Name:       "target_vec",
			DataType:   schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		}
		cit := newPrimaryKeyIndexTask(t, vecField)
		err := cit.PreExecute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "primary key field")
	})

	t.Run("autoID primary key", func(t *testing.T) {
		cit := newPrimaryKeyIndexTask(t, &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64})
		assert.ErrorIs(t, cit.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("mmap enabled or disabled rejected", func(t *testing.T) {
		citTrue := newPrimaryKeyIndexTask(t, pk, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: "true"})
		assert.ErrorIs(t, citTrue.PreExecute(context.Background()), merr.ErrParameterInvalid)

		citFalse := newPrimaryKeyIndexTask(t, pk, &commonpb.KeyValuePair{Key: common.MmapEnabledKey, Value: "false"})
		assert.ErrorIs(t, citFalse.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("visible rejected", func(t *testing.T) {
		citTrue := newPrimaryKeyIndexTask(t, pk, &commonpb.KeyValuePair{Key: common.IndexVisibleKey, Value: "true"})
		assert.ErrorIs(t, citTrue.PreExecute(context.Background()), merr.ErrParameterInvalid)

		citFalse := newPrimaryKeyIndexTask(t, pk, &commonpb.KeyValuePair{Key: common.IndexVisibleKey, Value: "false"})
		assert.ErrorIs(t, citFalse.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("extra index param", func(t *testing.T) {
		cit := newPrimaryKeyIndexTask(t, pk, &commonpb.KeyValuePair{Key: "foo", Value: "bar"})
		assert.ErrorIs(t, cit.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})
}

func TestFieldIndexIDByFieldSkipsPKIndex(t *testing.T) {
	infos := []*indexpb.IndexInfo{
		{
			FieldID: 100,
			IndexID: 10,
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: common.KVIndexType},
				{Key: common.IndexUniqueKey, Value: "true"},
			},
		},
		{
			FieldID:     101,
			IndexID:     20,
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
		},
	}
	assert.Equal(t, map[int64]int64{101: 20}, fieldIndexIDByField(infos))
}
