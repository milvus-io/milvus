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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAlterCollectionFieldTaskClusteringKey(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	paramtable.Init()

	qc := NewMixCoordMock()
	cache, err := initMetaCache(context.Background(), qc)
	require.NoError(t, err)

	collectionName := "test_alter_field_clustering_key"
	schema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "category", DataType: schemapb.DataType_Int64},
			{
				FieldID:    102,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
			{
				FieldID:     103,
				Name:        "tags",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64,
				TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
			},
		},
	}
	schemaBytes, err := proto.Marshal(schema)
	require.NoError(t, err)
	_, err = qc.CreateCollection(context.Background(), &milvuspb.CreateCollectionRequest{
		Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection, MsgID: 1, Timestamp: 1},
		CollectionName: collectionName,
		Schema:         schemaBytes,
		ShardsNum:      1,
	})
	require.NoError(t, err)

	runPreExecute := func(fieldName string, props []*commonpb.KeyValuePair, deleteKeys ...string) (*AlterCollectionFieldTask, error) {
		task := &AlterCollectionFieldTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: collectionName,
				FieldName:      fieldName,
				Properties:     props,
				DeleteKeys:     deleteKeys,
			},
			mixCoord: qc,
		}
		return task, task.PreExecute(context.Background())
	}

	task, err := runPreExecute("vec", []*commonpb.KeyValuePair{{Key: common.FieldIsClusteringKey, Value: "True"}})
	require.NoError(t, err)
	require.Equal(t, "True", funcutil.KeyValuePair2Map(task.GetProperties())[common.IsClusteringKey])

	_, err = runPreExecute("vec", []*commonpb.KeyValuePair{{Key: common.IsClusteringKey, Value: "false"}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	_, err = runPreExecute("vec", []*commonpb.KeyValuePair{{Key: common.IsClusteringKey, Value: "not_bool"}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	_, err = runPreExecute("vec", nil, common.IsClusteringKey)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	_, err = runPreExecute("id", []*commonpb.KeyValuePair{{Key: common.IsClusteringKey, Value: "true"}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	_, err = runPreExecute("tags", []*commonpb.KeyValuePair{{Key: common.IsClusteringKey, Value: "true"}})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestCreateIndexTaskClusteringProjectionValidation(t *testing.T) {
	paramtable.Init()

	schema := &schemapb.CollectionSchema{
		Name: "products",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "category_id", DataType: schemapb.DataType_Int64},
			{FieldID: 102, Name: "price", DataType: schemapb.DataType_Double},
			{
				FieldID:    103,
				Name:       "text_vector",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
			{FieldID: 104, Name: "doc_json", DataType: schemapb.DataType_JSON},
		},
	}

	newTask := func(field *schemapb.FieldSchema, extra []*commonpb.KeyValuePair) *CreateIndexTask {
		return &CreateIndexTask{
			req: &milvuspb.CreateIndexRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: schema.Name,
				FieldName:      field.Name,
				IndexName:      field.Name + "_idx",
				ExtraParams:    extra,
			},
			collectionID:     1,
			collectionSchema: schema,
			fieldSchema:      field,
		}
	}

	vecField := schema.Fields[3]

	t.Run("without clustering keeps normal HNSW params", func(t *testing.T) {
		task := newTask(vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
			{Key: common.ParamsKey, Value: `{"M":16,"efConstruction":200}`},
		})
		require.NoError(t, task.parseIndexParams(context.Background()))
		_, exists := funcutil.KeyValuePair2Map(task.newIndexParams)[common.ClusteringExtraParamKey]
		require.False(t, exists)
	})

	t.Run("valid projection fields stripped and returns ErrServiceUnimplemented", func(t *testing.T) {
		task := newTask(vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
			{Key: common.ParamsKey, Value: `{"M":16,"efConstruction":200}`},
			{Key: common.ClusteringExtraParamKey, Value: `{"projection_fields":["id","text_vector","category_id","price"]}`},
		})
		err := task.parseIndexParams(context.Background())
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		_, inExtra := funcutil.KeyValuePair2Map(task.newExtraParams)[common.ClusteringExtraParamKey]
		require.False(t, inExtra)
	})

	t.Run("valid projection nested inside params JSON is stripped and returns ErrServiceUnimplemented", func(t *testing.T) {
		task := newTask(vecField, []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
			{Key: common.MetricTypeKey, Value: "COSINE"},
			{Key: common.ParamsKey, Value: `{"M":16,"efConstruction":200,"clustering":{"projection_fields":["id","text_vector"]}}`},
		})
		err := task.parseIndexParams(context.Background())
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	})

	invalidCases := []struct {
		name       string
		field      *schemapb.FieldSchema
		indexType  string
		clustering string
	}{
		{
			name:       "malformed json",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{bad`,
		},
		{
			name:       "unknown key in clustering spec",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{"projection_fields":["id","text_vector"],"unexpected":true}`,
		},
		{
			name:       "empty projection fields",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{"projection_fields":[]}`,
		},
		{
			name:       "missing primary key",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{"projection_fields":["text_vector","category_id"]}`,
		},
		{
			name:       "missing indexed field",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{"projection_fields":["id","category_id"]}`,
		},
		{
			name:       "unknown schema field",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{"projection_fields":["id","text_vector","non_existent"]}`,
		},
		{
			name:       "duplicate projection field",
			field:      vecField,
			indexType:  "HNSW",
			clustering: `{"projection_fields":["id","text_vector","id"]}`,
		},
		{
			name:       "FLAT vector index rejected",
			field:      vecField,
			indexType:  "FLAT",
			clustering: `{"projection_fields":["id","text_vector"]}`,
		},
		{
			name:       "unsupported JSON field rejected",
			field:      schema.Fields[4],
			indexType:  "INVERTED",
			clustering: `{"projection_fields":["id","doc_json"]}`,
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			extra := []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: tc.indexType},
				{Key: common.ClusteringExtraParamKey, Value: tc.clustering},
			}
			if tc.field.DataType == schemapb.DataType_FloatVector {
				extra = append(extra, &commonpb.KeyValuePair{Key: common.MetricTypeKey, Value: "COSINE"})
				if tc.indexType == "HNSW" {
					extra = append(extra, &commonpb.KeyValuePair{Key: common.ParamsKey, Value: `{"M":16,"efConstruction":200}`})
				}
			}
			task := newTask(tc.field, extra)
			require.ErrorIs(t, task.parseIndexParams(context.Background()), merr.ErrParameterInvalid)
		})
	}

	t.Run("vector clustering key requires explicit user metric_type even with AutoIndex", func(t *testing.T) {
		ckVecField := &schemapb.FieldSchema{
			FieldID:         103,
			Name:            "text_vector",
			DataType:        schemapb.DataType_FloatVector,
			IsClusteringKey: true,
			TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
		}
		ckSchema := proto.Clone(schema).(*schemapb.CollectionSchema)
		ckSchema.Fields[3] = ckVecField

		for _, autoEnable := range []string{"false", "true"} {
			old := paramtable.Get().AutoIndexConfig.Enable.SwapTempValue(autoEnable)
			for _, extra := range [][]*commonpb.KeyValuePair{
				nil,
				{{Key: common.IndexTypeKey, Value: AutoIndexName}},
				{{Key: common.IndexTypeKey, Value: "HNSW"}, {Key: common.ParamsKey, Value: `{"M":16,"efConstruction":200}`}},
			} {
				task := &CreateIndexTask{
					req: &milvuspb.CreateIndexRequest{
						Base:           &commonpb.MsgBase{},
						CollectionName: ckSchema.Name,
						FieldName:      ckVecField.Name,
						IndexName:      "ck_vec_idx",
						ExtraParams:    extra,
					},
					collectionID:     1,
					collectionSchema: ckSchema,
					fieldSchema:      ckVecField,
				}
				err := task.parseIndexParams(context.Background())
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "metric type not set for vector index")
			}
			// Explicit metric_type with AUTOINDEX succeeds.
			okTask := &CreateIndexTask{
				req: &milvuspb.CreateIndexRequest{
					Base:           &commonpb.MsgBase{},
					CollectionName: ckSchema.Name,
					FieldName:      ckVecField.Name,
					IndexName:      "ck_vec_idx",
					ExtraParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: AutoIndexName},
						{Key: common.MetricTypeKey, Value: "IP"},
					},
				},
				collectionID:     1,
				collectionSchema: ckSchema,
				fieldSchema:      ckVecField,
			}
			require.NoError(t, okTask.parseIndexParams(context.Background()))
			paramtable.Get().AutoIndexConfig.Enable.SwapTempValue(old)
		}
	})
}
