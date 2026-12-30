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

package schemautil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

func TestSchemaInfo_MapFieldID_RegularAndStructArrayFields(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "struct_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 102,
				Name:    "docs",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 103, Name: "docs[title]", DataType: schemapb.DataType_VarChar},
					{FieldID: 104, Name: "docs[emb]", DataType: schemapb.DataType_FloatVector},
				},
			},
		},
	}

	info, err := NewSchemaInfo(schema)
	require.NoError(t, err)
	require.Nil(t, info.multiAnalyzerFieldMap, "collections without BM25 multi-analyzer fields must not allocate multiAnalyzerFieldMap")

	id, ok := info.MapFieldID("pk")
	require.True(t, ok)
	require.Equal(t, int64(100), id)

	id, ok = info.MapFieldID("vec")
	require.True(t, ok)
	require.Equal(t, int64(101), id)

	id, ok = info.MapFieldID("docs")
	require.True(t, ok)
	require.Equal(t, int64(102), id)

	id, ok = info.MapFieldID("docs[title]")
	require.True(t, ok)
	require.Equal(t, int64(103), id)

	id, ok = info.MapFieldID("docs[emb]")
	require.True(t, ok)
	require.Equal(t, int64(104), id)

	id, ok = info.MapFieldID("nonexistent")
	require.False(t, ok)
	require.Zero(t, id)

	var nilInfo *SchemaInfo
	id, ok = nilInfo.MapFieldID("pk")
	require.False(t, ok)
	require.Zero(t, id)
}

func TestSchemaInfo_MultiAnalyzerFieldMap(t *testing.T) {
	t.Run("valid bm25 multi analyzer precomputed", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "bm25_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "lang", DataType: schemapb.DataType_VarChar},
				{
					FieldID:  102,
					Name:     "text",
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.EnableAnalyzerKey, Value: "true"},
						{Key: "multi_analyzer_params", Value: `{"by_field":"lang","analyzers":{"english":{"type":"english"}}}`},
					},
				},
				{FieldID: 103, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "bm25_fn",
					Type:             schemapb.FunctionType_BM25,
					InputFieldIds:    []int64{102},
					InputFieldNames:  []string{"text"},
					OutputFieldIds:   []int64{103},
					OutputFieldNames: []string{"sparse"},
				},
			},
		}

		info, err := NewSchemaInfo(schema)
		require.NoError(t, err)
		require.NotNil(t, info.multiAnalyzerFieldMap)
		require.Equal(t, map[int64]int64{102: 101}, info.multiAnalyzerFieldMap)

		got, err := info.GetMultiAnalyzerNameFieldID(102)
		require.NoError(t, err)
		require.Equal(t, int64(101), got)

		got, err = info.GetMultiAnalyzerNameFieldID(100)
		require.NoError(t, err)
		require.Zero(t, got)

		_, err = info.GetMultiAnalyzerNameFieldID(999)
		require.Error(t, err)
	})

	t.Run("malformed multi analyzer params reported lazily", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "bad_bm25_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID:  102,
					Name:     "text",
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.EnableAnalyzerKey, Value: "true"},
						{Key: "multi_analyzer_params", Value: `{"analyzers":{}}`},
					},
				},
				{FieldID: 103, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "bm25_fn",
					Type:             schemapb.FunctionType_BM25,
					InputFieldIds:    []int64{102},
					InputFieldNames:  []string{"text"},
					OutputFieldIds:   []int64{103},
					OutputFieldNames: []string{"sparse"},
				},
			},
		}

		info, err := NewSchemaInfo(schema)
		require.NoError(t, err)
		require.Nil(t, info.multiAnalyzerFieldMap)

		_, err = info.GetMultiAnalyzerNameFieldID(102)
		require.Error(t, err)
	})
}
