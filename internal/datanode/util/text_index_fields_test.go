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

package util

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func structTextIndexSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
		FieldID: 200, Name: "s", Fields: []*schemapb.FieldSchema{{
			FieldID: 201, Name: "s[text]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
			ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.EnableMatchKey, Value: "true"},
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
				{Key: common.StructSubFieldAddedKey, Value: "true"},
			},
		}, {
			FieldID: 202, Name: "s[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		}},
	}}}
}

func TestStructTextIndexSources(t *testing.T) {
	ctx := context.Background()
	schema := structTextIndexSchema()
	t.Run("known present field avoids manifest IO", func(t *testing.T) {
		read := mockey.Mock(packed.GetManifestFieldIDs).Return(nil, merr.ErrIoTooManyRequests).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV3, Manifest: "manifest",
			InsertLogs: []*datapb.FieldBinlog{{ChildFields: []int64{201}}},
		})
		require.NoError(t, err)
		require.Empty(t, missing)
		require.Zero(t, read.Times())
	})
	t.Run("manifest path emits ordered candidate siblings without manifest IO", func(t *testing.T) {
		read := mockey.Mock(packed.GetManifestFieldIDs).Return(nil, merr.ErrIoTooManyRequests).Build()
		defer read.UnPatch()
		richSchema := structTextIndexSchema()
		st := richSchema.StructArrayFields[0]
		st.Fields = []*schemapb.FieldSchema{
			st.Fields[0],
			{FieldID: 204, Name: "s[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}}},
			st.Fields[1],
			{FieldID: 203, Name: "s[native]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, ElementNullable: true},
		}
		missing, err := StructTextIndexSources(ctx, richSchema, TextIndexSource{
			StorageVersion: storage.StorageV3, Manifest: "manifest",
			InsertLogs: []*datapb.FieldBinlog{{ChildFields: []int64{202}}},
		})
		require.NoError(t, err)
		require.Zero(t, read.Times())
		require.Contains(t, missing, int64(201))
		candidates := missing[201].GetCandidateSiblingSchemas()
		require.Len(t, candidates, 3)
		require.Equal(t, []int64{203, 202, 204}, []int64{
			candidates[0].GetFieldID(), candidates[1].GetFieldID(), candidates[2].GetFieldID(),
		})
		require.NotSame(t, st.GetFields()[3], candidates[0])
	})
	t.Run("packed V2 inspects all file footers per column group", func(t *testing.T) {
		plugin := &indexcgopb.StoragePluginContext{CollectionId: 1}
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, got *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet", "third.parquet"}, paths)
			require.Equal(t, plugin, got)
			return [][]int64{{201, 202}, {201, 202}, {201, 202}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2, PluginContext: plugin,
			InsertLogs: []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}, {LogPath: "third.parquet"}}}},
		})
		require.NoError(t, err)
		require.Empty(t, missing)
		require.EqualValues(t, 1, read.Times())
	})
	t.Run("packed V2 missing child picks sibling from column group footers", func(t *testing.T) {
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
			return [][]int64{{202}, {202}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
		})
		require.NoError(t, err)
		require.Contains(t, missing, int64(201))
		require.Equal(t, int64(202), missing[201].GetSiblingFieldSchema().GetFieldID())
		require.EqualValues(t, 1, read.Times())
	})
	t.Run("packed V2 rejects struct text child present in only later files", func(t *testing.T) {
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
			return [][]int64{{202}, {201, 202}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, missing)
	})
	t.Run("packed V2 rejects struct text child missing from later files", func(t *testing.T) {
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
			return [][]int64{{201, 202}, {202}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, missing)
	})
	t.Run("packed V2 allows top-level non-struct field in subset of files", func(t *testing.T) {
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
			return [][]int64{{202}, {202, 105}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
		})
		require.NoError(t, err)
		require.Contains(t, missing, int64(201))
		require.Equal(t, int64(202), missing[201].GetSiblingFieldSchema().GetFieldID())
	})
	t.Run("packed V2 ignores partial sub-field of unrelated non-text struct", func(t *testing.T) {
		multiStructSchema := structTextIndexSchema()
		multiStructSchema.StructArrayFields = append(multiStructSchema.StructArrayFields, &schemapb.StructArrayFieldSchema{
			FieldID: 300,
			Name:    "other",
			Fields: []*schemapb.FieldSchema{{
				FieldID: 301, Name: "other[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			}},
		})
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
			return [][]int64{{202}, {202, 301}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, multiStructSchema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
		})
		require.NoError(t, err)
		require.Contains(t, missing, int64(201))
		require.Equal(t, int64(202), missing[201].GetSiblingFieldSchema().GetFieldID())
	})
	t.Run("packed V2 rejects mismatched footer count or empty file inventory", func(t *testing.T) {
		for _, inventories := range [][][]int64{{{202}}, {{202}, {}}} {
			read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
				require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
				return inventories, nil
			}).Build()
			missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
				StorageVersion: storage.StorageV2,
				InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
			})
			read.UnPatch()
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Nil(t, missing)
		}
	})
	t.Run("packed V2 rejects uniform field whose column position shifts across files", func(t *testing.T) {
		for _, inventories := range [][][]int64{
			{{201, 202}, {105, 201, 202}},
			{{105, 202}, {202}},
		} {
			read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
				require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
				return inventories, nil
			}).Build()
			missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
				StorageVersion: storage.StorageV2,
				InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
			})
			read.UnPatch()
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.ErrorContains(t, err, "second.parquet")
			require.Nil(t, missing)
		}
	})
	t.Run("packed V2 rejects duplicate field ID within one file", func(t *testing.T) {
		read := mockey.Mock(packed.GetPackedFileFieldIDs).To(func(paths []string, _ *indexpb.StorageConfig, _ *indexcgopb.StoragePluginContext) ([][]int64, error) {
			require.Equal(t, []string{"first.parquet", "second.parquet"}, paths)
			return [][]int64{{201, 201}, {201}}, nil
		}).Build()
		defer read.UnPatch()
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogPath: "first.parquet"}, {LogPath: "second.parquet"}}}},
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.ErrorContains(t, err, "first.parquet")
		require.ErrorContains(t, err, "duplicate field 201")
		require.Nil(t, missing)
	})
	t.Run("no physical inventory is an error", func(t *testing.T) {
		missing, err := StructTextIndexSources(ctx, schema, TextIndexSource{StorageVersion: storage.StorageV2})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, missing)
	})
	t.Run("ordinary varchar does not inspect physical inventory", func(t *testing.T) {
		missing, err := StructTextIndexSources(ctx, &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			FieldID: 201, DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EnableMatchKey, Value: "true"}},
		}}}, TextIndexSource{})
		require.NoError(t, err)
		require.Empty(t, missing)
	})
	t.Run("absent whole struct in manifest gets empty candidate list", func(t *testing.T) {
		singleFieldSchema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200, Name: "s", Fields: []*schemapb.FieldSchema{schema.GetStructArrayFields()[0].GetFields()[0]},
		}}}
		inputs, err := StructTextIndexSources(ctx, singleFieldSchema, TextIndexSource{StorageVersion: storage.StorageV3, Manifest: "manifest"})
		require.NoError(t, err)
		require.Contains(t, inputs, int64(201))
		require.NotNil(t, inputs[201])
		require.Nil(t, inputs[201].GetSiblingFieldSchema())
		require.Empty(t, inputs[201].GetCandidateSiblingSchemas())
	})
	t.Run("legacy sibling files retain the source paths", func(t *testing.T) {
		inputs, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV1,
			InsertLogs:     []*datapb.FieldBinlog{{FieldID: 202, Binlogs: []*datapb.Binlog{{LogPath: "source/sibling.parquet"}}}},
		})
		require.NoError(t, err)
		require.Equal(t, int64(202), inputs[201].GetSiblingFieldSchema().GetFieldID())
		require.Equal(t, []string{"source/sibling.parquet"}, inputs[201].GetSiblingInsertFiles())
	})
	t.Run("a stored sibling without files cannot become an empty struct", func(t *testing.T) {
		inputs, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV1, InsertLogs: []*datapb.FieldBinlog{{FieldID: 202}},
		})
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, inputs)
	})
	t.Run("prefer scalar shape input even when a vector sibling is first", func(t *testing.T) {
		schema := structTextIndexSchema()
		st := schema.StructArrayFields[0]
		st.Fields = []*schemapb.FieldSchema{st.Fields[0], {
			FieldID: 203, Name: "s[vec]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
		}, st.Fields[1]}
		inputs, err := StructTextIndexSources(ctx, schema, TextIndexSource{
			StorageVersion: storage.StorageV2,
			InsertLogs:     []*datapb.FieldBinlog{{ChildFields: []int64{202, 203}, Binlogs: []*datapb.Binlog{{LogPath: "physical.parquet"}}}},
		})
		require.NoError(t, err)
		require.Equal(t, int64(202), inputs[201].GetSiblingFieldSchema().GetFieldID())
	})
}
