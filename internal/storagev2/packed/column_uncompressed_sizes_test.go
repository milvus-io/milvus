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

package packed

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
)

func TestLoadManifestColumnUncompressedSizes(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	base := filepath.Join(cfg.RootPath, "segment")
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "100", Type: arrow.PrimitiveTypes.Int64},
		{Name: "source_text", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	builder.Field(1).(*array.StringBuilder).AppendValues([]string{"xy", "", "p"}, []bool{true, false, true})
	record := builder.NewRecord()
	defer record.Release()
	pointer := MarshalManifestPath(base, ManifestEarliest)
	for range 2 {
		writer, err := NewFFIPackedWriter(base, schema, []storagecommon.ColumnGroup{
			{Columns: []int{0}}, {Columns: []int{1}},
		}, cfg, nil, map[string]string{PropertyWriterSchemaBasedFormats: "parquet,vortex"})
		require.NoError(t, err)
		require.NoError(t, writer.WriteRecordBatch(record))
		out, err := writer.Close()
		require.NoError(t, err)
		defer out.Destroy()
		pointer, err = CommitManifestUpdates(pointer, cfg, &ManifestUpdates{NewFiles: out})
		require.NoError(t, err)
	}

	manifest, err := OpenLoadManifest(t.Context(), pointer, cfg)
	require.NoError(t, err)
	t.Cleanup(manifest.Close)
	object, err := ManifestFilePath(pointer)
	require.NoError(t, err)
	require.NoError(t, os.Rename(object, object+".moved"))
	collection := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id"},
		{FieldID: 101, Name: "text", ExternalField: "source_text"},
		{FieldID: 102, Name: "alias", ExternalField: "source_text"},
		{FieldID: 103, Name: "source_text"},
	}}
	require.Empty(t, manifest.FieldUncompressedSizes(collection, 3))
	sizes := manifest.FieldUncompressedSizes(collection, 6)
	manifest.Close()
	// The Go builder supplies a validity buffer for both columns. Each file
	// has 1 + 3*8 int64 bytes and 1 + 4*4 + 3 string bytes.
	require.Equal(t, map[int64]uint64{100: 50, 101: 40, 102: 40}, sizes)
}

func TestColumnUncompressedSizesCoverage(t *testing.T) {
	file := func(path string, start, end int64, raw string) ColumnGroupFileEntry {
		return ColumnGroupFileEntry{
			Path: path, StartIndex: start, EndIndex: end,
			Properties: map[string]string{columnUncompressedSizesProperty: raw},
		}
	}
	group := func(column string, files ...ColumnGroupFileEntry) ColumnGroupEntry {
		return ColumnGroupEntry{Columns: []string{column}, Files: files}
	}
	groups := []ColumnGroupEntry{
		{
			Columns: []string{"known_zero", "100", "partial", "overflow", "invalid", "null", "quoted", "out_of_range"},
			Files: []ColumnGroupFileEntry{
				file("a", 0, 2, `{"known_zero":0,"100":11,"partial":4,"overflow":18446744073709551615,"invalid":3,"null":0,"quoted":0,"out_of_range":0}`),
				file("b", 0, 1, `{"known_zero":0,"100":7,"overflow":1,"invalid":-1,"null":null,"quoted":"0","out_of_range":18446744073709551616,"unowned":8}`),
			},
		},
		group("invalid_json", file("bad", 0, 3, `{"invalid_json":3}junk`)),
		group("short", file("short", 0, 2, `{"short":2}`)),
		group("slice", file("slice", 1, 4, `{"slice":8}`)),
		group("duplicate_path", file("repeat", 0, 1, `{"duplicate_path":3}`), file("repeat", 0, 2, `{"duplicate_path":3}`)),
		group("duplicate_group", file("one", 0, 3, `{"duplicate_group":18}`)),
		group("duplicate_group", file("two", 0, 3, `{"duplicate_group":19}`)),
	}
	require.Equal(t, map[string]uint64{"known_zero": 0, "100": 18}, columnUncompressedSizes(groups, 3))
	require.Empty(t, columnUncompressedSizes([]ColumnGroupEntry{
		group("overflow", file("all", 0, math.MaxInt64, `{"overflow":1}`), file("more", 0, 1, `{"overflow":1}`)),
	}, math.MaxInt64))
}

func TestLoadManifestColumnUncompressedSizesMixedWriters(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	base := filepath.Join(cfg.RootPath, "mixed")
	pointer, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
		ColumnGroups: []ColumnGroupEntry{
			{Columns: []string{"100"}, Format: "parquet", Files: []ColumnGroupFileEntry{
				{Path: "measured", EndIndex: 2, Properties: map[string]string{columnUncompressedSizesProperty: `{"100":16}`}},
				{Path: "legacy", EndIndex: 1, Properties: map[string]string{"file_size": "95"}},
			}},
			{Columns: []string{"101", "102", "104"}, Format: "vortex", Files: []ColumnGroupFileEntry{
				{Path: "backfill", EndIndex: 3, Properties: map[string]string{columnUncompressedSizesProperty: `{"101":0,"104":18}`}},
			}},
		},
	})
	require.NoError(t, err)
	manifest, err := OpenLoadManifest(t.Context(), pointer, cfg)
	require.NoError(t, err)
	defer manifest.Close()
	collection := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{FieldID: 100}, {FieldID: 101}, {FieldID: 102}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 103, Name: "items", Fields: []*schemapb.FieldSchema{
			{FieldID: 104, Name: "items[price]"},
		}}},
	}
	require.Equal(t, map[int64]uint64{101: 0, 104: 18}, manifest.FieldUncompressedSizes(collection, 3))
}

func TestSplitFileToFragmentsDropsWholeFileSizes(t *testing.T) {
	properties := map[string]string{columnUncompressedSizesProperty: `{"100":8}`, "file_size": "10"}
	slices := SplitFileToFragments("data", 3, 2, properties, NewFragmentIDGenerator(0))
	require.Len(t, slices, 2)
	for _, fragment := range slices {
		require.Equal(t, map[string]string{"file_size": "10"}, fragment.Properties)
	}
	whole := SplitFileToFragments("data", 3, 3, properties, NewFragmentIDGenerator(0))
	require.Len(t, whole, 1)
	require.Equal(t, `{"100":8}`, whole[0].Properties[columnUncompressedSizesProperty])
}
