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
	"github.com/milvus-io/milvus/internal/util/schemautil"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio"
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
		{FieldID: 104, Name: "missing", ExternalField: "source_missing", Nullable: true},
	}}
	sizes, complete := manifest.FieldUncompressedSizes(collection, 3)
	require.Empty(t, sizes)
	require.False(t, complete)
	sizes, complete = manifest.FieldUncompressedSizes(collection, 6)
	manifest.Close()
	// The Go builder supplies a validity buffer for both columns. Each file
	// has 1 + 3*8 int64 bytes and 1 + 4*4 + 3 string bytes.
	require.Equal(t, map[int64]uint64{100: 50, 101: 40, 102: 40}, sizes)
	require.False(t, complete)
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
	sizes, complete := columnUncompressedSizes(groups, 3)
	require.Equal(t, map[string]uint64{"known_zero": 0, "100": 18}, sizes)
	require.False(t, complete)
	sizes, complete = columnUncompressedSizes([]ColumnGroupEntry{
		group("overflow", file("all", 0, math.MaxInt64, `{"overflow":1}`), file("more", 0, 1, `{"overflow":1}`)),
	}, math.MaxInt64)
	require.Empty(t, sizes)
	require.False(t, complete)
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
	sizes, complete := manifest.FieldUncompressedSizes(collection, 3)
	require.Equal(t, map[int64]uint64{101: 0, 104: 18}, sizes)
	require.False(t, complete)
}

func TestLoadManifestColumnUncompressedSizesForSchemaEvolution(t *testing.T) {
	child := &schemapb.FieldSchema{
		FieldID: 106, Name: "items[added]", DataType: schemapb.DataType_Array,
		ElementType: schemapb.DataType_Int64, ElementNullable: true,
	}
	schemautil.MarkAddedStructSubField(child)
	collection := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "nullable", DataType: schemapb.DataType_Int64, Nullable: true},
			{FieldID: 102, Name: "defaulted", DataType: schemapb.DataType_Int64, DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_LongData{LongData: 7},
			}},
			{FieldID: 103, Name: "required", DataType: schemapb.DataType_Int64},
			{FieldID: 104, Name: "derived", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 107, Name: "stored_nullable", DataType: schemapb.DataType_Int64, Nullable: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 109, Name: "items", Fields: []*schemapb.FieldSchema{
			{FieldID: 105, Name: "items[original]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			child,
		}}},
	}
	for _, tc := range []struct {
		name        string
		extraColumn string
		stats       string
		want        map[int64]uint64
		complete    bool
	}{
		{
			name:        "complete",
			extraColumn: "108",
			stats:       `{"100":24,"105":18,"107":25,"108":12}`,
			want:        map[int64]uint64{100: 24, 101: 0, 102: 0, 105: 18, 106: 0, 107: 25},
			complete:    true,
		},
		{
			name:        "stored nullable missing stats",
			extraColumn: "108",
			stats:       `{"100":24,"105":18,"108":12}`,
			want:        map[int64]uint64{100: 24, 105: 18},
		},
		{
			name:        "dropped column missing stats",
			extraColumn: "108",
			stats:       `{"100":24,"105":18,"107":25}`,
			want:        map[int64]uint64{100: 24, 105: 18, 107: 25},
		},
		{
			name:        "malformed column name",
			extraColumn: "0101",
			stats:       `{"100":24,"105":18,"107":25,"0101":12}`,
			want:        map[int64]uint64{100: 24, 105: 18, 107: 25},
		},
		{
			name:        "legacy manifest",
			extraColumn: "108",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := manifestTestStorageConfig(t)
			var props map[string]string
			if tc.stats != "" {
				props = map[string]string{columnUncompressedSizesProperty: tc.stats}
			}
			pointer, err := CommitManifestUpdates(MarshalManifestPath(filepath.Join(cfg.RootPath, "segment"), ManifestEarliest), cfg, &ManifestUpdates{
				ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"100", "105", "107", tc.extraColumn}, Format: "parquet",
					Files: []ColumnGroupFileEntry{{
						Path: "data", EndIndex: 3, Properties: props,
					}},
				}},
			})
			require.NoError(t, err)
			manifest, err := OpenLoadManifest(t.Context(), pointer, cfg)
			require.NoError(t, err)
			defer manifest.Close()
			sizes, complete := manifest.FieldUncompressedSizes(collection, 3)
			require.Equal(t, tc.want, sizes)
			require.Equal(t, tc.complete, complete)
		})
	}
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

func TestLobFileInfoRoundTrip(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	partitionBase := filepath.Join(cfg.RootPath, "insert_log/1/2")
	base := filepath.Join(partitionBase, "lob-roundtrip")
	pointer, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
		ColumnGroups: []ColumnGroupEntry{{
			Columns: []string{"100", "101"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 10,
				Properties: map[string]string{columnUncompressedSizesProperty: `{"100":80,"101":280}`},
			}},
		}},
	})
	require.NoError(t, err)

	input := []LobFileInfo{
		{
			Path:          filepath.Join(partitionBase, "lobs/101/_data/no_props.vortex"),
			FieldID:       101,
			TotalRows:     4,
			ValidRows:     4,
			FileSizeBytes: 1024,
			TotalBytes:    12345,
		},
		{
			Path:          filepath.Join(partitionBase, "lobs/101/_data/empty_props.vortex"),
			FieldID:       101,
			TotalRows:     2,
			ValidRows:     1,
			FileSizeBytes: 512,
			TotalBytes:    67890,
			Properties:    map[string]string{},
		},
		{
			Path:          filepath.Join(partitionBase, "lobs/101/_data/with_props.vortex"),
			FieldID:       101,
			TotalRows:     10,
			ValidRows:     7,
			FileSizeBytes: 50000,
			TotalBytes:    987654321,
			Properties: map[string]string{
				"codec":   "zstd",
				"special": "k=v\n\t\"quote\"/中文",
				"empty":   "",
			},
		},
	}
	want := []LobFileInfo{
		input[0],
		{
			Path:          input[1].Path,
			FieldID:       input[1].FieldID,
			TotalRows:     input[1].TotalRows,
			ValidRows:     input[1].ValidRows,
			FileSizeBytes: input[1].FileSizeBytes,
			TotalBytes:    input[1].TotalBytes,
		},
		input[2],
	}

	pointer, err = AddLobFilesToTransaction(pointer, cfg, input)
	require.NoError(t, err)

	gotSync, err := GetManifestLobFiles(pointer, cfg)
	require.NoError(t, err)
	require.Equal(t, want, gotSync)

	io := NewManifestIOContext(2)
	defer io.Close()
	gotAsync, err := GetManifestLobFilesAsync(t.Context(), io, pointer, cfg)
	require.NoError(t, err)
	require.Equal(t, want, gotAsync)

	manifest, err := OpenLoadManifest(t.Context(), pointer, cfg)
	require.NoError(t, err)
	defer manifest.Close()
	projected, err := snapshotio.ProjectNativeManifestFiles(manifest.Native(), pointer)
	require.NoError(t, err)
	require.Equal(t, want, projected.LobFiles)
}

func TestLobUncompressedSizes(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		sizes, invalid, ok := lobUncompressedSizes(nil)
		require.True(t, ok)
		require.Nil(t, sizes)
		require.Nil(t, invalid)
	})

	t.Run("multiple files and reuse_all full total_bytes", func(t *testing.T) {
		sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{
			{Path: "lob/101/a", FieldID: 101, TotalRows: 10, ValidRows: 3, FileSizeBytes: 500, TotalBytes: 10000},
			{Path: "lob/101/b", FieldID: 101, TotalRows: 5, ValidRows: 5, FileSizeBytes: 250, TotalBytes: 20000},
			{Path: "lob/102/a", FieldID: 102, TotalRows: 0, ValidRows: 0, FileSizeBytes: 0, TotalBytes: 0},
		})
		require.True(t, ok)
		require.Equal(t, map[int64]uint64{101: 30000, 102: 0}, sizes)
		require.Empty(t, invalid)
	})

	t.Run("duplicate path same field deduplicates or fails closed on conflict", func(t *testing.T) {
		sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{
			{Path: "lob/101/a", FieldID: 101, TotalRows: 10, ValidRows: 10, FileSizeBytes: 500, TotalBytes: 10000},
			{Path: "lob/101/a", FieldID: 101, TotalRows: 10, ValidRows: 4, FileSizeBytes: 500, TotalBytes: 10000},
			{Path: "lob/102/a", FieldID: 102, TotalRows: 10, ValidRows: 10, FileSizeBytes: 500, TotalBytes: 10000},
			{Path: "lob/102/a", FieldID: 102, TotalRows: 10, ValidRows: 10, FileSizeBytes: 500, TotalBytes: 20000},
			{Path: "lob/103/a", FieldID: 103, TotalRows: 10, ValidRows: 10, FileSizeBytes: 500, TotalBytes: 10000},
			{Path: "lob/103/a", FieldID: 103, TotalRows: -1, ValidRows: 10, FileSizeBytes: 500, TotalBytes: 10000},
		})
		require.True(t, ok)
		require.Equal(t, map[int64]uint64{101: 10000}, sizes)
		require.Contains(t, invalid, int64(102))
		require.Contains(t, invalid, int64(103))
		require.NotContains(t, invalid, int64(101))
	})

	t.Run("cross-field duplicate path invalidates both even if first was legacy", func(t *testing.T) {
		sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{
			{Path: "lob/shared", FieldID: 101, TotalRows: 5, ValidRows: 5, FileSizeBytes: 500, TotalBytes: 0},
			{Path: "lob/shared", FieldID: 102, TotalRows: 5, ValidRows: 5, FileSizeBytes: 500, TotalBytes: 9000},
			{Path: "lob/ok", FieldID: 103, TotalRows: 1, ValidRows: 1, FileSizeBytes: 100, TotalBytes: 500},
		})
		require.True(t, ok)
		require.Equal(t, map[int64]uint64{103: 500}, sizes)
		require.Contains(t, invalid, int64(101))
		require.Contains(t, invalid, int64(102))
	})

	t.Run("legacy zero total_bytes and negative metadata fail closed per field", func(t *testing.T) {
		sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{
			{Path: "lob/101/legacy_rows", FieldID: 101, TotalRows: 3, ValidRows: 3, FileSizeBytes: 0, TotalBytes: 0},
			{Path: "lob/102/legacy_file_size", FieldID: 102, TotalRows: 0, ValidRows: 0, FileSizeBytes: 128, TotalBytes: 0},
			{Path: "lob/103/legacy_valid_rows", FieldID: 103, TotalRows: 0, ValidRows: 1, FileSizeBytes: 0, TotalBytes: 0},
			{Path: "lob/104/neg_rows", FieldID: 104, TotalRows: -1, ValidRows: 0, FileSizeBytes: 100, TotalBytes: 1000},
			{Path: "lob/105/neg_valid", FieldID: 105, TotalRows: 1, ValidRows: -1, FileSizeBytes: 100, TotalBytes: 1000},
			{Path: "lob/106/neg_size", FieldID: 106, TotalRows: 1, ValidRows: 1, FileSizeBytes: -1, TotalBytes: 1000},
			{Path: "lob/107/neg_total", FieldID: 107, TotalRows: 1, ValidRows: 1, FileSizeBytes: 100, TotalBytes: -1},
			{Path: "", FieldID: 108, TotalRows: 1, ValidRows: 1, FileSizeBytes: 100, TotalBytes: 1000},
			{Path: "lob/109/ok", FieldID: 109, TotalRows: 2, ValidRows: 1, FileSizeBytes: 100, TotalBytes: 4096},
		})
		require.True(t, ok)
		require.Equal(t, map[int64]uint64{109: 4096}, sizes)
		for _, id := range []int64{101, 102, 103, 104, 105, 106, 107, 108} {
			require.Contains(t, invalid, id)
		}
	})

	t.Run("missing filename invalidates the entire field", func(t *testing.T) {
		for _, path := range []string{
			"", "/", ".", "..", "lobs", "partition/lobs/", "partition/lobs",
			"partition/lobs/101/_data/", "partition/lobs/.", "partition/lobs/101/..",
			"partition/tmp/../lobs",
		} {
			sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{
				{Path: "lobs/101/_data/a.vx", FieldID: 101, TotalRows: 1, ValidRows: 1, TotalBytes: 1},
				{Path: path, FieldID: 101, TotalRows: 1, ValidRows: 1, TotalBytes: 2},
				{Path: "lobs/101/_data/b.vx", FieldID: 101, TotalRows: 1, ValidRows: 1, TotalBytes: 4},
				{Path: "lobs/102/_data/lobs.vx", FieldID: 102, TotalRows: 1, ValidRows: 1, TotalBytes: 8},
			})
			require.True(t, ok, "path %q", path)
			require.Contains(t, invalid, int64(101), "path %q", path)
			require.Equal(t, map[int64]uint64{102: 8}, sizes, "path %q", path)
		}
	})

	t.Run("untrustworthy field id fails closed whole manifest", func(t *testing.T) {
		for _, entry := range []lobFileSizeEntry{
			{Path: "lob/neg", FieldID: -1, TotalRows: 1, ValidRows: 1, FileSizeBytes: 10, TotalBytes: 100},
			{Path: "", FieldID: 0, TotalRows: 1, ValidRows: 1, FileSizeBytes: 10, TotalBytes: 100},
			{Path: "partition/lobs/", FieldID: 0, TotalRows: 1, ValidRows: 1, TotalBytes: 100},
		} {
			sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{entry})
			require.False(t, ok)
			require.Nil(t, sizes)
			require.Nil(t, invalid)
		}
	})

	t.Run("uint64 overflow in lob sum and parquet plus lob sum", func(t *testing.T) {
		sizes, invalid, ok := lobUncompressedSizes([]lobFileSizeEntry{
			{Path: "lob/101/a", FieldID: 101, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: math.MaxInt64},
			{Path: "lob/101/b", FieldID: 101, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: math.MaxInt64},
			{Path: "lob/101/c", FieldID: 101, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: 2},
			{Path: "lob/102/a", FieldID: 102, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: math.MaxInt64},
			{Path: "lob/102/b", FieldID: 102, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: math.MaxInt64},
		})
		require.True(t, ok)
		require.Contains(t, invalid, int64(101))
		require.Equal(t, map[int64]uint64{102: uint64(math.MaxInt64) * 2}, sizes)

		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 102, Name: "text", DataType: schemapb.DataType_Text},
		}}
		groups := []ColumnGroupEntry{{
			Columns: []string{"100", "102"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 2,
				Properties: map[string]string{columnUncompressedSizesProperty: `{"100":16,"102":2}`},
			}},
		}}
		// 2*MaxInt64 + 2 == 2^64, which overflows uint64 by 1.
		fields, complete := fieldUncompressedSizes(schema, groups, []lobFileSizeEntry{
			{Path: "lob/102/a", FieldID: 102, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: math.MaxInt64},
			{Path: "lob/102/b", FieldID: 102, TotalRows: 1, ValidRows: 1, FileSizeBytes: 1, TotalBytes: math.MaxInt64},
		}, 2)
		require.True(t, complete)
		require.Equal(t, map[int64]uint64{100: 16}, fields)
	})

	t.Run("orphan lob entry for absent schema-evolved field blocks zero synthesis", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 102, Name: "added_text", DataType: schemapb.DataType_Text, Nullable: true},
			{FieldID: 103, Name: "added_int", DataType: schemapb.DataType_Int64, Nullable: true},
		}}
		groups := []ColumnGroupEntry{{
			Columns: []string{"100"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 2,
				Properties: map[string]string{columnUncompressedSizesProperty: `{"100":16}`},
			}},
		}}
		fields, complete := fieldUncompressedSizes(schema, groups, []lobFileSizeEntry{
			{Path: "lob/102/orphan", FieldID: 102, TotalRows: 0, ValidRows: 0, FileSizeBytes: 0, TotalBytes: 0},
		}, 2)
		require.False(t, complete)
		require.Equal(t, map[int64]uint64{100: 16}, fields)
	})
}

func TestLoadManifestFieldUncompressedSizesEmptyLobPath(t *testing.T) {
	cfg := manifestTestStorageConfig(t)
	partition := filepath.Join(cfg.RootPath, "insert_log/1/2")
	base := filepath.Join(partition, "3")
	pointer, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
		ColumnGroups: []ColumnGroupEntry{{
			Columns: []string{"100", "101", "102"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 1,
				Properties: map[string]string{columnUncompressedSizesProperty: `{"100":8,"101":72,"102":72}`},
			}},
		}},
	})
	require.NoError(t, err)
	// Pass the empty path verbatim so the native manifest reader resolves it to lobs/.
	pointer, err = AddLobFilesToTransaction(pointer, cfg, []LobFileInfo{
		{Path: "", FieldID: 101, TotalRows: 1, ValidRows: 1, TotalBytes: 4096},
		{Path: filepath.Join(partition, "lobs/102/_data/1.vx"), FieldID: 102, TotalRows: 1, ValidRows: 1, TotalBytes: 4096},
	})
	require.NoError(t, err)
	manifest, err := OpenLoadManifest(t.Context(), pointer, cfg)
	require.NoError(t, err)
	defer manifest.Close()

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text_a", DataType: schemapb.DataType_Text},
		{FieldID: 102, Name: "text_b", DataType: schemapb.DataType_Text},
	}}
	sizes, complete := manifest.FieldUncompressedSizes(schema, 1)
	require.True(t, complete)
	require.Equal(t, map[int64]uint64{100: 8, 102: 72 + 4096}, sizes)
}

func TestLoadManifestFieldUncompressedSizesWithLobFiles(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text_a", DataType: schemapb.DataType_Text},
		{FieldID: 102, Name: "text_b", DataType: schemapb.DataType_Text},
		{FieldID: 103, Name: "added_nullable", DataType: schemapb.DataType_Int64, Nullable: true},
	}}

	for _, tc := range []struct {
		name          string
		lobs          []LobFileInfo
		want          map[int64]uint64
		complete      bool
		wantCommitErr string
	}{
		{
			name:     "all inline text without lob files",
			want:     map[int64]uint64{100: 24, 101: 72, 102: 48, 103: 0},
			complete: true,
		},
		{
			name: "multiple external lob files and reuse_all holes",
			lobs: []LobFileInfo{
				{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 2, FileSizeBytes: 4000, TotalBytes: 100000},
				{Path: "lobs/101/_data/f2.vortex", FieldID: 101, TotalRows: 5, ValidRows: 5, FileSizeBytes: 2000, TotalBytes: 50000},
				{Path: "lobs/102/_data/f1.vortex", FieldID: 102, TotalRows: 3, ValidRows: 1, FileSizeBytes: 1000, TotalBytes: 20000},
			},
			want:     map[int64]uint64{100: 24, 101: 150072, 102: 20048, 103: 0},
			complete: true,
		},
		{
			name: "duplicate lob path same total_bytes deduplicated",
			lobs: []LobFileInfo{
				{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 10, FileSizeBytes: 4000, TotalBytes: 100000},
				{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 4, FileSizeBytes: 4000, TotalBytes: 100000},
			},
			want:     map[int64]uint64{100: 24, 101: 100072, 102: 48, 103: 0},
			complete: true,
		},
		{
			name: "duplicate lob path conflicting total_bytes fails closed",
			lobs: []LobFileInfo{
				{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 10, FileSizeBytes: 4000, TotalBytes: 100000},
				{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 10, FileSizeBytes: 4000, TotalBytes: 200000},
			},
			want:          map[int64]uint64{100: 24, 102: 48, 103: 0},
			complete:      true,
			wantCommitErr: "Conflicting LOB total_bytes",
		},
		{
			name: "legacy lob entry fails closed for text field only",
			lobs: []LobFileInfo{
				{Path: "lobs/101/_data/legacy.vortex", FieldID: 101, TotalRows: 3, ValidRows: 3, FileSizeBytes: 4096, TotalBytes: 0},
				{Path: "lobs/102/_data/new.vortex", FieldID: 102, TotalRows: 3, ValidRows: 3, FileSizeBytes: 4096, TotalBytes: 8192},
			},
			want:     map[int64]uint64{100: 24, 102: 8240, 103: 0},
			complete: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := manifestTestStorageConfig(t)
			partitionBase := filepath.Join(cfg.RootPath, "insert_log/1/2")
			base := filepath.Join(partitionBase, "segment")
			pointer, err := CommitManifestUpdates(MarshalManifestPath(base, ManifestEarliest), cfg, &ManifestUpdates{
				ColumnGroups: []ColumnGroupEntry{{
					Columns: []string{"100", "101", "102"}, Format: "parquet",
					Files: []ColumnGroupFileEntry{{
						Path: "data.parquet", EndIndex: 3,
						Properties: map[string]string{columnUncompressedSizesProperty: `{"100":24,"101":72,"102":48}`},
					}},
				}},
			})
			require.NoError(t, err)
			if len(tc.lobs) > 0 {
				lobs := make([]LobFileInfo, len(tc.lobs))
				for i, lob := range tc.lobs {
					lob.Path = filepath.Join(partitionBase, lob.Path)
					lobs[i] = lob
				}
				pointer, err = AddLobFilesToTransaction(pointer, cfg, lobs)
				if tc.wantCommitErr != "" {
					require.ErrorContains(t, err, tc.wantCommitErr)
					require.Empty(t, pointer)
					// Also verify read-side fail-closed handling for legacy manifests
					// that already contain conflicting LOB entries.
					groups := []ColumnGroupEntry{{
						Columns: []string{"100", "101", "102"}, Format: "parquet",
						Files: []ColumnGroupFileEntry{{
							Path: "data.parquet", EndIndex: 3,
							Properties: map[string]string{columnUncompressedSizesProperty: `{"100":24,"101":72,"102":48}`},
						}},
					}}
					withSyntheticLoonManifest(groups, lobs, syntheticLobOptions{}, func(m *LoadManifest) {
						sizes, complete := m.FieldUncompressedSizes(schema, 3)
						require.Equal(t, tc.want, sizes)
						require.Equal(t, tc.complete, complete)
					})
					return
				}
				require.NoError(t, err)
			}
			manifest, err := OpenLoadManifest(t.Context(), pointer, cfg)
			require.NoError(t, err)
			defer manifest.Close()

			sizes, complete := manifest.FieldUncompressedSizes(schema, 3)
			require.Equal(t, tc.want, sizes)
			require.Equal(t, tc.complete, complete)
		})
	}
}
