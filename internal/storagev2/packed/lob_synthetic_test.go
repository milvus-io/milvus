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

//go:build test
// +build test

package packed

import (
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestSyntheticLoonManifestLobProjectionAndFieldSizes(t *testing.T) {
	t.Run("manifestLobFiles reads total_bytes and properties defensively", func(t *testing.T) {
		input := []LobFileInfo{
			{
				Path:          "lobs/101/_data/a.vortex",
				FieldID:       101,
				TotalRows:     10,
				ValidRows:     7,
				FileSizeBytes: 4096,
				TotalBytes:    131072,
				Properties:    map[string]string{"codec": "zstd", "special": "k=v\n\"q\""},
			},
			{
				Path:          "lobs/101/_data/no_props.vortex",
				FieldID:       101,
				TotalRows:     2,
				ValidRows:     2,
				FileSizeBytes: 512,
				TotalBytes:    4096,
			},
			{
				FieldID:       102,
				TotalRows:     1,
				ValidRows:     1,
				FileSizeBytes: 256,
				TotalBytes:    1024,
			},
			{
				Path:          "lobs/103/_data/nil_prop_arrays.vortex",
				FieldID:       103,
				TotalRows:     1,
				ValidRows:     1,
				FileSizeBytes: 128,
				TotalBytes:    2048,
			},
			{
				Path:          "lobs/104/_data/only_nil_prop.vortex",
				FieldID:       104,
				TotalRows:     1,
				ValidRows:     1,
				FileSizeBytes: 128,
				TotalBytes:    3072,
			},
		}
		var got []LobFileInfo
		withSyntheticLoonManifest(nil, input, syntheticLobOptions{
			nilPathAt:          map[int]bool{2: true},
			nilPropArraysAt:    map[int]bool{3: true},
			injectNilPropEntry: map[int]bool{0: true, 4: true},
		}, func(m *LoadManifest) {
			got = manifestLobFiles(m.native)
		})
		require.Equal(t, input, got)
	})

	t.Run("FieldUncompressedSizes from C LoonManifest handles corrupt array and lob accounting", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text_reuse", DataType: schemapb.DataType_Text},
			{FieldID: 102, Name: "text_legacy", DataType: schemapb.DataType_Text},
			{FieldID: 103, Name: "text_nil_path", DataType: schemapb.DataType_Text},
			{FieldID: 104, Name: "added_nullable", DataType: schemapb.DataType_Int64, Nullable: true},
		}}
		groups := []ColumnGroupEntry{{
			Columns: []string{"100", "101", "102", "103"}, Format: "parquet",
			Files: []ColumnGroupFileEntry{{
				Path: "data.parquet", EndIndex: 3,
				Properties: map[string]string{columnUncompressedSizesProperty: `{"100":24,"101":72,"102":48,"103":36}`},
			}},
		}}

		withSyntheticLoonManifest(groups, nil, syntheticLobOptions{corruptLobArray: true}, func(m *LoadManifest) {
			sizes, complete := m.FieldUncompressedSizes(schema, 3)
			require.Nil(t, sizes)
			require.False(t, complete)
		})

		lobs := []LobFileInfo{
			{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 2, FileSizeBytes: 4000, TotalBytes: 100000, Properties: map[string]string{"ignored": "true"}},
			{Path: "lobs/101/_data/f1.vortex", FieldID: 101, TotalRows: 10, ValidRows: 1, FileSizeBytes: 4000, TotalBytes: 100000},
			{Path: "lobs/101/_data/f2.vortex", FieldID: 101, TotalRows: 5, ValidRows: 5, FileSizeBytes: 2000, TotalBytes: 50000},
			{Path: "lobs/102/_data/legacy.vortex", FieldID: 102, TotalRows: 3, ValidRows: 3, FileSizeBytes: 4096, TotalBytes: 0},
			{FieldID: 103, TotalRows: 1, ValidRows: 1, FileSizeBytes: 512, TotalBytes: 4096},
		}
		withSyntheticLoonManifest(groups, lobs, syntheticLobOptions{nilPathAt: map[int]bool{4: true}}, func(m *LoadManifest) {
			sizes, complete := m.FieldUncompressedSizes(schema, 3)
			require.True(t, complete)
			require.Equal(t, map[int64]uint64{
				100: 24,
				101: 150072,
				104: 0,
			}, sizes)
		})
	})
}

func TestLoadManifestPhysicalFileSize(t *testing.T) {
	t.Run("nil manifest or nil native handle returns zero", func(t *testing.T) {
		var nilManifest *LoadManifest
		require.Zero(t, nilManifest.PhysicalFileSize())
		require.Zero(t, (&LoadManifest{}).PhysicalFileSize())
	})

	t.Run("deduplicates column group and lob physical file sizes with max per path", func(t *testing.T) {
		groups := []ColumnGroupEntry{
			{
				Columns: []string{"100", "101"},
				Format:  "vortex",
				Files: []ColumnGroupFileEntry{
					{Path: "_data/shared.vx", StartIndex: 0, EndIndex: 5, Properties: map[string]string{"file_size": "1024"}},
					{Path: "_data/shared.vx", StartIndex: 5, EndIndex: 10, Properties: map[string]string{"file_size": "4096"}},
					{Path: "_data/shared.vx", StartIndex: 10, EndIndex: 15, Properties: map[string]string{"file_size": "0"}},
					{Path: "_data/missing.vx", StartIndex: 0, EndIndex: 5, Properties: map[string]string{"footer_size": "64"}},
					{Path: "_data/invalid.vx", StartIndex: 0, EndIndex: 5, Properties: map[string]string{"file_size": "not-a-number"}},
					{Path: "_data/negative.vx", StartIndex: 0, EndIndex: 5, Properties: map[string]string{"file_size": "-50"}},
				},
			},
			{
				Columns: []string{"102"},
				Format:  "parquet",
				Files: []ColumnGroupFileEntry{
					{Path: "_data/col102.parquet", StartIndex: 0, EndIndex: 15, Properties: map[string]string{"file_size": "2500"}},
					{Path: "", StartIndex: 0, EndIndex: 1, Properties: map[string]string{"file_size": "300"}},
				},
			},
		}
		lobs := []LobFileInfo{
			{Path: "lobs/101/_data/f1.vortex", FieldID: 101, FileSizeBytes: 2000},
			{Path: "lobs/101/_data/f1.vortex", FieldID: 101, FileSizeBytes: 5000},
			{Path: "lobs/101/_data/f2.vortex", FieldID: 101, FileSizeBytes: 0},
			{Path: "lobs/101/_data/f3.vortex", FieldID: 101, FileSizeBytes: -100},
			{FieldID: 101, FileSizeBytes: 700},
		}
		withSyntheticLoonManifest(groups, lobs, syntheticLobOptions{nilPathAt: map[int]bool{4: true}}, func(m *LoadManifest) {
			// shared.vx(max=4096) + col102.parquet(2500) + empty-path cg(300) + lobs f1(max=5000) + nil-path lob(700)
			require.EqualValues(t, 4096+2500+300+5000+700, m.PhysicalFileSize())
		})
	})

	t.Run("corrupt lob array still preserves valid column group sizes", func(t *testing.T) {
		groups := []ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "parquet",
			Files:   []ColumnGroupFileEntry{{Path: "_data/a.parquet", EndIndex: 10, Properties: map[string]string{"file_size": "8192"}}},
		}}
		withSyntheticLoonManifest(groups, nil, syntheticLobOptions{corruptLobArray: true}, func(m *LoadManifest) {
			require.EqualValues(t, 8192, m.PhysicalFileSize())
		})
	})

	t.Run("saturates on int64 overflow", func(t *testing.T) {
		groups := []ColumnGroupEntry{{
			Columns: []string{"100"},
			Format:  "parquet",
			Files: []ColumnGroupFileEntry{
				{Path: "_data/a.parquet", EndIndex: 1, Properties: map[string]string{"file_size": strconv.FormatInt(math.MaxInt64-10, 10)}},
				{Path: "_data/b.parquet", EndIndex: 1, Properties: map[string]string{"file_size": "100"}},
			},
		}}
		withSyntheticLoonManifest(groups, nil, syntheticLobOptions{}, func(m *LoadManifest) {
			require.EqualValues(t, math.MaxInt64, m.PhysicalFileSize())
		})
	})
}
