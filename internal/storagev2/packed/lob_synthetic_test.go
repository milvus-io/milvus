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
		// v10 refuses to commit conflicting totals. Exercise the reader's
		// per-field fallback with a synthetic conflicting pair.
		conflict := lobs[1]
		conflict.TotalBytes++
		withSyntheticLoonManifest(groups, []LobFileInfo{lobs[0], conflict}, syntheticLobOptions{}, func(m *LoadManifest) {
			sizes, complete := m.FieldUncompressedSizes(schema, 3)
			require.True(t, complete)
			require.Equal(t, map[int64]uint64{100: 24, 102: 48, 103: 36, 104: 0}, sizes)
		})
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
