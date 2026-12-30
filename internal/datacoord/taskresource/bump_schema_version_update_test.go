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

package taskresource

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBumpSchemaVersionUpdateFallback(t *testing.T) {
	paramtable.Init()
	for _, tc := range []string{"no-rows", "no-manifest", "empty-group", "unknown-group-size", "unknown-output", "partial", "missing-pk", "missing-anchor", "dropped-field"} {
		t.Run(tc, func(t *testing.T) {
			s := FixtureSchema()
			g := &datapb.ColumnGroupStatistics{FieldIds: []int64{1, 100, 101, 102}, MemorySize: 512 * MiB}
			stats := &datapb.Statistics{
				InsertBinlogSize: 512 * MiB,
				UpdateNumRows:    2 << 20,
				DeltaBinlogSize:  32 * MiB,
				LoadResource:     &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{g}},
			}
			seg := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{NumOfRows: 1 << 20, StorageVersion: 3, ManifestPath: "manifest", Stats: stats}}
			switch tc {
			case "no-rows":
				seg.NumOfRows = 0
			case "no-manifest":
				seg.ManifestPath = ""
			case "empty-group":
				g.FieldIds = nil
			case "unknown-group-size":
				g.MemorySize = 0
			case "partial":
				g.MemorySize--
			case "missing-pk":
				g.FieldIds = []int64{1, 101, 102}
			case "missing-anchor":
				g.FieldIds = g.FieldIds[1:]
			case "dropped-field":
				g.FieldIds = append(g.FieldIds, 103)
			case "unknown-output":
				s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 103, DataType: schemapb.DataType_None})
			}
			n, lookup, ok := schemaAppendSize(seg, s)
			require.False(t, ok, "incomplete inputs must fall back to rewrite")
			require.Zero(t, n)
			require.Zero(t, lookup)
			r, basis := BumpSchemaVersion(seg, s, 128*MiB)
			require.Equal(t, 128*MiB, basis)
			require.Equal(t, (128+768+32)*MiB, r.Memory, "full rewrite must include UPDATE lookup and delta payload exactly once")
		})
	}
}

func TestBumpSchemaVersionUpdateLookupBudget(t *testing.T) {
	paramtable.Init()
	schema := FixtureSchema()
	stats := &datapb.Statistics{
		InsertBinlogSize: 512 * testMiB,
		UpdateNumRows:    2 << 20,
		DeleteNumRows:    8 << 20,
		DeltaBinlogSize:  32 * testMiB,
		LoadResource:     &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{FieldIds: []int64{0, 1, 100, 101, 102}, MemorySize: 512 * testMiB}}},
	}
	segment := &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{NumOfRows: 1 << 20, StorageVersion: storage.StorageV3, ManifestPath: "manifest", Stats: stats}}
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 103, DataType: schemapb.DataType_Int64})
	r, basis := BumpSchemaVersion(segment, schema, 128*testMiB)
	require.Equal(t, 8*testMiB, basis)
	require.Equal(t, 2*ClampMemory(8*testMiB), r.Memory)
	schema.Fields[3] = &schemapb.FieldSchema{FieldID: 103, DataType: schemapb.DataType_BinaryVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}}
	schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_MinHash, InputFieldIds: []int64{102}, OutputFieldIds: []int64{103}}}
	stats.UpdateNumRows = 0
	input, lookup, ok := schemaAppendSize(segment, schema)
	require.True(t, ok)
	require.Zero(t, lookup)
	stats.UpdateNumRows = 2 << 20
	loaded, lookup, ok := schemaAppendSize(segment, schema)
	require.True(t, ok)
	require.Equal(t, input+8*testMiB, loaded)
	require.Equal(t, 800*testMiB, lookup)
	r, basis = BumpSchemaVersion(segment, schema, 128*testMiB)
	require.Equal(t, loaded, basis)
	require.Equal(t, lookup+ClampMemory(basis), r.Memory)
	g := stats.LoadResource.ColumnGroups[0]
	g.FieldIds = g.FieldIds[1:]
	loaded, _, ok = schemaAppendSize(segment, schema)
	require.True(t, ok)
	require.Equal(t, input+8*testMiB, loaded)
	g.FieldIds = append(g.FieldIds, 103)
	r, basis = BumpSchemaVersion(segment, schema, 128*testMiB)
	require.Zero(t, basis)
	require.Equal(t, ClampMemory(0), r.Memory)
}
