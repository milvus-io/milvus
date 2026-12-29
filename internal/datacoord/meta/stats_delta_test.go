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

package meta

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestAddStatsDelta(t *testing.T) {
	cases := []struct {
		name   string
		base   *datapb.Statistics
		delta  *datapb.Statistics
		expect *datapb.Statistics
	}{
		{
			name:   "nil delta returns base unchanged",
			base:   &datapb.Statistics{InsertBinlogSize: 100, InsertBinlogCount: 2},
			delta:  nil,
			expect: &datapb.Statistics{InsertBinlogSize: 100, InsertBinlogCount: 2},
		},
		{
			name:   "nil base adopts delta values",
			base:   nil,
			delta:  &datapb.Statistics{InsertBinlogSize: 50, InsertBinlogCount: 1, StatsBinlogSize: 7},
			expect: &datapb.Statistics{InsertBinlogSize: 50, InsertBinlogCount: 1, StatsBinlogSize: 7},
		},
		{
			name: "additive scalars accumulate",
			base: &datapb.Statistics{
				InsertBinlogSize: 1000, InsertBinlogCount: 4, StatsBinlogSize: 20,
			},
			delta: &datapb.Statistics{
				InsertBinlogSize: 300, InsertBinlogCount: 2, StatsBinlogSize: 5,
			},
			expect: &datapb.Statistics{
				InsertBinlogSize: 1300, InsertBinlogCount: 6, StatsBinlogSize: 25,
			},
		},
		{
			name: "delta and timestamp fields are never touched",
			base: &datapb.Statistics{
				InsertBinlogSize:   1000,
				DeltaBinlogSize:    77,
				DeltaBinlogCount:   3,
				DeleteNumRows:      9,
				TimestampFrom:      10,
				TimestampTo:        50,
				DeltaTimestampFrom: 11,
				DeltaTimestampTo:   49,
				TimestampQuantiles: []int64{1, 2, 3, 4, 5},
			},
			// A malformed increment carrying these fields must be ignored.
			delta: &datapb.Statistics{
				InsertBinlogSize:   1,
				DeltaBinlogSize:    999,
				DeltaBinlogCount:   999,
				DeleteNumRows:      999,
				TimestampFrom:      999,
				TimestampTo:        999,
				DeltaTimestampFrom: 999,
				DeltaTimestampTo:   999,
				TimestampQuantiles: []int64{9, 9, 9, 9, 9},
			},
			expect: &datapb.Statistics{
				InsertBinlogSize:   1001,
				DeltaBinlogSize:    77,
				DeltaBinlogCount:   3,
				DeleteNumRows:      9,
				TimestampFrom:      10,
				TimestampTo:        50,
				DeltaTimestampFrom: 11,
				DeltaTimestampTo:   49,
				TimestampQuantiles: []int64{1, 2, 3, 4, 5},
			},
		},
		{
			name: "null counts union: new field added, existing field accumulates",
			base: &datapb.Statistics{
				NullCounts: map[int64]int64{100: 0, 101: 5},
			},
			delta: &datapb.Statistics{
				NullCounts: map[int64]int64{101: 2, 102: 0},
			},
			expect: &datapb.Statistics{
				NullCounts: map[int64]int64{100: 0, 101: 7, 102: 0},
			},
		},
		{
			name:   "negative increment clamps at zero",
			base:   &datapb.Statistics{InsertBinlogSize: 10, InsertBinlogCount: 1, StatsBinlogSize: 3},
			delta:  &datapb.Statistics{InsertBinlogSize: -50, InsertBinlogCount: -9, StatsBinlogSize: -8},
			expect: &datapb.Statistics{InsertBinlogSize: 0, InsertBinlogCount: 0, StatsBinlogSize: 0},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := addFileStatsDelta(context.TODO(), 1, false, tc.base, tc.delta)
			assert.Equal(t, tc.expect.GetInsertBinlogSize(), got.GetInsertBinlogSize())
			assert.Equal(t, tc.expect.GetInsertBinlogCount(), got.GetInsertBinlogCount())
			assert.Equal(t, tc.expect.GetStatsBinlogSize(), got.GetStatsBinlogSize())
			assert.Equal(t, tc.expect.GetDeltaBinlogSize(), got.GetDeltaBinlogSize())
			assert.Equal(t, tc.expect.GetDeltaBinlogCount(), got.GetDeltaBinlogCount())
			assert.Equal(t, tc.expect.GetDeleteNumRows(), got.GetDeleteNumRows())
			assert.Equal(t, tc.expect.GetTimestampFrom(), got.GetTimestampFrom())
			assert.Equal(t, tc.expect.GetTimestampTo(), got.GetTimestampTo())
			assert.Equal(t, tc.expect.GetDeltaTimestampFrom(), got.GetDeltaTimestampFrom())
			assert.Equal(t, tc.expect.GetDeltaTimestampTo(), got.GetDeltaTimestampTo())
			assert.Equal(t, tc.expect.GetTimestampQuantiles(), got.GetTimestampQuantiles())
			assert.Equal(t, tc.expect.GetNullCounts(), got.GetNullCounts())
		})
	}
}

// TestAddStatsDeltaDoesNotAliasBase pins that the returned Statistics is
// independent of the input, so a caller mutating the result cannot corrupt
// the segment's previous state.
func TestAddStatsDeltaDoesNotAliasBase(t *testing.T) {
	base := &datapb.Statistics{
		InsertBinlogSize: 100,
		NullCounts:       map[int64]int64{100: 1},
	}
	got := addFileStatsDelta(context.TODO(), 1, false, base, &datapb.Statistics{
		InsertBinlogSize: 10,
		NullCounts:       map[int64]int64{101: 0},
	})

	got.InsertBinlogSize = 999
	got.NullCounts[100] = 999

	assert.EqualValues(t, 100, base.GetInsertBinlogSize())
	assert.EqualValues(t, 1, base.GetNullCounts()[100])
}

// TestAddStatsDeltaDoesNotAliasBaseNilDelta pins that the nil-delta
// pass-through also returns an object independent of base, not base itself
// — a caller mutating the result on this path must not corrupt the
// segment's previous state either.
func TestAddStatsDeltaDoesNotAliasBaseNilDelta(t *testing.T) {
	base := &datapb.Statistics{
		InsertBinlogSize: 100,
		NullCounts:       map[int64]int64{100: 1},
	}
	got := addFileStatsDelta(context.TODO(), 1, false, base, nil)

	got.InsertBinlogSize = 999
	got.NullCounts[100] = 999

	assert.EqualValues(t, 100, base.GetInsertBinlogSize())
	assert.EqualValues(t, 1, base.GetNullCounts()[100])
}

func TestAddStatsDeltaValidElementCounts(t *testing.T) {
	ctx := context.Background()
	base := &datapb.Statistics{
		NullCounts:         map[int64]int64{100: 0, 101: 0, 102: 0},
		ValidElementCounts: map[int64]int64{101: 5},
	}
	delta := &datapb.Statistics{
		NullCounts:         map[int64]int64{103: 0},
		ValidElementCounts: map[int64]int64{101: 2, 102: 3, 103: 4},
	}
	got := addFileStatsDelta(ctx, 1, false, base, delta)
	// 101 had a count: summed. 102 has data but no count: stays unknown.
	// 103 is a new column: its whole count.
	assert.Equal(t, map[int64]int64{101: 7, 103: 4}, got.GetValidElementCounts())
	assert.Equal(t, map[int64]int64{101: 5}, base.GetValidElementCounts())

	got = addFileStatsDelta(ctx, 1, false, nil, &datapb.Statistics{ValidElementCounts: map[int64]int64{103: 4}})
	assert.Equal(t, map[int64]int64{103: 4}, got.GetValidElementCounts())
}

func TestAddStatsDeltaMaterializedLayout(t *testing.T) {
	base := &datapb.Statistics{Formats: []string{"parquet"}, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 102, FieldIds: []int64{100}, MemorySize: 1000}}}}
	delta := &datapb.Statistics{InsertBinlogCount: 1, Formats: []string{"parquet", "vortex"}, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 102, FieldIds: []int64{102}, MemorySize: 5000}}}}
	out := addFileStatsDelta(t.Context(), 1, false, base, delta)
	assert.Equal(t, []string{"parquet", "vortex"}, out.GetFormats())
	groups := out.GetLoadResource().GetColumnGroups()
	if assert.Len(t, groups, 2) {
		assert.NotEqual(t, groups[0].GroupId, groups[1].GroupId)
		assert.Equal(t, []int64{102}, groups[0].FieldIds)
		assert.EqualValues(t, 5000, groups[0].MemorySize)
	}
	assert.Len(t, base.LoadResource.ColumnGroups, 1)
	assert.EqualValues(t, 102, delta.LoadResource.ColumnGroups[0].GroupId)
	delta.LoadResource = nil
	assert.Nil(t, addFileStatsDelta(t.Context(), 1, false, base, delta).LoadResource)
}

func TestMaterializationDeltaFromLegacyInsertLogs(t *testing.T) {
	original := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 4096, StatsBinlogSize: 128}
	result := &datapb.CompactionSegment{Stats: original, InsertLogs: []*datapb.FieldBinlog{{FieldID: 103, ChildFields: []int64{103}, Format: "parquet", Binlogs: []*datapb.Binlog{{MemorySize: 4096}}}}}
	got := materializationDelta(nil, result)
	assert.Equal(t, []string{"parquet"}, got.GetFormats())
	if assert.Len(t, got.GetLoadResource().GetColumnGroups(), 1) {
		assert.EqualValues(t, 4096, got.LoadResource.ColumnGroups[0].MemorySize)
	}
	assert.EqualValues(t, 128, got.StatsBinlogSize)
	assert.Nil(t, original.LoadResource)
}

func TestAddStatsDeltaIncompleteFormatsPreservesUnknownMarker(t *testing.T) {
	ctx := t.Context()

	t.Run("legacy base without formats extended with vortex group marks unknown", func(t *testing.T) {
		base := &datapb.Statistics{InsertBinlogCount: 2, InsertBinlogSize: 1024}
		delta := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512, Formats: []string{"vortex"}}
		out := addFileStatsDelta(ctx, 1, true, base, delta)
		assert.Equal(t, []string{storage.FormatUnknown, "vortex"}, out.GetFormats())
	})

	t.Run("empty stats with preexisting rows or binlogs extended with vortex group marks unknown", func(t *testing.T) {
		base := &datapb.Statistics{}
		delta := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512, Formats: []string{"vortex"}}
		out := addFileStatsDelta(ctx, 1, true, base, delta)
		assert.Equal(t, []string{storage.FormatUnknown, "vortex"}, out.GetFormats())
	})

	t.Run("empty stats without preexisting data extended with vortex group stays pure", func(t *testing.T) {
		base := &datapb.Statistics{}
		delta := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512, Formats: []string{"vortex"}}
		out := addFileStatsDelta(ctx, 1, false, base, delta)
		assert.Equal(t, []string{"vortex"}, out.GetFormats())
	})

	t.Run("addStatsDelta with empty stats zero rows and preexisting formatless binlogs marks unknown", func(t *testing.T) {
		seg := NewSegmentInfo(&datapb.SegmentInfo{
			ID:        1,
			NumOfRows: 0,
			Binlogs:   []*datapb.FieldBinlog{{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
			Stats:     &datapb.Statistics{},
		})
		res := &datapb.CompactionSegment{
			Stats: &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512, Formats: []string{"vortex"}},
		}
		out := addStatsDelta(ctx, seg, res, nil)
		assert.Equal(t, []string{storage.FormatUnknown, "vortex"}, out.GetFormats())
	})

	t.Run("nil base extended with vortex group marks unknown", func(t *testing.T) {
		delta := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512, Formats: []string{"vortex"}}
		out := addFileStatsDelta(ctx, 1, true, nil, delta)
		assert.Equal(t, []string{storage.FormatUnknown, "vortex"}, out.GetFormats())
	})

	t.Run("known base extended with formatless group marks unknown", func(t *testing.T) {
		base := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 1024, Formats: []string{"vortex"}}
		delta := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512}
		out := addFileStatsDelta(ctx, 1, true, base, delta)
		assert.Equal(t, []string{storage.FormatUnknown, "vortex"}, out.GetFormats())
	})

	t.Run("known base extended with matching format stays pure", func(t *testing.T) {
		base := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 1024, Formats: []string{"vortex"}}
		delta := &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 512, Formats: []string{"vortex"}}
		out := addFileStatsDelta(ctx, 1, true, base, delta)
		assert.Equal(t, []string{"vortex"}, out.GetFormats())
	})
}

func TestBumpSchemaVersionLegacyNilStatsMergesNewColumnGroupsOnly(t *testing.T) {
	ctx := t.Context()
	mt, err := NewMemoryMeta(t)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{
		Name:    "bump_v300_compat",
		Version: 2,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "bm25", DataType: schemapb.DataType_SparseFloatVector},
		},
	}
	mt.AddCollection(&CollectionInfo{ID: 10, Schema: schema})

	m1 := packed.MarshalManifestPath("files/insert_log/10/1/500", 1)
	m2 := packed.MarshalManifestPath("files/insert_log/10/1/500", 2)
	require.NoError(t, mt.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
		ID:             500,
		CollectionID:   10,
		PartitionID:    1,
		InsertChannel:  "ch-1",
		Level:          datapb.SegmentLevel_L1,
		State:          commonpb.SegmentState_Flushed,
		NumOfRows:      1000,
		StorageVersion: storage.StorageV3,
		ManifestPath:   m1,
		SchemaVersion:  1,
		Stats: &datapb.Statistics{
			InsertBinlogCount: 1,
			InsertBinlogSize:  4096,
			Formats:           []string{"vortex"},
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{
					{GroupId: 0, FieldIds: []int64{100, 101}, MemorySize: 4096},
				},
			},
		},
	})))

	// Simulate an old v3.0.0 DataNode returning Stats == nil with echoed old
	// group (100, 101) AND newly materialized group (102) in parquet format.
	echoedOld := &datapb.FieldBinlog{
		FieldID:     0,
		ChildFields: []int64{100, 101},
		Format:      "vortex",
		Binlogs:     []*datapb.Binlog{{LogID: 1, EntriesNum: 1000, MemorySize: 4096}},
	}
	addedNew := &datapb.FieldBinlog{
		FieldID:     102,
		ChildFields: []int64{102},
		Format:      "parquet",
		Binlogs:     []*datapb.Binlog{{LogID: 2, EntriesNum: 1000, MemorySize: 2048}},
	}
	task := &datapb.CompactionTask{
		PlanID:        77,
		Type:          datapb.CompactionType_BumpSchemaVersionCompaction,
		CollectionID:  10,
		PartitionID:   1,
		Channel:       "ch-1",
		InputSegments: []int64{500},
		Schema:        schema,
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 77,
		Type:   datapb.CompactionType_BumpSchemaVersionCompaction,
		Segments: []*datapb.CompactionSegment{{
			SegmentID:      500,
			NumOfRows:      1000,
			StorageVersion: storage.StorageV3,
			BaseManifest:   m1,
			Manifest:       m2,
			InsertLogs:     []*datapb.FieldBinlog{echoedOld, addedNew},
			Stats:          nil,
		}},
	}

	_, err = mt.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)

	updated := mt.GetSegment(ctx, 500)
	require.NotNil(t, updated)
	assert.Empty(t, updated.GetBinlogs(), "V3 normalization must clear runtime Binlogs once Stats captures new group")
	assert.EqualValues(t, 4096+2048, updated.GetStats().GetInsertBinlogSize())
	assert.EqualValues(t, 2, updated.GetStats().GetInsertBinlogCount())
	assert.Equal(t, []string{"parquet", "vortex"}, updated.GetStats().GetFormats())
	groups := updated.GetStats().GetLoadResource().GetColumnGroups()
	require.Len(t, groups, 2)
	assert.EqualValues(t, 4096, groups[0].GetMemorySize())
	assert.EqualValues(t, 2048, groups[1].GetMemorySize())
	assert.Equal(t, []int64{102}, groups[1].GetFieldIds())

	// Replay of the same result is strictly idempotent (zero double-counting).
	_, err = mt.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	replayed := mt.GetSegment(ctx, 500)
	assert.EqualValues(t, 4096+2048, replayed.GetStats().GetInsertBinlogSize())
	assert.EqualValues(t, 2, replayed.GetStats().GetInsertBinlogCount())
	assert.Len(t, replayed.GetStats().GetLoadResource().GetColumnGroups(), 2)

	// Re-applying via UpdateBumpSchemaVersionMaterializationOperator with echoed
	// groups also never double-counts because field 102 is already in LoadResource.
	require.NoError(t, mt.UpdateSegmentsInfo(ctx, UpdateBumpSchemaVersionMaterializationOperator(500, schema, result.Segments[0])))
	afterOp := mt.GetSegment(ctx, 500)
	assert.EqualValues(t, 4096+2048, afterOp.GetStats().GetInsertBinlogSize())
	assert.EqualValues(t, 2, afterOp.GetStats().GetInsertBinlogCount())
	assert.Len(t, afterOp.GetStats().GetLoadResource().GetColumnGroups(), 2)

	// Restart reload preserves both LoadResource column groups and mixed Formats.
	recovered := BootMetaWithLoader(t, mt.Catalog, 10, withoutDomainMetas)
	reloaded := recovered.GetSegment(ctx, 500)
	require.NotNil(t, reloaded)
	assert.Empty(t, reloaded.GetBinlogs())
	assert.Equal(t, []string{"parquet", "vortex"}, reloaded.GetStats().GetFormats())
	require.Len(t, reloaded.GetStats().GetLoadResource().GetColumnGroups(), 2)
	assert.EqualValues(t, 4096+2048, reloaded.GetStats().GetLoadResource().GetColumnGroups()[0].GetMemorySize()+reloaded.GetStats().GetLoadResource().GetColumnGroups()[1].GetMemorySize())

	// Formatless new group on old v3.0.0 DataNode marks FormatUnknown.
	formatlessSeg := NewSegmentInfo(&datapb.SegmentInfo{
		ID: 501, CollectionID: 10, PartitionID: 1, NumOfRows: 100, StorageVersion: storage.StorageV3,
		Stats: &datapb.Statistics{
			InsertBinlogCount: 1, InsertBinlogSize: 1024, Formats: []string{"vortex"},
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 0, FieldIds: []int64{100}, MemorySize: 1024}},
			},
		},
	})
	mergedFormatless := addStatsDelta(ctx, formatlessSeg, &datapb.CompactionSegment{
		InsertLogs: []*datapb.FieldBinlog{
			{FieldID: 0, ChildFields: []int64{100}, Format: "vortex", Binlogs: []*datapb.Binlog{{LogID: 1, MemorySize: 1024}}},
			{FieldID: 102, ChildFields: []int64{102}, Format: "", Binlogs: []*datapb.Binlog{{LogID: 2, MemorySize: 512}}},
		},
	}, schema)
	assert.Equal(t, []string{storage.FormatUnknown, "vortex"}, mergedFormatless.GetFormats())
	require.Len(t, mergedFormatless.GetLoadResource().GetColumnGroups(), 2)
	assert.EqualValues(t, 1536, mergedFormatless.GetInsertBinlogSize())
}
