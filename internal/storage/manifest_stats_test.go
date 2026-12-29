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

package storage

import (
	"context"
	"io"
	"math"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func buildTestV3Record(t *testing.T, schema *schemapb.CollectionSchema, rows int, nullableVecDim int, nullEvery int) Record {
	t.Helper()
	arrowSchema, err := ConvertToArrowSchema(schema, true)
	require.NoError(t, err)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer rb.Release()

	field2Col := make(map[FieldID]int, len(schema.GetFields()))
	for idx, f := range schema.GetFields() {
		field2Col[f.GetFieldID()] = idx
		switch f.GetFieldID() {
		case common.RowIDField:
			b := rb.Field(idx).(*array.Int64Builder)
			for i := 0; i < rows; i++ {
				b.Append(int64(1000 + i))
			}
		case common.TimeStampField:
			b := rb.Field(idx).(*array.Int64Builder)
			for i := 0; i < rows; i++ {
				b.Append(int64(100 + i*10))
			}
		case 100: // pk
			b := rb.Field(idx).(*array.Int64Builder)
			for i := 0; i < rows; i++ {
				b.Append(int64(i + 1))
			}
		case 101: // 8D non-null float vector
			b := rb.Field(idx).(*array.FixedSizeBinaryBuilder)
			buf := make([]byte, 8*4)
			for i := 0; i < rows; i++ {
				b.Append(buf)
			}
		case 102: // nullable 128D float vector (stored as Binary in Arrow)
			b := rb.Field(idx).(*array.BinaryBuilder)
			buf := make([]byte, nullableVecDim*4)
			for i := 0; i < rows; i++ {
				if nullEvery > 0 && i%nullEvery == 0 {
					b.AppendNull()
				} else {
					b.Append(buf)
				}
			}
		default:
			t.Fatalf("unexpected field ID %d", f.GetFieldID())
		}
	}
	rec := rb.NewRecord()
	return NewSimpleArrowRecord(rec, field2Col)
}

func TestComputeManifestSegmentStats_UnmaterializedAndBackfilledNullableVector(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}

	const (
		collID = int64(10)
		partID = int64(20)
		segID  = int64(30)
		rows   = 100
	)

	// Full evolved schema includes an added nullable 128D vector field (102).
	evolvedSchema := &schemapb.CollectionSchema{
		Name: "v3_manifest_stats_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec8", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
			{
				FieldID: 102, Name: "opt_vec128", DataType: schemapb.DataType_FloatVector, Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
			},
		},
	}

	// Step 1: Write initial segment with ONLY original fields (0, 1, 100, 101);
	// nullable field 102 is NOT yet materialized in the manifest.
	initialSchema := &schemapb.CollectionSchema{
		Name:   evolvedSchema.Name,
		Fields: evolvedSchema.Fields[:4],
	}
	w, err := newPackedManifestRecordWriter(collID, partID, segID, initialSchema,
		ChunkedBlobsWriter(func(_ []*Blob) error { return nil }),
		allocator.NewLocalAllocator(1000, 1<<20),
		1<<20, 0, 0, nil, cfg, nil, false, "", nil)
	require.NoError(t, err)
	rec1 := buildTestV3Record(t, initialSchema, rows, 0, 0)
	require.NoError(t, w.Write(rec1))
	rec1.Release()
	require.NoError(t, w.Close())

	insertLogs1, _, _, manifest1, _ := w.GetLogs()
	require.NotEmpty(t, manifest1)
	insertLogSlice1 := make([]*datapb.FieldBinlog, 0, len(insertLogs1))
	for _, fb := range insertLogs1 {
		insertLogSlice1 = append(insertLogSlice1, fb)
	}
	expectedInitialStats := BuildStatsFromFieldBinlogs(insertLogSlice1, nil, nil, nil)

	manifestFiles1, err := packed.ReadManifestFiles(ctx, manifest1, cfg)
	require.NoError(t, err)
	cgs1 := make([]ManifestStatsColumnGroup, 0, len(manifestFiles1.ColumnGroups))
	for _, cg := range manifestFiles1.ColumnGroups {
		cgs1 = append(cgs1, ManifestStatsColumnGroup{Format: cg.Format, FieldIDs: cg.FieldIDs})
	}

	got1, err := ComputeManifestSegmentStats(ctx, ManifestStatsInput{
		ManifestPath:    manifest1,
		Schema:          evolvedSchema,
		StorageConfig:   cfg,
		CollectionID:    collID,
		ColumnGroups:    cgs1,
		StatsBlobSize:   manifestFiles1.StatsBlobSize,
		InsertFileCount: int64(len(manifestFiles1.ColumnFiles)),
	})
	require.NoError(t, err)
	// 100 rows * (RowID 8B + TS 8B + PK 8B + 8D FloatVector 32B) = 5,600B payload
	// (writer RecordBuilder may also carry optional all-valid null bitmaps).
	assert.InDelta(t, expectedInitialStats.GetInsertBinlogSize(), got1.GetInsertBinlogSize(), 128)
	assert.Equal(t, int64(rows*(8+8+8+8*4)), got1.GetInsertBinlogSize())
	assert.Equal(t, int64(len(manifestFiles1.ColumnFiles)), got1.GetInsertBinlogCount())
	assert.Equal(t, uint64(100), got1.GetTimestampFrom())
	assert.Equal(t, uint64(100+(rows-1)*10), got1.GetTimestampTo())
	require.Len(t, got1.GetTimestampQuantiles(), 5)
	assert.Equal(t, int64(100+(rows-1)*10), got1.GetTimestampQuantiles()[4])
	assert.Equal(t, int64(0), got1.GetNullCounts()[100])
	assert.Equal(t, int64(0), got1.GetNullCounts()[101])
	_, hasUnmaterialized102 := got1.GetNullCounts()[102]
	assert.False(t, hasUnmaterialized102, "unmaterialized nullable field must not appear in NullCounts")
	assert.Equal(t, []string{"parquet"}, got1.GetFormats())
	require.Len(t, got1.GetLoadResource().GetColumnGroups(), len(cgs1))

	// Step 2: Simulate Spark backfill materializing nullable 128D vector (field 102)
	// into a new column group + a V3 Parquet delta file, committed into the manifest.
	basePath, baseVer, err := packed.UnmarshalManifestPath(manifest1)
	require.NoError(t, err)
	backfillSchema := &schemapb.CollectionSchema{
		Name:   evolvedSchema.Name,
		Fields: []*schemapb.FieldSchema{evolvedSchema.Fields[4]},
	}
	backfillRec := buildTestV3Record(t, backfillSchema, rows, 128, 4) // 25 nulls out of 100 rows
	defer backfillRec.Release()
	backfillArrowSchema, err := ConvertToArrowSchema(backfillSchema, true)
	require.NoError(t, err)
	backfillBase := path.Join(dir, "backfill_tmp")
	backfillWriter, err := packed.NewFFIPackedWriter(
		backfillBase,
		backfillArrowSchema,
		[]storagecommon.ColumnGroup{{GroupID: 102, Columns: []int{0}, Fields: []int64{102}}},
		cfg,
		nil,
	)
	require.NoError(t, err)
	require.NoError(t, backfillWriter.WriteRecordBatch(backfillRec.(*simpleArrowRecord).r))
	backfillGroups, err := backfillWriter.Close()
	require.NoError(t, err)
	defer backfillGroups.Destroy()
	backfillTmpManifest, err := packed.CommitManifestUpdates(backfillBase, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
		NewFiles: backfillGroups,
	})
	require.NoError(t, err)
	backfillTmpFiles, err := packed.ReadManifestFiles(ctx, backfillTmpManifest, cfg)
	require.NoError(t, err)
	require.Len(t, backfillTmpFiles.ColumnFiles, 1)
	backfillEntries := []packed.ColumnGroupEntry{{
		Columns: []string{"102"},
		Format:  "parquet",
		Files:   []packed.ColumnGroupFileEntry{{Path: backfillTmpFiles.ColumnFiles[0], EndIndex: rows}},
	}}
	expectedBackfillBytes := int64(calculateActualDataSize(backfillRec.Column(102)))

	// Write a real V3 delta file with 3 deletes, including a negative timestamp encoded in the signed Arrow column.
	deltaPath := metautil.BuildDeltaLogPathV3(basePath, 5001)
	deltaWriter, err := NewDeltalogWriter(
		ctx, collID, partID, segID, 5001, schemapb.DataType_Int64, deltaPath,
		WithVersion(StorageV2),
		WithStorageConfig(cfg),
	)
	require.NoError(t, err)
	deltaRec, _, _, err := BuildDeleteRecord(
		[]PrimaryKey{NewInt64PrimaryKey(1), NewInt64PrimaryKey(2), NewInt64PrimaryKey(3)},
		[]uint64{500, math.MaxUint64, 900},
	)
	require.NoError(t, err)
	require.NoError(t, deltaWriter.Write(deltaRec))
	deltaRec.Release()
	require.NoError(t, deltaWriter.Close())
	expectedDeltaBytes := int64(deltaWriter.GetWrittenUncompressed())

	manifest2, err := packed.CommitManifestUpdates(basePath, baseVer, cfg, &packed.ManifestUpdates{
		ColumnGroups: backfillEntries,
		DeltaLogs:    []packed.DeltaLogEntry{{Path: deltaPath, NumEntries: 3}},
	})
	require.NoError(t, err)

	manifestFiles2, err := packed.ReadManifestFiles(ctx, manifest2, cfg)
	require.NoError(t, err)
	cgs2 := make([]ManifestStatsColumnGroup, 0, len(manifestFiles2.ColumnGroups))
	for _, cg := range manifestFiles2.ColumnGroups {
		cgs2 = append(cgs2, ManifestStatsColumnGroup{Format: cg.Format, FieldIDs: cg.FieldIDs})
	}

	got2, err := ComputeManifestSegmentStats(ctx, ManifestStatsInput{
		ManifestPath:    manifest2,
		Schema:          evolvedSchema,
		StorageConfig:   cfg,
		CollectionID:    collID,
		ColumnGroups:    cgs2,
		DeltaFiles:      manifestFiles2.DeltaFiles,
		StatsBlobSize:   manifestFiles2.StatsBlobSize,
		InsertFileCount: int64(len(manifestFiles2.ColumnFiles)),
		DeltaFileCount:  int64(len(manifestFiles2.DeltaFiles)),
	})
	require.NoError(t, err)

	// InsertBinlogSize must include BOTH original groups AND backfilled 128D nullable vector!
	assert.InDelta(t, got1.GetInsertBinlogSize()+expectedBackfillBytes, got2.GetInsertBinlogSize(), 128)
	assert.GreaterOrEqual(t, got2.GetInsertBinlogSize(), got1.GetInsertBinlogSize()+int64(75*128*4))
	assert.Equal(t, int64(len(manifestFiles2.ColumnFiles)), got2.GetInsertBinlogCount())
	require.Len(t, got2.GetLoadResource().GetColumnGroups(), len(cgs2))
	assert.Equal(t, int64(25), got2.GetNullCounts()[102], "backfilled nullable 128D vector must report exact null count")
	assert.Equal(t, int64(0), got2.GetNullCounts()[101])
	// Exact delta stats from scanning the V3 delta file.
	assert.Equal(t, int64(3), got2.GetDeleteNumRows())
	assert.Equal(t, int64(1), got2.GetDeltaBinlogCount())
	// 3 deletes * (Int64 PK 8B + Int64 TS 8B) = 48B payload (writer may include 2B all-valid bitmaps).
	assert.InDelta(t, expectedDeltaBytes, got2.GetDeltaBinlogSize(), 16)
	assert.Equal(t, int64(3*(8+8)), got2.GetDeltaBinlogSize())
	assert.Equal(t, uint64(500), got2.GetDeltaTimestampFrom())
	assert.Equal(t, uint64(900), got2.GetDeltaTimestampTo())

	// Step 3: L0 delta-only segment (no insert files) computes exact delta stats with zero insert size.
	l0Base := path.Join(dir, "files/insert_log/10/-1/40")
	l0DeltaPath := metautil.BuildDeltaLogPathV3(l0Base, 6001)
	l0Writer, err := NewDeltalogWriter(
		ctx, collID, -1, 40, 6001, schemapb.DataType_Int64, l0DeltaPath,
		WithVersion(StorageV2),
		WithStorageConfig(cfg),
	)
	require.NoError(t, err)
	l0Rec, _, _, err := BuildDeleteRecord(
		[]PrimaryKey{NewInt64PrimaryKey(10), NewInt64PrimaryKey(20)},
		[]uint64{1000, 2000},
	)
	require.NoError(t, err)
	require.NoError(t, l0Writer.Write(l0Rec))
	l0Rec.Release()
	require.NoError(t, l0Writer.Close())

	l0Manifest, err := packed.CommitManifestUpdates(l0Base, packed.ManifestEarliest, cfg, &packed.ManifestUpdates{
		DeltaLogs: []packed.DeltaLogEntry{{Path: l0DeltaPath, NumEntries: 2}},
	})
	require.NoError(t, err)
	gotL0, err := ComputeManifestSegmentStats(ctx, ManifestStatsInput{
		ManifestPath:   l0Manifest,
		Schema:         evolvedSchema,
		StorageConfig:  cfg,
		CollectionID:   collID,
		DeltaFiles:     []string{l0DeltaPath},
		DeltaFileCount: 1,
	})
	require.NoError(t, err)
	assert.Zero(t, gotL0.GetInsertBinlogSize())
	assert.Equal(t, int64(2), gotL0.GetDeleteNumRows())
	assert.InDelta(t, int64(l0Writer.GetWrittenUncompressed()), gotL0.GetDeltaBinlogSize(), 16)
	assert.Equal(t, int64(2*(8+8)), gotL0.GetDeltaBinlogSize())
	assert.Equal(t, uint64(1000), gotL0.GetDeltaTimestampFrom())
	assert.Equal(t, uint64(2000), gotL0.GetDeltaTimestampTo())
}

func TestTimestampQuantileSketch(t *testing.T) {
	// Small exact case.
	var small timestampQuantileSketch
	for i := int64(1); i <= 10; i++ {
		small.add(i * 100)
	}
	assert.Equal(t, []int64{200, 400, 600, 800, 1000}, small.quantiles(1000))

	// Large thinning case (> timestampQuantileSketchMaxSamples) stays bounded and accurate.
	var large timestampQuantileSketch
	const total = int64(200_000)
	for i := int64(1); i <= total; i++ {
		large.add(i)
	}
	assert.Less(t, len(large.samples), timestampQuantileSketchMaxSamples)
	q := large.quantiles(uint64(total))
	require.Len(t, q, 5)
	assert.InDelta(t, 40_000, q[0], 500)
	assert.InDelta(t, 80_000, q[1], 500)
	assert.InDelta(t, 120_000, q[2], 500)
	assert.InDelta(t, 160_000, q[3], 500)
	assert.Equal(t, total, q[4])
}

func TestComputeManifestSegmentStats_TextLob(t *testing.T) {
	paramtable.Init()
	root := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
	segmentPath := SegmentManifestBasePath(root, 1, 2, 3)
	lobPath := path.Join(SegmentPartitionBasePath(root, 1, 2), "lobs", "101")
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text, Nullable: true},
	}}
	columnGroups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1, 2}, Fields: []int64{0, 1, 100}},
		{GroupID: 1, Columns: []int{3}, Fields: []int64{101}},
	}
	w, err := NewPackedTextBatchWriter("", segmentPath, schema, 1<<20, 0, columnGroups, config,
		[]packed.TextColumnConfig{{
			FieldID:             101,
			LobBasePath:         lobPath,
			InlineThreshold:     1,
			MaxLobFileBytes:     1 << 20,
			FlushThresholdBytes: 1,
		}}, nil, "parquet", []string{"parquet", "parquet"})
	require.NoError(t, err)
	first, second := strings.Repeat("a", 1<<17), strings.Repeat("b", 1<<17)
	arrowSchema, err := ConvertToArrowSchema(schema, true)
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	for i := range 3 {
		b.Field(i).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	}
	b.Field(3).(*array.StringBuilder).AppendValues([]string{first, "", second}, []bool{true, false, true})
	record := NewSimpleArrowRecord(b.NewRecord(), map[FieldID]int{0: 0, 1: 1, 100: 2, 101: 3})
	defer record.Release()
	require.NoError(t, w.Write(record))
	output, err := w.Close()
	require.NoError(t, err)
	defer output.Destroy()
	manifest, err := packed.CommitManifestUpdates(segmentPath, packed.ManifestEarliest, config,
		&packed.ManifestUpdates{NewFiles: output})
	require.NoError(t, err)
	lobs, err := filepath.Glob(filepath.Join(lobPath, "_data", "*.vx"))
	require.NoError(t, err)
	require.NotEmpty(t, lobs)

	files, err := packed.ReadManifestFiles(t.Context(), manifest, config)
	require.NoError(t, err)
	var groups []ManifestStatsColumnGroup
	for _, group := range files.ColumnGroups {
		groups = append(groups, ManifestStatsColumnGroup{Format: group.Format, FieldIDs: group.FieldIDs})
	}
	stats, err := ComputeManifestSegmentStats(t.Context(), ManifestStatsInput{
		ManifestPath: manifest, Schema: schema, StorageConfig: config, ColumnGroups: groups,
	})
	require.NoError(t, err)
	// The nullable UTF8 column contains four offsets and one validity byte.
	textBytes := int64(len(first) + len(second) + 4*4 + 1)
	const intGroupBytes = int64(3 * 3 * 8)
	assert.Equal(t, intGroupBytes+textBytes, stats.GetInsertBinlogSize())
	gotGroups := stats.GetLoadResource().GetColumnGroups()
	require.Len(t, gotGroups, 2)
	for _, group := range gotGroups {
		switch {
		case slices.Equal(group.GetFieldIds(), []int64{0, 1, 100}):
			assert.Equal(t, intGroupBytes, group.GetMemorySize())
		case slices.Equal(group.GetFieldIds(), []int64{101}):
			assert.Equal(t, textBytes, group.GetMemorySize())
		default:
			t.Fatalf("unexpected column group %v", group.GetFieldIds())
		}
	}
	assert.Equal(t, map[int64]int64{0: 0, 1: 0, 100: 0, 101: 1}, stats.GetNullCounts())
}

func TestComputeManifestSegmentStats_ExplicitPluginContext(t *testing.T) {
	want := &indexcgopb.StoragePluginContext{CollectionId: 23, EncryptionZoneId: 17, EncryptionKey: "a2V5"}

	t.Run("text schema forwards plugin context to segment reader", func(t *testing.T) {
		var got *indexcgopb.StoragePluginContext
		var gotTextCols []packed.TextColumnConfig
		defer mockey.Mock(packed.NewFFISegmentReader).To(func(_ string, _ *arrow.Schema, _ []string, _ int64,
			_ *indexpb.StorageConfig, textCols []packed.TextColumnConfig, pluginContext *indexcgopb.StoragePluginContext,
		) (*packed.FFISegmentReader, error) {
			gotTextCols = textCols
			got = pluginContext
			return nil, merr.ErrIoKeyNotFound
		}).Build().UnPatch()
		_, err := ComputeManifestSegmentStats(t.Context(), ManifestStatsInput{
			ManifestPath: packed.MarshalManifestPath("files/insert_log/23/1/2", 1),
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
			}},
			ColumnGroups: []ManifestStatsColumnGroup{{FieldIDs: []int64{100, 101}}},
			CollectionID: 23, PluginContext: want,
		})
		require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		require.Same(t, want, got)
		require.Len(t, gotTextCols, 1)
		require.Equal(t, int64(101), gotTextCols[0].FieldID)
	})

	t.Run("non-text schema forwards plugin context to packed reader", func(t *testing.T) {
		var got *indexcgopb.StoragePluginContext
		defer mockey.Mock(packed.NewFFIPackedReader).To(func(_ string, _ *arrow.Schema, _ []string, _ int64,
			_ *indexpb.StorageConfig, pluginContext *indexcgopb.StoragePluginContext, _ packed.ExternalReaderContext,
		) (*packed.FFIPackedReader, error) {
			got = pluginContext
			return nil, merr.ErrIoKeyNotFound
		}).Build().UnPatch()
		_, err := ComputeManifestSegmentStats(t.Context(), ManifestStatsInput{
			ManifestPath: packed.MarshalManifestPath("files/insert_log/23/1/2", 1),
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}},
			ColumnGroups: []ManifestStatsColumnGroup{{FieldIDs: []int64{100}}},
			CollectionID: 23, PluginContext: want,
		})
		require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		require.Same(t, want, got)
	})
}

func TestComputeManifestSegmentStats_DeltaTransientVsFallback(t *testing.T) {
	input := ManifestStatsInput{
		ManifestPath: packed.MarshalManifestPath("files/insert_log/1/2/3", 1),
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		}},
		DeltaFiles:         []string{"files/insert_log/1/2/3/_delta/1.parquet"},
		FallbackDeltaRows:  7,
		FallbackDeltaBytes: 128,
	}

	t.Run("transient error succeeds on retry", func(t *testing.T) {
		attempts := 0
		defer mockey.Mock(scanManifestDeltas).To(func(context.Context, ManifestStatsInput, schemapb.DataType, int64, *indexcgopb.StoragePluginContext) (int64, int64, uint64, uint64, error) {
			attempts++
			if attempts == 1 {
				return 0, 0, math.MaxUint64, 0, packed.ErrLoonTransient
			}
			return 5, 256, 400, 800, nil
		}).Build().UnPatch()
		got, err := ComputeManifestSegmentStats(t.Context(), input)
		require.NoError(t, err)
		assert.Equal(t, 2, attempts)
		assert.Equal(t, int64(5), got.GetDeleteNumRows())
		assert.Equal(t, int64(256), got.GetDeltaBinlogSize())
		assert.Equal(t, uint64(400), got.GetDeltaTimestampFrom())
		assert.Equal(t, uint64(800), got.GetDeltaTimestampTo())
	})

	t.Run("exhausted transient error propagates", func(t *testing.T) {
		attempts := 0
		defer mockey.Mock(NewDeltalogReader).To(func(context.Context, schemapb.DataType, []string, ...RwOption) (RecordReader, error) {
			attempts++
			return nil, packed.ErrLoonTransient
		}).Build().UnPatch()
		got, err := ComputeManifestSegmentStats(t.Context(), input)
		require.ErrorIs(t, err, packed.ErrLoonTransient)
		assert.Equal(t, 3, attempts)
		require.Nil(t, got)
	})

	t.Run("corrupt delta propagates instead of falling back", func(t *testing.T) {
		attempts := 0
		defer mockey.Mock(NewDeltalogReader).To(func(context.Context, schemapb.DataType, []string, ...RwOption) (RecordReader, error) {
			attempts++
			return nil, merr.ErrDataIntegrity
		}).Build().UnPatch()
		got, err := ComputeManifestSegmentStats(t.Context(), input)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		assert.Equal(t, 1, attempts)
		require.Nil(t, got)
	})

	t.Run("unsupported delta format falls back to manifest metadata", func(t *testing.T) {
		defer mockey.Mock(NewDeltalogReader).Return(nil, merr.ErrOperationNotSupported).Build().UnPatch()
		got, err := ComputeManifestSegmentStats(t.Context(), input)
		require.NoError(t, err)
		assert.Equal(t, int64(1), got.GetDeltaBinlogCount())
		assert.Equal(t, int64(7), got.GetDeleteNumRows())
		assert.Equal(t, int64(128), got.GetDeltaBinlogSize())
	})
}

type singleBatchRecordReader struct {
	rec  Record
	done bool
}

func (r *singleBatchRecordReader) Next() (Record, error) {
	if r.done {
		return nil, io.EOF
	}
	r.done = true
	return r.rec, nil
}

func (r *singleBatchRecordReader) Close() error {
	if r.rec != nil {
		r.rec.Release()
		r.rec = nil
	}
	return nil
}

func TestComputeManifestSegmentStats_MissingTimestampColumnDoesNotPanic(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "missing_ts_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "100", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)
	rb := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer rb.Release()
	rb.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
	rec := NewSimpleArrowRecord(rb.NewRecord(), map[FieldID]int{100: 0})
	wantBytes := int64(calculateActualDataSize(rec.Column(100)))

	defer mockey.Mock(NewRecordReaderFromManifest).To(func(
		string, *schemapb.CollectionSchema, int64, *indexpb.StorageConfig, *indexcgopb.StoragePluginContext, ...RwOption,
	) (RecordReader, error) {
		return &singleBatchRecordReader{rec: rec}, nil
	}).Build().UnPatch()

	got, err := ComputeManifestSegmentStats(t.Context(), ManifestStatsInput{
		ManifestPath: "manifest",
		Schema:       schema,
		ColumnGroups: []ManifestStatsColumnGroup{
			{Format: "vortex", FieldIDs: []int64{100}, FallbackBytes: 64},
		},
		InsertFileCount: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, wantBytes, got.GetInsertBinlogSize())
	assert.Equal(t, int64(1), got.GetInsertBinlogCount())
	assert.Equal(t, map[int64]int64{100: 0}, got.GetNullCounts())
	assert.Zero(t, got.GetTimestampFrom())
	assert.Zero(t, got.GetTimestampTo())
	assert.Empty(t, got.GetTimestampQuantiles())
}
