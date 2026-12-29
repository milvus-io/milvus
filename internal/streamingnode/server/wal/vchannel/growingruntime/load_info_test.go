package growingruntime

import (
	"context"
	"math"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLoadInfoFromVisibleSegmentUsesPersistedRowCount(t *testing.T) {
	v2 := &streamingpb.L1SegmentPersistedStorageV2{
		Binlogs: []*datapb.FieldBinlog{
			{FieldID: 0, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100}, {LogID: 2, EntriesNum: 50}, {LogID: 3, EntriesNum: 80}}},
			{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 4, EntriesNum: 150}}},
		},
		Statslogs:     []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2}}}},
		Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 5}}}},
	}
	visible := walview.VisibleSegment{
		SegmentID: 10, PartitionID: 20,
		Assignment: &streamingpb.SegmentAssignmentMeta{
			CollectionId: 30, Vchannel: "v1", StorageVersion: storage.StorageV1,
			Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 1000},
		},
		Data: walview.SegmentSnapshotData{PersistedStorage: &streamingpb.L1SegmentPersistedStorage{Storage: &streamingpb.L1SegmentPersistedStorage_V2{V2: v2}}},
	}
	before := proto.CloneOf(v2)
	info, err := loadInfoFromVisibleSegment(visible)
	require.NoError(t, err)
	require.EqualValues(t, 230, info.NumOfRows)
	require.EqualValues(t, storage.StorageV1, info.StorageVersion)
	for _, tc := range []struct {
		kind  storage.BinlogType
		field *datapb.FieldBinlog
	}{
		{storage.InsertBinlog, info.BinlogPaths[0]},
		{storage.InsertBinlog, info.BinlogPaths[1]},
		{storage.StatsBinlog, info.Statslogs[0]},
		{storage.BM25Binlog, info.Bm25Logs[0]},
	} {
		for _, b := range tc.field.Binlogs {
			path, err := binlog.BuildLogPath(tc.kind, 30, 20, 10, tc.field.FieldID, b.LogID)
			require.NoError(t, err)
			require.Equal(t, path, b.LogPath)
		}
	}
	require.True(t, proto.Equal(before, v2))
	visible.Assignment.StorageVersion = storage.StorageV2
	v2.Binlogs = nil
	info, err = loadInfoFromVisibleSegment(visible)
	require.NoError(t, err)
	require.EqualValues(t, 1000, info.NumOfRows)
	require.EqualValues(t, storage.StorageV2, info.StorageVersion)
	require.True(t, proto.Equal(before.Statslogs[0], v2.Statslogs[0]))

	visible.Assignment = nil
	info, err = loadInfoFromVisibleSegment(visible)
	require.NoError(t, err)
	require.EqualValues(t, storage.StorageV2, info.StorageVersion)
}

func TestLoadInfoFromVisibleSegmentUsesDurableAssignmentStats(t *testing.T) {
	visible := walview.VisibleSegment{
		Assignment: &streamingpb.SegmentAssignmentMeta{Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 1000}},
		Data: walview.SegmentSnapshotData{
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
				Storage: &streamingpb.L1SegmentPersistedStorage_V3{V3: &streamingpb.L1SegmentPersistedStorageV3{ManifestPath: "manifest"}},
			},
		},
	}
	info, err := loadInfoFromVisibleSegment(visible)
	require.NoError(t, err)
	require.EqualValues(t, 1000, info.NumOfRows)
	require.EqualValues(t, storage.StorageV3, info.StorageVersion)
	require.Equal(t, "manifest", info.ManifestPath)
	require.Empty(t, info.BinlogPaths)
	require.Empty(t, info.Statslogs)
	require.Empty(t, info.Bm25Logs)
	visible.Data.PersistedStorage = &streamingpb.L1SegmentPersistedStorage{}
	info, err = loadInfoFromVisibleSegment(visible)
	require.NoError(t, err)
	require.Nil(t, info)
}

func TestGrowingRecoveryMetersManifestAndUncheckpointedWAL(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	dir := t.TempDir()
	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))

	base := filepath.Join(dir, "insert_log/1/10/1000")
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "100", Type: arrow.PrimitiveTypes.Int64},
		{Name: "101", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	writer, err := packed.NewFFIPackedWriter(base, arrowSchema, []storagecommon.ColumnGroup{
		{Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID},
	}, config, nil)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	builder.Field(1).(*array.Int64Builder).AppendValues([]int64{3, 0}, []bool{true, false})
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.WriteRecordBatch(record))
	out, err := writer.Close()
	require.NoError(t, err)
	defer out.Destroy()
	manifest, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{NewFiles: out})
	require.NoError(t, err)

	groups, err := packed.ReadManifestColumnGroups(manifest, config)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Len(t, groups[0].Files, 1)
	updates := &packed.ManifestUpdates{DropColumns: groups[0].Columns, ColumnGroups: groups}
	props := groups[0].Files[0].Properties
	require.Contains(t, props, "column_uncompressed_sizes")
	delete(props, "column_uncompressed_sizes")
	legacy, err := packed.CommitManifestUpdates(manifest, config, updates)
	require.NoError(t, err)
	props["column_uncompressed_sizes"] = `{"101":0}`
	zero, err := packed.CommitManifestUpdates(legacy, config, updates)
	require.NoError(t, err)
	props["column_uncompressed_sizes"] = `{"101":18446744073709551615}`
	_, err = packed.CommitManifestUpdates(zero, config, updates)
	require.ErrorContains(t, err, "Invalid uncompressed size")

	schema := &schemapb.CollectionSchema{Name: "growing_read_bytes", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	const checkpoint = 10
	body := &msgpb.InsertRequest{
		CollectionID: 1, PartitionID: 10, SegmentID: 1000, Version: msgpb.InsertDataVersion_ColumnBased,
		RowIDs: []int64{3}, Timestamps: []uint64{checkpoint + 1}, NumRows: 1,
		FieldsData: []*schemapb.FieldData{
			testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "pk", 100, []int64{3}),
			testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Int64, "value", 101, []int64{4}),
		},
	}
	typeutil.SetFieldDataValidData(body.FieldsData[1], []bool{true})
	tail := message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: []*messagespb.PartitionSegmentAssignment{
			{PartitionId: 10, Rows: 1, SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 1000}},
		}}).WithBody(body).MustBuildMutable().WithTimeTick(checkpoint + 1).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(checkpoint + 1))
	const nullableInt64ColumnBytes = 2*8 + 1
	for _, tc := range []struct {
		name, path string
		rows       int
		known      bool
		bytes      uint64
		pinnedPath string
	}{
		{"writer", manifest, 2, true, nullableInt64ColumnBytes, ""},
		{"pinned revision", manifest, 2, true, nullableInt64ColumnBytes, manifest},
		{"different pinned revision", manifest, 2, true, nullableInt64ColumnBytes, legacy},
		{"legacy", legacy, 2, false, 0, ""},
		{"partial checkpoint", manifest, 1, false, 0, ""},
		{"empty checkpoint", manifest, 0, true, 0, ""},
		{"explicit zero", zero, 2, true, 0, ""},
		{"WAL counter overflow", zero, 2, true, math.MaxUint64, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "WAL counter overflow" {
				mockSizes := mockey.Mock((*packed.LoadManifest).FieldUncompressedSizes).
					Return(map[int64]uint64{100: 16, 101: math.MaxUint64}, true).Build()
				defer mockSizes.UnPatch()
			}
			ctx := t.Context()
			if tc.pinnedPath != "" {
				pinned, err := packed.OpenLoadManifest(ctx, tc.pinnedPath, config)
				require.NoError(t, err)
				defer pinned.Close()
				ctx = packed.WithLoadManifest(ctx, pinned)
			}
			visible := walview.VisibleSegment{
				SegmentID: 1000, PartitionID: 10, Schema: schema,
				Assignment: &streamingpb.SegmentAssignmentMeta{
					CollectionId: 1, CheckpointTimeTick: checkpoint,
					Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: uint64(tc.rows)},
				},
				Data: walview.SegmentSnapshotData{
					PersistedStorage: &streamingpb.L1SegmentPersistedStorage{Storage: &streamingpb.L1SegmentPersistedStorage_V3{V3: &streamingpb.L1SegmentPersistedStorageV3{
						ManifestPath: tc.path,
						Statistics: &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{
							Version: 1, RowCount: int64(tc.rows), Fields: map[int64]*datapb.FieldLogicalSize{101: {PayloadBytes: 999}},
						}},
					}}},
					InsertMessages: []message.ImmutableMessage{newTestAssignedInsertMessage(t, "v1", 1000, checkpoint)},
				},
			}
			restored, err := newGrowingSegmentFromVisible(ctx, collection, visible)
			require.NoError(t, err)
			defer restored.release()
			require.NoError(t, restored.loadPersisted(ctx, visible), "an already loaded segment stays loaded")
			checkSize := func(segment *growingSegment, rows int, known bool, bytes, bits uint64) {
				t.Helper()
				read, ok := segment.csegment()
				require.True(t, ok)
				require.EqualValues(t, rows, read.RowNum())
				view := segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{
					CollectionID: 1, PartitionID: 10, VChannel: "v1",
				}, read)
				usage, err := segments.CollectPlannedReadUsage(ctx, []segments.Segment{view}, []int64{101})
				if !known {
					require.ErrorIs(t, err, merr.ErrServiceInternal)
					return
				}
				require.NoError(t, err)
				require.Equal(t, bytes, usage.GetDataBytes())
				require.Equal(t, bits, usage.GetValidityBits()[101])
			}
			checkSize(restored, tc.rows, tc.known, tc.bytes, 0)
			require.NoError(t, restored.applySnapshotInsert(ctx, tail))
			knownAfterInsert := tc.known && tc.bytes <= math.MaxUint64-8
			checkSize(restored, tc.rows+1, knownAfterInsert, tc.bytes+8, 1)

			visible.Data.InsertMessages = append(visible.Data.InsertMessages, tail)
			reopened, err := newGrowingSegmentFromVisible(ctx, collection, visible)
			require.NoError(t, err)
			defer reopened.release()
			checkSize(reopened, tc.rows+1, knownAfterInsert, tc.bytes+8, 1)
		})
	}

	evolved := proto.Clone(schema).(*schemapb.CollectionSchema)
	evolved.Version++
	evolved.Fields = append(evolved.Fields,
		&schemapb.FieldSchema{FieldID: 102, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
		&schemapb.FieldSchema{
			FieldID: 103, Name: "with_default", DataType: schemapb.DataType_Int64,
			DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 7}},
		},
	)
	readCollection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: evolved})
	require.NoError(t, err)
	defer readCollection.Release()

	for _, tc := range []struct {
		name, path string
		encoding   *schemapb.CollectionSchema
		wal        []message.ImmutableMessage
		known      bool
		bits       uint64
	}{
		{"added field at load", manifest, evolved, nil, true, 0},
		{"added field at read", manifest, schema, nil, true, 0},
		{"added field after WAL replay", manifest, schema, []message.ImmutableMessage{tail}, true, 1},
		{"added field with incomplete statistics", legacy, schema, nil, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			visible := walview.VisibleSegment{
				SegmentID: 1000, PartitionID: 10, Schema: tc.encoding,
				Assignment: &streamingpb.SegmentAssignmentMeta{
					CollectionId: 1, CheckpointTimeTick: checkpoint,
					Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 2},
				},
				Data: walview.SegmentSnapshotData{
					PersistedStorage: &streamingpb.L1SegmentPersistedStorage{Storage: &streamingpb.L1SegmentPersistedStorage_V3{V3: &streamingpb.L1SegmentPersistedStorageV3{ManifestPath: tc.path}}},
					InsertMessages:   tc.wal,
				},
			}
			restored, err := newGrowingSegmentFromVisible(t.Context(), readCollection, visible)
			require.NoError(t, err)
			defer restored.release()
			read, ok := restored.csegment()
			require.True(t, ok)
			require.EqualValues(t, 2+len(tc.wal), read.RowNum())
			view := segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{
				CollectionID: 1, PartitionID: 10, VChannel: "v1", ReadCollection: readCollection,
			}, read)
			usage, err := segments.CollectPlannedReadUsage(t.Context(), []segments.Segment{view}, []int64{102, 103})
			if !tc.known {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, len(tc.wal)*8, usage.GetDataBytes())
			require.Equal(t, tc.bits, usage.GetValidityBits()[102])
			require.Zero(t, usage.GetValidityBits()[103])
		})
	}
}

func TestGrowingRecoveryMetersTextLobTotalBytes(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	dir := t.TempDir()
	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))

	partitionBase := filepath.Join(dir, "insert_log/1/10")
	base := filepath.Join(partitionBase, "2000")
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "100", Type: arrow.PrimitiveTypes.Int64, Metadata: arrow.MetadataFrom(map[string]string{packed.ArrowFieldIdMetadataKey: "100"})},
		{Name: "101", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: arrow.MetadataFrom(map[string]string{packed.ArrowFieldIdMetadataKey: "101"})},
	}, nil)
	writer, err := packed.NewFFISegmentWriter(arrowSchema, &packed.SegmentWriterConfig{
		SegmentPath: base,
		TextColumns: []packed.TextColumnConfig{{
			FieldID:         101,
			LobBasePath:     filepath.Join(partitionBase, "lobs", "101"),
			InlineThreshold: 24,
		}},
		ColumnGroups: []storagecommon.ColumnGroup{{Columns: []int{0, 1}, GroupID: storagecommon.DefaultShortColumnGroupID}},
	}, config, nil)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	builder.Field(1).(*array.StringBuilder).AppendValues([]string{"inline", strings.Repeat("x", 1024)}, []bool{true, true})
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.Write(record))
	out, err := writer.Close()
	require.NoError(t, err)
	defer out.Destroy()

	manifestPath, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{NewFiles: out})
	require.NoError(t, err)

	lobs, err := packed.GetManifestLobFiles(manifestPath, config)
	require.NoError(t, err)
	require.Len(t, lobs, 1)
	require.Greater(t, lobs[0].TotalBytes, int64(0))

	schema := &schemapb.CollectionSchema{Name: "growing_text_lob_read_bytes", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text, Nullable: true},
	}}
	loadManifest, err := packed.OpenLoadManifest(t.Context(), manifestPath, config)
	require.NoError(t, err)
	expectedSizes, complete := loadManifest.FieldUncompressedSizes(schema, 2)
	loadManifest.Close()
	require.True(t, complete)
	require.Greater(t, expectedSizes[101], uint64(lobs[0].TotalBytes))

	legacyPath, err := packed.AddLobFilesToTransaction(manifestPath, config, []packed.LobFileInfo{{
		Path:          filepath.Join(partitionBase, "lobs", "101", "_data", "legacy.vortex"),
		FieldID:       101,
		TotalRows:     1,
		ValidRows:     1,
		FileSizeBytes: 256,
		TotalBytes:    0,
	}})
	require.NoError(t, err)

	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()

	const checkpoint = 10
	recoverView := func(t *testing.T, path string) segments.Segment {
		t.Helper()
		visible := walview.VisibleSegment{
			SegmentID: 2000, PartitionID: 10, Schema: schema,
			Assignment: &streamingpb.SegmentAssignmentMeta{
				CollectionId: 1, CheckpointTimeTick: checkpoint,
				Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 2},
			},
			Data: walview.SegmentSnapshotData{
				PersistedStorage: &streamingpb.L1SegmentPersistedStorage{Storage: &streamingpb.L1SegmentPersistedStorage_V3{V3: &streamingpb.L1SegmentPersistedStorageV3{ManifestPath: path}}},
				InsertMessages:   []message.ImmutableMessage{newTestAssignedInsertMessage(t, "v1", 2000, checkpoint)},
			},
		}
		restored, err := newGrowingSegmentFromVisible(t.Context(), collection, visible)
		require.NoError(t, err)
		t.Cleanup(restored.release)
		read, ok := restored.csegment()
		require.True(t, ok)
		return segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{
			CollectionID: 1, PartitionID: 10, VChannel: "v1",
		}, read)
	}

	view := recoverView(t, manifestPath)
	usage, err := segments.CollectPlannedReadUsage(t.Context(), []segments.Segment{view}, []int64{101})
	require.NoError(t, err)
	require.Equal(t, expectedSizes[101], usage.GetDataBytes())

	legacyView := recoverView(t, legacyPath)
	_, err = segments.CollectPlannedReadUsage(t.Context(), []segments.Segment{legacyView}, []int64{101})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	usage, err = segments.CollectPlannedReadUsage(t.Context(), []segments.Segment{legacyView}, []int64{100})
	require.NoError(t, err)
	require.Equal(t, expectedSizes[100], usage.GetDataBytes())
}

func TestLoadPersistedWithoutAssignment(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	schema := &schemapb.CollectionSchema{Name: "fallback", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	segment := newGrowingSegment(collection, 3, 2)
	defer segment.release()
	create := mockey.Mock(segcore.CreateCSegmentWithContext).To(func(_ context.Context, req *segcore.CreateCSegmentRequest) (segcore.CSegment, error) {
		require.EqualValues(t, 1, req.LoadInfo.CollectionID)
		require.EqualValues(t, storage.StorageV2, req.LoadInfo.StorageVersion)
		require.NotEmpty(t, req.LoadInfo.BinlogPaths[0].Binlogs[0].LogPath)
		return nil, context.Canceled
	}).Build()
	defer create.UnPatch()
	persisted := &streamingpb.L1SegmentPersistedStorage{}
	visible := walview.VisibleSegment{SegmentID: 3, PartitionID: 2, Data: walview.SegmentSnapshotData{PersistedStorage: persisted}}
	require.NoError(t, segment.loadPersisted(t.Context(), visible))
	require.Zero(t, create.Times())
	log := &datapb.Binlog{LogID: 10}
	persisted.Storage = &streamingpb.L1SegmentPersistedStorage_V2{V2: &streamingpb.L1SegmentPersistedStorageV2{Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{log}}}}}
	released := newGrowingSegment(collection, 3, 2)
	released.release()
	require.ErrorIs(t, released.loadPersisted(t.Context(), visible), merr.ErrServiceInternal)
	require.ErrorIs(t, segment.loadPersisted(t.Context(), visible), context.Canceled)
	require.Equal(t, 1, create.Times())
	require.Empty(t, log.LogPath)
}
