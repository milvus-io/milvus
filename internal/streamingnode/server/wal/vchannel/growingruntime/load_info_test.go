package growingruntime

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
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
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLoadInfoFromVisibleSegmentUsesPersistedRowCount(t *testing.T) {
	manifest := packed.MarshalManifestPath("test/segment", 2)
	visible := walview.VisibleSegment{
		SegmentID:   10,
		PartitionID: 20,
		Assignment: &streamingpb.SegmentAssignmentMeta{
			CollectionId: 30,
			Vchannel:     "v1",
			Stat: &streamingpb.SegmentAssignmentStat{
				ModifiedRows: 1_000,
			},
		},
		Data: walview.SegmentSnapshotData{
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
				ManifestPath: manifest,
				Binlogs: []*streamingpb.L1SegmentBinLogs{
					{
						FieldBinlog: []*datapb.FieldBinlog{
							{FieldID: 0, Binlogs: []*datapb.Binlog{{EntriesNum: 100}, {EntriesNum: 50}}},
							{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 150}}},
						},
					},
					{
						FieldBinlog: []*datapb.FieldBinlog{
							{FieldID: 0, Binlogs: []*datapb.Binlog{{EntriesNum: 80}}},
							{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 80}}},
						},
					},
				},
			},
		},
	}

	loadInfo := loadInfoFromVisibleSegment(visible)
	require.Equal(t, int64(230), loadInfo.GetNumOfRows())
	require.Equal(t, manifest, loadInfo.GetManifestPath())
	require.EqualValues(t, storage.StorageV3, loadInfo.GetStorageVersion())
	require.Len(t, loadInfo.GetBinlogPaths(), 4)
}

func TestLoadInfoFromVisibleSegmentMergesV2ColumnGroups(t *testing.T) {
	// Two flushes can list the same column groups in different orders.
	persisted := &streamingpb.L1SegmentPersistedStorage{
		Binlogs: []*streamingpb.L1SegmentBinLogs{
			{FieldBinlog: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 0, 1}, Format: "parquet", Binlogs: []*datapb.Binlog{
					{LogPath: "a", EntriesNum: 100}, {LogPath: "b", EntriesNum: 50},
				}},
				{FieldID: 101, Binlogs: []*datapb.Binlog{{LogPath: "c", EntriesNum: 150}}},
			}},
			{FieldBinlog: []*datapb.FieldBinlog{
				{FieldID: 101, ChildFields: []int64{101}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogPath: "d", EntriesNum: 80}}},
				{FieldID: 0, ChildFields: []int64{100, 0, 1}, Format: "parquet", Binlogs: []*datapb.Binlog{{LogPath: "e", EntriesNum: 80}}},
			}},
		},
	}
	original := proto.Clone(persisted)
	visible := walview.VisibleSegment{Data: walview.SegmentSnapshotData{PersistedStorage: persisted}}

	info := loadInfoFromVisibleSegment(visible)
	require.EqualValues(t, storage.StorageV2, info.GetStorageVersion())
	require.EqualValues(t, 230, info.GetNumOfRows())
	groups := info.GetBinlogPaths()
	require.Len(t, groups, 2)
	require.EqualValues(t, 0, groups[0].GetFieldID())
	require.Equal(t, []int64{100, 0, 1}, groups[0].GetChildFields())
	require.Equal(t, "parquet", groups[0].GetFormat())
	require.EqualValues(t, 101, groups[1].GetFieldID())
	require.Equal(t, []int64{101}, groups[1].GetChildFields())
	require.Equal(t, "parquet", groups[1].GetFormat())
	for i, paths := range [][]string{{"a", "b", "e"}, {"c", "d"}} {
		logs := groups[i].GetBinlogs()
		require.Len(t, logs, len(paths))
		for j, path := range paths {
			require.Equal(t, path, logs[j].GetLogPath())
		}
	}
	require.True(t, proto.Equal(original, persisted))
	require.True(t, proto.Equal(info, loadInfoFromVisibleSegment(visible)))
}

// Snapshot assignment stats cover only durable data after recovery-storage extraction.
func TestLoadInfoFromVisibleSegmentUsesDurableAssignmentStats(t *testing.T) {
	visible := walview.VisibleSegment{Assignment: &streamingpb.SegmentAssignmentMeta{CheckpointTimeTick: 100, Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 1000}}, Data: walview.SegmentSnapshotData{PersistedStorage: &streamingpb.L1SegmentPersistedStorage{ManifestPath: "manifest"}}}
	require.Equal(t, int64(1000), loadInfoFromVisibleSegment(visible).GetNumOfRows())
}

func TestGrowingRecoveryV2RecordedLogOrder(t *testing.T) {
	initSegcoreForRuntimeTest(t)
	dir := t.TempDir()
	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := &schemapb.CollectionSchema{Name: "flush_order", Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
	}}
	arrowSchema, err := storage.ConvertToArrowSchema(schema, true)
	require.NoError(t, err)
	groups := []storagecommon.ColumnGroup{
		{GroupID: 0, Columns: []int{0, 1, 2}, Fields: []int64{0, 1, 100}},
		{GroupID: 1, Columns: []int{3}, Fields: []int64{101}},
	}
	writeBatch := func(pk int64, ts uint64, logIDs [2]int64) *streamingpb.L1SegmentBinLogs {
		t.Helper()
		batch := &streamingpb.L1SegmentBinLogs{FromTimeTick: ts, ToTimeTick: ts}
		paths := make([]string, len(groups))
		for i, group := range groups {
			paths[i] = metautil.BuildInsertLogPath(dir, 1, 10, 1000, group.GroupID, logIDs[i])
			require.NoError(t, os.MkdirAll(filepath.Dir(paths[i]), 0o755))
			batch.FieldBinlog = append(batch.FieldBinlog, &datapb.FieldBinlog{
				FieldID: group.GroupID, ChildFields: group.Fields,
				Binlogs: []*datapb.Binlog{{LogID: logIDs[i], EntriesNum: 1, TimestampFrom: ts, TimestampTo: ts}},
			})
		}
		writer, err := packed.NewPackedWriter(paths, arrowSchema, packed.DefaultWriteBufferSize,
			packed.DefaultMultiPartUploadSize, groups, config, nil)
		require.NoError(t, err)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer builder.Release()
		for i, value := range []int64{pk, int64(ts), pk, pk * 10} {
			builder.Field(i).(*array.Int64Builder).Append(value)
		}
		record := builder.NewRecord()
		defer record.Release()
		require.NoError(t, writer.WriteRecordBatch(record))
		require.NoError(t, writer.Close())
		return batch
	}

	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	blob, err := proto.Marshal(&planpb.PlanNode{
		Node:           &planpb.PlanNode_Query{Query: &planpb.QueryPlanNode{Limit: 10}},
		OutputFieldIds: []int64{100, 101},
	})
	require.NoError(t, err)
	check := func(t *testing.T, segment segcore.CSegment, ts uint64, pks, values []int64) {
		t.Helper()
		plan, err := segcore.NewRetrievePlan(collection, blob, ts, 0, commonpb.ConsistencyLevel_Strong, 0, 0)
		require.NoError(t, err)
		defer plan.Delete()
		result, err := segment.Retrieve(t.Context(), plan)
		require.NoError(t, err)
		defer result.Release()
		data, err := result.GetResult()
		require.NoError(t, err)
		require.Len(t, data.GetFieldsData(), 2)
		require.Equal(t, pks, data.GetFieldsData()[0].GetScalars().GetLongData().GetData())
		require.Equal(t, values, data.GetFieldsData()[1].GetScalars().GetLongData().GetData())
	}

	// LogIDs can go down between flushes, in every group or only in some.
	// The recorded order is the row order.
	for name, logIDs := range map[string][2][2]int64{
		"one group reversed":  {{1001, 1002}, {1000, 2001}},
		"all groups reversed": {{21, 22}, {3, 4}},
	} {
		t.Run(name, func(t *testing.T) {
			persisted := &streamingpb.L1SegmentPersistedStorage{Binlogs: []*streamingpb.L1SegmentBinLogs{
				writeBatch(1, 10, logIDs[0]),
				writeBatch(2, 20, logIDs[1]),
			}}
			original := proto.Clone(persisted)
			visible := walview.VisibleSegment{
				SegmentID: 1000, PartitionID: 10, Schema: schema,
				Assignment: &streamingpb.SegmentAssignmentMeta{CollectionId: 1, StorageVersion: storage.StorageV2, CheckpointTimeTick: 20},
				Data:       walview.SegmentSnapshotData{PersistedStorage: persisted},
			}
			restored, err := newGrowingSegmentFromVisible(t.Context(), collection, visible, nil)
			require.NoError(t, err)
			defer restored.release()

			// A segment can be sealed without rewriting its files. Its row offsets
			// must still match the growing view, including at historical timestamps.
			info := proto.CloneOf(loadInfoFromVisibleSegment(visible))
			require.NoError(t, binlog.DecompressBinLog(storage.InsertBinlog, info.CollectionID, info.PartitionID, info.SegmentID, info.BinlogPaths))
			sealed, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
				Collection: collection, SegmentID: info.SegmentID, SegmentType: segcore.SegmentTypeSealed, LoadInfo: info,
			})
			require.NoError(t, err)
			defer sealed.Release()
			require.NoError(t, sealed.Load(t.Context()))

			for _, segment := range []segcore.CSegment{restored.segment, sealed} {
				check(t, segment, 15, []int64{1}, []int64{10})
				check(t, segment, 25, []int64{1, 2}, []int64{10, 20})
			}
			require.True(t, proto.Equal(original, persisted), "loading must leave the shared snapshot ID-only")
		})
	}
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
					PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
						ManifestPath: tc.path,
						Statistics: &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{
							Version: 1, RowCount: int64(tc.rows), Fields: map[int64]*datapb.FieldLogicalSize{101: {PayloadBytes: 999}},
						}},
					},
					InsertMessages: []message.ImmutableMessage{newTestAssignedInsertMessage(t, "v1", 1000, checkpoint)},
				},
			}
			restored, err := newGrowingSegmentFromVisible(ctx, collection, visible, nil)
			require.NoError(t, err)
			defer restored.release()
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
			reopened, err := newGrowingSegmentFromVisible(ctx, collection, visible, nil)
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
					PersistedStorage: &streamingpb.L1SegmentPersistedStorage{ManifestPath: tc.path},
					InsertMessages:   tc.wal,
				},
			}
			restored, err := newGrowingSegmentFromVisible(t.Context(), readCollection, visible, nil)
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
				PersistedStorage: &streamingpb.L1SegmentPersistedStorage{ManifestPath: path},
				InsertMessages:   []message.ImmutableMessage{newTestAssignedInsertMessage(t, "v1", 2000, checkpoint)},
			},
		}
		restored, err := newGrowingSegmentFromVisible(t.Context(), collection, visible, nil)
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
