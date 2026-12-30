package l0materializer

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func setupL0Writer(t *testing.T, v3, enabled bool, legacy string, register func(context.Context, *datapb.SaveBinlogPathsRequest) error) (*SyncMaterializer, storage.ChunkManager) {
	t.Helper()
	paramtable.Init()
	p := paramtable.Get()
	root := t.TempDir()
	for item, value := range map[*paramtable.ParamItem]string{
		&p.CommonCfg.StorageType: "local", &p.LocalStorageCfg.Path: root,
		&p.CommonCfg.UseLoonFFI: strconv.FormatBool(v3), &p.CommonCfg.EnablePackedL0Deltalog: strconv.FormatBool(enabled),
		&p.DataNodeCfg.DeltalogFormat: legacy,
	} {
		old := item.SwapTempValue(value)
		t.Cleanup(func() { item.SwapTempValue(old) })
	}
	b := broker.NewCoordBroker(nil, 1)
	save := mockey.Mock(mockey.GetMethod(b, "SaveBinlogPaths")).To(register).Build()
	t.Cleanup(func() { save.UnPatch() })
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	return NewSyncMaterializer(cm, allocator.NewLocalAllocator(1, 10000),
		syncmgr.BrokerMetaWriter(b, 1, retry.Attempts(1))), cm
}

func TestStreamingL0Format(t *testing.T) {
	for _, v3 := range []bool{false, true} {
		for _, enabled := range []bool{false, true} {
			for _, legacy := range []string{"json", "parquet"} {
				t.Run(fmt.Sprintf("v3=%t/enabled=%t/%s", v3, enabled, legacy), func(t *testing.T) {
					var registered []*datapb.SaveBinlogPathsRequest
					writer, cm := setupL0Writer(t, v3, enabled, legacy, func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
						registered = append(registered, proto.Clone(req).(*datapb.SaveBinlogPathsRequest))
						return nil
					})
					ctx := t.Context()
					ints := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}}
					strs := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"k42"}}}}
					req := MaterializeRequest{VChannel: "p1_1v0", TargetTimeTick: 150, Entries: []*streamingpb.TransformLogEntry{
						deleteEntry(100, 10, ints), deleteEntry(120, 10, ints),
						deleteEntry(130, 20, strs), deleteEntry(150, 20, strs),
					}}
					require.NoError(t, writer.Materialize(ctx, req))
					require.Len(t, registered, 2)
					for _, reg := range registered {
						require.Equal(t, datapb.SegmentLevel_L0, reg.GetSegLevel())
						require.Equal(t, storage.StorageV2, reg.GetStorageVersion())
						require.Empty(t, reg.GetManifestPath())
						require.Len(t, reg.GetDeltalogs(), 1)
						require.Len(t, reg.GetDeltalogs()[0].GetBinlogs(), 1)
						file := reg.Deltalogs[0].Binlogs[0]
						require.Contains(t, file.LogPath, "/delta_log/")
						require.EqualValues(t, 2, file.EntriesNum)
						pk, timestamps := storage.PrimaryKey(storage.NewInt64PrimaryKey(42)), []uint64{100, 120}
						if reg.GetPartitionID() == 20 {
							pk, timestamps = storage.NewVarCharPrimaryKey("k42"), []uint64{130, 150}
						}
						expected := storage.NewDeleteData([]storage.PrimaryKey{pk, pk}, timestamps)
						require.Equal(t, expected.Size(), file.MemorySize)
						require.Equal(t, expected.Size(), reg.GetStats().GetDeltaBinlogSize())
						require.Equal(t, timestamps[0], file.TimestampFrom)
						require.Equal(t, timestamps[1], file.TimestampTo)
						b, err := cm.Read(ctx, file.LogPath)
						require.NoError(t, err)
						require.EqualValues(t, len(b), file.LogSize)
						if v3 && enabled {
							require.Equal(t, "PAR1", string(b[:4]))
						} else {
							require.Equal(t, uint32(storage.MagicNumber), common.Endian.Uint32(b))
							br, err := storage.NewBinlogReader(b)
							require.NoError(t, err)
							require.Equal(t, legacy == "parquet", br.Extras["version"] == storage.MultiField)
							br.Close()
						}
						// Deliberately omit the catalog bound for a full scan.
						r, err := storage.NewL0DeltalogReader(ctx, pk.Type(), file.LogPath,
							storage.WithDeltalogReadAt(cm.ReadAt), storage.WithDownloader(cm.MultiRead), storage.WithStorageConfig(packed.CreateStorageConfig()))
						require.NoError(t, err)
						got := &storage.DeleteData{}
						err = storage.VisitDeltalog(ctx, r, pk.Type(), func(batch *storage.DeleteBatch) error {
							batch.AppendBatchTo(got)
							return nil
						})
						require.NoError(t, r.Close())
						require.NoError(t, err)
						require.Equal(t, file.EntriesNum, got.RowCount)
						require.Equal(t, expected.Pks, got.Pks)
						require.Equal(t, expected.Tss, got.Tss)
					}
				})
			}
		}
	}
}

func TestStreamingL0RegistrationRetry(t *testing.T) {
	paramtable.Init()
	rows := metrics.DataNodeWriteDataCount.WithLabelValues(paramtable.GetStringNodeID(), metrics.StreamingDataSourceLabel, metrics.DeleteLabel, "1")
	beforeRows := testutil.ToFloat64(rows)
	files := metrics.L0DeltalogRegisteredFiles.WithLabelValues("packed")
	sizes := metrics.L0DeltalogRegisteredBytes.WithLabelValues("packed")
	beforeFiles, beforeSize := testutil.ToFloat64(files), testutil.ToFloat64(sizes)
	var attempts []*datapb.SaveBinlogPathsRequest
	writer, cm := setupL0Writer(t, true, true, "json", func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
		attempts = append(attempts, proto.Clone(req).(*datapb.SaveBinlogPathsRequest))
		if len(attempts) == 2 {
			return context.DeadlineExceeded
		}
		return nil
	})
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}}
	req := MaterializeRequest{
		VChannel: "p1_1v0", TargetTimeTick: 120, MaxRows: 1, outputs: make(batchOutputs),
		Entries: []*streamingpb.TransformLogEntry{deleteEntry(100, 10, ids), deleteEntry(120, 10, ids)},
	}
	ctx := t.Context()
	require.ErrorIs(t, writer.Materialize(ctx, req), context.DeadlineExceeded)
	require.Len(t, attempts, 2)
	require.Equal(t, beforeFiles+1, testutil.ToFloat64(files))
	paramtable.Get().CommonCfg.EnablePackedL0Deltalog.SwapTempValue("false")
	require.NoError(t, writer.Materialize(ctx, req))
	require.Len(t, attempts, 3)
	require.True(t, proto.Equal(attempts[1], attempts[2]), "a lost ack must retry the same segment and file")
	require.Equal(t, beforeFiles+2, testutil.ToFloat64(files))
	require.Equal(t, beforeRows+2, testutil.ToFloat64(rows))
	total := int64(0)
	for _, registered := range attempts[:2] {
		file := registered.Deltalogs[0].Binlogs[0]
		size, err := cm.Size(ctx, file.LogPath)
		require.NoError(t, err)
		total += size
	}
	require.Equal(t, beforeSize+float64(total), testutil.ToFloat64(sizes))
	require.NoError(t, writer.Materialize(ctx, req))
	require.Len(t, attempts, 3)
}

func TestStreamingL0RetiredChannelDoesNotCount(t *testing.T) {
	files := metrics.L0DeltalogRegisteredFiles.WithLabelValues("packed")
	before := testutil.ToFloat64(files)
	writer, _ := setupL0Writer(t, true, true, "json", func(context.Context, *datapb.SaveBinlogPathsRequest) error {
		return merr.WrapErrChannelNotFound("p1_1v0")
	})
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
	require.NoError(t, writer.Materialize(t.Context(), MaterializeRequest{
		VChannel: "p1_1v0", TargetTimeTick: 100, Entries: []*streamingpb.TransformLogEntry{deleteEntry(100, 10, ids)},
	}))
	require.Equal(t, before, testutil.ToFloat64(files))
}

func TestStreamingL0DeleteAndUpdateAtSameTick(t *testing.T) {
	var files []*datapb.Binlog
	writer, _ := setupL0Writer(t, true, true, "json", func(_ context.Context, req *datapb.SaveBinlogPathsRequest) error {
		files = append(files, req.GetDeltalogs()[0].GetBinlogs()[0])
		return nil
	})
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}}
	update := messageutil.BuildTransformLogEntry(updateForPartition("p_1v0", 100, 7, 10, 8, 9), messageutil.TransformEntryOption{})
	req := MaterializeRequest{
		VChannel: "p_1v0", TargetTimeTick: 100, outputs: make(batchOutputs),
		SchemaAt: func(uint64) *schemapb.CollectionSchema { return testUpdateSchema() },
		Entries:  []*streamingpb.TransformLogEntry{deleteEntry(100, 10, ids), update},
	}
	require.NoError(t, writer.Materialize(t.Context(), req))
	require.Len(t, files, 2, "a DELETE acknowledgement must not skip an UPDATE at the same partition and TimeTick")
	var updateCounts []int64
	for _, log := range files {
		updateCounts = append(updateCounts, log.GetUpdateKeys())
		reader, err := file.OpenParquetFile(log.GetLogPath(), false)
		require.NoError(t, err)
		require.EqualValues(t, 1, reader.NumRows())
		version := reader.MetaData().KeyValueMetadata().FindValue("delta_format_version")
		if log.GetUpdateKeys() == 0 {
			require.Nil(t, version)
		} else {
			require.NotNil(t, version)
			require.Equal(t, "1", *version)
		}
		require.NoError(t, reader.Close())
	}
	require.ElementsMatch(t, []int64{0, 2}, updateCounts)
}
