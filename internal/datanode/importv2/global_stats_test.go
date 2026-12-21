package importv2

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestUnsortedImportWritesOneDiffAfterAllBatches(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	manager := NewTaskManager()
	req := &datapb.ImportRequest{
		CollectionID: 10, TaskID: 11, Vchannels: []string{"ch"}, IDRange: &datapb.IDRange{Begin: 70, End: 71},
		RequestSegments: []*datapb.ImportRequestSegment{{SegmentID: 12, PartitionID: 20, Vchannel: "ch"}},
		StorageVersion:  storage.StorageV3, UseLoonFfi: true, StorageConfig: &indexpb.StorageConfig{RootPath: cm.RootPath()},
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, DataType: schemapb.DataType_SparseFloatVector},
		}},
		GlobalStatsTargets: []*datapb.GlobalStatsDiffTarget{{FieldId: 101, Format: "map"}},
	}
	task := NewImportTask(req, manager, nil, cm, taskcommon.Resource{}).(*ImportTask)
	defer task.Cancel()
	manager.Add(task)
	for i := 1; i <= 2; i++ {
		stats := storage.NewBM25Stats()
		stats.Append(map[uint32]float32{7: float32(i)})
		batch := map[int64]*storage.BM25Stats{101: stats}
		task.collectGlobalStats("ch", 12, batch)
		require.Contains(t, batch, int64(101))
		task.metaCaches["ch"].UpdateSegments(metacache.UpdateNumOfRows(int64(i)), metacache.WithSegmentIDs(12))
		manager.Update(11, UpdateSegmentInfo(&datapb.ImportSegmentInfo{
			SegmentID: 12, ImportedRows: int64(i), ManifestPath: "published",
			Stats: &datapb.Statistics{InsertBinlogCount: int64(i)},
		}))
	}
	defer mockey.Mock((*ImportTask).executeFiles).Return([]*conc.Future[any]{}).Build().UnPatch()
	require.NoError(t, conc.BlockOnAll(task.Execute()...))
	require.Empty(t, manager.Get(11).(*ImportTask).metaCaches)
	info := manager.Get(11).(*ImportTask).segmentsInfo[12]
	require.EqualValues(t, 2, info.GetImportedRows())
	require.Equal(t, "published", info.GetManifestPath())
	require.EqualValues(t, 2, info.GetStats().GetInsertBinlogCount())
	require.Len(t, info.GetGlobalStats(), 1)
	delta := info.GetGlobalStats()[0]
	require.Equal(t, "map", delta.GetFormat())
	require.Equal(t, []int64{70}, delta.GetFileIds())
	data, err := cm.Read(ctx, storage.GlobalBM25DiffPath(cm.RootPath(), 10, "ch", 101, 70))
	require.NoError(t, err)
	stats, err := storage.DecodeBM25StatsMap(data)
	require.NoError(t, err)
	require.EqualValues(t, 2, stats.NumRow())
	require.EqualValues(t, 3, stats.NumToken())
}

func TestImportKeepsOneSegmentPolicyAcrossBatches(t *testing.T) {
	paramtable.Init()
	keep := &paramtable.Get().DataCoordCfg.KeepSegmentStats
	previous := keep.SwapTempValue("false")
	t.Cleanup(func() { keep.SwapTempValue(previous) })
	for _, version := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		req := &datapb.ImportRequest{
			CollectionID: 10, Vchannels: []string{"ch"}, StorageVersion: version,
			Schema:             &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}},
			RequestSegments:    []*datapb.ImportRequestSegment{{SegmentID: 12, PartitionID: 20, Vchannel: "ch"}},
			GlobalStatsTargets: []*datapb.GlobalStatsDiffTarget{{FieldId: 101, Format: "map"}},
		}
		keep.SwapTempValue("false")
		task := NewImportTask(req, NewTaskManager(), nil, nil, taskcommon.Resource{}).(*ImportTask)
		t.Cleanup(task.Cancel)
		for range 2 {
			batch := map[int64]*storage.BM25Stats{101: storage.NewBM25Stats(), 102: storage.NewBM25Stats()}
			batch[101].Append(map[uint32]float32{1: 2})
			task.collectGlobalStats("ch", 12, batch)
			require.NotContains(t, batch, int64(101))
			require.Contains(t, batch, int64(102))
			keep.SwapTempValue("true")
		}
		segment, ok := task.metaCaches["ch"].GetSegmentByID(12)
		require.True(t, ok)
		require.EqualValues(t, 2, segment.GetBM25Stats().Field(101).NumRow())
	}
}
