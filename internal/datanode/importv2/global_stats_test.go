package importv2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestUnsortedImportPublishesOneReceiptAfterAllBatches(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().LocalStorageCfg.Path.Key
	paramtable.Get().Save(key, t.TempDir())
	t.Cleanup(func() { paramtable.Get().Reset(key) })
	for _, tc := range []struct {
		name  string
		stage bool
		fail  error
	}{
		{"direct", false, nil},
		{"replay", true, nil},
		{"last sync fails", true, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			manager := NewTaskManager()
			mgr := syncmgr.NewMockSyncManager(t)
			req := &datapb.ImportRequest{
				CollectionID: 10, TaskID: 11, Vchannels: []string{"ch"}, IDRange: &datapb.IDRange{Begin: 70, End: 72},
				RequestSegments: []*datapb.ImportRequestSegment{{SegmentID: 12, PartitionID: 20, Vchannel: "ch"}},
				StorageVersion:  storage.StorageV3, UseLoonFfi: true, StorageConfig: &indexpb.StorageConfig{RootPath: cm.RootPath()},
				Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
				}, Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101}}}},
				GlobalStatsTargets: []*datapb.GlobalStatsDiffTarget{{FieldId: 101, Format: "map"}},
			}
			task := NewImportTask(req, manager, mgr, cm, taskcommon.Resource{}).(*ImportTask)
			defer task.Cancel()
			manager.Add(task)
			outputs := task.newOutputs()
			outputs.plan.Stage = tc.stage
			task.metaCaches["ch"].UpdateSegments(metacache.UpdateNumOfRows(2), metacache.WithSegmentIDs(12))
			for _, syncErr := range []error{nil, tc.fail} {
				future := conc.Go(func() (struct{}, error) { return struct{}{}, syncErr })
				mgr.EXPECT().SyncDataWithChunkManager(mock.Anything, mock.Anything, mock.Anything).Return(future, nil).Once()
			}
			for i := 1; i <= 2; i++ {
				require.NoError(t, outputs.append(12, outputs.spill.Share, func() (storage.Record, error) {
					row := typeutil.CreateSparseFloatRow([]uint32{7}, []float32{float32(i)})
					data := &storage.InsertData{Data: map[int64]storage.FieldData{
						100: &storage.Int64FieldData{Data: []int64{int64(i)}},
						101: &storage.SparseFloatVectorFieldData{SparseFloatArray: schemapb.SparseFloatArray{Contents: [][]byte{row}}},
					}}
					return storage.NewSelectedRecord(data, req.Schema, []int{0}, true)
				}))
			}
			require.Empty(t, manager.Get(11).(*ImportTask).segmentsInfo)
			err := conc.BlockOnAll(outputs.finish(nil, manager, 11, task.metaCaches)...)
			result := manager.Get(11).(*ImportTask)
			if tc.fail != nil {
				require.ErrorIs(t, err, tc.fail)
				require.Empty(t, result.segmentsInfo)
				return
			}
			require.NoError(t, err)
			segment, _ := task.metaCaches["ch"].GetSegmentByID(12)
			retained, _, err := segment.GetBM25Stats().Serialize()
			require.NoError(t, err)
			require.Empty(t, retained)
			info := result.segmentsInfo[12]
			require.EqualValues(t, 2, info.GetImportedRows())
			require.Len(t, info.GetGlobalStats(), 1)
			delta := info.GetGlobalStats()[0]
			require.Equal(t, "map", delta.GetFormat())
			require.Equal(t, []int64{70, 71}, delta.GetFileIds())
			total := storage.NewBM25Stats()
			for _, id := range delta.GetFileIds() {
				data, err := cm.Read(ctx, storage.GlobalBM25DiffPath(cm.RootPath(), 10, "ch", 101, id))
				require.NoError(t, err)
				stats, err := storage.DecodeBM25StatsMap(data)
				require.NoError(t, err)
				total.Merge(stats)
			}
			require.EqualValues(t, 2, total.NumRow())
			require.EqualValues(t, 3, total.NumToken())
		})
	}
}

func TestImportKeepsOneSegmentPolicyAcrossBatches(t *testing.T) {
	paramtable.Init()
	keep := &paramtable.Get().DataCoordCfg.KeepSegmentStats
	previous := keep.SwapTempValue("false")
	t.Cleanup(func() { keep.SwapTempValue(previous) })
	for _, version := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		req := &datapb.ImportRequest{
			CollectionID: 10, Vchannels: []string{"ch"}, StorageVersion: version, IDRange: &datapb.IDRange{Begin: 1, End: 3},
			Schema:             &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}},
			RequestSegments:    []*datapb.ImportRequestSegment{{SegmentID: 12, PartitionID: 20, Vchannel: "ch"}},
			GlobalStatsTargets: []*datapb.GlobalStatsDiffTarget{{FieldId: 101, Format: "map"}},
		}
		keep.SwapTempValue("false")
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		task := NewImportTask(req, NewTaskManager(), nil, cm, taskcommon.Resource{}).(*ImportTask)
		w := &segmentWriter{segment: req.RequestSegments[0]}
		t.Cleanup(task.Cancel)
		for range 2 {
			batch := map[int64]*storage.BM25Stats{101: storage.NewBM25Stats(), 102: storage.NewBM25Stats()}
			batch[101].Append(map[uint32]float32{1: 2})
			require.NoError(t, task.writeGlobalStats(t.Context(), w, 1, batch))
			require.NotContains(t, batch, int64(101))
			require.Contains(t, batch, int64(102))
			keep.SwapTempValue("true")
		}
		require.Len(t, w.globalStats, 1)
		require.Equal(t, []int64{1, 2}, w.globalStats[0].FileIds)
	}
}
