package segments

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/segments/state"
	storage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SegmentSuite struct {
	suite.Suite
	rootPath     string
	chunkManager storage.ChunkManager

	// Data
	manager      *Manager
	collectionID int64
	partitionID  int64
	segmentID    int64
	collection   *Collection
	sealed       Segment
	growing      Segment
}

func (suite *SegmentSuite) SetupSuite() {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
}

func (suite *SegmentSuite) SetupTest() {
	var err error
	ctx := context.Background()
	msgLength := 100

	suite.rootPath = suite.T().Name()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	initcore.InitRemoteChunkManager(paramtable.Get())
	localDataRootPath := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)
	initcore.InitLocalChunkManager(localDataRootPath)
	initcore.InitMmapManager(paramtable.Get(), 1)
	initcore.InitTieredStorage(paramtable.Get())

	suite.collectionID = 100
	suite.partitionID = 10
	suite.segmentID = 1

	suite.manager = NewManager()
	schema := mock_segcore.GenTestCollectionSchema("test-reduce", schemapb.DataType_Int64, true)
	indexMeta := mock_segcore.GenTestIndexMeta(suite.collectionID, schema)
	suite.manager.Collection.PutOrRef(suite.collectionID,
		schema,
		indexMeta,
		&querypb.LoadMetaInfo{
			LoadType:     querypb.LoadType_LoadCollection,
			CollectionID: suite.collectionID,
			PartitionIDs: []int64{suite.partitionID},
		},
	)
	suite.collection = suite.manager.Collection.Get(suite.collectionID)

	suite.sealed, err = NewSegment(ctx,
		suite.collection,
		suite.manager.Segment,
		SegmentTypeSealed,
		0,
		&querypb.SegmentLoadInfo{
			CollectionID:  suite.collectionID,
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			Level:         datapb.SegmentLevel_Legacy,
			NumOfRows:     int64(msgLength),
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 101,
					Binlogs: []*datapb.Binlog{
						{
							LogSize:    10086,
							MemorySize: 10086,
						},
					},
				},
			},
		},
	)
	suite.Require().NoError(err)

	binlogs, _, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)
	g, err := suite.sealed.(*LocalSegment).StartLoadData()
	suite.Require().NoError(err)
	for _, binlog := range binlogs {
		err = suite.sealed.(*LocalSegment).LoadFieldData(ctx, binlog.FieldID, int64(msgLength), binlog)
		suite.Require().NoError(err)
	}
	g.Done(nil)

	suite.growing, err = NewSegment(ctx,
		suite.collection,
		suite.manager.Segment,
		SegmentTypeGrowing,
		0,
		&querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID + 1,
			CollectionID:  suite.collectionID,
			PartitionID:   suite.partitionID,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			Level:         datapb.SegmentLevel_Legacy,
		},
	)
	suite.Require().NoError(err)

	insertMsg, err := mock_segcore.GenInsertMsg(suite.collection.GetCCollection(), suite.partitionID, suite.growing.ID(), msgLength)
	suite.Require().NoError(err)
	insertRecord, _, err := storage.TransferInsertMsgToInsertRecord(suite.collection.Schema(), insertMsg)
	suite.Require().NoError(err)
	err = InsertForTest(ctx, suite.growing, insertMsg.RowIDs, insertMsg.Timestamps, insertRecord)
	suite.Require().NoError(err)

	suite.manager.Segment.Put(context.Background(), SegmentTypeSealed, suite.sealed)
	suite.manager.Segment.Put(context.Background(), SegmentTypeGrowing, suite.growing)
}

func (suite *SegmentSuite) TearDownTest() {
	ctx := context.Background()
	suite.sealed.Release(context.Background())
	suite.growing.Release(context.Background())
	DeleteCollection(suite.collection)
	suite.chunkManager.RemoveWithPrefix(ctx, suite.rootPath)
}

func (suite *SegmentSuite) TestLoadInfo() {
	// sealed segment has load info
	suite.NotNil(suite.sealed.LoadInfo())
	// growing segment has no load info
	suite.NotNil(suite.growing.LoadInfo())
}

func TestCompactSegmentLoadInfoForRuntime(t *testing.T) {
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    11,
		PartitionID:  22,
		CollectionID: 33,
		DbID:         44,
		BinlogPaths: []*datapb.FieldBinlog{{
			FieldID:     101,
			ChildFields: []int64{101, 102},
			Binlogs: []*datapb.Binlog{{
				EntriesNum:    10,
				TimestampFrom: 1000,
				TimestampTo:   2000,
				LogPath:       "files/binlog/101",
				LogSize:       4096,
				LogID:         55,
				MemorySize:    8192,
			}},
		}},
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{
				LogPath:    "files/stats/101",
				LogSize:    128,
				MemorySize: 128,
			}},
		}},
		Deltalogs: []*datapb.FieldBinlog{{
			FieldID: 101,
			Binlogs: []*datapb.Binlog{{
				LogPath: "files/delta/101",
			}},
		}},
		IndexInfos: []*querypb.FieldIndexInfo{{
			FieldID:        101,
			IndexID:        66,
			IndexFilePaths: []string{"files/index/101"},
		}},
		InsertChannel:        "by-dev-rootcoord-dml_0_33v0",
		StartPosition:        &msgpb.MsgPosition{ChannelName: "ch", MsgID: []byte("start")},
		DeltaPosition:        &msgpb.MsgPosition{ChannelName: "ch", MsgID: []byte("delta")},
		Level:                datapb.SegmentLevel_L1,
		StorageVersion:       2,
		IsSorted:             true,
		TextStatsLogs:        map[int64]*datapb.TextIndexStats{101: {FieldID: 101}},
		Bm25Logs:             []*datapb.FieldBinlog{{FieldID: 102}},
		JsonKeyStatsLogs:     map[int64]*datapb.JsonKeyStats{101: {FieldID: 101}},
		Priority:             commonpb.LoadPriority_HIGH,
		ManifestPath:         "files/manifest",
		DataVersion:          7,
		UseTakeForOutput:     true,
		EstimatedBytesPerRow: 64,
		CommitTimestamp:      12345,
	}

	compact := compactSegmentLoadInfoForRuntime(loadInfo, nil)
	assert.EqualValues(t, 64, compact.GetEstimatedBytesPerRow())
	assert.Equal(t, loadInfo.GetSegmentID(), compact.GetSegmentID())
	assert.Equal(t, loadInfo.GetManifestPath(), compact.GetManifestPath())
	assert.Equal(t, loadInfo.GetDataVersion(), compact.GetDataVersion())
	assert.Equal(t, loadInfo.GetStorageVersion(), compact.GetStorageVersion())
	assert.Equal(t, loadInfo.GetDeltalogs(), compact.GetDeltalogs())
	assert.Empty(t, compact.GetIndexInfos())
	assert.Empty(t, compact.GetTextStatsLogs())
	assert.Empty(t, compact.GetBm25Logs())
	assert.Empty(t, compact.GetJsonKeyStatsLogs())
	assert.Empty(t, compact.GetBinlogPaths())
	assert.Empty(t, compact.GetStatslogs())

	loadInfo.NumOfRows = 8
	external := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, ExternalField: "value"}}}
	sampled := compactSegmentLoadInfoForRuntime(loadInfo, external)
	assert.EqualValues(t, 1024, sampled.GetEstimatedBytesPerRow())
	assert.EqualValues(t, 64, loadInfo.GetEstimatedBytesPerRow())

	loadInfo.StartPosition.ChannelName = "mutated"
	assert.Equal(t, "ch", compact.GetStartPosition().GetChannelName())
}

func TestCompactLoadInfoForRuntimeCachesResourceUsage(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapJSONStats.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapJSONStats.Key)
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key)
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key, "1.0")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key)
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.JSONKeyStatsExpansionFactor.Key, "3.0")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.JSONKeyStatsExpansionFactor.Key)
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TextIndexExpansionFactor.Key, "2.0")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TextIndexExpansionFactor.Key)

	schema := &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{{
			FieldID:  101,
			Name:     "field_101",
			DataType: schemapb.DataType_Int64,
		}},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:      11,
		PartitionID:    22,
		CollectionID:   33,
		Level:          datapb.SegmentLevel_L1,
		StorageVersion: storage.StorageV3,
		ManifestPath:   "files/manifest",
		Stats: &datapb.Statistics{
			LoadResource: &datapb.LoadResourceStatistics{
				ColumnGroups: []*datapb.ColumnGroupStatistics{{
					GroupId:    101,
					FieldIds:   []int64{101, 999}, // field 999 was dropped from the current schema
					MemorySize: 4096,
				}},
			},
		},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion, MemorySize: 100},
		},
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			101: {FieldID: 101, MemorySize: 200},
		},
	}
	segment := &LocalSegment{baseSegment: baseSegment{
		collection:         NewTestCollection(loadInfo.GetCollectionID(), querypb.LoadType_LoadCollection, schema),
		segmentType:        SegmentTypeSealed,
		loadInfo:           atomic.NewPointer(loadInfo),
		resourceUsageCache: atomic.NewPointer[ResourceUsage](nil),
	}}

	FinalizeLoad(segment)

	assert.Empty(t, segment.LoadInfo().GetBinlogPaths())
	assert.Nil(t, segment.LoadInfo().GetStats())
	cached := segment.resourceUsageCache.Load()
	if assert.NotNil(t, cached) {
		assert.EqualValues(t, 4796, cached.MemorySize)
	}
	assert.EqualValues(t, 4796, segment.ResourceUsageEstimate().MemorySize)
}

func (suite *SegmentSuite) TestSyncFieldJSONStatsFromLoadInfo() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnabledJSONKeyStats.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.EnabledJSONKeyStats.Key)

	segment := suite.sealed.(*LocalSegment)
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		PartitionID:  suite.partitionID,
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			102: {
				FieldID:                102,
				BuildID:                5001,
				Version:                3,
				JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
			},
		},
	}
	segment.syncFieldJSONStatsFromLoadInfo(context.Background(), loadInfo)

	stats := segment.GetFieldJSONIndexStats()
	suite.Require().Len(stats, 1)
	suite.EqualValues(102, stats[102].GetFieldID())
	suite.EqualValues(5001, stats[102].GetBuildID())
	suite.EqualValues(3, stats[102].GetVersionID())
	suite.EqualValues(common.JSONStatsDataFormatVersion, stats[102].GetDataFormatVersion())

	stats[102].BuildID = 9999
	suite.EqualValues(5001, segment.GetFieldJSONIndexStats()[102].GetBuildID())

	invalidLoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		PartitionID:  suite.partitionID,
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			102: {
				FieldID:                102,
				BuildID:                5002,
				Version:                4,
				JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion - 1,
			},
		},
	}
	segment.syncFieldJSONStatsFromLoadInfo(context.Background(), invalidLoadInfo)
	suite.Empty(segment.GetFieldJSONIndexStats())

	replacementLoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		CollectionID: suite.collectionID,
		PartitionID:  suite.partitionID,
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			103: {
				FieldID:                103,
				BuildID:                6001,
				Version:                1,
				JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
			},
		},
	}
	segment.syncFieldJSONStatsFromLoadInfo(context.Background(), replacementLoadInfo)
	stats = segment.GetFieldJSONIndexStats()
	suite.Require().Len(stats, 1)
	suite.Nil(stats[102])
	suite.EqualValues(6001, stats[103].GetBuildID())
}

func (suite *SegmentSuite) TestResourceUsageEstimate() {
	// growing segment has resource usage
	// growing segment can not estimate resource usage
	usage := suite.growing.ResourceUsageEstimate()
	suite.Zero(usage.MemorySize)
	suite.Zero(usage.DiskSize)
	// sealed segment has resource usage
	usage = suite.sealed.ResourceUsageEstimate()
	// mmap is on
	suite.NotZero(usage.MemorySize)
	suite.Zero(usage.DiskSize)
	suite.Zero(usage.MmapFieldCount)
}

func (suite *SegmentSuite) TestDelete() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pks := storage.NewInt64PrimaryKeys(2)
	pks.AppendRaw(0, 1)

	// Test for sealed
	rowNum := suite.sealed.RowNum()
	err := suite.sealed.Delete(ctx, pks, []uint64{1000, 1000})
	suite.NoError(err)

	suite.Equal(rowNum-int64(pks.Len()), suite.sealed.RowNum())
	suite.Equal(rowNum, suite.sealed.InsertCount())

	// Test for growing
	rowNum = suite.growing.RowNum()
	err = suite.growing.Delete(ctx, pks, []uint64{1000, 1000})
	suite.NoError(err)

	suite.Equal(rowNum-int64(pks.Len()), suite.growing.RowNum())
	suite.Equal(rowNum, suite.growing.InsertCount())
}

func (suite *SegmentSuite) TestHasRawData() {
	has := suite.growing.HasRawData(mock_segcore.SimpleFloatVecField.ID)
	suite.True(has)
	has = suite.sealed.HasRawData(mock_segcore.SimpleFloatVecField.ID)
	suite.True(has)
}

func (suite *SegmentSuite) TestCASVersion() {
	segment := suite.sealed

	curVersion := segment.Version()
	suite.False(segment.CASVersion(curVersion-1, curVersion+1))
	suite.NotEqual(curVersion+1, segment.Version())

	suite.True(segment.CASVersion(curVersion, curVersion+1))
	suite.Equal(curVersion+1, segment.Version())
}

// TestDeleteSameTimestampAcrossBatches reproduces the DumpSnapshot Assert failure
// caused by proxy splitting a large DELETE operation into multiple messages that
// cross timetick boundaries. All split messages share the same TSO timestamp,
// so consecutive StreamPush calls can insert entries with the same timestamp but
// smaller row_ids — landing BEFORE the DumpSnapshot cursor in the sorted skip list.
//
// Scenario:
//  1. Batch 1: Delete PKs [50,60,70,80,90] at ts=1000 → DumpSnapshot creates cursor
//  2. Batch 2: Delete PKs [10,20,30] at ts=[1000,1000,1001] → entries (1000,10),(1000,20)
//     are sorted BEFORE the cursor, but accessor.size() counts them.
//     Iterator from cursor can't reach them → old code Assert, new code rebuilds.
func (suite *SegmentSuite) TestDeleteSameTimestampAcrossBatches() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Set DELETE_DUMP_BATCH_SIZE to a small value so DumpSnapshot triggers easily
	initcore.UpdateDefaultDeleteDumpBatchSize(3)
	defer initcore.UpdateDefaultDeleteDumpBatchSize(10000)

	// Batch 1: delete PKs with higher row_ids at timestamp 1000
	// This triggers DumpSnapshot which sets cursor after processing 3 entries.
	// Skip list: (1000,50),(1000,60),(1000,70),(1000,80),(1000,90)
	// DumpSnapshot processes first 3 → cursor at (1000,80)
	pks1 := storage.NewInt64PrimaryKeys(5)
	pks1.AppendRaw(50, 60, 70, 80, 90)
	err := suite.sealed.Delete(ctx, pks1, []uint64{1000, 1000, 1000, 1000, 1000})
	suite.NoError(err)

	// Batch 2: delete PKs with LOWER row_ids at the SAME timestamp 1000,
	// plus one entry at ts=1001 to bypass lastDeltaTimestamp check (1000 >= 1001 is false).
	//
	// InternalPush inserts: (1000,10),(1000,20) → BEFORE cursor (1000,80)
	//                       (1001,30)           → AFTER cursor
	//
	// DumpSnapshot sees: total=8, dumped=3, remaining=5 > BATCH_SIZE(3)
	// But only 3 entries exist from cursor to end: (1000,80),(1000,90),(1001,30)
	// For loop consumes all 3 → iterator reaches end() → triggers rebuild (or Assert in old code)
	pks2 := storage.NewInt64PrimaryKeys(3)
	pks2.AppendRaw(10, 20, 30)
	err = suite.sealed.Delete(ctx, pks2, []uint64{1000, 1000, 1001})
	suite.NoError(err)

	// If we reach here without crash/panic, the rebuild fix works correctly.
	// Verify all 8 deletes were applied.
	suite.Equal(int64(100-8), suite.sealed.RowNum())
	suite.Equal(int64(100), suite.sealed.InsertCount())
}

// Exercise the production file codec and native sealed segment together.
// Only manifest discovery and the storage root are local to this test.
func (suite *SegmentSuite) TestLoadDeltaData_HistoricalUpdates() {
	t := suite.T()
	ctx := t.Context()
	local := suite.sealed.(*LocalSegment)
	loader := &segmentLoader{manager: suite.manager, cm: suite.chunkManager}
	info := proto.Clone(local.LoadInfo()).(*querypb.SegmentLoadInfo)
	field := mustFindFieldByType(t, suite.collection.Schema(), schemapb.DataType_Int32)
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	defer mockey.Mock(createStorageConfig).Return(cfg).Build().UnPatch()
	layout := deltacodec.Layout{
		CollectionID: info.CollectionID, PartitionID: info.PartitionID, VChannel: info.InsertChannel,
		PKType: schemapb.DataType_Int64, Fields: []deltacodec.Field{{ID: field.FieldID, Type: field.DataType}},
	}
	row := func(ts uint64, value int32) deltacodec.Row {
		return deltacodec.Row{
			Operation: deltacodec.Update, TimeTick: ts,
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 9999}}}},
			Assignments: []*messagespb.UpdateAssignment{{FieldId: field.FieldID, Literal: &schemapb.UpdateLiteral{
				Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: value}}},
			}}},
		}
	}
	write := func(name string, rows ...deltacodec.Row) *datapb.Binlog {
		path := filepath.Join(cfg.RootPath, name)
		_, err := storage.WriteMutationDelta(ctx, path, storage.MutationDelta{Layout: layout, Rows: rows}, cfg, nil)
		require.NoError(t, err)
		return &datapb.Binlog{LogPath: path, EntriesNum: int64(len(rows)), UpdateKeys: int64(3 * len(rows)), TimestampTo: rows[len(rows)-1].TimeTick}
	}
	expr, err := buildArrowTestRetrievePlanExpr(suite.collection.Schema(), []int64{field.FieldID})
	require.NoError(t, err)
	check := func(ts uint64, want ...int32) {
		t.Helper()
		plan, err := segcore.NewRetrievePlan(suite.collection.GetCCollection(), expr, ts, 100, 0, 0, 0)
		require.NoError(t, err)
		defer plan.Delete()
		res, err := local.RetrieveByOffsets(ctx, &segcore.RetrievePlanWithOffsets{RetrievePlan: plan, Offsets: []int64{1, 2, 3}})
		require.NoError(t, err)
		require.Len(t, res.GetFieldsData(), 1)
		require.Equal(t, want, res.GetFieldsData()[0].GetScalars().GetIntData().GetData())
	}
	older := write("older", row(100, 18))
	newer := write("newer", row(200, 35))
	info.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{newer, older}}}
	// A later DELETE for a different key must not suppress either UPDATE.
	deletes := storage.NewInt64PrimaryKeys(1)
	deletes.AppendRaw(80)
	delta, err := storage.NewDeltaDataWithData(deletes, []uint64{500})
	require.NoError(t, err)
	require.NoError(t, local.LoadDeltaData(ctx, delta))
	older.UpdateKeys++
	err = loader.LoadDeltaLogsWithoutResource(ctx, local, info)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "expected 1 rows and 4 keys")
	check(250, 1, 2, 3)
	older.UpdateKeys--
	info.CommitTimestamp = 100
	require.NoError(t, loader.LoadDeltaLogsWithoutResource(ctx, local, info))
	check(100, 1, 2, 3)
	check(200, 35, 35, 3)
	info.CommitTimestamp = 0
	require.NoError(t, loader.LoadDeltaLogsWithoutResource(ctx, local, info))
	check(99, 1, 2, 3)
	check(100, 18, 18, 3)
	check(199, 18, 18, 3)
	check(200, 35, 35, 3)

	// The TransformLog suffix can overlap the file prefix on replay.
	apply := func(r deltacodec.Row) error {
		return local.ApplyUpdates(ctx, r.TimeTick, &messagespb.UpdateMessageBody{PrimaryKeys: r.PrimaryKeys, Assignments: r.Assignments})
	}
	require.NoError(t, apply(row(200, 35)))
	require.Error(t, apply(row(200, 99)))
	require.NoError(t, apply(row(300, 44)))
	require.NoError(t, loader.LoadDeltaLogsWithoutResource(ctx, local, info))
	check(250, 35, 35, 3)
	check(300, 44, 44, 3)

	// Reload after the preparing collection has been detached. Read both
	// kinds of deltas, including an UPDATE after a DELETE in the same manifest.
	FinalizeLoad(local)
	require.NoError(t, local.DetachPreparingCollection())
	delPath := filepath.Join(cfg.RootPath, "delete")
	writer, err := storage.NewDeltalogWriter(ctx, info.CollectionID, info.PartitionID, info.SegmentID, 1,
		layout.PKType, delPath, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
	require.NoError(t, err)
	rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{storage.NewInt64PrimaryKey(81)}, []uint64{450})
	require.NoError(t, err)
	defer rec.Release()
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())
	parent := write("parent", row(350, 45))
	child := write("child", row(400, 51))
	info.Deltalogs = nil
	info.ManifestPath = "parent"
	info.ChildManifestPaths = []string{"child"}
	defer mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(func(path string, _ *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
		if path == "parent" {
			return []string{newer.LogPath, delPath, parent.LogPath}, nil
		}
		return []string{older.LogPath, child.LogPath}, nil
	}).Build().UnPatch()
	require.NoError(t, loader.LoadDeltaLogsWithoutResource(ctx, local, info))
	require.EqualValues(t, 98, local.RowNum())
	check(349, 44, 44, 3)
	check(399, 45, 45, 3)
	check(400, 51, 51, 3)
	require.EqualValues(t, 500, local.LastDeltaTimestamp())
}

// TestLoadDeltaData_LowerTsNotSkipped guards against the bug where L0-forwarded
// deletes with ts lower than the already-applied manifest-delta watermark
// were silently dropped, causing snapshot restore to retain deleted rows.
//
// Reproduction: apply a delete at a high ts (simulating segment's own _delta/
// loaded from manifest), then apply a delete for a DIFFERENT PK at a lower ts
// (simulating L0 segment delete forwarded by delegator). Both must take effect.
// Before the fix, the second call was skipped entirely via:
//
//	if s.lastDeltaTimestamp.Load() >= tss[len(tss)-1] { return nil }
func (suite *SegmentSuite) TestLoadDeltaData_LowerTsNotSkipped() {
	ctx := context.Background()

	// Phase 1: apply delete for PK=80 at ts=2000 (simulates manifest _delta/).
	pksHigh := storage.NewInt64PrimaryKeys(1)
	pksHigh.AppendRaw(80)
	ddHigh, err := storage.NewDeltaDataWithData(pksHigh, []uint64{2000})
	suite.Require().NoError(err)
	suite.Require().NoError(suite.sealed.(*LocalSegment).LoadDeltaData(ctx, ddHigh))
	suite.EqualValues(2000, suite.sealed.(*LocalSegment).LastDeltaTimestamp())

	// Phase 2: L0-forwarded delete for PK=10 at ts=1000 (LOWER than watermark).
	// Must be applied — before the fix this was silently dropped.
	pksLow := storage.NewInt64PrimaryKeys(1)
	pksLow.AppendRaw(10)
	ddLow, err := storage.NewDeltaDataWithData(pksLow, []uint64{1000})
	suite.Require().NoError(err)
	suite.Require().NoError(suite.sealed.(*LocalSegment).LoadDeltaData(ctx, ddLow))

	// Both PKs deleted => RowNum = 100 - 2 = 98.
	suite.EqualValues(98, suite.sealed.RowNum())
	// Watermark stays at max, not regresses to 1000.
	suite.EqualValues(2000, suite.sealed.(*LocalSegment).LastDeltaTimestamp())
}

// TestLoadDeltaData_UnsortedBatchAllApplied guards against the BufferForwarder
// interaction: rangeHitL0Deletions iterates L0 segments in unsorted order, so
// tss[last] is whichever L0 segment was visited last, NOT the batch max.
// A batch like tss=[1500, 500] would previously be compared as tss[1]=500
// against watermark and (if watermark >= 500) get entirely dropped, including
// the PK at ts=1500 that was ABOVE the watermark.
func (suite *SegmentSuite) TestLoadDeltaData_UnsortedBatchAllApplied() {
	ctx := context.Background()

	// Establish watermark at 1000.
	pksInit := storage.NewInt64PrimaryKeys(1)
	pksInit.AppendRaw(99)
	ddInit, err := storage.NewDeltaDataWithData(pksInit, []uint64{1000})
	suite.Require().NoError(err)
	suite.Require().NoError(suite.sealed.(*LocalSegment).LoadDeltaData(ctx, ddInit))

	// Unsorted batch: first ts=1500 (above watermark), last ts=500 (below).
	// Must apply both. Before fix: tss[last]=500 <= 1000 => entire batch dropped.
	pksMixed := storage.NewInt64PrimaryKeys(2)
	pksMixed.AppendRaw(20, 30)
	ddMixed, err := storage.NewDeltaDataWithData(pksMixed, []uint64{1500, 500})
	suite.Require().NoError(err)
	suite.Require().NoError(suite.sealed.(*LocalSegment).LoadDeltaData(ctx, ddMixed))

	suite.EqualValues(97, suite.sealed.RowNum()) // 100 - 3 deletes
	// Watermark advances to batch max, not last.
	suite.EqualValues(1500, suite.sealed.(*LocalSegment).LastDeltaTimestamp())
}

// TestLoadDeltaData_OutOfOrderKeepsEarliestDelete guards against losing a
// row's earliest delete when deletes arrive out of timestamp order, e.g. the
// segment's own deltalogs are applied before an older delete of the same row
// is forwarded from a remaining L0 segment (#52784).
func (suite *SegmentSuite) TestLoadDeltaData_OutOfOrderKeepsEarliestDelete() {
	ctx := context.Background()
	sealed := suite.sealed.(*LocalSegment)

	loadDelete := func(pk int64, ts uint64) {
		pks := storage.NewInt64PrimaryKeys(1)
		pks.AppendRaw(pk)
		dd, err := storage.NewDeltaDataWithData(pks, []uint64{ts})
		suite.Require().NoError(err)
		suite.Require().NoError(sealed.LoadDeltaData(ctx, dd))
	}
	// retrieves pk in {1, 2, 3} at ts 1000
	retrieve := func() []int64 {
		plan, err := mock_segcore.GenSimpleRetrievePlan(suite.collection.GetCCollection())
		suite.Require().NoError(err)
		res, err := sealed.Retrieve(ctx, plan)
		suite.Require().NoError(err)
		return res.GetIds().GetIntId().GetData()
	}

	loadDelete(2, 2000)
	suite.ElementsMatch([]int64{1, 2, 3}, retrieve())
	loadDelete(2, 500)
	suite.ElementsMatch([]int64{1, 3}, retrieve())
}

// TestAdvanceLastDeltaTimestamp_NeverRegresses verifies the watermark is
// monotonic: a lower-max batch after a higher-max batch must not regress it.
func (suite *SegmentSuite) TestAdvanceLastDeltaTimestamp_NeverRegresses() {
	ctx := context.Background()

	pksA := storage.NewInt64PrimaryKeys(1)
	pksA.AppendRaw(11)
	ddA, _ := storage.NewDeltaDataWithData(pksA, []uint64{5000})
	suite.Require().NoError(suite.sealed.(*LocalSegment).LoadDeltaData(ctx, ddA))
	suite.EqualValues(5000, suite.sealed.(*LocalSegment).LastDeltaTimestamp())

	pksB := storage.NewInt64PrimaryKeys(1)
	pksB.AppendRaw(12)
	ddB, _ := storage.NewDeltaDataWithData(pksB, []uint64{2000})
	suite.Require().NoError(suite.sealed.(*LocalSegment).LoadDeltaData(ctx, ddB))
	// Watermark stays at 5000, not regresses to 2000.
	suite.EqualValues(5000, suite.sealed.(*LocalSegment).LastDeltaTimestamp())
}

func (suite *SegmentSuite) TestSegmentReleased() {
	suite.sealed.Release(context.Background())

	sealed := suite.sealed.(*LocalSegment)

	suite.False(sealed.ptrLock.PinIfNotReleased())
	suite.EqualValues(0, sealed.RowNum())
	suite.EqualValues(0, sealed.MemSize())
	suite.False(sealed.HasRawData(101))

	pks := storage.NewInt64PrimaryKeys(1)
	suite.NoError(sealed.Delete(suite.T().Context(), pks, nil))
	pks.AppendRaw(1)
	suite.ErrorIs(sealed.Delete(suite.T().Context(), pks, []uint64{1000}), merr.ErrSegmentNotLoaded)
}

func (suite *SegmentSuite) TestSealedNilPKCandidateLifecycle() {
	ctx := context.Background()
	sealed := suite.sealed.(*LocalSegment)
	suite.Nil(sealed.pkCandidate)
	suite.False(sealed.PkCandidateExist())
	suite.NotPanics(func() {
		sealed.Charge()
		sealed.Refund()
	})
	suite.Nil(sealed.pkCandidate)
	suite.Nil(sealed.Stats())
	suite.Equal([]bool{true}, sealed.BatchPkExist(storage.NewBatchLocationsCache(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(42)})))

	suite.NotPanics(func() { sealed.Release(ctx, WithReleaseScope(ReleaseScopeData)) })
	suite.Nil(sealed.pkCandidate)
	suite.NotPanics(func() { sealed.Release(ctx) })
	suite.False(sealed.ptrLock.PinIfNotReleased())
	suite.NotPanics(func() { sealed.Release(ctx) })
}

func TestSegment(t *testing.T) {
	suite.Run(t, new(SegmentSuite))
}

// newTestBaseSegment creates a baseSegment for testing without requiring segcore Collection.
func newTestBaseSegment(segmentID, partitionID int64) baseSegment {
	return baseSegment{
		loadInfo: atomic.NewPointer(&querypb.SegmentLoadInfo{
			SegmentID:   segmentID,
			PartitionID: partitionID,
		}),
		version:            atomic.NewInt64(0),
		resourceUsageCache: atomic.NewPointer[ResourceUsage](nil),
		needUpdatedVersion: atomic.NewInt64(0),
	}
}

// TestBaseSegment_PkCandidateExternalCandidate tests pkCandidate wrapper methods
// with an ExternalSegmentCandidate (used for external/virtual-PK collections).
func TestBaseSegment_PkCandidateExternalCandidate(t *testing.T) {
	paramtable.Init()

	segmentID := int64(12345)
	partitionID := int64(10)
	candidate := pkoracle.NewExternalSegmentCandidate(segmentID, partitionID, SegmentTypeSealed)

	bs := newTestBaseSegment(segmentID, partitionID)
	bs.SetPKCandidate(candidate)

	// PkCandidateExist: ExternalSegmentCandidate always returns true
	assert.True(t, bs.PkCandidateExist())

	// Stats: ExternalSegmentCandidate returns nil
	assert.Nil(t, bs.Stats())

	// GetMinPk / GetMaxPk: nil stats → nil
	assert.Nil(t, bs.GetMinPk())
	assert.Nil(t, bs.GetMaxPk())

	// Charge / Refund: no-op, should not panic
	bs.Charge()
	bs.Refund()

	// BatchPkExist
	pks := []storage.PrimaryKey{
		storage.NewInt64PrimaryKey(typeutil.GetVirtualPK(segmentID, 0)),
		storage.NewInt64PrimaryKey(typeutil.GetVirtualPK(segmentID+1, 0)),
		storage.NewInt64PrimaryKey(typeutil.GetVirtualPK(segmentID, 99)),
	}
	blc := storage.NewBatchLocationsCache(pks)
	results := bs.BatchPkExist(blc)
	assert.Equal(t, []bool{true, false, true}, results)
}

func TestBaseSegment_GetMinMaxPkWithHistoricalStats(t *testing.T) {
	bs := newTestBaseSegment(100, 10)
	bfs := pkoracle.NewBloomFilterSet(bs.ID(), bs.Partition(), SegmentTypeSealed)
	bs.SetPKCandidate(bfs)
	assert.Nil(t, bs.GetMinPk())
	assert.Nil(t, bs.GetMaxPk())

	minPk := storage.NewVarCharPrimaryKey("")
	maxPk := storage.NewVarCharPrimaryKey("bob")
	bfs.AddHistoricalStats(&storage.PkStatistics{MinPK: minPk, MaxPK: maxPk})
	require.NotNil(t, bs.GetMinPk())
	assert.Equal(t, minPk, *bs.GetMinPk())
	require.NotNil(t, bs.GetMaxPk())
	assert.Equal(t, maxPk, *bs.GetMaxPk())

	bfs.AddHistoricalStats(&storage.PkStatistics{MinPK: storage.NewVarCharPrimaryKey("m")})
	require.NotNil(t, bs.GetMinPk())
	assert.Equal(t, minPk, *bs.GetMinPk())
	assert.Nil(t, bs.GetMaxPk())
}

// TestBaseSegment_PkCandidateNil tests pkCandidate wrapper methods when candidate is nil.
func TestBaseSegment_PkCandidateNil(t *testing.T) {
	paramtable.Init()

	bs := newTestBaseSegment(1, 0)
	// pkCandidate is nil by default from newTestBaseSegment

	// PkCandidateExist: nil → false
	assert.False(t, bs.PkCandidateExist())

	// Stats: nil candidate → nil
	assert.Nil(t, bs.Stats())

	// GetMinPk / GetMaxPk: nil candidate → nil
	assert.Nil(t, bs.GetMinPk())
	assert.Nil(t, bs.GetMaxPk())

	// Charge / Refund: nil candidate → no-op, should not panic
	bs.Charge()
	bs.Refund()

	// BatchPkExist: nil candidate → all true
	pks := []storage.PrimaryKey{
		storage.NewInt64PrimaryKey(1),
		storage.NewInt64PrimaryKey(2),
	}
	blc := storage.NewBatchLocationsCache(pks)
	results := bs.BatchPkExist(blc)
	assert.Equal(t, []bool{true, true}, results)
}

// TestBaseSegment_SkipGrowingBF tests that skipGrowingBF bypasses PK candidate checks.
func TestBaseSegment_SkipGrowingBF(t *testing.T) {
	paramtable.Init()

	segmentID := int64(100)
	candidate := pkoracle.NewExternalSegmentCandidate(segmentID, 10, SegmentTypeGrowing)

	bs := newTestBaseSegment(segmentID, 10)
	bs.skipGrowingBF = true
	bs.SetPKCandidate(candidate)

	// BatchPkExist: skipGrowingBF → all true
	pks := []storage.PrimaryKey{
		storage.NewInt64PrimaryKey(1),
		storage.NewInt64PrimaryKey(2),
		storage.NewInt64PrimaryKey(3),
	}
	blc := storage.NewBatchLocationsCache(pks)
	results := bs.BatchPkExist(blc)
	assert.Equal(t, []bool{true, true, true}, results)
}

type searchLoggingStringer struct {
	calls atomic.Int64
}

func (s *searchLoggingStringer) String() string {
	s.calls.Inc()
	return "encoded"
}

func TestSearchWithSegmentLogging(t *testing.T) {
	paramtable.Init()

	segment := &LocalSegment{
		baseSegment: baseSegment{
			loadInfo:    atomic.NewPointer(&querypb.SegmentLoadInfo{CollectionID: 10, SegmentID: 20}),
			segmentType: SegmentTypeSealed,
		},
		ptrLock:      state.NewLoadStateLock(state.LoadStateDataLoaded),
		fieldIndexes: typeutil.NewConcurrentMap[int64, *IndexedFieldInfo](),
	}
	segment.fieldIndexes.Insert(1, &IndexedFieldInfo{IndexInfo: &querypb.FieldIndexInfo{FieldID: 0}})

	for _, test := range []struct {
		name     string
		level    mlog.Level
		err      error
		messages []string
	}{
		{name: "debug_disabled", level: mlog.InfoLevel},
		{name: "debug_enabled", level: mlog.DebugLevel, messages: []string{"search segment...", "search segment done"}},
		{name: "warn_preserves_fields", level: mlog.InfoLevel, err: merr.ErrServiceInternal, messages: []string{"Search failed"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			output := mlog.CaptureGlobalLogs(t, &mlog.Config{
				Level: test.level.String(), DisableTimestamp: true,
			})
			probe := &searchLoggingStringer{}
			// An eager With on the search logger would encode this field even
			// when Debug is disabled.
			mlog.ReplaceGlobals(mlog.L().WithLazy(mlog.Stringer("encodingProbe", probe)), nil)
			expected := &segcore.SearchResult{}
			native := mock_segcore.NewMockCSegment(t)
			native.EXPECT().Search(mock.Anything, mock.Anything).Return(expected, test.err).Once()
			result, err := segment.searchWithSegment(context.Background(), &segcore.SearchRequest{}, native)
			if test.err != nil {
				require.ErrorIs(t, err, test.err)
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.Same(t, expected, result)
			}
			if len(test.messages) == 0 {
				require.Empty(t, output.String())
				require.Zero(t, probe.calls.Load(), "disabled Debug must not encode bound logger fields")
				return
			}
			require.Positive(t, probe.calls.Load(), "enabled logs must encode bound logger fields")
			lines := strings.Split(strings.TrimSpace(output.String()), "\n")
			require.Len(t, lines, len(test.messages))
			for i, line := range lines {
				require.Contains(t, line, test.messages[i])
				for _, field := range []string{"mvcc=0", "collectionID=10", "segmentID=20", "segmentType=Sealed", "filterOnly=false", "withIndex=true"} {
					require.Contains(t, line, field)
				}
			}
		})
	}
}

func TestNewSegmentRejectsInvalidMetadata(t *testing.T) {
	paramtable.Init()
	collection := NewCollectionWithoutSegcoreForTest(1, &schemapb.CollectionSchema{})
	info := &querypb.SegmentLoadInfo{SegmentID: 2, CollectionID: 1}

	_, err := NewSegment(t.Context(), collection, nil, SegmentTypeSealed, 0, info)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	info.InsertChannel = "by-dev-rootcoord-dml_0_1v0"
	_, err = NewSegment(t.Context(), collection, nil, commonpb.SegmentState_Flushed, 0, info)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = NewSegment(t.Context(), collection, nil, SegmentTypeSealed, 0, info)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}
