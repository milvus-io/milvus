package segcore_test

import (
	"context"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGrowingSegment(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	localDataRootPath := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), typeutil.QueryNodeRole)
	initcore.InitLocalChunkManager(localDataRootPath)
	err := initcore.InitMmapManager(paramtable.Get(), 1)
	assert.NoError(t, err)
	initcore.InitTieredStorage(paramtable.Get())
	assert.NoError(t, err)

	collectionID := int64(100)
	segmentID := int64(100)

	schema := mock_segcore.GenTestCollectionSchema("test-reduce", schemapb.DataType_Int64, true)
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: collectionID,
		Schema:       schema,
		IndexMeta:    mock_segcore.GenTestIndexMeta(collectionID, schema),
	})
	assert.NoError(t, err)
	assert.NotNil(t, collection)
	defer collection.Release()

	segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
		Collection:  collection,
		SegmentID:   segmentID,
		SegmentType: segcore.SegmentTypeGrowing,
		IsSorted:    false,
	})

	assert.NoError(t, err)
	assert.NotNil(t, segment)
	defer segment.Release()

	assert.Equal(t, segmentID, segment.ID())
	assert.Equal(t, int64(0), segment.RowNum())
	assert.Zero(t, segment.MemSize())
	assert.True(t, segment.HasRawData(0))
	assertEqualCount(t, collection, segment, 0)

	insertMsg, err := mock_segcore.GenInsertMsg(collection, 1, segmentID, 100)
	assert.NoError(t, err)
	insertResult, err := segment.Insert(context.Background(), &segcore.InsertRequest{
		RowIDs:     insertMsg.RowIDs,
		Timestamps: insertMsg.Timestamps,
		Record: &segcorepb.InsertRecord{
			FieldsData: insertMsg.FieldsData,
			NumRows:    int64(len(insertMsg.RowIDs)),
		},
	})
	assert.NoError(t, err)
	assert.NotNil(t, insertResult)
	assert.Equal(t, int64(100), insertResult.InsertedRows)

	assert.Equal(t, int64(100), segment.RowNum())
	assertEqualCount(t, collection, segment, 100)

	pk := storage.NewInt64PrimaryKeys(1)
	pk.Append(storage.NewInt64PrimaryKey(10))
	deleteResult, err := segment.Delete(context.Background(), &segcore.DeleteRequest{
		PrimaryKeys: pk,
		Timestamps: []typeutil.Timestamp{
			1000,
		},
	})
	assert.NoError(t, err)
	assert.NotNil(t, deleteResult)

	assert.Equal(t, int64(99), segment.RowNum())
}

func assertEqualCount(
	t *testing.T,
	collection *segcore.CCollection,
	segment segcore.CSegment,
	count int64,
) {
	plan := planpb.PlanNode{
		Node: &planpb.PlanNode_Query{
			Query: &planpb.QueryPlanNode{
				IsCount: true,
			},
		},
	}
	expr, err := proto.Marshal(&plan)
	assert.NoError(t, err)
	retrievePlan, err := segcore.NewRetrievePlan(
		collection,
		expr,
		typeutil.MaxTimestamp,
		100,
		0,
		0,
		0)
	defer retrievePlan.Delete()

	assert.True(t, retrievePlan.ShouldIgnoreNonPk())
	assert.False(t, retrievePlan.IsIgnoreNonPk())
	retrievePlan.SetIgnoreNonPk(true)
	assert.True(t, retrievePlan.IsIgnoreNonPk())
	assert.NotZero(t, retrievePlan.MsgID())

	assert.NotNil(t, retrievePlan)
	assert.NoError(t, err)

	retrieveResult, err := segment.Retrieve(context.Background(), retrievePlan)
	assert.NotNil(t, retrieveResult)
	assert.NoError(t, err)
	result, err := retrieveResult.GetResult()
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, count, result.AllRetrieveCount)
	retrieveResult.Release()

	retrieveResult2, err := segment.RetrieveByOffsets(context.Background(), &segcore.RetrievePlanWithOffsets{
		RetrievePlan: retrievePlan,
		Offsets:      []int64{0, 1, 2, 3, 4},
	})
	assert.NoError(t, err)
	assert.NotNil(t, retrieveResult2)
	retrieveResult2.Release()
}

// TestConvertToSegcoreSegmentLoadInfo_CommitTimestamp verifies that
// ConvertToSegcoreSegmentLoadInfo handles a querypb.SegmentLoadInfo with
// CommitTimestamp set without errors.  CommitTimestamp is NOT present in
// segcorepb.SegmentLoadInfo; instead it is propagated to the C segment via
// CreateCSegment -> seg.SetCommitTimestamp.  This test documents that contract:
// the conversion function must succeed and preserve all other fields correctly.
func TestConvertToSegcoreSegmentLoadInfo_CommitTimestamp(t *testing.T) {
	// Non-zero CommitTimestamp: conversion must succeed and base fields are correct.
	info := &querypb.SegmentLoadInfo{
		SegmentID:       42,
		CollectionID:    1,
		PartitionID:     2,
		CommitTimestamp: 9999,
	}
	result, err := segcore.ConvertToSegcoreSegmentLoadInfo(info)
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, int64(42), result.GetSegmentID(),
		"SegmentID must be preserved through conversion")
	assert.Equal(t, int64(1), result.GetCollectionID(),
		"CollectionID must be preserved through conversion")
	assert.Equal(t, int64(2), result.GetPartitionID(),
		"PartitionID must be preserved through conversion")

	// Zero CommitTimestamp: conversion must also succeed.
	info2 := &querypb.SegmentLoadInfo{
		SegmentID:    43,
		CollectionID: 1,
		PartitionID:  2,
		// CommitTimestamp = 0
	}
	result2, err := segcore.ConvertToSegcoreSegmentLoadInfo(info2)
	assert.NoError(t, err)
	assert.NotNil(t, result2)
	assert.Equal(t, int64(43), result2.GetSegmentID(),
		"SegmentID must be preserved through conversion when CommitTimestamp is zero")
}

func TestConvertToSegcoreSegmentLoadInfo(t *testing.T) {
	t.Run("nil input", func(t *testing.T) {
		result, err := segcore.ConvertToSegcoreSegmentLoadInfo(nil)
		assert.NoError(t, err)
		assert.Nil(t, result)
	})

	t.Run("empty input", func(t *testing.T) {
		src := &querypb.SegmentLoadInfo{}
		result, err := segcore.ConvertToSegcoreSegmentLoadInfo(src)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, int64(0), result.SegmentID)
		assert.Equal(t, int64(0), result.PartitionID)
		assert.Equal(t, int64(0), result.CollectionID)
		assert.False(t, result.UseTakeForOutput)
	})

	t.Run("full conversion", func(t *testing.T) {
		// Create source querypb.SegmentLoadInfo with all fields populated
		src := &querypb.SegmentLoadInfo{
			SegmentID:    1001,
			PartitionID:  2001,
			CollectionID: 3001,
			DbID:         4001,
			FlushTime:    5001,
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID: 100,
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    10,
							TimestampFrom: 1000,
							TimestampTo:   2000,
							LogPath:       "/path/to/binlog",
							LogSize:       1024,
							LogID:         9001,
							MemorySize:    2048,
						},
					},
					ChildFields: []int64{101, 102},
				},
			},
			NumOfRows: 1000,
			Statslogs: []*datapb.FieldBinlog{
				{
					FieldID: 200,
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    5,
							TimestampFrom: 1500,
							TimestampTo:   2500,
							LogPath:       "/path/to/statslog",
							LogSize:       512,
							LogID:         9002,
							MemorySize:    1024,
						},
					},
				},
			},
			Deltalogs: []*datapb.FieldBinlog{
				{
					FieldID: 300,
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    3,
							TimestampFrom: 2000,
							TimestampTo:   3000,
							LogPath:       "/path/to/deltalog",
							LogSize:       256,
							LogID:         9003,
							MemorySize:    512,
						},
					},
				},
			},
			CompactionFrom: []int64{8001, 8002},
			IndexInfos: []*querypb.FieldIndexInfo{
				{
					FieldID:             100,
					EnableIndex:         true,
					IndexName:           "test_index",
					IndexID:             7001,
					BuildID:             7002,
					IndexParams:         []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}},
					IndexFilePaths:      []string{"/path/to/index"},
					IndexSize:           4096,
					IndexVersion:        1,
					NumRows:             1000,
					CurrentIndexVersion: 2,
				},
			},
			SegmentSize:     8192,
			InsertChannel:   "insert_channel_1",
			ReadableVersion: 6001,
			StorageVersion:  7001,
			IsSorted:        true,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				400: {
					FieldID:    400,
					Version:    1,
					Files:      []string{"/path/to/text/stats1", "/path/to/text/stats2"},
					LogSize:    2048,
					MemorySize: 4096,
					BuildID:    9101,
				},
			},
			Bm25Logs: []*datapb.FieldBinlog{
				{
					FieldID: 500,
					Binlogs: []*datapb.Binlog{
						{
							EntriesNum:    7,
							TimestampFrom: 3000,
							TimestampTo:   4000,
							LogPath:       "/path/to/bm25log",
							LogSize:       768,
							LogID:         9004,
							MemorySize:    1536,
						},
					},
				},
			},
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				600: {
					FieldID:                600,
					Version:                2,
					Files:                  []string{"/path/to/json/stats"},
					LogSize:                1024,
					MemorySize:             2048,
					BuildID:                9201,
					JsonKeyStatsDataFormat: 1,
				},
			},
			Priority:         commonpb.LoadPriority_HIGH,
			UseTakeForOutput: true,
		}

		// Convert to segcorepb.SegmentLoadInfo
		result, err := segcore.ConvertToSegcoreSegmentLoadInfo(src)
		assert.NoError(t, err)

		// Validate basic fields
		assert.NotNil(t, result)
		assert.Equal(t, src.SegmentID, result.SegmentID)
		assert.Equal(t, src.PartitionID, result.PartitionID)
		assert.Equal(t, src.CollectionID, result.CollectionID)
		assert.Equal(t, src.DbID, result.DbID)
		assert.Equal(t, src.FlushTime, result.FlushTime)
		assert.Equal(t, src.NumOfRows, result.NumOfRows)
		assert.Equal(t, src.SegmentSize, result.SegmentSize)
		assert.Equal(t, src.InsertChannel, result.InsertChannel)
		assert.Equal(t, src.ReadableVersion, result.ReadableVersion)
		assert.Equal(t, src.StorageVersion, result.StorageVersion)
		assert.Equal(t, src.IsSorted, result.IsSorted)
		assert.Equal(t, src.Priority, result.Priority)
		assert.Equal(t, src.CompactionFrom, result.CompactionFrom)
		assert.Equal(t, src.UseTakeForOutput, result.UseTakeForOutput)

		// Validate BinlogPaths conversion
		assert.Equal(t, len(src.BinlogPaths), len(result.BinlogPaths))
		assert.Equal(t, src.BinlogPaths[0].FieldID, result.BinlogPaths[0].FieldID)
		assert.Equal(t, len(src.BinlogPaths[0].Binlogs), len(result.BinlogPaths[0].Binlogs))
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].EntriesNum, result.BinlogPaths[0].Binlogs[0].EntriesNum)
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].TimestampFrom, result.BinlogPaths[0].Binlogs[0].TimestampFrom)
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].TimestampTo, result.BinlogPaths[0].Binlogs[0].TimestampTo)
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].LogPath, result.BinlogPaths[0].Binlogs[0].LogPath)
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].LogSize, result.BinlogPaths[0].Binlogs[0].LogSize)
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].LogID, result.BinlogPaths[0].Binlogs[0].LogID)
		assert.Equal(t, src.BinlogPaths[0].Binlogs[0].MemorySize, result.BinlogPaths[0].Binlogs[0].MemorySize)
		assert.Equal(t, src.BinlogPaths[0].ChildFields, result.BinlogPaths[0].ChildFields)

		// Validate Statslogs conversion
		assert.Equal(t, len(src.Statslogs), len(result.Statslogs))
		assert.Equal(t, src.Statslogs[0].FieldID, result.Statslogs[0].FieldID)

		// Validate Deltalogs conversion
		assert.Equal(t, len(src.Deltalogs), len(result.Deltalogs))
		assert.Equal(t, src.Deltalogs[0].FieldID, result.Deltalogs[0].FieldID)

		// Validate IndexInfos conversion
		assert.Equal(t, len(src.IndexInfos), len(result.IndexInfos))
		assert.Equal(t, src.IndexInfos[0].FieldID, result.IndexInfos[0].FieldID)
		assert.Equal(t, src.IndexInfos[0].EnableIndex, result.IndexInfos[0].EnableIndex)
		assert.Equal(t, src.IndexInfos[0].IndexName, result.IndexInfos[0].IndexName)
		assert.Equal(t, src.IndexInfos[0].IndexID, result.IndexInfos[0].IndexID)
		assert.Equal(t, src.IndexInfos[0].BuildID, result.IndexInfos[0].BuildID)
		assert.Equal(t, len(src.IndexInfos[0].IndexParams), len(result.IndexInfos[0].IndexParams))
		assert.Equal(t, src.IndexInfos[0].IndexFilePaths, result.IndexInfos[0].IndexFilePaths)
		assert.Equal(t, src.IndexInfos[0].IndexSize, result.IndexInfos[0].IndexSize)
		assert.Equal(t, src.IndexInfos[0].IndexVersion, result.IndexInfos[0].IndexVersion)
		assert.Equal(t, src.IndexInfos[0].NumRows, result.IndexInfos[0].NumRows)
		assert.Equal(t, src.IndexInfos[0].CurrentIndexVersion, result.IndexInfos[0].CurrentIndexVersion)

		// Validate TextStatsLogs conversion
		assert.Equal(t, len(src.TextStatsLogs), len(result.TextStatsLogs))
		textStats := result.TextStatsLogs[400]
		assert.NotNil(t, textStats)
		assert.Equal(t, src.TextStatsLogs[400].FieldID, textStats.FieldID)
		assert.Equal(t, src.TextStatsLogs[400].Version, textStats.Version)
		assert.Equal(t, src.TextStatsLogs[400].Files, textStats.Files)
		assert.Equal(t, src.TextStatsLogs[400].LogSize, textStats.LogSize)
		assert.Equal(t, src.TextStatsLogs[400].MemorySize, textStats.MemorySize)
		assert.Equal(t, src.TextStatsLogs[400].BuildID, textStats.BuildID)

		// Validate Bm25Logs conversion
		assert.Equal(t, len(src.Bm25Logs), len(result.Bm25Logs))
		assert.Equal(t, src.Bm25Logs[0].FieldID, result.Bm25Logs[0].FieldID)

		// Validate JsonKeyStatsLogs conversion
		assert.Equal(t, len(src.JsonKeyStatsLogs), len(result.JsonKeyStatsLogs))
		jsonStats := result.JsonKeyStatsLogs[600]
		assert.NotNil(t, jsonStats)
		assert.Equal(t, src.JsonKeyStatsLogs[600].FieldID, jsonStats.FieldID)
		assert.Equal(t, src.JsonKeyStatsLogs[600].Version, jsonStats.Version)
		assert.Equal(t, src.JsonKeyStatsLogs[600].Files, jsonStats.Files)
		assert.Equal(t, src.JsonKeyStatsLogs[600].LogSize, jsonStats.LogSize)
		assert.Equal(t, src.JsonKeyStatsLogs[600].MemorySize, jsonStats.MemorySize)
		assert.Equal(t, src.JsonKeyStatsLogs[600].BuildID, jsonStats.BuildID)
		assert.Equal(t, src.JsonKeyStatsLogs[600].JsonKeyStatsDataFormat, jsonStats.JsonKeyStatsDataFormat)
	})

	t.Run("nil elements in arrays and maps", func(t *testing.T) {
		src := &querypb.SegmentLoadInfo{
			SegmentID: 1001,
			BinlogPaths: []*datapb.FieldBinlog{
				nil, // nil element should be skipped
				{FieldID: 100},
			},
			Statslogs: []*datapb.FieldBinlog{
				nil,
			},
			IndexInfos: []*querypb.FieldIndexInfo{
				nil,
				{FieldID: 200},
			},
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				100: nil, // nil value should be skipped
				200: {FieldID: 200},
			},
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				300: nil,
				400: {FieldID: 400},
			},
		}

		result, err := segcore.ConvertToSegcoreSegmentLoadInfo(src)
		assert.NoError(t, err)

		assert.NotNil(t, result)
		assert.Equal(t, 1, len(result.BinlogPaths))
		assert.Equal(t, int64(100), result.BinlogPaths[0].FieldID)
		assert.Equal(t, 0, len(result.Statslogs))
		assert.Equal(t, 1, len(result.IndexInfos))
		assert.Equal(t, int64(200), result.IndexInfos[0].FieldID)
		assert.Equal(t, 1, len(result.TextStatsLogs))
		assert.NotNil(t, result.TextStatsLogs[200])
		assert.Equal(t, 1, len(result.JsonKeyStatsLogs))
		assert.NotNil(t, result.JsonKeyStatsLogs[400])
	})
}

func TestConvertToSegcoreSegmentLoadInfo_IndexStorePathVersion(t *testing.T) {
	src := &querypb.SegmentLoadInfo{
		SegmentID:      10,
		PartitionID:    20,
		CollectionID:   30,
		StorageVersion: storage.StorageV3,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:               101,
				IndexID:               201,
				BuildID:               301,
				IndexVersion:          1,
				IndexFilePaths:        []string{"index_v1/30/20/10/301/1/index_data"},
				IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
			},
		},
	}

	result, err := segcore.ConvertToSegcoreSegmentLoadInfo(src)
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Len(t, result.GetIndexInfos(), 1)
	assert.Equal(t, indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED, result.GetIndexInfos()[0].GetIndexStorePathVersion())
}

func TestConvertToSegcoreSegmentLoadInfo_LegacyStatsRoot(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for _, item := range []*paramtable.ParamItem{&params.CommonCfg.StorageType, &params.LocalStorageCfg.Path, &params.MinioCfg.RootPath} {
		key, value := item.Key, item.GetValue()
		t.Cleanup(func() { require.NoError(t, params.Save(key, value)) })
	}
	const localRoot = "/var/lib/milvus/data"
	require.NoError(t, params.Save(params.LocalStorageCfg.Path.Key, localRoot))
	require.NoError(t, params.Save(params.MinioCfg.RootPath.Key, "files"))
	for _, backend := range []struct{ name, root string }{{"local", localRoot}, {"remote", "files"}} {
		t.Run(backend.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, backend.name))
			for _, version := range []int64{storage.StorageV1, storage.StorageV2} {
				for _, fullPaths := range []bool{false, true} {
					textBase := backend.root + "/text_log/10/1/2/3/4/106"
					jsonBase := backend.root + "/json_stats/3/11/1/2/3/4/107"
					textFiles := []string{"index.v3"}
					jsonFiles := []string{"meta.json", "shared_key_index/0", "shredding_data/0/0"}
					inputText := append([]string(nil), textFiles...)
					inputJSON := append([]string(nil), jsonFiles...)
					if fullPaths {
						for i := range inputText {
							inputText[i] = path.Join(textBase, inputText[i])
						}
						for i := range inputJSON {
							inputJSON[i] = path.Join(jsonBase, inputJSON[i])
						}
					}
					src := &querypb.SegmentLoadInfo{
						StorageVersion: version, CollectionID: 2, PartitionID: 3, SegmentID: 4,
						TextStatsLogs: map[int64]*datapb.TextIndexStats{
							106: {FieldID: 106, BuildID: 10, Version: 1, Files: inputText},
						},
						JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
							107: {FieldID: 107, BuildID: 11, Version: 1, JsonKeyStatsDataFormat: 3, Files: inputJSON},
						},
					}
					original := proto.Clone(src)
					result, err := segcore.ConvertToSegcoreSegmentLoadInfo(src)
					require.NoError(t, err, "version=%d fullPaths=%t", version, fullPaths)
					assert.Equal(t, textBase, result.TextStatsLogs[106].BasePath)
					assert.Equal(t, jsonBase, result.JsonKeyStatsLogs[107].BasePath)
					assert.Equal(t, textFiles, result.TextStatsLogs[106].Files)
					assert.Equal(t, jsonFiles, result.JsonKeyStatsLogs[107].Files)
					assert.True(t, proto.Equal(original, src), "conversion must not rewrite source metadata")
				}
			}
		})
	}
}

func TestConvertToSegcoreSegmentLoadInfo_V3ManifestErrorReturnsError(t *testing.T) {
	src := &querypb.SegmentLoadInfo{
		StorageVersion: storage.StorageV3,
		ManifestPath:   "not-a-valid-manifest-path",
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {FieldID: 100, BuildID: 200, Version: 1, Files: []string{"text.index"}},
		},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			101: {FieldID: 101, BuildID: 201, Version: 1, Files: []string{"json.stats"}},
		},
	}

	result, err := segcore.ConvertToSegcoreSegmentLoadInfo(src)

	assert.Error(t, err)
	assert.Nil(t, result)
}

func TestSealedLoadAndReopenUsePreparedManifest(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	dir := t.TempDir()
	require.NoError(t, initcore.InitLocalArrowFileSystem(dir))
	initcore.InitLocalChunkManager(dir)
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))

	ctx := t.Context()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	base := filepath.Join(dir, "insert_log/1/2/3")
	fields := []arrow.Field{
		{Name: "0", Type: arrow.PrimitiveTypes.Int64},
		{Name: "1", Type: arrow.PrimitiveTypes.Int64},
		{Name: "100", Type: arrow.PrimitiveTypes.Int64},
	}
	arrowSchema := arrow.NewSchema(fields, nil)
	writer, err := packed.NewFFIPackedWriter(base, arrowSchema,
		[]storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}, config, nil)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	for _, field := range builder.Fields() {
		field.(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4, 5}, nil)
	}
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.WriteRecordBatch(record))
	out, err := writer.Close()
	require.NoError(t, err)
	defer out.Destroy()
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{NewFiles: out})
	require.NoError(t, err)

	bloomPath := filepath.Join(base, "_stats", "bloom_filter.100", "1")
	pointer, err = packed.AddStatsToManifest(pointer, config, []packed.StatEntry{{
		Key: "bloom_filter.100", Files: []string{bloomPath}, Metadata: map[string]string{"memory_size": "128"},
	}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(ctx, pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	preparedCtx := packed.WithLoadManifest(ctx, manifest)

	info := &querypb.SegmentLoadInfo{
		CollectionID: 1, PartitionID: 2, SegmentID: 3, NumOfRows: 5,
		ManifestPath: pointer, StorageVersion: storage.StorageV3,
	}
	resolver := packed.NewStatsResolverFromLoadInfo(info).WithLoadManifest(preparedCtx)
	paths, err := resolver.BloomFilterPaths(preparedCtx, 100)
	require.NoError(t, err)
	require.Equal(t, []string{bloomPath}, paths)
	memorySize, err := resolver.BloomFilterMemorySize(preparedCtx, 100)
	require.NoError(t, err)
	require.EqualValues(t, 128, memorySize)

	schema := &schemapb.CollectionSchema{Name: "prepared_manifest", Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{CollectionID: 1, Schema: schema})
	require.NoError(t, err)
	defer collection.Release()
	// Count fallback calls even when the native process cache satisfies the read.
	readCount := func(t *testing.T, operation string) uint64 {
		t.Helper()
		observer := metrics.QueryStageDuration.WithLabelValues("storage", operation, "total", "success")
		var sample dto.Metric
		require.NoError(t, observer.(prometheus.Metric).Write(&sample))
		return sample.GetHistogram().GetSampleCount()
	}
	for _, tc := range []struct {
		name     string
		ctx      context.Context
		manifest *packed.LoadManifest
		reads    uint64
	}{
		{"prepared", preparedCtx, manifest, 0},
		{"unprepared", ctx, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := readCount(t, "manifest_create")
			segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
				Collection: collection, SegmentID: 3, SegmentType: segcore.SegmentTypeSealed,
				LoadInfo: info, LoadManifest: tc.manifest, ExplicitLoadScope: true, LoadFields: []int64{100},
			})
			require.NoError(t, err)
			defer segment.Release()
			require.Equal(t, before+tc.reads, readCount(t, "manifest_create"))
			require.NoError(t, segment.Load(tc.ctx))

			read, err := segcore.PinSealedReadState(segment)
			require.NoError(t, err)
			defer read.Release()
			before = readCount(t, "manifest_reopen")
			require.NoError(t, read.Reopen(tc.ctx, &segcore.ReopenRequest{Collection: collection, LoadInfo: info, LoadFields: []int64{100}}))
			require.Equal(t, before+tc.reads, readCount(t, "manifest_reopen"))
			assertEqualCount(t, collection, read, 5)
		})
	}
}

func TestGrowingSegmentLoadCanceled(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	dir := t.TempDir()
	localDataRootPath := filepath.Join(dir, typeutil.QueryNodeRole)
	initcore.InitLocalChunkManager(localDataRootPath)
	require.NoError(t, initcore.InitMmapManager(paramtable.Get(), 1))
	require.NoError(t, initcore.InitTieredStorage(paramtable.Get()))

	// Prepare a real local StorageV3 manifest so CreateCSegment succeeds and
	// cancellation is exercised inside SegmentGrowingImpl::Load.
	storageCfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	base := filepath.Join(dir, "insert_log/200/1/2002")
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "0", Type: arrow.PrimitiveTypes.Int64},
		{Name: "1", Type: arrow.PrimitiveTypes.Int64},
		{Name: "100", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	writer, err := packed.NewFFIPackedWriter(base, arrowSchema,
		[]storagecommon.ColumnGroup{{Columns: []int{0, 1, 2}, GroupID: storagecommon.DefaultShortColumnGroupID}}, storageCfg, nil)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer builder.Release()
	for _, field := range builder.Fields() {
		field.(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4, 5}, nil)
	}
	record := builder.NewRecord()
	defer record.Release()
	require.NoError(t, writer.WriteRecordBatch(record))
	out, err := writer.Close()
	require.NoError(t, err)
	defer out.Destroy()
	manifestPath, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), storageCfg,
		&packed.ManifestUpdates{NewFiles: out})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), manifestPath, storageCfg)
	require.NoError(t, err)
	defer manifest.Close()

	params := paramtable.Get()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)

	const collectionID int64 = 200
	v2Schema := mock_segcore.GenTestCollectionSchema("test-growing-cancel-v2", schemapb.DataType_Int64, true)
	v2Collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: collectionID,
		Schema:       v2Schema,
		IndexMeta:    mock_segcore.GenTestIndexMeta(collectionID, v2Schema),
	})
	require.NoError(t, err)
	defer v2Collection.Release()

	v3Schema := &schemapb.CollectionSchema{Name: "test-growing-cancel-v3", Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "RowID", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "Timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	v3Collection, err := segcore.CreateCCollection(&segcore.CreateCCollectionRequest{
		CollectionID: collectionID + 1,
		Schema:       v3Schema,
	})
	require.NoError(t, err)
	defer v3Collection.Release()

	testCases := []struct {
		name           string
		collection     *segcore.CCollection
		collectionID   int64
		storageVersion int64
		numRows        int64
		binlogPaths    []*datapb.FieldBinlog
		manifestPath   string
		loadManifest   *packed.LoadManifest
		makeCtx        func() (context.Context, context.CancelFunc)
		wantErr        error
	}{
		{
			name:           "storage_v2_canceled",
			collection:     v2Collection,
			collectionID:   collectionID,
			storageVersion: storage.StorageV2,
			numRows:        10,
			binlogPaths: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{EntriesNum: 10, LogPath: "/nonexistent_v2.parquet"}},
			}},
			makeCtx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name:           "storage_v2_deadline_exceeded",
			collection:     v2Collection,
			collectionID:   collectionID,
			storageVersion: storage.StorageV2,
			numRows:        10,
			binlogPaths: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{EntriesNum: 10, LogPath: "/nonexistent_v2.parquet"}},
			}},
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			},
			wantErr: context.DeadlineExceeded,
		},
		{
			name:           "storage_v3_canceled",
			collection:     v3Collection,
			collectionID:   collectionID + 1,
			storageVersion: storage.StorageV3,
			numRows:        5,
			manifestPath:   manifestPath,
			loadManifest:   manifest,
			makeCtx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
	}

	for i, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			segment, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{
				Collection:   tc.collection,
				SegmentID:    int64(2000 + i),
				SegmentType:  segcore.SegmentTypeGrowing,
				LoadManifest: tc.loadManifest,
				LoadInfo: &querypb.SegmentLoadInfo{
					CollectionID:   tc.collectionID,
					PartitionID:    1,
					SegmentID:      int64(2000 + i),
					NumOfRows:      tc.numRows,
					StorageVersion: tc.storageVersion,
					BinlogPaths:    tc.binlogPaths,
					ManifestPath:   tc.manifestPath,
				},
			})
			require.NoError(t, err)
			defer segment.Release()

			ctx, cancel := tc.makeCtx()
			defer cancel()

			err = segment.Load(ctx)
			require.ErrorIs(t, err, merr.ErrSegcoreFollyCancel)
			require.True(t, errors.Is(err, tc.wantErr), "expected %v, got %v", tc.wantErr, err)
			require.Equal(t, int64(0), segment.RowNum())
		})
	}
}
