package segment

import (
	"context"
	"math"
	"path"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

func TestCurrentSplitForGrowingPackFillsNewSplitFormats(t *testing.T) {
	params := paramtable.Get()
	require.NoError(t, params.Save(params.DataNodeCfg.StorageFormat.Key, "parquet"))
	t.Cleanup(func() {
		_ = params.Reset(params.DataNodeCfg.StorageFormat.Key)
	})

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_FloatVector},
	}}
	meta := &streamingpb.SegmentAssignmentMeta{StorageVersion: storage.StorageV3}

	columnGroups, err := currentSplitForGrowingPack(context.Background(), schema, nil, meta, nil)
	require.NoError(t, err)

	require.NotEmpty(t, columnGroups)
	for _, columnGroup := range columnGroups {
		assert.Equal(t, "parquet", columnGroup.Format)
	}
}

func TestManifestPathForGrowingPackUsesPrimaryStorageRoot(t *testing.T) {
	params := paramtable.Get()
	meta := &streamingpb.SegmentAssignmentMeta{
		CollectionId:   1,
		PartitionId:    2,
		SegmentId:      3,
		StorageVersion: storage.StorageV3,
	}
	localRoot := t.TempDir()

	for _, testCase := range []struct {
		name        string
		storageType string
		minioRoot   string
		wantRoot    string
	}{
		{name: "local", storageType: "local", minioRoot: "files", wantRoot: localRoot},
		{name: "remote", storageType: "remote", minioRoot: "files", wantRoot: "files"},
		{name: "remote_bucket_root", storageType: "remote", minioRoot: "/", wantRoot: "."},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, testCase.storageType))
			// minio.rootPath stays set in both cases: under local storage it
			// must not leak into the key.
			require.NoError(t, params.Save(params.MinioCfg.RootPath.Key, testCase.minioRoot))
			require.NoError(t, params.Save(params.LocalStorageCfg.Path.Key, localRoot))
			t.Cleanup(func() {
				_ = params.Reset(params.CommonCfg.StorageType.Key)
				_ = params.Reset(params.MinioCfg.RootPath.Key)
				_ = params.Reset(params.LocalStorageCfg.Path.Key)
			})

			base, version, err := packed.UnmarshalManifestPath(manifestPathForGrowingPack(meta))
			require.NoError(t, err)
			assert.Equal(t, path.Join(testCase.wantRoot, "insert_log", "1", "2", "3"), base)
			assert.Equal(t, packed.ManifestEarliest, version)
		})
	}
}

func TestManifestPathForGrowingPackPreservesPersistedPath(t *testing.T) {
	for _, manifestPath := range []string{
		packed.MarshalManifestPath("files/insert_log/1/2/3", 7),
		packed.MarshalManifestPath(path.Join(t.TempDir(), "insert_log/1/2/3"), 9),
	} {
		meta := &streamingpb.SegmentAssignmentMeta{
			CollectionId:   1,
			PartitionId:    2,
			SegmentId:      3,
			StorageVersion: storage.StorageV3,
			PersistedStorage: testV3Storage(&streamingpb.L1SegmentPersistedStorageV3{
				ManifestPath: manifestPath,
			}),
		}
		assert.Equal(t, manifestPath, manifestPathForGrowingPack(meta))
	}
}

func TestManifestPathForGrowingPackSkipsNonV3(t *testing.T) {
	for _, storageVersion := range []int64{storage.StorageV1, storage.StorageV2} {
		assert.Empty(t, manifestPathForGrowingPack(&streamingpb.SegmentAssignmentMeta{
			CollectionId:   1,
			PartitionId:    2,
			SegmentId:      3,
			StorageVersion: storageVersion,
		}))
	}
}

func TestCurrentSplitFromPersistedStorageRestoresFormat(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_FloatVector},
	}}
	persisted := &streamingpb.L1SegmentPersistedStorage{
		Storage: &streamingpb.L1SegmentPersistedStorage_V2{V2: &streamingpb.L1SegmentPersistedStorageV2{Binlogs: []*datapb.FieldBinlog{
			{FieldID: 100, ChildFields: []int64{100}, Format: "parquet"},
			{FieldID: 101, ChildFields: []int64{101}, Format: "vortex"},
		}}},
	}

	columnGroups, err := currentSplitFromPersistedStorage(schema, persisted)
	require.NoError(t, err)

	require.Len(t, columnGroups, 2)
	assert.Equal(t, int64(101), columnGroups[1].GroupID)
	assert.Equal(t, []int64{101}, columnGroups[1].Fields)
	assert.Equal(t, []int{1}, columnGroups[1].Columns)
	assert.Equal(t, "vortex", columnGroups[1].Format)
}

func TestCurrentSplitFromPersistedStoragePreservesFormat(t *testing.T) {
	schema := testGrowingPackSchema()
	persistedStorage := &streamingpb.L1SegmentPersistedStorage{
		Storage: &streamingpb.L1SegmentPersistedStorage_V2{
			V2: &streamingpb.L1SegmentPersistedStorageV2{Binlogs: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 0, 1}, Format: "parquet"},
				{FieldID: 101, ChildFields: []int64{101}, Format: "vortex"},
			}},
		},
	}

	currentSplit, err := currentSplitFromPersistedStorage(schema, persistedStorage)
	require.NoError(t, err)
	require.Len(t, currentSplit, 2)
	require.Equal(t, int64(0), currentSplit[0].GroupID)
	require.Equal(t, []int64{100, 0, 1}, currentSplit[0].Fields)
	require.Equal(t, []int{2, 0, 1}, currentSplit[0].Columns)
	require.Equal(t, "parquet", currentSplit[0].Format)
}

func TestCurrentSplitForNewGrowingPackFillsFormats(t *testing.T) {
	meta := &streamingpb.SegmentAssignmentMeta{
		CollectionId:   1,
		PartitionId:    2,
		SegmentId:      3,
		StorageVersion: storage.StorageV3,
	}

	currentSplit, err := currentSplitForGrowingPack(context.Background(), testGrowingPackSchema(), nil, meta, nil)
	require.NoError(t, err)
	require.NotEmpty(t, currentSplit)
	wantFormat := paramtable.Get().DataNodeCfg.StorageFormat.GetValue()
	for _, columnGroup := range currentSplit {
		require.Equal(t, wantFormat, columnGroup.Format)
	}
}

func TestCurrentSplitForGrowingPackPreservesPersistedManifestFormat(t *testing.T) {
	meta := &streamingpb.SegmentAssignmentMeta{
		CollectionId:   1,
		PartitionId:    2,
		SegmentId:      3,
		StorageVersion: storage.StorageV3,
		PersistedStorage: testV3Storage(&streamingpb.L1SegmentPersistedStorageV3{
			ManifestPath: "manifest-v2",
			ColumnGroups: []*streamingpb.ColumnGroupSplit{
				{GroupId: 0, FieldIds: []int64{100, 0, 1}, Format: "vortex"},
				{GroupId: 101, FieldIds: []int64{101}, Format: "vortex"},
			},
		}),
	}

	currentSplit, err := currentSplitForGrowingPack(context.Background(), testGrowingPackSchema(), nil, meta, nil)
	require.NoError(t, err)
	require.Len(t, currentSplit, 2)
	require.Equal(t, "vortex", currentSplit[0].Format)
}

func TestCurrentSplitForGrowingPackDoesNotGuessPersistedV3Format(t *testing.T) {
	meta := &streamingpb.SegmentAssignmentMeta{
		StorageVersion: storage.StorageV3,
		PersistedStorage: testV3Storage(&streamingpb.L1SegmentPersistedStorageV3{
			ManifestPath: "manifest-v2",
			ColumnGroups: []*streamingpb.ColumnGroupSplit{
				{GroupId: 0, FieldIds: []int64{100, 0, 1}},
				{GroupId: 101, FieldIds: []int64{101}},
			},
		}),
	}

	currentSplit, err := currentSplitForGrowingPack(context.Background(), testGrowingPackSchema(), nil, meta, nil)
	require.NoError(t, err)
	require.Len(t, currentSplit, 2)
	require.Empty(t, currentSplit[0].Format)
}

func TestCurrentSplitFromPersistedStorageRejectsIncompatibleSchema(t *testing.T) {
	schema := testGrowingPackSchema()
	for _, testCase := range []struct {
		name    string
		schema  *schemapb.CollectionSchema
		fields  []*datapb.FieldBinlog
		message string
	}{
		{
			name:   "persisted field missing from encoding schema",
			schema: schema,
			fields: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 0, 1}, Format: "parquet"},
				{FieldID: 101, ChildFields: []int64{101, 121}, Format: "vortex"},
			},
			message: "field 121 absent from schema",
		},
		{
			name:   "field duplicated across column groups",
			schema: schema,
			fields: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 0, 1, 101}, Format: "parquet"},
				{FieldID: 101, ChildFields: []int64{101}, Format: "vortex"},
			},
			message: "field 101 appears in multiple persisted column groups",
		},
		{
			name:   "mixed grouped and legacy field binlogs",
			schema: schema,
			fields: []*datapb.FieldBinlog{
				{FieldID: 0, ChildFields: []int64{100, 0, 1}, Format: "parquet"},
				{FieldID: 101},
			},
			message: "persisted column group 101 has no child fields",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			persisted := testV2Storage(&streamingpb.L1SegmentPersistedStorageV2{Binlogs: testCase.fields})
			groups, err := currentSplitFromPersistedStorage(testCase.schema, persisted)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Contains(t, err.Error(), testCase.message)
			require.Nil(t, groups, "invalid field IDs must never default to column zero")
		})
	}
}

func TestCurrentSplitForGrowingPackHandlesLegacyFieldBinlogs(t *testing.T) {
	for _, version := range []int64{storage.StorageV1, storage.StorageV2, storage.StorageV3} {
		meta := &streamingpb.SegmentAssignmentMeta{
			StorageVersion: version,
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{
				Storage: &streamingpb.L1SegmentPersistedStorage_V2{V2: &streamingpb.L1SegmentPersistedStorageV2{Binlogs: []*datapb.FieldBinlog{
					{FieldID: 0}, {FieldID: 1}, {FieldID: 100}, {FieldID: 101},
				}}},
			},
		}
		groups, err := currentSplitForGrowingPack(context.Background(), testGrowingPackSchema(), nil, meta, nil)
		require.NoError(t, err)
		if version == storage.StorageV1 {
			require.Empty(t, groups, "StorageV1 writes per-field binlogs without column groups")
			continue
		}
		require.NotEmpty(t, groups, "legacy binlogs without ChildFields must get a fresh split")
		var fields []int64
		for _, group := range groups {
			fields = append(fields, group.Fields...)
			require.NotEmpty(t, group.Format)
		}
		require.ElementsMatch(t, []int64{0, 1, 100, 101}, fields)
	}
}

func TestGrowingColumnGroupsRejectIncorrectColumnMapping(t *testing.T) {
	err := validateGrowingColumnGroups(testGrowingPackSchema(), []storagecommon.ColumnGroup{
		{GroupID: 0, Fields: []int64{100, 0, 1}, Columns: []int{2, 0, 1}},
		{GroupID: 101, Fields: []int64{101}, Columns: []int{0}},
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Contains(t, err.Error(), "field 101 maps to column 0 instead of 3")
}

func TestFlushInsertBufferRejectsIncompatibleColumnGroupsBeforeWrite(t *testing.T) {
	const (
		collectionID = int64(1)
		partitionID  = int64(2)
		segmentID    = int64(3)
		vchannel     = "v1"
		timetick     = uint64(10)
	)
	schema := crashTestSchema()
	insert := buildCrashTestInsertMessage(t, vchannel, collectionID, partitionID, segmentID, timetick, timetick)
	pack := crashTestPack(collectionID, partitionID, segmentID, vchannel, timetick, schema, insert)
	pack.Meta.StorageVersion = storage.StorageV2
	pack.Meta.PersistedStorage = testV2Storage(&streamingpb.L1SegmentPersistedStorageV2{Binlogs: []*datapb.FieldBinlog{
		{FieldID: 0, ChildFields: []int64{100, 0, 1}, Format: "parquet"},
		{FieldID: 101, ChildFields: []int64{101, 121}, Format: "parquet"},
	}})
	writeCalls := 0
	writer := &growingBulkPackWriter{writeFn: func(context.Context, *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
		writeCalls++
		return &growingBulkWriteResult{}, nil
	}}

	result, err := writer.FlushInsertBuffer(context.Background(), pack)

	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, retry.IsRecoverable(err), "incompatible persisted groups must not retry object writes")
	require.Nil(t, result)
	require.Zero(t, writeCalls, "schema validation must happen before any storage IO")
}

func TestFlushInsertBufferBuildsStorageV2ColumnGroups(t *testing.T) {
	const (
		collectionID = int64(1)
		partitionID  = int64(2)
		segmentID    = int64(3)
		vchannel     = "v1"
		timetick     = uint64(10)
	)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 0, Name: "row_id", DataType: schemapb.DataType_Int64},
		{FieldID: 1, Name: "timestamp", DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	mutable, err := message.NewInsertMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.InsertMessageHeader{
			CollectionId: collectionID,
			Partitions: []*messagespb.PartitionSegmentAssignment{
				{
					PartitionId: partitionID,
					Rows:        1,
					SegmentAssignment: &messagespb.SegmentAssignment{
						SegmentId: segmentID,
					},
				},
			},
		}).
		WithBody(&msgpb.InsertRequest{
			Version:    msgpb.InsertDataVersion_ColumnBased,
			RowIDs:     []int64{1},
			Timestamps: []uint64{timetick},
			NumRows:    1,
			FieldsData: []*schemapb.FieldData{
				newTestLongFieldData(0, 1),
				newTestLongFieldData(1, int64(timetick)),
				newTestLongFieldData(100, 1),
			},
		}).
		BuildMutable()
	require.NoError(t, err)
	insert := mutable.WithTimeTick(timetick).
		WithLastConfirmedUseMessageID().
		IntoImmutableMessage(walimplstest.NewTestMessageID(1))

	writer := &growingBulkPackWriter{
		writeFn: func(_ context.Context, req *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
			require.Equal(t, storage.StorageV2, req.storageVersion)
			require.NotEmpty(t, req.currentSplit)
			for _, columnGroup := range req.currentSplit {
				require.NotEmpty(t, columnGroup.Fields)
				require.NotEmpty(t, columnGroup.Format)
			}
			return &growingBulkWriteResult{
				insertBinlogs: map[int64]*datapb.FieldBinlog{0: {Binlogs: []*datapb.Binlog{{MemorySize: 123}}}},
			}, nil
		},
	}
	result, err := writer.FlushInsertBuffer(context.Background(), &flushPack{
		Meta: &streamingpb.SegmentAssignmentMeta{
			CollectionId:     collectionID,
			PartitionId:      partitionID,
			SegmentId:        segmentID,
			Vchannel:         vchannel,
			StorageVersion:   storage.StorageV2,
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{},
		},
		CollectionID: collectionID,
		PartitionID:  partitionID,
		SegmentID:    segmentID,
		VChannel:     vchannel,
		FromTimeTick: timetick,
		ToTimeTick:   timetick,
		Schema:       schema,
		Rows:         1,
		Inserts:      []message.ImmutableMessage{insert},
	})
	require.NoError(t, err)
	require.NotNil(t, result.PersistedStorage.GetV2())
	req := buildSaveBinlogPathsRequest(1, &streamingpb.SegmentAssignmentMeta{PersistedStorage: result.PersistedStorage})
	require.EqualValues(t, 123, req.GetStats().GetInsertBinlogSize())
}

func newTestLongFieldData(fieldID int64, values ...int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldId: fieldID,
		Type:    schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: values},
				},
			},
		},
	}
}

func testGrowingPackSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, DataType: schemapb.DataType_Int64},
			{FieldID: 1, DataType: schemapb.DataType_Int64},
			{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, DataType: schemapb.DataType_FloatVector},
		},
	}
}

func TestFlushInsertBufferMaterializesMissingBM25Output(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "consumer_fallback", Version: 1,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "row_id", DataType: schemapb.DataType_Int64},
			{FieldID: 1, Name: "timestamp", DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
				{Key: "max_length", Value: "1024"}, {Key: "enable_analyzer", Value: "true"},
			}},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{{
			Name: "bm25", Type: schemapb.FunctionType_BM25,
			InputFieldNames: []string{"text"}, OutputFieldNames: []string{"sparse"},
			InputFieldIds: []int64{101}, OutputFieldIds: []int64{102},
		}},
	}
	body := &msgpb.InsertRequest{
		Version: msgpb.InsertDataVersion_ColumnBased,
		RowIDs:  []int64{1, 2}, Timestamps: []uint64{10, 10}, NumRows: 2,
		FieldsData: []*schemapb.FieldData{
			newTestLongFieldData(0, 1, 2),
			newTestLongFieldData(1, 10, 10),
			newTestLongFieldData(100, 1, 2),
			{
				FieldId: 101, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"search engine", "distributed database"}}},
				}},
			},
		},
	}
	packFor := func() *flushPack {
		msg := message.NewInsertMessageBuilderV1().WithVChannel("consumer_fallback").
			WithHeader(&messagespb.InsertMessageHeader{
				CollectionId: 991059427,
				Partitions: []*messagespb.PartitionSegmentAssignment{{
					PartitionId: 2, Rows: 2,
					SegmentAssignment: &messagespb.SegmentAssignment{SegmentId: 3},
				}},
			}).
			WithBody(body).MustBuildMutable().WithTimeTick(10).WithLastConfirmedUseMessageID().
			IntoImmutableMessage(walimplstest.NewTestMessageID(1))
		pack := crashTestPack(991059427, 2, 3, "consumer_fallback", 10, schema, msg)
		pack.Rows = 2
		return pack
	}

	t.Run("missing managed runner", func(t *testing.T) {
		// Drop releases managed WAL runners before the final growing flush.
		// With no managed entry for this collection, use a pack-local runner.
		writer := &growingBulkPackWriter{writeFn: func(_ context.Context, req *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
			require.Len(t, req.insertData, 1)
			require.Equal(t, 2, req.insertData[0].Data[102].RowNum())
			return &growingBulkWriteResult{}, nil
		}}
		pack := packFor()
		cached := message.MustAsImmutableInsertMessageV1(pack.Inserts[0]).MustBody()
		before := proto.Clone(cached)
		_, err := writer.FlushInsertBuffer(context.Background(), pack)
		require.NoError(t, err)
		_, stats, err := buildGrowingInsertData(t.Context(), schema, pack)
		require.NoError(t, err)
		require.NotNil(t, stats[102])
		require.True(t, proto.Equal(before, cached), "persistence retries cannot modify the cached raw Body")
	})
	t.Run("persist missing output with StorageV3", func(t *testing.T) {
		storageConfig, cm := setupV3TestEnv(t)
		writer := NewBulkPackWriter(cm, allocator.NewLocalAllocator(1, math.MaxInt64), storageConfig)
		result, err := writer.FlushInsertBuffer(context.Background(), packFor())
		require.NoError(t, err)
		stats, err := packed.GetManifestStats(result.PersistedStorage.GetV3().GetManifestPath(), storageConfig)
		require.NoError(t, err)
		require.NotEmpty(t, stats["bm25.102"].Paths)
	})
	t.Run("transient materialization failure", func(t *testing.T) {
		mockey.PatchConvey("retry instead of poisoning WAL handles", t, func() {
			materializeErr := merr.WrapErrServiceInternalMsg("remote analyzer temporarily unavailable")
			mockey.Mock((*function.FunctionRunnerLocalStore).FillEmbeddingData).Return(materializeErr).Build()
			writer := &growingBulkPackWriter{}
			_, err := writer.FlushInsertBuffer(context.Background(), packFor())
			require.ErrorIs(t, err, materializeErr)
			require.True(t, retry.IsRecoverable(err))
		})
	})
	t.Run("preserve existing output", func(t *testing.T) {
		store := function.NewFunctionRunnerLocalStore()
		defer store.Close()
		require.NoError(t, store.FillEmbeddingData(991059427, schema, body))
		expected := body.FieldsData[len(body.FieldsData)-1].GetVectors().GetSparseFloatVector().Contents
		mockey.PatchConvey("no function execution for materialized WAL", t, func() {
			patch := mockey.Mock((*function.FunctionRunnerLocalStore).FillEmbeddingData).
				Return(merr.WrapErrServiceInternalMsg("must not execute again")).Build()
			data, _, err := buildGrowingInsertData(t.Context(), schema, packFor())
			require.NoError(t, err)
			require.Equal(t, expected, data[0].Data[102].(*storage.SparseFloatVectorFieldData).Contents)
			require.Zero(t, patch.Times())
		})
	})
}

func TestBuildGrowingInsertDataRejectsInvalidPack(t *testing.T) {
	schema := testGrowingPackSchema()
	for _, tc := range []struct {
		name   string
		schema *schemapb.CollectionSchema
		pack   *flushPack
		want   string
	}{
		{"missing primary key", &schemapb.CollectionSchema{}, &flushPack{}, "primary field is not found"},
		{"empty pack", schema, &flushPack{}, "growing insert pack has no insert messages"},
		{"nil WAL message", schema, &flushPack{Inserts: []message.ImmutableMessage{nil}}, "nil insert WAL message"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batches, stats, err := buildGrowingInsertData(context.Background(), tc.schema, tc.pack)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, batches)
			require.Empty(t, stats)
		})
	}
}

func TestV2GrowingPackRejectsInvalidLogPath(t *testing.T) {
	insert := buildCrashTestInsertMessage(t, "v1", 1, 2, 3, 10, 10)
	pack := crashTestPack(1, 2, 3, "v1", 10, crashTestSchema(), insert)
	pack.Meta.StorageVersion = storage.StorageV2
	writer := &growingBulkPackWriter{
		writeFn: func(context.Context, *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
			return &growingBulkWriteResult{
				statsBinlogs: map[int64]*datapb.FieldBinlog{100: {Binlogs: []*datapb.Binlog{{LogPath: "stats/invalid"}}}},
			}, nil
		},
	}
	result, err := writer.FlushInsertBuffer(t.Context(), pack)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, retry.IsRecoverable(err))
	require.Nil(t, result)
}

func TestV2GrowingPackReusesSplitAfterLegacyFlush(t *testing.T) {
	schema := crashTestSchema()
	meta := &streamingpb.SegmentAssignmentMeta{
		CollectionId: 1, PartitionId: 2, SegmentId: 3, StorageVersion: storage.StorageV2,
		PersistedStorage: testV2Storage(&streamingpb.L1SegmentPersistedStorageV2{
			Binlogs: []*datapb.FieldBinlog{{FieldID: 0}, {FieldID: 1}, {FieldID: 100}, {FieldID: 101}},
		}),
	}
	var firstSplit []storagecommon.ColumnGroup
	writer := &growingBulkPackWriter{}
	for _, tick := range []uint64{10, 20} {
		pack := crashTestPack(1, 2, 3, "v1", tick, schema, buildCrashTestInsertMessage(t, "v1", 1, 2, 3, tick, tick))
		pack.Meta = meta
		writer.writeFn = func(_ context.Context, req *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
			if tick == 10 {
				firstSplit = req.currentSplit
			} else {
				require.Equal(t, firstSplit, req.currentSplit)
			}
			inserts := make(map[int64]*datapb.FieldBinlog)
			for _, group := range req.currentSplit {
				inserts[group.GroupID] = &datapb.FieldBinlog{
					FieldID: group.GroupID, ChildFields: group.Fields, Format: group.Format,
					Binlogs: []*datapb.Binlog{{LogID: int64(tick)}},
				}
			}
			return &growingBulkWriteResult{insertBinlogs: inserts}, nil
		}
		result, err := writer.FlushInsertBuffer(t.Context(), pack)
		require.NoError(t, err)
		appendPersistedStorage(result.PersistedStorage, meta)
		fields := meta.GetPersistedStorage().GetV2().GetBinlogs()
		require.Len(t, fields, 4)
		require.Equal(t, []int64{0, 1, 100}, fields[0].GetChildFields())
		require.EqualValues(t, 1, fields[1].GetFieldID())
		require.Empty(t, fields[1].GetChildFields())
		require.EqualValues(t, 100, fields[2].GetFieldID())
		require.Empty(t, fields[2].GetChildFields())
		require.Equal(t, []int64{101}, fields[3].GetChildFields())
	}
}

func TestV2GrowingPackMergesCompressedFields(t *testing.T) {
	schema := crashTestSchema()
	meta := &streamingpb.SegmentAssignmentMeta{CollectionId: 1, PartitionId: 2, SegmentId: 3, StorageVersion: storage.StorageV2}
	writer := &growingBulkPackWriter{}
	for _, tick := range []uint64{10, 20} {
		pack := crashTestPack(1, 2, 3, "v1", tick, schema, buildCrashTestInsertMessage(t, "v1", 1, 2, 3, tick, tick))
		pack.Meta = meta
		field := func(kind storage.BinlogType, id int64) *datapb.FieldBinlog {
			path, err := binlog.BuildLogPath(kind, 1, 2, 3, id, int64(tick))
			require.NoError(t, err)
			return &datapb.FieldBinlog{FieldID: id, Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 1, MemorySize: 10, TimestampFrom: tick, TimestampTo: tick}}}
		}
		writer.writeFn = func(_ context.Context, req *growingBulkWriteRequest) (*growingBulkWriteResult, error) {
			insert := field(storage.InsertBinlog, 100)
			insert.ChildFields = []int64{100, 0, 1}
			insert.Format = "parquet"
			inserts := map[int64]*datapb.FieldBinlog{100: insert}
			if tick == 20 {
				require.Equal(t, []int64{100, 0, 1}, req.currentSplit[0].Fields)
				extra := field(storage.InsertBinlog, 7)
				extra.ChildFields = []int64{101}
				extra.Format = "vortex"
				inserts[7] = extra
			}
			return &growingBulkWriteResult{
				insertBinlogs: inserts,
				statsBinlogs:  map[int64]*datapb.FieldBinlog{100: field(storage.StatsBinlog, 100)},
				bm25Binlogs:   map[int64]*datapb.FieldBinlog{101: field(storage.BM25Binlog, 101)},
			}, nil
		}
		result, err := writer.FlushInsertBuffer(t.Context(), pack)
		require.NoError(t, err)
		frozen := meta.PersistedStorage
		before := proto.CloneOf(frozen)
		appendPersistedStorage(result.PersistedStorage, meta)
		require.True(t, proto.Equal(before, frozen))
	}
	req := buildSaveBinlogPathsRequest(1, meta)
	require.Len(t, req.Field2BinlogPaths, 2)
	require.EqualValues(t, 7, req.Field2BinlogPaths[0].FieldID)
	group := req.Field2BinlogPaths[1]
	require.EqualValues(t, 100, group.FieldID)
	require.Equal(t, []int64{100, 0, 1}, group.ChildFields)
	require.Equal(t, "parquet", group.Format)
	for _, f := range []*datapb.FieldBinlog{group, req.Field2StatslogPaths[0], req.Field2Bm25LogPaths[0]} {
		require.Len(t, f.Binlogs, 2)
		require.EqualValues(t, 10, f.Binlogs[0].LogID)
		require.EqualValues(t, 20, f.Binlogs[1].LogID)
		require.Empty(t, f.Binlogs[0].LogPath)
		require.Empty(t, f.Binlogs[1].LogPath)
	}
	require.EqualValues(t, 30, req.Stats.InsertBinlogSize)
	require.EqualValues(t, 3, req.Stats.InsertBinlogCount)
	require.EqualValues(t, 40, req.Stats.StatsBinlogSize)
	require.EqualValues(t, 10, req.Stats.TimestampFrom)
	require.EqualValues(t, 20, req.Stats.TimestampTo)
	require.Empty(t, req.ManifestPath)
}

func TestV3AppendKeepsImmutableLayout(t *testing.T) {
	old := &streamingpb.L1SegmentPersistedStorageV3{ManifestPath: "old", Statistics: &datapb.Statistics{InsertBinlogSize: 1}, ColumnGroups: []*streamingpb.ColumnGroupSplit{{GroupId: 5}}}
	meta := &streamingpb.SegmentAssignmentMeta{PersistedStorage: testV3Storage(old)}
	appendPersistedStorage(testV3Storage(&streamingpb.L1SegmentPersistedStorageV3{ColumnGroups: []*streamingpb.ColumnGroupSplit{{GroupId: 9}}}), meta)
	require.True(t, proto.Equal(old, meta.PersistedStorage.GetV3()))
}
