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

package segments

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCreateStorageConfigTalonStages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   string
		stages string
		want   uint32
		mask   uint32
	}{
		{name: "all_reads", mode: "1", stages: "all", want: 1, mask: ^uint32(0)},
		{name: "small_reads", mode: "2", stages: "all", want: 2, mask: ^uint32(0)},
		{name: "load_open_only", mode: "1", stages: "load_open", want: 1, mask: 1},
		{name: "load_open_small_reads", mode: "2", stages: "load_open", want: 2, mask: 1},
		{name: "disabled", mode: "0", stages: "all", want: 0, mask: ^uint32(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			require.NoError(t, params.Save("common.storage.talon.mode", tc.mode))
			require.NoError(t, params.Save("common.storage.talon.enabledStages", tc.stages))
			require.NoError(t, params.Save("common.storage.talon.enableForExternalTable", "true"))
			require.NoError(t, params.Save("common.cloud.clusterId", "cluster-1"))
			for _, storageType := range []string{"remote", "local"} {
				require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, storageType))
				config := createStorageConfig()
				assert.Equal(t, tc.want, config.GetTalonMode(), storageType)
				assert.Equal(t, tc.mask, config.GetTalonEnabledStages(), storageType)
				assert.Equal(t, params.CommonCfg.TalonNamespace(), config.GetTalonNamespace(), storageType)
				assert.True(t, config.GetTalonEnableForExternalTable())
				assert.Equal(t, tc.mode, params.CommonCfg.StorageTalonMode.GetValue())
				packedConfig := packed.CreateStorageConfig()
				assert.Equal(t, tc.want, packedConfig.GetTalonMode())
				assert.Equal(t, tc.mask, packedConfig.GetTalonEnabledStages())
				assert.Equal(t, config.GetTalonNamespace(), packedConfig.GetTalonNamespace())
			}
		})
	}
}

func TestGetLocalDiskUsage(t *testing.T) {
	duf := &diskUsageFetcher{
		usage: atomic.NewInt64(0),
		err:   atomic.NewError(nil),
	}
	loader := &segmentLoader{duf: duf}
	usage, err := loader.GetLocalDiskUsage()
	assert.NoError(t, err)
	assert.Zero(t, usage)

	duf.usage.Store(100)
	seedPacerReservation(&loader.pacer, LoadResource{DiskSize: 20})
	usage, err = loader.GetLocalDiskUsage()
	assert.NoError(t, err)
	assert.Equal(t, int64(100), usage)

	duf.err.Store(merr.WrapErrServiceInternalMsg("disk usage unavailable"))
	_, err = loader.GetLocalDiskUsage()
	assert.Error(t, err)
}

type SegmentLoaderSuite struct {
	suite.Suite
	loader Loader

	// Dependencies
	manager      *Manager
	rootPath     string
	chunkManager storage.ChunkManager

	// Data
	collectionID int64
	partitionID  int64
	segmentID    int64
	schema       *schemapb.CollectionSchema
	segmentNum   int
}

type eofRecordReader struct{}

func (eofRecordReader) Next() (storage.Record, error) {
	return nil, io.EOF
}

func (eofRecordReader) Close() error {
	return nil
}

type deltaLoadTestSegment struct {
	Segment

	id           int64
	collectionID int64
	deltaData    *storage.DeltaData
}

func (s *deltaLoadTestSegment) ID() int64 {
	return s.id
}

func (s *deltaLoadTestSegment) Collection() int64 {
	return s.collectionID
}

func (s *deltaLoadTestSegment) LastDeltaTimestamp() uint64 {
	return 0
}

func (s *deltaLoadTestSegment) LoadDeltaData(ctx context.Context, deltaData *storage.DeltaData) error {
	s.deltaData = deltaData
	return nil
}

func TestLoadDeltalogsExternalRealPKManifestReadsSourceDeltas(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := context.Background()

	collectionID := int64(1000)
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"

	manager := NewManager()
	err := manager.Collection.PutOrRef(collectionID, schema, nil, &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: collectionID,
	})
	if !assert.NoError(t, err) {
		return
	}
	defer manager.Collection.Unref(collectionID, 1)

	loader := &segmentLoader{manager: manager}
	segment := &deltaLoadTestSegment{id: 3000, collectionID: collectionID}

	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	var gotPathSets [][]string
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			gotPathSets = append(gotPathSets, append([]string(nil), paths...))
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = loader.LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    segment.id,
		CollectionID: collectionID,
		ManifestPath: manifestPath,
	})

	assert.NoError(t, err)
	assert.NotNil(t, segment.deltaData)
	assert.EqualValues(t, 1, readerCalled.Load())
	assert.Equal(t, [][]string{{sourceDeltaPath}}, gotPathSets)
}

func TestLoadDeltalogsExternalRealPKManifestRejectsTargetDeltas(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	ctx := context.Background()

	collectionID := int64(1000)
	schema := milvusTableCollectionSchema(false)
	schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"

	manager := NewManager()
	err := manager.Collection.PutOrRef(collectionID, schema, nil, &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: collectionID,
	})
	if !assert.NoError(t, err) {
		return
	}
	defer manager.Collection.Unref(collectionID, 1)

	loader := &segmentLoader{manager: manager}
	segment := &deltaLoadTestSegment{id: 3000, collectionID: collectionID}

	targetDeltaPath := "files/insert_log/100/200/300/_delta/88"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    targetDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = loader.LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    segment.id,
		CollectionID: collectionID,
		ManifestPath: manifestPath,
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "real-PK manifest must not contain target-owned deltalog")
	assert.EqualValues(t, 0, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) SetupSuite() {
	paramtable.Init()
	suite.rootPath = suite.T().Name()
	suite.collectionID = rand.Int63()
	suite.partitionID = rand.Int63()
	suite.segmentID = rand.Int63()
	suite.segmentNum = 5
	initcore.InitExecExpressionFunctionFactory()
}

func (suite *SegmentLoaderSuite) SetupTest() {
	ctx := context.Background()

	// TODO:: cpp chunk manager not support local chunk manager
	// suite.chunkManager = storage.NewLocalChunkManager(storage.RootPath(
	//	fmt.Sprintf("/tmp/milvus-ut/%d", rand.Int63())))
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(ctx)

	// Dependencies
	suite.manager = NewManager()
	suite.loader = NewLoader(ctx, suite.manager, suite.chunkManager)
	initcore.InitRemoteChunkManager(paramtable.Get())
	initcore.InitLocalChunkManager(suite.rootPath)
	initcore.InitMmapManager(paramtable.Get(), 1)
	initcore.InitTieredStorage(paramtable.Get())
	// Like the query node, initialize the process-wide default filesystem once
	// from common.storageType so it matches the remote ChunkManager.
	initcore.InitStorageV2FileSystem(paramtable.Get())

	// Data
	suite.schema = mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
	indexMeta := mock_segcore.GenTestIndexMeta(suite.collectionID, suite.schema)
	loadMeta := &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: suite.collectionID,
		PartitionIDs: []int64{suite.partitionID},
	}
	suite.manager.Collection.PutOrRef(suite.collectionID, suite.schema, indexMeta, loadMeta)
}

func (suite *SegmentLoaderSuite) TearDownTest() {
	ctx := context.Background()
	for i := 0; i < suite.segmentNum; i++ {
		suite.manager.Segment.Remove(context.Background(), suite.segmentID+int64(i), querypb.DataScope_All)
	}
	suite.chunkManager.RemoveWithPrefix(ctx, suite.rootPath)
}

func (suite *SegmentLoaderSuite) loadSealed(ctx context.Context, infos ...*querypb.SegmentLoadInfo) ([]Segment, error) {
	coll := suite.manager.Collection.Get(suite.collectionID)
	var loaded []Segment
	for _, info := range infos {
		prepared, err := PrepareSegmentLoadInfo(info, coll.Schema())
		if err != nil {
			return nil, err
		}
		seg, err := NewSegment(ctx, coll, suite.manager.Segment, SegmentTypeSealed, 0, prepared)
		if err != nil {
			return nil, err
		}
		suite.T().Cleanup(func() { seg.Release(ctx) })
		reservation, err := suite.loader.LoadSegment(ctx, seg, prepared, nil)
		if reservation != nil {
			reservation.Release()
		}
		if err != nil {
			return nil, err
		}
		loaded = append(loaded, seg)
	}
	return loaded, nil
}

func (suite *SegmentLoaderSuite) TestLoadWithIndex() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		vecFields := funcutil.GetVecFieldIDs(suite.schema)
		indexInfo, err := mock_segcore.GenAndSaveIndex(
			suite.collectionID,
			suite.partitionID,
			segmentID,
			vecFields[0],
			msgLength,
			mock_segcore.IndexFaissIVFFlat,
			metric.L2,
			suite.chunkManager,
		)
		suite.NoError(err)
		indexInfo.NumRows = int64(msgLength)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			IndexInfos:    []*querypb.FieldIndexInfo{indexInfo},
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loadSealed(ctx, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
	}
}

func (suite *SegmentLoaderSuite) TestLoadWithIndexPreferFieldDataWhenIndexHasRawData() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	oldPreferFieldData := paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue("true")
	initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	defer func() {
		paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue(oldPreferFieldData)
		initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	}()

	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		vecFields := funcutil.GetVecFieldIDs(suite.schema)
		indexInfo, err := mock_segcore.GenAndSaveIndex(
			suite.collectionID,
			suite.partitionID,
			segmentID,
			vecFields[0],
			msgLength,
			mock_segcore.IndexFaissIVFFlat,
			metric.L2,
			suite.chunkManager,
		)
		suite.NoError(err)
		indexInfo.NumRows = int64(msgLength)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			IndexInfos:    []*querypb.FieldIndexInfo{indexInfo},
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loadSealed(ctx, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
		suite.True(segment.HasRawData(vecFields[0]))

		localSegment, ok := segment.(*LocalSegment)
		suite.True(ok)
		suite.True(localSegment.HasFieldData(vecFields[0]))
	}
}

// Negative counterpart: with the flag off (default) and the index already
// holding raw data, the loader must skip loading the field data — otherwise
// the memory-saving behavior relied on by existing deployments is broken.
func (suite *SegmentLoaderSuite) TestLoadWithIndexSkipsFieldDataByDefault() {
	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	oldPreferFieldData := paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue("false")
	initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	defer func() {
		paramtable.Get().QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.SwapTempValue(oldPreferFieldData)
		initcore.SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	}()

	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		vecFields := funcutil.GetVecFieldIDs(suite.schema)
		indexInfo, err := mock_segcore.GenAndSaveIndex(
			suite.collectionID,
			suite.partitionID,
			segmentID,
			vecFields[0],
			msgLength,
			mock_segcore.IndexFaissIVFFlat,
			metric.L2,
			suite.chunkManager,
		)
		suite.NoError(err)
		indexInfo.NumRows = int64(msgLength)
		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			IndexInfos:    []*querypb.FieldIndexInfo{indexInfo},
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loadSealed(ctx, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
		suite.True(segment.HasRawData(vecFields[0]))

		localSegment, ok := segment.(*LocalSegment)
		suite.True(ok)
		suite.False(localSegment.HasFieldData(vecFields[0]))
	}
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilter() {
	params := paramtable.Get()
	lazyConfig := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	suite.Require().NoError(params.Save(lazyConfig.Key, "false"))
	defer params.Reset(lazyConfig.Key)

	ctx := context.Background()
	loadInfos := make([]*querypb.SegmentLoadInfo, 0, suite.segmentNum)

	msgLength := 100
	// Load sealed
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(i)
		binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
			suite.collectionID,
			suite.partitionID,
			segmentID,
			msgLength,
			suite.schema,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	bfs, err := suite.loader.LoadBloomFilterSetWithSchema(ctx, suite.schema, false, loadInfos...)
	suite.NoError(err)

	for _, bf := range bfs {
		suite.Positive(bf.MemSize(), "eager loading reads stats during preparation")
		for pk := 0; pk < 100; pk++ {
			exist := bf.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(int64(pk))}))[0]
			suite.Require().True(exist)
		}
	}
}

func TestLoadSealedBloomFilterOnDemand(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, initcore.InitTieredStorage(params))
	lazyConfig := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	require.False(t, lazyConfig.GetAsBool())
	require.NoError(t, params.Save(lazyConfig.Key, "true"))
	t.Cleanup(func() { params.Reset(lazyConfig.Key) })

	ctx := context.Background()
	cm := storage.NewLocalChunkManager()
	loader := &segmentLoader{cm: cm}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := GetPkField(schema).GetFieldID()
	pk := storage.NewInt64PrimaryKey(42)
	stat, err := storage.NewPrimaryKeyStats(pkFieldID, int64(schemapb.DataType_Int64), 1)
	require.NoError(t, err)
	stat.Update(pk)
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.Generate(stat))

	path := filepath.Join(t.TempDir(), "100")
	info := &querypb.SegmentLoadInfo{
		SegmentID:   1,
		PartitionID: 2,
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: pkFieldID,
			Binlogs: []*datapb.Binlog{{LogPath: path}},
		}},
	}
	bfs, err := loader.LoadBloomFilterSetWithSchema(ctx, schema, true, info)
	require.NoError(t, err)
	require.Len(t, bfs, 1)
	t.Cleanup(bfs[0].Refund)
	require.Zero(t, bfs[0].MemSize())

	// No stats file exists during preparation. The first check reads the
	// stats file created after preparation returns.
	require.NoError(t, cm.Write(ctx, path, writer.GetBuffer()))
	require.False(t, bfs[0].PkCandidateExist())
	require.Eventually(t, bfs[0].PkCandidateExist, 5*time.Second, time.Millisecond)
	require.Equal(t, []bool{true, false}, bfs[0].BatchPkExist(storage.NewBatchLocationsCache(
		[]storage.PrimaryKey{pk, storage.NewInt64PrimaryKey(43)})))
}

func TestLoaderSingleAdmissionUnknownBloomSize(t *testing.T) {
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	key := "bloom_filter.100"
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: key, Files: []string{filepath.Join(dir, "_stats", key, "100")}, Metadata: map[string]string{"memory_size": "unknown"}}}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	ctx := packed.WithLoadManifest(t.Context(), manifest)
	info := &querypb.SegmentLoadInfo{StorageVersion: storage.StorageV3, ManifestPath: pointer, NumOfRows: 100}
	peak, err := eagerBloomPeak(ctx, info, 100)
	require.NoError(t, err)
	require.EqualValues(t, 800, peak)
	info.Stats = &datapb.Statistics{StatsBinlogSize: 700}
	peak, err = eagerBloomPeak(ctx, info, 100)
	require.NoError(t, err)
	require.EqualValues(t, 1400, peak)
	peak, err = eagerBloomPeak(ctx, info, 101)
	require.NoError(t, err)
	require.Zero(t, peak)
}

func TestLoaderSingleAdmissionManifestPK(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	key := fmt.Sprintf("bloom_filter.%d", GetPkField(schema).GetFieldID())
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: key, Files: []string{filepath.Join(dir, "_stats", key, "100")}, Metadata: map[string]string{"memory_size": "37"}}}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(t.Context(), pointer, config)
	require.NoError(t, err)
	defer manifest.Close()
	ctx := packed.WithLoadManifest(t.Context(), manifest)
	info := &querypb.SegmentLoadInfo{SegmentID: 1, StorageVersion: storage.StorageV3, ManifestPath: pointer}
	reserve := mockey.Mock(tryReserveLoadingResource).Return(true).Build()
	defer reserve.UnPatch()
	defer mockey.Mock(releaseLoadingResource).Return().Build().UnPatch()
	a, err := loader.admitNativePlan(ctx, schema, info, &segcore.SegmentLoadPlan{}, eagerPK)
	require.NoError(t, err)
	require.NotNil(t, a)
	defer a.Release()
	require.EqualValues(t, 74, loader.pacer.ledger.reserved().MemorySize)
	require.Equal(t, 1, reserve.Times())
}

func TestLazyBloomFilterUsesPreparedV3Manifest(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, initcore.InitTieredStorage(params))
	lazy := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	oldLazy := lazy.SwapTempValue("true")
	t.Cleanup(func() { lazy.SwapTempValue(oldLazy) })

	ctx := t.Context()
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := GetPkField(schema).GetFieldID()
	key := fmt.Sprintf("bloom_filter.%d", pkFieldID)
	statsPath := filepath.Join(dir, "_stats", key, "100")
	pointer, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(dir, packed.ManifestEarliest), config,
		&packed.ManifestUpdates{Stats: []packed.StatEntry{{Key: key, Files: []string{statsPath}}}})
	require.NoError(t, err)
	manifest, err := packed.OpenLoadManifest(ctx, pointer, config)
	require.NoError(t, err)
	cm := storage.NewLocalChunkManager()
	loader := &segmentLoader{cm: cm}
	bfs, err := loader.LoadBloomFilterSetWithSchema(packed.WithLoadManifest(ctx, manifest), schema, true,
		&querypb.SegmentLoadInfo{SegmentID: 1, StorageVersion: storage.StorageV3, ManifestPath: pointer})
	manifest.Close()
	require.NoError(t, err)
	require.Len(t, bfs, 1)
	t.Cleanup(bfs[0].Refund)

	writer := &storage.StatsWriter{}
	require.NoError(t, writer.GenerateByData(pkFieldID, schemapb.DataType_Int64, &storage.Int64FieldData{Data: []int64{42}}))
	require.NoError(t, cm.Write(ctx, statsPath, writer.GetBuffer()))
	packed.HoldManifestFFIForTest(t)
	require.Eventually(t, bfs[0].PkCandidateExist, 5*time.Second, time.Millisecond,
		"a prepared segment must load its Bloom stats without reopening its manifest")
	require.Equal(t, []bool{true, false}, bfs[0].BatchPkExist(storage.NewBatchLocationsCache(
		[]storage.PrimaryKey{storage.NewInt64PrimaryKey(42), storage.NewInt64PrimaryKey(43)})))
}

func TestLoadSealedBloomFilterWithUnreadableStats(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	cm := storage.NewLocalChunkManager()
	loader := &segmentLoader{cm: cm}
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := GetPkField(schema).GetFieldID()
	for _, tc := range []struct {
		name         string
		manifestPath string
		payload      []byte
	}{
		{name: "invalid manifest", manifestPath: "invalid-manifest-path"},
		{name: "missing file"},
		{name: "empty file", payload: []byte{}},
		{name: "incomplete JSON", payload: []byte(`{"fieldID":1}`)},
		{name: "missing field ID", payload: []byte(`{}`)},
		{name: "missing bloom filter", payload: []byte(`{"fieldID":1,"min":42,"max":42}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "100")
			if tc.payload != nil {
				require.NoError(t, cm.Write(ctx, path, tc.payload))
			}
			info := &querypb.SegmentLoadInfo{
				ManifestPath: tc.manifestPath,
				Statslogs: []*datapb.FieldBinlog{{
					FieldID: pkFieldID,
					Binlogs: []*datapb.Binlog{{LogPath: path}},
				}},
			}
			err := loader.loadLazyBloomFilter(ctx, info, pkFieldID, func([]*storage.PkStatistics) {
				t.Fatal("unreadable stats were published")
			})
			require.Error(t, err)
		})
	}
}

func TestReleasedV3BloomLoadsFreeWorkersForV2(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, initcore.InitTieredStorage(params))
	lazy := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	oldLazy := lazy.SwapTempValue("true")
	t.Cleanup(func() { lazy.SwapTempValue(oldLazy) })
	storageType := &params.CommonCfg.StorageType
	oldStorageType := storageType.SwapTempValue("local")
	t.Cleanup(func() { storageType.SwapTempValue(oldStorageType) })

	const workers = 4
	schema := mock_segcore.GenTestCollectionSchema("sealed-stats", schemapb.DataType_Int64, false)
	pkFieldID := GetPkField(schema).GetFieldID()
	dir := t.TempDir()
	var infos []*querypb.SegmentLoadInfo
	for i := range workers {
		infos = append(infos, &querypb.SegmentLoadInfo{
			SegmentID:    int64(i + 1),
			ManifestPath: packed.MarshalManifestPath(dir, 1),
		})
	}
	statsPath := filepath.Join(dir, "100")
	infos = append(infos, &querypb.SegmentLoadInfo{
		SegmentID: workers + 1,
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: pkFieldID,
			Binlogs: []*datapb.Binlog{{LogPath: statsPath}},
		}},
	})
	cm := storage.NewLocalChunkManager()
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.GenerateByData(pkFieldID, schemapb.DataType_Int64, &storage.Int64FieldData{Data: []int64{42}}))
	require.NoError(t, cm.Write(t.Context(), statsPath, writer.GetBuffer()))
	loader := &segmentLoader{cm: cm}
	bfs, err := loader.LoadBloomFilterSetWithSchema(t.Context(), schema, true, infos...)
	require.NoError(t, err)
	for _, bf := range bfs {
		t.Cleanup(bf.Refund)
	}

	attempts := packed.HoldManifestFFIForTest(t)
	for _, bf := range bfs[:workers] {
		require.False(t, bf.PkCandidateExist())
	}
	require.Eventually(t, func() bool { return attempts() == workers }, 5*time.Second, time.Millisecond,
		"all V3 workers must reach manifest admission before release")
	for _, bf := range bfs[:workers] {
		bf.Refund()
	}
	v2 := bfs[workers]
	require.Eventually(t, v2.PkCandidateExist, 5*time.Second, time.Millisecond,
		"V2 Bloom filter should load while manifest slots remain occupied")
}

func TestLoadSealedBloomFilterSkipsReadWhenReservationFails(t *testing.T) {
	paramtable.Init()
	path := filepath.Join(t.TempDir(), "100")
	loader := &segmentLoader{cm: storage.NewLocalChunkManager()}
	reserveErr := merr.WrapErrSegmentRequestResourceFailed("memory", "injected admission failure")
	reserve := mockey.Mock(reserveBloomFilterMemory).To(func(_ context.Context, size int64, timeout time.Duration) (func(), error) {
		assert.EqualValues(t, 64, size)
		assert.Zero(t, timeout)
		return nil, reserveErr
	}).Build()
	defer reserve.UnPatch()

	info := &querypb.SegmentLoadInfo{
		Statslogs: []*datapb.FieldBinlog{{
			FieldID: 100,
			Binlogs: []*datapb.Binlog{{LogPath: path, MemorySize: 64}},
		}},
	}
	err := loader.loadLazyBloomFilter(t.Context(), info, 100, func([]*storage.PkStatistics) {
		t.Fatal("stats were published after failed admission")
	})
	require.ErrorIs(t, err, reserveErr)
	require.Equal(t, 1, reserve.Times())
}

func (suite *SegmentLoaderSuite) TestLoadWithoutBloomFilter() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.BloomFilterEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.BloomFilterEnabled.Key)

	ctx := context.Background()
	msgLength := 100

	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	segments, err := suite.loadSealed(ctx, loadInfo)
	suite.NoError(err)
	suite.Len(segments, 1)
	suite.False(segments[0].PkCandidateExist())

	bfs, err := suite.loader.LoadBloomFilterSetWithSchema(ctx, suite.schema, false, loadInfo)
	suite.NoError(err)
	suite.NotNil(bfs)
	suite.Len(bfs, 1)
	suite.False(bfs[0].PkCandidateExist()) // metadata-only stub when BF disabled
}

// TestLoadDeltaLogsV3PlaceholderSkipsPathRead verifies that for V3 (manifest)
// segments, the pathless Deltalogs summary placeholder in SegmentLoadInfo is
// treated as metadata-only and does NOT trigger the V1 path-based delta
// download loop. The real delta data for V3 segments is loaded via
// NewDeltalogReaderFromManifest instead.
func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3PlaceholderSkipsPathRead() {
	ctx := context.Background()

	// Load a base segment so we have a concrete LocalSegment to run loadDeltalogs against.
	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0]

	readerCalled := atomic.NewInt32(0)
	manifestCalled := atomic.NewInt32(0)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, stages ...uint32) ([]string, error) {
			manifestCalled.Inc()
			suite.Equal([]uint32{2}, stages, "only the manifest read selects the Talon stage")
			// Return empty paths — no delta data in manifest.
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return nil, errors.New("should not be called when manifest has no delta paths")
		},
	).Build()
	defer patchReader.UnPatch()

	v3LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		ManifestPath: "/tmp/fake/manifest.json?version=0",
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogID:      1234,
				EntriesNum: 10,
				MemorySize: 1024,
				// LogPath intentionally empty — this is the summary placeholder.
			}},
		}},
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	loader := suite.loader.(*segmentLoader)
	err = loader.LoadDeltaLogsWithoutResource(ctx, segment, v3LoadInfo)
	suite.NoError(err)
	suite.EqualValues(1, manifestCalled.Load(),
		"GetDeltaLogPathsFromManifest must be called for V3 segments")
	suite.EqualValues(0, readerCalled.Load(),
		"NewDeltalogReader must not be called when manifest returns no paths")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestStorageV3DeltasUseFFIReader() {
	ctx := context.Background()

	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0]

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.PutOrRef(suite.collectionID, suite.schema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 1}))

	sourceDeltaPath := "s3://source-bucket/files/insert_log/1/_delta/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	sourceDeltalogsCalled := atomic.NewInt32(0)
	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).To(
		func(gotManifestPath string, storageConfig *indexpb.StorageConfig, extfs packed.ExternalSpecContext, stages ...uint32) ([]*datapb.FieldBinlog, error) {
			sourceDeltalogsCalled.Inc()
			suite.Equal([]uint32{2}, stages)
			suite.Equal(manifestPath, gotManifestPath)
			suite.Equal(suite.collectionID, extfs.CollectionID)
			suite.Equal(suite.schema.GetExternalSource(), extfs.Source)
			suite.Equal(suite.schema.GetExternalSpec(), extfs.Spec)
			return []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{
					LogPath:    sourceDeltaPath,
					EntriesNum: 1,
				}},
			}}, nil
		},
	).Build()
	defer patchSourceDeltalogs.UnPatch()

	readerCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal([]string{sourceDeltaPath}, paths)
			return eofRecordReader{}, nil
		},
	).Build()
	defer patchReader.UnPatch()

	err = suite.loader.(*segmentLoader).LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		ManifestPath:  manifestPath,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})

	suite.NoError(err)
	suite.EqualValues(1, sourceDeltalogsCalled.Load())
	suite.EqualValues(1, readerCalled.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsExternalRealPKManifestLegacyL0UsesLegacyReader() {
	ctx := context.Background()

	msgLength := 4
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	segment := segs[0]

	suite.schema.ExternalSource = "s3://source-bucket/snapshots/100/metadata/200.json"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)
	suite.Require().NotNil(pkField)
	pkField.ExternalField = pkField.GetName()
	suite.Require().NoError(suite.manager.Collection.PutOrRef(suite.collectionID, suite.schema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 1}))

	sourceDeltaPath := "s3://source-bucket/files/delta_log/1/2/3/100"
	manifestPath := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)

	patchSourceDeltalogs := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).
		Return([]*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    sourceDeltaPath,
				EntriesNum: 1,
			}},
		}}, nil).
		Build()
	defer patchSourceDeltalogs.UnPatch()

	legacyReaderCalled := atomic.NewInt32(0)
	patchReader := mockey.Mock(storage.NewDeltalogReader).
		To(func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			legacyReaderCalled.Inc()
			suite.Equal(schemapb.DataType_Int64, pkType)
			suite.Equal([]string{sourceDeltaPath}, paths)
			return eofRecordReader{}, nil
		}).Build()
	defer patchReader.UnPatch()

	err = suite.loader.(*segmentLoader).LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		ManifestPath:  manifestPath,
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})

	suite.NoError(err)
	suite.EqualValues(1, legacyReaderCalled.Load())
}

func TestReadExternalFiles(t *testing.T) {
	storageConfig := &indexpb.StorageConfig{StorageType: "local"}
	extfs := packed.ExternalSpecContext{
		CollectionID: 100,
		Source:       "s3://bucket/source",
		Spec:         `{"format":"milvus-table"}`,
	}
	paths := []string{
		"s3://bucket/source/_delta/1",
		"files/insert_log/100/10/20/_delta/2",
	}

	var gotPaths []string
	var gotExtfs []packed.ExternalSpecContext
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, ctx packed.ExternalSpecContext) ([]byte, error) {
			assert.Same(t, storageConfig, sc)
			gotPaths = append(gotPaths, filePath)
			gotExtfs = append(gotExtfs, ctx)
			return []byte("delta:" + filePath), nil
		}).Build()
	defer patchRead.UnPatch()

	data, err := readExternalFiles(context.Background(), storageConfig, extfs, paths)

	assert.NoError(t, err)
	assert.Equal(t, paths, gotPaths)
	assert.Equal(t, []packed.ExternalSpecContext{extfs, extfs}, gotExtfs)
	assert.Equal(t, [][]byte{
		[]byte("delta:s3://bucket/source/_delta/1"),
		[]byte("delta:files/insert_log/100/10/20/_delta/2"),
	}, data)
}

func (suite *SegmentLoaderSuite) makeExternalRealPKBFLoadInfo(ctx context.Context) (*querypb.SegmentLoadInfo, []string, []byte) {
	suite.schema.ExternalSource = "s3://bucket/source"
	suite.schema.ExternalSpec = `{"format":"milvus-table"}`
	pkField := GetPkField(suite.schema)

	_, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		10,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)
	suite.Require().Len(statsLogs, 1)
	suite.Require().Len(statsLogs[0].GetBinlogs(), 1)

	localStatsPath := statsLogs[0].GetBinlogs()[0].GetLogPath()
	payload, err := suite.chunkManager.Read(ctx, localStatsPath)
	suite.Require().NoError(err)

	externalStatsPaths := []string{
		fmt.Sprintf("s3://bucket/source/_stats/bloom_filter.%d/1001", pkField.GetFieldID()),
		fmt.Sprintf("s3://bucket/source/_stats/bloom_filter.%d/1002", pkField.GetFieldID()),
	}
	statsLogs[0].FieldID = pkField.GetFieldID()
	statsLogs[0].GetBinlogs()[0].LogPath = externalStatsPaths[0]
	statsLogs[0].GetBinlogs()[0].MemorySize = int64(len(payload))
	statsLogs[0].Binlogs = append(statsLogs[0].GetBinlogs(), &datapb.Binlog{
		LogID:      1002,
		LogPath:    externalStatsPaths[1],
		MemorySize: int64(len(payload)),
	})

	return &querypb.SegmentLoadInfo{
		SegmentID:      suite.segmentID,
		PartitionID:    suite.partitionID,
		CollectionID:   suite.collectionID,
		Statslogs:      statsLogs,
		StorageVersion: storage.StorageV3,
		InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}, externalStatsPaths, payload
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKUsesExternalStats() {
	params := paramtable.Get()
	lazyConfig := &params.QueryNodeCfg.TieredLazyBloomFilterEnabled
	suite.Require().NoError(params.Save(lazyConfig.Key, "true"))
	defer params.Reset(lazyConfig.Key)

	ctx := context.Background()
	loadInfo, externalStatsPaths, payload := suite.makeExternalRealPKBFLoadInfo(ctx)

	readCalls := atomic.NewInt32(0)
	var gotPaths []string
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, extfs packed.ExternalSpecContext) ([]byte, error) {
			readCalls.Inc()
			gotPaths = append(gotPaths, filePath)
			suite.Equal(suite.collectionID, extfs.CollectionID)
			suite.Equal(suite.schema.GetExternalSource(), extfs.Source)
			suite.Equal(suite.schema.GetExternalSpec(), extfs.Spec)
			return payload, nil
		}).Build()
	defer patchRead.UnPatch()

	bfs, err := suite.loader.LoadBloomFilterSetWithSchema(ctx, suite.schema, false, loadInfo)

	suite.NoError(err)
	suite.Len(bfs, 1)
	suite.EqualValues(2, readCalls.Load())
	suite.Equal(externalStatsPaths, gotPaths)
	suite.True(bfs[0].PkCandidateExist())
	suite.True(bfs[0].BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}))[0])
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilterSetExternalRealPKIgnoresBloomFilterDisable() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.BloomFilterEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.BloomFilterEnabled.Key)

	ctx := context.Background()
	loadInfo, externalStatsPaths, payload := suite.makeExternalRealPKBFLoadInfo(ctx)

	readCalls := atomic.NewInt32(0)
	var gotPaths []string
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, extfs packed.ExternalSpecContext) ([]byte, error) {
			readCalls.Inc()
			gotPaths = append(gotPaths, filePath)
			return payload, nil
		}).Build()
	defer patchRead.UnPatch()

	bfs, err := suite.loader.LoadBloomFilterSetWithSchema(ctx, suite.schema, false, loadInfo)

	suite.NoError(err)
	suite.Len(bfs, 1)
	suite.EqualValues(2, readCalls.Load())
	suite.Equal(externalStatsPaths, gotPaths)
	suite.True(bfs[0].PkCandidateExist())
	suite.True(bfs[0].BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{storage.NewInt64PrimaryKey(1)}))[0])
}

// TestLoadDeltaLogsV1StillUsesPathRead ensures the skip logic does not break
// the legacy V1 path: when ManifestPath is empty, the path-based delta reader
// is still exercised.
func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV1StillUsesPathRead() {
	ctx := context.Background()

	msgLength := 4
	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}

	deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	readerCalled := atomic.NewInt32(0)
	manifestCalled := atomic.NewInt32(0)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			manifestCalled.Inc()
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			readerCalled.Inc()
			return nil, io.EOF
		},
	).Build()
	defer patchReader.UnPatch()

	v1LoadInfo := &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		Deltalogs:     deltaLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		// ManifestPath left empty: V1 path.
	}

	loader := suite.loader.(*segmentLoader)
	_ = loader.LoadDeltaLogsWithoutResource(ctx, segment, v1LoadInfo)
	suite.Greater(readerCalled.Load(), int32(0),
		"NewDeltalogReader must be invoked for V1 segments")
	suite.EqualValues(0, manifestCalled.Load(),
		"GetDeltaLogPathsFromManifest must not be called when ManifestPath is empty")
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsV3ParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	parentManifest := `{"ver":1,"base_path":"files/insert_log/1/2/1000"}`
	childManifest := `{"ver":2,"base_path":"files/insert_log/1/2/1001"}`
	calledManifests := make([]string, 0, 2)

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			calledManifests = append(calledManifests, manifestPath)
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	err := suite.loader.(*segmentLoader).LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		PartitionID:        suite.partitionID,
		CollectionID:       suite.collectionID,
		ManifestPath:       parentManifest,
		ChildManifestPaths: []string{childManifest},
	})
	suite.NoError(err)
	suite.Equal([]string{parentManifest, childManifest}, calledManifests)
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsLegacyParentLoadsChildManifestDeltas() {
	ctx := context.Background()

	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	legacyReaderCalls := atomic.NewInt32(0)
	childManifestCalls := atomic.NewInt32(0)
	childManifest := `{"ver":3,"base_path":"files/insert_log/1/2/1002"}`

	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).To(
		func(manifestPath string, storageConfig *indexpb.StorageConfig, _ ...uint32) ([]string, error) {
			suite.Equal(childManifest, manifestPath)
			childManifestCalls.Inc()
			return nil, nil
		},
	).Build()
	defer patchManifest.UnPatch()

	patchReader := mockey.Mock(storage.NewDeltalogReader).To(
		func(_ context.Context, pkType schemapb.DataType, paths []string, option ...storage.RwOption) (storage.RecordReader, error) {
			legacyReaderCalls.Inc()
			return storage.NewLegacyDeltalogReader(context.Background(), &schemapb.FieldSchema{
				FieldID:      0,
				DataType:     pkType,
				IsPrimaryKey: true,
			}, nil, nil)
		},
	).Build()
	defer patchReader.UnPatch()

	err := suite.loader.(*segmentLoader).LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		Deltalogs: []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{
				LogPath:    "/tmp/legacy-delta",
				EntriesNum: 1,
			}},
		}},
		ChildManifestPaths: []string{childManifest},
	})
	suite.NoError(err)
	suite.EqualValues(1, legacyReaderCalls.Load())
	suite.EqualValues(1, childManifestCalls.Load())
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsChildManifestReadError() {
	ctx := context.Background()

	segment := &deltaLoadTestSegment{id: suite.segmentID, collectionID: suite.collectionID}
	patchManifest := mockey.Mock(packed.GetDeltaLogPathsFromManifest).Return(nil, errors.New("manifest read failed")).Build()
	defer patchManifest.UnPatch()

	err := suite.loader.(*segmentLoader).LoadDeltaLogsWithoutResource(ctx, segment, &querypb.SegmentLoadInfo{
		SegmentID:          suite.segmentID,
		PartitionID:        suite.partitionID,
		CollectionID:       suite.collectionID,
		ChildManifestPaths: []string{`{"ver":1,"base_path":"files/insert_log/1/2/1003"}`},
	})
	suite.Error(err)
	suite.Contains(err.Error(), "manifest read failed")
}

func (suite *SegmentLoaderSuite) TestLoadWithMmap() {
	key := paramtable.Get().QueryNodeCfg.MmapDirPath.Key
	paramtable.Get().Save(key, "/tmp/mmap-test")
	defer paramtable.Get().Reset(key)
	ctx := context.Background()

	collection := suite.manager.Collection.Get(suite.collectionID)
	for _, field := range collection.Schema().GetFields() {
		field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{
			Key:   common.MmapEnabledKey,
			Value: "true",
		})
	}

	msgLength := 100
	// Load sealed
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.NoError(err)
}

type SegmentLoaderDetailSuite struct {
	suite.Suite

	loader  *segmentLoader
	manager *Manager

	rootPath     string
	chunkManager storage.ChunkManager

	// Data
	collectionID int64
	partitionID  int64
	segmentID    int64
	schema       *schemapb.CollectionSchema
	segmentNum   int
}

func (suite *SegmentLoaderDetailSuite) SetupSuite() {
	paramtable.Init()
	suite.rootPath = suite.T().Name()
	suite.collectionID = rand.Int63()
	suite.partitionID = rand.Int63()
	suite.segmentID = rand.Int63()
	suite.segmentNum = 5
	suite.schema = mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)
}

func (suite *SegmentLoaderDetailSuite) SetupTest() {
	// Dependencies
	suite.manager = NewManager()

	ctx := context.Background()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	suite.loader = NewLoader(ctx, suite.manager, suite.chunkManager)
	initcore.InitRemoteChunkManager(paramtable.Get())

	// Data
	schema := mock_segcore.GenTestCollectionSchema("test", schemapb.DataType_Int64, false)

	indexMeta := mock_segcore.GenTestIndexMeta(suite.collectionID, schema)
	loadMeta := &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: suite.collectionID,
		PartitionIDs: []int64{suite.partitionID},
	}

	suite.Require().NoError(suite.manager.Collection.PutOrRef(suite.collectionID, schema, indexMeta, loadMeta))
}

func (suite *SegmentLoaderDetailSuite) TestAdmitPlanWithDeltaLogs() {
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    100,
		CollectionID: suite.collectionID,
		Level:        datapb.SegmentLevel_L0,
		Deltalogs: []*datapb.FieldBinlog{
			{
				Binlogs: []*datapb.Binlog{
					{LogSize: 10000, MemorySize: 10000},
					{LogSize: 12000, MemorySize: 12000},
				},
			},
		},
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}

	suite.Run("l0_segment_deltalog", func() {
		plan := &segcore.SegmentLoadPlan{SegmentLoadEstimate: segcore.SegmentLoadEstimate{DeltaDataExpansionFactor: 50}}

		resource, err := suite.loader.admitNativePlan(context.Background(), nil, loadInfo, plan, skipPK)
		suite.Require().NoError(err)
		defer resource.Release()
		suite.EqualValues(1100000, suite.loader.pacer.ledger.reserved().MemorySize)
	})

	suite.Run("commits_estimated_resource", func() {
		plan := &segcore.SegmentLoadPlan{SegmentLoadEstimate: segcore.SegmentLoadEstimate{DeltaDataExpansionFactor: 2}}

		patchUsedMemory := mockey.Mock(hardware.GetUsedMemoryCount).To(func() uint64 {
			return 100
		}).Build()
		defer patchUsedMemory.UnPatch()
		patchTotalMemory := mockey.Mock(hardware.GetMemoryCount).To(func() uint64 {
			return 1024 * 1024 * 1024
		}).Build()
		defer patchTotalMemory.UnPatch()

		suite.loader.duf.usage.Store(200)
		seedPacerReservation(&suite.loader.pacer, LoadResource{
			MemorySize: 10,
			DiskSize:   20,
		})

		resource, err := suite.loader.admitNativePlan(context.Background(), nil, loadInfo, plan, skipPK)
		suite.Require().NoError(err)
		defer resource.Release()
		suite.EqualValues(44010, suite.loader.pacer.ledger.reserved().MemorySize)
		suite.EqualValues(20, suite.loader.pacer.ledger.reserved().DiskSize)
	})
}

func TestLoadingResourceSkipsGPUQueryWithoutDemand(t *testing.T) {
	query := mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{}, nil).Build()
	defer query.UnPatch()
	require.NoError(t, checkSegmentGpuMemSize(nil, 1))
	require.Zero(t, query.Times())
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithGpuLimit() {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key)

	patchGpu := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patchGpu.UnPatch()

	err := checkLoadingResource(ctx, mlog.With(), &ResourceUsage{
		MemorySize:         10,
		FieldGpuMemorySize: []uint64{100},
	}, 1000, LoadResource{MemorySize: 100}, LoadResource{MemorySize: 100}, paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool(), LoadResource{MemorySize: 10})

	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithTieredGpuLimit() {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key)

	patchGpu := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patchGpu.UnPatch()

	err := checkLoadingResource(ctx, mlog.With(), &ResourceUsage{
		MemorySize:         10,
		DiskSize:           10,
		FieldGpuMemorySize: []uint64{100},
	}, 1000, LoadResource{MemorySize: 100}, LoadResource{MemorySize: 100}, paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool(), LoadResource{MemorySize: 10, DiskSize: 10})

	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithDiskLimit() {
	ctx := context.Background()

	// Save original value and restore after test
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key, "1") // 1 GiB
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key)

	// Set disk usage threshold
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.Key, "80") // 80% threshold
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.Key)

	loadingUsage := &ResourceUsage{DiskSize: 900 << 20}
	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := int64(100 * 1024)    // 100KB

	physical := LoadResource{MemorySize: memUsage, DiskSize: uint64(localDiskUsage)}
	err := checkLoadingResource(ctx, mlog.With(), loadingUsage, totalMem, physical, physical, false,
		LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize})
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithMemoryLimit() {
	ctx := context.Background()

	loadingUsage := &ResourceUsage{MemorySize: 750 << 20}
	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := int64(100 * 1024)    // 100KB

	// Set memory threshold to 80%
	key := paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key
	paramtable.Get().Save(key, "80")
	defer paramtable.Get().Reset(key)

	physical := LoadResource{MemorySize: memUsage, DiskSize: uint64(localDiskUsage)}
	err := checkLoadingResource(ctx, mlog.With(), loadingUsage, totalMem, physical, physical, false,
		LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize})
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckSegmentGpuMemSizeWithBatchedEstimates() {
	patch := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patch.UnPatch()

	err := checkSegmentGpuMemSize([]uint64{30, 30, 30}, 1.0)
	suite.NoError(err)
}

func TestGpuIndexRequiresGpuLoadOverride(t *testing.T) {
	params := paramtable.Get()
	autoIndexKey := params.AutoIndexConfig.Enable.Key
	oldAutoIndex := params.AutoIndexConfig.Enable.GetValue()
	params.Save(autoIndexKey, "false")
	t.Cleanup(func() { params.Save(autoIndexKey, oldAutoIndex) })
	for _, indexType := range []string{"GPU_CAGRA", "GPU_CUVS_CAGRA"} {
		t.Run(indexType, func(t *testing.T) {
			loadKey := params.KnowhereConfig.IndexParam.KeyPrefix + indexType + ".load.adapt_for_cpu"
			oldValue := params.GetWithDefault(loadKey, "")
			t.Cleanup(func() {
				if oldValue == "" {
					params.Remove(loadKey)
				} else {
					params.Save(loadKey, oldValue)
				}
			})
			for _, load := range []string{"true", "false"} {
				params.Save(loadKey, load)
				for _, stored := range []string{"true", "false"} {
					t.Run("stored="+stored+"/load="+load, func(t *testing.T) {
						indexParams := []*commonpb.KeyValuePair{
							{Key: common.IndexTypeKey, Value: indexType},
							{Key: "adapt_for_cpu", Value: stored},
						}
						require.Equal(t, load == "false", loadresource.IndexRequiresGPU(indexParams))
						require.Equal(t, stored, indexParams[1].Value)
					})
				}
			}
		})
	}
}

func TestGpuIndexRequiresGpu(t *testing.T) {
	tests := []struct {
		name     string
		params   []*commonpb.KeyValuePair
		expected bool
	}{
		{
			name: "GPU_CAGRA adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
				{Key: "adapt_for_cpu", Value: "true"},
			},
			expected: false,
		},
		{
			name: "GPU_CUVS_CAGRA adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CUVS_CAGRA"},
				{Key: "adapt_for_cpu", Value: "1"},
			},
			expected: false,
		},
		{
			name: "GPU_CAGRA without adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
			},
			expected: true,
		},
		{
			name: "GPU_CAGRA invalid adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
				{Key: "adapt_for_cpu", Value: "invalid"},
			},
			expected: true,
		},
		{
			name: "other GPU index ignores adapt for CPU",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "GPU_IVF_FLAT"},
				{Key: "adapt_for_cpu", Value: "true"},
			},
			expected: true,
		},
		{
			name: "CPU index",
			params: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "HNSW"},
			},
			expected: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, loadresource.IndexRequiresGPU(test.params))
		})
	}

	t.Run("GPU_CAGRA adapt for CPU from load config", func(t *testing.T) {
		params := paramtable.Get()
		oldEnable := params.KnowhereConfig.Enable.GetValue()
		adaptKey := params.KnowhereConfig.IndexParam.KeyPrefix + "GPU_CAGRA.load.adapt_for_cpu"
		oldAdaptValue := params.GetWithDefault(adaptKey, "")
		defer params.Save(params.KnowhereConfig.Enable.Key, oldEnable)
		defer func() {
			if oldAdaptValue == "" {
				params.Remove(adaptKey)
				return
			}
			params.Save(adaptKey, oldAdaptValue)
		}()

		params.Save(params.KnowhereConfig.Enable.Key, "true")
		params.Save(adaptKey, "true")

		assert.False(t, loadresource.IndexRequiresGPU([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
		}))
	})
}

func (suite *SegmentLoaderDetailSuite) TestAncillaryPartialLoadUsesFullMetadata() {
	schema := suite.manager.Collection.Get(suite.collectionID).Schema()
	suite.Require().Greater(len(schema.GetFields()), 1)

	partialCollectionID := rand.Int63()
	loadFields := make([]int64, 0, len(schema.GetFields())-1)
	for _, field := range schema.GetFields()[:len(schema.GetFields())-1] {
		loadFields = append(loadFields, field.GetFieldID())
	}
	loadMeta := &querypb.LoadMetaInfo{
		LoadType:     querypb.LoadType_LoadCollection,
		CollectionID: partialCollectionID,
		PartitionIDs: []int64{suite.partitionID},
		LoadFields:   loadFields,
	}
	suite.Require().NoError(suite.manager.Collection.PutOrRef(
		partialCollectionID,
		schema,
		mock_segcore.GenTestIndexMeta(partialCollectionID, schema),
		loadMeta,
	))

	descriptorFieldID := schema.GetFields()[len(schema.GetFields())-1].GetFieldID()
	newLoadInfo := func(collectionID int64) *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			SegmentID:      rand.Int63(),
			CollectionID:   collectionID,
			NumOfRows:      10,
			StorageVersion: storage.StorageV3,
			ManifestPath:   "files/manifest",
			Statslogs: []*datapb.FieldBinlog{{
				FieldID: descriptorFieldID,
				Binlogs: []*datapb.Binlog{{MemorySize: 40}},
			}},
			Stats: &datapb.Statistics{
				InsertBinlogSize: 100,
				LoadResource: &datapb.LoadResourceStatistics{
					ColumnGroups: []*datapb.ColumnGroupStatistics{{
						GroupId:    descriptorFieldID,
						FieldIds:   []int64{descriptorFieldID},
						MemorySize: 100,
					}},
				},
			},
		}
	}

	fullUsage := loadresource.EstimateAncillaryLoadingResource(schema, newLoadInfo(suite.collectionID), new(uint64), 2)
	partialUsage := loadresource.EstimateAncillaryLoadingResource(suite.manager.Collection.Get(partialCollectionID).Schema(), newLoadInfo(partialCollectionID), new(uint64), 2)
	suite.EqualValues(40, fullUsage.MemoryBytes)
	suite.Equal(fullUsage, partialUsage)
}

func TestSegmentLoader(t *testing.T) {
	suite.Run(t, &SegmentLoaderSuite{})
	suite.Run(t, &SegmentLoaderDetailSuite{})
}

func TestLoadingResourceJSONFlatReservation(t *testing.T) {
	for _, gpuLimit := range []bool{false, true} {
		t.Run(strconv.FormatBool(gpuLimit), func(t *testing.T) {
			paramtable.Init()
			params := paramtable.Get()
			key, previous := params.QueryNodeCfg.TieredEvictionEnabled.Key, params.QueryNodeCfg.TieredEvictionEnabled.GetValue()
			require.NoError(t, params.Save(key, "true"))
			t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
			loader := &segmentLoader{
				duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)},
			}
			schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_JSON}}}
			input := &querypb.SegmentLoadInfo{SegmentID: 1, IndexInfos: []*querypb.FieldIndexInfo{
				{IndexID: 10, FieldID: 101, IndexSize: 1 << 40, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
				{IndexID: 11, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "DOUBLE"}}},
			}}
			resource := LoadResource{MemorySize: 10, DiskSize: 2}
			reserved, released := 0, 0
			for _, patch := range []*mockey.Mocker{
				mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build(),
				mockey.Mock(hardware.GetMemoryCount).Return(uint64(1000)).Build(),
				mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil).Build(),
				mockey.Mock(tryReserveLoadingResource).To(func(got LoadResource) bool {
					reserved++
					require.Equal(t, resource, got)
					return true
				}).Build(),
				mockey.Mock(releaseLoadingResource).To(func(got LoadResource) {
					released++
					require.Equal(t, resource, got)
					require.True(t, loader.pacer.mu.TryLock(), "native release must run outside the accounting lock")
					loader.pacer.mu.Unlock()
				}).Build(),
			} {
				t.Cleanup(func() { patch.UnPatch() })
			}
			prepared, err := PrepareSegmentLoadInfo(input, schema)
			require.NoError(t, err)
			require.Len(t, prepared.GetIndexInfos(), 1)
			require.EqualValues(t, 11, prepared.GetIndexInfos()[0].GetIndexID())
			usage := &ResourceUsage{MemorySize: resource.MemorySize, DiskSize: resource.DiskSize}
			if gpuLimit {
				usage.FieldGpuMemorySize = []uint64{1000}
			}
			result, err := loader.pacer.Admit(context.Background(), loader.duf, prepared.GetSegmentID(), usage)
			require.Len(t, input.GetIndexInfos(), 2, "shared metadata must retain the historical flat record")
			require.Equal(t, 1, reserved)
			if gpuLimit {
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
				require.Zero(t, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, resource, result.record.resource)
				require.Zero(t, released)
				result.Release()
			}
			require.Equal(t, 1, released)
			require.Zero(t, loader.pacer.ledger.reserved())
		})
	}
}

// No manager, background disk fetcher, or object store is needed for admission.
func newResourceTestLoader(t *testing.T, tiered bool) *segmentLoader {
	t.Helper()
	paramtable.InitWithBaseTable(paramtable.NewBaseTable(
		paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files([]string{})))
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryNodeCfg.TieredEvictionEnabled.Key:               strconv.FormatBool(tiered),
		params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key: "90",
		params.QueryNodeCfg.DiskCapacityLimit.Key:                   "1",
	} {
		original, err := paramtable.GetBaseTable().Load(key)
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() {
			if err != nil {
				require.NoError(t, params.Reset(key))
			} else {
				require.NoError(t, params.Save(key, original))
			}
		})
	}
	for _, patch := range []*mockey.Mocker{
		mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build(),
		mockey.Mock(hardware.GetMemoryCount).Return(uint64(1000)).Build(),
		mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil).Build(),
	} {
		t.Cleanup(func() { patch.UnPatch() })
	}
	return &segmentLoader{
		duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)},
	}
}

func TestLoadingResourceReturnUnlocksAccounting(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	previous := LoadResource{MemorySize: 20}
	reservation := &loadAdmission{pacer: &loader.pacer, record: loadResourceRecord{resource: previous, demand: loadDemand{fixed: previous}, cacheReserved: true}}
	seedPacerReservation(&loader.pacer, previous)
	entered := make(chan LoadResource, 1)
	resume := make(chan struct{})
	releasePatch := mockey.Mock(releaseLoadingResource).To(func(resource LoadResource) {
		entered <- resource
		<-resume
	}).Build()
	defer releasePatch.UnPatch()
	var workers sync.WaitGroup
	defer workers.Wait()
	defer close(resume)
	workers.Add(1)
	go func() {
		defer workers.Done()
		reservation.Release()
	}()
	require.Equal(t, previous, <-entered)
	workers.Add(1)
	done := make(chan LoadResource, 1)
	go func() {
		defer workers.Done()
		loader.pacer.mu.Lock()
		committed := loader.pacer.ledger.reserved()
		loader.pacer.mu.Unlock()
		done <- committed
	}()
	select {
	case committed := <-done:
		require.Zero(t, committed)
	case <-time.After(2 * time.Second):
		t.Fatal("native release held the Go accounting lock")
	}
}

func TestLoadingResourceValidationDoesNotCommit(t *testing.T) {
	for _, reason := range []string{"memory_limit", "disk_limit", "gpu_limit"} {
		t.Run(reason, func(t *testing.T) {
			usage := &ResourceUsage{MemorySize: 10, DiskSize: 2}
			loader := newResourceTestLoader(t, false)
			initial := LoadResource{MemorySize: 20, DiskSize: 4}
			switch reason {
			case "memory_limit":
				initial.MemorySize = 1000
			case "disk_limit":
				initial.DiskSize = paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
			case "gpu_limit":
				usage.FieldGpuMemorySize = []uint64{100}
			}
			seedPacerReservation(&loader.pacer, initial)
			result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
			require.Error(t, err)
			require.Nil(t, result)
			require.Equal(t, initial, loader.pacer.ledger.reserved())
			switch reason {
			case "memory_limit":
				require.ErrorIs(t, err, merr.ErrServiceMemoryLimitExceeded)
			case "disk_limit":
				require.ErrorIs(t, err, merr.ErrServiceDiskLimitExceeded)
			default:
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			}
		})
	}
}

func TestLoadingResourceTieredReservationRollback(t *testing.T) {
	for _, reason := range []string{"memory_limit", "disk_limit", "gpu_limit", "disk_usage_error"} {
		t.Run(reason, func(t *testing.T) {
			usage := &ResourceUsage{MemorySize: 10, DiskSize: 2}
			loader := newResourceTestLoader(t, true)
			initial := LoadResource{MemorySize: 20, DiskSize: 4}
			diskErr := merr.WrapErrServiceInternalMsg("disk usage unavailable")
			switch reason {
			case "memory_limit":
				initial.MemorySize = 1000
			case "disk_limit":
				initial.DiskSize = paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64()
			case "gpu_limit":
				usage.FieldGpuMemorySize = []uint64{100}
			case "disk_usage_error":
				loader.duf.err.Store(diskErr)
			}
			seedPacerReservation(&loader.pacer, initial)

			reserveCalls := 0
			reservePatch := mockey.Mock(tryReserveLoadingResource).To(func(resource LoadResource) bool {
				reserveCalls++
				require.Equal(t, LoadResource{MemorySize: 10, DiskSize: 2}, resource)
				return true
			}).Build()
			defer reservePatch.UnPatch()
			var released []LoadResource
			unlocked := false
			releasePatch := mockey.Mock(releaseLoadingResource).To(func(resource LoadResource) {
				released = append(released, resource)
				unlocked = loader.pacer.mu.TryLock()
				if unlocked {
					loader.pacer.mu.Unlock()
				}
			}).Build()
			defer releasePatch.UnPatch()

			result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
			require.Error(t, err)
			require.Nil(t, result)
			require.Equal(t, initial, loader.pacer.ledger.reserved())
			require.Equal(t, 1, reserveCalls)
			require.Equal(t, []LoadResource{{MemorySize: 10, DiskSize: 2}}, released)
			require.True(t, unlocked)
			switch reason {
			case "memory_limit":
				require.ErrorIs(t, err, merr.ErrServiceMemoryLimitExceeded)
			case "disk_limit":
				require.ErrorIs(t, err, merr.ErrServiceDiskLimitExceeded)
			case "gpu_limit":
				require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			case "disk_usage_error":
				require.ErrorIs(t, err, diskErr)
			}
		})
	}
}

func TestLoadingResourceTieredReservationFailure(t *testing.T) {
	usage := &ResourceUsage{MemorySize: 10, DiskSize: 2}
	loader := newResourceTestLoader(t, true)
	initial := LoadResource{MemorySize: 20, DiskSize: 4}
	seedPacerReservation(&loader.pacer, initial)
	reservePatch := mockey.Mock(tryReserveLoadingResource).Return(false).Build()
	defer reservePatch.UnPatch()
	releaseCalls := 0
	releasePatch := mockey.Mock(releaseLoadingResource).To(func(LoadResource) { releaseCalls++ }).Build()
	defer releasePatch.UnPatch()

	result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Nil(t, result)
	require.Equal(t, initial, loader.pacer.ledger.reserved())
	require.Zero(t, releaseCalls)
}

func TestLoadingResourceConcurrentCommit(t *testing.T) {
	usage := &ResourceUsage{MemorySize: 400}
	loader := newResourceTestLoader(t, false)
	var workers sync.WaitGroup
	start := make(chan struct{})
	results := make(chan *loadAdmission, 8)
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	close(errs)
	require.Len(t, results, 2)
	require.Len(t, errs, 6)
	require.Equal(t, uint64(800), loader.pacer.ledger.reserved().MemorySize)
	for err := range errs {
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	}
	for reservation := range results {
		reservation.Release()
		reservation.Release()
	}
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerIndependentPeakReleaseOrder(t *testing.T) {
	for _, first := range []int{0, 1} {
		t.Run(strconv.Itoa(first), func(t *testing.T) {
			usage := &ResourceUsage{MemorySize: 350, DiskSize: 30}
			loader := newResourceTestLoader(t, false)
			var reservations []*loadAdmission
			for i := 0; i < 2; i++ {
				result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
				require.NoError(t, err)
				reservations = append(reservations, result)
			}
			require.Equal(t, LoadResource{MemorySize: 700, DiskSize: 60}, loader.pacer.ledger.reserved())
			_, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
			require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
			// The caller's plan/summary can be discarded or changed after admission.
			usage.MemorySize = 0
			reservations[first].Release()
			reservations[first].Release()
			require.Equal(t, LoadResource{MemorySize: 350, DiskSize: 30}, loader.pacer.ledger.reserved())
			reservations[1-first].Release()
			require.Zero(t, loader.pacer.ledger.reserved())
		})
	}
}

func TestSegmentLoadPacerReleaseUsesCapturedTieredPolicy(t *testing.T) {
	usage := &ResourceUsage{MemorySize: 10}
	loader := newResourceTestLoader(t, true)
	reservePatch := mockey.Mock(tryReserveLoadingResource).Return(true).Build()
	defer reservePatch.UnPatch()
	released := 0
	releasePatch := mockey.Mock(releaseLoadingResource).To(func(resource LoadResource) {
		require.EqualValues(t, 10, resource.MemorySize)
		released++
	}).Build()
	defer releasePatch.UnPatch()
	result, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
	require.NoError(t, err)
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			result.Release()
		}()
	}
	workers.Wait()
	require.Equal(t, 1, released)
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerRejectsOverflow(t *testing.T) {
	usage := &ResourceUsage{MemorySize: ^uint64(0)}
	loader := newResourceTestLoader(t, false)
	_, err := loader.pacer.Admit(context.Background(), loader.duf, 1, usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerRejectsUnsignedOverflowBeforeCache(t *testing.T) {
	for _, resource := range []LoadResource{{MemorySize: math.MaxUint64}, {DiskSize: math.MaxInt64 + 1}} {
		loader := &segmentLoader{}
		reserve := mockey.Mock(tryReserveLoadingResource).To(func(LoadResource) bool { t.Fatal("must reject before CGo"); return true }).Build()
		_, err := loader.pacer.Admit(context.Background(), loader.duf, 1, &ResourceUsage{MemorySize: resource.MemorySize, DiskSize: resource.DiskSize})
		reserve.UnPatch()
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
		require.Zero(t, loader.pacer.ledger.reserved())
	}
}

func TestPlanGPUCheckSkipsEmptyIndexDiff(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_FloatVector}}}
	info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{FieldID: 100, IndexFilePaths: []string{"index"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "GPU_CAGRA"}}}}}
	estimate := mockey.Mock(loadresource.EstimateIndexLoadResource).Return(loadresource.IndexResourceUsage{MaxMemoryBytes: 80}, nil).Build()
	defer estimate.UnPatch()
	sizes, err := estimatePlanGPUResources(context.Background(), schema, info, false)
	require.NoError(t, err)
	require.Empty(t, sizes)
	require.Zero(t, estimate.Times())
	cpuOnly := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{
		FieldID: 100, IndexFilePaths: []string{"index"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
	}}}
	sizes, err = estimatePlanGPUResources(t.Context(), nil, cpuOnly, true)
	require.NoError(t, err)
	require.Empty(t, sizes)
	require.Zero(t, estimate.Times())
	sizes, err = estimatePlanGPUResources(context.Background(), schema, info, true)
	require.NoError(t, err)
	require.Equal(t, []uint64{80}, sizes)
	require.Equal(t, 1, estimate.Times())
}

func TestLoadBloomFilterSetVarCharBounds(t *testing.T) {
	alice := storage.NewVarCharPrimaryKey("alice")
	stats, err := storage.NewPrimaryKeyStatsWithConfig(100, int64(schemapb.DataType_VarChar), storage.PkStatsConfig{
		Capacity:              1,
		BloomFilterType:       bloomfilter.BasicBFName,
		MaxBloomFalsePositive: 0.01,
	})
	require.NoError(t, err)
	stats.Update(alice)
	stats.MaxPk = nil // The writer serializes this bound as JSON null.
	writer := &storage.StatsWriter{}
	require.NoError(t, writer.GenerateList([]*storage.PrimaryKeyStats{stats}))

	bfs := pkoracle.NewBloomFilterSet(1, 1, SegmentTypeSealed)
	loader := &segmentLoader{}
	require.NoError(t, loader.loadBloomFilter(t.Context(), bfs, []string{"stats/" + storage.CompoundStatsType.LogIdx()},
		func(context.Context, []string) ([][]byte, error) {
			return [][]byte{writer.GetBuffer()}, nil
		}))
	require.True(t, bfs.PkCandidateExist())
	require.NotNil(t, bfs.GetMinPk())
	assert.Equal(t, alice, *bfs.GetMinPk())
	assert.Nil(t, bfs.GetMaxPk())
	assert.Equal(t, []bool{true}, bfs.BatchPkExist(storage.NewBatchLocationsCache([]storage.PrimaryKey{alice})))
}

func TestLoadSegmentValidatesTarget(t *testing.T) {
	loader := &segmentLoader{}
	info := &querypb.SegmentLoadInfo{CollectionID: 10, SegmentID: 20}
	_, err := loader.LoadSegment(t.Context(), nil, info, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	segment := &LocalSegment{baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)}}
	_, err = loader.LoadSegment(t.Context(), segment, info, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
}

func TestLoadBloomFilterSetWithEmptyInputs(t *testing.T) {
	paramtable.Init()
	loader := &segmentLoader{}
	candidates, err := loader.LoadBloomFilterSetWithSchema(t.Context(), nil, false)
	require.NoError(t, err)
	require.Empty(t, candidates)
	candidates, err = loader.LoadBloomFilterSetWithSchema(t.Context(), milvusTableCollectionSchema(true), false, &querypb.SegmentLoadInfo{SegmentID: 4})
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.False(t, candidates[0].PkCandidateExist())

	candidates, err = loader.LoadBloomFilterSetWithSchema(t.Context(), milvusTableCollectionSchema(false), false, &querypb.SegmentLoadInfo{SegmentID: 4})
	require.ErrorContains(t, err, "missing bloom filter stats")
	require.Empty(t, candidates)
}

func (suite *SegmentLoaderSuite) TestLoadFail() {
	ctx := context.Background()

	msgLength := 4

	// Load sealed
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	// make file & binlog mismatch
	for _, binlog := range binlogs {
		for _, log := range binlog.GetBinlogs() {
			log.LogPath = log.LogPath + "-suffix"
		}
	}

	_, err = suite.loadSealed(ctx, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Error(err)
}

func seedPacerReservation(p *segmentLoadPacer, resource LoadResource) {
	p.ledger = loadLedger{active: 1, total: loadDemand{fixed: resource}}
}
