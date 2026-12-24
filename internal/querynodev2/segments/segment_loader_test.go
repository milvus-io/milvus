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
	"math/rand"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v2/common"
	"github.com/milvus-io/milvus/pkg/v2/objectstorage"
	"github.com/milvus-io/milvus/pkg/v2/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v2/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v2/util/hardware"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/metric"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

func TestDeltaReplayAdmission(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	oldTiered := cfg.TieredEvictionEnabled.SwapTempValue("false")
	defer cfg.TieredEvictionEnabled.SwapTempValue(oldTiered)
	oldMmap := cfg.MmapScalarField.SwapTempValue("true")
	defer cfg.MmapScalarField.SwapTempValue(oldMmap)
	oldCapacity := cfg.DiskCapacityLimit.SwapTempValue("1073741824") // 1 GiB
	defer cfg.DiskCapacityLimit.SwapTempValue(oldCapacity)

	const mib = 1 << 20
	defer mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100 * mib)).Build().UnPatch()
	defer mockey.Mock(hardware.GetMemoryCount).Return(uint64(1024 * mib)).Build().UnPatch()

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	collections := NewMockCollectionManager(t)
	collections.EXPECT().Get(int64(1)).Return(NewCollectionWithoutSegcoreForTest(1, schema))
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	loader := &segmentLoader{
		manager:                     &Manager{Collection: collections},
		cm:                          cm,
		duf:                         NewDiskUsageFetcher(ctx),
		committedResourceNotifier:   syncutil.NewVersionedNotifier(),
		pendingDiskReservationBytes: mib,
	}
	// The previous full load has consumed the last of the disk admission budget.
	limit := uint64(float64(cfg.DiskCapacityLimit.GetAsUint64()) * cfg.MaxDiskUsagePercentage.GetAsFloat())
	loader.duf.usage.Store(int64(limit - loader.pendingDiskReservationBytes))

	deltas, err := mock_segcore.SaveDeltaLog(1, 2, 3, cm)
	require.NoError(t, err)
	deltas[0].Binlogs[0].MemorySize = mib
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    3,
		Deltalogs:    deltas,
		BinlogPaths:  []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: mib}}}},
	}
	seg := NewMockSegment(t)
	seg.EXPECT().ID().Return(info.SegmentID)
	seg.EXPECT().Collection().Return(info.CollectionID)
	seg.EXPECT().LoadInfo().Return(info).Maybe()
	seg.EXPECT().LastDeltaTimestamp().Return(uint64(0))
	seg.EXPECT().LoadDeltaData(mock.Anything, mock.MatchedBy(func(data *storage.DeltaData) bool {
		return data.DeleteRowCount() == 2
	})).Return(nil).Once()
	require.NoError(t, loader.LoadDeltaLogs(ctx, seg, info.GetDeltalogs()))
	require.EqualValues(t, mib, loader.pendingDiskReservationBytes)

	deltas[0].Binlogs[0].MemorySize = 1024 * mib
	require.ErrorIs(t, loader.LoadDeltaLogs(ctx, seg, info.GetDeltalogs()), merr.ErrSegmentRequestResourceFailed)
}

func TestIndexLoadExcludesTextAndJSONStats(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	oldTiered := cfg.TieredEvictionEnabled.SwapTempValue("false")
	defer cfg.TieredEvictionEnabled.SwapTempValue(oldTiered)
	oldScalarMmap := cfg.MmapScalarField.SwapTempValue("true")
	defer cfg.MmapScalarField.SwapTempValue(oldScalarMmap)
	oldJSONMmap := cfg.MmapJSONStats.SwapTempValue("true")
	defer cfg.MmapJSONStats.SwapTempValue(oldJSONMmap)
	oldCapacity := cfg.DiskCapacityLimit.SwapTempValue("1073741824") // 1 GiB
	defer cfg.DiskCapacityLimit.SwapTempValue(oldCapacity)

	const mib = 1 << 20
	const indexBytes = 4 * mib
	defer mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100 * mib)).Build().UnPatch()
	defer mockey.Mock(hardware.GetMemoryCount).Return(uint64(1024 * mib)).Build().UnPatch()
	defer mockey.Mock(loadresource.EstimateIndexLoadResourceWithRunner).
		Return(loadresource.IndexResourceUsage{MaxDiskBytes: indexBytes}, nil).Build().UnPatch()
	loadErr := errors.New("index load failed")
	defer mockey.Mock((*LocalSegment).LoadIndex).Return(mockey.Sequence(loadErr).Then(nil)).Build().UnPatch()

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
		{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON},
	}}
	collections := NewMockCollectionManager(t)
	collections.EXPECT().Get(int64(1)).Return(NewCollectionWithoutSegcoreForTest(1, schema))
	loader := &segmentLoader{
		manager:                   &Manager{Collection: collections, Segment: NewSegmentManager()},
		loadingSegments:           typeutil.NewConcurrentMap[int64, *loadResult](),
		duf:                       NewDiskUsageFetcher(ctx),
		committedResourceNotifier: syncutil.NewVersionedNotifier(),
	}
	// The disk budget has room for exactly one index.
	limit := uint64(float64(cfg.DiskCapacityLimit.GetAsUint64()) * cfg.MaxDiskUsagePercentage.GetAsFloat())
	loader.duf.usage.Store(int64(limit - indexBytes))
	defer mockey.Mock(segcore.GetLocalUsedSize).Return(int64(limit-indexBytes), nil).Build().UnPatch()
	info := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    3,
		IndexInfos: []*querypb.FieldIndexInfo{{
			FieldID: 100, IndexFilePaths: []string{"index"},
			IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED}},
		}},
		TextStatsLogs:    map[int64]*datapb.TextIndexStats{101: {MemorySize: mib}},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{102: {MemorySize: mib}},
	}
	seg := &LocalSegment{baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)}}
	require.ErrorIs(t, loader.LoadIndex(ctx, seg, info, 0), loadErr)
	require.Zero(t, loader.committedResource)
	require.Zero(t, loader.pendingDiskReservationBytes)
	require.NoError(t, loader.LoadIndex(ctx, seg, info, 0))
	require.EqualValues(t, indexBytes, loader.pendingDiskReservationBytes)
}

func newDiskReservationTestLoader(t *testing.T) *segmentLoader {
	t.Helper()
	paramtable.Init()
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryNodeCfg.TieredEvictionEnabled.Key: "false",
		params.QueryNodeCfg.MmapScalarField.Key:       "true",
		params.QueryNodeCfg.DiskCapacityLimit.Key:     "1",
	} {
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { params.Reset(key) })
	}
	usedMemory := mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100)).Build()
	totalMemory := mockey.Mock(hardware.GetMemoryCount).Return(uint64(1000)).Build()
	t.Cleanup(func() {
		totalMemory.UnPatch()
		usedMemory.UnPatch()
	})
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	collections := NewMockCollectionManager(t)
	collections.EXPECT().Get(int64(1)).Return(NewCollectionWithoutSegcoreForTest(1, schema))
	return &segmentLoader{
		manager:                   &Manager{Collection: collections, Segment: NewSegmentManager()},
		loadingSegments:           typeutil.NewConcurrentMap[int64, *loadResult](),
		duf:                       NewDiskUsageFetcher(t.Context()),
		committedResourceNotifier: syncutil.NewVersionedNotifier(),
	}
}

func diskReservationTestInfo(segmentID int64, size uint64) *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		CollectionID: 1, SegmentID: segmentID,
		BinlogPaths: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{MemorySize: int64(size)}}}},
	}
}

func TestDiskReservationUntilSample(t *testing.T) {
	ctx := t.Context()
	const chunk = 128 << 20
	loader := newDiskReservationTestLoader(t)
	request := func(segmentID int64, size uint64) (requestResourceResult, error) {
		return loader.requestResource(ctx, diskReservationTestInfo(segmentID, size))
	}

	cfg := &paramtable.Get().QueryNodeCfg
	limit := int64(float64(cfg.DiskCapacityLimit.GetAsUint64()) * cfg.MaxDiskUsagePercentage.GetAsFloat())
	sampled := limit - 3*chunk
	loader.duf.usage.Store(sampled)

	first, err := request(1, chunk)
	require.NoError(t, err)
	second, err := request(2, chunk)
	require.NoError(t, err)
	_, err = request(3, 2*chunk)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)

	loader.freeRequestResource(first, nil)
	_, err = request(3, 2*chunk)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed, "releasing a reservation must not create free space")
	raw, err := loader.GetLocalDiskUsage()
	require.NoError(t, err)
	require.Equal(t, sampled, raw)

	scanErr := errors.New("disk scan failed")
	loader.refreshDiskUsage(func(string) (int64, error) { return 0, scanErr })
	_, err = request(3, 2*chunk)
	require.ErrorIs(t, err, scanErr)
	require.EqualValues(t, chunk, loader.pendingDiskReservationBytes)

	// The scan covers the first load but has already visited the second load's directory.
	loader.refreshDiskUsage(func(string) (int64, error) {
		loader.freeRequestResource(second, nil)
		return sampled + chunk, nil
	})
	_, err = request(3, 2*chunk)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)

	// A subsequent scan can now replace the second reservation with measured usage.
	loader.refreshDiskUsage(func(string) (int64, error) { return sampled + chunk, nil })
	retry, err := request(3, 2*chunk)
	require.NoError(t, err)
	require.EqualValues(t, 2*chunk, retry.Resource.DiskSize)
}

func TestFailedLoadRefreshesDiskUsage(t *testing.T) {
	ctx := t.Context()
	const chunk = 128 << 20
	loader := newDiskReservationTestLoader(t)
	cfg := &paramtable.Get().QueryNodeCfg
	oldLazy := cfg.LazyLoadEnabled.SwapTempValue("false")
	defer cfg.LazyLoadEnabled.SwapTempValue(oldLazy)
	limit := int64(float64(cfg.DiskCapacityLimit.GetAsUint64()) * cfg.MaxDiskUsagePercentage.GetAsFloat())
	sampled := limit - 2*chunk
	loader.duf.usage.Store(sampled - chunk)

	info := diskReservationTestInfo(1, chunk)
	loadErr := errors.New("physical load failed")
	defer mockey.Mock(NewSegment).Return(nil, loadErr).Build().UnPatch()
	var scanErr error
	scans := 0
	defer mockey.Mock(segcore.GetLocalUsedSize).To(func(string) (int64, error) {
		scans++
		require.EqualValues(t, chunk, loader.committedResource.DiskSize)
		return sampled, scanErr
	}).Build().UnPatch()

	for range 2 {
		_, err := loader.Load(ctx, 1, SegmentTypeSealed, 1, info)
		require.ErrorIs(t, err, loadErr)
		require.Zero(t, loader.committedResource)
		require.Zero(t, loader.pendingDiskReservationBytes)
	}
	raw, err := loader.GetLocalDiskUsage()
	require.NoError(t, err)
	require.Equal(t, sampled, raw)
	other := diskReservationTestInfo(2, chunk)
	result, err := loader.requestResource(ctx, other)
	require.NoError(t, err)
	loader.freeRequestResource(result, nil)
	require.Equal(t, 2, scans)

	// A failed lazy load also refreshes disk usage. Its scan error blocks
	// admission without adding to the successful load's pending reservation.
	scanErr = errors.New("disk scan failed")
	defer mockey.Mock((*segmentLoader).LoadSegment).Return(loadErr).Build().UnPatch()
	segment := &LocalSegment{baseSegment: baseSegment{loadInfo: atomic.NewPointer(info)}}
	require.ErrorIs(t, loader.LoadLazySegment(ctx, segment, info), loadErr)
	require.Zero(t, loader.committedResource)
	require.EqualValues(t, chunk, loader.pendingDiskReservationBytes)
	_, err = loader.Load(ctx, 1, SegmentTypeSealed, 1, info)
	require.ErrorIs(t, err, scanErr)
	require.Equal(t, 3, scans)

	loader.refreshDiskUsage(func(string) (int64, error) { return limit - chunk/2, nil })
	require.Zero(t, loader.pendingDiskReservationBytes)
	_, err = loader.requestResource(ctx, other)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
}

func TestConcurrentFailedLoadsShareDiskScan(t *testing.T) {
	paramtable.Init()
	tiered := &paramtable.Get().QueryNodeCfg.TieredEvictionEnabled
	previous := tiered.SwapTempValue("false")
	defer tiered.SwapTempValue(previous)

	const failures = 8
	loader := &segmentLoader{
		duf:                       NewDiskUsageFetcher(t.Context()),
		committedResource:         LoadResource{DiskSize: failures},
		committedResourceNotifier: syncutil.NewVersionedNotifier(),
	}
	scanErr := errors.New("disk scan failed")
	scans := 0
	defer mockey.Mock(segcore.GetLocalUsedSize).To(func(string) (int64, error) {
		scans++
		return 0, scanErr
	}).Build().UnPatch()

	// The periodic walk is already in progress when the loads fail.
	started, resume := make(chan struct{}), make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		loader.refreshDiskUsage(func(string) (int64, error) {
			close(started)
			<-resume
			return 10, nil
		})
	}()
	<-started
	reservation := requestResourceResult{Resource: LoadResource{DiskSize: 1}}
	loadErr := errors.New("load failed")
	for range failures {
		workers.Add(1)
		go func() {
			defer workers.Done()
			loader.freeRequestResource(reservation, loadErr)
		}()
	}
	// All releases must wait for a walk that starts after their failures.
	assert.Eventually(t, func() bool { return loader.duf.scanRequests.Load() == failures+1 }, 10*time.Second, time.Millisecond)
	loader.mut.Lock()
	committed := loader.committedResource.DiskSize
	loader.mut.Unlock()
	close(resume)
	workers.Wait()

	require.EqualValues(t, failures, committed)
	require.Equal(t, 1, scans)
	require.Zero(t, loader.committedResource)
	require.Zero(t, loader.pendingDiskReservationBytes)
	usage, err := loader.GetLocalDiskUsage()
	require.ErrorIs(t, err, scanErr)
	require.EqualValues(t, 10, usage)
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
	loader.committedResource.DiskSize = 20
	usage, err = loader.GetLocalDiskUsage()
	assert.NoError(t, err)
	assert.Equal(t, int64(100), usage)

	duf.err.Store(merr.WrapErrServiceInternalMsg("disk usage unavailable"))
	_, err = loader.GetLocalDiskUsage()
	assert.Error(t, err)
}

func TestCheckSegmentSizePreservesStructArrayAccounting(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	for key, value := range map[string]string{
		params.QueryCoordCfg.AutoscalePrecheckEnabled.Key:           "false",
		params.QueryNodeCfg.TieredEvictionEnabled.Key:               "false",
		params.QueryNodeCfg.MmapScalarIndex.Key:                     "false",
		params.QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key: "95",
	} {
		require.NoError(t, params.Save(key, value))
		t.Cleanup(func() { params.Reset(key) })
	}

	schema := &schemapb.CollectionSchema{
		Name: "index_update_with_struct",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200,
			Name:    "items",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 201, Name: "items[value]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			},
		}},
	}
	loadInfo := &querypb.SegmentLoadInfo{
		CollectionID: 1,
		SegmentID:    2,
		NumOfRows:    1_000_000,
		IndexInfos: []*querypb.FieldIndexInfo{{
			FieldID:        101,
			IndexSize:      1 << 20,
			NumRows:        1_000_000,
			IndexFilePaths: []string{"metadata-only-index"},
			IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED}},
		}},
	}
	indexUsage, err := loadresource.EstimateIndexLoadResource(context.Background(), schema.Fields[1], loadInfo, loadInfo.IndexInfos[0])
	require.NoError(t, err)

	collectionManager := NewMockCollectionManager(t)
	collectionManager.EXPECT().Get(loadInfo.GetCollectionID()).
		Return(NewCollectionWithoutSegcoreForTest(loadInfo.GetCollectionID(), schema)).Twice()
	loader := &segmentLoader{manager: &Manager{Collection: collectionManager}}

	// Preserve the 2.6 reservation: schema-only struct offsets do not consume
	// the remaining capacity, while struct field data still does.
	const totalMemory, usedMemory = uint64(64 << 20), uint64(56 << 20)
	memory, disk, err := loader.checkSegmentSize(context.Background(), []*querypb.SegmentLoadInfo{loadInfo}, totalMemory, usedMemory, 0)
	require.NoError(t, err)
	require.Equal(t, indexUsage.MaxMemoryBytes, memory)
	require.Equal(t, indexUsage.MaxDiskBytes, disk)

	loadInfo.BinlogPaths = []*datapb.FieldBinlog{{
		FieldID: 201,
		Binlogs: []*datapb.Binlog{{MemorySize: 32 << 20}},
	}}
	_, _, err = loader.checkSegmentSize(context.Background(), []*querypb.SegmentLoadInfo{loadInfo}, totalMemory, usedMemory, 0)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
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

func (suite *SegmentLoaderSuite) SetupSuite() {
	paramtable.Init()
	suite.rootPath = suite.T().Name()
	suite.collectionID = rand.Int63()
	suite.partitionID = rand.Int63()
	suite.segmentID = rand.Int63()
	suite.segmentNum = 5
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
	initcore.InitLocalArrowFileSystem(suite.rootPath)
	initcore.InitRemoteArrowFileSystem(paramtable.Get())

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

func (suite *SegmentLoaderSuite) TestLoad() {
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

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.NoError(err)

	// Load growing
	binlogs, statsLogs, err = mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID+1,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.NoError(err)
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

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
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

func (suite *SegmentLoaderSuite) TestLoadMultipleSegments() {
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

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfos...)
	suite.NoError(err)

	// Will load bloom filter with sealed segments
	for _, segment := range segments {
		for pk := 0; pk < 100; pk++ {
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := segment.BloomFilterExist()
			suite.Require().True(exist)
			exist = segment.MayPkExist(lc)
			suite.Require().True(exist)
		}
	}

	// Load growing
	loadInfos = loadInfos[:0]
	for i := 0; i < suite.segmentNum; i++ {
		segmentID := suite.segmentID + int64(suite.segmentNum) + int64(i)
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

	segments, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, loadInfos...)
	suite.NoError(err)
	// Should load bloom filter with growing segments
	for _, segment := range segments {
		for pk := 0; pk < 100; pk++ {
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := segment.BloomFilterExist()
			suite.True(exist)
			exist = segment.MayPkExist(lc)
			suite.True(exist)
		}
	}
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

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, loadInfos...)
	suite.NoError(err)

	vecFields := funcutil.GetVecFieldIDs(suite.schema)
	for _, segment := range segments {
		suite.True(segment.ExistIndex(vecFields[0]))
	}
}

func (suite *SegmentLoaderSuite) TestLoadBloomFilter() {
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

	bfs, err := suite.loader.LoadBloomFilterSet(ctx, suite.collectionID, loadInfos...)
	suite.NoError(err)

	for _, bf := range bfs {
		for pk := 0; pk < 100; pk++ {
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := bf.MayPkExist(lc)
			suite.Require().True(exist)
		}
	}
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogs() {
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

		// Delete PKs 1, 2
		deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
			suite.partitionID,
			segmentID,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			Deltalogs:     deltaLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, loadInfos...)
	suite.NoError(err)

	for _, segment := range segments {
		suite.Equal(int64(100-2), segment.RowNum())
		for pk := 0; pk < 100; pk++ {
			if pk == 1 || pk == 2 {
				continue
			}
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := segment.MayPkExist(lc)
			suite.Require().True(exist)
		}
	}
}

func (suite *SegmentLoaderSuite) TestLoadDupDeltaLogs() {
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

		// Delete PKs 1, 2
		deltaLogs, err := mock_segcore.SaveDeltaLog(suite.collectionID,
			suite.partitionID,
			segmentID,
			suite.chunkManager,
		)
		suite.NoError(err)

		loadInfos = append(loadInfos, &querypb.SegmentLoadInfo{
			SegmentID:     segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			BinlogPaths:   binlogs,
			Statslogs:     statsLogs,
			Deltalogs:     deltaLogs,
			NumOfRows:     int64(msgLength),
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})
	}

	segments, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, loadInfos...)
	suite.NoError(err)

	for i, segment := range segments {
		suite.Equal(int64(100-2), segment.RowNum())
		for pk := 0; pk < 100; pk++ {
			if pk == 1 || pk == 2 {
				continue
			}
			lc := storage.NewLocationsCache(storage.NewInt64PrimaryKey(int64(pk)))
			exist := segment.MayPkExist(lc)
			suite.Require().True(exist)
		}

		seg := segment.(*LocalSegment)
		// nothing would happen as the delta logs have been all applied,
		// so the released segment won't cause error
		seg.Release(ctx)
		loadInfos[i].Deltalogs[0].Binlogs[0].TimestampTo--
		err := suite.loader.LoadDeltaLogs(ctx, seg, loadInfos[i].GetDeltalogs())
		suite.NoError(err)
	}
}

func (suite *SegmentLoaderSuite) writeSingleDeleteBinlog(ctx context.Context, segID int64, suffix string, pk int64, ts uint64, timestampTo uint64) *datapb.Binlog {
	writer := storage.NewDeleteBinlogWriter(schemapb.DataType_String, suite.collectionID, suite.partitionID, segID)
	defer writer.Close()
	eventWriter, err := writer.NextDeleteEventWriter()
	suite.Require().NoError(err)
	suite.Require().NoError(eventWriter.AddOneStringToPayload(fmt.Sprintf("%d,%d", pk, ts), true))
	eventWriter.SetEventTimestamp(ts, ts)
	writer.SetEventTimeStamp(ts, ts)
	writer.AddExtra("original_size", "16")
	suite.Require().NoError(writer.Finish())
	buf, err := writer.GetBuffer()
	suite.Require().NoError(err)

	keyPath := path.Join(suite.chunkManager.RootPath(), "delta-log", fmt.Sprintf("%d-%s", segID, suffix))
	suite.Require().NoError(suite.chunkManager.Write(ctx, keyPath, buf))
	return &datapb.Binlog{
		LogPath:       keyPath,
		EntriesNum:    1,
		TimestampFrom: timestampTo,
		TimestampTo:   timestampTo,
		MemorySize:    16,
	}
}

func (suite *SegmentLoaderSuite) TestLoadDeltaLogsHighDiskAndBoundaryTimestamps() {
	ctx := context.Background()

	segID := suite.segmentID
	msgLength := 10
	binlogs, statsLogs, err := mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		segID,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.Require().NoError(err)

	segs, err := suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     segID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	suite.Require().NoError(err)
	suite.Require().Len(segs, 1)
	seg := segs[0]

	// Seed LastDeltaTimestamp = 100 by deleting PK 0 at ts 100.
	seedBinlog := suite.writeSingleDeleteBinlog(ctx, segID, "seed", 0, 100, 100)
	suite.Require().NoError(suite.loader.LoadDeltaLogs(ctx, seg, []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{seedBinlog}}}))
	suite.Require().Equal(uint64(100), seg.LastDeltaTimestamp())
	suite.Require().Equal(int64(9), seg.RowNum())

	applied := suite.writeSingleDeleteBinlog(ctx, segID, "applied", 1, 99, 99)
	equalTs := suite.writeSingleDeleteBinlog(ctx, segID, "equal", 2, 100, 100)
	zeroTs := suite.writeSingleDeleteBinlog(ctx, segID, "zero", 3, 101, 0)

	// Simulate >90% disk usage with real requestResource (no mock on requestResource or loadDeltalogs).
	params := paramtable.Get()
	suite.Require().NoError(params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "false"))
	defer params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key)
	suite.Require().NoError(params.Save(params.QueryNodeCfg.DiskCapacityLimit.Key, "1")) // 1 GiB
	defer params.Reset(params.QueryNodeCfg.DiskCapacityLimit.Key)
	suite.Require().NoError(params.Save(params.QueryNodeCfg.MaxDiskUsagePercentage.Key, "90"))
	defer params.Reset(params.QueryNodeCfg.MaxDiskUsagePercentage.Key)

	diskCap := params.QueryNodeCfg.DiskCapacityLimit.GetAsInt64()
	diskUsage := atomic.NewInt64(int64(float64(diskCap) * 0.95)) // 95% > 90%
	patchDiskUsage := mockey.Mock((*diskUsageFetcher).GetDiskUsage).To(
		func(*diskUsageFetcher) (int64, error) {
			return diskUsage.Load(), nil
		},
	).Build()
	defer patchDiskUsage.UnPatch()

	patchMemTotal := mockey.Mock(hardware.GetMemoryCount).Return(uint64(1 << 30)).Build()
	defer patchMemTotal.UnPatch()
	patchMemUsed := mockey.Mock(hardware.GetUsedMemoryCount).Return(uint64(100 << 20)).Build()
	defer patchMemUsed.UnPatch()

	// Empty deltalogs and already-applied deltalogs bypass requestResource and succeed above 90% disk.
	suite.NoError(suite.loader.LoadDeltaLogs(ctx, seg, nil))
	suite.NoError(suite.loader.LoadDeltaLogs(ctx, seg, []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{}}}))

	appliedInput := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{applied}}}
	suite.NoError(suite.loader.LoadDeltaLogs(ctx, seg, appliedInput))
	suite.Len(appliedInput[0].Binlogs, 1, "input deltalogs slice must not be mutated")
	suite.Equal(int64(9), seg.RowNum())

	// Real pending deltalogs above 90% disk must still be rejected before applying deletes.
	mixedInput := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{applied, equalTs, zeroTs}}}
	err = suite.loader.LoadDeltaLogs(ctx, seg, mixedInput)
	suite.ErrorIs(err, merr.ErrSegmentRequestResourceFailed)
	suite.Len(mixedInput[0].Binlogs, 3, "input deltalogs slice must not be mutated")
	suite.Equal(int64(9), seg.RowNum())

	// Restore disk headroom and verify real end-to-end replay:
	// applied (ts=99, PK 1) is skipped; equalTs (ts=100, PK 2) and zeroTs (ts=0, PK 3) are both applied.
	diskUsage.Store(0)
	suite.Require().NoError(suite.loader.LoadDeltaLogs(ctx, seg, mixedInput))
	suite.Len(mixedInput[0].Binlogs, 3, "input deltalogs slice must not be mutated")
	suite.Equal(applied, mixedInput[0].Binlogs[0])
	suite.Equal(int64(7), seg.RowNum())
	suite.Equal(uint64(101), seg.LastDeltaTimestamp())
}

func (suite *SegmentLoaderSuite) TestLoadIndex() {
	ctx := context.Background()
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    1,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				IndexFilePaths: []string{},
				IndexParams:    []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: indexparamcheck.IndexINVERTED}},
			},
		},
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	}
	segment := &LocalSegment{
		baseSegment: baseSegment{
			loadInfo: atomic.NewPointer[querypb.SegmentLoadInfo](loadInfo),
		},
	}

	err := suite.loader.LoadIndex(ctx, segment, loadInfo, 0)
	suite.ErrorIs(err, merr.ErrIndexNotFound)

	loadInfo.IndexInfos[0].IndexParams[0].Value = mock_segcore.IndexFaissIDMap
	suite.NoError(suite.loader.LoadIndex(ctx, segment, loadInfo, 0))
}

func (suite *SegmentLoaderSuite) TestLoadIndexWithLimitedResource() {
	ctx := context.Background()
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    1,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		IndexInfos: []*querypb.FieldIndexInfo{
			{
				FieldID:        1,
				IndexFilePaths: []string{},
				IndexParams: []*commonpb.KeyValuePair{
					{
						Key:   common.IndexTypeKey,
						Value: indexparamcheck.IndexINVERTED,
					},
				},
			},
		},
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogSize:    1000000000,
						MemorySize: 1000000000,
					},
				},
			},
		},
	}

	segment := &LocalSegment{
		baseSegment: baseSegment{
			loadInfo: atomic.NewPointer[querypb.SegmentLoadInfo](loadInfo),
		},
	}
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key, "100000")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key)
	err := suite.loader.LoadIndex(ctx, segment, loadInfo, 0)
	suite.Error(err)

	loadInfo.IndexInfos[0].IndexParams[0].Value = mock_segcore.IndexFaissIDMap
	suite.NoError(suite.loader.LoadIndex(ctx, segment, loadInfo, 0))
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

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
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

func (suite *SegmentLoaderSuite) TestRunOutMemory() {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "0")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key)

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

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	// TODO: this case should be fixed!
	// currently the binlog size is all zero, this expected error is triggered by interim index usage calculation instead of binlog size
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}

	// Load growing
	binlogs, statsLogs, err = mock_segcore.SaveBinLog(ctx,
		suite.collectionID,
		suite.partitionID,
		suite.segmentID+1,
		msgLength,
		suite.schema,
		suite.chunkManager,
	)
	suite.NoError(err)

	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}

	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapDirPath.Key, "./mmap")
	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeSealed, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}
	_, err = suite.loader.Load(ctx, suite.collectionID, SegmentTypeGrowing, 0, &querypb.SegmentLoadInfo{
		SegmentID:     suite.segmentID + 1,
		PartitionID:   suite.partitionID,
		CollectionID:  suite.collectionID,
		BinlogPaths:   binlogs,
		Statslogs:     statsLogs,
		NumOfRows:     int64(msgLength),
		InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
	})
	if !paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool() {
		suite.Error(err)
	}
}

type SegmentLoaderDetailSuite struct {
	suite.Suite

	loader            *segmentLoader
	manager           *Manager
	segmentManager    *MockSegmentManager
	collectionManager *MockCollectionManager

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
	suite.collectionManager = NewMockCollectionManager(suite.T())
	suite.segmentManager = NewMockSegmentManager(suite.T())
	suite.manager = &Manager{
		Segment:    suite.segmentManager,
		Collection: suite.collectionManager,
	}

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

	collection, err := NewCollection(suite.collectionID, schema, indexMeta, loadMeta)
	suite.Require().NoError(err)
	suite.collectionManager.EXPECT().Get(suite.collectionID).Return(collection).Maybe()
}

func (suite *SegmentLoaderDetailSuite) TestWaitSegmentLoadDone() {
	suite.Run("wait_success", func() {
		idx := 0

		var infos []*querypb.SegmentLoadInfo
		suite.segmentManager.EXPECT().Exist(mock.Anything, mock.Anything).Return(false)
		suite.segmentManager.EXPECT().GetWithType(suite.segmentID, SegmentTypeSealed).RunAndReturn(func(segmentID int64, segmentType commonpb.SegmentState) Segment {
			defer func() { idx++ }()
			if idx == 0 {
				go func() {
					<-time.After(time.Second)
					suite.loader.notifyLoadFinish(infos...)
				}()
			}
			return nil
		})
		suite.segmentManager.EXPECT().UpdateBy(mock.Anything, mock.Anything, mock.Anything).Return(0)
		infos = suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		err := suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.NoError(err)
	})

	suite.Run("wait_failure", func() {
		suite.SetupTest()

		var idx int
		var infos []*querypb.SegmentLoadInfo
		suite.segmentManager.EXPECT().Exist(mock.Anything, mock.Anything).Return(false)
		suite.segmentManager.EXPECT().GetWithType(suite.segmentID, SegmentTypeSealed).RunAndReturn(func(segmentID int64, segmentType commonpb.SegmentState) Segment {
			defer func() { idx++ }()
			if idx == 0 {
				go func() {
					<-time.After(time.Second)
					suite.loader.unregister(infos...)
				}()
			}

			return nil
		})
		infos = suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		err := suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.Error(err)
	})

	suite.Run("wait_timeout", func() {
		suite.SetupTest()

		suite.segmentManager.EXPECT().Exist(mock.Anything, mock.Anything).Return(false)
		suite.segmentManager.EXPECT().GetWithType(suite.segmentID, SegmentTypeSealed).RunAndReturn(func(segmentID int64, segmentType commonpb.SegmentState) Segment {
			return nil
		})
		suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := suite.loader.waitSegmentLoadDone(ctx, SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.Error(err)
		suite.True(merr.IsCanceledOrTimeout(err))
	})

	suite.Run("wait_completed_before_wait", func() {
		suite.SetupTest()

		suite.segmentManager.EXPECT().Exist(mock.Anything, mock.Anything).Return(false)
		suite.segmentManager.EXPECT().GetWithType(suite.segmentID, SegmentTypeSealed).Return(nil)
		suite.segmentManager.EXPECT().UpdateBy(mock.Anything, mock.Anything, mock.Anything).Return(0)

		infos := suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		suite.loader.notifyLoadFinish(infos...)

		err := suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
		suite.NoError(err)
	})

	suite.Run("wait_concurrent_waiters_all_woken", func() {
		suite.SetupTest()

		suite.segmentManager.EXPECT().Exist(mock.Anything, mock.Anything).Return(false)
		suite.segmentManager.EXPECT().GetWithType(suite.segmentID, SegmentTypeSealed).Return(nil)
		suite.segmentManager.EXPECT().UpdateBy(mock.Anything, mock.Anything, mock.Anything).Return(0)

		infos := suite.loader.prepare(context.Background(), SegmentTypeSealed, &querypb.SegmentLoadInfo{
			SegmentID:     suite.segmentID,
			PartitionID:   suite.partitionID,
			CollectionID:  suite.collectionID,
			NumOfRows:     100,
			InsertChannel: fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
		})

		const waiters = 16
		results := make(chan error, waiters)
		start := make(chan struct{})
		for i := 0; i < waiters; i++ {
			go func() {
				<-start
				results <- suite.loader.waitSegmentLoadDone(context.Background(), SegmentTypeSealed, []int64{suite.segmentID}, 0)
			}()
		}
		close(start)
		time.Sleep(200 * time.Millisecond)

		suite.loader.notifyLoadFinish(infos...)

		for i := 0; i < waiters; i++ {
			suite.NoError(<-results)
		}
	})
}

func (suite *SegmentLoaderDetailSuite) TestReopenSegmentsAddsBucketNameForStorageV2() {
	paramtable.Get().Save(paramtable.Get().CommonCfg.StorageType.Key, "remote")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.StorageType.Key)
	bucket := paramtable.Get().MinioCfg.BucketName.GetValue()

	newInfo := func(segmentID int64, storageVersion int64) *querypb.SegmentLoadInfo {
		return &querypb.SegmentLoadInfo{
			SegmentID:      segmentID,
			CollectionID:   suite.collectionID,
			PartitionID:    suite.partitionID,
			StorageVersion: storageVersion,
			NumOfRows:      10,
			InsertChannel:  fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", suite.collectionID),
			BinlogPaths: []*datapb.FieldBinlog{
				{
					FieldID:     1,
					ChildFields: []int64{102, 103},
					Binlogs: []*datapb.Binlog{
						{LogID: 1, LogPath: fmt.Sprintf("root/insert_log/%d/%d/%d/1/1", suite.collectionID, suite.partitionID, segmentID), LogSize: 10, MemorySize: 10, EntriesNum: 10},
					},
				},
			},
		}
	}

	cases := []struct {
		name           string
		storageVersion int64
		wantPrefix     bool
	}{
		{"storage_v2", 2, true},
		{"storage_v1", 0, false},
	}
	for i, tc := range cases {
		suite.Run(tc.name, func() {
			segmentID := suite.segmentID + int64(i) + 1
			info := newInfo(segmentID, tc.storageVersion)
			origin := info.GetBinlogPaths()[0].GetBinlogs()[0].GetLogPath()

			seg := NewMockSegment(suite.T())
			var reopened *querypb.SegmentLoadInfo
			seg.EXPECT().Reopen(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, li *querypb.SegmentLoadInfo) error {
				reopened = li
				return nil
			}).Once()
			suite.segmentManager.EXPECT().Exist(segmentID, mock.Anything).Return(false).Maybe()
			suite.segmentManager.EXPECT().GetSealed(segmentID).Return(seg).Once()

			suite.NoError(suite.loader.ReopenSegments(context.Background(), []*querypb.SegmentLoadInfo{info}))
			suite.Require().NotNil(reopened)
			got := reopened.GetBinlogPaths()[0].GetBinlogs()[0].GetLogPath()
			if tc.wantPrefix {
				suite.Equal(path.Join(bucket, origin), got)
			} else {
				suite.Equal(origin, got)
			}
		})
	}
}

func (suite *SegmentLoaderDetailSuite) TestRequestResource() {
	suite.Run("out_of_memory_zero_info", func() {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key)

		_, err := suite.loader.requestResource(context.Background())
		suite.NoError(err)
	})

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
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key, "50")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key)

		resource, err := suite.loader.requestResource(context.Background(), loadInfo)

		suite.NoError(err)
		suite.EqualValues(1100000, resource.Resource.MemorySize)
	})

	suite.Run("request_resource_with_timeout", func() {
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key, "50")
		defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DeltaDataExpansionRate.Key)

		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.LazyLoadRequestResourceTimeout.Key, "500")
		paramtable.Get().Save(paramtable.Get().QueryNodeCfg.LazyLoadRequestResourceRetryInterval.Key, "100")
		result, err := suite.loader.requestResourceWithTimeout(context.Background(), loadInfo)
		suite.NoError(err)
		suite.EqualValues(1100000, result.Resource.MemorySize)

		suite.loader.committedResource.Add(LoadResource{
			MemorySize: 1024 * 1024 * 1024 * 1024,
		})

		timeoutErr := errors.New("timeout")
		ctx, cancel := contextutil.WithTimeoutCause(context.Background(), 1000*time.Millisecond, timeoutErr)
		defer cancel()
		result, err = suite.loader.requestResourceWithTimeout(ctx, loadInfo)
		suite.Error(err)
		suite.ErrorIs(err, timeoutErr)
	})
}

func (suite *SegmentLoaderDetailSuite) TestCheckSegmentSizeWithDiskLimit() {
	ctx := context.Background()

	// Save original value and restore after test
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key, "1") // 1MB
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.DiskCapacityLimit.Key)

	// Set disk usage threshold
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.Key, "0.8") // 80% threshold
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MaxDiskUsagePercentage.Key)

	// set mmap, trigger dist cost
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	// Create a test segment that would exceed the disk limit
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		NumOfRows:    1000,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "test_path",
						LogSize:    1024 * 1024 * 1024 * 2, // 2GB
						MemorySize: 1024 * 1024 * 1024 * 4,
					},
				},
			},
			{
				FieldID: 105,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "test_path",
						LogSize:    1024 * 1024 * 1024 * 2, // 2GB
						MemorySize: 1024 * 1024 * 1024 * 4,
					},
				},
			},
		},
	}

	// Mock collection manager to return a valid collection
	collection, err := NewCollection(suite.collectionID, suite.schema, nil, nil)
	suite.NoError(err)
	suite.collectionManager.EXPECT().Get(suite.collectionID).Return(collection)

	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := uint64(100 * 1024)   // 100KB

	_, _, err = suite.loader.checkSegmentSize(ctx, []*querypb.SegmentLoadInfo{loadInfo}, memUsage, totalMem, localDiskUsage)
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckSegmentSizeWithMemoryLimit() {
	ctx := context.Background()

	// Create a test segment that would exceed the memory limit
	loadInfo := &querypb.SegmentLoadInfo{
		SegmentID:    suite.segmentID,
		PartitionID:  suite.partitionID,
		CollectionID: suite.collectionID,
		NumOfRows:    1000,
		BinlogPaths: []*datapb.FieldBinlog{
			{
				FieldID: 1,
				Binlogs: []*datapb.Binlog{
					{
						LogPath:    "test_path",
						LogSize:    1024 * 1024,       // 1MB
						MemorySize: 1024 * 1024 * 900, // 900MB
					},
				},
			},
		},
	}

	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := uint64(100 * 1024)   // 100KB

	// Set memory threshold to 80%
	paramtable.Get().Save("queryNode.overloadedMemoryThresholdPercentage", "0.8")

	_, _, err := suite.loader.checkSegmentSize(ctx, []*querypb.SegmentLoadInfo{loadInfo}, memUsage, totalMem, localDiskUsage)
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

// SegmentLoaderTextIndexEstimateSuite tests resource estimation for text index (TextStatsLogs).
// These tests directly call estimateLoadingResourceUsageOfSegment and
// estimateLogicalResourceUsageOfSegment to verify that TextStatsLogs are correctly
// accounted for in both physical loading and logical resource estimates.
type SegmentLoaderTextIndexEstimateSuite struct {
	suite.Suite
	schema *schemapb.CollectionSchema
}

func (suite *SegmentLoaderTextIndexEstimateSuite) SetupSuite() {
	paramtable.Init()
	// Minimal schema: just a PK field + one VarChar field; no need for full schema
	// since text stats estimation only iterates loadInfo.GetTextStatsLogs() directly.
	suite.schema = &schemapb.CollectionSchema{
		Name: "test_text_estimate",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "text2", DataType: schemapb.DataType_VarChar},
		},
	}
}

// baseLoadInfo returns a minimal SegmentLoadInfo with the given TextStatsLogs.
func (suite *SegmentLoaderTextIndexEstimateSuite) baseLoadInfo(textStats map[int64]*datapb.TextIndexStats) *querypb.SegmentLoadInfo {
	return &querypb.SegmentLoadInfo{
		SegmentID:     1,
		PartitionID:   2,
		CollectionID:  3,
		NumOfRows:     100,
		TextStatsLogs: textStats,
	}
}

func expectedTantivyValidityBitmapBytes(numRows int64) uint64 {
	if numRows <= 0 {
		return 0
	}
	return ((uint64(numRows)-1)/64 + 1) * 8
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_NonMmap_NoTieredEviction() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024) // 50 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:       false,
		textIndexExpansionFactor:    1.0,
		deltaDataExpansionFactor:    2.0,
		jsonKeyStatsExpansionFactor: 1.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expectedMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expectedMemorySize, usage.MemorySize, "non-mmap text index files and validity bitmap must be counted in memory")
	suite.EqualValues(0, usage.DiskSize, "non-mmap text index must not be counted in disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_Mmap_NoTieredEviction() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024) // 50 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:       false,
		textIndexExpansionFactor:    1.0,
		deltaDataExpansionFactor:    2.0,
		jsonKeyStatsExpansionFactor: 1.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must be counted in memory")
	suite.EqualValues(textIndexSize, usage.DiskSize, "mmap text index must be counted in disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_TieredEvictionEnabled_TextIndexSkipped() {
	// When tiered eviction is enabled the caching layer manages text indexes,
	// so they must NOT be added to the physical loading estimate.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    true,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize, "text index must be skipped when tiered eviction is enabled")
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_MultipleTextFields() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const size1 = int64(30 * 1024 * 1024) // 30 MB
	const size2 = int64(20 * 1024 * 1024) // 20 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: size1},
		102: {FieldID: 102, MemorySize: size2},
	})
	loadInfo.NumOfRows = 65

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    false,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	validityBitmapBytes := expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(uint64(size1+size2)+2*validityBitmapBytes, usage.MemorySize, "each text field must include its word-aligned validity bitmap")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_ExpansionFactor() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(40 * 1024 * 1024) // 40 MB
	const expansionFactor = 1.5
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    false,
		textIndexExpansionFactor: expansionFactor,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expected := uint64(float64(textIndexSize)*expansionFactor) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expected, usage.MemorySize, "expansion factor must apply only to text index file bytes")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_EmptyTextStats_NoContribution() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	loadInfo := suite.baseLoadInfo(nil) // no TextStatsLogs
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    false,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize)
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLoadingEstimate_Mmap_TieredEvictionEnabled_TextIndexSkipped() {
	// When tiered eviction is enabled, text index is managed by caching layer
	// regardless of mmap setting — must NOT appear in physical loading estimate.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(50 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:    true,
		textIndexExpansionFactor: 1.0,
		deltaDataExpansionFactor: 2.0,
	}
	usage, err := estimateLoadingResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize, "text index must be skipped when tiered eviction is enabled (mmap)")
	suite.EqualValues(0, usage.DiskSize, "text index must be skipped when tiered eviction is enabled (mmap)")
}

// --- estimateLogicalResourceUsageOfSegment tests ---

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_NonMmap_EvictableMemory() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(60 * 1024 * 1024) // 60 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0, // 100% of evictable memory is counted
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expectedMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expectedMemorySize, usage.MemorySize, "non-mmap text index files and validity bitmap must be in evictable memory")
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_Mmap_EvictableDisk() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(60 * 1024 * 1024) // 60 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must be in evictable memory")
	suite.EqualValues(textIndexSize, usage.DiskSize, "mmap text index must be in evictable disk")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_CacheRatioApplied() {
	// Verify TieredEvictableMemoryCacheRatio is applied to the evictable text index size.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(100 * 1024 * 1024) // 100 MB
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	const cacheRatio = 0.5
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: cacheRatio,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	evictableMemorySize := uint64(textIndexSize) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	expected := uint64(float64(evictableMemorySize) * cacheRatio)
	suite.EqualValues(expected, usage.MemorySize, "cache ratio must be applied to evictable text index files and validity bitmap")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_EmptyTextStats_NoContribution() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	loadInfo := suite.baseLoadInfo(nil) // no TextStatsLogs
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(0, usage.MemorySize)
	suite.EqualValues(0, usage.DiskSize)
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_MultipleTextFields() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const size1 = int64(30 * 1024 * 1024)
	const size2 = int64(20 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: size1},
		102: {FieldID: 102, MemorySize: size2},
	})
	loadInfo.NumOfRows = 65

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	validityBitmapBytes := expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(uint64(size1+size2)+2*validityBitmapBytes, usage.MemorySize, "each text field must include its word-aligned validity bitmap in logical estimate")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_DiskCacheRatioApplied() {
	// Verify TieredEvictableDiskCacheRatio is applied to mmap text index size.
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(100 * 1024 * 1024)
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	const diskCacheRatio = 0.3
	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        1.0,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   diskCacheRatio,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	suite.EqualValues(expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows()), usage.MemorySize, "mmap text index validity bitmap must remain in memory")
	expected := uint64(float64(textIndexSize) * diskCacheRatio)
	suite.EqualValues(expected, usage.DiskSize, "disk cache ratio must be applied to mmap text index")
}

func (suite *SegmentLoaderTextIndexEstimateSuite) TestLogicalEstimate_ExpansionFactor() {
	paramtable.Get().Save(paramtable.Get().QueryNodeCfg.MmapScalarField.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QueryNodeCfg.MmapScalarField.Key)

	const textIndexSize = int64(40 * 1024 * 1024)
	const expansionFactor = 2.0
	loadInfo := suite.baseLoadInfo(map[int64]*datapb.TextIndexStats{
		101: {FieldID: 101, MemorySize: textIndexSize},
	})

	factor := resourceEstimateFactor{
		TieredEvictionEnabled:           true,
		textIndexExpansionFactor:        expansionFactor,
		deltaDataExpansionFactor:        2.0,
		TieredEvictableMemoryCacheRatio: 1.0,
		TieredEvictableDiskCacheRatio:   1.0,
	}
	usage, err := estimateLogicalResourceUsageOfSegment(suite.schema, loadInfo, factor)
	suite.NoError(err)
	expected := uint64(float64(textIndexSize)*expansionFactor) + expectedTantivyValidityBitmapBytes(loadInfo.GetNumOfRows())
	suite.EqualValues(expected, usage.MemorySize)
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
			assert.Equal(t, test.expected, gpuIndexRequiresGpu(test.params))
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

		assert.False(t, gpuIndexRequiresGpu([]*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
		}))
	})
}

func TestSegmentLoader(t *testing.T) {
	suite.Run(t, &SegmentLoaderSuite{})
	suite.Run(t, &SegmentLoaderDetailSuite{})
	suite.Run(t, &SegmentLoaderTextIndexEstimateSuite{})
}

func TestCheckLogicalSegmentSizeUsesJSONKeyStatsExpansionFactor(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.QueryNodeCfg.TieredEvictionEnabled.Key, "true")
	defer params.Reset(params.QueryNodeCfg.TieredEvictionEnabled.Key)
	params.Save(params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key, "1.0")
	defer params.Reset(params.QueryNodeCfg.TieredEvictableMemoryCacheRatio.Key)
	params.Save(params.QueryNodeCfg.MmapJSONStats.Key, "false")
	defer params.Reset(params.QueryNodeCfg.MmapJSONStats.Key)
	params.Save(params.QueryNodeCfg.JSONKeyStatsExpansionFactor.Key, "3.0")
	defer params.Reset(params.QueryNodeCfg.JSONKeyStatsExpansionFactor.Key)

	const collectionID = int64(10)
	collectionManager := NewMockCollectionManager(t)
	segmentManager := NewMockSegmentManager(t)
	loader := &segmentLoader{
		manager: &Manager{
			Collection: collectionManager,
			Segment:    segmentManager,
		},
	}
	collectionManager.EXPECT().
		Get(collectionID).
		Return(NewCollectionWithoutSegcoreForTest(collectionID, &schemapb.CollectionSchema{
			Name: "test_json_stats_estimate",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
		}))
	segmentManager.EXPECT().GetLogicalResource().Return(ResourceUsage{}).Twice()

	memoryBytes, diskBytes, err := loader.checkLogicalSegmentSize(context.Background(), []*querypb.SegmentLoadInfo{
		{
			CollectionID: collectionID,
			SegmentID:    20,
			NumOfRows:    1,
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				101: {FieldID: 101, MemorySize: 100},
			},
		},
	}, 1024)

	assert.NoError(t, err)
	assert.EqualValues(t, 300, memoryBytes)
	assert.Zero(t, diskBytes)
}
