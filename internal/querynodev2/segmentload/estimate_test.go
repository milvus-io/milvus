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

package segmentload

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/util/segcore/loadresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type SegmentLoaderDetailSuite struct {
	suite.Suite

	loader  *Loader
	manager *segments.Manager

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
	suite.manager = segments.NewManager()

	ctx := context.Background()
	chunkManagerFactory := storage.NewTestChunkManagerFactory(paramtable.Get(), suite.rootPath)
	suite.chunkManager, _ = chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	suite.loader = New(ctx, suite.chunkManager)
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
		plan := segcore.SegmentLoadEstimate{DeltaDataExpansionFactor: 50}

		resource, err := suite.loader.admitTestPlan(context.Background(), nil, loadInfo, plan, skipPK)
		suite.Require().NoError(err)
		defer resource.Release()
		suite.EqualValues(1100000, suite.loader.pacer.ledger.reserved().MemorySize)
	})

	suite.Run("commits_estimated_resource", func() {
		plan := segcore.SegmentLoadEstimate{DeltaDataExpansionFactor: 2}

		patchUsedMemory := mockey.Mock(hardware.GetUsedMemoryCount).To(func() uint64 {
			return 100
		}).Build()
		defer patchUsedMemory.UnPatch()
		patchTotalMemory := mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1<<30), true).Build()
		defer patchTotalMemory.UnPatch()

		suite.loader.duf.usage.Store(200)
		seedPacerReservation(&suite.loader.pacer, LoadResource{
			MemorySize: 10,
			DiskSize:   20,
		})

		resource, err := suite.loader.admitTestPlan(context.Background(), nil, loadInfo, plan, skipPK)
		suite.Require().NoError(err)
		defer resource.Release()
		suite.EqualValues(44010, suite.loader.pacer.ledger.reserved().MemorySize)
		suite.EqualValues(20, suite.loader.pacer.ledger.reserved().DiskSize)
	})
}

func TestLoadingResourceSkipsGPUQueryWithoutDemand(t *testing.T) {
	query := mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{}, nil).Build()
	defer query.UnPatch()
	_, err := checkSegmentGpuMemSize(nil, 1)
	require.NoError(t, err)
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

	_, err := checkLoadingResource(ctx, mlog.With(), &loadEstimate{
		MemorySize:         10,
		FieldGpuMemorySize: []uint64{100},
	}, 1000, LoadResource{MemorySize: 100}, LoadResource{MemorySize: 100}, loadThresholds(1000, paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64(), paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()), LoadResource{MemorySize: 10})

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

	_, err := checkLoadingResource(ctx, mlog.With(), &loadEstimate{
		MemorySize:         10,
		DiskSize:           10,
		FieldGpuMemorySize: []uint64{100},
	}, 1000, LoadResource{MemorySize: 100}, LoadResource{MemorySize: 100}, loadThresholds(1000, paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64(), paramtable.Get().QueryNodeCfg.TieredEvictionEnabled.GetAsBool()), LoadResource{MemorySize: 10, DiskSize: 10})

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

	loadingUsage := &loadEstimate{DiskSize: 900 << 20}
	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := int64(100 * 1024)    // 100KB

	physical := LoadResource{MemorySize: memUsage, DiskSize: uint64(localDiskUsage)}
	_, err := checkLoadingResource(ctx, mlog.With(), loadingUsage, totalMem, physical, physical, loadThresholds(totalMem, paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64(), false),
		LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize})
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckLoadingResourceWithMemoryLimit() {
	ctx := context.Background()

	loadingUsage := &loadEstimate{MemorySize: 750 << 20}
	memUsage := uint64(100 * 1024 * 1024)  // 100MB
	totalMem := uint64(1024 * 1024 * 1024) // 1GB
	localDiskUsage := int64(100 * 1024)    // 100KB

	// Set memory threshold to 80%
	key := paramtable.Get().QueryNodeCfg.OverloadedMemoryThresholdPercentage.Key
	paramtable.Get().Save(key, "80")
	defer paramtable.Get().Reset(key)

	physical := LoadResource{MemorySize: memUsage, DiskSize: uint64(localDiskUsage)}
	_, err := checkLoadingResource(ctx, mlog.With(), loadingUsage, totalMem, physical, physical, loadThresholds(totalMem, paramtable.Get().QueryNodeCfg.DiskCapacityLimit.GetAsUint64(), false),
		LoadResource{MemorySize: loadingUsage.MemorySize, DiskSize: loadingUsage.DiskSize})
	suite.Error(err)
	suite.True(errors.Is(err, merr.ErrSegmentRequestResourceFailed))
}

func (suite *SegmentLoaderDetailSuite) TestCheckSegmentGpuMemSizeWithBatchedEstimates() {
	patch := mockey.Mock(hardware.GetAllGPUMemoryInfo).To(func() ([]hardware.GPUMemoryInfo, error) {
		return []hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil
	}).Build()
	defer patch.UnPatch()

	_, err := checkSegmentGpuMemSize([]uint64{30, 30, 30}, 1.0)
	suite.NoError(err)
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

func TestLoadingResourceJSONFlatReservation(t *testing.T) {
	for _, gpuLimit := range []bool{false, true} {
		t.Run(strconv.FormatBool(gpuLimit), func(t *testing.T) {
			paramtable.Init()
			params := paramtable.Get()
			key, previous := params.QueryNodeCfg.TieredEvictionEnabled.Key, params.QueryNodeCfg.TieredEvictionEnabled.GetValue()
			require.NoError(t, params.Save(key, "true"))
			t.Cleanup(func() { require.NoError(t, params.Save(key, previous)) })
			loader := &Loader{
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
				mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1000), true).Build(),
				mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil).Build(),
				mockey.Mock(loadresource.TryReserve).To(func(_ context.Context, got LoadResource) (bool, error) {
					reserved++
					require.Equal(t, resource, got)
					return true, nil
				}).Build(),
				mockey.Mock(loadresource.Release).To(func(got LoadResource) {
					released++
					require.Equal(t, resource, got)
					require.True(t, loader.pacer.mu.TryLock(), "native release must run outside the accounting lock")
					loader.pacer.mu.Unlock()
				}).Build(),
			} {
				t.Cleanup(func() { patch.UnPatch() })
			}
			prepared, err := segments.PrepareSegmentLoadInfo(input, schema)
			require.NoError(t, err)
			require.Len(t, prepared.GetIndexInfos(), 1)
			require.EqualValues(t, 11, prepared.GetIndexInfos()[0].GetIndexID())
			usage := &loadEstimate{MemorySize: resource.MemorySize, DiskSize: resource.DiskSize}
			if gpuLimit {
				usage.FieldGpuMemorySize = []uint64{1000}
			}
			result, _, err := loader.pacer.admit(context.Background(), loader.duf, prepared.GetSegmentID(), usage)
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
func newResourceTestLoader(t *testing.T, tiered bool) *Loader {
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
		mockey.Mock(hardware.GetMemoryCountWithStatus).Return(uint64(1000), true).Build(),
		mockey.Mock(hardware.GetAllGPUMemoryInfo).Return([]hardware.GPUMemoryInfo{{TotalMemory: 100, FreeMemory: 100}}, nil).Build(),
	} {
		t.Cleanup(func() { patch.UnPatch() })
	}
	return &Loader{
		cm:  storage.NewLocalChunkManager(),
		duf: &diskUsageFetcher{usage: atomic.NewInt64(0), err: atomic.NewError(nil)},
	}
}

func TestLoadingResourceReturnUnlocksAccounting(t *testing.T) {
	loader := newResourceTestLoader(t, true)
	setInflightRatio(t, "0.1")
	defer mockey.Mock(loadresource.TryReserve).Return(true, nil).Build().UnPatch()
	previous := LoadResource{MemorySize: 20}
	reservation, _, err := loader.pacer.admit(t.Context(), loader.duf, 1, &loadEstimate{MemorySize: 20, InflightBytes: 20})
	require.NoError(t, err)
	_, err = admitInflight(t.Context(), loader, 101)
	var oversized *oversizedLoadError
	require.ErrorAs(t, err, &oversized)
	entered := make(chan LoadResource, 1)
	resume := make(chan struct{})
	releasePatch := mockey.Mock(loadresource.Release).To(func(resource LoadResource) {
		entered <- resource
		<-resume
	}).Build()
	defer releasePatch.UnPatch()
	var workers sync.WaitGroup
	defer func() {
		close(resume)
		workers.Wait()
		select {
		case <-oversized.AdmissionIdle():
		default:
			t.Error("native release did not wake the oversized plan")
		}
	}()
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
	select {
	case <-oversized.AdmissionIdle():
		t.Fatal("oversized plan woke before native cache release returned")
	default:
	}
}

func TestLoadingResourceValidationDoesNotCommit(t *testing.T) {
	for _, reason := range []string{"memory_limit", "disk_limit", "gpu_limit"} {
		t.Run(reason, func(t *testing.T) {
			usage := &loadEstimate{MemorySize: 10, DiskSize: 2}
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
			result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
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
			usage := &loadEstimate{MemorySize: 10, DiskSize: 2}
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
			reservePatch := mockey.Mock(loadresource.TryReserve).To(func(_ context.Context, resource LoadResource) (bool, error) {
				reserveCalls++
				require.Equal(t, LoadResource{MemorySize: 10, DiskSize: 2}, resource)
				return true, nil
			}).Build()
			defer reservePatch.UnPatch()
			var released []LoadResource
			unlocked := false
			releasePatch := mockey.Mock(loadresource.Release).To(func(resource LoadResource) {
				released = append(released, resource)
				unlocked = loader.pacer.mu.TryLock()
				if unlocked {
					loader.pacer.mu.Unlock()
				}
			}).Build()
			defer releasePatch.UnPatch()

			result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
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
	usage := &loadEstimate{MemorySize: 10, DiskSize: 2}
	loader := newResourceTestLoader(t, true)
	initial := LoadResource{MemorySize: 20, DiskSize: 4}
	seedPacerReservation(&loader.pacer, initial)
	reservePatch := mockey.Mock(loadresource.TryReserve).Return(false, nil).Build()
	defer reservePatch.UnPatch()
	releaseCalls := 0
	releasePatch := mockey.Mock(loadresource.Release).To(func(LoadResource) { releaseCalls++ }).Build()
	defer releasePatch.UnPatch()

	result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Nil(t, result)
	require.Equal(t, initial, loader.pacer.ledger.reserved())
	require.Zero(t, releaseCalls)
}

func TestLoadingResourceConcurrentCommit(t *testing.T) {
	usage := &loadEstimate{MemorySize: 400}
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
			result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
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
			usage := &loadEstimate{MemorySize: 350, DiskSize: 30}
			loader := newResourceTestLoader(t, false)
			var reservations []*loadAdmission
			for i := 0; i < 2; i++ {
				result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
				require.NoError(t, err)
				reservations = append(reservations, result)
			}
			require.Equal(t, LoadResource{MemorySize: 700, DiskSize: 60}, loader.pacer.ledger.reserved())
			_, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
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
	usage := &loadEstimate{MemorySize: 10}
	loader := newResourceTestLoader(t, true)
	reservePatch := mockey.Mock(loadresource.TryReserve).Return(true, nil).Build()
	defer reservePatch.UnPatch()
	released := 0
	releasePatch := mockey.Mock(loadresource.Release).To(func(resource LoadResource) {
		require.EqualValues(t, 10, resource.MemorySize)
		released++
	}).Build()
	defer releasePatch.UnPatch()
	result, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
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
	usage := &loadEstimate{MemorySize: ^uint64(0)}
	loader := newResourceTestLoader(t, false)
	_, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, usage)
	require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
	require.Zero(t, loader.pacer.ledger.reserved())
}

func TestSegmentLoadPacerRejectsUnsignedOverflowBeforeCache(t *testing.T) {
	for _, resource := range []LoadResource{{MemorySize: math.MaxUint64}, {DiskSize: math.MaxInt64 + 1}} {
		loader := &Loader{}
		reserve := mockey.Mock(loadresource.TryReserve).To(func(context.Context, LoadResource) (bool, error) {
			t.Fatal("must reject before CGo")
			return true, nil
		}).Build()
		_, _, err := loader.pacer.admit(context.Background(), loader.duf, 1, &loadEstimate{MemorySize: resource.MemorySize, DiskSize: resource.DiskSize})
		reserve.UnPatch()
		require.ErrorIs(t, err, merr.ErrSegmentRequestResourceFailed)
		require.Zero(t, loader.pacer.ledger.reserved())
	}
}

func TestPlanGPUCheckSkipsEmptyIndexDiff(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_FloatVector}}}
	info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{FieldID: 100, IndexFilePaths: []string{"index"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "GPU_CAGRA"}}}}}
	estimate := mockey.Mock(loadresource.EstimatePreparedIndexLoadResource).Return(loadresource.IndexResourceUsage{MaxMemoryBytes: 80}, nil).Build()
	defer estimate.UnPatch()
	sizes, err := estimatePlanGPUResources(schema, info, false)
	require.NoError(t, err)
	require.Empty(t, sizes)
	require.Zero(t, estimate.Times())
	cpuOnly := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{
		FieldID: 100, IndexFilePaths: []string{"index"}, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
	}}}
	sizes, err = estimatePlanGPUResources(nil, cpuOnly, true)
	require.NoError(t, err)
	require.Empty(t, sizes)
	require.Zero(t, estimate.Times())
	sizes, err = estimatePlanGPUResources(schema, info, true)
	require.NoError(t, err)
	require.Equal(t, []uint64{80}, sizes)
	require.Equal(t, 1, estimate.Times())
}

func TestPlanGPUCheckUsesPreparedParams(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_FloatVector}}}
	info := &querypb.SegmentLoadInfo{IndexInfos: []*querypb.FieldIndexInfo{{
		FieldID: 100, IndexFilePaths: []string{"index"},
		IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "GPU_CAGRA"}},
	}}}
	adapt := false
	config := mockey.Mock(indexparams.AppendPrepareLoadParams).To(func(_ *paramtable.ComponentParam, params map[string]string) error {
		params["adapt_for_cpu"] = strconv.FormatBool(adapt)
		return nil
	}).Build()
	defer config.UnPatch()
	estimate := mockey.Mock(loadresource.EstimatePreparedIndexLoadResource).Return(loadresource.IndexResourceUsage{MaxMemoryBytes: 80}, nil).Build()
	defer estimate.UnPatch()
	for _, useCPU := range []bool{false, true} {
		adapt = useCPU
		prepared, err := segments.PrepareSegmentLoadInfo(info, schema)
		require.NoError(t, err)
		adapt = !useCPU
		sizes, err := estimatePlanGPUResources(schema, prepared, true)
		require.NoError(t, err)
		if useCPU {
			require.Empty(t, sizes)
		} else {
			require.Equal(t, []uint64{80}, sizes)
		}
	}
	require.Equal(t, 2, config.Times())
}

func seedPacerReservation(p *segmentLoadPacer, resource LoadResource) {
	p.ledger = loadLedger{total: loadDemand{fixed: resource}}
}
