// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package initcore

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include <stdint.h>
#include "common/init_c.h"
#include "segcore/segcore_init_c.h"
#include "storage/storage_c.h"
#include "segcore/arrow_fs_c.h"
#include "common/type_c.h"
#include "segcore/collection_c.h"
#include "segcore/segment_c.h"
#include "exec/expression/function/init_c.h"
*/
import "C"

import (
	"context"
	"path"
	"sync"
	"unsafe"

	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var initQueryNodeOnce sync.Once

// InitQueryNode initializes query node once.
func InitQueryNode(ctx context.Context) error {
	var err error
	initQueryNodeOnce.Do(func() {
		err = doInitQueryNodeOnce(ctx)
	})
	return err
}

// doInitQueryNodeOnce initializes query node once.
func doInitQueryNodeOnce(ctx context.Context) error {
	if err := InitStorageRuntime(); err != nil {
		return err
	}
	nodeID := paramtable.GetNodeID()

	// Deprecated compatibility shim for common.visibilityFilterEnabled. The
	// bypass it used to gate returned deleted rows to readers and was removed;
	// row visibility filtering is now always enforced. The key stays
	// recognized so an operator who set it to false gets this explicit
	// failure instead of a silent behavior change on upgrade.
	if !paramtable.Get().CommonCfg.VisibilityFilterEnabled.GetAsBool() {
		return merr.WrapErrParameterInvalidMsg(
			"common.visibilityFilterEnabled=false is no longer supported: row visibility filtering (timestamp, delete, and TTL) is always enforced; remove the setting to start this querynode")
	}

	// Standalone and QueryNode share this setup with dedicated StreamingNodes.
	policy := paramtable.Get().QueryNodeCfg.LoadCPUCgroupPolicy.GetValue()
	if policy != "off" && useQueryNodeLoadCPUCgroupPolicy(paramtable.GetRole(), paramtable.IsLocalComponentEnabled(typeutil.QueryNodeRole)) {
		cPolicy := C.CString(policy)
		enabled := C.InitLoadCPUCgroupPolicy(cPolicy)
		C.free(unsafe.Pointer(cPolicy))
		if enabled {
			mlog.Info(ctx, "enabled load CPU cgroup policy", mlog.String("policy", policy))
		} else {
			mlog.Warn(ctx, "load CPU cgroup policy unavailable, continuing with normal scheduling. Check write access to the delegated cgroup v2 hierarchy, CPU controller availability and policy support", mlog.String("policy", policy))
		}
	}

	cGlogConf := C.CString(path.Join(paramtable.GetBaseTable().GetConfigDir(), paramtable.DefaultGlogConf))
	C.SegcoreInit(cGlogConf)
	C.free(unsafe.Pointer(cGlogConf))

	C.LogOpenSSLFIPSStatus()

	// update log level based on current setup
	UpdateLogLevel(paramtable.Get().LogCfg.Level.GetValue())

	// override segcore chunk size
	cChunkRows := C.int64_t(paramtable.Get().QueryNodeCfg.ChunkRows.GetAsInt64())
	C.SegcoreSetChunkRows(cChunkRows)

	// override the FM-index count-first guard threshold (queryNode.fmindexCostRatio)
	cFmindexCostRatio := C.float(paramtable.Get().QueryNodeCfg.FmindexCostRatio.GetAsFloat())
	C.SegcoreSetFMIndexCostRatio(cFmindexCostRatio)

	cMaxGroupByGroups := C.int64_t(paramtable.Get().CommonCfg.GroupByMaxGroups.GetAsInt64())
	C.SegcoreSetMaxGroupByGroups(cMaxGroupByGroups)

	SyncPreferFieldDataWhenIndexHasRawData(ctx, paramtable.Get())
	SyncEnableGrowingSourceFlush(ctx, paramtable.Get())
	SyncAsyncGrowingIndexBuild(ctx, paramtable.Get())

	cKnowhereThreadPoolSize := C.uint32_t(paramtable.Get().QueryNodeCfg.KnowhereThreadPoolSize.GetAsUint32())
	C.SegcoreSetKnowhereSearchThreadPoolNum(cKnowhereThreadPoolSize)

	cKnowhereFetchThreadPoolSize := C.uint32_t(paramtable.Get().QueryNodeCfg.KnowhereFetchThreadPoolSize.GetAsUint32())
	C.SegcoreSetKnowhereFetchThreadPoolNum(cKnowhereFetchThreadPoolSize)

	// override segcore SIMD type
	cSimdType := C.CString(paramtable.Get().CommonCfg.SimdType.GetValue())
	C.SegcoreSetSimdType(cSimdType)
	C.free(unsafe.Pointer(cSimdType))

	enableKnowhereScoreConsistency := paramtable.Get().QueryNodeCfg.KnowhereScoreConsistency.GetAsBool()
	if enableKnowhereScoreConsistency {
		C.SegcoreEnableKnowhereScoreConsistency()
	}

	// override segcore index slice size
	cIndexSliceSize := C.int64_t(paramtable.Get().CommonCfg.IndexSliceSize.GetAsInt64())
	C.SetIndexSliceSize(cIndexSliceSize)
	cLoadTransientBudgetBytes := C.int64_t(paramtable.Get().CommonCfg.LoadTransientBudgetBytes.GetAsInt64())
	C.SetLoadTransientBudgetBytes(cLoadTransientBudgetBytes)

	// set up thread pool for different priorities
	cHighPriorityThreadCoreCoefficient := C.float(paramtable.Get().CommonCfg.HighPriorityThreadCoreCoefficient.GetAsFloat())
	C.SetHighPriorityThreadCoreCoefficient(cHighPriorityThreadCoreCoefficient)
	cMiddlePriorityThreadCoreCoefficient := C.float(paramtable.Get().CommonCfg.MiddlePriorityThreadCoreCoefficient.GetAsFloat())
	C.SetMiddlePriorityThreadCoreCoefficient(cMiddlePriorityThreadCoreCoefficient)
	cLowPriorityThreadCoreCoefficient := C.float(paramtable.Get().CommonCfg.LowPriorityThreadCoreCoefficient.GetAsFloat())
	C.SetLowPriorityThreadCoreCoefficient(cLowPriorityThreadCoreCoefficient)
	cThreadPoolMaxThreadsSize := C.int(paramtable.Get().CommonCfg.ThreadPoolMaxThreadsSize.GetAsInt())
	C.SetThreadPoolMaxThreadsSize(cThreadPoolMaxThreadsSize)

	cCPUNum := C.int(hardware.GetCPUNum())
	C.InitCpuNum(cCPUNum)
	UpdateSearchFanoutThreadCoreCoefficient(paramtable.Get().QueryNodeCfg.SearchFanoutPoolSizeRatio.GetAsFloat())

	knowhereBuildPoolSize := uint32(float32(paramtable.Get().QueryNodeCfg.InterimIndexBuildParallelRate.GetAsFloat()) * float32(hardware.GetCPUNum()))
	if knowhereBuildPoolSize < uint32(1) {
		knowhereBuildPoolSize = uint32(1)
	}
	mlog.Info(ctx, "set up knowhere build pool size", mlog.Uint32("pool_size", knowhereBuildPoolSize))
	cKnowhereBuildPoolSize := C.uint32_t(knowhereBuildPoolSize)
	C.SegcoreSetKnowhereBuildThreadPoolNum(cKnowhereBuildPoolSize)

	cGrowingBuildPoolRatio := C.float(paramtable.Get().QueryNodeCfg.InterimIndexBuildParallelRate.GetAsFloat())
	C.SegcoreSetGrowingIndexBuildPoolRatio(cGrowingBuildPoolRatio)

	cExprBatchSize := C.int64_t(paramtable.Get().QueryNodeCfg.ExprEvalBatchSize.GetAsInt64())
	C.SetDefaultExprEvalBatchSize(cExprBatchSize)

	cDeleteDumpBatchSize := C.int64_t(paramtable.Get().QueryNodeCfg.DeleteDumpBatchSize.GetAsInt64())
	C.SetDefaultDeleteDumpBatchSize(cDeleteDumpBatchSize)

	cEnableLatestDeleteSnapshotOptimization := C.bool(paramtable.Get().QueryNodeCfg.EnableLatestDeleteSnapshotOptimization.GetAsBool())
	C.SetEnableLatestDeleteSnapshotOptimization(cEnableLatestDeleteSnapshotOptimization)

	cOptimizeExprEnabled := C.bool(paramtable.Get().CommonCfg.EnabledOptimizeExpr.GetAsBool())
	C.SetDefaultOptimizeExprEnable(cOptimizeExprEnabled)

	cDriverPrefetchEnabled := C.bool(paramtable.Get().CommonCfg.EnableDriverPrefetch.GetAsBool())
	C.SetDefaultDriverPrefetchEnable(cDriverPrefetchEnabled)

	cJSONKeyStatsEnabled := C.bool(paramtable.Get().CommonCfg.EnabledJSONKeyStats.GetAsBool())
	C.SetDefaultJSONKeyStatsEnable(cJSONKeyStatsEnabled)

	cGrowingJSONKeyStatsEnabled := C.bool(paramtable.Get().CommonCfg.EnabledGrowingSegmentJSONKeyStats.GetAsBool())
	C.SetDefaultGrowingJSONKeyStatsEnable(cGrowingJSONKeyStatsEnabled)

	if paramtable.GetRole() != typeutil.StreamingNodeRole {
		cGpuMemoryPoolInitSize := C.uint32_t(paramtable.Get().GpuConfig.InitSize.GetAsUint32())
		cGpuMemoryPoolMaxSize := C.uint32_t(paramtable.Get().GpuConfig.MaxSize.GetAsUint32())
		C.SegcoreSetKnowhereGpuMemoryPoolSize(cGpuMemoryPoolInitSize, cGpuMemoryPoolMaxSize)
	}

	cEnableConfigParamTypeCheck := C.bool(paramtable.Get().CommonCfg.EnableConfigParamTypeCheck.GetAsBool())
	C.SetDefaultConfigParamTypeCheck(cEnableConfigParamTypeCheck)

	if paramtable.Get().QueryNodeCfg.ExprResCacheEnabled.GetAsBool() {
		// SetExprResCacheConfig enables the cache after successful setup.
		UpdateExprResCacheConfig()
	} else {
		UpdateExprResCacheEnable(false)
	}
	if err := registerExprCacheFlightConfig(ctx, paramtable.Get(), applyExprCacheFlightConfig); err != nil {
		return err
	}

	cStorageV2CellTargetSizeBytes := C.int64_t(paramtable.Get().QueryNodeCfg.StorageV2CellTargetSizeBytes.GetAsInt64())
	C.SetStorageV2CellTargetSizeBytes(cStorageV2CellTargetSizeBytes)
	enableParquetStatsSkipIndex := paramtable.Get().CommonCfg.ParquetStatsSkipIndex.GetAsBool()
	C.SetDefaultEnableParquetStatsSkipIndex(C.bool(enableParquetStatsSkipIndex))

	err := InitArrowReaderConfig(paramtable.Get())
	if err != nil {
		return err
	}
	if err := InitExternalVectorNullPolicy(paramtable.Get()); err != nil {
		return err
	}
	if err := InitExternalSparseConversionConfig(paramtable.Get()); err != nil {
		return err
	}

	localDataRootPath := pathutil.GetPath(pathutil.LocalChunkPath, nodeID)

	if err := InitLocalChunkManager(localDataRootPath); err != nil {
		return err
	}

	err = InitRemoteChunkManager(paramtable.Get())
	if err != nil {
		return err
	}

	err = InitDiskFileWriterConfig(paramtable.Get())
	if err != nil {
		return err
	}

	// Publish the External Table IOPS policy once for native Segcore readers.
	err = InitExternalIopsConfig(paramtable.Get())
	if err != nil {
		return err
	}

	// Before InitStorageV2FileSystem, which builds the first storage properties.
	err = InitAzureForceFlatNamespace(paramtable.Get())
	if err != nil {
		return err
	}

	err = InitStorageV2FileSystem(paramtable.Get())
	if err != nil {
		return err
	}

	err = InitMmapManager(paramtable.Get(), nodeID)
	if err != nil {
		return err
	}

	err = InitTieredStorage(paramtable.Get())
	if err != nil {
		return err
	}

	err = InitInterminIndexConfig(paramtable.Get())
	if err != nil {
		return err
	}

	err = InitGeometryCache(paramtable.Get())
	if err != nil {
		return err
	}

	err = InitGISSplitFusion(paramtable.Get())
	if err != nil {
		return err
	}

	InitTraceConfig(paramtable.Get())
	C.InitExecExpressionFunctionFactory()

	// init paramtable change callback for core related config
	SetupCoreConfigChangelCallback()
	return InitPluginLoader()
}

// SyncPreferFieldDataWhenIndexHasRawData pushes the current paramtable value
// of queryNode.preferFieldDataWhenIndexHasRawData into the segcore C++
// singleton. Safe to call repeatedly; tests invoke it after mutating the
// paramtable so the Go and C++ views of the flag stay in sync.
func SyncPreferFieldDataWhenIndexHasRawData(ctx context.Context, params *paramtable.ComponentParam) {
	v := params.QueryNodeCfg.PreferFieldDataWhenIndexHasRawData.GetAsBool()
	C.SegcoreSetPreferFieldDataWhenIndexHasRawData(C.bool(v))
	if v {
		mlog.Info(ctx, "preferFieldDataWhenIndexHasRawData=true: sealed retrieve will read field data instead of index raw data; "+
			"both will stay resident in memory, increasing the memory footprint for fields whose index also holds raw data")
	}
}

// SyncEnableGrowingSourceFlush pushes the effective growing-source flush switch
// into segcore so growing segments only retain raw chunks when the Go flush path
// may later persist them through StorageV3 FlushGrowingSegmentData.
func SyncEnableGrowingSourceFlush(ctx context.Context, params *paramtable.ComponentParam) {
	storageV3Enabled := params.CommonCfg.UseLoonFFI.GetAsBool()
	v := storageV3Enabled && params.CommonCfg.EnableGrowingSourceFlush.GetAsBool()
	C.SegcoreSetStorageV3Enabled(C.bool(storageV3Enabled))
	C.SegcoreSetEnableGrowingSourceFlush(C.bool(v))
	if v {
		mlog.Info(ctx, "enableGrowingSourceFlush=true: growing segments retain raw field chunks for StorageV3 growing-source flush")
	}
}

// SyncAsyncGrowingIndexBuild pushes the async growing-index first-build switch
// into segcore and registers a hot-update watcher. SegmentGrowingImpl copies
// SegcoreConfig at segment creation, so a runtime change only affects growing
// segments created afterwards.
func SyncAsyncGrowingIndexBuild(ctx context.Context, params *paramtable.ComponentParam) {
	var syncMu sync.Mutex
	syncConfig := func() {
		syncMu.Lock()
		defer syncMu.Unlock()
		C.SegcoreSetEnableAsyncGrowingIndexBuild(
			C.bool(params.QueryNodeCfg.InterimIndexAsyncBuild.GetAsBool()))
		C.SegcoreSetAsyncGrowingIndexFinalizeBudgetMs(
			C.int64_t(params.QueryNodeCfg.InterimIndexAsyncFinalizeBudgetMs.GetAsInt64()))
		C.SegcoreSetAsyncGrowingIndexCatchupDeadlineMs(
			C.int64_t(params.QueryNodeCfg.InterimIndexAsyncCatchupDeadlineMs.GetAsInt64()))
	}
	params.Watch(params.QueryNodeCfg.InterimIndexAsyncBuild.Key,
		config.NewHandler("qn.segcore.asyncGrowingBuild", func(evt *config.Event) {
			syncConfig()
			mlog.Info(ctx, "asyncGrowingBuild updated, affects growing segments created afterwards",
				mlog.Bool("value", params.QueryNodeCfg.InterimIndexAsyncBuild.GetAsBool()))
		}))
	params.Watch(params.QueryNodeCfg.InterimIndexAsyncFinalizeBudgetMs.Key,
		config.NewHandler("qn.segcore.asyncGrowingFinalizeBudgetMs", func(evt *config.Event) {
			syncConfig()
			mlog.Info(ctx, "asyncGrowingFinalizeBudgetMs updated, affects growing segments created afterwards",
				mlog.Int64("value", params.QueryNodeCfg.InterimIndexAsyncFinalizeBudgetMs.GetAsInt64()))
		}))
	params.Watch(params.QueryNodeCfg.InterimIndexAsyncCatchupDeadlineMs.Key,
		config.NewHandler("qn.segcore.asyncGrowingCatchupDeadlineMs", func(evt *config.Event) {
			syncConfig()
			mlog.Info(ctx, "asyncGrowingCatchupDeadlineMs updated, affects growing segments created afterwards",
				mlog.Int64("value", params.QueryNodeCfg.InterimIndexAsyncCatchupDeadlineMs.GetAsInt64()))
		}))
	syncConfig()
}
