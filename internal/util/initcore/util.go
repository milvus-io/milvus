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

package initcore

/*
#cgo pkg-config: milvus_core

#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include "common/init_c.h"
#include "futures/future_c.h"
#include "storage/storage_c.h"
*/
import "C"

import (
	"context"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func UpdateLogLevel(level string) error {
	// always use lower case
	level = strings.ToLower(level)
	cvalue := C.CString(level)
	C.SetLogLevel(cvalue)
	C.free(unsafe.Pointer(cvalue))
	return nil
}

func UpdateIndexSliceSize(size int) {
	C.SetIndexSliceSize(C.int64_t(size))
}

func UpdateLoadTransientBudgetBytes(bytes int64) {
	C.SetLoadTransientBudgetBytes(C.int64_t(bytes))
}

func UpdateLoadAdmissionSlots(slots int64) {
	C.SetLoadAdmissionSlots(C.int64_t(slots))
}

func UpdateHighPriorityThreadCoreCoefficient(coefficient float64) {
	C.SetHighPriorityThreadCoreCoefficient(C.float(coefficient))
}

func UpdateMiddlePriorityThreadCoreCoefficient(coefficient float64) {
	C.SetMiddlePriorityThreadCoreCoefficient(C.float(coefficient))
}

func UpdateSearchFanoutThreadCoreCoefficient(coefficient float64) {
	C.executor_set_search_fanout_thread_core_coefficient(C.float(coefficient))
}

var (
	prewarmConcurrencyMu        sync.Mutex
	effectivePrewarmConcurrency atomic.Int32
)

// UpdatePrewarmThreadNum configures the process-wide native prewarm executor
// thread count (clamped to [1, max(1, CPU_NUM)]) and records the effective count.
func UpdatePrewarmThreadNum(threadNum int) int {
	prewarmConcurrencyMu.Lock()
	defer prewarmConcurrencyMu.Unlock()
	effective := int(C.executor_set_prewarm_thread_num(C.int(threadNum)))
	if effective <= 0 {
		effective = 1
	}
	effectivePrewarmConcurrency.Store(int32(effective))
	return effective
}

// PrewarmConcurrency returns the effective startup prewarm worker count applied
// to Segcore, defaulting to 1 before InitQueryNode runs.
func PrewarmConcurrency() int {
	if n := int(effectivePrewarmConcurrency.Load()); n > 0 {
		return n
	}
	return 1
}

func getPrewarmThreadNum() int {
	return int(C.executor_get_prewarm_thread_num())
}

func initCPUNum(cpuNum int) {
	C.InitCpuNum(C.int(cpuNum))
}

func UpdateLowPriorityThreadCoreCoefficient(coefficient float64) {
	C.SetLowPriorityThreadCoreCoefficient(C.float(coefficient))
}

func UpdateThreadPoolMaxThreadsSize(size int) {
	C.SetThreadPoolMaxThreadsSize(C.int(size))
}

func UpdateDefaultExprEvalBatchSize(size int) {
	C.SetDefaultExprEvalBatchSize(C.int64_t(size))
}

func UpdateDefaultDeleteDumpBatchSize(size int) {
	C.SetDefaultDeleteDumpBatchSize(C.int64_t(size))
}

func UpdateDefaultOptimizeExprEnable(enable bool) {
	C.SetDefaultOptimizeExprEnable(C.bool(enable))
}

func UpdateDefaultDriverPrefetchEnable(enable bool) {
	C.SetDefaultDriverPrefetchEnable(C.bool(enable))
}

func UpdateDefaultJSONKeyStatsEnable(enable bool) {
	C.SetDefaultJSONKeyStatsEnable(C.bool(enable))
}

func UpdateExprResCacheEnable(enable bool) {
	C.SetExprResCacheEnable(C.bool(enable))
}

func UpdateExprResCacheConfig() {
	params := paramtable.Get()
	diskPath := pathutil.GetPath(pathutil.ExprCachePath, paramtable.GetNodeID())
	cMode := C.CString(params.QueryNodeCfg.ExprResCacheMode.GetValue())
	cDiskPath := C.CString(diskPath)
	defer C.free(unsafe.Pointer(cMode))
	defer C.free(unsafe.Pointer(cDiskPath))

	C.SetExprResCacheConfig(cMode, cDiskPath,
		C.int64_t(params.QueryNodeCfg.ExprResCacheMaterializationMaxBytes.GetAsInt64()),
		C.int64_t(params.QueryNodeCfg.ExprResCacheMemMaxBytes.GetAsInt64()),
		C.bool(params.QueryNodeCfg.ExprResCacheMemCompressionEnabled.GetAsBool()),
		C.int32_t(params.QueryNodeCfg.ExprResCacheAdmissionThreshold.GetAsInt32()),
		C.int64_t(params.QueryNodeCfg.ExprResCacheMinEvalDurationUs.GetAsInt64()),
		C.int64_t(params.QueryNodeCfg.ExprResCacheDiskMaxBytes.GetAsInt64()),
		C.int64_t(params.QueryNodeCfg.ExprResCacheDiskMaxFileSizeBytes.GetAsInt64()),
		C.int64_t(params.QueryNodeCfg.ExprResCacheMinEvalDurationUs.GetAsInt64()))
}

const defaultArrowIOThreadPoolCapacity = 8

func resolveArrowThreadPoolCapacity(coefficient, maxCapacity *paramtable.ParamItem, defaultCapacity int) (int, error) {
	coef, err := strconv.ParseFloat(coefficient.GetValue(), 64)
	if err != nil || math.IsNaN(coef) || math.IsInf(coef, 0) || coef < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("%s must be finite and nonnegative, got %q", coefficient.Key, coefficient.GetValue())
	}
	maxCap, err := strconv.ParseInt(maxCapacity.GetValue(), 10, 32)
	if err != nil || maxCap < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("%s must be a nonnegative int32, got %q", maxCapacity.Key, maxCapacity.GetValue())
	}
	if coef == 0 {
		return defaultCapacity, nil
	}
	threads := math.Max(1, coef*float64(hardware.GetCPUNum()))
	if maxCap > 0 {
		threads = math.Min(threads, float64(maxCap))
	}
	// Arrow takes int while the storage interface takes uint32. Validate
	// before either conversion so an oversized config cannot wrap around.
	if threads > math.MaxInt32 {
		return 0, merr.WrapErrParameterInvalidMsg("%s resolves to more than %d threads", coefficient.Key, math.MaxInt32)
	}
	return int(threads), nil
}

// ResolveArrowCPUThreadPoolCapacity also determines the storage Tokio worker count.
func ResolveArrowCPUThreadPoolCapacity() (int, error) {
	cfg := &paramtable.Get().CommonCfg
	return resolveArrowThreadPoolCapacity(&cfg.ArrowCPUThreadPoolCoefficient, &cfg.ArrowCPUThreadPoolMaxCapacity, max(1, hardware.GetCPUNum()))
}

// ResolveArrowIOThreadPoolCapacity also determines the storage Tokio blocking-thread limit.
func ResolveArrowIOThreadPoolCapacity() (int, error) {
	return resolveArrowIOThreadPoolCapacity(paramtable.Get())
}

func resolveArrowIOThreadPoolCapacity(params *paramtable.ComponentParam) (int, error) {
	cfg := &params.CommonCfg
	return resolveArrowThreadPoolCapacity(&cfg.ArrowIOThreadPoolCoefficient, &cfg.ArrowIOThreadPoolMaxCapacity, defaultArrowIOThreadPoolCapacity)
}

var (
	initStorageRuntimeOnce sync.Once
	initStorageRuntimeErr  error
	s3CRTQueueSizes        atomic.Uint32
)

// S3CRTQueueSizes returns the startup value for Go FFI filesystem properties.
func S3CRTQueueSizes() uint32 {
	return s3CRTQueueSizes.Load()
}

// InitStorageRuntime configures Arrow and Tokio before any component uses storage.
// Standalone components share the runtime, including the first initialization error:
// a failed initialization must never look successful to a later component.
func InitStorageRuntime() error {
	initStorageRuntimeOnce.Do(func() {
		cpuThreads, err := ResolveArrowCPUThreadPoolCapacity()
		if err != nil {
			initStorageRuntimeErr = err
			return
		}
		ioThreads, err := ResolveArrowIOThreadPoolCapacity()
		if err != nil {
			initStorageRuntimeErr = err
			return
		}
		status := C.InitStorageRuntime(C.int(cpuThreads), C.int(ioThreads))
		initStorageRuntimeErr = HandleCStatus(&status, "configure storage runtime failed")
		if initStorageRuntimeErr != nil {
			return
		}
		// Publish node-local settings once, including on coordinators that open
		// manifests without initializing the QueryNode filesystem.
		cfg := &paramtable.Get().MinioCfg
		if size := cfg.CRTQueueSizes.GetAsUint32(); size > 0 {
			status = C.InitS3CrtQueueSizes(C.uint32_t(size))
			initStorageRuntimeErr = HandleCStatus(&status, "InitS3CrtQueueSizes failed")
			if initStorageRuntimeErr != nil {
				return
			}
			s3CRTQueueSizes.Store(size)
		}
		forceFlat := cfg.AzureForceFlatNamespace.GetAsBool()
		status = C.InitAzureForceFlatNamespace(C.bool(forceFlat))
		initStorageRuntimeErr = HandleCStatus(&status, "configure Azure flat namespace failed")
		if initStorageRuntimeErr == nil {
			mlog.Info(context.TODO(), "storage runtime configured",
				mlog.Int("cpuThreads", cpuThreads), mlog.Int("ioThreads", ioThreads))
		}
	})
	return initStorageRuntimeErr
}

// RegisterArrowReaderConfigWatchers wires hot-reload of arrow parquet reader
// range-coalescing limits to paramtable updates on the two hole/range size
// keys. `source` identifies the component in the log entry.
func RegisterArrowReaderConfigWatchers(pt *paramtable.ComponentParam, source string) {
	handler := func(evt *config.Event) {
		if !evt.HasUpdated {
			return
		}
		if err := InitArrowReaderConfig(pt); err != nil {
			mlog.Warn(context.TODO(), "failed to reconfigure arrow reader params",
				mlog.String("source", source), mlog.Err(err))
			return
		}
		mlog.Info(context.TODO(), "arrow reader params reconfigured",
			mlog.String("source", source),
			mlog.Int64("holeSizeLimitBytes", pt.CommonCfg.ArrowReaderHoleSizeLimitBytes.GetAsInt64()),
			mlog.Int64("rangeSizeLimitBytes", pt.CommonCfg.ArrowReaderRangeSizeLimitBytes.GetAsInt64()))
	}
	pt.Watch(pt.CommonCfg.ArrowReaderHoleSizeLimitBytes.Key,
		config.NewHandler(pt.CommonCfg.ArrowReaderHoleSizeLimitBytes.Key, handler))
	pt.Watch(pt.CommonCfg.ArrowReaderRangeSizeLimitBytes.Key,
		config.NewHandler(pt.CommonCfg.ArrowReaderRangeSizeLimitBytes.Key, handler))
}

// LogLoonReaderConfig logs the milvus-storage reader settings in effect, with
// automatic (-1) values resolved, so the startup log shows what a DataNode
// actually runs with. `source` identifies the component.
func LogLoonReaderConfig(pt *paramtable.ComponentParam, source string) {
	pool, poolErr := ResolveLoonReaderThreadPoolSize(pt)
	window, windowErr := ResolveIndexBuildReadWindowBytes(pt)
	if err := merr.Combine(poolErr, windowErr); err != nil {
		mlog.Warn(context.TODO(), "cannot resolve loon reader params",
			mlog.String("source", source), mlog.Err(err))
		return
	}
	mlog.Info(context.TODO(), "loon reader params in effect",
		mlog.String("source", source),
		mlog.String("readerThreadPoolSizeConfigured", pt.CommonCfg.StorageReaderThreadPoolSize.GetValue()),
		mlog.Int64("readerThreadPoolSizeRequested", pool),
		mlog.Int64("readerThreadPoolSizeEffective", int64(EffectiveLoonReaderThreadPoolSize())),
		mlog.String("indexBuildReadWindowBytesConfigured", pt.CommonCfg.IndexBuildReadWindowBytes.GetValue()),
		mlog.Int64("indexBuildReadWindowBytes", window))
}

// RegisterLoonReaderConfigWatchers wires hot-reload of the milvus-storage
// reader thread pool size and the index-build read window. `source` is
// included in the log entry for the same reason as in
// RegisterArrowReaderConfigWatchers. Note the thread pool cannot be
// destroyed once created — updating the size to 0 leaves the current pool
// unchanged.
func RegisterLoonReaderConfigWatchers(pt *paramtable.ComponentParam, source string) {
	handler := func(evt *config.Event) {
		if !evt.HasUpdated {
			return
		}
		// InitLoonReaderConfig range-checks both values before applying
		// either, so an out-of-range update leaves the running settings
		// untouched rather than resizing the (non-destroyable) reader pool
		// and only then failing on the window. It also serializes
		// read-then-apply internally, so concurrent updates cannot land in
		// the reverse order of the config writes; the logging below reads
		// the paramtable again outside that critical section, so under
		// concurrent updates the logged values may lag the applied ones.
		if err := InitLoonReaderConfig(pt); err != nil {
			mlog.Warn(context.TODO(),
				"failed to reconfigure loon reader params, previous settings stay in effect",
				mlog.String("source", source),
				mlog.Int64("readerThreadPoolSize", pt.CommonCfg.StorageReaderThreadPoolSize.GetAsInt64()),
				mlog.Int64("indexBuildReadWindowBytes", pt.CommonCfg.IndexBuildReadWindowBytes.GetAsInt64()),
				mlog.Err(err))
			return
		}
		// Report the effective pool size, not the requested one: non-zero
		// values resize the pool either way, but 0 cannot destroy it, so
		// rolling back to 0 leaves the existing pool serving reads. Note a
		// reader latches the parallelism it saw at open only as an on/off
		// gate; a reader opened with parallelism > 1 follows the pool's
		// current size on every later round, so resizes also affect
		// already-open readers.
		// GetParallelism() reports 1 when the pool does not exist, so
		// requested == 0 with effective == 1 is the pool being absent (or
		// sized 1) - not a failure to destroy it. Only warn when a real
		// pool survives a disable request.
		// The requested size is the resolved one: -1 (auto) stands for the
		// hardware-derived size, which may itself be 0 outside a DataNode.
		// It was validated by InitLoonReaderConfig just above.
		requested, _ := ResolveLoonReaderThreadPoolSize(pt)
		window, _ := ResolveIndexBuildReadWindowBytes(pt)
		effective := int64(EffectiveLoonReaderThreadPoolSize())
		if requested == 0 && effective > 1 {
			mlog.Warn(context.TODO(),
				"loon reader thread pool size not fully applied; the pool cannot be destroyed at runtime, restart to disable it",
				mlog.String("source", source),
				mlog.Int64("requested", requested),
				mlog.Int64("effective", effective))
		}
		mlog.Info(context.TODO(), "loon reader params reconfigured",
			mlog.String("source", source),
			mlog.Int64("readerThreadPoolSizeRequested", requested),
			mlog.Int64("readerThreadPoolSizeEffective", effective),
			mlog.Int64("indexBuildReadWindowBytes", window))
	}
	pt.Watch(pt.CommonCfg.StorageReaderThreadPoolSize.Key,
		config.NewHandler(pt.CommonCfg.StorageReaderThreadPoolSize.Key, handler))
	pt.Watch(pt.CommonCfg.IndexBuildReadWindowBytes.Key,
		config.NewHandler(pt.CommonCfg.IndexBuildReadWindowBytes.Key, handler))
	// An automatic (-1) read window is sized from the arrow read range size,
	// so re-resolve it when that changes too. An explicit window does not
	// depend on it, so skip the reconfiguration then.
	pt.Watch(pt.CommonCfg.ArrowReaderRangeSizeLimitBytes.Key,
		config.NewHandler("loon-reader-"+pt.CommonCfg.ArrowReaderRangeSizeLimitBytes.Key, func(evt *config.Event) {
			if pt.CommonCfg.IndexBuildReadWindowBytes.GetAsInt64() != loonReaderAuto {
				return
			}
			handler(evt)
		}))
}

func UpdateLoadFieldDataCellTargetSizeBytes(bytes int64) {
	C.SetLoadFieldDataCellTargetSizeBytes(C.int64_t(bytes))
}

// updateLoadAsyncReadEnabled publishes the rollout value to C++.
func updateLoadAsyncReadEnabled(enabled bool) error {
	status := C.SetLoadAsyncReadEnabled(C.bool(enabled))
	return HandleCStatus(&status, "configure async load mode failed")
}

// updateLoadExecutorThreads publishes the positive worker limit.
func updateLoadExecutorThreads(threads int) error {
	status := C.SetLoadExecutorThreads(C.int(threads))
	return HandleCStatus(&status, "configure async load executor failed")
}

// getLoadExecutorThreads returns the effective native worker limit.
func getLoadExecutorThreads() int {
	return int(C.GetLoadExecutorThreads())
}

// registerQueryNodeAsyncLoadThreadPoolConfig applies startup configuration and
// serializes read-then-resize updates, including deletion of an override.
func registerQueryNodeAsyncLoadThreadPoolConfig(ctx context.Context, pt *paramtable.ComponentParam, apply func(int) error) error {
	if ctx == nil {
		ctx = context.TODO()
	}
	item := &pt.QueryNodeCfg.LoadExecutorThreads
	var mu sync.Mutex
	syncConfig := func() error {
		mu.Lock()
		defer mu.Unlock()
		threads := item.GetAsInt()
		if err := apply(threads); err != nil {
			return err
		}
		mlog.Info(ctx, "Async load executor configuration updated", mlog.Int("threads", threads))
		return nil
	}
	pt.Watch(item.Key, config.NewHandler(item.Key+".querynode", func(evt *config.Event) {
		if evt.HasUpdated {
			if err := syncConfig(); err != nil {
				mlog.Warn(ctx, "Failed to update async load executor configuration", mlog.Err(err))
			}
		}
	}))
	return syncConfig()
}

// registerConfigWatcherWithCatchUp serializes config application and performs
// one post-registration sync so startup cannot miss a concurrent update.
func registerConfigWatcherWithCatchUp(register func(syncConfig func()), syncConfig func()) {
	var syncMu sync.Mutex
	serializedSync := func() {
		syncMu.Lock()
		defer syncMu.Unlock()
		syncConfig()
	}

	register(serializedSync)
	serializedSync()
}

func applyQueryNodeLoadConfig(enabled bool, budgetBytes, slots int64) error {
	// Stop new translators from selecting async before relaxing its defaults;
	// install the limits before allowing new translators to select async.
	if !enabled {
		if err := updateLoadAsyncReadEnabled(false); err != nil {
			return err
		}
	}
	UpdateLoadTransientBudgetBytes(budgetBytes)
	UpdateLoadAdmissionSlots(slots)
	if enabled {
		return updateLoadAsyncReadEnabled(true)
	}
	return nil
}

// registerQueryNodeLoadConfig applies the initial rollout switch and admission
// limits, then keeps all three keys synchronized. Only QueryNode owns this
// process-wide configuration, including when colocated with DataNode.
func registerQueryNodeLoadConfig(ctx context.Context, pt *paramtable.ComponentParam, apply func(bool, int64, int64) error) error {
	if ctx == nil {
		ctx = context.TODO()
	}
	var mu sync.Mutex
	syncConfig := func() error {
		mu.Lock()
		defer mu.Unlock()
		enabled := pt.QueryNodeCfg.LoadAsyncReadEnabled.GetAsBool()
		budgetBytes, slots := pt.QueryNodeCfg.ResolveLoadAdmissionLimits(enabled)
		if err := apply(enabled, budgetBytes, slots); err != nil {
			return err
		}
		mlog.Info(ctx, "QueryNode load configuration updated",
			mlog.Bool("async_enabled", enabled),
			mlog.Int64("transient_budget_bytes", budgetBytes),
			mlog.Int64("admission_slots", slots))
		return nil
	}
	for _, key := range []string{
		pt.QueryNodeCfg.LoadAsyncReadEnabled.Key,
		pt.QueryNodeCfg.LoadTransientBudgetBytes.Key,
		pt.QueryNodeCfg.LoadAdmissionSlots.Key,
	} {
		pt.Watch(key, config.NewHandler(key+".querynode", func(evt *config.Event) {
			if evt.HasUpdated {
				if err := syncConfig(); err != nil {
					mlog.Warn(ctx, "Failed to update QueryNode load configuration", mlog.Err(err))
				}
			}
		}))
	}
	return syncConfig()
}

func updateLoadSchedulingWeights(urgent, high, low int) {
	C.SetLoadSchedulingWeights(C.int(urgent), C.int(high), C.int(low))
}

func registerQueryNodeLoadSchedulingWeights(pt *paramtable.ComponentParam, apply func(int, int, int)) {
	item := &pt.QueryNodeCfg.LoadSchedulingWeights
	registerConfigWatcherWithCatchUp(func(syncConfig func()) {
		for _, key := range append([]string{item.Key}, item.FallbackKeys...) {
			pt.Watch(key, config.NewHandler(key+".querynode", func(evt *config.Event) {
				if evt.HasUpdated {
					syncConfig()
				}
			}))
		}
	}, func() {
		weights := item.GetAsStrings()
		// ParamItem validates all three positive int32 values.
		urgent, _ := strconv.Atoi(weights[0])
		high, _ := strconv.Atoi(weights[1])
		low, _ := strconv.Atoi(weights[2])
		apply(urgent, high, low)
	})
}

// registerLoadFieldDataReadWindowConfig keeps the native read-window
// threshold synchronized with the field-data load configuration.
func registerLoadFieldDataReadWindowConfig(pt *paramtable.ComponentParam) {
	item := &pt.QueryNodeCfg.LoadFieldDataReadWindowSizeBytes
	registerConfigWatcherWithCatchUp(func(syncConfig func()) {
		pt.Watch(item.Key, config.NewHandler(item.Key+".core", func(evt *config.Event) {
			if !evt.HasUpdated {
				return
			}
			syncConfig()
		}))
	}, func() {
		updateLoadFieldDataReadWindowSizeBytes(item.GetAsInt64())
	})
}

// updateLoadFieldDataReadWindowSizeBytes publishes the threshold to C++.
func updateLoadFieldDataReadWindowSizeBytes(bytes int64) {
	C.SetLoadFieldDataReadWindowSizeBytes(C.int64_t(bytes))
}

// getLoadFieldDataReadWindowSizeBytes returns the effective native value.
func getLoadFieldDataReadWindowSizeBytes() int64 {
	return int64(C.GetLoadFieldDataReadWindowSizeBytes())
}

func UpdateDefaultGrowingJSONKeyStatsEnable(enable bool) {
	C.SetDefaultGrowingJSONKeyStatsEnable(C.bool(enable))
}

func UpdateDefaultConfigParamTypeCheck(enable bool) {
	C.SetDefaultConfigParamTypeCheck(C.bool(enable))
}

func UpdateEnableLatestDeleteSnapshotOptimization(enable bool) {
	C.SetEnableLatestDeleteSnapshotOptimization(C.bool(enable))
}
