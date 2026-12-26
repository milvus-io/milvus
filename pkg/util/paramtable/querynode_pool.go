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

package paramtable

import (
	"context"
	"math"
	"strconv"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
)

const (
	legacyReadRatio   = "queryNode.scheduler.maxReadConcurrentRatio"
	legacyCGORatio    = "queryNode.segcore.cgoPoolSizeRatio"
	legacyFanoutRatio = "queryNode.segcore.searchFanoutPoolSizeRatio"
	middlePriorityKey = "common.threadCoreCoefficient.middlePriority"
	localFileIOPrefix = "queryNode.segcore.load.localFileIO."

	DefaultKnowhereFetchThreadPoolMaxSize = 100

	// Match LocalFileIOPool's safeguard against excessive OS threads.
	maxPoolWorkers = 1024
)

// Keep legacy inputs in one place for both resolution and hot updates.
func (p *queryNodeConfig) legacyPoolKeys(item *ParamItem) []string {
	switch item {
	case &p.SearchPoolSize, &p.SearchPrefetchPoolSize:
		return []string{legacyReadRatio, legacyCGORatio}
	case &p.SearchFanoutPoolSize:
		return []string{legacyFanoutRatio}
	case &p.LoadPoolSize:
		return []string{middlePriorityKey}
	default:
		return nil
	}
}

// initPoolParams registers sizing settings. Pool owners handle creation and resizing.
func (p *queryNodeConfig) initPoolParams(base *BaseTable) {
	initPoolSize := func(item *ParamItem, key string, factor int, doc string) {
		old := p.legacyPoolKeys(item)
		defaultValue := strconv.Itoa(factor)
		if len(old) > 0 {
			// A numeric default shipped in milvus.yaml would mask legacy keys in user.yaml.
			defaultValue = "auto"
			for _, k := range old {
				base.mgr.RegisterConfigKey(k)
			}
		}
		*item = ParamItem{
			Key:          key,
			Version:      "3.1.0",
			DefaultValue: defaultValue,
			Export:       true,
			Doc:          doc + " Numeric factors set workers per CPU, rounded up. Invalid or non-positive factors and sizes above 1024 use the default factor, capped at 1024 workers per pool.",
			Formatter: func(raw string) string {
				cpu := max(1, hardware.GetCPUNum())
				var workers float64
				if raw == "auto" && len(old) != 0 {
					workers = legacyPoolWorkers(base, old[0], cpu)
				} else {
					workers = factorWorkers(raw, cpu)
				}
				if workers > 0 && workers <= maxPoolWorkers {
					return strconv.Itoa(int(workers))
				}
				size := min(cpu*factor, maxPoolWorkers)
				mlog.Warn(context.TODO(), "invalid pool size factor, using default",
					mlog.String("key", key), mlog.Int("cpus", cpu),
					mlog.Int("maxWorkers", maxPoolWorkers), mlog.Int("workers", size))
				return strconv.Itoa(size)
			},
		}
		item.Init(base.mgr)
	}
	initPoolSize(&p.SearchPoolSize, "queryNode.search.poolSizeFactor", 2,
		"Go SQPool, C++ search executor and QueryView execution slots. The shared CGO call limit uses this size only at initialization. Auto uses the legacy read and CGO ratios (default 2 workers per CPU).")
	initPoolSize(&p.SearchFanoutPoolSize, "queryNode.segcore.search.fanoutPoolSizeFactor", 2,
		"C++ workers for parallel search and query subtasks. Auto uses searchFanoutPoolSizeRatio (default 2 workers per CPU).")
	initPoolSize(&p.SearchPrefetchPoolSize, "queryNode.segcore.search.prefetchPoolSizeFactor", 2,
		"C++ workers for query driver prefetch. Auto uses the legacy read and CGO ratios (default 2 workers per CPU).")
	initPoolSize(&p.LoadPoolSize, "queryNode.load.poolSizeFactor", DefaultMiddlePriorityThreadCoreCoefficient,
		"Go LoadPool and C++ load executor. Auto uses common.threadCoreCoefficient.middlePriority (default 5 workers per CPU).")
	initPoolSize(&p.AsyncLoadExecutorSize, "queryNode.segcore.load.executorPoolSizeFactor", 2,
		"C++ workers for async storage loading.")
	p.AsyncLoadExecutorNice = ParamItem{
		Key:          "queryNode.segcore.load.executorNice",
		Version:      "3.1.0",
		DefaultValue: "10",
		Doc:          "Linux nice value for async load workers shared by HIGH and LOW tasks (0-19). Higher values lower CPU priority. Requires restart.",
		Export:       true,
		Formatter:    niceFormatter("10"),
	}
	p.AsyncLoadExecutorNice.Init(base.mgr)

	// These settings expose their original factors to callers.
	p.ChainPoolSizeFactor = ParamItem{
		Key:          "queryNode.segcore.chainPoolSizeFactor",
		Version:      "3.1.0",
		DefaultValue: "1",
		Doc:          "size factor (CPUNum * factor) of the native function-chain pool; isolated from ordinary query field retrieval; values below 1 use 1",
		Export:       true,
	}
	p.ChainPoolSizeFactor.Init(base.mgr)

	p.MutatePoolSizeFactor = ParamItem{
		Key:          "queryNode.segcore.mutatePoolSizeFactor",
		Version:      "3.0.0",
		DefaultValue: "2",
		Doc:          "size factor (CPUNum * factor) of the online-write cgo pool for segment insert/delete; isolated from the load/management pool so segment loading cannot starve online writes",
		Export:       true,
	}
	p.MutatePoolSizeFactor.Init(base.mgr)

	p.DynamicPoolSizeFactor = ParamItem{
		Key:          "queryNode.segcore.dynamicPoolSizeFactor",
		Version:      "3.0.0",
		DefaultValue: "1",
		Doc:          "size factor (CPUNum * factor) of the dynamic cgo pool for segment create/release/statistics/index-info",
		Export:       true,
	}
	p.DynamicPoolSizeFactor.Init(base.mgr)

	p.DeletePoolSizeFactor = ParamItem{
		Key:          "queryNode.segcore.deletePoolSizeFactor",
		Version:      "3.0.0",
		DefaultValue: "1",
		Doc:          "size factor (CPUNum * factor) of the DeleteBatch dispatch pool",
		Export:       true,
	}
	p.DeletePoolSizeFactor.Init(base.mgr)

	p.LocalFileIOThreadPoolSizeFactor = ParamItem{
		Key:          localFileIOPrefix + "threadPoolSizeFactor",
		Version:      "3.1.0",
		DefaultValue: "1",
		Doc:          "Dedicated file workers per CPU, rounded up to at most 1024. Zero uses ASYNC_LOAD.",
		Export:       false,
	}
	p.LocalFileIOThreadPoolSizeFactor.Init(base.mgr)

	p.QueryViewTransformLogDrainConcurrency = ParamItem{
		Key:          "queryNode.queryView.transformLogDrainConcurrencyRatio",
		Version:      "3.1.0",
		DefaultValue: "0.25",
		Doc:          "QueryNode-wide TransformLog backlog drain worker count is max(1, floor(CPU count * ratio)). Updates existing worker pools dynamically.",
		Export:       true,
		Formatter: func(v string) string {
			return strconv.Itoa(max(1, int(float64(hardware.GetCPUNum())*getAsFloat(v))))
		},
	}
	p.QueryViewTransformLogDrainConcurrency.Init(base.mgr)

	p.initKnowherePoolParams(base)

	p.WorkerPoolingSize = ParamItem{
		Key:          "queryNode.workerPooling.size",
		Version:      "2.4.7",
		Doc:          "the size for worker querynode client pool",
		DefaultValue: "10",
		Export:       true,
	}
	p.WorkerPoolingSize.Init(base.mgr)
}

func (p *queryNodeConfig) initKnowherePoolParams(base *BaseTable) {
	p.KnowhereThreadPoolSize = ParamItem{
		Key:          "queryNode.segcore.knowhereThreadPoolNumRatio",
		Version:      "2.0.0",
		DefaultValue: "4",
		Formatter: func(v string) string {
			factor := getAsFloat(v)
			if factor <= 0 || !p.EnableDisk.GetAsBool() {
				factor = 1
			} else if factor > 32 {
				factor = 32
			}
			knowhereThreadPoolSize := uint32(float64(hardware.GetCPUNum()) * factor)
			return strconv.FormatUint(uint64(knowhereThreadPoolSize), 10)
		},
		Doc:    "The number of threads in knowhere's thread pool. If disk is enabled, the pool size will multiply with knowhereThreadPoolNumRatio([1, 32]).",
		Export: true,
	}
	p.KnowhereThreadPoolSize.Init(base.mgr)

	p.KnowhereFetchThreadPoolMaxSize = ParamItem{
		Key:          "queryNode.segcore.knowhereFetchThreadPoolMaxSize",
		Version:      "3.1.0",
		DefaultValue: strconv.Itoa(DefaultKnowhereFetchThreadPoolMaxSize),
		Formatter: func(v string) string {
			if limit, err := strconv.ParseUint(v, 10, 32); err != nil || limit == 0 {
				return strconv.Itoa(DefaultKnowhereFetchThreadPoolMaxSize)
			}
			return v
		},
		Doc:    "Maximum number of threads in the Knowhere object storage fetch pool. Invalid or non-positive values use the default of 100.",
		Export: true,
	}
	p.KnowhereFetchThreadPoolMaxSize.Init(base.mgr)

	p.KnowhereFetchThreadPoolSize = ParamItem{
		Key:          "queryNode.segcore.knowhereFetchThreadPoolNumRatio",
		Version:      "2.6.0",
		DefaultValue: "16",
		Formatter: func(v string) string {
			factor := getAsFloat(v)
			if factor <= 0 || math.IsNaN(factor) || math.IsInf(factor, 0) {
				factor = 1
			}
			// Apply the limit before converting large products to an integer.
			limit := p.KnowhereFetchThreadPoolMaxSize.GetAsUint32()
			threads := min(float64(hardware.GetCPUNum())*factor, float64(limit))
			return strconv.FormatUint(uint64(max(1, threads)), 10)
		},
		Doc:    "Fetch threads per CPU core, limited by knowhereFetchThreadPoolMaxSize. Invalid or non-positive ratios use 1. The pool has at least one thread.",
		Export: true,
	}
	p.KnowhereFetchThreadPoolSize.Init(base.mgr)

	p.InterimIndexBuildParallelRate = ParamItem{
		Key:          "queryNode.segcore.interimIndex.buildParallelRate",
		Version:      "2.0.0",
		DefaultValue: "0.5",
		Doc:          "the ratio of building interim index parallel matched with cpu num",
		Export:       true,
	}
	p.InterimIndexBuildParallelRate.Init(base.mgr)
}

// ChainPoolWorkers returns the concurrency limit for native function chains.
func (p *queryNodeConfig) ChainPoolWorkers() int {
	return max(1, hardware.GetCPUNum()*max(1, p.ChainPoolSizeFactor.GetAsInt()))
}

// DynamicPoolWorkers returns the number of workers for segment management.
func (p *queryNodeConfig) DynamicPoolWorkers() int {
	return cgoPoolWorkers(p.DynamicPoolSizeFactor.GetAsInt())
}

// MutatePoolWorkers returns the number of workers for online writes.
func (p *queryNodeConfig) MutatePoolWorkers() int {
	return cgoPoolWorkers(p.MutatePoolSizeFactor.GetAsInt())
}

func cgoPoolWorkers(factor int) int {
	cpu := hardware.GetCPUNum()
	if size := cpu * factor; size > 0 {
		return size
	}
	return cpu
}

// KnowhereBuildPoolWorkers keeps the float32 scaling used by the native build pool.
func (p *queryNodeConfig) KnowhereBuildPoolWorkers() uint32 {
	factor := float32(p.InterimIndexBuildParallelRate.GetAsFloat())
	return max(1, uint32(factor*float32(hardware.GetCPUNum())))
}

// LocalFileIOWorkers resolves the factor before converting it to a native int.
func (p *queryNodeConfig) LocalFileIOWorkers() int {
	cores := hardware.GetCPUNum()
	factor, err := strconv.ParseFloat(p.LocalFileIOThreadPoolSizeFactor.GetValue(), 64)
	workers := float64(cores) * factor
	if err != nil || factor < 0 || math.IsNaN(workers) || workers > math.MaxInt32 {
		return cores
	}
	// A decimal factor such as 0.14 on 50 cores can land one ULP above 7.
	if workers > 1 {
		workers = math.Nextafter(workers, 0)
	}
	return int(math.Ceil(workers))
}

func factorWorkers(raw string, cpu int) float64 {
	factor, err := strconv.ParseFloat(raw, 64)
	if err != nil || factor <= 0 || math.IsNaN(factor) {
		return 0
	}
	// A decimal product such as 50 * 0.14 can land one ULP above an integer.
	return max(1, math.Ceil(math.Nextafter(float64(cpu)*factor, 0)))
}

func legacyPoolWorkers(base *BaseTable, key string, cpu int) float64 {
	switch key {
	case legacyReadRatio:
		read, err := strconv.ParseFloat(base.GetWithDefault(legacyReadRatio, "1"), 64)
		cgo, cgoErr := strconv.ParseFloat(base.GetWithDefault(legacyCGORatio, "2"), 64)
		if err != nil || cgoErr != nil || math.IsInf(read, 0) {
			return 0
		}
		// The old scheduler truncated and bounded the read limit before scaling CGO.
		limit := min(float64(cpu)*100, max(1, math.Trunc(float64(cpu)*read)))
		return math.Ceil(limit * cgo)
	case legacyFanoutRatio:
		factor, err := strconv.ParseFloat(base.GetWithDefault(legacyFanoutRatio, "2"), 64)
		if err != nil || float32(factor) <= 0 || math.IsNaN(factor) {
			return 0
		}
		// The old C++ setter rounded a float product to the nearest worker.
		return max(1, math.Round(float64(float32(cpu)*float32(factor))))
	case middlePriorityKey:
		return factorWorkers(base.GetWithDefault(middlePriorityKey, strconv.Itoa(DefaultMiddlePriorityThreadCoreCoefficient)), cpu)
	default:
		return 0
	}
}

// WatchPoolSize subscribes before publishing the initial size. Read the effective
// value under one lock because a legacy key can change without changing item.Key.
func (p *ComponentParam) WatchPoolSize(item *ParamItem, name string, apply func(int)) func() {
	var mu sync.Mutex
	update := func(legacy bool) {
		mu.Lock()
		defer mu.Unlock()
		if legacy && p.GetWithDefault(item.Key, item.DefaultValue) != "auto" {
			return
		}
		apply(getAsInt(item.GetValue()))
	}
	key := config.FormatKey(item.Key)
	handler := config.NewHandler(name, func(event *config.Event) {
		if event.HasUpdated {
			update(config.FormatKey(event.Key) != key)
		}
	})
	keys := append(p.QueryNodeCfg.legacyPoolKeys(item), item.Key)
	for _, k := range keys {
		p.Watch(k, handler)
	}
	update(false)
	return func() {
		for _, k := range keys {
			p.Unwatch(k, handler)
		}
	}
}
