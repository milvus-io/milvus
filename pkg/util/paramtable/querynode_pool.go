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

func (p *queryNodeConfig) initWorkerPools(base *BaseTable) {
	initPool := func(item *ParamItem, key string, factor int, doc string) {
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
	initPool(&p.SearchPoolSize, "queryNode.search.poolSizeFactor", 2,
		"Go SQPool, C++ search executor and QueryView execution slots. The shared CGO call limit uses this size only at initialization. Auto uses the legacy read and CGO ratios (default 2 workers per CPU).")
	initPool(&p.SearchFanoutPoolSize, "queryNode.segcore.search.fanoutPoolSizeFactor", 2,
		"C++ workers for parallel search and query subtasks. Auto uses searchFanoutPoolSizeRatio (default 2 workers per CPU).")
	initPool(&p.SearchPrefetchPoolSize, "queryNode.segcore.search.prefetchPoolSizeFactor", 2,
		"C++ workers for query driver prefetch. Auto uses the legacy read and CGO ratios (default 2 workers per CPU).")
	initPool(&p.LoadPoolSize, "queryNode.load.poolSizeFactor", DefaultMiddlePriorityThreadCoreCoefficient,
		"Go LoadPool and C++ load executor. Auto uses common.threadCoreCoefficient.middlePriority (default 5 workers per CPU).")
	initPool(&p.AsyncLoadExecutorSize, "queryNode.segcore.load.executorPoolSizeFactor", 2,
		"C++ workers for async storage loading.")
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
