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

/*
#cgo pkg-config: milvus_core
#include "segcore/segcore_init_c.h"

static inline void setLoadThreadName(void) {
    SetThreadName("CGO_LOAD");
}
*/
import "C"

import (
	"context"
	"runtime"
	"sync"

	"github.com/milvus-io/milvus/internal/querynodev2/segmentload/scheduler"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var (
	loadOnce sync.Once
	loadPool *scheduler.Pool
)

// GetLoadPool returns the shared execution pool. Closing a scheduler leaves it alive.
func GetLoadPool() *scheduler.Pool {
	loadOnce.Do(func() {
		pt := paramtable.Get()
		workers := &pt.QueryNodeCfg.LoadPoolSize
		pool := scheduler.NewPool(workers.GetAsInt(), conc.WithPreHandler(func() {
			runtime.LockOSThread()
			C.setLoadThreadName()
		}))

		pt.WatchPoolSize(workers, "qn.loadpool", func(size int) {
			if size == pool.Cap() {
				return
			}
			if err := pool.Resize(size); err != nil {
				mlog.Warn(context.TODO(), "failed to resize LoadPool", mlog.Int("newSize", size), mlog.Err(err))
				return
			}
			mlog.Info(context.TODO(), "resized LoadPool", mlog.Int("newSize", size))
		})
		loadPool = pool
		mlog.Info(context.TODO(), "init loadPool done", mlog.Int("size", pool.Cap()))
	})
	return loadPool
}
