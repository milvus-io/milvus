package cgo

/*
#cgo pkg-config: milvus_core

#include "futures/future_c.h"
#include "segcore/segcore_init_c.h"
*/
import "C"

import (
	"context"
	"math"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// initExecutor initialize underlying cgo thread pools.
func initExecutor() {
	pt := paramtable.Get()

	// Initialize search executor pool.
	searchPoolSize := int(math.Ceil(pt.QueryNodeCfg.MaxReadConcurrency.GetAsFloat() * pt.QueryNodeCfg.CGOPoolSizeRatio.GetAsFloat()))
	setSearchThreadNum(searchPoolSize)

	resetSearchThreadNum := func(evt *config.Event) {
		if evt.HasUpdated {
			pt := paramtable.Get()
			newSize := int(math.Ceil(pt.QueryNodeCfg.MaxReadConcurrency.GetAsFloat() * pt.QueryNodeCfg.CGOPoolSizeRatio.GetAsFloat()))
			mlog.Info(context.TODO(), "reset cgo search thread num", mlog.Int("thread_num", newSize))
			setSearchThreadNum(newSize)
		}
	}
	pt.Watch(pt.QueryNodeCfg.MaxReadConcurrency.Key, config.NewHandler("cgo.search."+pt.QueryNodeCfg.MaxReadConcurrency.Key, resetSearchThreadNum))
	pt.Watch(pt.QueryNodeCfg.CGOPoolSizeRatio.Key, config.NewHandler("cgo.search."+pt.QueryNodeCfg.CGOPoolSizeRatio.Key, resetSearchThreadNum))

	// Subscribe before applying the initial size so a concurrent update cannot be lost.
	var loadMu sync.Mutex
	syncLoadSize := func() {
		loadMu.Lock()
		defer loadMu.Unlock()
		// TODO: Report the effective native size so Go can account for failed resizes.
		C.executor_set_load_thread_num(C.int(pt.LoadPoolSize()))
	}
	handler := config.NewHandler("cgo.load", func(evt *config.Event) {
		if evt.HasUpdated {
			syncLoadSize()
		}
	})
	pt.Watch(pt.CommonCfg.MiddlePriorityThreadCoreCoefficient.Key, handler)
	pt.Watch(pt.QueryNodeCfg.LoadPoolSizeRatio.Key, handler)
	syncLoadSize()
}

func setSearchThreadNum(size int) {
	if size <= 0 {
		size = 1
	}
	C.executor_set_search_thread_num(C.int(size))
	C.SegcoreSetPrefetchThreadPoolNum(C.uint32_t(size))
}
