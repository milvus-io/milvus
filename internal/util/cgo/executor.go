package cgo

/*
#cgo pkg-config: milvus_core

#include "futures/future_c.h"
#include "segcore/segcore_init_c.h"
*/
import "C"

import (
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func initExecutor() {
	cfg := &paramtable.Get().QueryNodeCfg
	watchExecutorSize(&cfg.SearchPoolSize, func(size int) {
		C.executor_set_search_thread_num(C.int(size))
		caller.resize(size)
	})
	watchExecutorSize(&cfg.SearchPrefetchPoolSize, func(size int) {
		C.SegcoreSetPrefetchThreadPoolNum(C.uint32_t(size))
	})
	watchExecutorSize(&cfg.LoadPoolSize, func(size int) {
		C.executor_set_load_thread_num(C.int(size))
	})
}

// Subscribe before the first read and serialize resizes so an older value cannot win.
func watchExecutorSize(item *paramtable.ParamItem, resize func(int)) {
	var mu sync.Mutex
	apply := func() {
		mu.Lock()
		defer mu.Unlock()
		// TODO: Report the effective native size so Go can account for failed resizes.
		resize(item.GetAsInt())
	}
	paramtable.Get().Watch(item.Key, config.NewHandler("cgo."+item.Key, func(evt *config.Event) {
		if evt.HasUpdated {
			apply()
		}
	}))
	apply()
}
