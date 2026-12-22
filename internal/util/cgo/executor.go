package cgo

/*
#cgo pkg-config: milvus_core

#include "futures/future_c.h"
#include "segcore/segcore_init_c.h"
*/
import "C"

import "github.com/milvus-io/milvus/pkg/v3/util/paramtable"

func initExecutor() {
	pt := paramtable.Get()
	cfg := &pt.QueryNodeCfg
	// TODO: Report the effective native size so Go can account for failed resizes.
	pt.WatchPoolSize(&cfg.SearchPoolSize, "cgo.search", func(size int) {
		C.executor_set_search_thread_num(C.int(size))
		caller.resize(size)
	})
	pt.WatchPoolSize(&cfg.SearchPrefetchPoolSize, "cgo.prefetch", func(size int) {
		C.SegcoreSetPrefetchThreadPoolNum(C.uint32_t(size))
	})
	pt.WatchPoolSize(&cfg.LoadPoolSize, "cgo.load", func(size int) {
		C.executor_set_load_thread_num(C.int(size))
	})
}
