package cgo

/*
#cgo pkg-config: milvus_core

#include "future_notifier.h"
*/
import "C"

import "runtime/cgo"

// pushNotifierHandlesForTest queues all handles under one lock acquisition, so
// the dispatcher sees them as a single backlog.
func pushNotifierHandlesForTest(handles []cgo.Handle) {
	tokens := make([]C.uintptr_t, len(handles))
	for i, h := range handles {
		tokens[i] = C.uintptr_t(h)
	}
	C.milvus_future_notifier_push_batch_for_test(&tokens[0], C.int(len(tokens)))
}

func setNotifierFailAllocForTest(fail bool) {
	v := 0
	if fail {
		v = 1
	}
	C.milvus_future_notifier_set_fail_alloc_for_test(C.int(v))
}

func notifierCapForTest() int {
	return int(C.milvus_future_notifier_cap_for_test())
}
