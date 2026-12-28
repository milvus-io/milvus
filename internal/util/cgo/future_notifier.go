package cgo

/*
#cgo pkg-config: milvus_core

#include "future_notifier.h"
*/
import "C"

import (
	"context"
	"os"
	"runtime/cgo"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// The future ready notifier replaces the C-to-Go `unlockMutex` callback that
// wakes goroutines blocked in blockUntilReady.
//
// With the callback, the C++ thread enters Go, borrows a P, readies the waiting
// goroutine into that P's runnext slot and returns to C. The P then stays
// attached to the C++ thread in syscall state with the woken goroutine still
// on it. When no other P is idle, wakep starts no spinning M, so the goroutine
// waits until sysmon retakes the P. On a quiet node sysmon sleeps 10ms between
// checks and needs two checks, so the wake-up costs 10-20ms.
//
// With the notifier, the C++ thread only pushes a token into a C queue and
// signals an fd. A dispatcher goroutine waits on the fd through the netpoller,
// which wakes it like any network read, and wakes the waiters from ordinary Go
// context.

const notifierDrainBatch = 1024

// notifierReady is set once the dispatcher is running.
var notifierReady atomic.Bool

// initFutureReadyNotifier starts the dispatcher. On failure the futures keep
// using the callback path.
func initFutureReadyNotifier(nodeID string) {
	f, err := openNotifierFile()
	if err != nil {
		mlog.Warn(context.TODO(), "cgo future ready notifier unavailable, fall back to callback", mlog.Err(err))
		return
	}
	go dispatchReadyNotifications(f, metrics.CGOFutureNotifyLatency.WithLabelValues(nodeID))
	notifierReady.Store(true)
	mlog.Info(context.TODO(), "cgo future ready notifier started")
}

func openNotifierFile() (*os.File, error) {
	fd, err := C.milvus_future_notifier_init()
	if fd < 0 {
		if err == nil {
			return nil, merr.WrapErrServiceInternalMsg("create notifier fd failed")
		}
		return nil, merr.Wrap(err, "create notifier fd")
	}
	f := os.NewFile(uintptr(fd), "cgo-future-ready-notifier")
	// The fd must be served by the netpoller. A blocking read would park the
	// dispatcher in a syscall and bring back the stranded-P problem.
	if err := f.SetReadDeadline(time.Time{}); err != nil {
		f.Close()
		C.milvus_future_notifier_close_write_end()
		return nil, merr.Wrap(err, "notifier fd is not pollable")
	}
	return f, nil
}

func dispatchReadyNotifications(f *os.File, latency prometheus.Observer) {
	buf := make([]byte, 64)
	tokens := make([]C.uintptr_t, notifierDrainBatch)
	enqueueNs := make([]C.int64_t, notifierDrainBatch)
	var nowNs C.int64_t
	for {
		if _, err := f.Read(buf); err != nil {
			// Waiters can only be woken from here, so carrying on would hang
			// every future forever.
			mlog.Fatal(context.TODO(), "cgo future ready notifier read failed", mlog.Err(err))
		}
		for {
			n := int(C.milvus_future_notifier_drain(&tokens[0], &enqueueNs[0], C.int(len(tokens)), &nowNs))
			for i := 0; i < n; i++ {
				wakeReadyWaiter(cgo.Handle(tokens[i]))
				latency.Observe(float64(nowNs-enqueueNs[i]) / 1e9)
			}
			if n < len(tokens) {
				break
			}
		}
	}
}

// milvusFutureNotifierWakeDirect wakes one waiter from the C thread that
// completed its future. The notifier only uses it when the C queue cannot grow
// for lack of memory, trading the stranded-P latency for not crashing.
//
//export milvusFutureNotifierWakeDirect
func milvusFutureNotifierWakeDirect(token C.uintptr_t) {
	wakeReadyWaiter(cgo.Handle(token))
}

func wakeReadyWaiter(h cgo.Handle) {
	ch := h.Value().(chan struct{})
	h.Delete()
	close(ch)
}

// useFutureReadyNotifier reports whether blockUntilReady should wait through
// the notifier instead of the callback.
func useFutureReadyNotifier() bool {
	return notifierReady.Load() &&
		paramtable.Get().CommonCfg.CGOFutureReadyNotifierEnabled.GetAsBool()
}

// registerReadyNotify registers a notifier waiter on the C future and returns
// a function that blocks until the dispatcher wakes it.
//
// It calls C directly instead of through the cgo caller limiter: the call
// only takes a C++ mutex and appends a callback, and it runs under the future
// state lock, which must not be held while queuing for the limiter.
func (f *futureImpl) registerReadyNotify() func() {
	ch := make(chan struct{})
	h := cgo.NewHandle(ch)
	if C.milvus_future_register_ready_notify(f.future, C.uintptr_t(h)) != 0 {
		h.Delete()
		return func() {}
	}
	return func() { <-ch }
}
