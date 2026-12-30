package cgo

/*
#cgo pkg-config: milvus_core

#include "futures/future_c.h"
#include <stdlib.h>

extern void unlockMutex(void*);

static inline void unlockMutexOnC(CLockedGoMutex* m) {
    unlockMutex((void*)(m));
}

static inline void future_go_register_ready_callback(CFuture* f, CLockedGoMutex* m) {
	future_register_ready_callback(f, unlockMutexOnC, m);
}
*/
import "C"

import (
	"context"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"

	_ "github.com/milvus-io/milvus/internal/util/cgo/logging"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var activeFutures prometheus.Gauge

var initCGO = sync.OnceFunc(func() {
	nodeID := paramtable.GetStringNodeID()
	initCaller(nodeID)
	initExecutor()
	initFutureReadyNotifier(nodeID)
	activeFutures = metrics.ActiveFutureTotal.WithLabelValues(nodeID)
})

// Would put this in futures.go but for the documented issue with
// exports and functions in preamble
// (https://code.google.com/p/go-wiki/wiki/cgo#Global_functions)
//
//export unlockMutex
func unlockMutex(p unsafe.Pointer) {
	m := (*sync.Mutex)(p)
	m.Unlock()
}

type Future interface {
	// Context return the context of the future.
	Context() context.Context

	// BlockUntilReady block until the future is ready or canceled.
	// caller can call this method multiple times in different concurrent unit.
	BlockUntilReady()

	// BlockAndLeakyGet block until the future is ready or canceled, and return the leaky result.
	//   Caller should only call once for BlockAndLeakyGet, otherwise a merr.ErrServiceInternal (future is already consumed) will be returned.
	//   Caller will get the merr.ErrSegcoreCancel or merr.ErrSegcoreTimeout respectively if the future is canceled or timeout.
	//   Caller will get other error if the underlying cgo function throws, otherwise caller will get result.
	//   Caller should free the result after used (defined by caller), otherwise the memory of result is leaked.
	BlockAndLeakyGet() (unsafe.Pointer, error)

	// Release the resource of the future.
	// !!! Release is not concurrent safe with other methods.
	// It should be called only once after all method of future is returned.
	Release()
}

type (
	CFuturePtr       unsafe.Pointer
	CGOAsyncFunction = func() CFuturePtr
)

// Async is a helper function to call a C async function that returns a future.
func Async(ctx context.Context, f CGOAsyncFunction, opts ...Opt) Future {
	initCGO()

	options := getDefaultOpt()
	// apply options.
	for _, opt := range opts {
		opt(options)
	}

	// create a future for caller to use.
	var cFuturePtr *C.CFuture
	getCGOCaller().call(options.name, func() {
		cFuturePtr = (*C.CFuture)(f())
	})
	if cFuturePtr == nil {
		return newNilCFuture(ctx)
	}

	ctx, cancel := context.WithCancel(ctx)
	future := &futureImpl{
		closure:   f,
		ctx:       ctx,
		ctxCancel: cancel,
		future:    cFuturePtr,
		opts:      options,
		state:     newFutureState(),
	}

	activeFutures.Inc()
	future.stopCancel = context.AfterFunc(ctx, func() {
		future.cancel(ctx.Err())
		activeFutures.Dec()
	})
	return future
}

type futureImpl struct {
	ctx        context.Context
	ctxCancel  context.CancelFunc
	stopCancel func() bool
	future     *C.CFuture
	closure    CGOAsyncFunction
	opts       *options
	state      futureState
}

// Context return the context of the future.
func (f *futureImpl) Context() context.Context {
	return f.ctx
}

// BlockUntilReady block until the future is ready or canceled.
func (f *futureImpl) BlockUntilReady() {
	f.blockUntilReady()
}

// BlockAndLeakyGet block until the future is ready or canceled, and return the leaky result.
func (f *futureImpl) BlockAndLeakyGet() (unsafe.Pointer, error) {
	f.blockUntilReady()

	guard := f.state.LockForConsume()
	if guard == nil {
		// Double-consume is a caller-code lifecycle bug, never user input.
		return nil, merr.WrapErrServiceInternalMsg("future is already consumed")
	}
	defer guard.Unlock()

	var ptr unsafe.Pointer
	var status C.CStatus
	getCGOCaller().call("future_leak_and_get", func() {
		status = C.future_leak_and_get(f.future, &ptr)
	})
	err := ConsumeCStatusIntoError(&status)

	if errors.Is(err, merr.ErrSegcoreFollyCancel) {
		// mark the error with context error.
		return nil, errors.Mark(err, f.ctx.Err())
	}
	return ptr, err
}

// Release the resource of the future.
func (f *futureImpl) Release() {
	// block until ready to release the future.
	f.blockUntilReady()

	guard := f.state.LockForRelease()
	if guard == nil {
		return
	}
	defer guard.Unlock()

	// release the future.
	getCGOCaller().call("future_destroy", func() {
		C.future_destroy(f.future)
	})
}

// cancel the future with error.
func (f *futureImpl) cancel(err error) {
	// only unready future can be canceled.
	guard := f.state.LockForCancel()
	if guard == nil {
		return
	}
	defer guard.Unlock()

	if errors.IsAny(err, context.DeadlineExceeded, context.Canceled) {
		getCGOCaller().call("future_cancel", func() {
			C.future_cancel(f.future)
		})
		return
	}
	panic("unreachable: invalid cancel error type")
}

// blockUntilReady block until the future is ready or canceled.
func (f *futureImpl) blockUntilReady() {
	var wait func()
	// Register under the state lock: once another caller sees the future
	// ready, it may Release it, and registering on a destroyed C future is a
	// use-after-free. The registration is a short non-blocking C call, so the
	// lock (also taken by the cancellation callback) is held only briefly.
	if !f.state.RunIfUnready(func() { wait = f.registerReadyWaiter() }) {
		// only unready future should be block until ready.
		return
	}
	wait()

	// A callback already in flight checks this state before using the C future.
	f.state.IntoReady()
	// Only the waiter that stops the callback owns the decrement. Otherwise
	// the callback or another waiter handles it.
	if f.stopCancel() {
		activeFutures.Dec()
	}
	f.ctxCancel()
}

// registerReadyWaiter registers a waiter on the C future and returns a
// function that blocks until the future is ready.
func (f *futureImpl) registerReadyWaiter() func() {
	if useFutureReadyNotifier() {
		return f.registerReadyNotify()
	}
	// Direct call for the same reason as registerReadyNotify: it runs under
	// the state lock and does not block.
	mu := &sync.Mutex{}
	mu.Lock()
	C.future_go_register_ready_callback(f.future, (*C.CLockedGoMutex)(unsafe.Pointer(mu)))
	return mu.Lock
}

type nilCFuture struct {
	ctx      context.Context
	consumed atomic.Bool
}

func newNilCFuture(parent context.Context) Future {
	ctx, cancel := context.WithCancel(parent)
	cancel()
	return &nilCFuture{ctx: ctx}
}

func (f *nilCFuture) Context() context.Context {
	return f.ctx
}

func (f *nilCFuture) BlockUntilReady() {}

func (f *nilCFuture) cancel(error) {}

func (f *nilCFuture) BlockAndLeakyGet() (unsafe.Pointer, error) {
	if !f.consumed.CompareAndSwap(false, true) {
		return nil, merr.WrapErrServiceInternalMsg("future is already consumed")
	}
	return nil, merr.SegcoreError(int32(merr.CodeMemAllocateFailed), "nil CFuture returned by CGO")
}

func (f *nilCFuture) Release() {}
