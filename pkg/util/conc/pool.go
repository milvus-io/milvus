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

package conc

import (
	"strconv"
	"sync"
	"time"

	ants "github.com/panjf2000/ants/v2"

	"github.com/milvus-io/milvus/pkg/v3/util/generic"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A goroutine pool
type Pool[T any] struct {
	inner       *ants.Pool
	opt         *poolOption
	reservation *poolReservation
}

// NewPool returns a goroutine pool.
// cap: the number of workers.
// This panic if provide any invalid option.
func NewPool[T any](cap int, opts ...PoolOption) *Pool[T] {
	opt := defaultPoolOption()
	for _, o := range opts {
		o(opt)
	}

	innerCap := cap
	var reservation *poolReservation
	if opt.reservation {
		if cap <= 0 || opt.preAlloc {
			panic(merr.WrapErrServiceInternalMsg("reservation pool requires positive capacity and no preallocation"))
		}
		reservation = &poolReservation{capacity: cap, changes: make(chan struct{})}
		reservation.available = sync.NewCond(&reservation.mu)
		innerCap = -1
	}
	pool, err := ants.NewPool(innerCap, opt.antsOptions()...)
	if err != nil {
		panic(err)
	}

	return &Pool[T]{
		inner:       pool,
		opt:         opt,
		reservation: reservation,
	}
}

// NewDefaultPool returns a pool with cap of the number of logical CPU,
// and pre-alloced goroutines.
func NewDefaultPool[T any]() *Pool[T] {
	return NewPool[T](hardware.GetCPUNum(), WithPreAlloc(true))
}

// Submit a task into the pool,
// executes it asynchronously.
// This will block if the pool has finite workers and no idle worker.
// NOTE: As now golang doesn't support the member method being generic, we use Future[any]
func (pool *Pool[T]) Submit(method func() (T, error)) *Future[T] {
	if pool.reservation != nil {
		return pool.submitReserved(method)
	}
	future, _ := pool.submit(method, nil)
	return future
}

func (pool *Pool[T]) submit(method func() (T, error), complete func()) (*Future[T], error) {
	future := newFuture[T]()
	err := pool.inner.Submit(func() {
		defer close(future.ch)
		if complete != nil {
			defer complete()
		}
		defer func() {
			if x := recover(); x != nil {
				future.err = merr.WrapErrServiceInternalMsg("panicked with error: %v", x)
				panic(x) // throw panic out
			}
		}()
		// execute pre handler
		if pool.opt.preHandler != nil {
			pool.opt.preHandler()
		}
		res, err := method()
		if err != nil {
			future.err = err
		}
		future.value = res
	})
	if err != nil {
		if complete != nil {
			complete()
		}
		future.err = err
		close(future.ch)
	}

	return future, err
}

// The number of workers
func (pool *Pool[T]) Cap() int {
	if r := pool.reservation; r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.capacity
	}
	return pool.inner.Cap()
}

// Running reports live ants workers, or started tasks for reservation pools.
func (pool *Pool[T]) Running() int {
	if r := pool.reservation; r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.running
	}
	return pool.inner.Running()
}

// Free reports unused worker capacity. Reservation pools also exclude unstarted slots.
func (pool *Pool[T]) Free() int {
	if r := pool.reservation; r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.closed {
			return 0
		}
		return max(0, r.capacity-r.running-r.reserved)
	}
	return pool.inner.Free()
}

// Waiting returns the number of tasks waiting to be executed
func (pool *Pool[T]) Waiting() int {
	if r := pool.reservation; r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.waiting
	}
	return pool.inner.Waiting()
}

func (pool *Pool[T]) IsClosed() bool {
	if r := pool.reservation; r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.closed
	}
	return pool.inner.IsClosed()
}

func (pool *Pool[T]) Release() {
	if r := pool.reservation; r != nil {
		if !r.close() {
			return
		}
	}
	pool.inner.Release()
}

func (pool *Pool[T]) ReleaseTimeout(timeout time.Duration) error {
	if pool.reservation != nil {
		return pool.releaseReservedTimeout(timeout)
	}
	return pool.inner.ReleaseTimeout(timeout)
}

func (pool *Pool[T]) Resize(size int) error {
	if pool.opt.preAlloc {
		return merr.WrapErrServiceInternal("cannot resize pre-alloc pool")
	}
	if size <= 0 {
		return merr.WrapErrParameterInvalid("positive size", strconv.FormatInt(int64(size), 10))
	}
	if r := pool.reservation; r != nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.closed {
			return ants.ErrPoolClosed
		}
		r.capacity = size
		r.available.Broadcast()
		r.notifyLocked()
		return nil
	}
	pool.inner.Tune(size)
	return nil
}

// WarmupPool do warm up logic for each goroutine in pool
func WarmupPool[T any](pool *Pool[T], warmup func()) {
	cap := pool.Cap()
	ch := make(chan struct{})
	wg := sync.WaitGroup{}
	wg.Add(cap)
	for i := 0; i < cap; i++ {
		pool.Submit(func() (T, error) {
			warmup()
			wg.Done()
			<-ch
			return generic.Zero[T](), nil
		})
	}
	wg.Wait()
	close(ch)
}
