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
	"sync"
	"time"

	ants "github.com/panjf2000/ants/v2"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The gate, rather than ants worker availability, bounds reserved and running
// work. An unlimited inner pool avoids waiting for a just-finished worker to recycle.
type poolReservation struct {
	mu        sync.Mutex
	capacity  int
	reserved  int
	running   int
	waiting   int
	closed    bool
	changes   chan struct{}
	available *sync.Cond
}

func (r *poolReservation) notifyLocked() {
	close(r.changes)
	r.changes = make(chan struct{})
}

func (r *poolReservation) close() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.closed = true
	r.available.Broadcast()
	r.reserved = 0 // Unstarted slots are revoked; Start must recheck closed.
	r.notifyLocked()
	return true
}

// PoolSlot reserves capacity until Start or Release. Only the first call wins.
// Closing the pool revokes unstarted slots without waiting for their owners.
type PoolSlot[T any] struct {
	pool     *Pool[T]
	consumed *bool // Protected by pool.reservation.mu.
}

// TryAcquireSlot never waits for capacity. It returns false for a closed/full
// pool or when WithReservation was not enabled.
func (pool *Pool[T]) TryAcquireSlot() (*PoolSlot[T], bool) {
	r := pool.reservation
	if r == nil {
		return nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.running+r.reserved >= r.capacity {
		return nil, false
	}
	r.reserved++
	return &PoolSlot[T]{pool: pool, consumed: new(bool)}, true
}

// Changes returns a broadcast snapshot, closed on completion, slot release,
// resize or pool closure. Capture it before checking capacity to avoid missed
// wakeups, and check IsClosed before waiting. Pools without reservations return nil.
func (pool *Pool[T]) Changes() <-chan struct{} {
	r := pool.reservation
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changes
}

// Start consumes a slot and submits without waiting for worker capacity.
// A non-nil error means no handoff occurred; execution errors are in the Future.
func (slot *PoolSlot[T]) Start(method func() (T, error)) (*Future[T], error) {
	pool := slot.pool
	r := pool.reservation
	r.mu.Lock()
	if *slot.consumed || r.closed {
		*slot.consumed = true
		closed := r.closed
		r.mu.Unlock()
		future := newFuture[T]()
		if closed {
			future.err = ants.ErrPoolClosed
		} else {
			future.err = merr.WrapErrServiceInternalMsg("pool slot already consumed")
		}
		close(future.ch)
		return future, future.err
	}
	*slot.consumed = true
	r.reserved--
	return pool.startLocked(method)
}

// startLocked consumes one available worker and drops the reservation lock.
func (pool *Pool[T]) startLocked(method func() (T, error)) (*Future[T], error) {
	r := pool.reservation
	r.running++
	r.mu.Unlock()
	return pool.submit(method, func() {
		r.mu.Lock()
		r.running--
		r.available.Signal()
		r.notifyLocked()
		r.mu.Unlock()
	})
}

// Release gives back an unstarted slot. A started task retains its capacity
// until completion, including when it panics.
func (slot *PoolSlot[T]) Release() {
	r := slot.pool.reservation
	r.mu.Lock()
	defer r.mu.Unlock()
	if *slot.consumed {
		return
	}
	*slot.consumed = true
	if !r.closed {
		r.reserved--
		r.available.Signal()
	}
	r.notifyLocked()
}

func (pool *Pool[T]) submitReserved(method func() (T, error)) *Future[T] {
	r := pool.reservation
	r.mu.Lock()
	for !r.closed && r.running+r.reserved >= r.capacity {
		if pool.opt.nonBlocking {
			r.mu.Unlock()
			future := newFuture[T]()
			future.err = ants.ErrPoolOverload
			close(future.ch)
			return future
		}
		r.waiting++
		r.available.Wait()
		r.waiting--
	}
	if r.closed {
		r.mu.Unlock()
		future := newFuture[T]()
		future.err = ants.ErrPoolClosed
		close(future.ch)
		return future
	}
	future, _ := pool.startLocked(method)
	return future
}

func (pool *Pool[T]) releaseReservedTimeout(timeout time.Duration) error {
	r := pool.reservation
	if !r.close() {
		return ants.ErrPoolClosed
	}
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		r.mu.Lock()
		running := r.running
		changes := r.changes
		r.mu.Unlock()
		if running == 0 {
			return pool.inner.ReleaseTimeout(time.Until(deadline))
		}
		select {
		case <-changes:
		case <-timer.C:
			pool.inner.Release()
			return ants.ErrTimeout
		}
	}
}
