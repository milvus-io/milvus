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

package scheduler

import (
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Pool shares the node's execution limit across physical load schedulers.
// Only the scheduler can submit work, after acquiring capacity for admission.
type Pool struct {
	workers *conc.Pool[any]

	mu      sync.Mutex
	limit   int
	inUse   int // Slots held from admission through worker cleanup.
	changed chan struct{}
}

func NewPool(limit int, opts ...conc.PoolOption) *Pool {
	if limit <= 0 {
		panic(merr.WrapErrServiceInternalMsg("load concurrency must be positive"))
	}
	// The scheduler handles worker startup failures through the submission future.
	opts = append([]conc.PoolOption{conc.WithConcealPanic(true)}, opts...)
	// A finished ants worker may not yet be idle. Enforce the limit here so
	// dispatch never blocks waiting for ants to recycle that worker.
	return &Pool{workers: conc.NewPool[any](-1, opts...), limit: limit}
}

func (p *Pool) Cap() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.limit
}

// Running counts live ants workers, including idle workers, like the other QueryNode pools.
func (p *Pool) Running() int { return p.workers.Running() }

// Pending plans wait in the scheduler's priority queue.
func (p *Pool) Waiting() int   { return p.workers.Waiting() }
func (p *Pool) IsClosed() bool { return p.workers.IsClosed() }

func (p *Pool) Resize(limit int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if limit <= 0 || p.IsClosed() {
		return merr.WrapErrServiceInternalMsg("cannot resize load pool to %d (closed=%t)", limit, p.IsClosed())
	}
	p.limit = limit
	p.notifyLocked()
	return nil
}

func (p *Pool) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.workers.Release()
	p.notifyLocked()
}

// Recheck capacity and subscribe under one lock so a release cannot be missed.
// A nil channel means dispatch should retry immediately.
func (p *Pool) changes(waitForSlot bool) <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.IsClosed() || (waitForSlot && p.inUse < p.limit) {
		return nil
	}
	if p.changed == nil {
		p.changed = make(chan struct{})
	}
	return p.changed
}

func (p *Pool) notifyLocked() {
	if p.changed != nil {
		close(p.changed)
		p.changed = nil
	}
}

func (p *Pool) tryAcquire() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.IsClosed() || p.inUse >= p.limit {
		return false
	}
	p.inUse++
	return true
}

func (p *Pool) start(fn func() (any, error)) *conc.Future[any] {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.workers.Submit(fn)
}

func (p *Pool) releaseSlot() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inUse--
	p.notifyLocked()
}
