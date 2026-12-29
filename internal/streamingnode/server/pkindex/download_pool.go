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

package pkindex

import (
	"context"
	"runtime"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

const (
	minDownloadConcurrency = 8
	maxDownloadConcurrency = 64
)

var errDownloadPoolClosed = errors.Mark(errors.New("primary key index download pool closed"), pkroot.ErrUnavailable)

// defaultDownloadConcurrency returns clamp(4 * GOMAXPROCS, 8, 64).
func defaultDownloadConcurrency() int {
	return clampDownloadConcurrency(4 * runtime.GOMAXPROCS(0))
}

func clampDownloadConcurrency(n int) int {
	if n < minDownloadConcurrency {
		return minDownloadConcurrency
	}
	if n > maxDownloadConcurrency {
		return maxDownloadConcurrency
	}
	return n
}

// downloadPool bounds concurrent SST downloads across all vchannels of a
// streaming node. Slot acquisition respects context cancellation and pool
// closure; Close waits for all in-flight tasks before releasing workers.
type downloadPool struct {
	limit    int
	sem      chan struct{}
	pool     *conc.Pool[struct{}]
	closedCh chan struct{}

	mu     sync.RWMutex
	closed bool
	wg     sync.WaitGroup
}

func newDownloadPool(limit int) *downloadPool {
	if limit <= 0 {
		limit = defaultDownloadConcurrency()
	}
	return &downloadPool{
		limit:    limit,
		sem:      make(chan struct{}, limit),
		pool:     conc.NewPool[struct{}](limit, conc.WithPreAlloc(false)),
		closedCh: make(chan struct{}),
	}
}

func (p *downloadPool) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-p.closedCh:
		return errDownloadPoolClosed
	default:
	}
	select {
	case p.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closedCh:
		return errDownloadPoolClosed
	}
}

func (p *downloadPool) acquireWithTimeout(ctx context.Context, timeout time.Duration) error {
	if timeout <= 0 {
		return p.acquire(ctx)
	}
	acqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return p.acquire(acqCtx)
}

func (p *downloadPool) release() {
	<-p.sem
}

// run executes fn(runCtx, i) for i in [0, n), bounded by the node-level pool
// capacity. When acquireTimeout > 0, each slot acquisition is bounded by it so
// callers with per-SST timeouts (such as periodic manifest refresh) do not wait
// indefinitely behind stalled downloads on other pchannels. The first error
// cancels runCtx for remaining sibling tasks. run always waits for all launched
// tasks to finish before returning.
func (p *downloadPool) run(ctx context.Context, n int, acquireTimeout time.Duration, fn func(ctx context.Context, i int) error) error {
	if n <= 0 {
		return nil
	}
	if n == 1 {
		if err := p.acquireWithTimeout(ctx, acquireTimeout); err != nil {
			return err
		}
		defer p.release()
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			return errDownloadPoolClosed
		}
		p.wg.Add(1)
		p.mu.RUnlock()
		defer p.wg.Done()
		return fn(ctx, 0)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		callWG   sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	for i := 0; i < n; i++ {
		if err := p.acquireWithTimeout(runCtx, acquireTimeout); err != nil {
			recordErr(err)
			break
		}
		if err := runCtx.Err(); err != nil {
			p.release()
			recordErr(err)
			break
		}
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			p.release()
			recordErr(errDownloadPoolClosed)
			break
		}
		p.wg.Add(1)
		callWG.Add(1)
		idx := i
		p.pool.Submit(func() (struct{}, error) {
			defer p.wg.Done()
			defer callWG.Done()
			defer p.release()
			if err := fn(runCtx, idx); err != nil {
				recordErr(err)
			}
			return struct{}{}, nil
		})
		p.mu.RUnlock()
	}
	callWG.Wait()
	return firstErr
}

// close stops accepting new downloads, waits for in-flight downloads to drain,
// and releases the underlying worker pool. Calling close more than once is safe.
func (p *downloadPool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closedCh)
	p.mu.Unlock()

	p.wg.Wait()
	p.pool.Release()
}
