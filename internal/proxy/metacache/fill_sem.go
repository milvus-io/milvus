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

package metacache

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// fillSemaphore bounds concurrent cache-miss fill RPCs while allowing the limit
// (proxy.metaCache.maxConcurrentFills) to be dynamically reconfigured at runtime.
type fillSemaphore struct {
	mu       sync.Mutex
	inflight int64
	waiters  []chan struct{}
}

func (s *fillSemaphore) acquire(ctx context.Context, limit int64) error {
	if limit <= 0 {
		limit = 64
	}

	s.mu.Lock()
	if s.inflight < limit && len(s.waiters) == 0 {
		s.inflight++
		s.mu.Unlock()
		metrics.ProxyMetaCacheFillInflight.WithLabelValues(paramtable.GetStringNodeID()).Inc()
		return nil
	}

	// Fast-fail if the context is already done before queueing.
	if err := ctx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}

	ch := make(chan struct{})
	s.waiters = append(s.waiters, ch)
	s.mu.Unlock()

	metrics.ProxyMetaCacheFillThrottledTotal.WithLabelValues(paramtable.GetStringNodeID()).Inc()

	select {
	case <-ch:
		metrics.ProxyMetaCacheFillInflight.WithLabelValues(paramtable.GetStringNodeID()).Inc()
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		select {
		case <-ch:
			// A concurrent release already handed us an inflight slot; return it
			// without touching the inflight gauge because we never incremented it.
			s.releaseSlotLocked(limit)
		default:
			for i, w := range s.waiters {
				if w == ch {
					copy(s.waiters[i:], s.waiters[i+1:])
					s.waiters[len(s.waiters)-1] = nil
					s.waiters = s.waiters[:len(s.waiters)-1]
					break
				}
			}
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *fillSemaphore) release(limit int64) {
	if limit <= 0 {
		limit = 64
	}
	metrics.ProxyMetaCacheFillInflight.WithLabelValues(paramtable.GetStringNodeID()).Dec()
	s.mu.Lock()
	s.releaseSlotLocked(limit)
	s.mu.Unlock()
}

func (s *fillSemaphore) releaseSlotLocked(limit int64) {
	s.inflight--
	for s.inflight < limit && len(s.waiters) > 0 {
		w := s.waiters[0]
		s.waiters[0] = nil
		s.waiters = s.waiters[1:]
		s.inflight++
		close(w)
	}
	if len(s.waiters) == 0 {
		s.waiters = nil
	}
}
