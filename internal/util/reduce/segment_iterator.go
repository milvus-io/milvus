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

package reduce

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SegmentIterator adapts one segment-level native traversal as a leaf
// ReduceStream[T]. Recv calls must be serialized; Close may run concurrently
// and cancels and joins any in-flight Recv before calling closeFn and release
// in that exact order so segment handles outlive native iterator state.
type SegmentIterator[T any] struct {
	baseCtx context.Context
	next    func(context.Context) (T, error)
	closeFn func() error
	release func()

	mu        sync.Mutex
	closed    bool
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// NewSegmentIterator builds a leaf SegmentIterator[T]. baseCtx may be nil, in
// which case context.Background() is used (suitable when an iterator outlives
// a single RPC).
func NewSegmentIterator[T any](
	baseCtx context.Context,
	next func(context.Context) (T, error),
	closeFn func() error,
	release func(),
) *SegmentIterator[T] {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return &SegmentIterator[T]{
		baseCtx: baseCtx,
		next:    next,
		closeFn: closeFn,
		release: release,
	}
}

func (s *SegmentIterator[T]) Recv() (T, error) {
	var zero T
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return zero, context.Canceled
	}
	recvCtx, cancel := context.WithCancel(s.baseCtx)
	s.cancel = cancel
	s.wg.Add(1)
	s.mu.Unlock()

	defer func() {
		cancel()
		s.mu.Lock()
		s.cancel = nil
		s.mu.Unlock()
		s.wg.Done()
	}()

	return s.next(recvCtx)
}

func (s *SegmentIterator[T]) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		cancel := s.cancel
		s.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		s.wg.Wait()

		if s.closeFn != nil {
			s.closeErr = s.closeFn()
		}
		if s.release != nil {
			s.release()
		}
	})
	return s.closeErr
}

func (s *SegmentIterator[T]) Interrupt() (T, error) {
	var zero T
	return zero, merr.Wrap(merr.ErrServiceUnimplemented, "segment iterator interrupt is not implemented")
}
