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

package segcore

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestCancellationGuard_Creation(t *testing.T) {
	ctx := context.Background()
	guard := NewCancellationGuard(ctx)

	assert.NotNil(t, guard)
	assert.NotNil(t, guard.Source())

	guard.Close()
}

func TestCancellationGuard_SourceNotNil(t *testing.T) {
	ctx := context.Background()
	guard := NewCancellationGuard(ctx)
	defer guard.Close()

	// Source should return a non-nil pointer
	source := guard.Source()
	assert.NotNil(t, source)
}

func TestCancellationGuard_CloseIsIdempotent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Sequential repeated Close calls must not panic or double-free.
	sequentialGuard := NewCancellationGuard(ctx)
	sequentialGuard.Close()
	sequentialGuard.Close()

	// Concurrent goroutines racing on the initial Close must serialize cleanly
	// and release the underlying C handle exactly once.
	concurrentGuard := NewCancellationGuard(ctx)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			concurrentGuard.Close()
		}()
	}
	close(start)
	wg.Wait()
	concurrentGuard.Close()
}

func TestCancellationGuard_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	guard := NewCancellationGuard(ctx)

	// Cancel the context
	cancel()

	// Give the goroutine time to process the cancellation
	time.Sleep(10 * time.Millisecond)

	// Close should still work properly after context cancellation
	guard.Close()
}

func TestCancellationGuard_CloseBeforeContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	guard := NewCancellationGuard(ctx)

	// Close the guard before context is canceled
	guard.Close()

	// Context cancel after guard close should not cause issues
	cancel()
}

func TestCancellationGuard_ConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	guard := NewCancellationGuard(ctx)

	var wg sync.WaitGroup
	// Multiple goroutines accessing Source() concurrently
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			source := guard.Source()
			assert.NotNil(t, source)
		}()
	}

	wg.Wait()
	guard.Close()
}

func TestCancellationGuard_WithTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	guard := NewCancellationGuard(ctx)

	// Wait for timeout to trigger
	time.Sleep(100 * time.Millisecond)

	// Close should still work properly after timeout
	guard.Close()
}

func TestCancellationGuard_ImmediateClose(t *testing.T) {
	ctx := context.Background()
	guard := NewCancellationGuard(ctx)

	// Immediately close after creation
	guard.Close()
}

func TestCancellationGuard_MultipleGuards(t *testing.T) {
	ctx := context.Background()

	// Create multiple guards from the same context
	guard1 := NewCancellationGuard(ctx)
	guard2 := NewCancellationGuard(ctx)
	guard3 := NewCancellationGuard(ctx)

	// Each guard should have its own source
	assert.NotNil(t, guard1.Source())
	assert.NotNil(t, guard2.Source())
	assert.NotNil(t, guard3.Source())

	// Close all guards
	guard1.Close()
	guard2.Close()
	guard3.Close()
}

func TestCancellationGuard_CancelledContext(t *testing.T) {
	// Create an already canceled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	guard := NewCancellationGuard(ctx)
	assert.NotNil(t, guard.Source())

	// Should still be able to close properly
	guard.Close()
}

func TestCancellationGuard_ConcurrentCancelAndClose(t *testing.T) {
	for i := 0; i < 500; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		guard := NewCancellationGuard(ctx)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			cancel()
		}()
		go func() {
			defer wg.Done()
			guard.Close()
		}()
		wg.Wait()
	}
}

func TestCancellationGuard_NoGoroutineSpawnOnUncanceledPath(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Warm up one guard and let runtime background goroutines settle.
	warmup := NewCancellationGuard(ctx)
	warmup.Close()
	runtime.GC()
	before := runtime.NumGoroutine()

	const numGuards = 64
	guards := make([]*CancellationGuard, numGuards)
	for i := 0; i < numGuards; i++ {
		guards[i] = NewCancellationGuard(ctx)
	}
	during := runtime.NumGoroutine()
	for _, g := range guards {
		g.Close()
	}

	// Unlike the previous per-guard watcher goroutine design (which added +64
	// live goroutines while guards were open), context.AfterFunc adds zero.
	assert.Less(t, during-before, numGuards/4)
}

func BenchmarkCancellationGuard(b *testing.B) {
	b.Run("Background", func(b *testing.B) {
		ctx := context.Background()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			g := NewCancellationGuard(ctx)
			g.Close()
		}
	})
	b.Run("WithCancel", func(b *testing.B) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			g := NewCancellationGuard(ctx)
			g.Close()
		}
	})
}
