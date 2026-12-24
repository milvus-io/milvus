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
	"container/heap"
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type testAdmission struct {
	release  func()
	inflight InflightHint
}

func (a *testAdmission) InflightAtAdmission() InflightHint { return a.inflight }

func (a *testAdmission) Release() InflightHint {
	if a.release != nil {
		a.release()
	}
	return InflightHint{}
}

type testPrepared struct {
	admit   func(context.Context) (Admission, bool, error)
	execute func(context.Context) error
	close   func()
}

func (p *testPrepared) Admit(ctx context.Context) (Admission, bool, error) {
	if p.admit != nil {
		return p.admit(ctx)
	}
	return nil, false, nil
}

func (p *testPrepared) Execute(ctx context.Context) error {
	if p.execute != nil {
		return p.execute(ctx)
	}
	return nil
}

func (p *testPrepared) Close() {
	if p.close != nil {
		p.close()
	}
}

func newTestScheduler(t *testing.T, workers, pending int) (*Scheduler, *Pool) {
	t.Helper()
	pool := NewPool(workers)
	s := New(pool, func() int { return pending })
	t.Cleanup(func() { s.Close(); pool.Release() })
	return s, pool
}

func submit(t *testing.T, s *Scheduler, priority int, p Prepared) (*Handle, <-chan error) {
	t.Helper()
	permit, ok := s.TryPrepare(context.Background())
	require.True(t, ok)
	permit.BeginPhysicalLoad()
	done := make(chan error, 1)
	handle, err := permit.Submit(priority, p, func(err error) { done <- err })
	require.NoError(t, err)
	return handle, done
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out")
		var zero T
		return zero
	}
}

func TestUnlimitedPendingCleanupDuringClose(t *testing.T) {
	s, pool := newTestScheduler(t, 1, -1)
	require.True(t, pool.tryAcquire())
	defer pool.releaseSlot()

	var closed atomic.Int32
	const count = 256
	for range count {
		submit(t, s, 0, &testPrepared{close: func() { closed.Add(1) }})
	}
	done := make(chan struct{})
	go func() { s.Close(); close(done) }()
	receive(t, done)
	require.EqualValues(t, count, closed.Load())
	require.Zero(t, s.pending)
}

func TestPreparationWindowNotifiesOneLiveWaiter(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	permit, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer permit.Release(nil)
	woke := make(chan int, 4)
	wait := s.OnPreparationAvailable(10, func() { woke <- 1 })
	selected := s.OnPreparationAvailable(0, func() { woke <- 2 })
	defer s.OnPreparationAvailable(0, func() { woke <- 3 }).Stop(false)
	wait.Stop(false)
	permit.Release(nil)
	require.Equal(t, 2, receive(t, woke))
	s.mu.Lock()
	waiters := s.waiters.Len()
	s.windowCheckAt = time.Now().Add(time.Hour)
	s.mu.Unlock()
	require.Equal(t, 1, waiters)

	// The permit returned between a failed TryPrepare and refreshing the wait.
	require.False(t, selected.Refresh(0, func() { woke <- 4 }))
	refreshed := s.OnPreparationAvailable(0, func() { woke <- 4 })
	require.NotNil(t, refreshed)
	require.Equal(t, 4, receive(t, woke))
	refreshed.Stop(true)
	require.Equal(t, 3, receive(t, woke))
}

func TestPreparationWindowPriorityAndFairness(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	held, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer func() { held.Release(nil) }()
	woke := make(chan int, 10)
	for id, priority := range []int32{-10, 10, 10, 10, 10, 10, 10, 10, 10, 20} {
		defer s.OnPreparationAvailable(priority, func() { woke <- id }).Stop(false)
	}
	for _, want := range []int{9, 1, 2, 3, 4, 5, 6, 7, 0, 8} {
		held.Release(nil)
		require.Equal(t, want, receive(t, woke))
		held, ok = s.TryPrepare(t.Context())
		require.True(t, ok)
	}
}

func TestPreparationWindowShrinkKeepsWaitersAsleep(t *testing.T) {
	pool := NewPool(1)
	defer pool.Release()
	var limit atomic.Int32
	limit.Store(2)
	s := New(pool, func() int { return int(limit.Load()) })
	defer s.Close()
	first, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer first.Release(nil)
	second, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer second.Release(nil)
	woke := make(chan struct{}, 1)
	defer s.OnPreparationAvailable(0, func() { woke <- struct{}{} }).Stop(false)
	limit.Store(1)
	first.Release(nil)
	s.mu.Lock()
	waiters := s.waiters.Len()
	s.mu.Unlock()
	require.Equal(t, 1, waiters)
	second.Release(nil)
	receive(t, woke)
}

func TestPreparationWindowIncreaseWakesWithoutRelease(t *testing.T) {
	pool := NewPool(1)
	defer pool.Release()
	var limit atomic.Int32
	limit.Store(1)
	s := New(pool, func() int { return int(limit.Load()) })
	defer s.Close()
	permit, ok := s.TryPrepare(t.Context())
	require.True(t, ok)
	defer permit.Release(nil)
	woke := make(chan struct{}, 1)
	defer s.OnPreparationAvailable(0, func() { woke <- struct{}{} }).Stop(false)
	limit.Store(2)
	receive(t, woke)
}

func TestPreparationWindowIncreaseDuringDispatch(t *testing.T) {
	pool := NewPool(1)
	defer pool.Release()
	var limit atomic.Int32
	limit.Store(2)
	s := New(pool, func() int { return int(limit.Load()) })
	defer s.Close()
	started, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	signal := sync.OnceFunc(func() { close(started) })
	second := make(chan struct{})
	defer close(second)
	submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
		signal()
		<-resume
		return nil, true, merr.WrapErrSegmentRequestResourceFailed("memory")
	}})
	receive(t, started)
	submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
		<-second
		return nil, false, nil
	}})
	woke := make(chan struct{}, 1)
	defer s.OnPreparationAvailable(0, func() { woke <- struct{}{} }).Stop(false)
	limit.Store(3)
	s.mu.Lock()
	s.windowCheckAt = time.Now()
	s.mu.Unlock()
	unblock()
	receive(t, woke)
}

func TestLifecycleOrderAndPreparationWindow(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	var order []string
	started := make(chan struct{})
	finish := make(chan struct{})
	released := make(chan struct{})
	permit, ok := s.TryPrepare(context.Background())
	require.True(t, ok)
	_, ok = s.TryPrepare(context.Background())
	require.False(t, ok)
	_, err := permit.Submit(0, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			order = append(order, "admit")
			return &testAdmission{release: func() { order = append(order, "release"); close(released) }}, false, nil
		},
		execute: func(context.Context) error { order = append(order, "execute"); close(started); <-finish; return nil },
		close:   func() { order = append(order, "close") },
	}, func(err error) { require.NoError(t, err); order = append(order, "complete") })
	require.NoError(t, err)
	receive(t, started)
	next, ok := s.TryPrepare(context.Background())
	require.True(t, ok, "running task must no longer occupy preparation window")
	next.Release(nil)
	close(finish)
	receive(t, released)
	s.Close()
	require.Equal(t, []string{"admit", "execute", "close", "complete", "release"}, order)
}

func TestPriorityUpdatesAndStableOrdering(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 8)
	require.True(t, pool.tryAcquire())
	var order []int
	var done []<-chan error
	makeTask := func(id, priority int) *Handle {
		h, d := submit(t, s, priority, &testPrepared{execute: func(context.Context) error { order = append(order, id); return nil }})
		done = append(done, d)
		return h
	}
	makeTask(1, 0)
	high := makeTask(2, -10)
	makeTask(3, 0)
	high.UpdatePriority(20)
	pool.releaseSlot()
	for _, d := range done {
		require.NoError(t, receive(t, d))
	}
	s.Close()
	require.Equal(t, []int{2, 1, 3}, order)
}

func TestOldestTaskGetsNinthDispatch(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 12)
	require.True(t, pool.tryAcquire())
	var order []int
	var done []<-chan error
	for i := 0; i < 11; i++ {
		id := i
		priority := 10
		if i == 0 {
			priority = -10
		}
		_, d := submit(t, s, priority, &testPrepared{execute: func(context.Context) error { order = append(order, id); return nil }})
		done = append(done, d)
	}
	pool.releaseSlot()
	for _, d := range done {
		require.NoError(t, receive(t, d))
	}
	s.Close()
	require.Equal(t, 0, order[8])
}

func TestReadyQueueAgeAcrossRetryAndPriorityUpdates(t *testing.T) {
	s := &Scheduler{retry: taskHeap{delayed: true}, sequence: 2}
	retry := &task{scheduler: s, sequence: 1}
	peer := &task{scheduler: s, sequence: 2}
	s.enqueueReadyLocked(peer)
	s.retryAdmissionLocked(retry, byteRefusal{merr.ErrSegmentRequestResourceFailed})
	later := &task{scheduler: s, sequence: 4, priority: 10}
	s.enqueueReadyLocked(later)
	s.retryInflightLocked(InflightHint{CheckBytes: true})
	require.Same(t, peer, s.ready.oldest.Peek())
	(&Handle{task: retry}).UpdatePriority(20)
	require.Same(t, retry, s.ready.tasks[0])
	require.Same(t, peer, s.ready.oldest.Peek())
	heap.Remove(&s.ready, peer.index)
	require.Same(t, retry, s.ready.oldest.Peek(), "retry age starts at refusal, before later arrivals")
	heap.Remove(&s.ready, retry.index)
	require.Same(t, later, s.ready.oldest.Peek())
	heap.Pop(&s.ready)
	require.Zero(t, s.ready.oldest.Len())
	for _, task := range []*task{peer, retry, later} {
		require.Equal(t, -1, task.ageIndex)
	}
}

func TestPriorityResetsAfterReadyQueueDrains(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 8)
	require.True(t, pool.tryAcquire())
	for i := 0; i < 7; i++ {
		submit(t, s, 0, &testPrepared{})
	}
	started, resume := make(chan struct{}), make(chan struct{})
	_, last := submit(t, s, 0, &testPrepared{execute: func(ctx context.Context) error {
		close(started)
		select {
		case <-resume:
		case <-ctx.Done():
		}
		return ctx.Err()
	}})
	pool.releaseSlot()
	receive(t, started)

	// Both tasks arrive after the ready queue emptied on the eighth dispatch.
	order := make(chan int, 2)
	for _, priority := range []int{-10, 10} {
		submit(t, s, priority, &testPrepared{execute: func(context.Context) error {
			order <- priority
			return nil
		}})
	}
	close(resume)
	require.NoError(t, receive(t, last))
	require.Equal(t, 10, receive(t, order))
	require.Equal(t, -10, receive(t, order))
}

func TestDispatchPromotesOverdueRetriesInBatches(t *testing.T) {
	pool := NewPool(1)
	defer pool.Release()
	require.True(t, pool.tryAcquire())
	defer pool.releaseSlot()
	s := &Scheduler{pool: pool, retry: taskHeap{delayed: true}}
	defer s.endPoolBlockedLocked(nil)

	// The last expired task should outrank all tasks in the first batch.
	for i := 0; i <= maxRetryPromotions; i++ {
		heap.Push(&s.retry, &task{state: delayed, sequence: uint64(i), priority: i})
	}
	require.True(t, s.dispatch())
	require.Equal(t, 1, s.retry.Len())
	require.Nil(t, s.poolBlocked)
	require.False(t, s.dispatch())
	require.Zero(t, s.retry.Len())
	require.Equal(t, maxRetryPromotions, s.ready.tasks[0].priority)
}

func TestCapacityRetryKeepsPlanAndSkipsBlockedTask(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 2)
	require.True(t, pool.tryAcquire())
	var attempts, closes atomic.Int32
	var order []string
	_, large := submit(t, s, 20, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			if attempts.Add(1) == 1 {
				return nil, true, merr.WrapErrSegmentRequestResourceFailed("memory")
			}
			return nil, false, nil
		},
		execute: func(context.Context) error { order = append(order, "large"); return nil },
		close:   func() { closes.Add(1) },
	})
	_, small := submit(t, s, 0, &testPrepared{execute: func(context.Context) error { order = append(order, "small"); return nil }})
	pool.releaseSlot()
	require.NoError(t, receive(t, small))
	require.NoError(t, receive(t, large))
	s.Close()
	require.EqualValues(t, 2, attempts.Load())
	require.EqualValues(t, 1, closes.Load())
	require.Equal(t, []string{"small", "large"}, order)
}

func TestWaitingCancellationCleanupDoesNotBlockDispatch(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 2)
	require.True(t, pool.tryAcquire())
	closing := make(chan struct{})
	finishClose := make(chan struct{})
	h, canceled := submit(t, s, 0, &testPrepared{close: func() { close(closing); <-finishClose }})
	h.Cancel()
	receive(t, closing)
	_, next := submit(t, s, 0, &testPrepared{})
	_, ok := s.TryPrepare(context.Background())
	require.False(t, ok, "cleanup still owns window")
	pool.releaseSlot()
	require.NoError(t, receive(t, next))
	close(finishClose)
	require.ErrorIs(t, receive(t, canceled), context.Canceled)
}

func TestAdmittedCancellationBypassesWaitingCleanup(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 3)
	admitting := make(chan struct{})
	released := make(chan struct{})
	h, done := submit(t, s, 0, &testPrepared{
		admit: func(ctx context.Context) (Admission, bool, error) {
			close(admitting)
			<-ctx.Done()
			return &testAdmission{release: func() { close(released) }}, false, nil
		},
		execute: func(context.Context) error { t.Error("canceled task executed"); return nil },
	})
	receive(t, admitting)
	defer h.Cancel()
	closing, resume := make(chan struct{}), make(chan struct{})
	defer close(resume)
	waiting, _ := submit(t, s, 0, &testPrepared{close: func() { close(closing); <-resume }})
	waiting.Cancel()
	receive(t, closing)
	_, next := submit(t, s, 0, &testPrepared{})

	h.Cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
	receive(t, released)
	require.NoError(t, receive(t, next))
}

func TestBlockedAdmissionDoesNotBlockCancellationOrRelease(t *testing.T) {
	s, _ := newTestScheduler(t, 2, 4)
	executing := make(chan struct{})
	finishFirst := make(chan struct{})
	firstReleased := make(chan struct{})
	_, first := submit(t, s, 0, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			return &testAdmission{release: func() { close(firstReleased) }}, false, nil
		},
		execute: func(context.Context) error { close(executing); <-finishFirst; return nil },
	})
	receive(t, executing)
	admitting := make(chan struct{})
	finishAdmit := make(chan struct{})
	var releases atomic.Int32
	second, secondDone := submit(t, s, 0, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			close(admitting)
			<-finishAdmit
			return &testAdmission{release: func() { releases.Add(1) }}, false, nil
		},
		execute: func(context.Context) error { t.Error("canceled task executed"); return nil },
	})
	receive(t, admitting)
	third, thirdDone := submit(t, s, -10, &testPrepared{})
	second.Cancel()
	third.UpdatePriority(20)
	close(finishFirst)
	require.NoError(t, receive(t, first))
	receive(t, firstReleased)
	close(finishAdmit)
	require.ErrorIs(t, receive(t, secondDone), context.Canceled)
	require.NoError(t, receive(t, thirdDone))
	s.Close()
	require.EqualValues(t, 1, releases.Load())
}

func TestRejectedPoolHandoffRollsBack(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 1)
	var releases, closes atomic.Int32
	_, done := submit(t, s, 0, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			pool.Release()
			return &testAdmission{release: func() { releases.Add(1) }}, false, nil
		},
		execute: func(context.Context) error { t.Error("rejected task executed"); return nil },
		close:   func() { closes.Add(1) },
	})
	require.Error(t, receive(t, done))
	s.Close()
	require.EqualValues(t, 1, releases.Load())
	require.EqualValues(t, 1, closes.Load())
}

func TestCloseJoinsPreparationRunningAndQueuedCleanup(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 3)
	started := make(chan struct{})
	finishExecution := make(chan struct{})
	_, runningDone := submit(t, s, 0, &testPrepared{execute: func(ctx context.Context) error { close(started); <-ctx.Done(); <-finishExecution; return ctx.Err() }})
	receive(t, started)
	_, queuedDone := submit(t, s, 0, &testPrepared{})
	permit, ok := s.TryPrepare(context.Background())
	require.True(t, ok)
	closed := make(chan struct{})
	go func() { s.Close(); close(closed) }()
	receive(t, permit.Context().Done())
	require.ErrorIs(t, receive(t, queuedDone), context.Canceled)
	close(finishExecution)
	require.ErrorIs(t, receive(t, runningDone), context.Canceled)
	select {
	case <-closed:
		t.Fatal("Close did not join preparing owner")
	default:
	}
	rejected := &testPrepared{close: func() { t.Error("unsuccessful Submit must not transfer ownership") }}
	_, err := permit.Submit(0, rejected, nil)
	require.Error(t, err)
	permit.Release(err)
	receive(t, closed)
	_, ok = s.TryPrepare(context.Background())
	require.False(t, ok)
}

func TestContextCancellationRemovesWaitingTask(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 1)
	require.True(t, pool.tryAcquire())
	defer pool.releaseSlot()
	ctx, cancel := context.WithCancel(context.Background())
	permit, ok := s.TryPrepare(ctx)
	require.True(t, ok)
	done := make(chan error, 1)
	_, err := permit.Submit(0, &testPrepared{}, func(err error) { done <- err })
	require.NoError(t, err)
	cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
}

func TestAdmissionExceptionDoesNotRetry(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	var attempts atomic.Int32
	failure := merr.WrapErrServiceInternalMsg("metadata error")
	_, done := submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) { attempts.Add(1); return nil, false, failure }})
	require.ErrorIs(t, receive(t, done), failure)
	s.Close()
	require.EqualValues(t, 1, attempts.Load())
}

func TestImmediateCompletionAndConcurrentHandleUpdates(t *testing.T) {
	s, _ := newTestScheduler(t, 4, 8)
	for i := 0; i < 100; i++ {
		handle, done := submit(t, s, 0, &testPrepared{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); handle.UpdatePriority(10) }()
		go func() { defer wg.Done(); handle.Cancel() }()
		receive(t, done)
		wg.Wait()
	}
	s.Close()
	s.mu.Lock()
	require.Empty(t, s.tasks)
	require.Zero(t, s.pending)
	s.mu.Unlock()
}

func TestPanicsStillCompleteAndDrain(t *testing.T) {
	for _, stage := range []string{"admit", "execute", "close", "complete", "release"} {
		t.Run(stage, func(t *testing.T) {
			s, _ := newTestScheduler(t, 1, 1)
			var released atomic.Int32
			p := &testPrepared{
				admit: func(context.Context) (Admission, bool, error) {
					if stage == "admit" {
						panic("admit")
					}
					return &testAdmission{release: func() {
						released.Add(1)
						if stage == "release" {
							panic("release")
						}
					}}, false, nil
				},
				execute: func(context.Context) error {
					if stage == "execute" {
						panic("execute")
					}
					return nil
				},
				close: func() {
					if stage == "close" {
						panic("close")
					}
				},
			}
			permit, ok := s.TryPrepare(context.Background())
			require.True(t, ok)
			completed := make(chan error, 1)
			_, err := permit.Submit(0, p, func(err error) {
				completed <- err
				if stage == "complete" {
					panic("complete")
				}
			})
			require.NoError(t, err)
			err = receive(t, completed)
			if stage == "admit" || stage == "execute" || stage == "close" {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			closed := make(chan struct{})
			go func() { s.Close(); close(closed) }()
			receive(t, closed)
			if stage != "admit" {
				require.EqualValues(t, 1, released.Load())
			}
		})
	}
}

func TestPreHandlerFailureKeepsWindowUntilCleanupAndJoins(t *testing.T) {
	preHandlerEntered := make(chan struct{})
	failPreHandler := make(chan struct{})
	pool := NewPool(1, conc.WithPreHandler(func() {
		close(preHandlerEntered)
		<-failPreHandler
		panic("worker initialization failed")
	}))
	defer pool.Release()
	s := New(pool, func() int { return 1 })
	cleanupEntered := make(chan struct{})
	finishCleanup := make(chan struct{})
	var closed, completed, released atomic.Int32
	permit, ok := s.TryPrepare(context.Background())
	require.True(t, ok)
	done := make(chan error, 1)
	handle, err := permit.Submit(0, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			return &testAdmission{release: func() { released.Add(1) }}, false, nil
		},
		execute: func(context.Context) error { t.Error("failed preHandler must not execute task"); return nil },
		close:   func() { closed.Add(1); close(cleanupEntered); <-finishCleanup },
	}, func(err error) { completed.Add(1); done <- err })
	require.NoError(t, err)
	receive(t, preHandlerEntered)
	_, ok = s.TryPrepare(context.Background())
	require.False(t, ok, "accepted task still owns window until execute starts")
	close(failPreHandler)
	receive(t, cleanupEntered)
	if pool.changes(true) == nil {
		t.Error("failed worker returned its slot before admission cleanup")
	}
	_, ok = s.TryPrepare(context.Background())
	require.False(t, ok, "failed-start cleanup must remain bounded")
	handle.Cancel()
	schedulerClosed := make(chan struct{})
	go func() { s.Close(); close(schedulerClosed) }()
	select {
	case <-schedulerClosed:
		t.Fatal("Close skipped failed-start cleanup")
	default:
	}
	close(finishCleanup)
	require.ErrorIs(t, receive(t, done), merr.ErrServiceInternal)
	receive(t, schedulerClosed)
	require.EqualValues(t, 1, closed.Load())
	require.EqualValues(t, 1, completed.Load())
	require.EqualValues(t, 1, released.Load())
	require.Zero(t, pool.inUse)
	s.mu.Lock()
	require.Zero(t, s.pending)
	require.Empty(t, s.tasks)
	s.mu.Unlock()
}

func TestPreHandlerGoexitStillCleansTask(t *testing.T) {
	pool := NewPool(1, conc.WithPreHandler(runtime.Goexit))
	defer pool.Release()
	s := New(pool, func() int { return 1 })
	var closed atomic.Int32
	_, done := submit(t, s, 0, &testPrepared{close: func() { closed.Add(1) }})
	require.ErrorIs(t, receive(t, done), merr.ErrServiceInternal)
	s.Close()
	require.EqualValues(t, 1, closed.Load())
	require.Zero(t, pool.inUse)
}

func TestCloseJoinsBlockedAdmissionAndRollsBack(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 1)
	entered := make(chan struct{})
	canceled := make(chan struct{})
	resume := make(chan struct{})
	var released atomic.Int32
	_, done := submit(t, s, 0, &testPrepared{admit: func(ctx context.Context) (Admission, bool, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-resume
		return &testAdmission{release: func() {
			if pool.changes(true) == nil {
				t.Error("canceled task returned its slot before admission release")
			}
			released.Add(1)
		}}, false, nil
	}})
	receive(t, entered)
	closed := make(chan struct{})
	go func() { s.Close(); close(closed) }()
	receive(t, canceled)
	select {
	case <-closed:
		t.Fatal("Close skipped outstanding admission")
	default:
	}
	close(resume)
	require.ErrorIs(t, receive(t, done), context.Canceled)
	receive(t, closed)
	require.EqualValues(t, 1, released.Load())
	require.Zero(t, pool.inUse)
}

func TestCancelDelayedTaskDoesNotRetry(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	var attempts atomic.Int32
	handle, done := submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
		attempts.Add(1)
		return nil, true, merr.WrapErrSegmentRequestResourceFailed("memory")
	}})
	require.Eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return handle.task.state == delayed }, time.Second, time.Millisecond)
	handle.UpdatePriority(20)
	handle.Cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
	s.Close()
	require.EqualValues(t, 1, attempts.Load())
}

func TestAdmissionRetriesReleasePreparationWindow(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	var calls, closes atomic.Int32
	refusal := merr.WrapErrSegmentRequestResourceFailed("memory")
	_, done := submit(t, s, 0, &testPrepared{
		admit: func(context.Context) (Admission, bool, error) { calls.Add(1); return nil, true, refusal },
		close: func() { closes.Add(1) },
	})
	require.ErrorIs(t, receive(t, done), refusal)
	require.EqualValues(t, maxPhysicalRefusals, calls.Load())
	require.EqualValues(t, 1, closes.Load())
	require.Eventually(t, func() bool {
		p, ok := s.TryPrepare(t.Context())
		if ok {
			p.Release(nil)
		}
		return ok
	}, time.Second, time.Millisecond)
}

func TestSlowRefusalsYieldToWaitingPeer(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 3)
	require.True(t, pool.tryAcquire())
	var attempts atomic.Int32
	for range 2 {
		submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
			attempts.Add(1)
			time.Sleep(150 * time.Millisecond)
			return nil, true, merr.WrapErrSegmentRequestResourceFailed("memory")
		}})
	}
	var before int32
	_, done := submit(t, s, 0, &testPrepared{execute: func(context.Context) error { before = attempts.Load(); return nil }})
	pool.releaseSlot()
	require.NoError(t, receive(t, done))
	require.EqualValues(t, 2, before)
}

func TestPriorityUpdateDuringAdmission(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h, done := submit(t, s, 1, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
		once.Do(func() { close(entered); <-resume })
		return nil, true, merr.WrapErrSegmentRequestResourceFailed("memory")
	}})
	receive(t, entered)
	h.UpdatePriority(12)
	close(resume)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return h.task.state == delayed && h.task.priority == 12
	}, time.Second, time.Millisecond)
	h.Cancel()
	require.ErrorIs(t, receive(t, done), context.Canceled)
}

type testOversizedRefusal struct {
	error
	idle chan struct{}
}

func (e testOversizedRefusal) StillOversized() bool           { return false }
func (e testOversizedRefusal) AdmissionIdle() <-chan struct{} { return e.idle }

func TestOversizedLoadDrainsBeforeOneAdmissionTurn(t *testing.T) {
	for _, mode := range []string{"admit", "cancel", "physical refusal", "shutdown", "limit raised"} {
		t.Run(mode, func(t *testing.T) {
			s, pool := newTestScheduler(t, 1, 3)
			idle := make(chan struct{})
			refusal := merr.WrapErrSegmentRequestResourceFailed("inflight")
			var calls atomic.Int32
			order := make(chan string, 3)
			h, done := submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
				if calls.Add(1) <= 2 {
					return nil, true, merr.Wrap(testOversizedRefusal{refusal, idle}, "admission")
				}
				order <- "oversized"
				if mode == "physical refusal" {
					return nil, false, refusal
				}
				return nil, false, nil
			}})
			require.Eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.exclusive == h.task }, time.Second, time.Millisecond)
			require.True(t, pool.tryAcquire())
			pool.releaseSlot()
			_, small := submit(t, s, 100, &testPrepared{execute: func(context.Context) error { order <- "small"; return nil }})
			select {
			case <-order:
				t.Fatal("dispatched during drain")
			case <-time.After(20 * time.Millisecond):
			}
			switch mode {
			case "shutdown":
				s.Close()
				require.ErrorIs(t, receive(t, done), context.Canceled)
				require.ErrorIs(t, receive(t, small), context.Canceled)
				return
			case "cancel":
				h.Cancel()
				require.ErrorIs(t, receive(t, done), context.Canceled)
			default:
				if mode != "limit raised" {
					close(idle)
				}
				require.Equal(t, "oversized", receive(t, order))
				if mode == "physical refusal" {
					require.ErrorIs(t, receive(t, done), refusal)
				} else {
					require.NoError(t, receive(t, done))
				}
			}
			require.NoError(t, receive(t, small))
			require.Equal(t, "small", receive(t, order))
		})
	}
}

func TestExecuteGoexitReportsFailure(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	_, done := submit(t, s, 0, &testPrepared{execute: func(context.Context) error {
		runtime.Goexit()
		return nil
	}})
	require.ErrorIs(t, receive(t, done), merr.ErrServiceInternal)
}

func TestDispatchUsesNewCapacityAfterPoolResize(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 2)
	started, release := make(chan struct{}), make(chan struct{})
	_, first := submit(t, s, 0, &testPrepared{execute: func(ctx context.Context) error {
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	receive(t, started)
	h, second := submit(t, s, 0, &testPrepared{})
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.poolBlocked != nil && h.task.state == waiting
	}, time.Second, time.Millisecond)
	require.NoError(t, pool.Resize(2))
	require.NoError(t, receive(t, second))
	close(release)
	require.NoError(t, receive(t, first))
}

type byteRefusal struct{ error }

func (byteRefusal) ByteLimited() bool { return true }

func (byteRefusal) CanRetryAfter(r InflightHint) bool {
	return r.CheckBytes && r.UsedBytes <= 3
}

type gpuRefusal struct{ error }

func (gpuRefusal) ByteLimited() bool { return false }

func (gpuRefusal) CanRetryAfter(r InflightHint) bool { return r.CheckGPU }

func TestRepeatedByteRefusalsLetCapacityAccumulate(t *testing.T) {
	pool := NewPool(3)
	defer pool.Release()
	s := &Scheduler{pool: pool, retry: taskHeap{delayed: true}}
	busy := merr.ErrSegmentRequestResourceFailed
	// A 97-byte load fits in a 100-byte budget once other loads use at most 3.
	var attempts []string
	large := &task{ctx: t.Context(), prepared: &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			attempts = append(attempts, "large")
			if len(attempts) <= 2 {
				return nil, true, merr.Wrap(byteRefusal{busy}, "inflight")
			}
			return nil, true, busy // The byte check passes, but physical admission fails.
		},
	}}
	small := &task{ctx: t.Context(), priority: 10, prepared: &testPrepared{
		admit: func(context.Context) (Admission, bool, error) {
			attempts = append(attempts, "small")
			return nil, true, busy
		},
	}}
	s.enqueueReadyLocked(large)
	require.True(t, s.dispatch())
	require.Nil(t, s.exclusive)
	large.retry.at = time.Time{} // Expire the first retry without sleeping.
	require.True(t, s.dispatch())
	large.retry.at = time.Now().Add(time.Hour)
	s.enqueueReadyLocked(small)
	s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 40})
	require.False(t, s.dispatch(), "a replacement small load would take the released bytes")
	s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 3})
	require.True(t, s.dispatch(), "the large load need not wait for zero")
	require.True(t, s.dispatch(), "physical refusal must resume dispatch")
	require.Equal(t, []string{"large", "large", "large", "small"}, attempts)
}

func TestGPUWaitBreaksConsecutiveByteRefusals(t *testing.T) {
	s := &Scheduler{retry: taskHeap{delayed: true}}
	waiter := &task{}
	bytes := byteRefusal{merr.ErrSegmentRequestResourceFailed}
	gpu := gpuRefusal{merr.ErrSegmentRequestResourceFailed}
	for _, err := range []error{bytes, gpu, gpu, bytes} {
		s.retryAdmissionLocked(waiter, err)
		require.Nil(t, s.exclusive)
		heap.Pop(&s.retry)
	}
}

type byteAdmission struct{}

func (*byteAdmission) InflightAtAdmission() InflightHint {
	return InflightHint{CheckBytes: true, UsedBytes: 4}
}

func (*byteAdmission) Release() InflightHint {
	return InflightHint{CheckBytes: true, UsedBytes: 3}
}

type cacheRollback struct{ error }

func (cacheRollback) InflightAfterRollback() InflightHint { return InflightHint{CheckBytes: true} }

func TestProvisionalRollbackWakesByteWaiter(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "refused", true: "canceled"}[canceled], func(t *testing.T) {
			pool := NewPool(1)
			defer pool.Release()
			s := &Scheduler{pool: pool, retry: taskHeap{delayed: true}, cleanupWake: make(chan struct{}, 1)}
			waiter := &task{state: delayed, ctx: t.Context()}
			waiter.retry.inflight = byteRefusal{merr.ErrSegmentRequestResourceFailed}
			waiter.retry.at = time.Now().Add(time.Hour)
			heap.Push(&s.retry, waiter)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s.enqueueReadyLocked(&task{ctx: ctx, prepared: &testPrepared{
				admit: func(context.Context) (Admission, bool, error) {
					s.mu.Lock()
					s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 4})
					s.mu.Unlock()
					if canceled {
						cancel()
					}
					return nil, true, cacheRollback{merr.ErrSegmentRequestResourceFailed}
				},
			}})
			require.True(t, s.dispatch())
			require.Equal(t, 1, s.ready.Len())
			require.Same(t, waiter, s.ready.tasks[0])
		})
	}
}

func TestReleaseDuringByteRefusal(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	var calls atomic.Int32
	h, done := submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
		if calls.Add(1) == 1 {
			// The last running load released its bytes after the pacer refused us,
			// but before dispatch could put us in the retry heap.
			s.mu.Lock()
			s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 3})
			s.mu.Unlock()
			return nil, true, byteRefusal{merr.WrapErrSegmentRequestResourceFailed("inflight")}
		}
		return &testAdmission{}, false, nil
	}})
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return h.task.state == delayed || calls.Load() == 2
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 2, calls.Load(), "must not wait for the retry timer")
	require.NoError(t, receive(t, done))
}

func TestReleasePromotesPeerDuringByteRefusal(t *testing.T) {
	busy := merr.ErrSegmentRequestResourceFailed
	for _, tc := range []struct {
		name     string
		previous inflightRefusal
		peer     inflightRefusal
		used     uint64
		want     state
	}{
		{"first refusal", nil, byteRefusal{busy}, 0, delayed},
		{"exclusive fits", byteRefusal{busy}, byteRefusal{busy}, 0, waiting},
		{"exclusive still blocked", byteRefusal{busy}, gpuRefusal{busy}, 4, delayed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := NewPool(1)
			defer pool.Release()
			s := &Scheduler{pool: pool, retry: taskHeap{delayed: true}}
			peer := &task{state: delayed, priority: 10, ctx: t.Context()}
			peer.retry.inflight = tc.peer
			peer.retry.at = time.Now().Add(time.Hour)
			heap.Push(&s.retry, peer)

			refused, released := make(chan struct{}), make(chan struct{})
			plan := &testPrepared{admit: func(context.Context) (Admission, bool, error) {
				close(refused)
				<-released
				return nil, true, byteRefusal{busy}
			}}
			current := &task{ctx: t.Context(), prepared: plan}
			current.retry.inflight = tc.previous
			s.enqueueReadyLocked(current)
			go func() {
				<-refused
				s.mu.Lock()
				s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: tc.used, CheckGPU: true})
				s.mu.Unlock()
				close(released)
			}()
			require.True(t, s.dispatch())
			require.Equal(t, waiting, peer.state)
			require.Equal(t, tc.want, current.state)
			if tc.want == waiting {
				require.Same(t, current, s.exclusive)
				require.Zero(t, current.retry.promotedBy, "only the peer may pass the release on")
				plan.admit = func(context.Context) (Admission, bool, error) {
					return nil, true, byteRefusal{busy}
				}
				require.True(t, s.dispatch())
				require.Equal(t, delayed, current.state, "a new refusal must not reuse the previous release")
				require.Equal(t, waiting, peer.state)
			}
		})
	}
}

func TestInflightWaitersUseRemainingCapacityAfterAdmission(t *testing.T) {
	s, _ := newTestScheduler(t, 4, 4)
	// Four one-byte waiters have a four-byte budget. One byte remains in use.
	var used atomic.Uint64
	used.Store(1)
	started := make(chan struct{}, 4)
	for i := 0; i < 4; i++ {
		first := true
		submit(t, s, i, &testPrepared{
			admit: func(context.Context) (Admission, bool, error) {
				if first {
					first = false
					if i == 2 {
						return nil, true, gpuRefusal{merr.ErrSegmentRequestResourceFailed}
					}
					return nil, true, byteRefusal{merr.ErrSegmentRequestResourceFailed}
				}
				total := used.Add(1)
				return &testAdmission{inflight: InflightHint{CheckBytes: true, UsedBytes: total, CheckGPU: total == 2}}, false, nil
			},
			execute: func(ctx context.Context) error {
				started <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			},
		})
	}
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.retry.Len() != 4 {
			return false
		}
		for _, task := range s.retry.tasks {
			task.retry.at = time.Now().Add(time.Hour)
		}
		s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 1, CheckGPU: true})
		return true
	}, time.Second, time.Millisecond)
	for range 3 {
		receive(t, started)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.retry.Len())
	require.EqualValues(t, 0, s.retry.tasks[0].priority, "the GPU waiter should precede lower-priority CPU work")
	require.EqualValues(t, 4, used.Load())
}

func TestPromotedWaiterPassesUnusedCapacity(t *testing.T) {
	for _, mode := range []string{"cancel", "physical refusal", "byte refusal"} {
		t.Run(mode, func(t *testing.T) {
			pool := NewPool(1)
			defer pool.Release()
			s := &Scheduler{pool: pool, retry: taskHeap{delayed: true}, cleanupWake: make(chan struct{}, 1)}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			busy := merr.ErrSegmentRequestResourceFailed
			for i := range 2 {
				waiter := &task{state: delayed, priority: i, ctx: t.Context(), prepared: &testPrepared{
					admit: func(context.Context) (Admission, bool, error) {
						if mode == "byte refusal" {
							return nil, true, byteRefusal{busy}
						}
						return nil, true, busy
					},
				}}
				if i == 1 {
					waiter.ctx = ctx
				}
				waiter.retry.inflight = byteRefusal{busy}
				waiter.retry.at = time.Now().Add(time.Hour)
				heap.Push(&s.retry, waiter)
			}
			s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 1})
			require.Equal(t, 1, s.ready.tasks[0].priority)
			if mode == "cancel" {
				cancel()
			}
			require.True(t, s.dispatch())
			if mode == "byte refusal" {
				require.Zero(t, s.ready.Len(), "a fresh byte refusal invalidates the old capacity hint")
				return
			}
			require.Equal(t, 1, s.ready.Len())
			require.Equal(t, 0, s.ready.tasks[0].priority)
		})
	}
}

func TestReleasePromotesOnlyOneByteWaiter(t *testing.T) {
	s, pool := newTestScheduler(t, 2, 5)
	block := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(block) })
	defer unblock()
	_, done := submit(t, s, 1, &testPrepared{
		admit:   func(context.Context) (Admission, bool, error) { return &byteAdmission{}, false, nil },
		execute: func(context.Context) error { <-block; return nil },
	})
	// Keep the timer out of the test. Use a queue snapshot before releasing.
	for i := 1; i <= 4; i++ {
		_, _ = submit(t, s, i, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
			err := merr.WrapErrSegmentRequestResourceFailed("test", "busy")
			if i == 4 {
				return nil, true, gpuRefusal{err}
			}
			if i == 3 {
				return nil, true, err
			}
			return nil, true, merr.Wrap(byteRefusal{err}, "wrapped")
		}})
		require.Eventually(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.retry.Len() != i {
				return false
			}
			for _, task := range s.retry.tasks {
				task.retry.at = time.Now().Add(time.Hour)
			}
			return true
		}, time.Second, time.Millisecond)
	}
	s.mu.Lock()
	// The same release observed twice must not turn a refusal into a retry.
	s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 4})
	s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 4})
	pending := s.retry.Len()
	s.mu.Unlock()
	require.Equal(t, 4, pending)
	// Keep the promoted task queued while inspecting the release notification.
	require.True(t, pool.tryAcquire())
	defer pool.releaseSlot()
	require.NoError(t, pool.Resize(1))
	unblock()
	require.NoError(t, <-done)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.ready.Len() == 1 && s.ready.tasks[0].priority == 2 && s.retry.Len() == 3
	}, time.Second, time.Millisecond)
	s.mu.Lock()
	s.retryInflightLocked(InflightHint{CheckGPU: true})
	ready, highest := s.ready.Len(), s.ready.tasks[0].priority
	s.mu.Unlock()
	require.Equal(t, 2, ready)
	require.Equal(t, 4, highest)
}

func TestInflightWaitKeepsPlanAndPhysicalRetryBudget(t *testing.T) {
	for _, mode := range []string{"release", "timer", "cancel", "memory", "pool closed"} {
		t.Run(mode, func(t *testing.T) {
			s, pool := newTestScheduler(t, 1, 1)
			var calls, closes atomic.Int32
			busy := merr.WrapErrSegmentRequestResourceFailed("memory")
			h, done := submit(t, s, 0, &testPrepared{
				admit: func(context.Context) (Admission, bool, error) {
					if calls.Add(1) <= maxPhysicalRefusals {
						return nil, true, merr.Wrap(byteRefusal{busy}, "wrapped")
					}
					if mode == "memory" {
						return nil, true, busy
					}
					return &testAdmission{}, false, nil
				},
				close: func() { closes.Add(1) },
			})
			for i := 1; i <= maxPhysicalRefusals; i++ {
				require.Eventually(t, func() bool {
					s.mu.Lock()
					defer s.mu.Unlock()
					if h.task.state != delayed || int(calls.Load()) != i {
						return false
					}
					if i < maxPhysicalRefusals || mode == "release" || mode == "memory" {
						s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 3})
					} else if mode == "pool closed" {
						h.task.retry.at = time.Now().Add(time.Hour)
					}
					return true
				}, time.Second, time.Millisecond)
			}
			switch mode {
			case "pool closed":
				pool.Release()
				require.ErrorIs(t, receive(t, done), merr.ErrServiceUnavailable)
			case "cancel":
				h.Cancel()
				require.ErrorIs(t, receive(t, done), context.Canceled)
			case "memory":
				require.ErrorIs(t, receive(t, done), busy)
				require.EqualValues(t, 2*maxPhysicalRefusals, calls.Load())
			default:
				require.NoError(t, receive(t, done))
				require.EqualValues(t, maxPhysicalRefusals+1, calls.Load())
			}
			require.EqualValues(t, 1, closes.Load())
		})
	}
}

func TestTaskRemovalNotifiesOnlyForEligibleRetry(t *testing.T) {
	s := &Scheduler{pending: 1, wake: make(chan struct{}, 1), retry: taskHeap{delayed: true}}
	s.removeLocked(&task{pending: true})
	require.Empty(t, s.wake)
	s.retryAdmissionLocked(&task{}, byteRefusal{merr.ErrSegmentRequestResourceFailed})
	s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 4})
	s.removeLocked(&task{})
	require.Empty(t, s.wake)
	s.retryInflightLocked(InflightHint{CheckBytes: true, UsedBytes: 3})
	require.Len(t, s.wake, 1)
	require.Equal(t, 1, s.ready.Len())
}

func TestIdleSchedulerNeedsNoPoolNotification(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 1)
	_, done := submit(t, s, 0, &testPrepared{})
	require.NoError(t, receive(t, done))
	s.Close()
	require.Nil(t, pool.changed, "no subscriber after an uncontended load")
	require.True(t, pool.tryAcquire())
	require.False(t, pool.tryAcquire())
	pool.releaseSlot()
	require.Nil(t, pool.changes(true), "a slot became available before subscribing")
	draining := pool.changes(false)
	require.NotNil(t, draining, "a drain waits even with free slots")
	pool.Release()
	select {
	case <-draining:
	default:
		t.Fatal("pool closure must wake a draining scheduler")
	}
}

func TestSharedLoadPoolShrinkDuringAdmission(t *testing.T) {
	first, pool := newTestScheduler(t, 2, 2)
	second := New(pool, func() int { return 1 })
	defer second.Close()

	admitting, admitted := make(chan struct{}), make(chan struct{})
	_, pending := submit(t, second, 0, &testPrepared{admit: func(ctx context.Context) (Admission, bool, error) {
		close(admitting)
		select {
		case <-admitted:
			return nil, false, nil
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}})
	receive(t, admitting)
	started, finish := make(chan struct{}), make(chan struct{})
	_, active := submit(t, first, 0, &testPrepared{execute: func(ctx context.Context) error {
		close(started)
		select {
		case <-finish:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	receive(t, started)
	require.Equal(t, 1, pool.Running())
	require.NoError(t, pool.Resize(1))
	close(finish)
	require.NoError(t, receive(t, active))
	require.Eventually(t, func() bool {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		return pool.inUse == 1 // Only the other scheduler's pending admission remains.
	}, time.Second, time.Millisecond)

	// The other scheduler still owns the only slot, even before its worker starts.
	h, queued := submit(t, first, 0, &testPrepared{})
	require.Eventually(t, func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return first.poolBlocked != nil && h.task.state == waiting
	}, time.Second, time.Millisecond)
	close(admitted)
	require.NoError(t, receive(t, pending))
	require.NoError(t, receive(t, queued))
	second.Close()
	first.Close()
	require.Zero(t, pool.inUse)
	require.False(t, pool.IsClosed())
}

func TestInflightGrowthRechecksDelayedAndDrainingTasks(t *testing.T) {
	for _, drain := range []bool{false, true} {
		s, _ := newTestScheduler(t, 1, 1)
		var attempts atomic.Int32
		idle := make(chan struct{})
		h, done := submit(t, s, 0, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
			n := attempts.Add(1)
			if drain && n <= 2 {
				return nil, true, testOversizedRefusal{merr.ErrSegmentRequestResourceFailed, idle}
			}
			if n == 1 {
				return nil, true, byteRefusal{merr.ErrSegmentRequestResourceFailed}
			}
			return nil, false, nil
		}})
		require.Eventually(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			if (drain && s.draining == nil) || (!drain && h.task.state != delayed) {
				return false
			}
			h.task.retry.at = time.Now().Add(time.Hour)
			return true
		}, time.Second, time.Millisecond)
		s.StartInflightSampler(time.Millisecond, func(queued bool) InflightHint {
			return InflightHint{CheckBytes: queued, LimitBytes: 100}
		})
		require.NoError(t, receive(t, done))
		s.Close()
	}
}

func TestCloseJoinsInflightSamplerOutsideDispatch(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	markStarted := sync.OnceFunc(func() { close(started) })
	s.StartInflightSampler(time.Millisecond, func(bool) InflightHint {
		markStarted()
		<-release
		return InflightHint{}
	})
	receive(t, started)
	_, done := submit(t, s, 0, &testPrepared{})
	require.NoError(t, receive(t, done))
	closed := make(chan struct{})
	go func() {
		s.Close()
		close(closed)
	}()
	receive(t, s.loopDone)
	select {
	case <-closed:
		t.Fatal("Close returned before the sampler")
	default:
	}
	unblock()
	receive(t, closed)
}

func TestInflightGrowthDuringOversizedRefusal(t *testing.T) {
	for _, claimed := range []bool{false, true} {
		s := &Scheduler{}
		tk := &task{retry: retryState{oversizedRefusals: 1}}
		hint := InflightHint{CheckBytes: true, LimitBytes: 200}
		if claimed {
			s.claimedBytes = hint
		} else {
			s.unclaimed = hint
		}
		s.retryAdmissionLocked(tk, testOversizedRefusal{merr.ErrSegmentRequestResourceFailed, make(chan struct{})})
		require.Same(t, tk, s.exclusive)
		require.False(t, tk.retry.at.After(time.Now()))
	}
}
