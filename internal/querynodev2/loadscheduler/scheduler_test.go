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

package loadscheduler

import (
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

type testAdmission struct{ release func() }

func (a *testAdmission) Release() {
	if a.release != nil {
		a.release()
	}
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

func newTestScheduler(t *testing.T, workers, pending int) (*Scheduler, *conc.Pool[any]) {
	t.Helper()
	pool := conc.NewPool[any](workers, conc.WithReservation(true))
	s := New(pool, func() int { return pending })
	t.Cleanup(func() { s.Close(); pool.Release() })
	return s, pool
}

func submit(t *testing.T, s *Scheduler, priority int, p Prepared) (*Handle, <-chan error) {
	t.Helper()
	permit, ok := s.TryPrepare(context.Background())
	require.True(t, ok)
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
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	defer slot.Release()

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
	next.Release()
	close(finish)
	receive(t, released)
	s.Close()
	require.Equal(t, []string{"admit", "execute", "close", "complete", "release"}, order)
}

func TestPriorityUpdatesAndStableOrdering(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 8)
	occupied, ok := pool.TryAcquireSlot()
	require.True(t, ok)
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
	occupied.Release()
	for _, d := range done {
		require.NoError(t, receive(t, d))
	}
	s.Close()
	require.Equal(t, []int{2, 1, 3}, order)
}

func TestOldestTaskGetsNinthDispatch(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 12)
	occupied, ok := pool.TryAcquireSlot()
	require.True(t, ok)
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
	occupied.Release()
	for _, d := range done {
		require.NoError(t, receive(t, d))
	}
	s.Close()
	require.Equal(t, 0, order[8])
}

func TestPriorityResetsAfterReadyQueueDrains(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 8)
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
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
	slot.Release()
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

func TestCapacityRetryKeepsPlanAndSkipsBlockedTask(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 2)
	occupied, ok := pool.TryAcquireSlot()
	require.True(t, ok)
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
	occupied.Release()
	require.NoError(t, receive(t, small))
	require.NoError(t, receive(t, large))
	s.Close()
	require.EqualValues(t, 2, attempts.Load())
	require.EqualValues(t, 1, closes.Load())
	require.Equal(t, []string{"small", "large"}, order)
}

func TestWaitingCancellationCleanupDoesNotBlockDispatch(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 2)
	occupied, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	closing := make(chan struct{})
	finishClose := make(chan struct{})
	h, canceled := submit(t, s, 0, &testPrepared{close: func() { close(closing); <-finishClose }})
	h.Cancel()
	receive(t, closing)
	_, next := submit(t, s, 0, &testPrepared{})
	_, ok = s.TryPrepare(context.Background())
	require.False(t, ok, "cleanup still owns window")
	occupied.Release()
	require.NoError(t, receive(t, next))
	close(finishClose)
	require.ErrorIs(t, receive(t, canceled), context.Canceled)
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
	permit.Release()
	receive(t, closed)
	_, ok = s.TryPrepare(context.Background())
	require.False(t, ok)
}

func TestContextCancellationRemovesWaitingTask(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 1)
	occupied, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	defer occupied.Release()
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
	pool := conc.NewPool[any](1, conc.WithReservation(true), conc.WithConcealPanic(true), conc.WithPreHandler(func() {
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
	require.Zero(t, pool.Running())
	s.mu.Lock()
	require.Zero(t, s.pending)
	require.Empty(t, s.tasks)
	s.mu.Unlock()
}

func TestPreHandlerGoexitStillCleansTask(t *testing.T) {
	pool := conc.NewPool[any](1, conc.WithReservation(true), conc.WithPreHandler(runtime.Goexit))
	defer pool.Release()
	s := New(pool, func() int { return 1 })
	var closed atomic.Int32
	_, done := submit(t, s, 0, &testPrepared{close: func() { closed.Add(1) }})
	require.ErrorIs(t, receive(t, done), merr.ErrServiceInternal)
	s.Close()
	require.EqualValues(t, 1, closed.Load())
	require.Zero(t, pool.Running())
}

func TestCloseJoinsBlockedAdmissionAndRollsBack(t *testing.T) {
	s, _ := newTestScheduler(t, 1, 1)
	entered := make(chan struct{})
	canceled := make(chan struct{})
	resume := make(chan struct{})
	var released atomic.Int32
	_, done := submit(t, s, 0, &testPrepared{admit: func(ctx context.Context) (Admission, bool, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-resume
		return &testAdmission{release: func() { released.Add(1) }}, false, nil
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
			p.Release()
		}
		return ok
	}, time.Second, time.Millisecond)
}

func TestSlowRefusalsYieldToWaitingPeer(t *testing.T) {
	s, pool := newTestScheduler(t, 1, 3)
	occupied, ok := pool.TryAcquireSlot()
	require.True(t, ok)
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
	occupied.Release()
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
			slot, ok := pool.TryAcquireSlot()
			require.True(t, ok)
			slot.Release()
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

func (byteRefusal) MaxOtherInflightBytes() uint64 { return 3 }

type byteAdmission struct{ testAdmission }

func (*byteAdmission) InflightAfterRelease() (uint64, bool) { return 3, true }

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
	for i := 1; i <= 3; i++ {
		_, _ = submit(t, s, i, &testPrepared{admit: func(context.Context) (Admission, bool, error) {
			err := merr.WrapErrSegmentRequestResourceFailed("test", "busy")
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
	s.retryBytesLocked(4)
	s.retryBytesLocked(4)
	pending := s.retry.Len()
	s.mu.Unlock()
	require.Equal(t, 3, pending)
	// Keep the promoted task queued while inspecting the release notification.
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	defer slot.Release()
	require.NoError(t, pool.Resize(1))
	unblock()
	require.NoError(t, <-done)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.ready.Len() == 1 && s.ready.tasks[0].priority == 2 && s.retry.Len() == 2
	}, time.Second, time.Millisecond)
}

func TestInflightWaitKeepsPlanAndPhysicalRetryBudget(t *testing.T) {
	for _, mode := range []string{"release", "timer", "cancel", "memory"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := newTestScheduler(t, 1, 1)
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
					if i < maxPhysicalRefusals || (mode != "cancel" && mode != "timer") {
						s.retryBytesLocked(3)
						s.Notify()
					}
					return true
				}, time.Second, time.Millisecond)
			}
			switch mode {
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
