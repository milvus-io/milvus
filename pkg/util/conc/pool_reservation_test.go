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
	"sync/atomic"
	"testing"
	"time"

	ants "github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/require"
)

func TestReservationSharesCapacityWithSubmit(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	defer pool.Release()
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	require.Zero(t, pool.Free())
	_, ok = pool.TryAcquireSlot()
	require.False(t, ok)
	submitted := make(chan *Future[int], 1)
	go func() { submitted <- pool.Submit(func() (int, error) { return 2, nil }) }()
	require.Eventually(t, func() bool { return pool.Waiting() == 1 }, time.Second, time.Millisecond)
	changes := pool.Changes()
	copyOfSlot := *slot
	slot.Release()
	copyOfSlot.Release()
	select {
	case <-changes:
	case <-time.After(time.Second):
		t.Fatal("release did not notify")
	}
	select {
	case future := <-submitted:
		value, err := future.Await()
		require.NoError(t, err)
		require.Equal(t, 2, value)
	case <-time.After(time.Second):
		t.Fatal("Submit did not resume")
	}
	require.Equal(t, 1, pool.Free())
}

func TestReservationStartReleaseAndResize(t *testing.T) {
	pool := NewPool[int](2, WithReservation(true))
	defer pool.Release()
	first, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	second, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	changes := pool.Changes()
	require.NoError(t, pool.Resize(1))
	select {
	case <-changes:
	default:
		t.Fatal("resize did not notify")
	}
	require.Zero(t, pool.Free())
	second.Release()
	_, ok = pool.TryAcquireSlot()
	require.False(t, ok)
	finish := make(chan struct{})
	future, err := first.Start(func() (int, error) { <-finish; return 7, nil })
	require.NoError(t, err)
	require.Equal(t, 1, pool.Running())
	first.Release()
	require.Zero(t, pool.Free())
	_, err = first.Start(func() (int, error) { t.Error("ran twice"); return 0, nil })
	require.Error(t, err)
	changes = pool.Changes()
	close(finish)
	value, err := future.Await()
	require.NoError(t, err)
	require.Equal(t, 7, value)
	select {
	case <-changes:
	default:
		t.Fatal("completion did not notify")
	}
	require.Zero(t, pool.Running())
	require.Equal(t, 1, pool.Free())
}

func TestReservationCloseRevokesSlotsAndWakesSubmit(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	submitted := make(chan *Future[int], 1)
	go func() { submitted <- pool.Submit(func() (int, error) { t.Error("ran after close"); return 0, nil }) }()
	require.Eventually(t, func() bool { return pool.Waiting() == 1 }, time.Second, time.Millisecond)
	changes := pool.Changes()
	require.NoError(t, pool.ReleaseTimeout(time.Second))
	require.True(t, pool.IsClosed())
	select {
	case <-changes:
	default:
		t.Fatal("close did not notify")
	}
	select {
	case future := <-submitted:
		require.ErrorIs(t, future.Err(), ants.ErrPoolClosed)
	case <-time.After(time.Second):
		t.Fatal("Submit did not wake on close")
	}
	_, err := slot.Start(func() (int, error) { t.Error("revoked slot ran"); return 0, nil })
	require.ErrorIs(t, err, ants.ErrPoolClosed)
	slot.Release()
	_, ok = pool.TryAcquireSlot()
	require.False(t, ok)
	require.ErrorIs(t, pool.Resize(2), ants.ErrPoolClosed)
	require.ErrorIs(t, pool.ReleaseTimeout(time.Second), ants.ErrPoolClosed)
}

func TestReservationReleaseTimeoutWaitsForExecution(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	finish := make(chan struct{})
	future := pool.Submit(func() (int, error) { <-finish; return 0, nil })
	released := make(chan error, 1)
	go func() { released <- pool.ReleaseTimeout(time.Second) }()
	require.Eventually(t, pool.IsClosed, time.Second, time.Millisecond)
	select {
	case <-released:
		t.Fatal("closed before execution stopped")
	default:
	}
	close(finish)
	require.NoError(t, future.Err())
	select {
	case err := <-released:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("close did not complete")
	}
}

func TestReservationReleaseTimeoutExpires(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	finish := make(chan struct{})
	future := pool.Submit(func() (int, error) { <-finish; return 0, nil })
	require.ErrorIs(t, pool.ReleaseTimeout(time.Millisecond), ants.ErrTimeout)
	close(finish)
	require.NoError(t, future.Err())
	require.Zero(t, pool.Running())
}

func TestReservationPanicAndNonblocking(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true), WithNonBlocking(true), WithConcealPanic(true))
	defer pool.Release()
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	require.ErrorIs(t, pool.Submit(func() (int, error) { t.Error("ran without capacity"); return 0, nil }).Err(), ants.ErrPoolOverload)
	future, err := slot.Start(func() (int, error) { panic("failure") })
	require.NoError(t, err)
	require.Error(t, future.Err())
	require.Equal(t, 1, pool.Free())
	require.Zero(t, pool.Running())
	require.NoError(t, pool.Submit(func() (int, error) { return 0, nil }).Err())
}

func TestReservationConcurrentStartAndRelease(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	defer pool.Release()
	for i := 0; i < 100; i++ {
		slot, ok := pool.TryAcquireSlot()
		require.True(t, ok)
		var ran atomic.Int32
		var future *Future[int]
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); future, _ = slot.Start(func() (int, error) { ran.Add(1); return 0, nil }) }()
		go func() { defer wg.Done(); slot.Release() }()
		wg.Wait()
		_, err := future.Await()
		if err == nil {
			require.EqualValues(t, 1, ran.Load())
		} else {
			require.Zero(t, ran.Load())
		}
		require.Equal(t, 1, pool.Free())
	}
}

func TestReservationCapacityUnderConcurrentSubmission(t *testing.T) {
	pool := NewPool[int](4, WithReservation(true))
	defer pool.Release()
	var active atomic.Int32
	var exceeded atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := pool.Submit(func() (int, error) {
				if active.Add(1) > 4 {
					exceeded.Store(true)
				}
				time.Sleep(time.Millisecond)
				active.Add(-1)
				return 0, nil
			}).Err()
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	require.False(t, exceeded.Load())
	require.Equal(t, 4, pool.Free())
}

func TestReservationInvalidOptions(t *testing.T) {
	require.Panics(t, func() { NewPool[int](0, WithReservation(true)) })
	require.Panics(t, func() { NewPool[int](1, WithReservation(true), WithPreAlloc(true)) })
	pool := NewPool[int](1)
	defer pool.Release()
	_, ok := pool.TryAcquireSlot()
	require.False(t, ok)
	require.Nil(t, pool.Changes())
}

func TestReservationResizeUnblocksSubmit(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	defer pool.Release()
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	defer slot.Release()
	submitted := make(chan *Future[int], 1)
	go func() { submitted <- pool.Submit(func() (int, error) { return 0, nil }) }()
	require.Eventually(t, func() bool { return pool.Waiting() == 1 }, time.Second, time.Millisecond)
	require.NoError(t, pool.Resize(2))
	select {
	case future := <-submitted:
		require.NoError(t, future.Err())
	case <-time.After(time.Second):
		t.Fatal("resize did not wake Submit")
	}
}

func TestReservationConcurrentCloseAndStart(t *testing.T) {
	for i := 0; i < 100; i++ {
		pool := NewPool[int](1, WithReservation(true))
		slot, ok := pool.TryAcquireSlot()
		require.True(t, ok)
		var future *Future[int]
		var startErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); future, startErr = slot.Start(func() (int, error) { return 0, nil }) }()
		go func() { defer wg.Done(); pool.Release() }()
		wg.Wait()
		err := future.Err()
		if startErr != nil {
			require.ErrorIs(t, startErr, ants.ErrPoolClosed)
			require.ErrorIs(t, err, ants.ErrPoolClosed)
		} else {
			require.NoError(t, err)
		}
		require.Zero(t, pool.Running())
		require.Zero(t, pool.Free())
	}
}

func TestReservationPreHandlerPanicReleasesCapacity(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true), WithConcealPanic(true), WithPreHandler(func() { panic("prehandler") }))
	defer pool.Release()
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	future, err := slot.Start(func() (int, error) { t.Error("ran after prehandler panic"); return 0, nil })
	require.NoError(t, err)
	require.Error(t, future.Err())
	require.Equal(t, 1, pool.Free())
}

func TestCopiedSlotSharesConsumption(t *testing.T) {
	pool := NewPool[int](1, WithReservation(true))
	defer pool.Release()
	slot, ok := pool.TryAcquireSlot()
	require.True(t, ok)
	duplicate := *slot
	slot.Release()
	_, err := duplicate.Start(func() (int, error) { return 1, nil })
	require.Error(t, err)
	require.Equal(t, 1, pool.Free())
}
