package syncutil

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestWatermarkTargetBuckets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n WatermarkNotifier
		ctx, cancel := context.WithCancel(t.Context())
		for _, target := range []uint64{7, 2, 2, 5} {
			go func() {
				current, err := n.Wait(t.Context(), target)
				if err != nil || current < target {
					t.Errorf("wait for %d returned (%d, %v)", target, current, err)
				}
			}()
		}
		canceled := make(chan error, 1)
		go func() {
			_, err := n.WaitWithStallTimeout(ctx, 2, time.Hour)
			canceled <- err
		}()
		synctest.Wait()
		require.EqualValues(t, 5, n.WaiterCount())
		require.EqualValues(t, 1, n.stallWaiters.Load())
		require.Len(t, n.heap, 3)
		require.EqualValues(t, 3, n.buckets[2].refs)
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		require.Zero(t, n.stallWaiters.Load())
		require.True(t, n.Advance(2))
		synctest.Wait()
		require.EqualValues(t, 2, n.WaiterCount())
		require.EqualValues(t, 5, n.minTarget.Load())
		require.False(t, n.Advance(1))
		require.True(t, n.Advance(5))
		require.EqualValues(t, 1, n.WaiterCount())
		n.Advance(7)
		synctest.Wait()
		require.Zero(t, n.WaiterCount())
		require.Zero(t, n.minTarget.Load())
	})
}

func TestWatermarkClose(t *testing.T) {
	for _, first := range []error{nil, errors.New("closed by owner")} {
		synctest.Test(t, func(t *testing.T) {
			n := NewWatermarkNotifier(10)
			result := make(chan error, 2)
			for _, target := range []uint64{11, 20} {
				go func() {
					_, err := n.WaitWithStallTimeout(t.Context(), target, time.Hour)
					result <- err
				}()
			}
			synctest.Wait()
			require.EqualValues(t, 2, n.stallWaiters.Load())
			n.Close(first)
			n.Close(errors.New("later"))
			expected := first
			if expected == nil {
				expected = ErrWatermarkClosed
			}
			require.ErrorIs(t, <-result, expected)
			require.ErrorIs(t, <-result, expected)
			require.Zero(t, n.stallWaiters.Load())
			require.ErrorIs(t, n.Err(), expected)
			require.False(t, n.Advance(20))
			require.Zero(t, n.WaiterCount())
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := n.Wait(ctx, 12)
			require.ErrorIs(t, err, expected)
			current, err := n.Wait(ctx, 10)
			require.NoError(t, err)
			require.EqualValues(t, 10, current)
		})
	}
}

func TestWatermarkAlreadyCanceledWait(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	n := NewWatermarkNotifier(1)
	var current uint64
	var err error
	allocs := testing.AllocsPerRun(100, func() {
		current, err = n.WaitWithStallTimeout(ctx, 2, time.Second)
	})
	require.EqualValues(t, 1, current)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, allocs)
	require.Nil(t, n.heap)
	require.Nil(t, n.buckets)
	require.Zero(t, n.WaiterCount())

	// Even a busy registration lock must not delay an already canceled wait.
	n.mu.Lock()
	defer n.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, err := n.Wait(ctx, 2)
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled wait blocked on the registration lock")
	}
}

func TestWatermarkAdvanceDrainsLatestPublishedValue(t *testing.T) {
	var n WatermarkNotifier
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 2)
	for _, target := range []uint64{1, 2} {
		go func() {
			_, err := n.Wait(ctx, target)
			done <- err
		}()
	}
	require.Eventually(t, func() bool { return n.WaiterCount() == 2 }, time.Second, time.Millisecond)
	advanced := make(chan bool, 1)
	func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		go func() { advanced <- n.Advance(1) }()
		require.Eventually(t, func() bool { return n.Current() == 1 }, time.Second, time.Millisecond)
		// A second producer publishes before the first can drain the heap.
		require.True(t, n.publish(2))
	}()
	require.True(t, <-advanced)
	require.Zero(t, n.WaiterCount())
	for range 2 {
		require.NoError(t, <-done)
	}
}

func TestWatermarkStallDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Use this bubble's clock for both the notifier epoch and its timers.
		epoch := watermarkMonotonicEpoch
		watermarkMonotonicEpoch = time.Now()
		defer func() { watermarkMonotonicEpoch = epoch }()
		n := NewWatermarkNotifier(0)
		time.Sleep(time.Millisecond)
		n.Advance(1)
		require.Zero(t, n.lastAdvanceNano.Load())
		done := make(chan error, 1)
		go func() { _, err := n.WaitWithStallTimeout(t.Context(), 10, time.Second); done <- err }()
		synctest.Wait()
		require.EqualValues(t, 1, n.stallWaiters.Load())
		n.mu.Lock()
		bucket := n.buckets[10]
		n.mu.Unlock()
		time.Sleep(700 * time.Millisecond)
		n.Advance(2)
		require.Equal(t, (701 * time.Millisecond).Nanoseconds(), n.lastAdvanceNano.Load())
		time.Sleep(600 * time.Millisecond)
		n.Advance(3)
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		n.mu.Lock()
		currentBucket := n.buckets[10]
		n.mu.Unlock()
		require.Same(t, bucket, currentBucket)
		require.EqualValues(t, 1, n.WaiterCount())
		time.Sleep(time.Millisecond)
		require.ErrorIs(t, <-done, ErrWatermarkStalled)
		require.Zero(t, n.WaiterCount())
		require.Zero(t, n.stallWaiters.Load())

		go func() { _, err := n.WaitWithStallTimeout(t.Context(), 10, time.Second); done <- err }()
		synctest.Wait()
		// Pause the producer between publishing its value and recording time.
		n.value.Store(5)
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, n.WaiterCount())
		n.Advance(10)
		require.NoError(t, <-done)
		require.Zero(t, n.stallWaiters.Load())
		last := n.lastAdvanceNano.Load()
		time.Sleep(time.Millisecond)
		n.Advance(11)
		require.Equal(t, last, n.lastAdvanceNano.Load())
	})
}

func TestWatermarkCancelAndSpikeCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n WatermarkNotifier
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for i := range 100 {
			go func() {
				_, err := n.WaitWithStallTimeout(ctx, uint64(i+1), -time.Second)
				if i < 10 && err != nil || i >= 10 && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("target %d returned %v", i+1, err)
				}
			}()
		}
		synctest.Wait()
		n.Advance(10)
		synctest.Wait()
		require.EqualValues(t, 90, n.WaiterCount())
		time.Sleep(time.Second)
		synctest.Wait()
		require.Zero(t, n.WaiterCount())
		require.Nil(t, n.heap)
		require.Nil(t, n.buckets)
	})
}

func TestWatermarkConcurrentAdvanceAndWait(t *testing.T) {
	const targets = 128
	for range 8 {
		var n WatermarkNotifier
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		var group sync.WaitGroup
		start := make(chan struct{})
		for i := range 512 {
			group.Go(func() {
				<-start
				target := uint64(1 + i%targets)
				v, err := n.WaitWithStallTimeout(ctx, target, time.Minute)
				if err != nil || v < target {
					t.Errorf("target %d got (%d, %v)", target, v, err)
				}
			})
		}
		for i := range 4 {
			group.Go(func() {
				<-start
				for j := i + 1; j <= targets; j += 4 {
					n.Advance(uint64(j))
					runtime.Gosched()
				}
			})
		}
		close(start)
		group.Wait()
		cancel()
		require.EqualValues(t, targets, n.Current())
		require.Zero(t, n.WaiterCount())
		require.Zero(t, n.stallWaiters.Load())
	}
}

func BenchmarkWatermarkNotifier(b *testing.B) {
	const waiters = 4000
	const steps = 64
	for _, name := range []string{"WatermarkNotifier", "ContextCond"} {
		b.Run(name, func(b *testing.B) {
			var producerTime time.Duration
			for range b.N {
				b.StopTimer()
				var wg, started sync.WaitGroup
				started.Add(waiters)
				n := NewWatermarkNotifier(0)
				cond := NewContextCond(&sync.Mutex{})
				var value uint64
				for i := range waiters {
					target := uint64(steps + 1 + i%8)
					wg.Go(func() {
						if name == "WatermarkNotifier" {
							_, _ = n.Wait(b.Context(), target)
							return
						}
						cond.L.Lock()
						started.Done()
						for value < target {
							_ = cond.Wait(b.Context())
						}
						cond.L.Unlock()
					})
				}
				if name == "WatermarkNotifier" {
					for n.WaiterCount() != waiters {
						runtime.Gosched()
					}
				} else {
					started.Wait()
				}
				b.StartTimer()
				start := time.Now()
				for ts := uint64(1); ts <= steps+8; ts++ {
					if name == "WatermarkNotifier" {
						n.Advance(ts)
					} else {
						cond.LockAndBroadcast()
						value = ts
						cond.L.Unlock()
					}
				}
				producerTime += time.Since(start)
				wg.Wait()
			}
			b.ReportMetric(float64(producerTime.Nanoseconds())/float64(b.N*(steps+8)), "ns/advance")
		})
	}
}

func TestWatermarkConcurrentClose(t *testing.T) {
	for range 32 {
		n := NewWatermarkNotifier(0)
		start := make(chan struct{})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				<-start
				for tt := uint64(i + 1); tt < 256; tt += 16 {
					n.Advance(tt)
				}
			})
			wg.Go(func() {
				<-start
				v, err := n.Wait(ctx, uint64(i+1))
				if err == nil && v < uint64(i+1) || err != nil && !errors.Is(err, ErrWatermarkClosed) {
					t.Errorf("target %d got (%d, %v)", i+1, v, err)
				}
			})
		}
		close(start)
		n.Close(nil)
		terminal := n.Current()
		wg.Wait()
		cancel()
		require.Equal(t, terminal, n.Current())
		require.Zero(t, n.WaiterCount())
	}
}

func TestWatermarkTimerObservesPublishedTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n WatermarkNotifier
		done := make(chan error, 1)
		go func() { _, err := n.WaitWithStallTimeout(t.Context(), 5, time.Second); done <- err }()
		synctest.Wait()
		// Producer has published the target and has not yet drained its bucket.
		n.value.Store(5)
		time.Sleep(time.Second)
		require.NoError(t, <-done)
		require.Zero(t, n.WaiterCount())
	})
}

func TestWatermarkCancelClosedBucket(t *testing.T) {
	var n WatermarkNotifier
	b := &watermarkBucket{ch: make(chan struct{}), index: -1}
	close(b.ch)
	n.mu.Lock()
	defer n.mu.Unlock()
	done := make(chan struct{})
	go func() {
		n.cancel(b)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cancel blocked on the registration lock after the bucket was closed")
	}
}

func TestWatermarkAdvanceSixteenBucketsAllocations(t *testing.T) {
	const runs = 100
	const buckets = 16
	// Prepare all buckets before measuring so the count covers only Advance.
	batch := make([]WatermarkNotifier, runs+1)
	for i := range batch {
		n := &batch[i]
		n.buckets = make(map[uint64]*watermarkBucket)
		for target := uint64(1); target <= buckets; target++ {
			b := &watermarkBucket{target: target, index: len(n.heap), ch: make(chan struct{}), refs: 1}
			n.buckets[target] = b
			n.heap = append(n.heap, b)
		}
		n.minTarget.Store(1)
		n.waiterCount.Store(buckets)
	}
	i := 0
	allocs := testing.AllocsPerRun(runs, func() {
		batch[i].Advance(buckets)
		i++
	})
	require.Zero(t, allocs)
}
