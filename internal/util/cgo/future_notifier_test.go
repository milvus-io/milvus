package cgo

import (
	"context"
	"runtime/cgo"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func setFutureReadyNotifier(t *testing.T, enabled bool) {
	key := paramtable.Get().CommonCfg.CGOFutureReadyNotifierEnabled.Key
	if enabled {
		paramtable.Get().Save(key, "true")
	} else {
		paramtable.Get().Save(key, "false")
	}
	t.Cleanup(func() { paramtable.Get().Reset(key) })
}

func notifyLatencySamples(t *testing.T) uint64 {
	h := metrics.CGOFutureNotifyLatency.WithLabelValues(paramtable.GetStringNodeID()).(prometheus.Histogram)
	m := &dto.Metric{}
	require.NoError(t, h.Write(m))
	return m.GetHistogram().GetSampleCount()
}

func TestFutureReadyNotifierLatencyMetric(t *testing.T) {
	setFutureReadyNotifier(t, true)
	before := notifyLatencySamples(t)
	// Long enough that the waiter registers before the future completes, so
	// the completion goes through the queue rather than the already-ready
	// fast path.
	future := createFutureWithTestCase(context.Background(), testCase{
		interval: 50 * time.Millisecond,
		loopCnt:  4,
		caseNo:   100,
	})
	result, err := future.BlockAndLeakyGet()
	require.NoError(t, err)
	freeCInt(result)
	future.Release()
	// The dispatcher wakes the waiter before it records the sample.
	require.Eventually(t, func() bool {
		return notifyLatencySamples(t) > before
	}, 5*time.Second, 5*time.Millisecond)
}

func newNotifierWaiters(n int) ([]cgo.Handle, []chan struct{}) {
	handles := make([]cgo.Handle, n)
	chs := make([]chan struct{}, n)
	for i := range handles {
		chs[i] = make(chan struct{})
		handles[i] = cgo.NewHandle(chs[i])
	}
	return handles, chs
}

func waitAllClosed(t *testing.T, chs []chan struct{}) {
	deadline := time.After(30 * time.Second)
	for i, ch := range chs {
		select {
		case <-ch:
		case <-deadline:
			t.Fatalf("waiter %d of %d was not woken", i, len(chs))
		}
	}
}

// TestFutureReadyNotifierBacklog queues more than two drain batches at once,
// several times, which grows the ring buffer and makes later batches wrap
// around its end.
func TestFutureReadyNotifierBacklog(t *testing.T) {
	require.True(t, notifierReady.Load())
	for round := 0; round < 4; round++ {
		n := 2*notifierDrainBatch + 500 + round*333
		handles, chs := newNotifierWaiters(n)
		pushNotifierHandlesForTest(handles)
		waitAllClosed(t, chs)
	}
	assert.GreaterOrEqual(t, notifierCapForTest(), 4*notifierDrainBatch)
}

// TestFutureReadyNotifierGrowFailure checks that when the queue cannot grow,
// the overflow is woken directly instead of being lost or crashing.
func TestFutureReadyNotifierGrowFailure(t *testing.T) {
	require.True(t, notifierReady.Load())
	setNotifierFailAllocForTest(true)
	t.Cleanup(func() { setNotifierFailAllocForTest(false) })

	capBefore := notifierCapForTest()
	handles, chs := newNotifierWaiters(capBefore + 100)
	pushNotifierHandlesForTest(handles)
	waitAllClosed(t, chs)
	assert.Equal(t, capBefore, notifierCapForTest())

	// The notifier keeps working through the queue afterwards.
	setNotifierFailAllocForTest(false)
	handles, chs = newNotifierWaiters(10)
	pushNotifierHandlesForTest(handles)
	waitAllClosed(t, chs)
}

func TestFutureReadyNotifierStarted(t *testing.T) {
	require.True(t, notifierReady.Load(), "notifier should start on linux and darwin")
	assert.True(t, useFutureReadyNotifier())

	setFutureReadyNotifier(t, false)
	assert.False(t, useFutureReadyNotifier())
}

// TestFutureReadyNotifierBothPaths runs the same lifecycle cases through the
// notifier and through the legacy callback.
func TestFutureReadyNotifierBothPaths(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		name := "callback"
		if enabled {
			name = "notifier"
		}
		t.Run(name, func(t *testing.T) {
			setFutureReadyNotifier(t, enabled)
			assert.Equal(t, enabled, useFutureReadyNotifier())

			// success
			future := createFutureWithTestCase(context.Background(), testCase{
				interval: 10 * time.Millisecond,
				loopCnt:  3,
				caseNo:   100,
			})
			result, err := future.BlockAndLeakyGet()
			require.NoError(t, err)
			assert.Equal(t, 100, getCInt(result))
			freeCInt(result)
			future.Release()

			// error
			future = createFutureWithTestCase(context.Background(), testCase{
				interval: 10 * time.Millisecond,
				loopCnt:  3,
				caseNo:   caseNoThrowSegcoreException,
			})
			result, err = future.BlockAndLeakyGet()
			assert.Error(t, err)
			assert.Nil(t, result)
			future.Release()

			// cancel by timeout
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			future = createFutureWithTestCase(ctx, testCase{
				interval: 10 * time.Millisecond,
				loopCnt:  100,
				caseNo:   100,
			})
			result, err = future.BlockAndLeakyGet()
			cancel()
			assert.ErrorIs(t, err, merr.ErrSegcoreFollyCancel)
			assert.True(t, errors.Is(err, context.DeadlineExceeded))
			assert.Nil(t, result)
			future.Release()

			// already ready in C++ before Go waits on it
			future = createFutureWithTestCase(context.Background(), testCase{
				interval: 0,
				loopCnt:  0,
				caseNo:   100,
			})
			time.Sleep(50 * time.Millisecond)
			result, err = future.BlockAndLeakyGet()
			require.NoError(t, err)
			assert.Equal(t, 100, getCInt(result))
			freeCInt(result)
			future.Release()

			// several goroutines block on one future
			future = createFutureWithTestCase(context.Background(), testCase{
				interval: 10 * time.Millisecond,
				loopCnt:  3,
				caseNo:   100,
			})
			wg := sync.WaitGroup{}
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					future.BlockUntilReady()
				}()
			}
			wg.Wait()
			result, err = future.BlockAndLeakyGet()
			require.NoError(t, err)
			assert.Equal(t, 100, getCInt(result))
			freeCInt(result)
			future.Release()
		})
	}
}

// TestFutureReadyNotifierManyFutures completes more futures than one drain
// batch, with the path switched back and forth while they are in flight.
func TestFutureReadyNotifierManyFutures(t *testing.T) {
	const n = 3 * notifierDrainBatch
	key := paramtable.Get().CommonCfg.CGOFutureReadyNotifierEnabled.Key
	t.Cleanup(func() { paramtable.Get().Reset(key) })

	wg := sync.WaitGroup{}
	for i := 0; i < n; i++ {
		if i%500 == 0 {
			if (i/500)%2 == 0 {
				paramtable.Get().Save(key, "true")
			} else {
				paramtable.Get().Save(key, "false")
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			future := createFutureWithTestCase(context.Background(), testCase{
				interval: time.Millisecond,
				loopCnt:  1,
				caseNo:   100,
			})
			defer future.Release()
			result, err := future.BlockAndLeakyGet()
			if assert.NoError(t, err) {
				assert.Equal(t, 100, getCInt(result))
				freeCInt(result)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		t.Fatal("futures were not woken up")
	}
}
