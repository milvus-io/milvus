package state

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Readers that always overlap must not keep a writer out: this is the
// starvation that a reader-preferring lock allows.
func TestReadGateWriterNotStarvedByOverlappingReaders(t *testing.T) {
	g := &ReadGate{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var inside atomic.Int32
	var wg sync.WaitGroup
	// 8 readers, each holds the gate for 20ms and comes straight back, so at
	// least one reader is inside at any time while no writer waits.
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 2 * time.Millisecond)
			for ctx.Err() == nil {
				if err := g.RLock(ctx); err != nil {
					return
				}
				inside.Add(1)
				time.Sleep(20 * time.Millisecond)
				inside.Add(-1)
				g.RUnlock()
			}
		}(i)
	}
	require.Eventually(t, func() bool { return inside.Load() > 0 }, time.Second, time.Millisecond)

	locked := make(chan int32, 1)
	go func() {
		g.Lock()
		locked <- inside.Load()
		g.Unlock()
	}()
	select {
	case n := <-locked:
		assert.Zero(t, n, "writer entered while readers were inside")
	case <-time.After(5 * time.Second):
		t.Fatal("writer starved by overlapping readers")
	}
	cancel()
	wg.Wait()
}

func TestReadGateWaitingWriterHoldsNewReaders(t *testing.T) {
	g := &ReadGate{}
	require.NoError(t, g.RLock(context.Background()))

	writerIn := make(chan struct{})
	writerOut := make(chan struct{})
	go func() {
		g.Lock()
		close(writerIn)
		<-writerOut
		g.Unlock()
	}()
	// wait until the writer is registered
	require.Eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.writers == 1
	}, time.Second, time.Millisecond)

	readerIn := make(chan struct{})
	go func() {
		if g.RLock(context.Background()) == nil {
			close(readerIn)
			g.RUnlock()
		}
	}()
	select {
	case <-readerIn:
		t.Fatal("new reader admitted while a writer waits")
	case <-writerIn:
		t.Fatal("writer admitted while a reader is inside")
	case <-time.After(50 * time.Millisecond):
	}

	g.RUnlock()
	select {
	case <-writerIn:
	case <-time.After(time.Second):
		t.Fatal("writer not admitted after the reader left")
	}
	select {
	case <-readerIn:
		t.Fatal("new reader admitted while the writer runs")
	case <-time.After(50 * time.Millisecond):
	}
	close(writerOut)
	select {
	case <-readerIn:
	case <-time.After(time.Second):
		t.Fatal("reader not admitted after the writer left")
	}
}

func TestReadGateReaderWaitHonorsContext(t *testing.T) {
	g := &ReadGate{}
	g.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, g.RLock(ctx), context.DeadlineExceeded)
	g.Unlock()
	// the canceled reader left no state behind
	require.NoError(t, g.RLock(context.Background()))
	g.RUnlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	assert.Zero(t, g.readers)
	assert.Zero(t, g.writers)
	assert.False(t, g.writing)
}

func TestReadGateWritersExcludeEachOther(t *testing.T) {
	g := &ReadGate{}
	var running, maxRunning atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.Lock()
			n := running.Add(1)
			for {
				m := maxRunning.Load()
				if n <= m || maxRunning.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			running.Add(-1)
			g.Unlock()
		}()
	}
	wg.Wait()
	assert.EqualValues(t, 1, maxRunning.Load())
	require.NoError(t, g.RLock(context.Background()))
	g.RUnlock()
}
