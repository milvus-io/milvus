package globalstats

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMain(m *testing.M) {
	// Initialize the process configuration outside the synctest bubbles.
	getFileLoadLimiter()
	os.Exit(m.Run())
}

func TestFileLoadConcurrency(t *testing.T) {
	paramtable.Init()
	require.Equal(t, 64, fileLoadConcurrency(16, 4))
	require.Equal(t, 8, fileLoadConcurrency(16, 0.5))
	require.Equal(t, 1, fileLoadConcurrency(1, 0.5))
	require.Equal(t, 1, fileLoadConcurrency(0, 4))
	require.Equal(t, 1, fileLoadConcurrency(16, 0))
}

func TestFileLoadLimiterHotReload(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	key := params.QueryViewCfg.GlobalStatsLoadConcurrencyRatio.Key
	limiter := getFileLoadLimiter()
	t.Cleanup(func() {
		for limiter.Current() > 0 {
			limiter.Release()
		}
		require.NoError(t, params.Reset(key))
	})

	cpu := hardware.GetCPUNum()
	require.NoError(t, params.Save(key, "1"))
	require.Equal(t, cpu, limiter.Cap())
	for range cpu {
		require.NoError(t, limiter.Acquire(context.Background()))
	}
	require.False(t, limiter.TryAcquire())

	require.NoError(t, params.Save(key, "2"))
	require.Equal(t, cpu*2, limiter.Cap())
	require.True(t, limiter.TryAcquire())

	require.NoError(t, params.Save(key, "1"))
	require.Equal(t, cpu, limiter.Cap())
	require.Equal(t, cpu+1, limiter.Current())
	require.False(t, limiter.TryAcquire())
	limiter.Release()
	require.False(t, limiter.TryAcquire())
	limiter.Release()
	require.True(t, limiter.TryAcquire())
	require.Same(t, limiter, getFileLoadLimiter())
}

func TestMainFilesShareProcessLimitAcrossShards(t *testing.T) {
	limiter := getFileLoadLimiter()
	defer limiter.SetCapacity(limiter.Cap())
	limiter.SetCapacity(2)
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		unblock := make(chan struct{})
		resume := sync.OnceFunc(func() { close(unblock) })
		read := func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
			reads.Add(1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-unblock:
				return oneRow(7), nil
			}
		}
		a, b := NewManager("", read, nil), NewManager("", read, nil)
		defer resume()
		info := descriptor(1)
		info.Main, info.Partitions[0].Main, info.DroppedPartitions = 11, 12, []int64{10}
		done := make(chan error, 1)
		go func() {
			h, err := a.Acquire(t.Context(), info.IntoProto(), nil)
			if err == nil {
				err = h.Release(t.Context())
			}
			done <- err
		}()
		synctest.Wait()
		require.EqualValues(t, 2, reads.Load(), "the main and drop subtraction can run together")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		other := make(chan error, 1)
		go func() {
			h, err := b.Acquire(ctx, info.IntoProto(), nil)
			if err == nil {
				err = h.Release(t.Context())
			}
			other <- err
		}()
		synctest.Wait()
		require.EqualValues(t, 2, reads.Load(), "another shard cannot exceed the process limit")
		cancel()
		require.ErrorIs(t, <-other, context.Canceled)
		require.Empty(t, b.objects)
		resume()
		require.NoError(t, <-done)
		synctest.Wait()
		require.Zero(t, limiter.Current())
		peer, err := b.Acquire(t.Context(), info.IntoProto(), nil)
		require.NoError(t, err)
		defer peer.Release(t.Context())
		require.EqualValues(t, 4, reads.Load(), "each shard owns its own objects")
	})
}

func TestDiffFilesShareFlightsAcrossVersions(t *testing.T) {
	limiter := getFileLoadLimiter()
	defer limiter.SetCapacity(limiter.Cap())
	limiter.SetCapacity(4)
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		unblock := make(chan struct{})
		resume := sync.OnceFunc(func() { close(unblock) })
		m := NewManager("", func(ctx context.Context, _ string) (storage.BM25StatsReader, error) {
			reads.Add(1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-unblock:
				return oneRow(7), nil
			}
		}, nil)
		defer resume()
		acquire := func(v int64) *Handle {
			info := descriptor(v, 101, 102)
			h, err := m.Acquire(t.Context(), info.IntoProto(), nil)
			require.NoError(t, err)
			return h
		}
		a, b := acquire(1), acquire(2)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 2)
		go func() { done <- a.PreparePartitions(ctx, nil) }()
		synctest.Wait()
		require.EqualValues(t, 2, reads.Load())
		go func() { done <- b.PreparePartitions(t.Context(), nil) }()
		synctest.Wait()
		require.Equal(t, 2, limiter.Current(), "waiters on existing reads consume no permits")
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Nil(t, a.scoped)
		require.NoError(t, a.Release(t.Context()))
		resume()
		require.NoError(t, <-done)
		require.EqualValues(t, 2, reads.Load())
		require.Zero(t, limiter.Current())
		stats, err := b.SelectTerms([]uint32{7})
		require.NoError(t, err)
		require.EqualValues(t, 2, stats.NumRow())
		c := acquire(3)
		require.NoError(t, c.PreparePartitions(t.Context(), nil))
		require.EqualValues(t, 2, reads.Load(), "a later version reuses both cached files")
		require.NoError(t, c.Release(t.Context()))
		require.NoError(t, b.Release(t.Context()))
		require.Empty(t, m.objects)
	})
}

func TestFileBatchFailureCancelsUnsharedReads(t *testing.T) {
	limiter := getFileLoadLimiter()
	defer limiter.SetCapacity(limiter.Cap())
	limiter.SetCapacity(2)
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		m := NewManager("/data", func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
			if path == testDiffPath(1) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			<-started
			return nil, merr.ErrServiceUnavailable
		}, nil)
		info := descriptor(1, 1, 2)
		h, err := m.Acquire(t.Context(), info.IntoProto(), nil)
		require.NoError(t, err)
		defer h.Release(t.Context())
		require.ErrorIs(t, h.PreparePartitions(t.Context(), nil), merr.ErrServiceUnavailable)
		synctest.Wait()
		require.Zero(t, limiter.Current())
		require.Nil(t, h.scoped)
		require.Empty(t, m.objects)
	})
}

func TestCanceledLoadKeepsSlotUntilReadExits(t *testing.T) {
	limiter := getFileLoadLimiter()
	defer limiter.SetCapacity(limiter.Cap())
	limiter.SetCapacity(1)
	synctest.Test(t, func(t *testing.T) {
		unblock := make(chan struct{})
		resume := sync.OnceFunc(func() { close(unblock) })
		var reads atomic.Int32
		m := NewManager("", func(context.Context, string) (storage.BM25StatsReader, error) {
			if reads.Add(1) == 1 {
				<-unblock // Simulate a storage read that ignores cancellation.
			}
			return oneRow(7), nil
		}, nil)
		defer resume()
		info := descriptor(1)
		info.Main, info.Partitions = 11, nil
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			h, err := m.Acquire(ctx, info.IntoProto(), nil)
			if err == nil {
				err = h.Release(t.Context())
			}
			done <- err
		}()
		synctest.Wait()
		require.EqualValues(t, 1, reads.Load())
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		go func() {
			h, err := m.Acquire(t.Context(), info.IntoProto(), nil)
			if err == nil {
				err = h.Release(t.Context())
			}
			done <- err
		}()
		synctest.Wait()
		require.EqualValues(t, 1, reads.Load())
		require.Equal(t, 1, limiter.Current())
		resume()
		require.NoError(t, <-done)
		require.EqualValues(t, 2, reads.Load())
		require.Zero(t, limiter.Current())
	})
}
