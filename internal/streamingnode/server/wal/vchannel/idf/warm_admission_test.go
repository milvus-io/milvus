package idf

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// Provide one segment per target. Keep the real lazy materialization, provider
// sharing, admission and publication paths, replacing just the two I/O calls.
func mockWarmLoads(t *testing.T, capacity int, read func(context.Context, storage.ChunkManager) error) <-chan struct{} {
	t.Helper()
	limiter := NewProvider(nil).sealedStatsLoadLimiter
	original := limiter.Cap()
	t.Cleanup(func() { limiter.SetCapacity(original) })
	limiter.SetCapacity(capacity)
	lookups := make(chan struct{}, 16)
	mockSealedResources(t, func(context.Context, qviews.DataVersion) ([]*datapb.StreamingNodeBM25Resource, error) {
		lookups <- struct{}{}
		return []*datapb.StreamingNodeBM25Resource{{SegmentId: 1}}, nil
	})
	patch := mockey.Mock(loadSealedSegmentStats).To(func(ctx context.Context, cm storage.ChunkManager, _ *datapb.StreamingNodeBM25Resource, _ ...bm25Stats) (bm25Stats, error) {
		return nil, read(ctx, cm)
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return lookups
}

func TestPrewarmReservesForegroundCapacityAcrossProviders(t *testing.T) {
	const capacity = 4
	started := make(chan struct{}, capacity)
	finish := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(finish) })
	defer unblock()
	var foreground storage.ChunkManager
	var queries atomic.Int32
	lookups := mockWarmLoads(t, capacity, func(ctx context.Context, cm storage.ChunkManager) error {
		if cm == foreground {
			queries.Add(1)
			return nil
		}
		started <- struct{}{}
		select {
		case <-finish:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	query := newLazyOracle(t)
	foreground = query.provider.chunkManager
	pending := make([]<-chan error, capacity)
	for i := range pending {
		r := newLazyOracle(t)
		pending[i] = startPrewarm(t.Context(), r, r.currentVersion)
	}
	require.Eventually(t, func() bool { return len(lookups) == capacity && len(started) >= 2 }, time.Second, time.Millisecond)
	// Give every provider the chance to contend before the query arrives.
	require.Never(t, func() bool { return len(started) > 2 }, 30*time.Millisecond, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, query.ensureMaterialized(ctx))
	require.EqualValues(t, 1, queries.Load())
	require.Equal(t, 2, query.provider.sealedStatsLoadLimiter.Current())
	unblock()
	for _, done := range pending {
		require.NoError(t, <-done)
	}
	require.Len(t, started, capacity)
	require.Zero(t, query.provider.sealedStatsLoadLimiter.Current())
}

func TestPrewarmAtCapacityOneLeavesTargetCold(t *testing.T) {
	var reads atomic.Int32
	mockWarmLoads(t, 1, func(context.Context, storage.ChunkManager) error {
		reads.Add(1)
		return nil
	})
	r := newLazyOracle(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, <-startPrewarm(ctx, r, r.currentVersion))
	require.Zero(t, reads.Load())
	require.Nil(t, r.currentStats)
	require.NoError(t, r.ensureMaterialized(ctx))
	require.EqualValues(t, 1, reads.Load())
	require.NotNil(t, r.currentStats)
}

func TestPrewarmQueuedTargetAdmitsSharingQuery(t *testing.T) {
	busy, finish := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(finish) })
	defer unblock()
	var blocked storage.ChunkManager
	var reads atomic.Int32
	lookups := mockWarmLoads(t, 2, func(ctx context.Context, cm storage.ChunkManager) error {
		if cm != blocked {
			reads.Add(1)
			return nil
		}
		close(busy)
		select {
		case <-finish:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	first, second := newLazyOracle(t), newLazyOracle(t)
	blocked = first.provider.chunkManager
	a := startPrewarm(t.Context(), first, first.currentVersion)
	select {
	case <-busy:
	case <-time.After(time.Second):
		t.Fatal("first background read did not start")
	}
	b := startPrewarm(t.Context(), second, second.currentVersion)
	require.Eventually(t, func() bool { return len(lookups) == 2 }, time.Second, time.Millisecond)
	require.Never(t, func() bool { return reads.Load() > 0 }, 30*time.Millisecond, time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, second.ensureMaterialized(ctx))
	require.NoError(t, <-b)
	require.EqualValues(t, 1, reads.Load())
	require.Len(t, lookups, 2, "the query must join the queued materialization")
	unblock()
	require.NoError(t, <-a)
}

func TestPrewarmBudgetTracksSharedReadsAndResize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newSealedStatsLoadLimiter(3)
		first, second := &warmReadDemand{}, &warmReadDemand{}
		require.NoError(t, limiter.acquire(t.Context(), first))
		queued := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { done <- limiter.acquire(ctx, second) }()
			synctest.Wait()
			return done
		}
		waiting := queued(t.Context())
		require.Empty(t, waiting)
		limiter.changeQueries(first, 1)
		require.NoError(t, <-waiting, "the shared read now serves a query")
		limiter.changeQueries(first, -1)
		// Both outstanding reads count as background. Returning just one
		// cannot admit a third background read at this capacity.
		limiter.release(second)
		ctx, cancel := context.WithCancel(t.Context())
		waiting = queued(ctx)
		require.Empty(t, waiting)
		cancel()
		require.ErrorIs(t, <-waiting, context.Canceled)
		waiting = queued(t.Context())
		require.Empty(t, waiting)
		limiter.SetCapacity(4)
		require.NoError(t, <-waiting)
		limiter.release(first)
		limiter.release(second)
		require.Zero(t, limiter.Current())
	})
}

func TestPrewarmRechecksCapacityWhenLastQueryLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := newSealedStatsLoadLimiter(2)
		require.NoError(t, limiter.acquire(t.Context(), nil))
		defer limiter.release(nil)
		warm := &warmReadDemand{}
		limiter.changeQueries(warm, 1)
		limiter.changeQueries(warm, 1)
		limiter.SetCapacity(1)

		done := make(chan error, 1)
		go func() { done <- limiter.acquire(t.Context(), warm) }()
		synctest.Wait()
		require.Empty(t, done)
		limiter.changeQueries(warm, -1)
		synctest.Wait()
		require.Empty(t, done, "one query is still waiting")
		limiter.changeQueries(warm, -1)
		synctest.Wait()
		require.Len(t, done, 1, "pure warm must stop even while the unrelated read is active")
		require.Same(t, errNoWarmCapacity, <-done)
		require.Equal(t, 1, limiter.Current())
	})
}

func TestPrewarmShrinkDrainsAndDiscardsPartialAggregate(t *testing.T) {
	for _, advance := range []bool{false, true} {
		t.Run(map[bool]string{false: "same_target", true: "superseded"}[advance], func(t *testing.T) {
			r := newLazyOracle(t)
			limiter := newSealedStatsLoadLimiter(2)
			r.provider.sealedStatsLoadLimiter = limiter
			var lookups atomic.Int32
			mockSealedResources(t, func(context.Context, qviews.DataVersion) ([]*datapb.StreamingNodeBM25Resource, error) {
				lookups.Add(1)
				return []*datapb.StreamingNodeBM25Resource{{SegmentId: 1}, {SegmentId: 2}}, nil
			})
			entered, finish := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(finish) })
			var reads atomic.Int32
			patch := mockey.Mock(loadSealedSegmentStats).To(func(context.Context, storage.ChunkManager, *datapb.StreamingNodeBM25Resource, ...bm25Stats) (bm25Stats, error) {
				if reads.Add(1) == 1 {
					close(entered)
					<-finish // A completed read may return success after cancellation.
				}
				return nil, nil
			}).Build()
			defer patch.UnPatch()
			defer r.Close()
			defer unblock()

			// Wait for the second admission to observe the resize before
			// advancing the target or joining the draining flight.
			skipped := make(chan struct{}, 1)
			var acquire func(*sealedStatsLoadLimiter, context.Context, *warmReadDemand) error
			observe := mockey.Mock((*sealedStatsLoadLimiter).acquire).Origin(&acquire).To(func(l *sealedStatsLoadLimiter, ctx context.Context, warm *warmReadDemand) error {
				err := acquire(l, ctx, warm)
				if err == errNoWarmCapacity {
					skipped <- struct{}{}
				}
				return err
			}).Build()
			defer observe.UnPatch()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := startPrewarm(ctx, r, r.currentVersion)
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("first read never started")
			}
			limiter.SetCapacity(1)
			select {
			case <-skipped:
			case <-ctx.Done():
				t.Fatal("queued read did not observe resize")
			}
			if advance {
				require.NoError(t, r.PrepareDataVersion(ctx, qviews.DataVersion{StreamingVersion: 11}))
			}
			query := make(chan error, 1)
			go func() { query <- r.ensureMaterialized(ctx) }()
			if !advance {
				require.Eventually(t, func() bool {
					r.mu.RLock()
					defer r.mu.RUnlock()
					return r.materialization != nil && r.materialization.waiters == 2
				}, time.Second, time.Millisecond)
			}
			require.Equal(t, 1, limiter.Current())
			require.Empty(t, done)
			unblock()
			warmErr := <-done
			require.NoError(t, <-query)
			require.EqualValues(t, 2, lookups.Load(), "query must restart with a complete aggregate")
			require.EqualValues(t, 3, reads.Load())
			require.Zero(t, limiter.Current())
			if advance {
				require.ErrorIs(t, warmErr, context.Canceled)
			} else {
				require.NoError(t, warmErr)
			}
		})
	}
}
