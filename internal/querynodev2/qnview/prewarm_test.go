//go:build test && dynamic

package qnview

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type prewarmSegmentManager struct {
	*mockSegmentManager
	prewarm func(context.Context, qviews.QueryViewKey, *viewpb.QueryViewOfQueryNode) error
}

func (m *prewarmSegmentManager) Prewarm(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode) error {
	return m.prewarm(ctx, key, view)
}

func (*prewarmSegmentManager) Close() {}

func TestPrewarmHandlerRetainsResourcesThroughViewDrop(t *testing.T) {
	manager := &prewarmSegmentManager{mockSegmentManager: newMockSegmentManager()}
	h := NewQNQueryViewHandler(manager)
	view := newPreparingQNView(1, 1)
	key := view.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: view}})
	req, _ := manager.getAcquired(key)
	req.OnReady(map[int64][]int64{10: {1000, 1001}, 20: {2000}})
	failure := viewerror.NewUnknownError("injected prewarm failure")
	manager.prewarm = func(ctx context.Context, actual qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		require.Equal(t, key, actual)
		h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1)}})
		require.Zero(t, manager.releasedCount())
		require.NoError(t, ctx.Err())
		return failure
	}
	err := h.Prewarm(t.Context(), &viewpb.PrewarmOnViewRequest{ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()})
	require.Same(t, failure, err)
	require.Equal(t, 1, manager.releasedCount(), "failed requests also release their lease")
}

func TestPrewarmWaitsBeforeBorrowingAcrossHandlers(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ready := func() (*QNQueryViewHandler, *prewarmSegmentManager, *viewpb.PrewarmOnViewRequest) {
		manager := &prewarmSegmentManager{mockSegmentManager: newMockSegmentManager()}
		h := NewQNQueryViewHandler(manager)
		view := newPreparingQNView(1, 1)
		key := view.QueryViewKey()
		h.ApplyViews([]handler.ApplyView{{View: view}})
		req, _ := manager.getAcquired(key)
		req.OnReady(map[int64][]int64{10: {1000, 1001}, 20: {2000}})
		return h, manager, &viewpb.PrewarmOnViewRequest{ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}
	}
	drop := func(h *QNQueryViewHandler) {
		h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1)}})
	}
	first, running, req := ready()
	started, finish := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(finish) })
	defer unblock()
	running.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		close(started)
		<-finish // Native cancellation does not imply the future has drained.
		return ctx.Err()
	}
	active, cancelActive := context.WithCancel(ctx)
	defer cancelActive()
	drained := make(chan error, 1)
	go func() { drained <- first.Prewarm(active, req) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first prewarm did not start")
	}
	cancelActive()
	drop(first)
	require.Zero(t, running.releasedCount())

	second, queued, next := ready()
	entered := make(chan struct{}, 1)
	queued.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	waiting, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- second.Prewarm(waiting, next) }()
	select {
	case <-entered:
		t.Error("queued request reached the segment manager before the native worker drained")
	case <-time.After(50 * time.Millisecond):
	}
	retired := make(chan error, 1)
	go func() { retired <- second.Prewarm(ctx, next) }()
	drop(second)
	require.Equal(t, 1, queued.releasedCount(), "queued prewarm must not hold a View lease")
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("canceled request waited for another handler")
	}
	require.Zero(t, running.releasedCount())
	unblock()
	require.ErrorIs(t, <-drained, context.Canceled)
	require.Equal(t, 1, running.releasedCount())
	require.True(t, viewerror.AsViewError(<-retired).IsViewInvalidated())
	require.Empty(t, entered)
}

func withPrewarmConcurrency(t *testing.T, concurrency int) int {
	t.Helper()
	prev := PrewarmConcurrency()
	effective := ConfigurePrewarmConcurrency(concurrency)
	t.Cleanup(func() {
		ConfigurePrewarmConcurrency(prev)
	})
	return effective
}

func newReadyPrewarmHandler(shardID, version int64) (*QNQueryViewHandler, *prewarmSegmentManager, *viewpb.PrewarmOnViewRequest) {
	manager := &prewarmSegmentManager{mockSegmentManager: newMockSegmentManager()}
	h := NewQNQueryViewHandler(manager)
	view := newPreparingQNView(shardID, version)
	key := view.QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: view}})
	req, _ := manager.getAcquired(key)
	req.OnReady(map[int64][]int64{10: {1000, 1001}, 20: {2000}})
	return h, manager, &viewpb.PrewarmOnViewRequest{ShardId: key.ShardID.IntoProto(), Version: key.QueryViewVersion.IntoProto()}
}

func TestPrewarmConcurrencyBounds(t *testing.T) {
	require.Equal(t, 1, PrewarmConcurrency())

	t.Run("non-positive values fall back to 1", func(t *testing.T) {
		for _, invalid := range []int{0, -1, -16} {
			effective := withPrewarmConcurrency(t, invalid)
			require.Equal(t, 1, effective)
			require.Equal(t, 1, PrewarmConcurrency())
		}
	})

	t.Run("positive resolved values are applied without re-clamping", func(t *testing.T) {
		effective := withPrewarmConcurrency(t, 6)
		require.Equal(t, 6, effective)
		require.Equal(t, 6, PrewarmConcurrency())
	})
}

func TestPrewarmConcurrencyAllowsNAndQueuesNext(t *testing.T) {
	const limit = 3
	require.Equal(t, limit, withPrewarmConcurrency(t, limit))

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	h, manager, req := newReadyPrewarmHandler(1, 1)
	var active atomic.Int32
	var maxActive atomic.Int32
	started := make(chan chan struct{}, limit+2)
	manager.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		release := make(chan struct{})
		started <- release
		defer active.Add(-1)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Launch N+1 concurrent prewarm requests.
	done := make([]chan error, limit+1)
	for i := range done {
		done[i] = make(chan error, 1)
		go func(ch chan error) { ch <- h.Prewarm(ctx, req) }(done[i])
	}

	releases := make([]chan struct{}, 0, limit)
	for range limit {
		select {
		case rel := <-started:
			releases = append(releases, rel)
		case <-ctx.Done():
			t.Fatal("timed out waiting for N concurrent prewarm requests to start")
		}
	}
	require.EqualValues(t, limit, maxActive.Load())

	// The (N+1)-th request must stay queued until one slot frees.
	select {
	case <-started:
		t.Fatal("(N+1)-th prewarm started while all N slots were occupied")
	case <-time.After(80 * time.Millisecond):
	}

	// Free one slot and verify the queued (N+1)-th request enters immediately.
	close(releases[0])
	select {
	case rel := <-started:
		releases = append(releases, rel)
	case <-ctx.Done():
		t.Fatal("queued (N+1)-th prewarm did not enter after a slot freed")
	}

	for _, rel := range releases[1:] {
		close(rel)
	}
	for i, ch := range done {
		select {
		case err := <-ch:
			require.NoError(t, err, "request %d failed", i)
		case <-ctx.Done():
			t.Fatalf("request %d did not finish", i)
		}
	}
	require.EqualValues(t, limit, maxActive.Load())
}

func TestPrewarmCancelOneUnderConcurrencyLeavesSiblingsUnaffected(t *testing.T) {
	require.Equal(t, 2, withPrewarmConcurrency(t, 2))

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	h1, m1, req1 := newReadyPrewarmHandler(1, 1)
	h2, m2, req2 := newReadyPrewarmHandler(2, 1)

	r1Started := make(chan struct{})
	m1.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		close(r1Started)
		<-ctx.Done()
		return ctx.Err()
	}

	r2Started := make(chan struct{})
	r2Release := make(chan struct{})
	r3Started := make(chan struct{})
	r3Release := make(chan struct{})
	var m2Calls atomic.Int32
	m2.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		if m2Calls.Add(1) == 1 {
			close(r2Started)
			select {
			case <-r2Release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		close(r3Started)
		select {
		case <-r3Release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	r1Ctx, cancelR1 := context.WithCancel(ctx)
	defer cancelR1()
	r1Done := make(chan error, 1)
	r2Done := make(chan error, 1)
	go func() { r1Done <- h1.Prewarm(r1Ctx, req1) }()
	go func() { r2Done <- h2.Prewarm(ctx, req2) }()

	select {
	case <-r1Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for request 1 to start")
	}
	select {
	case <-r2Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for request 2 to start")
	}

	// Queue a 3rd request while both slots are occupied.
	r3Done := make(chan error, 1)
	go func() { r3Done <- h2.Prewarm(ctx, req2) }()
	select {
	case <-r3Started:
		t.Fatal("third prewarm started while both slots were occupied")
	case <-time.After(60 * time.Millisecond):
	}

	// Cancel only request 1: its slot frees for request 3 while request 2 stays healthy.
	cancelR1()
	select {
	case err := <-r1Done:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("timed out waiting for canceled request 1")
	}
	select {
	case <-r3Started:
	case <-ctx.Done():
		t.Fatal("queued third prewarm did not take canceled request's slot")
	}
	require.Empty(t, r2Done, "sibling request 2 must remain running")

	close(r2Release)
	close(r3Release)
	select {
	case err := <-r2Done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for sibling request 2")
	}
	select {
	case err := <-r3Done:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("timed out waiting for queued request 3")
	}
}

func TestPrewarmHandlerShutdownDrainsMultipleConcurrentRequests(t *testing.T) {
	const limit = 3
	require.Equal(t, limit, withPrewarmConcurrency(t, limit))

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	h, manager, req := newReadyPrewarmHandler(1, 1)
	started := make(chan struct{}, limit)
	canceled := make(chan struct{}, limit)
	allowExit := make(chan struct{})
	manager.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		started <- struct{}{}
		<-ctx.Done()
		canceled <- struct{}{}
		<-allowExit
		return ctx.Err()
	}

	activeDone := make([]chan error, limit)
	for i := range activeDone {
		activeDone[i] = make(chan error, 1)
		go func(ch chan error) { ch <- h.Prewarm(ctx, req) }(activeDone[i])
	}
	for range limit {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("timed out waiting for active prewarm requests")
		}
	}

	// Queue a 4th request and deterministically wait until it is registered as a waiter.
	queuedDone := make(chan error, 1)
	go func() { queuedDone <- h.Prewarm(ctx, req) }()
	require.Eventually(t, func() bool {
		return nativePrewarmSlots.waiterCount() == 1
	}, 2*time.Second, time.Millisecond)

	// Start handler shutdown with an already-canceled migration window so drain() runs immediately.
	closeCtx, cancelClose := context.WithCancel(ctx)
	cancelClose()
	closeDone := make(chan error, 1)
	go func() { closeDone <- h.Close(closeCtx) }()

	// Queued request must be rejected immediately without waiting for active requests.
	select {
	case err := <-queuedDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("queued prewarm did not abort on shutdown")
	}

	// All N active requests must receive cancellation.
	for range limit {
		select {
		case <-canceled:
		case <-ctx.Done():
			t.Fatal("active prewarm did not receive shutdown cancellation")
		}
	}

	// New prewarm requests must be rejected after shutdown begins.
	require.ErrorIs(t, h.Prewarm(ctx, req), context.Canceled)

	// Handler must not release the View or finish closing until all N active prewarms exit.
	select {
	case <-h.closed:
		t.Fatal("handler closed before active concurrent prewarms finished")
	case <-time.After(60 * time.Millisecond):
	}
	require.Zero(t, manager.releasedCount())

	close(allowExit)
	for i, ch := range activeDone {
		select {
		case err := <-ch:
			require.ErrorIs(t, err, context.Canceled, "active request %d", i)
		case <-ctx.Done():
			t.Fatalf("active request %d did not exit", i)
		}
	}
	require.Equal(t, 1, manager.releasedCount())
	key := qviews.QueryViewKey{
		ShardID:          qviews.FromProtoShardID(req.GetShardId()),
		QueryViewVersion: qviews.FromProtoQueryViewVersion(req.GetVersion()),
	}
	manager.invokeReleaseCallback(key)
	awaitShutdown(t, h.closed)
	select {
	case err := <-closeDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("timed out waiting for Close to return")
	}
	require.NoError(t, h.Close(ctx))

	// Verify all N slots were returned cleanly by acquiring all N concurrently on a fresh handler.
	other, otherMgr, otherReq := newReadyPrewarmHandler(2, 1)
	otherStarted := make(chan struct{}, limit)
	otherRelease := make(chan struct{})
	otherMgr.prewarm = func(ctx context.Context, _ qviews.QueryViewKey, _ *viewpb.QueryViewOfQueryNode) error {
		otherStarted <- struct{}{}
		select {
		case <-otherRelease:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	otherDone := make([]chan error, limit)
	for i := range otherDone {
		otherDone[i] = make(chan error, 1)
		go func(ch chan error) { ch <- other.Prewarm(ctx, otherReq) }(otherDone[i])
	}
	for range limit {
		select {
		case <-otherStarted:
		case <-ctx.Done():
			t.Fatal("leaked prewarm slot: could not acquire all N slots concurrently after shutdown")
		}
	}
	close(otherRelease)
	for i, ch := range otherDone {
		select {
		case err := <-ch:
			require.NoError(t, err, "post-shutdown request %d", i)
		case <-ctx.Done():
			t.Fatalf("post-shutdown request %d did not finish", i)
		}
	}
}

func TestPrewarmHandlerCloseWaitsForSlotReleaseAfterViewDropped(t *testing.T) {
	require.Equal(t, 2, withPrewarmConcurrency(t, 2))

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	mockey.PatchConvey("Close blocks on prewarmWG even after all views are Dropped while a prewarm still holds a slot", t, func() {
		h, manager, req := newReadyPrewarmHandler(1, 1)
		key := qviews.QueryViewKey{
			ShardID:          qviews.FromProtoShardID(req.GetShardId()),
			QueryViewVersion: qviews.FromProtoQueryViewVersion(req.GetVersion()),
		}

		// Pause an admitted Prewarm inside AcquireReadyView (after prewarmWG.Add(1)
		// and slot acquisition, without holding a View lease) so drain()'s view
		// drop completes while this request still holds a prewarm slot.
		enteredAcquire := make(chan struct{})
		releaseAcquire := make(chan struct{})
		mockey.Mock((*QNQueryViewHandler).AcquireReadyView).To(func(_ *QNQueryViewHandler, _ context.Context, _ qviews.ShardID, _ qviews.QueryViewVersion) (*QueryViewLease, error) {
			close(enteredAcquire)
			<-releaseAcquire
			return nil, context.Canceled
		}).Build()

		prewarmDone := make(chan error, 1)
		go func() { prewarmDone <- h.Prewarm(ctx, req) }()
		select {
		case <-enteredAcquire:
		case <-ctx.Done():
			t.Fatal("timed out waiting for Prewarm to enter AcquireReadyView")
		}

		closeCtx, cancelClose := context.WithCancel(ctx)
		cancelClose()
		closeDone := make(chan error, 1)
		go func() { closeDone <- h.Close(closeCtx) }()

		// Wait for drain() to release the View (no lease is held), then complete OnDropped.
		require.Eventually(t, func() bool {
			return manager.releasedCount() == 1
		}, 2*time.Second, time.Millisecond)
		manager.invokeReleaseCallback(key)

		// Even though the View is fully Dropped and segMgr.Close() can finish,
		// h.closed must stay open until the in-flight Prewarm releases its slot.
		select {
		case <-h.closed:
			t.Fatal("handler closed before admitted Prewarm released its slot")
		case <-time.After(60 * time.Millisecond):
		}

		close(releaseAcquire)
		select {
		case err := <-prewarmDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("timed out waiting for Prewarm to exit")
		}
		awaitShutdown(t, h.closed)
		select {
		case err := <-closeDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-ctx.Done():
			t.Fatal("timed out waiting for Close to return")
		}
		require.NoError(t, h.Close(ctx))
	})
}

func TestPrewarmSlotLimiterFIFOOrder(t *testing.T) {
	limiter := newPrewarmSlotLimiter(1)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	releaseFirst, err := limiter.acquire(ctx, context.Background())
	require.NoError(t, err)

	const waiters = 3
	granted := make(chan int, waiters)
	releases := make([]chan struct{}, waiters)
	done := make([]chan error, waiters)
	for i := range waiters {
		releases[i] = make(chan struct{})
		done[i] = make(chan error, 1)
		go func(idx int) {
			rel, err := limiter.acquire(ctx, context.Background())
			if err != nil {
				done[idx] <- err
				return
			}
			granted <- idx
			<-releases[idx]
			rel()
			done[idx] <- nil
		}(i)
		require.Eventually(t, func() bool {
			return limiter.waiterCount() == i+1
		}, 2*time.Second, time.Millisecond)
	}

	releaseFirst()
	for expected := range waiters {
		select {
		case got := <-granted:
			require.Equal(t, expected, got, "waiters must be granted in FIFO order")
			close(releases[got])
			select {
			case err := <-done[got]:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatalf("timed out waiting for waiter %d to finish", got)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for waiter %d", expected)
		}
	}
}

func TestPrewarmSlotLimiterCancelRaceWithGrant(t *testing.T) {
	limiter := newPrewarmSlotLimiter(1)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	// Deterministic check of cancelWaiter when target was already popped and granted.
	releaseHolder, err := limiter.acquire(ctx, context.Background())
	require.NoError(t, err)

	// Queue waiter W1 and waiter W2 directly on limiter to deterministically trigger
	// the race where W1 was popped by release() before W1 calls cancelWaiter().
	w1 := &prewarmSlotWaiter{ready: make(chan struct{})}
	w2 := &prewarmSlotWaiter{ready: make(chan struct{})}
	limiter.mu.Lock()
	limiter.waiters = append(limiter.waiters, w1, w2)
	limiter.mu.Unlock()

	// Holder releases -> pops W1, increments inFlight=1, closes w1.ready; W2 stays queued.
	releaseHolder()
	select {
	case <-w1.ready:
	case <-ctx.Done():
		t.Fatal("timed out waiting for W1 grant")
	}
	require.Equal(t, 1, limiter.waiterCount())

	// Simulate W1 choosing ctx.Done() instead of w1.ready in select: cancelWaiter
	// must notice W1 is no longer in waiters and hand the slot to W2 immediately.
	require.ErrorIs(t, limiter.cancelWaiter(w1, context.Canceled), context.Canceled)
	select {
	case <-w2.ready:
	case <-ctx.Done():
		t.Fatal("slot lost: W2 was not granted after W1 canceled concurrently with grant")
	}
	limiter.release()

	// Stress the concurrent release vs cancel race under -race and verify zero slot leak.
	for range 50 {
		rel, err := limiter.acquire(ctx, context.Background())
		require.NoError(t, err)
		cCtx, cancel := context.WithCancel(ctx)
		wDone := make(chan error, 1)
		go func() {
			r, err := limiter.acquire(cCtx, context.Background())
			if err == nil {
				r()
			}
			wDone <- err
		}()
		require.Eventually(t, func() bool {
			return limiter.waiterCount() == 1
		}, time.Second, time.Microsecond)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); rel() }()
		go func() { defer wg.Done(); cancel() }()
		wg.Wait()
		select {
		case <-wDone:
		case <-ctx.Done():
			t.Fatal("timed out waiting for stress waiter to finish")
		}
	}

	// Verify the single slot is still completely available after stress iterations.
	rel, err := limiter.acquire(ctx, context.Background())
	require.NoError(t, err)
	rel()
}

func TestPrewarmSlotLimiterResizeWhileInFlight(t *testing.T) {
	type acquireResult struct {
		release func()
		err     error
	}

	limiter := newPrewarmSlotLimiter(1)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	// Grow capacity from 1 -> 3 while 1 is active and 2 are queued.
	rel1, err := limiter.acquire(ctx, context.Background())
	require.NoError(t, err)

	acquired := make(chan acquireResult, 4)
	for i := range 2 {
		go func() {
			r, err := limiter.acquire(ctx, context.Background())
			acquired <- acquireResult{release: r, err: err}
		}()
		require.Eventually(t, func() bool {
			return limiter.waiterCount() == i+1
		}, 2*time.Second, time.Millisecond)
	}

	require.Equal(t, 3, limiter.setCapacity(3))
	recvAcquire := func(ch <-chan acquireResult, msg string) func() {
		t.Helper()
		select {
		case res := <-ch:
			require.NoError(t, res.err)
			return res.release
		case <-ctx.Done():
			t.Fatal(msg)
			return nil
		}
	}
	rel2 := recvAcquire(acquired, "timed out waiting for waiter 2 after grow")
	rel3 := recvAcquire(acquired, "timed out waiting for waiter 3 after grow")
	require.Equal(t, 0, limiter.waiterCount())

	// Queue a 4th waiter while all 3 slots are occupied, then shrink capacity 3 -> 1.
	w4Done := make(chan acquireResult, 1)
	go func() {
		r, err := limiter.acquire(ctx, context.Background())
		w4Done <- acquireResult{release: r, err: err}
	}()
	require.Eventually(t, func() bool {
		return limiter.waiterCount() == 1
	}, 2*time.Second, time.Millisecond)

	require.Equal(t, 1, limiter.setCapacity(1))

	// Releasing 1st (inFlight 3->2) and 2nd (inFlight 2->1) must keep W4 queued.
	rel1()
	rel2()
	select {
	case res := <-w4Done:
		if res.release != nil {
			res.release()
		}
		t.Fatalf("waiter entered while inFlight >= shrunken capacity (err=%v)", res.err)
	case <-time.After(50 * time.Millisecond):
	}

	// Releasing 3rd (inFlight 1->0 < 1) must wake W4 cleanly.
	rel3()
	rel4 := recvAcquire(w4Done, "waiter did not wake after inFlight drained below shrunken capacity")
	rel4()
}
