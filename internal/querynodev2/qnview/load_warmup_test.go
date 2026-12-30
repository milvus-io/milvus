package qnview

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type warmupCall struct {
	ctx  context.Context
	read segments.ReadState
	done chan error
}

func (*resourceTestRead) Prewarm(context.Context, []int64) error { return nil }

func recordWarmups(t *testing.T) <-chan warmupCall {
	calls := make(chan warmupCall, 8)
	mockey.Mock((*resourceTestRead).Prewarm).To(func(read *resourceTestRead, ctx context.Context, fields []int64) error {
		require.Empty(t, fields)
		call := warmupCall{ctx: ctx, read: read, done: make(chan error, 1)}
		calls <- call
		select {
		case err := <-call.done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}).Build()
	return calls
}

func awaitWarmup(t *testing.T, calls <-chan warmupCall) warmupCall {
	t.Helper()
	select {
	case call := <-calls:
		return call
	case <-time.After(5 * time.Second):
		t.Fatal("segment was not warmed")
		return warmupCall{}
	}
}

func expectNoWarmup(t *testing.T, calls <-chan warmupCall) {
	t.Helper()
	select {
	case <-calls:
		t.Fatal("unexpected warm")
	case <-time.After(100 * time.Millisecond):
	}
}

func startWarm(ctx context.Context, f *resourceTestFixture, req AcquireSegments) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f.manager.Prewarm(ctx, req.Key, req.View) }()
	return done
}

func TestPrewarmBorrowsReadStateAcrossViewReplacement(t *testing.T) {
	mockey.PatchConvey("one request keeps its old read while new views remain cold", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		old := f.acquire(1, 1, 1)
		f.await(t, 1)
		expectNoWarmup(t, warms)
		done := startWarm(t.Context(), f, old)
		call := awaitWarmup(t, warms)
		f.manager.mu.Lock()
		read := f.manager.views[old.Key].bindings[1000].prepared.read
		f.manager.mu.Unlock()
		require.Same(t, read, call.read)

		// Queries remain usable while prewarm runs.
		handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), old.Key, old.View, 0)
		require.NoError(t, err)
		handles[0].Release()
		next := f.acquire(2, 1, 1)
		f.await(t, 1)
		dropped := f.beginDrop(old)
		require.NoError(t, call.ctx.Err(), "view retirement cannot cancel an acquired read")
		expectNoWarmup(t, warms)
		call.done <- nil
		require.NoError(t, <-done)
		<-dropped
		require.EqualValues(t, 1, f.loads.Load())

		// A later explicit request may warm the same physical segment again.
		again := startWarm(t.Context(), f, next)
		awaitWarmup(t, warms).done <- nil
		require.NoError(t, <-again)
		expectNoWarmup(t, warms)
		f.drop(t, next)
	})
}

func TestPrewarmCancellationPreservesSharingQueries(t *testing.T) {
	mockey.PatchConvey("cancel stops prewarm after the final query releases its shared cache loads", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := startWarm(ctx, f, req)
		call := awaitWarmup(t, warms)
		handles, err := f.manager.AcquireSealedSegmentHandles(t.Context(), req.Key, req.View, 0)
		require.NoError(t, err)
		require.Same(t, call.read, SearchReadIdentity(handles[0]).read.read)
		releaseMerged := BorrowSearchHandle(handles[0])
		handles[0].Release()
		cancel()
		require.Never(t, func() bool { return call.ctx.Err() != nil }, 100*time.Millisecond, time.Millisecond)
		releaseMerged()
		require.ErrorIs(t, <-done, context.Canceled)
		require.ErrorIs(t, call.ctx.Err(), context.Canceled)
		f.drop(t, req)
	})
}

func TestPrewarmFailureDoesNotRequeueOrFollowReplacement(t *testing.T) {
	mockey.PatchConvey("only an explicit request can retry a failed pass", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		done := startWarm(t.Context(), f, req)
		err := errors.New("storage throttled")
		awaitWarmup(t, warms).done <- err
		require.ErrorIs(t, <-done, err)
		next := f.acquire(2, 1, 1)
		f.await(t, 1)
		f.drop(t, req)
		expectNoWarmup(t, warms)
		f.drop(t, next)
	})
}

func TestPrewarmHandlerCloseCancelsDuringMigration(t *testing.T) {
	mockey.PatchConvey("handler close cancels prewarm while the RPC and migration are still live", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		h := NewQNQueryViewHandler(f.manager)
		req := f.request(1, 1, 1)
		view := qviews.NewQueryViewAtQueryNode(req.Meta, req.View)
		reports := make(chan qviews.QueryViewState, 4)
		h.ApplyViews([]handler.ApplyView{{View: view, OnReport: func(v qviews.QueryViewAtWorkNode) {
			reports <- v.State()
		}}})
		select {
		case state := <-reports:
			require.Equal(t, qviews.QueryViewStateReady, state)
		case <-time.After(5 * time.Second):
			t.Fatal("view did not become ready")
		}

		warmReq := &viewpb.PrewarmOnViewRequest{ShardId: req.Key.ShardID.IntoProto(), Version: req.Key.QueryViewVersion.IntoProto()}
		rpcCtx, cancelRPC := context.WithCancel(t.Context())
		defer cancelRPC()
		warmed := make(chan error, 1)
		go func() { warmed <- h.Prewarm(rpcCtx, warmReq) }()
		call := awaitWarmup(t, warms)

		// A query keeps the running load alive throughout the start of
		// shutdown. A queued request must still leave without a lease.
		handles, err := f.manager.AcquireSealedSegmentHandles(rpcCtx, req.Key, req.View, 0)
		require.NoError(t, err)
		queued := make(chan error, 1)
		go func() { queued <- h.Prewarm(rpcCtx, warmReq) }()
		migrationCtx, cancelMigration := context.WithTimeout(t.Context(), 5*time.Second)
		closed := make(chan error, 1)
		go func() { closed <- h.Close(migrationCtx) }()
		defer func() {
			handles[0].Release()
			cancelMigration()
			cancelRPC()
			awaitShutdown(t, h.closed)
		}()

		select {
		case err := <-queued:
			require.ErrorIs(t, err, context.Canceled)
		case <-migrationCtx.Done():
			t.Fatal("queued request waited for the running read")
		}
		require.Empty(t, warmed)
		require.NoError(t, call.ctx.Err())
		handles[0].Release()
		select {
		case err := <-warmed:
			require.ErrorIs(t, err, context.Canceled)
		case <-migrationCtx.Done():
			t.Fatal("prewarm did not cancel during migration")
		}
		require.NoError(t, rpcCtx.Err())
		require.NoError(t, migrationCtx.Err())
		require.ErrorIs(t, call.ctx.Err(), context.Canceled)
		require.Equal(t, qviews.QueryViewStateReady, shutdownViewState(h, req.Key))
		require.ErrorIs(t, h.Prewarm(migrationCtx, warmReq), context.Canceled)
		require.Empty(t, warms)

		h.ApplyViews([]handler.ApplyView{{View: newDroppedQNView(1, 1)}})
		require.NoError(t, <-closed)
		require.EqualValues(t, 1, f.releases.Load())
	})
}

func TestPrewarmNodeCloseCancelsWithoutQueryConsumers(t *testing.T) {
	mockey.PatchConvey("node shutdown discards the request instead of persisting work", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		req := f.acquire(1, 1, 1)
		f.await(t, 1)
		done := startWarm(t.Context(), f, req)
		awaitWarmup(t, warms)
		closed := make(chan struct{})
		go func() { f.manager.Close(); close(closed) }()
		require.ErrorIs(t, <-done, context.Canceled)
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("node close blocked on prewarm")
		}
	})
}

// Expose AfterFunc registrations instead of allowing context to attach
// callbacks directly to its private cancelCtx through Value.
type warmRequestContext struct {
	context.Context
	callbacks atomic.Int32
}

func (*warmRequestContext) Value(any) any { return nil }

func (c *warmRequestContext) AfterFunc(f func()) func() bool {
	c.callbacks.Add(1)
	return context.AfterFunc(c.Context, f)
}

func TestPrewarmCancellationUsesOneCallbackPerRequest(t *testing.T) {
	mockey.PatchConvey("only the running read needs a cancellation callback", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		req := f.request(1, 1, 1)
		const count = 128
		f.ready = make(chan int32, count)
		p := req.View.Partitions[0]
		for i := 1; i < count; i++ {
			p.SegmentIds = append(p.SegmentIds, int64(1000+i))
			p.SegmentManifestVersions = append(p.SegmentManifestVersions, 1)
		}
		f.manager.Acquire(req)
		for range count {
			f.await(t, 1)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		request := &warmRequestContext{Context: ctx}
		done := startWarm(request, f, req)
		first := awaitWarmup(t, warms)
		first.done <- nil
		second := awaitWarmup(t, warms)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.ErrorIs(t, second.ctx.Err(), context.Canceled)
		require.Empty(t, warms)
		f.drop(t, req)
		require.EqualValues(t, count, f.releases.Load())
		require.EqualValues(t, 1, request.callbacks.Load())
	})
}

func awaitWarmDone(t *testing.T, done <-chan error, msg string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
		return nil
	}
}

func TestPrewarmConcurrentRequestsCancelIndependentlyAcrossSharedSegments(t *testing.T) {
	mockey.PatchConvey("sibling prewarm deferred handle does not mask cancellation or shutdown", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		req := f.request(1, 1, 1)
		f.ready = make(chan int32, 2)
		p := req.View.Partitions[0]
		p.SegmentIds = append(p.SegmentIds, 1001)
		p.SegmentManifestVersions = append(p.SegmentManifestVersions, 1)
		f.manager.Acquire(req)
		f.await(t, 1)
		f.await(t, 1)

		// Start R1; it enters its first segment (say S_a).
		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		done1 := startWarm(ctx1, f, req)
		call1 := awaitWarmup(t, warms)

		// Start R2 concurrently on the same two-segment View.
		ctx2, cancel2 := context.WithCancel(t.Context())
		defer cancel2()
		done2 := startWarm(ctx2, f, req)
		call2 := awaitWarmup(t, warms)

		// If R2 happened to pick the same first segment as R1, advance R2 to the
		// second segment so R1 warms S_a while R2 warms S_b (holding a deferred
		// handle on S_a).
		if call2.read == call1.read {
			call2.done <- nil
			call2 = awaitWarmup(t, warms)
			require.NotSame(t, call1.read, call2.read)
		}

		// Canceling R1 must immediately cancel call1 even though R2 still holds a
		// warm handle on call1's segment. R2 must remain unaffected.
		cancel1()
		require.ErrorIs(t, awaitWarmDone(t, done1, "canceled prewarm did not exit"), context.Canceled)
		require.ErrorIs(t, call1.ctx.Err(), context.Canceled)
		require.NoError(t, call2.ctx.Err())

		// Complete R2 cleanly (advancing through its remaining segment if any).
		call2.done <- nil
		select {
		case err := <-done2:
			require.NoError(t, err)
		case nextCall := <-warms:
			nextCall.done <- nil
			require.NoError(t, awaitWarmDone(t, done2, "sibling prewarm did not finish second segment"))
		case <-time.After(5 * time.Second):
			t.Fatal("sibling prewarm did not finish")
		}
		f.drop(t, req)
	})
}

func TestPrewarmConcurrentRequestsSharingSameSegmentRecheckCancelOnSiblingExit(t *testing.T) {
	mockey.PatchConvey("canceled warm sharing same base with sibling warm cancels as soon as sibling leaves warmUses while still holding segment handle", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)

		// Prepare a 2-segment View for R2 plus single-segment Views for each segment
		// so R1 can deterministically join R2's exact first segment while R2 still
		// has a second segment left to warm (keeping R2's handle on segment 1 held).
		f.ready = make(chan int32, 4)
		reqBoth := f.request(1, 1, 1)
		reqBoth.View.Partitions[0].SegmentIds = []int64{1000, 1001}
		reqBoth.View.Partitions[0].SegmentManifestVersions = []int64{1, 1}
		f.manager.Acquire(reqBoth)
		f.await(t, 1)
		f.await(t, 1)

		req1000 := f.request(2, 1, 1)
		req1000.View.Partitions[0].SegmentIds = []int64{1000}
		req1000.View.Partitions[0].SegmentManifestVersions = []int64{1}
		f.manager.Acquire(req1000)
		f.await(t, 1)

		req1001 := f.request(3, 1, 1)
		req1001.View.Partitions[0].SegmentIds = []int64{1001}
		req1001.View.Partitions[0].SegmentManifestVersions = []int64{1}
		f.manager.Acquire(req1001)
		f.await(t, 1)

		ctx2, cancel2 := context.WithCancel(t.Context())
		defer cancel2()
		done2 := startWarm(ctx2, f, reqBoth)
		r2First := awaitWarmup(t, warms)

		f.manager.mu.Lock()
		read1001 := f.manager.views[req1001.Key].bindings[1001].prepared.read
		f.manager.mu.Unlock()

		reqShared := req1000
		if r2First.read == read1001 {
			reqShared = req1001
		}
		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		done1 := startWarm(ctx1, f, reqShared)
		call1 := awaitWarmup(t, warms)
		require.Same(t, r2First.read, call1.read)

		// Cancel R1 while R2 is still actively warming the shared base: R1's native
		// warmCtx stays live so the shared cache load is not aborted for R2.
		cancel1()
		require.Never(t, func() bool { return call1.ctx.Err() != nil }, 80*time.Millisecond, time.Millisecond)
		require.NoError(t, r2First.ctx.Err())

		// Advance R2 off the shared segment onto its second segment. R2 still holds
		// its deferred handle on the first segment, so R1 can only cancel now via
		// the post-delete(base.warmUses, use) cancelIdleWarmsLocked() recheck.
		r2First.done <- nil
		r2Second := awaitWarmup(t, warms)
		require.NotSame(t, r2First.read, r2Second.read)

		select {
		case err := <-done1:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("canceled warm did not abort when sibling left base.warmUses")
		}
		require.ErrorIs(t, call1.ctx.Err(), context.Canceled)
		require.NoError(t, r2Second.ctx.Err())

		r2Second.done <- nil
		require.NoError(t, awaitWarmDone(t, done2, "sibling prewarm did not finish"))
		f.drop(t, req1000)
		f.drop(t, req1001)
		f.drop(t, reqBoth)
	})
}

func TestPrewarmNodeCloseDrainsConcurrentRequestsOnSharedSegments(t *testing.T) {
	mockey.PatchConvey("manager close cancels and drains multiple concurrent prewarms on shared segments", t, func() {
		f := setupResourceTest(t, nil)
		warms := recordWarmups(t)
		req := f.request(1, 1, 1)
		f.ready = make(chan int32, 2)
		p := req.View.Partitions[0]
		p.SegmentIds = append(p.SegmentIds, 1001)
		p.SegmentManifestVersions = append(p.SegmentManifestVersions, 1)
		f.manager.Acquire(req)
		f.await(t, 1)
		f.await(t, 1)

		done1 := startWarm(t.Context(), f, req)
		call1 := awaitWarmup(t, warms)
		done2 := startWarm(t.Context(), f, req)
		call2 := awaitWarmup(t, warms)
		if call2.read == call1.read {
			call2.done <- nil
			call2 = awaitWarmup(t, warms)
		}
		require.NotSame(t, call1.read, call2.read)

		closed := make(chan struct{})
		go func() {
			f.manager.Close()
			close(closed)
		}()
		require.ErrorIs(t, awaitWarmDone(t, done1, "first concurrent prewarm did not cancel on manager close"), context.Canceled)
		require.ErrorIs(t, awaitWarmDone(t, done2, "second concurrent prewarm did not cancel on manager close"), context.Canceled)
		require.ErrorIs(t, call1.ctx.Err(), context.Canceled)
		require.ErrorIs(t, call2.ctx.Err(), context.Canceled)
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("manager close blocked on concurrent prewarms")
		}
	})
}
