//go:build test && dynamic

package qnview

import (
	"context"
	"sync"
	"testing"
	"time"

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
