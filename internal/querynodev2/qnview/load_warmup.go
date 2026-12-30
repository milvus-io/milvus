package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

var _ SegmentPrewarmer = (*SegmentResourceManager)(nil)

// segmentWarmUse belongs to one request, not to the View that located its read.
// A canceled request must not abort a cache load shared by a live query or warm.
type segmentWarmUse struct {
	request context.Context
	cancel  context.CancelFunc
}

// Prewarm borrows a fixed set of read states just like a query. View replacement
// cannot extend or cancel the acquired work. Errors terminate this request;
// no reconcile, retry timer or node recovery can recreate it.
//
// Concurrency semantics:
//   - Process-wide concurrency is bounded at the request level by
//     queryNode.prewarm.concurrency (matching the native prewarm thread pool).
//   - Within one request, segments are warmed serially so each request uses at
//     most one native worker and registers a single cancellation callback.
//   - Concurrent requests may safely overlap on the same physical segment/base:
//     each request owns an isolated handle, warmCtx, and segmentWarmUse entry,
//     while native ChunkedSegmentSealedImpl::Prewarm is a read-only operation.
func (m *SegmentResourceManager) Prewarm(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode) error {
	handles, err := m.acquireSealedSegmentHandles(ctx, key, view, 0, true)
	if err != nil {
		return err
	}
	defer func() {
		for _, handle := range handles {
			handle.Release()
		}
	}()

	// Within a single request the native calls are serial. Track just the active
	// read under m.mu so canceling a large request schedules one callback
	// regardless of its size and remains isolated from sibling concurrent requests.
	warmCtx, cancel := context.WithCancel(context.WithoutCancel(ctx)) //nolint:gosec // canceled after other cache consumers drain
	defer cancel()
	use := &segmentWarmUse{request: ctx, cancel: cancel}
	var active *segmentResource
	stop := context.AfterFunc(ctx, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if active != nil {
			active.cancelIdleWarmsLocked()
		}
	})
	defer stop()

	for _, handle := range handles {
		h := handle.(*resourceSegmentHandle)
		read := h.readID.read
		base := read.base
		m.mu.Lock()
		if err := ctx.Err(); err != nil {
			m.mu.Unlock()
			return err
		}
		if m.closed {
			m.mu.Unlock()
			return context.Canceled
		}
		active = h.resource
		if base.warmUses == nil {
			base.warmUses = make(map[*segmentWarmUse]struct{})
		}
		base.warmUses[use] = struct{}{}
		m.mu.Unlock()

		err := read.read.Prewarm(warmCtx, nil)

		m.mu.Lock()
		delete(base.warmUses, use)
		active = nil
		// Recheck sibling warm requests sharing this base: if another warm was
		// canceled while this warm kept the shared cache load alive, cancel it now.
		h.resource.cancelIdleWarmsLocked()
		m.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Called with manager.mu held. Only explicit request cancellation or node
// shutdown cancels warming. Ordinary View retirement preserves borrowed reads.
func (r *segmentResource) cancelIdleWarmsLocked() {
	for _, base := range r.bases {
		// Non-prewarm handles (live queries and metrics pins) keep shared cache
		// loads alive. Other prewarm requests holding deferred handles for this
		// base do not count as queries; active sibling warms are checked below.
		if base.operationRefs > base.warmHandles {
			continue
		}
		active := false
		if !r.manager.closed {
			for use := range base.warmUses {
				if use.request.Err() == nil {
					active = true
					break
				}
			}
		}
		if !active {
			for use := range base.warmUses {
				use.cancel()
			}
		}
	}
}
