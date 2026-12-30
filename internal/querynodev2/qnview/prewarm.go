package qnview

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// SegmentPrewarmer is an optional capability implemented by segment managers
// that support one-shot QueryView prewarming.
type SegmentPrewarmer interface {
	Prewarm(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode) error
}

type prewarmSlotWaiter struct {
	ready chan struct{}
}

// prewarmSlotLimiter bounds concurrent PrewarmOnView requests across all
// QNQueryViewHandler instances in the process, matching the process-wide native
// prewarm thread pool size. Queueing happens before borrowing a View lease or
// ReadState handles so canceled waiters never retain View resources.
type prewarmSlotLimiter struct {
	mu       sync.Mutex
	capacity int
	inFlight int
	waiters  []*prewarmSlotWaiter
}

func newPrewarmSlotLimiter(capacity int) *prewarmSlotLimiter {
	if capacity <= 0 {
		capacity = paramtable.DefaultPrewarmConcurrency
	}
	return &prewarmSlotLimiter{capacity: capacity}
}

func (l *prewarmSlotLimiter) setCapacity(capacity int) int {
	if capacity <= 0 {
		capacity = paramtable.DefaultPrewarmConcurrency
	}
	l.mu.Lock()
	l.capacity = capacity
	l.wakeLocked()
	l.mu.Unlock()
	return capacity
}

func (l *prewarmSlotLimiter) getCapacity() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.capacity
}

func (l *prewarmSlotLimiter) waiterCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.waiters)
}

func (l *prewarmSlotLimiter) acquire(ctx, shutdownCtx context.Context) (func(), error) {
	if err := shutdownCtx.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	if err := shutdownCtx.Err(); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	if l.inFlight < l.capacity {
		l.inFlight++
		l.mu.Unlock()
		return sync.OnceFunc(l.release), nil
	}
	w := &prewarmSlotWaiter{ready: make(chan struct{})}
	l.waiters = append(l.waiters, w)
	l.mu.Unlock()

	select {
	case <-w.ready:
		return sync.OnceFunc(l.release), nil
	case <-ctx.Done():
		return nil, l.cancelWaiter(w, ctx.Err())
	case <-shutdownCtx.Done():
		return nil, l.cancelWaiter(w, shutdownCtx.Err())
	}
}

func (l *prewarmSlotLimiter) cancelWaiter(target *prewarmSlotWaiter, err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i, w := range l.waiters {
		if w == target {
			copy(l.waiters[i:], l.waiters[i+1:])
			l.waiters[len(l.waiters)-1] = nil
			l.waiters = l.waiters[:len(l.waiters)-1]
			return err
		}
	}
	// Another goroutine already popped target and granted it a slot before we
	// observed cancellation; hand that slot back immediately.
	l.releaseLocked()
	return err
}

func (l *prewarmSlotLimiter) release() {
	l.mu.Lock()
	l.releaseLocked()
	l.mu.Unlock()
}

func (l *prewarmSlotLimiter) releaseLocked() {
	l.inFlight--
	l.wakeLocked()
}

func (l *prewarmSlotLimiter) wakeLocked() {
	for l.inFlight < l.capacity && len(l.waiters) > 0 {
		w := l.waiters[0]
		copy(l.waiters, l.waiters[1:])
		l.waiters[len(l.waiters)-1] = nil
		l.waiters = l.waiters[:len(l.waiters)-1]
		l.inFlight++
		close(w.ready)
	}
}

// Segcore has one process-wide prewarm thread pool sized at startup. Queue here,
// before borrowing a View or its reads, so a canceled waiter never depends on
// another native future or holds a View lease while queued.
var nativePrewarmSlots = newPrewarmSlotLimiter(paramtable.DefaultPrewarmConcurrency)

// ConfigurePrewarmConcurrency sets the process-wide prewarm request slot limit
// to match the effective native prewarm executor thread count. Values <= 0 fall
// back to 1; CPU upper-bound clamping is enforced once during config/native init
// so Go slots and native threads stay aligned even if GOMAXPROCS changes later.
func ConfigurePrewarmConcurrency(concurrency int) int {
	return nativePrewarmSlots.setCapacity(concurrency)
}

// PrewarmConcurrency returns the effective process-wide prewarm slot limit.
func PrewarmConcurrency() int {
	return nativePrewarmSlots.getCapacity()
}

func (h *QNQueryViewHandler) Prewarm(ctx context.Context, req *viewpb.PrewarmOnViewRequest) error {
	releaseSlot, err := nativePrewarmSlots.acquire(ctx, h.prewarmCtx)
	if err != nil {
		return err
	}

	h.mu.Lock()
	if h.stopping {
		h.mu.Unlock()
		releaseSlot()
		return h.prewarmCtx.Err()
	}
	h.prewarmWG.Add(1)
	h.mu.Unlock()
	defer func() {
		releaseSlot()
		h.prewarmWG.Done()
	}()

	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(h.prewarmCtx, cancel)
	defer stop()
	// AfterFunc runs asynchronously for an already canceled context.
	if err := h.prewarmCtx.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	key := qviews.QueryViewKey{ShardID: qviews.FromProtoShardID(req.GetShardId()), QueryViewVersion: qviews.FromProtoQueryViewVersion(req.GetVersion())}
	lease, err := h.AcquireReadyView(requestCtx, key.ShardID, key.QueryViewVersion)
	if err != nil {
		return err
	}
	defer lease.Release()
	warmer, ok := h.segMgr.(SegmentPrewarmer)
	if !ok {
		return merr.Wrap(merr.ErrServiceUnimplemented, "segment manager does not support prewarm")
	}
	return warmer.Prewarm(requestCtx, key, lease.View)
}
