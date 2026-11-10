package broadcaster

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AcquireResourceKeys enters a local resource critical section on either cluster role.
// Reservations from DDL admission, replicated reception and recovery all use
// the same resource-key locker. No WAL readiness or new broadcast is needed.
func (bm *broadcastTaskManager) AcquireResourceKeys(ctx context.Context, resources ...message.ResourceKey) (Guard, error) {
	return bm.acquireLocalResources(ctx, true, resources...)
}

func (bm *broadcastTaskManager) TryAcquireResourceKeys(ctx context.Context, resources ...message.ResourceKey) (Guard, error) {
	return bm.acquireLocalResources(ctx, false, resources...)
}

func (bm *broadcastTaskManager) acquireLocalResources(ctx context.Context, wait bool, resources ...message.ResourceKey) (Guard, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !bm.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("broadcaster is closing")
	}
	keys := bm.appendSharedClusterRK(resources...)
	var guard *lockGuards
	var err error
	if wait {
		waitCtx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(bm.ctx, cancel)
		guard, err = bm.resourceKeyLocker.acquire(waitCtx, localLock, keys...)
		stop()
		cancel()
	} else {
		guard, err = bm.resourceKeyLocker.tryAcquire(localLock, keys...)
	}
	if err != nil {
		bm.lifetime.Done()
		return nil, err
	}
	guard.onRelease = bm.lifetime.Done
	return guard, nil
}
