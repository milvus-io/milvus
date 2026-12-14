package qnview

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Segcore has one prewarm worker per process. Queue here, before borrowing a
// View or its reads, so a canceled waiter never depends on another native future.
var nativePrewarmSlot = make(chan struct{}, 1)

func (h *QNQueryViewHandler) Prewarm(ctx context.Context, req *viewpb.PrewarmOnViewRequest) error {
	select {
	case nativePrewarmSlot <- struct{}{}:
		defer func() { <-nativePrewarmSlot }()
	case <-ctx.Done():
		return ctx.Err()
	case <-h.prewarmCtx.Done():
		return h.prewarmCtx.Err()
	}

	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(h.prewarmCtx, cancel)
	defer stop()
	// AfterFunc runs asynchronously for an already canceled context.
	if err := h.prewarmCtx.Err(); err != nil {
		return err
	}

	key := qviews.QueryViewKey{ShardID: qviews.FromProtoShardID(req.GetShardId()), QueryViewVersion: qviews.FromProtoQueryViewVersion(req.GetVersion())}
	lease, err := h.AcquireReadyView(requestCtx, key.ShardID, key.QueryViewVersion)
	if err != nil {
		return err
	}
	defer lease.Release()
	warmer, ok := h.segMgr.(interface {
		Prewarm(context.Context, qviews.QueryViewKey, *viewpb.QueryViewOfQueryNode) error
	})
	if !ok {
		return merr.Wrap(merr.ErrServiceUnimplemented, "segment manager does not support prewarm")
	}
	return warmer.Prewarm(requestCtx, key, lease.View)
}
