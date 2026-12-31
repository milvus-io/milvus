package broadcast

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

var (
	singleton       = syncutil.NewFuture[broadcaster.Broadcaster]()
	ErrNotPrimary   = broadcaster.ErrNotPrimary
	ErrNotSecondary = broadcaster.ErrNotSecondary
)

// Register registers the broadcaster.
func Register(broadcaster broadcaster.Broadcaster) {
	singleton.Set(broadcaster)
}

// GetWithContext gets the broadcaster with context.
func GetWithContext(ctx context.Context) (broadcaster.Broadcaster, error) {
	return singleton.GetWithContext(ctx)
}

// The broadcaster and balancer recover concurrently. Wait for the balancer to
// persist streaming enablement before admitting DDL on a fresh cluster.
func readyBroadcaster(ctx context.Context) (broadcaster.Broadcaster, error) {
	if _, err := balance.GetWithContext(ctx); err != nil {
		return nil, err
	}
	return singleton.GetWithContext(ctx)
}

// StartBroadcastWithResourceKeys starts a broadcast with resource keys.
// Return ErrNotPrimary if the cluster is not primary, so no DDL message can be broadcasted.
func StartBroadcastWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := readyBroadcaster(ctx)
	if err != nil {
		return nil, err
	}
	return broadcaster.WithResourceKeys(ctx, resourceKeys...)
}

// TryStartBroadcastWithResourceKeys attempts to start a broadcast without
// waiting on contended resource-key locks. When a conflicting broadcast holds
// any requested key, it returns (nil, false, nil).
func TryStartBroadcastWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	b, err := readyBroadcaster(ctx)
	if err != nil {
		return nil, false, err
	}
	if nb, ok := b.(broadcaster.NonBlockingBroadcaster); ok {
		return nb.TryWithResourceKeys(ctx, resourceKeys...)
	}
	api, err := b.WithResourceKeys(ctx, resourceKeys...)
	if err != nil {
		return nil, false, err
	}
	return api, true, nil
}

// StartUnreplicableBroadcastWithResourceKeys starts a broadcast that stays in this cluster.
// It is accepted on any replicate role. The message passed to Broadcast must be unreplicable.
func StartUnreplicableBroadcastWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := readyBroadcaster(ctx)
	if err != nil {
		return nil, err
	}
	api, err := broadcaster.WithUnreplicableResourceKeys(ctx, resourceKeys...)
	// No task has been submitted yet, so even callers without an idempotency key can retry.
	if err != nil && status.AsStreamingError(err).IsOnShutdown() {
		return nil, merr.WrapErrServiceUnavailableErr(err, "failed to start local broadcast")
	}
	return api, err
}

// StartBroadcastWithSecondaryClusterResourceKey starts a broadcast with exclusive cluster resource key
// and verifies the cluster is secondary. Returns error if the cluster is primary.
// This is used for force promote operations that should only be executed on secondary clusters.
func StartBroadcastWithSecondaryClusterResourceKey(ctx context.Context) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := readyBroadcaster(ctx)
	if err != nil {
		return nil, err
	}
	return broadcaster.WithSecondaryClusterResourceKey(ctx)
}

// HasPendingBroadcast returns false before the broadcaster is registered.
func HasPendingBroadcast(collectionID int64, msgTypes ...message.MessageType) bool {
	return singleton.Ready() && singleton.Get().HasPendingBroadcast(collectionID, msgTypes...)
}

// PendingCommitImportAckTimeTick returns zero until the broadcaster is registered.
func PendingCommitImportAckTimeTick(collectionID, jobID int64, vchannel string) uint64 {
	if !singleton.Ready() {
		return 0
	}
	return singleton.Get().PendingCommitImportAckTimeTick(collectionID, jobID, vchannel)
}

// GetPendingSchemaFileResources returns pending schema file resource IDs
// from the broadcaster. Must be called after Register.
func GetPendingSchemaFileResources() map[int64][]int64 {
	if !singleton.Ready() {
		return nil
	}
	return singleton.Get().GetPendingSchemaFileResources()
}

// GetPendingSchemaTarget reads the earliest unfinished durable schema ALTER.
// Recovery must complete first; WAL append and ACK completion are not required.
func GetPendingSchemaTarget(collectionID int64) (*broadcaster.SchemaTarget, error) {
	if !singleton.Ready() {
		return nil, merr.WrapErrServiceNotReadyMsg("schema target recovery is not ready")
	}
	return singleton.Get().GetPendingSchemaTarget(collectionID)
}

// Release releases the broadcaster.
func Release() {
	if !singleton.Ready() {
		return
	}
	singleton.Get().Close()
}

// AttachDataViews restores broadcast references before DataCoord starts GC.
func AttachDataViews(ctx context.Context, source broadcaster.DataViewSource) error {
	b, err := GetWithContext(ctx)
	if err != nil {
		return err
	}
	return b.AttachDataViews(ctx, source)
}
