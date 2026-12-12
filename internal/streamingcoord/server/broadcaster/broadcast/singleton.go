package broadcast

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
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

// StartUnreplicableBroadcastWithResourceKeys starts a broadcast that stays in this cluster.
// It is accepted on any replicate role. The message passed to Broadcast must be unreplicable.
func StartUnreplicableBroadcastWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
	broadcaster, err := readyBroadcaster(ctx)
	if err != nil {
		return nil, err
	}
	return broadcaster.WithUnreplicableResourceKeys(ctx, resourceKeys...)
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

// AcquireResourceKeys uses the recovered Broadcaster's DDL resource locks.
// It is local to either cluster role and does not wait for WAL readiness.
func AcquireResourceKeys(ctx context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
	if !singleton.Ready() {
		return nil, merr.WrapErrServiceNotReadyMsg("broadcaster resource locks are not recovered")
	}
	return singleton.Get().AcquireResourceKeys(ctx, keys...)
}

// TryAcquireResourceKeys attempts one local acquisition against the recovered locker.
func TryAcquireResourceKeys(ctx context.Context, keys ...message.ResourceKey) (broadcaster.Guard, error) {
	if !singleton.Ready() {
		return nil, merr.WrapErrServiceNotReadyMsg("broadcaster resource locks are not recovered")
	}
	return singleton.Get().TryAcquireResourceKeys(ctx, keys...)
}

// AttachDataViewAnchor restores broadcast references before DataCoord starts GC.
func AttachDataViewAnchor(ctx context.Context, anchor broadcaster.DataViewAnchor) error {
	b, err := GetWithContext(ctx)
	if err != nil {
		return err
	}
	return b.AttachDataViewAnchor(ctx, anchor)
}
