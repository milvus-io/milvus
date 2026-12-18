package assignment

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

var _ Watcher = (*watcherImpl)(nil)

// Watcher is the interface for the channel assignment.
type Watcher interface {
	// Get gets the channel assignment.
	Get(ctx context.Context, channel string) *types.PChannelInfoAssigned

	// GetAllReplicas returns a caller-owned, deterministic snapshot for query routing.
	GetAllReplicas(ctx context.Context, channel string) []types.PChannelInfoAssigned

	// SnapshotReplicas returns the same private routes and their assignment revision.
	SnapshotReplicas(ctx context.Context, channel string) ([]types.PChannelInfoAssigned, uint64)

	// WatchRevision waits for any assignment update, including RO membership changes.
	WatchRevision(ctx context.Context, revision uint64) error

	// HasReplica checks physical membership independently of writer term or role.
	HasReplica(ctx context.Context, channel string, serverID, replicaID int64) bool

	// Watch watches the channel assignment.
	// Block until new term is coming.
	Watch(ctx context.Context, channel string, previous *types.PChannelInfoAssigned) error

	// Close stop the watcher.
	Close()
}
