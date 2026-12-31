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

	// Replicas returns a private, sorted snapshot and a channel closed on
	// the next assignment update (including RO changes) or watcher shutdown.
	// After shutdown both results are nil.
	Replicas(channel string) ([]types.PChannelInfoAssigned, <-chan struct{})

	// Watch watches the channel assignment.
	// Block until new term is coming.
	Watch(ctx context.Context, channel string, previous *types.PChannelInfoAssigned) error

	// Close stop the watcher.
	Close()
}
