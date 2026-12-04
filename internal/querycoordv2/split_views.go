package querycoordv2

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/coord/loadstatus"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

func (s *Server) SplitCollectionLoaded(collectionID int64) bool {
	return s.qviewsRuntime.loadConfigStore.Contains(collectionID)
}

func (s *Server) SplitViewsReady(collectionID int64, targets []string, version qviews.DataVersion, prewarm bool) bool {
	r := s.qviewsRuntime
	return loadstatus.SplitReady(r.loadConfigStore, r.shardViewRegistry, collectionID, targets, version, prewarm)
}

// ReleaseSplitShard waits for durable removal, including worker-side outstanding
// query leases. The current DataView has already removed this channel.
func (s *Server) ReleaseSplitShard(ctx context.Context, collectionID int64, channel string) error {
	registry := s.qviewsRuntime.shardViewRegistry
	removed := make(chan struct{}, 1)
	unregister := registry.RegisterShardRemovalListener(collectionID, func() {
		select {
		case removed <- struct{}{}:
		default:
		}
	})
	defer unregister()
	for {
		pending := false
		for _, id := range registry.CollectionShards(collectionID) {
			if id.VChannel != channel {
				continue
			}
			manager := registry.Get(id)
			if manager == nil {
				continue
			}
			if err := manager.RequestRelease(ctx); err != nil {
				return err
			}
			pending = true
		}
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-removed:
		}
	}
}
