package querycoordv2

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/views/coord/loadstatus"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var splitReleaseWaitTimeout = 30 * time.Second

func (s *Server) SplitCollectionLoaded(collectionID int64) bool {
	return s.qviewsRuntime.loadConfigStore.Contains(collectionID)
}

func (s *Server) SplitViewsReady(collectionID int64, targets []string, version qviews.DataVersion, prewarm bool) bool {
	r := s.qviewsRuntime
	return loadstatus.SplitReady(r.loadConfigStore, r.shardViewRegistry, collectionID, targets, version, prewarm)
}

// ReleaseSplitShard waits for durable removal, including worker-side outstanding
// query leases. The current DataView has already removed this channel. Each call
// is bounded by splitReleaseWaitTimeout so a wedged worker surfaces as a
// retriable Cleaning warning and metric rather than hanging DataCoord's loop.
func (s *Server) ReleaseSplitShard(ctx context.Context, collectionID int64, channel string) error {
	registry := s.qviewsRuntime.shardViewRegistry
	hasTarget := false
	for _, id := range registry.CollectionShards(collectionID) {
		if id.VChannel == channel && registry.Get(id) != nil {
			hasTarget = true
			break
		}
	}
	if !hasTarget {
		return nil
	}

	start := time.Now()
	status := metrics.SuccessLabel
	defer func() {
		metrics.QueryCoordSplitReleaseDurationSeconds.WithLabelValues(status).Observe(time.Since(start).Seconds())
	}()

	waitCtx, cancel := context.WithTimeout(ctx, splitReleaseWaitTimeout)
	defer cancel()

	removed := make(chan struct{}, 1)
	unregister := registry.RegisterShardRemovalListener(collectionID, func() {
		select {
		case removed <- struct{}{}:
		default:
		}
	})
	defer unregister()
	for {
		pending := 0
		for _, id := range registry.CollectionShards(collectionID) {
			if id.VChannel != channel {
				continue
			}
			manager := registry.Get(id)
			if manager == nil {
				continue
			}
			if err := manager.RequestRelease(waitCtx); err != nil {
				status = metrics.FailLabel
				return err
			}
			pending++
		}
		if pending == 0 {
			return nil
		}
		select {
		case <-waitCtx.Done():
			if ctx.Err() != nil {
				status = metrics.FailLabel
				return context.Cause(ctx)
			}
			status = "timeout"
			elapsed := time.Since(start).Round(time.Millisecond)
			mlog.Warn(ctx, "release split source shard timed out; will retry on next cleaning step",
				mlog.FieldCollectionID(collectionID),
				mlog.FieldVChannel(channel),
				mlog.Int("pendingReplicas", pending),
				mlog.Duration("elapsed", elapsed))
			return merr.WrapErrServiceNotReadyMsg("release split source shard %s timed out after %s (%d replicas pending)", channel, elapsed, pending)
		case <-removed:
		}
	}
}
