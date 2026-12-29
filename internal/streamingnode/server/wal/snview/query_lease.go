package snview

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	qvobserve "github.com/milvus-io/milvus/internal/views/qviews/observe"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func (h *SNQueryViewHandler) AcquireUpView(ctx context.Context, shardID qviews.ShardID, version qviews.QueryViewVersion) (*QueryViewLease, error) {
	return h.acquireView(ctx, ctx, shardID, version, false)
}

// A Phase 2 scope binds a known version and needs only the prepared metadata.
// Public snapshot acquisition still requires a published Up topology.
func (h *SNQueryViewHandler) acquireView(ctx, waitCtx context.Context, shardID qviews.ShardID, version qviews.QueryViewVersion, forScope bool) (*QueryViewLease, error) {
	shard, err := h.queryShard(ctx, shardID)
	if err != nil {
		return nil, err
	}
	if shard == nil {
		return nil, viewerror.NewViewNotFound("query view %s is not found", shardID.String())
	}
	return shard.acquireView(ctx, waitCtx, version, forScope)
}

func (h *SNQueryViewHandler) queryShard(ctx context.Context, id qviews.ShardID) (*snShardView, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.queriesStopped {
		return nil, viewerror.NewOnShutdownError("query view handler is shutting down")
	}
	return h.shards[id], nil
}

// PinView takes a planning reference without waiting for recovery. A retired
// snapshot must be re-evaluated across replicas before any wait or renewal.
func (h *SNQueryViewHandler) PinView(ctx context.Context, id qviews.ShardID, version qviews.QueryViewVersion, renewOnAcquire bool) (*QueryViewLease, error) {
	shard, err := h.queryShard(ctx, id)
	if err != nil {
		return nil, err
	}
	if shard == nil {
		return nil, viewerror.NewViewNotFound("query view %s is not found", id.String())
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.queriesStopped {
		return nil, viewerror.NewOnShutdownError("query view %s is shutting down", id.String())
	}
	entry := shard.views[version]
	if entry == nil {
		return nil, viewerror.NewViewNotFound("query view %s is not found", version.String())
	}
	shard.advancePendingDownLocked(version, entry)
	if entry.servingView == nil || entry.leaseDisabled {
		return nil, viewerror.NewViewInvalidated("query view %s is not serving", version.String())
	}
	return shard.newQueryViewLeaseLocked(version, entry, true, renewOnAcquire), nil
}

// StopQueryAcquisition wakes recovery waiters without releasing resources used
// by in-flight queries. WAL shutdown must call this before waiting for queries
// to finish; CloseForHandoff performs resource cleanup after that wait.
func (h *SNQueryViewHandler) StopQueryAcquisition() {
	h.mu.Lock()
	if h.queriesStopped {
		h.mu.Unlock()
		return
	}
	h.queriesStopped = true
	shards := make([]*snShardView, 0, len(h.shards))
	for _, shard := range h.shards {
		shards = append(shards, shard)
	}
	h.mu.Unlock()
	// Never nest shard locks under h.mu: onEmpty takes h.mu under a shard lock.
	for _, shard := range shards {
		shard.stopQueryAcquisition()
	}
}

func (s *snShardView) acquireView(ctx, waitCtx context.Context, version qviews.QueryViewVersion, forScope bool) (*QueryViewLease, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.queriesStopped {
			s.mu.Unlock()
			return nil, viewerror.NewOnShutdownError("query view %s is shutting down", s.shardID.String())
		}
		entry, exists := s.views[version]
		if !exists {
			s.mu.Unlock()
			return nil, viewerror.NewViewNotFound("query view %s is not found", version.String())
		}
		s.advancePendingDownLocked(version, entry)
		if entry.sm.IsRecovering() {
			changed := s.recoveryChangedLocked()
			s.mu.Unlock()
			select {
			case <-waitCtx.Done():
				return nil, waitCtx.Err()
			case <-changed:
			}
			continue
		}
		ready := forScope && entry.sm.State() == qviews.QueryViewStateReady
		if entry.leaseDisabled || (!ready && entry.servingView == nil) {
			s.mu.Unlock()
			return nil, viewerror.NewViewInvalidated("query view %s is not serving", version.String())
		}
		lease := s.newQueryViewLeaseLocked(version, entry, !forScope, !ready && ctx.Value(inlineStatisticsKey{}) == nil)
		s.mu.Unlock()
		return lease, nil
	}
}

// Caller holds the shard mutex.
func (s *snShardView) newQueryViewLeaseLocked(version qviews.QueryViewVersion, entry *snViewEntry, withTopology, renew bool) *QueryViewLease {
	entry.queryRefs++
	if renew {
		s.renewServingLeaseLocked(entry)
	}
	var meta *viewpb.QueryViewMeta
	if entry.servingView != nil {
		meta = proto.CloneOf(entry.servingView.Meta)
	} else {
		// Ready scopes hold only a call reference. Meta already returns a clone.
		meta = entry.sm.Meta()
	}
	var view *viewpb.QueryViewOfShard
	if withTopology {
		view = proto.CloneOf(entry.servingView)
	}
	var once sync.Once
	released := false
	return &QueryViewLease{
		Version: version,
		Meta:    meta,
		View:    view,
		Renew: func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if !released && !s.closed && s.views[version] == entry && entry.servingView != nil {
				s.renewServingLeaseLocked(entry)
			}
		},
		Release: func() {
			once.Do(func() {
				s.mu.Lock()
				released = true
				s.mu.Unlock()
				s.releaseQueryViewLease(version)
			})
		},
	}
}

// Caller holds the shard mutex. Timers are only needed after a Down request.
func (s *snShardView) renewServingLeaseLocked(entry *snViewEntry) {
	if !entry.leaseDisabled && s.leaseDuration > 0 {
		deadline := time.Now().Add(s.leaseDuration)
		if deadline.After(entry.leaseExpireAt) {
			entry.leaseExpireAt = deadline
		}
	}
}

// advancePendingDownLocked serializes access, expiry, and Coord's Down intent.
// Active calls protect long-running planning/MVCC waits even past the deadline.
func (s *snShardView) advancePendingDownLocked(version qviews.QueryViewVersion, entry *snViewEntry) {
	if !entry.pendingDown {
		return
	}
	if entry.queryRefs > 0 {
		return
	}
	if remaining := time.Until(entry.leaseExpireAt); remaining > 0 {
		if entry.downTimer == nil {
			entry.downTimer = time.AfterFunc(remaining, func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				if s.closed || s.ctx.Err() != nil || s.views[version] != entry {
					return
				}
				entry.downTimer = nil
				s.advancePendingDownLocked(version, entry)
			})
		}
		return
	}
	entry.cancelPendingDown()
	before := entry.sm.State()
	entry.sm.OnCoordStateDelivered(qviews.QueryViewStateDown)
	qvobserve.Observe(s.ctx, qvobserve.StreamingNodeApplyCoordViewEvent{ViewStateTransition: qvobserve.ViewStateTransition{CollectionID: collectionIDForEntry(entry), View: entry.View.QueryViewKey(), From: before, To: entry.sm.State()}})
	s.consumeReportPersistAndCleanup(version, entry)
}

func (entry *snViewEntry) cancelPendingDown() {
	entry.pendingDown = false
	if entry.downTimer != nil {
		entry.downTimer.Stop()
		entry.downTimer = nil
	}
}

// disableServingLease closes time-based retention for this View. Existing call
// references still gate Down through advancePendingDownLocked.
// Caller holds the shard mutex.
func (entry *snViewEntry) disableServingLease() {
	entry.leaseDisabled = true
	entry.leaseExpireAt = time.Time{}
	if entry.downTimer != nil {
		entry.downTimer.Stop()
		entry.downTimer = nil
	}
}
