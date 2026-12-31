package snview

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/views/qviews"
	qvobserve "github.com/milvus-io/milvus/internal/views/qviews/observe"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type leasePurpose int

const (
	snapshotLease leasePurpose = iota
	executionLease
)

func (h *SNQueryViewHandler) AcquireUpView(ctx context.Context, shardID qviews.ShardID, version qviews.QueryViewVersion) (*QueryViewLease, error) {
	return h.acquireView(ctx, time.Time{}, shardID, version, snapshotLease)
}

func (h *SNQueryViewHandler) queryShard(ctx context.Context, id qviews.ShardID) (*snShardView, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.queriesStopped {
		return nil, viewerror.NewOnShutdownError("query view handler is shutting down")
	}
	return h.shards[id], nil
}

// A Phase 2 scope binds a known version and needs only the prepared metadata.
// Public snapshot acquisition still requires a published Up topology.
func (h *SNQueryViewHandler) acquireView(ctx context.Context, waitDeadline time.Time, shardID qviews.ShardID, version qviews.QueryViewVersion, purpose leasePurpose) (*QueryViewLease, error) {
	shard, err := h.queryShard(ctx, shardID)
	if err != nil {
		return nil, err
	}
	if shard == nil {
		return nil, viewerror.NewViewNotFound("query view %s is not found", shardID.String())
	}
	return shard.acquireView(ctx, waitDeadline, version, purpose)
}

// PinView takes a planning reference without waiting for recovery. A retired
// snapshot must be re-evaluated across replicas before any wait or renewal.
func (h *SNQueryViewHandler) PinView(ctx context.Context, id qviews.ShardID, version qviews.QueryViewVersion, mode candidate.PinLeaseMode) (*QueryViewLease, error) {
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
	return shard.newQueryViewLeaseLocked(version, entry, snapshotLease, mode == candidate.RenewOnAcquire), nil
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

func (s *snShardView) acquireView(ctx context.Context, waitDeadline time.Time, version qviews.QueryViewVersion, purpose leasePurpose) (*QueryViewLease, error) {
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
			if err := waitForRecovery(ctx, waitDeadline, changed); err != nil {
				return nil, err
			}
			continue
		}
		ready := purpose == executionLease && entry.sm.State() == qviews.QueryViewStateReady
		if entry.leaseDisabled || (!ready && entry.servingView == nil) {
			s.mu.Unlock()
			return nil, viewerror.NewViewInvalidated("query view %s is not serving", version.String())
		}
		lease := s.newQueryViewLeaseLocked(version, entry, purpose, !ready && ctx.Value(inlineStatisticsKey{}) == nil)
		s.mu.Unlock()
		return lease, nil
	}
}

func waitForRecovery(ctx context.Context, deadline time.Time, changed <-chan struct{}) error {
	var timeout <-chan time.Time
	if !deadline.IsZero() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timeout:
		if err := ctx.Err(); err != nil {
			return err
		}
		return context.DeadlineExceeded
	case <-changed:
		return nil
	}
}

// Caller holds the shard mutex.
func (s *snShardView) newQueryViewLeaseLocked(version qviews.QueryViewVersion, entry *snViewEntry, purpose leasePurpose, renew bool) *QueryViewLease {
	entry.queryRefs++
	var meta *viewpb.QueryViewMeta
	if entry.servingView != nil {
		if renew {
			s.renewServingLeaseLocked(entry)
		}
		meta = proto.CloneOf(entry.servingView.Meta)
	} else {
		// Ready scopes hold only a call reference. Meta already returns a clone.
		meta = entry.sm.Meta()
	}
	var view *viewpb.QueryViewOfShard
	if purpose == snapshotLease {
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
