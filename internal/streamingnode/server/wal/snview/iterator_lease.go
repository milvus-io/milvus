package snview

import (
	"time"

	"github.com/google/uuid"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// V2 has no Close RPC. Bound both abandoned cursors and a client that keeps
// renewing the same view. Neither deadline changes the normal serving lease.
const (
	iteratorIdle     = time.Minute
	iteratorLifetime = 15 * time.Minute
)

type iteratorLease struct {
	barrier  uint64
	deadline time.Time
	hardStop time.Time
	timer    *time.Timer
}

func iteratorViewUnavailable() error {
	return merr.Wrap(merr.ErrSnapshotNotFound, "search iterator view unavailable; restart the iterator")
}

// All pin changes run under the same shard mutex as Down and lease admission.
func (s *snShardView) openIteratorLocked(version qviews.QueryViewVersion, entry *snViewEntry, barrier uint64) (*QueryViewLease, error) {
	key, err := uuid.NewRandom()
	if err != nil {
		return nil, merr.Wrap(err, "allocate search iterator lease")
	}
	id := key.String()
	now := time.Now()
	pin := &iteratorLease{barrier: barrier, deadline: now.Add(iteratorIdle), hardStop: now.Add(iteratorLifetime)}
	if entry.iteratorLeases == nil {
		entry.iteratorLeases = make(map[string]*iteratorLease)
	}
	entry.iteratorLeases[id] = pin
	pin.timer = time.AfterFunc(iteratorIdle, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed || s.views[version] != entry || entry.iteratorLeases[id] != pin {
			return
		}
		// A page may have renewed the deadline while the timer was queued.
		if left := time.Until(pin.deadline); left > 0 {
			pin.timer.Reset(left)
			return
		}
		delete(entry.iteratorLeases, id)
		s.advancePendingDownLocked(version, entry)
	})
	lease := s.newQueryViewLeaseLocked(version, entry, true)
	lease.IteratorLeaseID = id
	return lease, nil
}

func (s *snShardView) resumeIteratorLocked(schema *int32, opts PlanningOptions) (*QueryViewLease, error) {
	view := opts.IteratorView
	version := qviews.FromProtoQueryViewVersion(view.GetVersion())
	entry := s.views[version]
	if s.shardID.ReplicaID != view.GetReplicaId() || entry == nil || entry.servingView == nil ||
		entry.leaseDisabled || (schema != nil && planningMeta(entry).GetSchemaVersion() != *schema) {
		return nil, iteratorViewUnavailable()
	}
	pin := entry.iteratorLeases[view.GetLeaseId()]
	now := time.Now()
	if pin == nil || pin.barrier != opts.IteratorBarrier || !now.Before(pin.deadline) {
		return nil, iteratorViewUnavailable()
	}
	pin.deadline = now.Add(iteratorIdle)
	if pin.deadline.After(pin.hardStop) {
		pin.deadline = pin.hardStop
	}
	lease := s.newQueryViewLeaseLocked(version, entry, true)
	lease.IteratorLeaseID = view.GetLeaseId()
	return lease, nil
}

// Explicit preemption, drop and WAL handoff are stronger than iterator leases.
func (entry *snViewEntry) clearIteratorLeases() {
	for _, pin := range entry.iteratorLeases {
		pin.timer.Stop()
	}
	entry.iteratorLeases = nil
}
