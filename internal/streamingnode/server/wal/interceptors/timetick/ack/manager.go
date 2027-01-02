package ack

import (
	"context"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// AckManager manages the timestampAck.
type AckManager struct {
	// Serialize allocation through registration so a later timestamp cannot be
	// confirmed before an earlier timestamp has entered notAckHeap. Only Allocate
	// takes this lock; waiting for the shared TSO allocator must not block ACKs.
	allocateMu sync.Mutex
	// Protect the acknowledgement state below. When both locks are needed,
	// acquire allocateMu before mu; never wait for the TSO allocator while holding mu.
	mu                    sync.Mutex
	lastAllocatedTimeTick uint64                // The latest timestamp registered in notAckHeap.
	lastConfirmedTimeTick uint64                // The last confirmed time tick, the message which time tick less than lastConfirmedTimeTick has been committed into wal.
	notAckHeap            typeutil.Heap[*Acker] // A minimum heap of timestampAck to search minimum allocated but not ack timestamp in list.
	// Actually, the notAckHeap can be replaced by a list because of the the allocate operation is protected by mutex,
	// keep it as a heap to make the code more readable.
	acknowledgedDetails  sortedDetails         // All ack details which time tick less than lastConfirmedTimeTick will be temporarily kept here until sync operation happens.
	lastConfirmedManager *lastConfirmedManager // The last confirmed message id manager.
	metrics              *metricsutil.TimeTickMetrics
	confirmed            syncutil.WatermarkNotifier // mirrors lastConfirmedTimeTick for WaitConfirmed.
}

// NewAckManager creates a new timestampAckHelper.
func NewAckManager(
	lastConfirmedTimeTick uint64,
	lastConfirmedMessageID message.MessageID,
	metrics *metricsutil.TimeTickMetrics,
	recovered ...*AckDetail,
) *AckManager {
	manager := &AckManager{
		allocateMu:            sync.Mutex{},
		mu:                    sync.Mutex{},
		lastAllocatedTimeTick: 0,
		notAckHeap:            typeutil.NewHeap[*Acker](&ackersOrderByTimestamp{}),
		lastConfirmedTimeTick: lastConfirmedTimeTick,
		lastConfirmedManager:  newLastConfirmedManager(lastConfirmedMessageID),
		metrics:               metrics,
	}
	// Rebuild the same confirmed-message heap used by live acknowledgements.
	// These historical entries must not be republished through acknowledgedDetails.
	manager.lastConfirmedManager.AddConfirmedDetails(recovered, lastConfirmedTimeTick)
	manager.confirmed.Advance(lastConfirmedTimeTick)
	return manager
}

// AllocateWithBarrier allocates a timestamp with a barrier.
func (ta *AckManager) AllocateWithBarrier(ctx context.Context, barrierTimeTick uint64) (*Acker, error) {
	// Just make a barrier to the underlying allocator.
	if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, barrierTimeTick); err != nil {
		return nil, err
	}
	return ta.Allocate(ctx)
}

// Allocate allocates a timestamp.
// Concurrent safe to call with Sync and Allocate.
func (ta *AckManager) Allocate(ctx context.Context) (*Acker, error) {
	metricsGuard := ta.metrics.StartAllocateTimeTick()
	ta.allocateMu.Lock()
	defer ta.allocateMu.Unlock()

	// allocate one from underlying allocator first.
	ts, err := resource.Resource().TSOAllocator().Allocate(ctx)
	if err != nil {
		metricsGuard.Done(0, err)
		return nil, err
	}
	// An append cannot reach the WAL before registration, so concurrent ACKs
	// only need registered timestamps when capturing their EndTimestamp.
	ta.mu.Lock()
	defer ta.mu.Unlock()
	ta.lastAllocatedTimeTick = ts

	// create new timestampAck for ack process.
	// add ts to heap wait for ack.
	acker := &Acker{
		acknowledged: false,
		detail:       newAckDetail(ts, ta.lastConfirmedManager.GetLastConfirmedMessageID()),
		manager:      ta,
	}
	ta.notAckHeap.Push(acker)
	metricsGuard.Done(ts, err)
	return acker, nil
}

// AllocateForAppend retries allocation until success or WAL lifecycle cancellation.
// Neither the shared allocator's lock nor either AckManager lock is held across retry backoff.
// Background TimeTick sync uses Allocate directly: its context belongs to the
// process-wide inspector, so an infinite retry there could block a WAL's shutdown.
func (ta *AckManager) AllocateForAppend(ctx context.Context, barrierTimeTick uint64) (*Acker, error) {
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = 10 * time.Millisecond
	b.MaxInterval = 5 * time.Second
	b.MaxElapsedTime = 0
	b.Reset()
	for {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		var acker *Acker
		var err error
		if barrierTimeTick == 0 {
			acker, err = ta.Allocate(ctx)
		} else {
			acker, err = ta.AllocateWithBarrier(ctx, barrierTimeTick)
		}
		if err == nil {
			return acker, nil
		}
		mlog.Warn(ctx, "allocate WAL timestamp failed, retrying", mlog.Err(err))
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-time.After(b.NextBackOff()):
		}
	}
}

// SyncAndGetAcknowledged syncs the ack records with allocator, and get the last all acknowledged info.
// Concurrent safe to call with Allocate.
func (ta *AckManager) SyncAndGetAcknowledged(ctx context.Context) ([]*AckDetail, error) {
	// local timestamp may out of date, sync the underlying allocator before get last all acknowledged.
	resource.Resource().TSOAllocator().SyncIfExpired(50 * time.Millisecond)

	// Allocate may be uncalled in long term, and the recorder may be out of date.
	// Do a Allocate and Ack, can sync up the recorder with internal timetick.TimestampAllocator latest time.
	tsWithAck, err := ta.Allocate(ctx)
	if err != nil {
		return nil, err
	}
	tsWithAck.Ack(OptSync())

	ta.mu.Lock()
	defer ta.mu.Unlock()

	details := ta.acknowledgedDetails
	ta.acknowledgedDetails = make(sortedDetails, 0, 5)
	return details, nil
}

// WaitConfirmed waits until the appends allocated so far let the confirmed prefix
// reach target. A failed append also finishes. It returns at once if nothing has
// been allocated up to target: only a sync can then move the prefix that far.
func (ta *AckManager) WaitConfirmed(ctx context.Context, target uint64) error {
	ta.mu.Lock()
	allocated := ta.lastAllocatedTimeTick
	ta.mu.Unlock()
	if allocated < target {
		return nil
	}
	_, err := ta.confirmed.Wait(ctx, target)
	return err
}

// ack marks the timestamp as acknowledged.
func (ta *AckManager) ack(acker *Acker) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	acker.acknowledged = true
	acker.detail.EndTimestamp = ta.lastAllocatedTimeTick
	ta.metrics.CountAcknowledgeTimeTick(acker.ackDetail().IsSync)
	ta.popUntilLastAllAcknowledged()
}

// popUntilLastAllAcknowledged pops the timestamps until the one that all timestamps before it have been acknowledged.
func (ta *AckManager) popUntilLastAllAcknowledged() {
	// pop all acknowledged timestamps.
	acknowledgedDetails := make(sortedDetails, 0, 5)
	for ta.notAckHeap.Len() > 0 && ta.notAckHeap.Peek().acknowledged {
		ack := ta.notAckHeap.Pop()
		acknowledgedDetails = append(acknowledgedDetails, ack.ackDetail())
	}
	if len(acknowledgedDetails) == 0 {
		return
	}

	// update last confirmed time tick.
	ta.lastConfirmedTimeTick = acknowledgedDetails[len(acknowledgedDetails)-1].BeginTimestamp
	ta.metrics.UpdateLastConfirmedTimeTick(ta.lastConfirmedTimeTick)

	ta.lastConfirmedManager.AddConfirmedDetails(acknowledgedDetails, ta.lastConfirmedTimeTick)
	ta.acknowledgedDetails = append(ta.acknowledgedDetails, acknowledgedDetails...)
	ta.confirmed.Advance(ta.lastConfirmedTimeTick)
}

// TakeAcknowledgedForSwitch transfers the old batch while PChannel writes and
// ordinary Sync are excluded. The boundary itself has not been acknowledged yet.
func (ta *AckManager) TakeAcknowledgedForSwitch() []*AckDetail {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	details := ta.acknowledgedDetails
	ta.acknowledgedDetails = nil
	return details
}

// CompleteWALSwitch is called only after the old batch and its durable boundary
// have been published to WAB. The boundary is the only remaining allocation.
func (ta *AckManager) CompleteWALSwitch(boundary *Acker, start message.MessageID) {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	if ta.notAckHeap.Len() != 1 || ta.notAckHeap.Peek() != boundary {
		panic("WAL switch with outstanding appends")
	}
	ta.notAckHeap.Pop()
	ta.acknowledgedDetails = nil
	ta.lastConfirmedTimeTick = boundary.Timestamp()
	ta.confirmed.Advance(ta.lastConfirmedTimeTick)
	ta.lastConfirmedManager = newLastConfirmedManager(start)
	ta.metrics.CountAcknowledgeTimeTick(false)
	ta.metrics.UpdateLastConfirmedTimeTick(ta.lastConfirmedTimeTick)
}
