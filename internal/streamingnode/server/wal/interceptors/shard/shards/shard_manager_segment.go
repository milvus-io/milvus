package shards

import (
	"sync"

	"github.com/cockroachdb/errors"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/utils"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// AssignSegmentRequest is a request to allocate segment.
type AssignSegmentRequest struct {
	CollectionID     int64
	PartitionID      int64
	ModifiedMetrics  stats.ModifiedMetrics
	RuntimeFlushSize uint64
	TimeTick         uint64
	TxnSession       TxnSession
}

type assignmentBatchFinalizer struct {
	once       sync.Once
	onCommit   func()
	onRollback func()
}

func (f *assignmentBatchFinalizer) commit() {
	if f == nil {
		return
	}
	f.once.Do(func() {
		if f.onCommit != nil {
			f.onCommit()
		}
	})
}

func (f *assignmentBatchFinalizer) rollback() {
	if f == nil {
		return
	}
	f.once.Do(func() {
		if f.onRollback != nil {
			f.onRollback()
		}
	})
}

// AssignSegmentResult is a result of segment allocation.
// The sum of Results.Row is equal to InserMetrics.NumRows.
type AssignSegmentResult struct {
	SegmentID   int64
	Acknowledge *atomic.Int32 // used to ack the segment assign result has been consumed
	finalizer   *assignmentBatchFinalizer
}

// Commit finalizes deferred stats notifications and insert metrics for this
// assignment (idempotent across all results in the same AssignSegments batch).
func (r *AssignSegmentResult) Commit() {
	if r == nil {
		return
	}
	r.finalizer.commit()
}

// Rollback reverts pre-allocated segment stats for this assignment when a write
// fails strictly before WAL persistence (idempotent across all results in the
// same AssignSegments batch). Must be called before Ack().
func (r *AssignSegmentResult) Rollback() {
	if r == nil {
		return
	}
	r.finalizer.rollback()
}

// Ack acks the segment assign result has been consumed.
// Must be only call once after the segment assign result has been consumed.
// If neither Commit nor Rollback was called yet, Ack commits the deferred
// accounting before releasing the ack semaphore.
func (r *AssignSegmentResult) Ack() {
	r.Commit()
	r.Acknowledge.Dec()
}

// PendingDelete tracks delete pressure recorded before WAL append so it can be
// committed (observing delete metrics) on append completion or rolled back if
// the write fails strictly before WAL persistence.
type PendingDelete struct {
	once     sync.Once
	commit   func()
	rollback func()
}

// Commit finalizes deferred delete metrics (idempotent).
func (p *PendingDelete) Commit() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.commit != nil {
			p.commit()
		}
	})
}

// Rollback reverts recorded delete pressure without observing delete metrics
// (idempotent).
func (p *PendingDelete) Rollback() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.rollback != nil {
			p.rollback()
		}
	})
}

// CheckIfSegmentCanBeCreated checks if a segment can be created for the specified collection and partition.
func (m *shardManagerImpl) CheckIfSegmentCanBeCreated(uniquePartitionKey PartitionUniqueKey, segmentID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.checkIfSegmentCanBeCreated(uniquePartitionKey, segmentID)
}

// checkIfSegmentCanBeCreated checks if a segment can be created for the specified collection and partition.
func (m *shardManagerImpl) checkIfSegmentCanBeCreated(uniquePartitionKey PartitionUniqueKey, segmentID int64) error {
	// segment can be created only if the collection and partition exists.
	if err := m.checkIfPartitionExists(uniquePartitionKey); err != nil {
		return err
	}

	if m := m.partitionManagers[uniquePartitionKey].GetSegmentManager(segmentID); m != nil {
		return ErrSegmentExists
	}
	return nil
}

// CheckIfSegmentCanBeDropped checks if a segment can be flushed.
func (m *shardManagerImpl) CheckIfSegmentCanBeFlushed(uniquePartitionKey PartitionUniqueKey, segmentID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.checkIfSegmentCanBeFlushed(uniquePartitionKey, segmentID)
}

// checkIfSegmentCanBeFlushed checks if a segment can be flushed.
func (m *shardManagerImpl) checkIfSegmentCanBeFlushed(uniquePartitionKey PartitionUniqueKey, segmentID int64) error {
	if err := m.checkIfPartitionExists(uniquePartitionKey); err != nil {
		return err
	}

	// segment can be flushed only if the segment exists, and its state is flushed.
	// pm must exists, because we have checked the partition exists.
	pm := m.partitionManagers[uniquePartitionKey]
	sm := pm.GetSegmentManager(segmentID)
	if sm == nil {
		return ErrSegmentNotFound
	}
	if !sm.IsFlushed() {
		return ErrSegmentOnGrowing
	}
	return nil
}

// CreateSegment creates a new segment manager when create segment message is written into wal.
func (m *shardManagerImpl) CreateSegment(msg message.ImmutableCreateSegmentMessageV2) {
	logger := m.Logger().With(mlog.FieldMessage(msg))

	m.mu.Lock()
	defer m.mu.Unlock()
	uniquePartitionKey := PartitionUniqueKey{CollectionID: msg.Header().CollectionId, PartitionID: msg.Header().PartitionId}
	if err := m.checkIfSegmentCanBeCreated(uniquePartitionKey, msg.Header().SegmentId); err != nil {
		logger.Warn(m.ctx, "segment already exists")
		return
	}

	s := newSegmentAllocManager(m.pchannel, msg)
	pm, ok := m.partitionManagers[uniquePartitionKey]
	if !ok {
		panic("critical error: partition manager not found when a segment is created")
	}
	pm.AddSegment(s)
}

// FlushSegment flushes the segment when flush message is written into wal.
func (m *shardManagerImpl) FlushSegment(msg message.ImmutableFlushMessageV2) {
	collectionID := msg.Header().CollectionId
	partitionID := msg.Header().PartitionId
	segmentID := msg.Header().SegmentId
	logger := m.Logger().With(mlog.FieldMessage(msg))

	m.mu.Lock()
	defer m.mu.Unlock()
	uniquePartitionKey := PartitionUniqueKey{CollectionID: collectionID, PartitionID: partitionID}
	if err := m.checkIfSegmentCanBeFlushed(uniquePartitionKey, segmentID); err != nil {
		logger.Warn(m.ctx, "segment can not be flushed", mlog.Err(err))
		return
	}

	pm, ok := m.partitionManagers[uniquePartitionKey]
	if !ok {
		logger.Warn(m.ctx, "partition not found when FlushSegment")
		return
	}
	pm.MustRemoveFlushedSegment(segmentID)
}

// AssignSegment assigns a segment for a assign segment request.
func (m *shardManagerImpl) AssignSegment(req *AssignSegmentRequest) (*AssignSegmentResult, error) {
	results, err := m.AssignSegments([]*AssignSegmentRequest{req})
	if err != nil {
		return nil, err
	}
	return results[0], nil
}

// RecordDelete accounts only the delete portion of a logical write.
func (m *shardManagerImpl) RecordDelete(vchannel string, timeTick, rows, binarySize uint64) {
	m.RecordDeleteDeferred(vchannel, timeTick, rows, binarySize).Commit()
}

// RecordDeleteDeferred records delete pressure before WAL append and returns a
// PendingDelete handle whose delete metrics are deferred until Commit and whose
// delete pressure can be reverted via Rollback on pre-persistence failure.
func (m *shardManagerImpl) RecordDeleteDeferred(vchannel string, timeTick, rows, binarySize uint64) *PendingDelete {
	m.mu.Lock()
	defer m.mu.Unlock()
	rollbackStats := resource.Resource().SegmentStatsManager().RecordDeleteWithRollback(m.pchannel.Name, vchannel, timeTick, rows, binarySize)
	return &PendingDelete{
		commit: func() {
			m.metrics.ObserveDelete(rows)
		},
		rollback: rollbackStats,
	}
}

// WaitUntilGrowingSegmentReady waits until the growing segment is ready.
func (m *shardManagerImpl) WaitUntilGrowingSegmentReady(uniquePartitionKey PartitionUniqueKey) (<-chan struct{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.checkIfPartitionExists(uniquePartitionKey); err != nil {
		return nil, err
	}
	return m.partitionManagers[uniquePartitionKey].WaitPendingGrowingSegmentReady(), nil
}

// FlushAndFenceSegmentAllocUntil flush all segment that contains the message which timetick is less than the incoming timetick.
// It will be used for message like ManualFlush, SchemaChange, TruncateCollection operations that want the exists segment to be flushed.
// !!! The returned segmentIDs may be is on-flushing state(which is on-flushing, a segmentFlushWorker is running, but not send into wal yet)
// !!! The caller should promise the returned segmentIDs to be flushed.
func (m *shardManagerImpl) FlushAndFenceSegmentAllocUntil(collectionID int64, timetick uint64) ([]int64, error) {
	logger := m.Logger().With(mlog.FieldCollectionID(collectionID), mlog.Uint64("timetick", timetick))
	m.mu.Lock()
	defer m.mu.Unlock()
	segmentIDs, err := m.flushAndFenceSegmentAllocUntil(collectionID, timetick)
	if err != nil {
		return nil, err
	}
	logger.Info(m.ctx, "segments should be flushed when FlushAndFenceSegmentAllocUntil", mlog.Int64s("segmentIDs", segmentIDs))
	return segmentIDs, nil
}

func (m *shardManagerImpl) FlushAllAndFenceSegmentAllocUntil(timetick uint64) ([]int64, error) {
	logger := m.Logger().With(mlog.Uint64("timetick", timetick))
	m.mu.Lock()
	defer m.mu.Unlock()

	segmentIDs := make([]int64, 0)
	for collectionID := range m.collections {
		ids, _ := m.flushAndFenceSegmentAllocUntil(collectionID, timetick)
		segmentIDs = append(segmentIDs, ids...)
	}
	logger.Info(m.ctx, "segments should be flushed when FlushAllAndFenceSegmentAllocUntil", mlog.Int64s("segmentIDs", segmentIDs))
	return segmentIDs, nil
}

func (m *shardManagerImpl) flushAndFenceSegmentAllocUntil(collectionID int64, timetick uint64) ([]int64, error) {
	logger := m.Logger().With(mlog.FieldCollectionID(collectionID), mlog.Uint64("timetick", timetick))

	if err := m.checkIfCollectionExists(collectionID); err != nil {
		logger.Warn(m.ctx, "collection not found when FlushAndFenceSegmentAllocUntil", mlog.Err(err))
		return nil, err
	}

	collectionInfo := m.collections[collectionID]
	segmentIDs := make([]int64, 0, len(collectionInfo.PartitionIDs))
	// collect all partitions
	for partitionID := range collectionInfo.PartitionIDs {
		// Seal all segments and fence assign to the partition manager.
		uniqueKey := PartitionUniqueKey{CollectionID: collectionID, PartitionID: partitionID}
		pm, ok := m.partitionManagers[uniqueKey]
		if !ok {
			logger.Warn(m.ctx, "partition not found when FlushAndFenceSegmentAllocUntil", mlog.FieldPartitionID(partitionID))
			continue
		}
		newSealedSegments := pm.FlushAndFenceSegmentUntil(timetick)
		segmentIDs = append(segmentIDs, newSealedSegments...)
	}
	return segmentIDs, nil
}

// AsyncFlushSegment triggers the segment to be flushed when flush message is written into wal.
func (m *shardManagerImpl) AsyncFlushSegment(signal utils.SealSegmentSignal) {
	logger := m.Logger().With(
		mlog.FieldCollectionID(signal.SegmentBelongs.CollectionID),
		mlog.FieldPartitionID(signal.SegmentBelongs.PartitionID),
		mlog.FieldSegmentID(signal.SegmentBelongs.SegmentID),
	)
	m.mu.Lock()
	defer m.mu.Unlock()

	pm, ok := m.partitionManagers[signal.SegmentBelongs.PartitionUniqueKey()]
	if !ok {
		logger.Warn(m.ctx, "partition not found when AsyncMustSeal, may be already dropped")
		return
	}
	if err := pm.AsyncFlushSegment(signal); err != nil {
		logger.Warn(m.ctx, "segment not found when AsyncMustSeal, may be already sealed", mlog.Err(err))
	}
}

// AssignSegments assigns one receiving-cluster segment per target partition.
// No rows or bytes are charged until all targets pass admission.
func (m *shardManagerImpl) AssignSegments(requests []*AssignSegmentRequest) ([]*AssignSegmentResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	selected := make([]*segmentAllocManager, len(requests))
	allocations := make([]stats.Allocation, len(requests))
	waiting := false
	for index, req := range requests {
		pm := m.partitionManagers[PartitionUniqueKey{CollectionID: req.CollectionID, PartitionID: req.PartitionID}]
		if pm == nil {
			return nil, ErrPartitionNotFound
		}
		req.RuntimeFlushSize = req.ModifiedMetrics.BinarySize
		segment, err := pm.prepareAssignment(req)
		if errors.Is(err, ErrWaitForNewSegment) {
			// Start every missing partition's allocation in this admission round.
			waiting = true
			continue
		}
		if err != nil {
			return nil, err
		}
		selected[index] = segment
		allocations[index] = stats.Allocation{SegmentID: selected[index].GetSegmentID(), Modified: req.ModifiedMetrics, RuntimeFlushSize: req.RuntimeFlushSize}
	}
	if waiting {
		return nil, ErrWaitForNewSegment
	}
	// Hold every Ack before accounting; failed accounting releases the entire set.
	// Capacity/HWM seal notifications and insert metrics are deferred until
	// Commit/Ack so pre-persistence failures (e.g. WAL-boundary encryption) can
	// roll back without phantom stats or premature seals.
	results := make([]*AssignSegmentResult, len(requests))
	for index, segment := range selected {
		results[index] = segment.acquireAck()
	}
	pending, err := resource.Resource().SegmentStatsManager().AllocRowsBatchDeferred(allocations)
	if err != nil {
		for _, result := range results {
			result.Ack()
		}
		return nil, ErrWaitForNewSegment
	}
	observedMetrics := make([]stats.ModifiedMetrics, len(requests))
	for index, req := range requests {
		selected[index].registerTxnCleanup(req)
		observedMetrics[index] = req.ModifiedMetrics
	}
	finalizer := &assignmentBatchFinalizer{
		onCommit: func() {
			for _, observed := range observedMetrics {
				m.metrics.ObserveInsert(observed.Rows, observed.BinarySize)
			}
			pending.Commit()
		},
		onRollback: pending.Rollback,
	}
	for _, result := range results {
		result.finalizer = finalizer
	}
	return results, nil
}
