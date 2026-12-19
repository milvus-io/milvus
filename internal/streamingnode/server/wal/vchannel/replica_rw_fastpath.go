package vchannel

import (
	"context"
	"math"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// Writer recovery can be bound before write admission opens. Query resources
// survive detachment, but writer shutdown cancels active summary replays.
func (q *ReplicaQueries) writerRecovery() *PChannelRecoveryManager {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.recovery
}

type writerSnapshot struct {
	vc       *VChannelView
	segments map[int64]*streamingpb.SegmentAssignmentMeta
	pending  map[int64][]message.ImmutableMessage
	observed uint64
	frontier uint64
}

// Read the PChannel prefix before taking the module lock. A concurrent
// dispatch may already have updated this shard but not published that prefix.
func (m *VChannelRecoveryModule) snapshotForReplica(prefix, floor uint64, includeSegments bool) *writerSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	observed := max(prefix, m.queryObservedTimeTick)
	if m.removed || m.vchannelView == nil || observed < floor {
		return nil
	}
	// Pending drops are runtime-only fences absent from AssignmentMeta. Replay
	// only needs their IDs and ticks, never the pre-drop persistence snapshots.
	source := m.vchannelView
	source.mu.Lock()
	vc := newVChannelViewFromOwnedMeta(proto.CloneOf(source.meta))
	for _, drop := range source.pendingDrops {
		vc.pendingDrops = append(vc.pendingDrops, pendingDrop{partitionID: drop.partitionID, timeTick: drop.timeTick})
	}
	source.mu.Unlock()
	snap := &writerSnapshot{
		vc: vc, observed: observed, frontier: max(observed, vc.meta.CheckpointTimeTick),
	}
	if !includeSegments {
		return snap
	}
	snap.segments = make(map[int64]*streamingpb.SegmentAssignmentMeta, len(m.segments))
	snap.pending = make(map[int64][]message.ImmutableMessage)
	for id, seg := range m.segments {
		base, pending, checkpoint, ok := seg.ReplicaSnapshot()
		if !ok {
			return nil
		}
		snap.frontier = max(snap.frontier, checkpoint, base.CheckpointTimeTick)
		snap.segments[id] = base
		// L0 admission can fail after buffering an insert. Leave the ordered
		// suffix beyond the last successful observation to WAL replay.
		for len(pending) > 0 && pending[len(pending)-1].TimeTick() > observed {
			pending = pending[:len(pending)-1]
		}
		if len(pending) > 0 {
			snap.pending[id] = pending
		}
	}
	return snap
}

func (q *ReplicaQueries) tryCaptureFromWriter(ctx context.Context, meta *viewpb.QueryViewMeta, scope captureScope, install func(walview.VChannelWALView)) (bool, error) {
	cursor, floor, err := q.buffer.Pin(false)
	if err != nil {
		return true, err
	}
	defer cursor.Close()
	recovery := q.writerRecovery()
	if recovery == nil {
		return false, nil
	}
	module := recovery.Module(meta.Vchannel)
	if module == nil {
		return false, nil
	}
	var stream wal.TransformLogStream
	if scope == captureGrowing {
		stream = recovery.SummaryStream()
		if stream == nil {
			return false, nil
		}
	}
	snap := module.snapshotForReplica(recovery.ObservedTimeTick(), floor, scope != captureSchema)
	if snap == nil {
		return false, nil
	}

	q.events.Lock()
	defer q.events.Unlock()
	if err := q.waitForWALLocked(ctx, snap.frontier); err != nil {
		return true, err
	}
	var delta []message.ImmutableMessage
	if q.through > snap.observed {
		delta, err = cursor.WindowAfter(snap.observed, q.through)
		if err != nil {
			return true, err
		}
	}
	// Use the same schema, partition, seal and per-assignment checkpoint rules
	// as catalog replay. Txn inserts inherit the outer message's commit tick.
	view, err := buildReplicaView(ctx, meta, snap.vc, snap.segments, delta, q.through)
	if err != nil {
		return true, err
	}
	for i := range view.SegmentSnapshot.Segments {
		seg := &view.SegmentSnapshot.Segments[i]
		if pending := snap.pending[seg.SegmentID]; len(pending) > 0 {
			seg.Data.InsertMessages = append(pending, seg.Data.InsertMessages...)
		}
	}
	view.TransformLogStream = stream
	return true, q.installReplicaViewLocked(ctx, meta, scope, view, install)
}

func (q *ReplicaQueries) trySyncAssignmentsFromWriter(ctx context.Context, vc string, covered *atomic.Int64, required int64, enqueue func(walview.VChannelResourceEvent) bool) (bool, error) {
	recovery := q.writerRecovery()
	if recovery == nil {
		return false, nil
	}
	module := recovery.Module(vc)
	if module == nil {
		return false, nil
	}

	// The registration's assignment check has already waited for publication.
	// Copy only the bindings and release the module before waiting for the WAL.
	module.mu.Lock()
	if module.removed {
		module.mu.Unlock()
		return false, nil
	}
	var frontier uint64
	var seals []walview.FlushedSegment
	for _, seg := range module.segments {
		if seal, ok := seg.ReplicaSeal(required); ok {
			seals = append(seals, seal)
			frontier = max(frontier, seal.FlushTimeTick)
		}
	}
	module.mu.Unlock()

	q.events.Lock()
	defer q.events.Unlock()
	if err := q.waitForWALLocked(ctx, frontier); err != nil {
		return true, err
	}
	after := covered.Load()
	if required <= after {
		return true, nil
	}
	for _, seal := range seals {
		if seal.SealedAtDataVersion.StreamingVersion <= after {
			continue
		}
		event := &walview.SegmentSealedEvent{SegmentID: seal.SegmentID, VChannel: vc, SealedAtDataVersion: seal.SealedAtDataVersion}
		if !enqueue(walview.VChannelResourceEvent{SegmentSealed: event}) {
			return true, context.Canceled
		}
	}
	covered.Store(required)
	return true, nil
}

// trySyncSegmentSealsFromWriter copies individual first seals from the bound
// writer. Publication of these seals does not extend assignment coverage.
func (q *ReplicaQueries) trySyncSegmentSealsFromWriter(ctx context.Context, vc string, ids []int64, enqueue func(walview.VChannelResourceEvent) bool) (bool, error) {
	q.mu.Lock()
	recovery, owner := q.recovery, q.writerContext
	q.mu.Unlock()
	if recovery == nil {
		return false, nil
	}
	module := recovery.Module(vc)
	if module == nil {
		return false, nil
	}

	module.mu.Lock()
	if module.removed {
		module.mu.Unlock()
		return false, nil
	}
	var seals []walview.FlushedSegment
	for _, id := range ids {
		seg := module.segments[id]
		if seg == nil {
			module.mu.Unlock()
			return false, nil // The catalog may still have the assignment.
		}
		if seal, ok := seg.ReplicaSeal(math.MaxInt64); ok {
			seals = append(seals, seal)
		}
	}
	module.mu.Unlock()

	q.events.Lock()
	defer q.events.Unlock()
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if owner.Err() != nil {
		return false, nil // Demoted while sampling the writer.
	}
	for _, seal := range seals {
		// As with the catalog path, retry the handoff after WAL catches up.
		if seal.FlushTimeTick > q.through {
			continue
		}
		if err := enqueueSegmentSeal(ctx, vc, seal.SegmentID, seal.SealedAtDataVersion, enqueue); err != nil {
			return true, err
		}
	}
	return true, ctx.Err()
}
