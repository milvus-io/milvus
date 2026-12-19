package recovery

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// runBoundedRecovery replays the persisted checkpoint through the recovery
// barrier with complete message semantics and returns the recovered write path.
// Only this startup observation is bounded; the same stream remains open for live replay.
func (r *recoveryStorageImpl) runBoundedRecovery(
	ctx context.Context,
	recoveryStreamBuilder RecoveryStreamBuilder,
	lastTimeTickMessage message.ImmutableMessage,
) (snapshot *RecoverySnapshot, err error) {
	r.metrics.ObserveStateChange(recoveryStorageStateStreamRecovering)
	r.metrics.ObServePersistedMetrics(r.checkpoint.TimeTick)
	r.SetLogger(resource.Resource().Logger().With(
		mlog.FieldComponent(componentRecoveryStorage),
		mlog.String("channel", recoveryStreamBuilder.Channel().String()),
		mlog.String("startMessageID", r.checkpoint.MessageID.String()),
		mlog.Uint64("fromTimeTick", r.checkpoint.TimeTick),
		mlog.Uint64("toTimeTick", lastTimeTickMessage.TimeTick()),
		mlog.String("state", recoveryStorageStateStreamRecovering),
	))

	r.Logger().Info(context.TODO(), "recover from wal stream...")
	recoveryTimeTick := r.checkpoint.TimeTick
	expiredTxns := utility.NewExpiredTxns()
	var lastSwitchTick uint64
	rs := recoveryStreamBuilder.Build(BuildRecoveryStreamParam{
		ExpiredTxns:     expiredTxns,
		StartCheckpoint: r.checkpoint.MessageID,
		RecoveryBarrier: lastTimeTickMessage,
		StopAtWALSwitch: true,
	})
	r.recoveryStream = rs
	defer func() {
		if err != nil {
			r.Logger().Warn(context.TODO(), "recovery from wal stream failed", mlog.Err(err))
		}
	}()
	replicaStream, fromReplica := rs.(ReplicaRecoveryStream)
	var tombstones *utility.TxnTombstones
	if !fromReplica {
		tombstones = utility.NewTxnTombstones()
		tombstones.Advance(lastTimeTickMessage.TimeTick())
	}
L:
	for {
		select {
		case <-ctx.Done():
			return nil, merr.Wrap(ctx.Err(), "failed to recover from wal")
		case msg, ok := <-rs.Chan():
			if !ok {
				if err := rs.Error(); err != nil {
					return nil, merr.Wrap(err, "failed to read the recovery stream")
				}
				return nil, merr.WrapErrServiceUnavailableMsg("recovery stream ended before the startup barrier")
			}
			// Result recovery also uses complete transactions in the replayed prefix,
			// even when their data effects are already checkpointed.
			if !fromReplica {
				tombstones.Observe(msg)
			}
			// LastConfirmedMessageID can replay an already completed prefix.
			// Filter after scanner ordering and transaction assembly so older txn
			// fragments can still contribute to a commit beyond the checkpoint.
			if msg.TimeTick() > recoveryTimeTick {
				if err := r.observeRecoveryMessage(ctx, msg); err != nil {
					return nil, err
				}
			}
			if !fromReplica && message.IsWALSwitch(msg) {
				start, switchErr := message.WALSwitchStart(msg)
				if switchErr != nil {
					return nil, switchErr
				}
				if start.WALName() != msg.WALName() {
					if msg.TimeTick() <= lastSwitchTick {
						return nil, merr.WrapErrDataIntegrityMsg("non-increasing WAL switch boundary during recovery")
					}
					lastSwitchTick = msg.TimeTick()
					switcher, ok := recoveryStreamBuilder.(RecoveryWALSwitcher)
					if !ok {
						return nil, merr.WrapErrServiceInternalMsg("recovery stream cannot switch physical WAL")
					}
					_ = rs.Close()
					lastTimeTickMessage, err = switcher.SwitchWAL(ctx, start)
					if err != nil {
						return nil, merr.Wrap(err, "open next WAL recovery leg")
					}
					rs = recoveryStreamBuilder.Build(BuildRecoveryStreamParam{
						ExpiredTxns:     expiredTxns,
						StartCheckpoint: start, StartAfterCheckpoint: true,
						RecoveryBarrier: lastTimeTickMessage, StopAtWALSwitch: true,
					})
					r.recoveryStream = rs
					continue
				}
			}
			if msg.MessageType() == message.MessageTypeRecoveryBarrier && msg.TimeTick() == lastTimeTickMessage.TimeTick() {
				break L
			}
		}
	}
	if r.pkindex != nil {
		// After the barrier every replayed write is in the index, and no live
		// writer runs before this function returns. The install tasks that Run
		// submits run in the background.
		if err := r.pkindex.Run(ctx); err != nil {
			return nil, merr.Wrap(err, "finish the primary key index recovery")
		}
	}
	snapshot = r.buildInitialRecoverySnapshot()
	snapshot.RecoveryBarrier = lastTimeTickMessage
	snapshot.TxnBuffer = rs.TxnBuffer()
	if fromReplica {
		tombstones = replicaStream.TxnTombstones()
	}
	if snapshot.TxnBuffer != nil && snapshot.TxnBuffer.ExpiredTxns() != nil {
		snapshot.TxnBuffer.ExpiredTxns().Advance(lastTimeTickMessage.TimeTick())
	}
	snapshot.TxnTombstones = tombstones
	snapshot.SummaryRecovery, err = r.buildIdempotencySnapshots(ctx)
	if err != nil {
		return nil, err
	}
	if snapshot.SummaryRecovery != nil {
		snapshot.SummarySnapshots = snapshot.SummaryRecovery.VChannels
	}
	vchannelCount := len(snapshot.WritePathRecovery.VChannels)
	segmentCount := len(snapshot.WritePathRecovery.GrowingSegments)
	logFields := []mlog.Field{
		mlog.String("channel", recoveryStreamBuilder.Channel().String()),
		mlog.Int("vchannels", vchannelCount),
		mlog.Int("segments", segmentCount),
		mlog.String("checkpoint", snapshot.Checkpoint.MessageID.String()),
		mlog.Uint64("checkpointTimeTick", snapshot.Checkpoint.TimeTick),
	}
	r.Logger().Info(context.TODO(), "recovery from wal stream done", logFields...)
	return snapshot, nil
}

// observeRecoveryMessage validates replayed segment metadata before applying it.
func (r *recoveryStorageImpl) observeRecoveryMessage(ctx context.Context, msg message.ImmutableMessage) error {
	if msg.MessageType() == message.MessageTypeCreateSegment {
		header := message.MustAsImmutableCreateSegmentMessageV2(msg).Header()
		if err := storagecommon.ValidateSegmentStorageVersion(header.GetSegmentId(), header.GetStorageVersion()); err != nil {
			return err
		}
	}
	if err := r.observeMessage(ctx, msg); err != nil {
		return merr.Wrap(err, "failed to dispatch recovery message")
	}
	return nil
}

func (r *recoveryStorageImpl) buildInitialRecoverySnapshot() *RecoverySnapshot {
	snapshot := &RecoverySnapshot{
		WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
			VChannels:       make(map[string]moduleapi.VChannelWritePathRecoveryState),
			GrowingSegments: make(map[int64]moduleapi.SegmentWritePathRecoveryState),
		},
		Checkpoint:      r.getCompletedCheckpoint(),
		PChannelControl: clonePChannelControl(r.pchannelControl),
	}
	if r.vchannelManager != nil {
		snapshot.WritePathRecovery = r.vchannelManager.RecoverySnapshot()
	}
	if r.pkindex != nil {
		snapshot.PKIndex = r.pkindex
	}
	return snapshot
}

// buildIdempotencySnapshots restores only the newest retained keyed facts within
// the PChannel's TTL and size budget. Process-local access refreshes and soft
// per-VChannel floors are deliberately not recovery promises.
func (r *recoveryStorageImpl) buildIdempotencySnapshots(ctx context.Context) (*idempotencyview.RecoverySnapshot, error) {
	if r.summaryManager == nil {
		return nil, nil
	}
	snapshots, err := r.summaryManager.ReadIdempotencyRecovery(ctx, idempotencyview.LoadRetentionConfig(), time.Now())
	if err != nil {
		return nil, merr.Wrap(err, "failed to read the idempotency summary")
	}
	return snapshots, nil
}
