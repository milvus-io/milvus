package recovery

import (
	"context"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SaveRecoverySnapshot fences every component batch and checkpoint publication
// with the claimed writer term, including component-only progress.
func (rs *recoveryStorageImpl) backgroundTask() {
	ticker := time.NewTicker(rs.cfg.persistInterval)
	defer func() {
		ticker.Stop()
		rs.backgroundTaskNotifier.Finish(struct{}{})
		rs.Logger().Info(context.TODO(), "recovery storage background task exit")
	}()

	for {
		select {
		case <-rs.backgroundTaskNotifier.Context().Done():
			return
		case <-rs.persistNotifier:
		case <-rs.cleanupChanged:
		case <-ticker.C:
		}
		ctx, done, admitted := rs.persistence.Begin(rs.backgroundTaskNotifier.Context())
		if !admitted {
			return
		}
		err := rs.persistDirtySnapshot(ctx, mlog.DebugLevel)
		if err == nil && rs.cleanupFloor != nil {
			err = rs.gcReplicaTombstones(ctx)
		}
		canceled := ctx.Err() != nil
		done()
		if err != nil {
			if !errors.Is(err, metastore.ErrRecoveryWriterFenced) && !canceled && rs.backgroundTaskNotifier.Context().Err() == nil && rs.onFatal != nil {
				rs.onFatal(merr.Wrap(err, "recovery snapshot persistence stopped"))
			}
			return
		}
	}
}

// The persistence worker serializes this scan with ordinary checkpoint writes.
func (rs *recoveryStorageImpl) gcReplicaTombstones(ctx context.Context) error {
	revision, floor := rs.cleanupFloor()
	if revision <= rs.rejectedCleanupRevision {
		return nil
	}
	rs.mu.Lock()
	cp := rs.checkpoint.Clone()
	rs.mu.Unlock()
	cleanup := rs.cleanupContext(cp)
	cleanup.Replicated, cleanup.ReplayFloor = true, floor
	dirty := rs.vchannelManager.ConsumeCleanupSnapshots(cleanup)
	if len(dirty) == 0 {
		return nil
	}
	snapshot, err := rs.buildRecoverySnapshot(&dirtyPersistSnapshot{Checkpoint: cp, ModuleDirtySnaps: dirty})
	if err != nil {
		return err
	}
	snapshot.CleanupRevision = revision
	err = rs.writerCatalog.SaveRecoverySnapshot(ctx, rs.channel.Name, snapshot)
	if errors.Is(err, metastore.ErrStaleCleanupRevision) {
		rs.rejectedCleanupRevision = revision
		return nil
	}
	if err != nil {
		if isRetryableRecoveryPersistError(err) {
			rs.Logger().Warn(ctx, "failed to collect WAL replica tombstones", mlog.Int64("revision", revision), mlog.Err(err))
			return nil
		}
		return err
	}
	for _, s := range dirty {
		s.MarkPersisted()
	}
	return nil
}

// persistDirtySnapshot persists the dirty snapshot to the catalog.
func (rs *recoveryStorageImpl) persistDirtySnapshot(ctx context.Context, lvl mlog.Level) (err error) {
	if rs.pendingPersistSnapshot == nil {
		// if there's no dirty snapshot, generate a new one.
		rs.pendingPersistSnapshot = rs.consumeDirtySnapshot()
	}
	if rs.pendingPersistSnapshot == nil {
		return nil
	}

	snapshot := rs.pendingPersistSnapshot
	rs.metrics.ObserveIsOnPersisting(true)
	defer rs.metrics.ObserveIsOnPersisting(false)
	logger := rs.Logger().With(
		mlog.String("checkpoint", snapshot.Checkpoint.MessageID.String()),
		mlog.Uint64("checkpointTimeTick", snapshot.Checkpoint.TimeTick),
	)
	defer func() {
		if err != nil {
			logger.Warn(context.TODO(), "failed to persist dirty snapshot", mlog.Err(err))
			return
		}
		rs.pendingPersistSnapshot = nil
		logger.Log(context.TODO(), lvl, "persist dirty snapshot")
	}()

	recoverySnapshot, err := rs.buildRecoverySnapshot(snapshot)
	if err != nil {
		return err
	}
	if err := rs.saveRecoverySnapshot(ctx, recoverySnapshot); err != nil {
		return err
	}
	// Only catalog-confirmed M releases the L0 pin. Summary also waits for
	// the oldest retained DataView to cover each Transform section.
	if rs.summaryManager != nil {
		for vchannel, meta := range recoverySnapshot.VChannels {
			if frontier := meta.GetTransformMaterializedTimeTick(); frontier > 0 {
				rs.summaryManager.AdvanceGCTimeTick(vchannel, frontier)
			}
		}
		for vchannel, meta := range recoverySnapshot.VChannelBaseMetas {
			if frontier := meta.GetTransformMaterializedTimeTick(); frontier > 0 {
				rs.summaryManager.AdvanceGCTimeTick(vchannel, frontier)
			}
		}
	}
	for _, dirtySnapshot := range snapshot.ModuleDirtySnaps {
		dirtySnapshot.MarkPersisted()
	}
	if snapshot.CheckpointDirty {
		rs.mu.Lock()
		rs.checkpoint = snapshot.Checkpoint.Clone()
		rs.mu.Unlock()
		if rs.tailController != nil {
			rs.tailController.Publish(snapshot.LogicalEndOffset, snapshot.LogicalEndMessageCount)
		}
		rs.metrics.ObServePersistedMetrics(snapshot.Checkpoint.TimeTick)
		if rs.publishedCheckpoint != nil {
			rs.publishedCheckpoint(snapshot.Checkpoint)
		}
		if snapshot.FinishLegacyMigration && rs.firstCheckpoint != nil {
			select {
			case rs.firstCheckpoint <- nil:
			default: // A terminal error reached Open first.
			}
		}
		rs.simpleTruncateCheckpoint(ctx, snapshot.Checkpoint)
	}
	return
}

func (rs *recoveryStorageImpl) buildRecoverySnapshot(snapshot *dirtyPersistSnapshot) (*metastore.WALRecoverySnapshot, error) {
	recoverySnapshot := &metastore.WALRecoverySnapshot{}
	type snapshotIdentity struct {
		module        moduleapi.ModuleName
		vchannel      string
		segmentID     int64
		schemaCleanup bool
	}
	seen := make(map[snapshotIdentity]struct{}, len(snapshot.ModuleDirtySnaps))
	for _, dirtySnapshot := range snapshot.ModuleDirtySnaps {
		key := dirtySnapshot.Key()
		if key.PChannel != "" && key.PChannel != rs.channel.Name {
			return nil, merr.WrapErrServiceInternalMsg(
				"dirty snapshot pchannel mismatch: expected %s, got %s",
				rs.channel.Name,
				key.PChannel,
			)
		}
		identity := snapshotIdentity{
			module:        dirtySnapshot.ModuleName(),
			vchannel:      key.VChannel,
			segmentID:     key.SegmentID,
			schemaCleanup: dirtySnapshot.Op() == moduleapi.SnapshotOpDeleteSchemas,
		}
		if identity.module == moduleapi.ModuleNameSegment {
			identity.vchannel = ""
		} else {
			identity.segmentID = 0
		}
		if _, ok := seen[identity]; ok {
			return nil, merr.WrapErrServiceInternalMsg(
				"duplicate dirty snapshot for module %s, vchannel %s, segment %d",
				identity.module,
				identity.vchannel,
				identity.segmentID,
			)
		}
		seen[identity] = struct{}{}

		switch dirtySnapshot.ModuleName() {
		case moduleapi.ModuleNameVChannel:
			if key.VChannel == "" {
				return nil, merr.WrapErrServiceInternalMsg("vchannel dirty snapshot is missing vchannel key")
			}
			meta, ok := dirtySnapshot.Payload().(*streamingpb.VChannelMeta)
			if !ok || meta == nil {
				return nil, merr.WrapErrServiceInternalMsg("vchannel dirty snapshot payload is not VChannelMeta")
			}
			if meta.GetVchannel() != key.VChannel {
				return nil, merr.WrapErrServiceInternalMsg(
					"vchannel dirty snapshot key mismatch: expected %s, got %s",
					key.VChannel,
					meta.GetVchannel(),
				)
			}
			switch dirtySnapshot.Op() {
			case moduleapi.SnapshotOpUpsert:
				if recoverySnapshot.VChannels == nil {
					recoverySnapshot.VChannels = make(map[string]*streamingpb.VChannelMeta)
				}
				recoverySnapshot.VChannels[key.VChannel] = meta
			case moduleapi.SnapshotOpUpsertBase:
				if recoverySnapshot.VChannelBaseMetas == nil {
					recoverySnapshot.VChannelBaseMetas = make(map[string]*streamingpb.VChannelMeta)
				}
				recoverySnapshot.VChannelBaseMetas[key.VChannel] = meta
			case moduleapi.SnapshotOpMarkSchemas:
				if recoverySnapshot.MarkedSchemas == nil {
					recoverySnapshot.MarkedSchemas = make(map[string][]*streamingpb.CollectionSchemaOfVChannel)
				}
				recoverySnapshot.MarkedSchemas[key.VChannel] = meta.GetCollectionInfo().GetSchemas()
			case moduleapi.SnapshotOpDeleteSchemas:
				if recoverySnapshot.RemovedVChannelSchemas == nil {
					recoverySnapshot.RemovedVChannelSchemas = make(map[string][]uint64)
				}
				for _, schema := range meta.GetCollectionInfo().GetSchemas() {
					recoverySnapshot.RemovedVChannelSchemas[key.VChannel] = append(
						recoverySnapshot.RemovedVChannelSchemas[key.VChannel], schema.GetCheckpointTimeTick())
				}
			case moduleapi.SnapshotOpDelete:
				if recoverySnapshot.RemovedVChannels == nil {
					recoverySnapshot.RemovedVChannels = make(map[string]*streamingpb.VChannelMeta)
				}
				recoverySnapshot.RemovedVChannels[key.VChannel] = meta
			default:
				return nil, merr.WrapErrServiceInternalMsg("unknown vchannel snapshot op: %d", dirtySnapshot.Op())
			}
		case moduleapi.ModuleNameSegment:
			switch dirtySnapshot.Op() {
			case moduleapi.SnapshotOpUpsert:
				meta, ok := dirtySnapshot.Payload().(*streamingpb.SegmentAssignmentMeta)
				if !ok || meta == nil {
					return nil, merr.WrapErrServiceInternalMsg("segment dirty snapshot payload is not SegmentAssignmentMeta")
				}
				if meta.GetSegmentId() != key.SegmentID {
					return nil, merr.WrapErrServiceInternalMsg(
						"segment dirty snapshot key mismatch: expected %d, got %d",
						key.SegmentID,
						meta.GetSegmentId(),
					)
				}
				if recoverySnapshot.SegmentAssignments == nil {
					recoverySnapshot.SegmentAssignments = make(map[int64]*streamingpb.SegmentAssignmentMeta)
				}
				recoverySnapshot.SegmentAssignments[key.SegmentID] = meta
			case moduleapi.SnapshotOpDelete:
				recoverySnapshot.RemovedSegmentIDs = append(recoverySnapshot.RemovedSegmentIDs, key.SegmentID)
			default:
				return nil, merr.WrapErrServiceInternalMsg("unknown segment snapshot op: %d", dirtySnapshot.Op())
			}
		default:
			return nil, merr.WrapErrServiceInternalMsg("unknown module dirty snapshot: %s", dirtySnapshot.ModuleName())
		}
	}
	if snapshot.SalvageCheckpoint != nil {
		recoverySnapshot.SalvageCheckpoint = snapshot.SalvageCheckpoint.IntoProto()
	}
	if snapshot.CheckpointDirty {
		recoverySnapshot.ConsumeCheckpoint = snapshot.Checkpoint.IntoProto()
		recoverySnapshot.FinishLegacyMigration = snapshot.FinishLegacyMigration
	}
	return recoverySnapshot, nil
}

func (rs *recoveryStorageImpl) saveRecoverySnapshot(ctx context.Context, snapshot *metastore.WALRecoverySnapshot) error {
	return retryOperationWithBackoff(ctx, rs.Logger().With(mlog.String("op", "persistRecoverySnapshot")), func(ctx context.Context) error {
		return rs.writerCatalog.SaveRecoverySnapshot(ctx, rs.channel.Name, snapshot)
	})
}

func (rs *recoveryStorageImpl) simpleTruncateCheckpoint(ctx context.Context, checkpoint *WALCheckpoint) {
	if rs.truncator == nil || checkpoint == nil || checkpoint.MessageID == nil {
		return
	}
	// Backfill pins and post-activation handover floors decouple physical WAL
	// truncation from WALCheckpoint so long-running backfill never stalls the
	// PChannel recovery tail while still preserving WAL records from T_cut onward
	// for independent backfill scanners and post-activation crash durability.
	if rs.pkindex != nil && rs.pkindex.BlocksTruncate(checkpoint.TimeTick, checkpoint.MessageID) {
		return
	}
	_ = rs.truncator.Truncate(ctx, checkpoint.MessageID)
}

func retryOperationWithBackoff(ctx context.Context, logger *mlog.Logger, op func(ctx context.Context) error) error {
	backoff := newBackoff()
	for {
		err := op(ctx)
		if err == nil {
			return nil
		}
		// because underlying kv may report the context.Canceled, context.DeadlineExceeded even if the ctx is not canceled.
		// so we cannot use errors.IsAny(err, context.Canceled, context.DeadlineExceeded) to check the error.
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !isRetryableRecoveryPersistError(err) {
			return err
		}

		nextInterval := backoff.NextBackOff()
		logger.Warn(context.TODO(), "failed to persist operation, wait for retry...", mlog.Duration("nextRetryInterval", nextInterval), mlog.Err(err))
		select {
		case <-time.After(nextInterval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func isRetryableRecoveryPersistError(err error) bool {
	if errors.Is(err, metastore.ErrRecoveryWriterFenced) {
		return false
	}
	if merr.IsRetryableErr(err) {
		return true
	}
	if merr.IsNonRetryableErr(err) || errors.IsAny(
		err,
		merr.ErrServiceInternal,
		merr.ErrDataIntegrity,
		merr.ErrSerializationFailed,
		merr.ErrParameterInvalid,
	) {
		return false
	}
	// MetaKv implementations can return untyped transport/backend errors.
	// Preserve the existing retry behavior for those unknown errors.
	return true
}

func newBackoff() *backoff.ExponentialBackOff {
	backoff := backoff.NewExponentialBackOff()
	backoff.InitialInterval = 10 * time.Millisecond
	backoff.MaxInterval = 1 * time.Second
	backoff.MaxElapsedTime = 0
	backoff.Reset()
	return backoff
}

// fetchDataViewRetention bounds each GC round's Coord call. An unavailable
// frontier postpones retirement and never releases a DataView pin.
func (rs *recoveryStorageImpl) fetchDataViewRetention(ctx context.Context) (map[string]uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	coord, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := coord.GetDataViewRetention(ctx, &datapb.GetDataViewRetentionRequest{Pchannel: rs.channel.Name})
	if err := merr.CheckRPCCall(resp, err); err != nil {
		return nil, err
	}
	if len(resp.CollectionIds) != len(resp.VchannelIndices) || len(resp.CollectionIds) != len(resp.TransformStartAfterTimeticks) {
		return nil, merr.WrapErrServiceInternalMsg("misaligned DataView retention arrays: collections=%d, indices=%d, timeticks=%d", len(resp.CollectionIds), len(resp.VchannelIndices), len(resp.TransformStartAfterTimeticks))
	}
	frontiers := make(map[string]uint64, len(resp.CollectionIds))
	for i, collectionID := range resp.CollectionIds {
		channel := funcutil.GetVirtualChannel(rs.channel.Name, collectionID, int(resp.VchannelIndices[i]))
		frontiers[channel] = resp.TransformStartAfterTimeticks[i]
	}
	return frontiers, nil
}
