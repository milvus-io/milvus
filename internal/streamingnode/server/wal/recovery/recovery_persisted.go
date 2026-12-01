package recovery

import (
	"context"
	"maps"
	"math"
	"sort"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	messageadaptor "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// recoverRecoveryInfoFromMeta retrieves the recovery info for the given channel.
func (r *recoveryStorageImpl) recoverRecoveryInfoFromMeta(ctx context.Context, channelInfo types.PChannelInfo) error {
	r.metrics.ObserveStateChange(recoveryStorageStatePersistRecovering)
	r.SetLogger(resource.Resource().Logger().With(
		mlog.FieldComponent(componentRecoveryStorage),
		mlog.String("channel", channelInfo.String()),
		mlog.String("state", recoveryStorageStatePersistRecovering),
	))

	if r.checkpoint == nil {
		return merr.WrapErrDataIntegrityMsg("missing recovery checkpoint")
	}
	if err := r.fenceConsumeCheckpoint(ctx, channelInfo.Term); err != nil {
		return err
	}
	if r.ackTracker == nil {
		r.installCheckpoint(r.checkpoint)
	}
	r.Logger().Info(context.TODO(), "recover checkpoint done",
		mlog.String("checkpoint", r.checkpoint.MessageID.String()),
		mlog.Uint64("timetick", r.checkpoint.TimeTick),
		mlog.Int64("magic", r.checkpoint.Magic),
	)

	snapshot := r.frozen
	if snapshot == nil {
		snapshot = &FrozenSnapshot{}
		var err error
		snapshot.vchannels, snapshot.segments, err = readRecoveryMeta(ctx, channelInfo.Name)
		if err != nil {
			return err
		}
	}
	vchannelMetas, segmentMetas := snapshot.vchannels, snapshot.segments
	summaryManager, err := r.newSummaryManager(moduleapi.Runtime{Scheduler: r.taskScheduler, Notifier: r})
	if err != nil {
		return err
	}
	if snapshot.summary != nil {
		summaryManager.RestoreSnapshot(snapshot.summary)
	} else if err := summaryManager.Restore(ctx); err != nil {
		return merr.Wrap(err, "restore pchannel summary")
	}
	r.frozen = nil
	if _, err := r.migrateLegacyRecoveryInfo(ctx, vchannelMetas, segmentMetas); err != nil {
		return err
	}
	if err := validateRecoveredViewMeta(
		vchannelMetas,
		segmentMetas,
		true,
	); err != nil {
		return err
	}
	r.Logger().Info(context.TODO(), "recover segment info done", mlog.Int("segments", len(segmentMetas)))
	return r.initRecoveryModules(ctx, vchannelMetas, segmentMetas, summaryManager)
}

// MigrateReplicaCheckpoint prepares the cold writer's durable baseline before pinning a scanner.
func MigrateReplicaCheckpoint(ctx context.Context, channel types.PChannelInfo, cp *utility.WALCheckpoint) (*utility.WALCheckpoint, error) {
	if cp.Magic == utility.RecoveryMagicRecoveryStorageV2 {
		return cp, nil
	}
	if cp.Magic != utility.RecoveryMagicStreamingInitialized {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported recovery checkpoint magic %d", cp.Magic)
	}
	vchannels, segments, err := readRecoveryMeta(ctx, channel.Name)
	if err != nil {
		return nil, err
	}
	r := newRecoveryStorage(channel, cp)
	defer r.closeRecoveryResources()
	r.SetLogger(resource.Resource().Logger().With(mlog.String("channel", channel.String())))
	if _, err := r.migrateLegacyRecoveryInfo(ctx, vchannels, segments); err != nil {
		return nil, err
	}
	return r.checkpoint, nil
}

// FrozenSnapshot contains the durable writer baseline read while the old writer
// continues serving appends. Ownership transfers to one RecoveryStorage.
type FrozenSnapshot struct {
	staged       *recoveryStorageImpl
	unconfirmed  bool
	commitReplay func()
	Checkpoint   *utility.WALCheckpoint
	vchannels    map[string]*streamingpb.VChannelMeta
	segments     map[int64]*streamingpb.SegmentAssignmentMeta
	summary      *walsummary.Snapshot
}

func ReadFrozenSnapshot(ctx context.Context, target types.PChannelInfo) (*FrozenSnapshot, error) {
	catalog := resource.Resource().StreamingNodeCatalog()
	checkpoint, err := catalog.GetConsumeCheckpoint(ctx, target.Name)
	if err != nil {
		return nil, err
	}
	vchannels, segments, err := readRecoveryMeta(ctx, target.Name)
	if err != nil {
		return nil, err
	}
	store := walsummary.NewStore(resource.Resource().ChunkManager(), target.Name, target.Term)
	summary, err := walsummary.ReadSnapshot(ctx, store, target.Term)
	if err != nil {
		return nil, err
	}
	return &FrozenSnapshot{Checkpoint: utility.NewWALCheckpointFromProto(checkpoint), vchannels: vchannels, segments: segments, summary: summary}, nil
}

// PrepareWriterSnapshot stages the local suffix before opening the writer. If
// the source may still be persisting, a failed speculative load can be retried
// with the same pinned suffix once the new writer has claimed the checkpoint.
func PrepareWriterSnapshot(ctx context.Context, target types.PChannelInfo, cursor *replica.RecoveryCursor, floor uint64, retention vchannel.QueryRetention, sourceDrained bool) (*FrozenSnapshot, error) {
	s, err := ReadFrozenSnapshot(ctx, target)
	if err == nil {
		if s.Checkpoint != nil && floor > s.Checkpoint.TimeTick {
			return nil, merr.WrapErrServiceUnavailable("replica buffer no longer covers writer recovery checkpoint")
		}
		s.unconfirmed = !sourceDrained
		if err = s.Prepare(ctx, target, cursor, retention); err == nil {
			return s, nil
		}
		s.Close()
	}
	if sourceDrained || ctx.Err() != nil {
		return nil, err
	}
	return nil, nil
}

func cloneProtoMap[K comparable, V proto.Message](src map[K]V) map[K]V {
	cloned := make(map[K]V, len(src))
	for k, v := range src {
		cloned[k] = proto.CloneOf(v)
	}
	return cloned
}

func equalProtoMap[K comparable, V proto.Message](a, b map[K]V) bool {
	return maps.EqualFunc(a, b, func(x, y V) bool { return proto.Equal(x, y) })
}

// Confirm returns the writer's authoritative recovery input. On a change the
// original cursor still covers the entire suffix for ordinary bounded recovery.
func (s *FrozenSnapshot) Confirm(ctx context.Context, target types.PChannelInfo, cp *utility.WALCheckpoint) (*FrozenSnapshot, error) {
	if s == nil || !s.unconfirmed {
		return s, nil
	}
	actual, err := ReadFrozenSnapshot(ctx, target)
	if err != nil {
		return nil, err
	}
	claimed := cp.IntoProto()
	if !proto.Equal(claimed, actual.Checkpoint.IntoProto()) {
		return nil, merr.WrapErrServiceUnavailable("writer checkpoint changed during recovery")
	}
	expected := s.Checkpoint.IntoProto()
	if expected != nil && cp != nil {
		expected.Term = cp.Term
	}
	matches := proto.Equal(expected, claimed) && equalProtoMap(s.vchannels, actual.vchannels) &&
		equalProtoMap(s.segments, actual.segments) && s.summary.Equal(actual.summary)
	if s.staged != nil {
		// The staged modules own their copies. Release the comparison inputs
		// before waiting for the new writer's WAL barrier.
		s.vchannels, s.segments, s.summary = nil, nil, nil
	}
	if matches {
		s.unconfirmed = false
		return s, nil
	}
	s.Close()
	return actual, nil
}

// Prepare reconstructs writer modules and applies the local confirmed suffix
// while the source still accepts appends. The scheduler cannot run any writer
// side effects before activation. An older metadata format needs the existing
// exclusive migration path and is restored after ownership changes.
func (s *FrozenSnapshot) Prepare(ctx context.Context, target types.PChannelInfo, cursor *replica.RecoveryCursor, retention vchannel.QueryRetention) error {
	if s.Checkpoint == nil || s.Checkpoint.Magic != utility.RecoveryMagicRecoveryStorageV2 {
		return nil
	}
	// The recovery modules take ownership of these values and may mutate them.
	vchannels, segments, manifest := s.vchannels, s.segments, s.summary
	if s.unconfirmed {
		vchannels = cloneProtoMap(vchannels)
		segments = cloneProtoMap(segments)
		manifest = manifest.Clone()
	}
	r := newRecoveryStorage(target, s.Checkpoint, WithQueryRetention(retention))
	s.staged = r
	r.SetLogger(resource.Resource().Logger().With(mlog.String("channel", target.String())))
	r.taskScheduler.staging.Store(true)
	if err := validateRecoveredViewMeta(vchannels, segments, true); err != nil {
		return err
	}
	summary, err := r.newSummaryManager(moduleapi.Runtime{Scheduler: r.taskScheduler, Notifier: r})
	if err != nil {
		return err
	}
	summary.RestoreSnapshot(manifest)
	if err := r.initRecoveryModules(ctx, vchannels, segments, summary); err != nil {
		return err
	}
	batch, release, err := cursor.StageAvailable(s.unconfirmed)
	if err != nil {
		return err
	}
	s.commitReplay = release
	for _, msg := range batch {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if msg.TimeTick() > s.Checkpoint.TimeTick {
			if err := r.observeRecoveryMessage(ctx, msg); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close releases a partially staged writer if seal, authority verification or
// backend open failed. Recover transfers ownership before starting the writer.
func (s *FrozenSnapshot) Close() {
	if s != nil && s.staged != nil {
		s.staged.closeRecoveryResources()
		s.staged = nil
	}
}

func (s *FrozenSnapshot) Recover(ctx context.Context, builder RecoveryStreamBuilder, cp *utility.WALCheckpoint, barrier message.ImmutableMessage, opts ...RecoveryStorageOption) (RecoveryStorage, *RecoverySnapshot, error) {
	if s == nil || s.staged == nil {
		return RecoverRecoveryStorage(ctx, builder, cp, barrier, append(opts, WithFrozenSnapshot(s))...)
	}
	if s.commitReplay != nil {
		s.commitReplay()
	}
	r := s.staged
	r.checkpoint.Term = cp.Term
	for _, opt := range opts {
		opt(r)
	}
	r.taskScheduler.admission = r.persistence
	r.tailController = newRecoveryTailController(r.cfg, r.recoveryTailRateLimiter, r.metrics)
	r.refreshRecoveryTail()
	s.staged = nil
	return r.activate(ctx, builder, barrier)
}

func readRecoveryMeta(ctx context.Context, channel string) (map[string]*streamingpb.VChannelMeta, map[int64]*streamingpb.SegmentAssignmentMeta, error) {
	catalog := resource.Resource().StreamingNodeCatalog()
	var vchannelMetas map[string]*streamingpb.VChannelMeta
	fVChannel := conc.Go(func() (struct{}, error) {
		vchannels, err := catalog.ListVChannel(ctx, channel)
		if err != nil {
			return struct{}{}, merr.Wrap(err, "failed to get vchannel from catalog")
		}
		vchannelMetas, err = vchannelMetaMap(vchannels)
		if err != nil {
			return struct{}{}, err
		}

		return struct{}{}, nil
	})

	var segmentMetas map[int64]*streamingpb.SegmentAssignmentMeta
	fSegment := conc.Go(func() (struct{}, error) {
		segments, err := catalog.ListSegmentAssignment(ctx, channel)
		if err != nil {
			return struct{}{}, merr.Wrap(err, "failed to get segment assignment from catalog")
		}
		segmentMetas, err = segmentAssignmentMetaMap(segments)
		if err != nil {
			return struct{}{}, err
		}

		return struct{}{}, nil
	})

	if err := conc.BlockOnAll(fVChannel, fSegment); err != nil {
		return nil, nil, err
	}
	return vchannelMetas, segmentMetas, nil
}

func vchannelMetaMap(vchannels []*streamingpb.VChannelMeta) (map[string]*streamingpb.VChannelMeta, error) {
	metas := make(map[string]*streamingpb.VChannelMeta, len(vchannels))
	for _, meta := range vchannels {
		if _, ok := metas[meta.GetVchannel()]; ok {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate vchannel owner in recovery meta: %s", meta.GetVchannel())
		}
		metas[meta.GetVchannel()] = meta
	}
	return metas, nil
}

func segmentAssignmentMetaMap(segments []*streamingpb.SegmentAssignmentMeta) (map[int64]*streamingpb.SegmentAssignmentMeta, error) {
	metas := make(map[int64]*streamingpb.SegmentAssignmentMeta, len(segments))
	for _, meta := range segments {
		if _, ok := metas[meta.GetSegmentId()]; ok {
			return nil, merr.WrapErrDataIntegrityMsg("duplicate segment owner in recovery meta: %d", meta.GetSegmentId())
		}
		metas[meta.GetSegmentId()] = meta
	}
	return metas, nil
}

// errLegacyVChannelDropped marks a legacy vchannel whose DataCoord recovery
// info carries the dropped sentinel (empty MsgID with MaxUint64 timestamp):
// the collection was deleted while the legacy catalog never recorded the
// close. Migration swallows the signal at the call site and records the drop
// instead of aborting the whole pchannel recovery. It is caught by errors.Is
// in the same process and never crosses a component boundary.
var errLegacyVChannelDropped = errors.New("legacy vchannel dropped in DataCoord")

func (r *recoveryStorageImpl) migrateLegacyRecoveryInfo(
	ctx context.Context,
	vchannels map[string]*streamingpb.VChannelMeta,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
) (bool, error) {
	if r.checkpoint == nil {
		return false, merr.WrapErrDataIntegrityMsg("missing recovery checkpoint")
	}
	if r.checkpoint.Magic == utility.RecoveryMagicRecoveryStorageV2 {
		return false, nil
	}
	if r.checkpoint.Magic != utility.RecoveryMagicStreamingInitialized {
		return false, merr.WrapErrDataIntegrityMsg(
			"unsupported recovery checkpoint magic %d",
			r.checkpoint.Magic,
		)
	}

	normalizeLegacyRecoveredViewMeta(vchannels, r.checkpoint.TimeTick)
	if err := validateRecoveredViewMeta(vchannels, segments, true); err != nil {
		return false, err
	}

	checkpoint := &utility.WALCheckpoint{
		MessageID: r.checkpoint.MessageID,
		TimeTick:  r.checkpoint.TimeTick,
	}
	// A prior attempt may have removed allocations whose creation must be
	// replayed. Its inclusive seek remains a lower bound across DataCoord reads.
	anchor, err := resource.Resource().StreamingNodeCatalog().GetLegacyReplayAnchor(ctx, r.channel.Name)
	if err != nil {
		return false, err
	}
	if anchor != nil {
		previous := utility.NewWALCheckpointFromProto(anchor)
		if previous.MessageID.WALName() != checkpoint.MessageID.WALName() {
			return false, merr.WrapErrDataIntegrityMsg("legacy migration anchor WAL mismatch for %s", r.channel.Name)
		}
		checkpoint = previous
	}
	unflushed := make(map[int64]string)
	var droppedSegmentIDs []int64
	for vchannelName, vchannel := range vchannels {
		if vchannel.GetState() != streamingpb.VChannelState_VCHANNEL_STATE_NORMAL {
			continue
		}
		vchannelCheckpoint, segmentIDs, err := r.getLegacyVChannelCheckpoint(ctx, vchannelName)
		if errors.Is(err, errLegacyVChannelDropped) {
			// DataCoord dropped the collection but the legacy catalog never
			// recorded the close (a rolling upgrade interrupted the flusher).
			// Align with the designed dropped lifecycle instead of failing the
			// whole pchannel recovery: mark the vchannel DROPPED and release
			// its segment allocations, so replay neither resumes the dropped
			// collection nor stumbles on orphans of a deleted collection.
			vchannel.State = streamingpb.VChannelState_VCHANNEL_STATE_DROPPED
			released := 0
			for id, segment := range segments {
				if segment.GetVchannel() != vchannelName ||
					segment.GetCollectionId() != vchannel.GetCollectionInfo().GetCollectionId() {
					continue
				}
				delete(segments, id)
				droppedSegmentIDs = append(droppedSegmentIDs, id)
				released++
			}
			r.Logger().Info(ctx, "legacy vchannel dropped in DataCoord, marked dropped during recovery migration",
				mlog.String("vchannel", vchannelName),
				mlog.Int64("collectionID", vchannel.GetCollectionInfo().GetCollectionId()),
				mlog.Int("releasedSegmentAllocations", released),
			)
			continue
		}
		if err != nil {
			return false, merr.Wrapf(err, "get legacy checkpoint for vchannel %s", vchannelName)
		}
		if vchannelCheckpoint.MessageID.WALName() != checkpoint.MessageID.WALName() {
			return false, merr.WrapErrDataIntegrityMsg(
				"legacy checkpoint WAL mismatch for vchannel %s: expected %s, got %s",
				vchannelName,
				checkpoint.MessageID.WALName(),
				vchannelCheckpoint.MessageID.WALName(),
			)
		}
		if vchannelCheckpoint.MessageID.LT(checkpoint.MessageID) ||
			vchannelCheckpoint.MessageID.EQ(checkpoint.MessageID) && vchannelCheckpoint.TimeTick < checkpoint.TimeTick {
			checkpoint = vchannelCheckpoint
		}
		for _, id := range segmentIDs {
			unflushed[id] = vchannelName
		}
	}

	normalizedSegments, removedSegmentIDs, err := r.rebuildLegacySegmentSnapshots(ctx, segments, unflushed, checkpoint)
	if err != nil {
		return false, err
	}
	// Released allocations of a vchannel dropped in DataCoord never re-enter
	// the snapshot; drop them from the catalog with the migration commit.
	removedSegmentIDs = append(removedSegmentIDs, droppedSegmentIDs...)
	for id, segment := range normalizedSegments {
		if segment.GetSchemaVersion() != 0 {
			continue
		}
		// DataCoord metadata written by 2.6 has no schema version. Preserve
		// a version already recorded in the allocation before resolving zero.
		if version := segments[id].GetSchemaVersion(); version != 0 {
			segment.SchemaVersion = version
			continue
		}
		timeTick := segment.GetStat().GetCreateSegmentTimeTick()
		schema, usedLatest := legacySegmentSchemaByTime(vchannels[segment.GetVchannel()], timeTick)
		if schema == nil {
			continue
		}
		segment.SchemaVersion = schema.GetSchema().GetVersion()
		if usedLatest {
			r.Logger().Warn(ctx, "legacy segment schema history unavailable, using latest schema",
				mlog.Int64("segmentID", segment.GetSegmentId()),
				mlog.Uint64("createSegmentTimeTick", timeTick),
				mlog.Int64("schemaVersion", int64(segment.GetSchemaVersion())),
			)
		}
	}
	clear(segments)
	maps.Copy(segments, normalizedSegments)

	migratedCheckpoint := checkpoint.Clone()
	// Legacy seek timestamps are inclusive replay positions, not completed
	// prefixes. Keep the safe physical start and let replay establish the V2
	// completed TimeTick, including the message at the legacy boundary.
	migratedCheckpoint.TimeTick = 0
	migratedCheckpoint.Magic = utility.RecoveryMagicRecoveryStorageV2
	migratedCheckpoint.Term = r.channel.Term
	if err := r.persistLegacyRecoveryMigration(ctx, &legacyRecoveryMigration{
		vchannels:         vchannels,
		segments:          normalizedSegments,
		removedSegmentIDs: removedSegmentIDs,
		checkpoint:        migratedCheckpoint,
		replayAnchor:      checkpoint,
	}); err != nil {
		return false, merr.Wrap(err, "persist legacy recovery migration")
	}

	r.installCheckpoint(migratedCheckpoint)
	r.Logger().Info(ctx, "legacy recovery metadata migrated",
		mlog.String("checkpoint", migratedCheckpoint.MessageID.String()),
		mlog.Uint64("checkpointTimeTick", migratedCheckpoint.TimeTick),
		mlog.Uint64("legacySeekTimeTick", checkpoint.TimeTick),
	)
	return true, nil
}

type legacyRecoveryMigration struct {
	vchannels         map[string]*streamingpb.VChannelMeta
	segments          map[int64]*streamingpb.SegmentAssignmentMeta
	removedSegmentIDs []int64
	checkpoint        *utility.WALCheckpoint
	replayAnchor      *utility.WALCheckpoint
}

// Resolve the schema with the same timestamp semantics as the legacy flusher.
// A missing timestamp or unavailable history falls back to the latest schema.
// A dropped entry ends the historical lookup instead of reviving an older one.
func legacySegmentSchemaByTime(vchannel *streamingpb.VChannelMeta, timeTick uint64) (*streamingpb.CollectionSchemaOfVChannel, bool) {
	schemas := vchannel.GetCollectionInfo().GetSchemas()
	if timeTick != 0 {
		for i := len(schemas) - 1; i >= 0; i-- {
			schema := schemas[i]
			if schema.GetCheckpointTimeTick() > timeTick {
				continue
			}
			if schema.GetState() == streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL && schema.GetSchema() != nil {
				return schema, false
			}
			break
		}
	}
	if len(schemas) != 0 {
		schema := schemas[len(schemas)-1]
		if schema.GetState() == streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL && schema.GetSchema() != nil {
			return schema, true
		}
	}
	return nil, true
}

// Reconcile allocation state with the old flusher's durable state. Neither
// catalog alone contains every segment needed to replay the legacy checkpoint.
func (r *recoveryStorageImpl) rebuildLegacySegmentSnapshots(
	ctx context.Context,
	legacy map[int64]*streamingpb.SegmentAssignmentMeta,
	unflushed map[int64]string,
	checkpoint *utility.WALCheckpoint,
) (map[int64]*streamingpb.SegmentAssignmentMeta, []int64, error) {
	ids := make(map[int64]struct{}, len(legacy)+len(unflushed))
	for id := range legacy {
		ids[id] = struct{}{}
	}
	for id := range unflushed {
		ids[id] = struct{}{}
	}
	segmentIDs := make([]int64, 0, len(ids))
	for id := range ids {
		segmentIDs = append(segmentIDs, id)
	}
	sort.Slice(segmentIDs, func(i, j int) bool { return segmentIDs[i] < segmentIDs[j] })
	normalized := make(map[int64]*streamingpb.SegmentAssignmentMeta, len(ids))
	var removed []int64
	for _, id := range segmentIDs {
		// Query independently: an allocation not yet registered in DataCoord
		// must not hide the durable state of every other segment in the batch.
		info, err := r.getLegacySegmentInfo(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		allocation := legacy[id]
		if info == nil {
			// A logical checkpoint uses a LastConfirmedMessageID no later than
			// its timetick. At/before creation it includes the CreateSegment and
			// its entire insert tail, so the normal replay path can register it.
			if allocation == nil || checkpoint.TimeTick > allocation.GetStat().GetCreateSegmentTimeTick() {
				return nil, nil, merr.WrapErrDataIntegrityMsg("legacy segment %d missing from DataCoord beyond its replayable creation", id)
			}
			removed = append(removed, id)
			continue
		}
		if allocation == nil {
			if info.GetInsertChannel() != unflushed[id] {
				return nil, nil, merr.WrapErrDataIntegrityMsg("legacy segment %d channel mismatches recovery info", id)
			}
			allocation, err = legacyAllocationFromDurable(info, checkpoint.TimeTick)
			if err != nil {
				return nil, nil, err
			}
		}
		snapshot, keep, err := rebuildLegacySegmentSnapshot(allocation, info)
		if err != nil {
			return nil, nil, err
		}
		if !keep {
			removed = append(removed, id)
			continue
		}
		if legacy[id] == nil || info.GetState() == commonpb.SegmentState_Sealed || allocation.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED || allocation.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED {
			snapshot.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED
		}
		normalized[id] = snapshot
	}
	return normalized, removed, nil
}

func (r *recoveryStorageImpl) getLegacySegmentInfo(ctx context.Context, id int64) (*datapb.SegmentInfo, error) {
	coord, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	resp, err := coord.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{SegmentIDs: []int64{id}, IncludeUnHealthy: true})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		if errors.Is(err, merr.ErrSegmentNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if len(resp.GetInfos()) != 1 || resp.GetInfos()[0].GetID() != id {
		return nil, merr.WrapErrDataIntegrityMsg("invalid DataCoord recovery response for segment %d", id)
	}
	return resp.GetInfos()[0], nil
}

func legacyAllocationFromDurable(info *datapb.SegmentInfo, replayTimeTick uint64) (*streamingpb.SegmentAssignmentMeta, error) {
	// The original allocation is gone. Its first data position is a valid
	// lifecycle anchor for the remaining tail, but is never used to reopen
	// allocation. SchemaVersion below preserves the actual encoding schema.
	start := info.GetStartPosition().GetTimestamp()
	if start == 0 {
		if info.GetNumOfRows() != 0 || len(info.GetBinlogs()) != 0 || info.GetManifestPath() != "" {
			return nil, merr.WrapErrDataIntegrityMsg("legacy DataCoord-only segment %d has data without a start position", info.GetID())
		}
		// Empty allocations have no first data position. The replay floor is
		// their empty durable baseline; later inserts still have to be replayed.
		start = replayTimeTick
	}
	return &streamingpb.SegmentAssignmentMeta{
		CollectionId: info.GetCollectionID(), PartitionId: info.GetPartitionID(),
		SegmentId: info.GetID(), Vchannel: info.GetInsertChannel(),
		StorageVersion: info.GetStorageVersion(), SchemaVersion: info.GetSchemaVersion(),
		Stat: &streamingpb.SegmentAssignmentStat{
			CreateSegmentTimeTick: start, CreateTimestamp: tsoutil.PhysicalTime(start).Unix(), Level: info.GetLevel(),
		},
	}, nil
}

func rebuildLegacySegmentSnapshot(
	legacy *streamingpb.SegmentAssignmentMeta,
	durable *datapb.SegmentInfo,
) (*streamingpb.SegmentAssignmentMeta, bool, error) {
	if legacy.GetSegmentId() != durable.GetID() ||
		legacy.GetCollectionId() != durable.GetCollectionID() ||
		legacy.GetPartitionId() != durable.GetPartitionID() ||
		legacy.GetVchannel() != durable.GetInsertChannel() {
		return nil, false, merr.WrapErrDataIntegrityMsg(
			"legacy recovery segment %d ownership mismatches DataCoord",
			legacy.GetSegmentId(),
		)
	}
	switch durable.GetState() {
	case commonpb.SegmentState_Flushing, commonpb.SegmentState_Flushed, commonpb.SegmentState_Dropped:
		return nil, false, nil
	case commonpb.SegmentState_Growing, commonpb.SegmentState_Sealed:
	default:
		return nil, false, merr.WrapErrDataIntegrityMsg(
			"legacy recovery segment %d has unsupported DataCoord state %s",
			legacy.GetSegmentId(),
			durable.GetState().String(),
		)
	}
	if durable.GetNumOfRows() < 0 {
		return nil, false, merr.WrapErrDataIntegrityMsg("legacy recovery segment %d has negative row count", legacy.GetSegmentId())
	}

	createTimeTick := legacy.GetStat().GetCreateSegmentTimeTick()
	checkpointTimeTick := createTimeTick
	if dmlTimeTick := durable.GetDmlPosition().GetTimestamp(); dmlTimeTick > checkpointTimeTick {
		checkpointTimeTick = dmlTimeTick
	}
	if checkpointTimeTick == 0 {
		return nil, false, merr.WrapErrDataIntegrityMsg("legacy recovery segment %d has no durable checkpoint", legacy.GetSegmentId())
	}
	if durable.GetNumOfRows() > 0 && durable.GetDmlPosition().GetTimestamp() == 0 {
		return nil, false, merr.WrapErrDataIntegrityMsg("legacy recovery segment %d has rows without a DML position", legacy.GetSegmentId())
	}

	stat := proto.Clone(legacy.GetStat()).(*streamingpb.SegmentAssignmentStat)
	stat.ModifiedRows = uint64(durable.GetNumOfRows())
	stat.ModifiedBinarySize = legacyDurableBinarySize(durable)
	stat.LastModifiedTimestamp = tsoutil.PhysicalTime(checkpointTimeTick).Unix()
	if durable.GetLevel() != datapb.SegmentLevel_Legacy {
		stat.Level = durable.GetLevel()
	}
	storageVersion := durable.GetStorageVersion()
	if storageVersion == 0 {
		storageVersion = legacy.GetStorageVersion()
	}
	if err := storagecommon.ValidateSegmentStorageVersion(legacy.GetSegmentId(), storageVersion); err != nil {
		return nil, false, err
	}
	return &streamingpb.SegmentAssignmentMeta{
		CollectionId:       legacy.GetCollectionId(),
		PartitionId:        legacy.GetPartitionId(),
		SegmentId:          legacy.GetSegmentId(),
		Vchannel:           legacy.GetVchannel(),
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		Stat:               stat,
		StorageVersion:     storageVersion,
		SchemaVersion:      durable.GetSchemaVersion(),
		CheckpointTimeTick: checkpointTimeTick,
		PersistedStorage:   legacyPersistedStorage(durable, createTimeTick, checkpointTimeTick),
	}, true, nil
}

func legacyPersistedStorage(info *datapb.SegmentInfo, fromTimeTick, toTimeTick uint64) *streamingpb.L1SegmentPersistedStorage {
	storage := &streamingpb.L1SegmentPersistedStorage{
		ManifestPath: info.GetManifestPath(),
		Statistics:   cloneStatistics(info.GetStats()),
		DeltaBinlog:  cloneFieldBinlogs(info.GetDeltalogs()),
	}
	if len(info.GetBinlogs()) > 0 || len(info.GetStatslogs()) > 0 || len(info.GetBm25Statslogs()) > 0 {
		storage.Binlogs = []*streamingpb.L1SegmentBinLogs{{
			FieldBinlog:  cloneFieldBinlogs(info.GetBinlogs()),
			StatsBinlog:  cloneFieldBinlogs(info.GetStatslogs()),
			Bm25Binlog:   cloneFieldBinlogs(info.GetBm25Statslogs()),
			FromTimeTick: fromTimeTick,
			ToTimeTick:   toTimeTick,
		}}
	}
	return storage
}

func cloneFieldBinlogs(values []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	if len(values) == 0 {
		return nil
	}
	cloned := make([]*datapb.FieldBinlog, 0, len(values))
	for _, value := range values {
		cloned = append(cloned, proto.Clone(value).(*datapb.FieldBinlog))
	}
	return cloned
}

func cloneStatistics(value *datapb.Statistics) *datapb.Statistics {
	if value == nil {
		return nil
	}
	return proto.Clone(value).(*datapb.Statistics)
}

func legacyDurableBinarySize(info *datapb.SegmentInfo) uint64 {
	if size := info.GetStats().GetInsertBinlogSize(); size > 0 {
		return uint64(size)
	}
	var size uint64
	for _, field := range info.GetBinlogs() {
		for _, binlog := range field.GetBinlogs() {
			if binlog.GetMemorySize() > 0 {
				size += uint64(binlog.GetMemorySize())
			}
		}
	}
	return size
}

func normalizeLegacyRecoveredViewMeta(
	vchannels map[string]*streamingpb.VChannelMeta,
	baselineTimeTick uint64,
) {
	for _, vchannel := range vchannels {
		if vchannel.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_NORMAL &&
			vchannel.GetCheckpointTimeTick() == 0 {
			vchannel.CheckpointTimeTick = baselineTimeTick
		}
		for _, partition := range vchannel.GetCollectionInfo().GetPartitions() {
			if partition.GetState() == streamingpb.PartitionState_PARTITION_STATE_UNKNOWN {
				partition.State = streamingpb.PartitionState_PARTITION_STATE_NORMAL
			}
		}
	}
}

func (r *recoveryStorageImpl) getLegacyVChannelCheckpoint(
	ctx context.Context,
	vchannel string,
) (*utility.WALCheckpoint, []int64, error) {
	coord, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	if err != nil {
		return nil, nil, err
	}
	resp, err := coord.GetChannelRecoveryInfo(ctx, &datapb.GetChannelRecoveryInfoRequest{Vchannel: vchannel})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		return nil, nil, err
	}
	checkpoint, err := legacyCheckpointFromPosition(vchannel, resp.GetInfo().GetSeekPosition(), r.checkpoint.MessageID.WALName())
	return checkpoint, resp.GetInfo().GetUnflushedSegmentIds(), err
}

func legacyCheckpointFromPosition(
	vchannel string,
	position *msgpb.MsgPosition,
	walName message.WALName,
) (*utility.WALCheckpoint, error) {
	if position == nil {
		return nil, merr.WrapErrDataIntegrityMsg("legacy vchannel %s missing seek position", vchannel)
	}
	if len(position.GetMsgID()) == 0 {
		if position.GetTimestamp() == math.MaxUint64 {
			return nil, errors.Wrapf(errLegacyVChannelDropped, "active legacy vchannel %s is dropped in DataCoord", vchannel)
		}
		return nil, merr.WrapErrDataIntegrityMsg("legacy vchannel %s seek position missing message id", vchannel)
	}

	if position.GetWALName() != commonpb.WALName_Unknown && message.WALName(position.GetWALName()) != walName {
		return nil, merr.WrapErrDataIntegrityMsg(
			"legacy vchannel %s seek position WAL mismatch: expected %s, got %s",
			vchannel,
			walName,
			message.WALName(position.GetWALName()),
		)
	}
	mqMessageID, err := messageadaptor.DeserializeToMQWrapperID(position.GetMsgID(), walName.String())
	if err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "decode legacy vchannel %s seek position", vchannel)
	}
	messageID := messageadaptor.MustGetMessageIDFromMQWrapperID(mqMessageID)
	if messageID == nil {
		return nil, merr.WrapErrDataIntegrityMsg("legacy vchannel %s seek position has unsupported message id", vchannel)
	}
	return &utility.WALCheckpoint{
		MessageID: messageID,
		TimeTick:  position.GetTimestamp(),
	}, nil
}

func (r *recoveryStorageImpl) persistLegacyRecoveryMigration(
	ctx context.Context,
	migration *legacyRecoveryMigration,
) error {
	checkpoint := migration.checkpoint
	// The control state advances atomically with the checkpoint: freeze it
	// into the migrated checkpoint so the migration keeps the control effects
	// that were covered by the old checkpoint.
	checkpoint.ApplyControl(r.pchannelControl)
	if err := r.alignCollectionSchema(ctx, migration.vchannels); err != nil {
		return err
	}
	return resource.Resource().StreamingNodeCatalog().SaveRecoverySnapshot(ctx, r.channel.Name, &metastore.WALRecoverySnapshot{
		LegacyReplayAnchor: migration.replayAnchor.IntoProto(),
		VChannels:          migration.vchannels,
		SegmentAssignments: migration.segments,
		RemovedSegmentIDs:  migration.removedSegmentIDs,
		ConsumeCheckpoint:  checkpoint.IntoProto(),
	})
}

func validateRecoveredViewMeta(
	vchannels map[string]*streamingpb.VChannelMeta,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
	allowLegacySchemaBaseline bool,
) error {
	normalizeRecoveredViewMeta(vchannels, segments)
	for vchannelName, vchannel := range vchannels {
		if vchannel.GetVchannel() == "" {
			return merr.WrapErrDataIntegrityMsg("vchannel missing vchannel owner in recovery meta")
		}
		if vchannel.GetCollectionInfo().GetCollectionId() == 0 {
			return merr.WrapErrDataIntegrityMsg("vchannel missing collection owner in recovery meta: %s", vchannelName)
		}
		switch vchannel.GetState() {
		case streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			streamingpb.VChannelState_VCHANNEL_STATE_DROPPED,
			streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED:
		default:
			return merr.WrapErrDataIntegrityMsg("unknown vchannel state in recovery meta: %s", vchannelName)
		}
		for _, partition := range vchannel.GetCollectionInfo().GetPartitions() {
			if partition.GetPartitionId() == 0 {
				return merr.WrapErrDataIntegrityMsg("partition missing partition owner in recovery meta: vchannel %s", vchannelName)
			}
			switch partition.GetState() {
			case streamingpb.PartitionState_PARTITION_STATE_NORMAL:
			case streamingpb.PartitionState_PARTITION_STATE_DROPPED:
				if partition.GetCheckpointTimeTick() == 0 {
					return merr.WrapErrDataIntegrityMsg("dropped partition missing drop timetick in recovery meta: partition %d of vchannel %s", partition.GetPartitionId(), vchannelName)
				}
				if vchannel.GetCheckpointTimeTick() < partition.GetCheckpointTimeTick() {
					return merr.WrapErrDataIntegrityMsg("dropped partition checkpoint before drop timetick in recovery meta: partition %d of vchannel %s", partition.GetPartitionId(), vchannelName)
				}
			case streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED:
				if partition.GetCheckpointTimeTick() == 0 {
					return merr.WrapErrDataIntegrityMsg("tombstoned partition missing tombstone timetick in recovery meta: partition %d of vchannel %s", partition.GetPartitionId(), vchannelName)
				}
				if vchannel.GetCheckpointTimeTick() < partition.GetCheckpointTimeTick() {
					return merr.WrapErrDataIntegrityMsg("tombstoned partition checkpoint before tombstone timetick in recovery meta: partition %d of vchannel %s", partition.GetPartitionId(), vchannelName)
				}
			default:
				return merr.WrapErrDataIntegrityMsg("unknown partition state in recovery meta: partition %d of vchannel %s", partition.GetPartitionId(), vchannelName)
			}
		}
		schemas := vchannel.GetCollectionInfo().GetSchemas()
		if len(schemas) == 0 {
			return merr.WrapErrDataIntegrityMsg("vchannel %s missing schemas in recovery meta", vchannelName)
		}
		if schemas[len(schemas)-1].GetState() != streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL {
			return merr.WrapErrDataIntegrityMsg("vchannel %s latest schema is not normal in recovery meta", vchannelName)
		}
		for schemaIndex, schema := range schemas {
			if schema.GetCheckpointTimeTick() == 0 && (!allowLegacySchemaBaseline || schemaIndex != 0) {
				return merr.WrapErrDataIntegrityMsg("vchannel %s missing schema checkpoint timetick in recovery meta", vchannelName)
			}
			if schema.GetSchema() == nil {
				return merr.WrapErrDataIntegrityMsg("vchannel %s missing schema body in recovery meta", vchannelName)
			}
			if schema.GetState() != streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL &&
				schema.GetState() != streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_DROPPED {
				return merr.WrapErrDataIntegrityMsg("vchannel %s unknown schema state in recovery meta", vchannelName)
			}
		}
		if vchannel.GetCheckpointTimeTick() == 0 {
			return merr.WrapErrDataIntegrityMsg("vchannel missing checkpoint timetick in recovery meta: %s", vchannelName)
		}
		for _, schema := range schemas {
			if schema.GetCheckpointTimeTick() > vchannel.GetCheckpointTimeTick() {
				return merr.WrapErrDataIntegrityMsg("vchannel %s schema checkpoint after vchannel checkpoint in recovery meta", vchannelName)
			}
		}
	}
	for segmentID, segment := range segments {
		if err := storagecommon.ValidateSegmentStorageVersion(segmentID, segment.GetStorageVersion()); err != nil {
			return err
		}
		if segment.GetSegmentId() == 0 {
			return merr.WrapErrDataIntegrityMsg("segment missing segment owner in recovery meta")
		}
		if segment.GetCollectionId() == 0 {
			return merr.WrapErrDataIntegrityMsg("segment missing collection owner in recovery meta: %d", segmentID)
		}
		if segment.GetPartitionId() == 0 {
			return merr.WrapErrDataIntegrityMsg("segment missing partition owner in recovery meta: %d", segmentID)
		}
		if segment.GetVchannel() == "" {
			return merr.WrapErrDataIntegrityMsg("segment missing vchannel owner in recovery meta: %d", segmentID)
		}
		switch segment.GetState() {
		case streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
			streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED,
			streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED:
		default:
			return merr.WrapErrDataIntegrityMsg("unknown segment state in recovery meta: %d", segmentID)
		}
		if segment.GetCheckpointTimeTick() == 0 {
			return merr.WrapErrDataIntegrityMsg("segment missing checkpoint timetick in recovery meta: %d", segmentID)
		}
		createTimeTick := segment.GetStat().GetCreateSegmentTimeTick()
		if createTimeTick == 0 {
			return merr.WrapErrDataIntegrityMsg("segment %d missing create segment timetick in recovery meta", segmentID)
		}
		if segment.GetCheckpointTimeTick() < createTimeTick {
			return merr.WrapErrDataIntegrityMsg("segment checkpoint before create segment timetick in recovery meta: %d", segmentID)
		}
	}
	if err := validateTombstonedOwnerCoveredSegments(vchannels, segments); err != nil {
		return err
	}
	return nil
}

func normalizeRecoveredViewMeta(
	vchannels map[string]*streamingpb.VChannelMeta,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
) {
	for _, segment := range segments {
		if segment.GetPersistedStorage() == nil {
			segment.PersistedStorage = &streamingpb.L1SegmentPersistedStorage{}
		}
	}
}

func validateTombstonedOwnerCoveredSegments(
	vchannels map[string]*streamingpb.VChannelMeta,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
) error {
	for vchannelName, vchannel := range vchannels {
		if closeState, closeTimeTick, ok := closedVChannelState(vchannel); ok {
			for segmentID, segment := range segments {
				if segmentInVChannel(segment, vchannel) && segment.GetStat().GetCreateSegmentTimeTick() >= closeTimeTick {
					return merr.WrapErrDataIntegrityMsg("%s vchannel has future segment in recovery meta: vchannel %s segment %d", closeState, vchannelName, segmentID)
				}
			}
		}
		for _, partition := range vchannel.GetCollectionInfo().GetPartitions() {
			if closeState, closeTimeTick, ok := closedPartitionState(partition); ok {
				for segmentID, segment := range segments {
					if segmentInPartition(segment, vchannel, partition) && segment.GetStat().GetCreateSegmentTimeTick() >= closeTimeTick {
						return merr.WrapErrDataIntegrityMsg("%s partition has future segment in recovery meta: partition %d of vchannel %s segment %d", closeState, partition.GetPartitionId(), vchannelName, segmentID)
					}
				}
			}
		}
	}
	return nil
}

func closedVChannelState(vchannel *streamingpb.VChannelMeta) (string, uint64, bool) {
	switch vchannel.GetState() {
	case streamingpb.VChannelState_VCHANNEL_STATE_DROPPED:
		return "dropped", vchannel.GetCheckpointTimeTick(), true
	case streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED:
		return "tombstoned", vchannel.GetCheckpointTimeTick(), true
	default:
		return "", 0, false
	}
}

func closedPartitionState(partition *streamingpb.PartitionInfoOfVChannel) (string, uint64, bool) {
	switch partition.GetState() {
	case streamingpb.PartitionState_PARTITION_STATE_DROPPED:
		return "dropped", partition.GetCheckpointTimeTick(), true
	case streamingpb.PartitionState_PARTITION_STATE_TOMBSTONED:
		return "tombstoned", partition.GetCheckpointTimeTick(), true
	default:
		return "", 0, false
	}
}

func segmentInVChannel(segment *streamingpb.SegmentAssignmentMeta, vchannel *streamingpb.VChannelMeta) bool {
	return segment.GetVchannel() == vchannel.GetVchannel() &&
		segment.GetCollectionId() == vchannel.GetCollectionInfo().GetCollectionId()
}

func segmentInPartition(
	segment *streamingpb.SegmentAssignmentMeta,
	vchannel *streamingpb.VChannelMeta,
	partition *streamingpb.PartitionInfoOfVChannel,
) bool {
	return segmentInVChannel(segment, vchannel) &&
		segment.GetPartitionId() == partition.GetPartitionId()
}

func (r *recoveryStorageImpl) fenceConsumeCheckpoint(ctx context.Context, term int64) error {
	if r.checkpoint == nil || r.checkpoint.MessageID == nil {
		// Unreachable: the checkpoint is loaded or initialized above.
		return nil
	}
	if r.checkpoint.Term == term {
		// Already claimed by this term: a reopen with no ownership change.
		return nil
	}
	stamped := r.checkpoint.Clone()
	stamped.Term = term
	if err := resource.Resource().StreamingNodeCatalog().SaveRecoverySnapshot(ctx, r.channel.Name, &metastore.WALRecoverySnapshot{
		ConsumeCheckpoint: stamped.IntoProto(),
	}); err != nil {
		return err
	}
	// Every snapshot the background persist builds clones this, so the term
	// rides along with each later advancement.
	r.checkpoint = stamped
	r.Logger().Info(ctx, "consume checkpoint claimed", mlog.Int64("term", term))
	return nil
}
