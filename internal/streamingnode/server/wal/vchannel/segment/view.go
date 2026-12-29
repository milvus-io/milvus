package segment

import (
	"context"
	"slices"
	"sort"
	"sync"

	"go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func newSegmentViewFromMeta(meta *streamingpb.SegmentAssignmentMeta, schema *schemapb.CollectionSchema, configs ...runtimeConfig) *SegmentView {
	return newSegmentView(
		meta,
		meta.GetCheckpointTimeTick(),
		false,
		writeOnlyInsertBuffer{},
		schema,
		firstRuntimeConfig(configs),
	)
}

func NewSegmentViewFromMetaWithConfig(meta *streamingpb.SegmentAssignmentMeta, schema *schemapb.CollectionSchema, config ViewConfig) *SegmentView {
	return newSegmentViewFromMeta(meta, schema, runtimeConfigFromViewConfig(config))
}

func newSegmentView(
	meta *streamingpb.SegmentAssignmentMeta,
	persistedCheckpointTimeTick uint64,
	dirty bool,
	pending writeOnlyInsertBuffer,
	schema *schemapb.CollectionSchema,
	config runtimeConfig,
) *SegmentView {
	flushPolicy := config.flushPolicy
	if flushPolicy == nil {
		flushPolicy = newDefaultWriteOnlyFlushPolicy()
	}
	var closingTimeTick uint64
	if meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED {
		closingTimeTick = meta.GetCheckpointTimeTick()
	}
	durableMeta := proto.CloneOf(meta)
	return &SegmentView{
		closingTimeTick:             closingTimeTick,
		meta:                        cloneSegmentMetaState(durableMeta),
		durableMeta:                 durableMeta,
		persistedCheckpointTimeTick: persistedCheckpointTimeTick,
		dirty:                       dirty,
		lifecycle:                   config.lifecycle,
		packWriter:                  config.packWriter,
		runtime:                     config.runtime,
		pending:                     pending,
		flushPolicy:                 flushPolicy,
		schema:                      schema,
		finalCommitDone:             *atomic.NewBool(finalCommitDoneFromMeta(meta)),
		createSegmentTimeTick:       meta.GetStat().GetCreateSegmentTimeTick(),
		segmentID:                   meta.GetSegmentId(),
		vchannel:                    meta.GetVchannel(),
		owner:                       config.owner,
	}
}

// cloneSegmentMetaState copies mutable state while sharing read-only binlog
// entries and Statistics owned by the SegmentView, as on the flush path.
func cloneSegmentMetaState(meta *streamingpb.SegmentAssignmentMeta) *streamingpb.SegmentAssignmentMeta {
	cloned := &streamingpb.SegmentAssignmentMeta{
		RecoveryVersion:     meta.RecoveryVersion,
		CollectionId:        meta.CollectionId,
		PartitionId:         meta.PartitionId,
		SegmentId:           meta.SegmentId,
		Vchannel:            meta.Vchannel,
		State:               meta.State,
		Stat:                proto.CloneOf(meta.Stat),
		StorageVersion:      meta.StorageVersion,
		CheckpointTimeTick:  meta.CheckpointTimeTick,
		SealedAtDataVersion: proto.CloneOf(meta.SealedAtDataVersion),
		SchemaVersion:       meta.SchemaVersion,
		SplitTargetVchannel: meta.SplitTargetVchannel,
	}
	cloned.ProtoReflect().SetUnknown(slices.Clone(meta.ProtoReflect().GetUnknown()))
	if storage := meta.PersistedStorage; storage != nil {
		cloned.PersistedStorage = &streamingpb.L1SegmentPersistedStorage{
			ManifestPath:      storage.ManifestPath,
			Binlogs:           slices.Clone(storage.Binlogs),
			MergedStatsBinlog: cloneFieldBinlog(storage.MergedStatsBinlog),
			Statistics:        storage.Statistics,
			DeltaBinlog:       cloneFieldBinlogs(storage.DeltaBinlog),
		}
		cloned.PersistedStorage.ProtoReflect().SetUnknown(slices.Clone(storage.ProtoReflect().GetUnknown()))
	}
	return cloned
}

func finalCommitDoneFromMeta(meta *streamingpb.SegmentAssignmentMeta) bool {
	return meta.GetSealedAtDataVersion() != nil ||
		meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
}

func shouldRetryRecoveredFinalCommit(meta *streamingpb.SegmentAssignmentMeta) bool {
	if finalCommitDoneFromMeta(meta) {
		return false
	}
	switch meta.GetState() {
	case streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED:
		return meta.GetCheckpointTimeTick() > 0
	default:
		return false
	}
}

func newSegmentViewFromCreateSegmentMessage(msg message.ImmutableCreateSegmentMessageV2, schema *schemapb.CollectionSchema, configs ...runtimeConfig) *SegmentView {
	meta := NewSegmentAssignmentMetaFromCreateSegmentMessage(msg)
	// Older CreateSegment messages did not carry an encoding version. Preserve
	// the schema selected by the WAL timetick in the first durable snapshot so
	// subsequent native recovery does not reinterpret an absent version as zero.
	if meta.GetSchemaVersion() == 0 && schema != nil {
		meta.SchemaVersion = schema.GetVersion()
	}
	return newSegmentView(
		meta,
		0,
		false,
		writeOnlyInsertBuffer{},
		schema,
		firstRuntimeConfig(configs),
	)
}

func NewSegmentViewFromCreateSegmentMessageWithConfig(msg message.ImmutableCreateSegmentMessageV2, schema *schemapb.CollectionSchema, config ViewConfig) *SegmentView {
	return newSegmentViewFromCreateSegmentMessage(msg, schema, runtimeConfigFromViewConfig(config))
}

func NewSegmentAssignmentMetaFromCreateSegmentMessage(msg message.ImmutableCreateSegmentMessageV2) *streamingpb.SegmentAssignmentMeta {
	header := msg.Header()
	now := tsoutil.PhysicalTime(msg.TimeTick()).Unix()
	return &streamingpb.SegmentAssignmentMeta{
		RecoveryVersion:    streamingpb.RecoveryMagicRecoveryStorageV2,
		CollectionId:       header.CollectionId,
		PartitionId:        header.PartitionId,
		SegmentId:          header.SegmentId,
		Vchannel:           msg.VChannel(),
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		StorageVersion:     header.StorageVersion,
		SchemaVersion:      header.SchemaVersion,
		CheckpointTimeTick: 0,
		PersistedStorage:   &streamingpb.L1SegmentPersistedStorage{},
		Stat: &streamingpb.SegmentAssignmentStat{
			MaxRows:               header.MaxRows,
			MaxBinarySize:         header.MaxSegmentSize,
			ModifiedRows:          0,
			ModifiedBinarySize:    0,
			CreateTimestamp:       now,
			LastModifiedTimestamp: now,
			BinlogCounter:         0,
			CreateSegmentTimeTick: msg.TimeTick(),
			Level:                 header.Level,
		},
	}
}

// SegmentView tracks the metadata and durability state of a growing segment.
type SegmentView struct {
	mu sync.Mutex

	// meta is the in-memory segment recovery state. It is updated synchronously
	// by WAL observe and is used to recover the live write path. Its checkpoint
	// covers observed data, but not an unfinished close. The close boundary
	// enters meta only after final publication; replay reconstructs it otherwise.
	meta *streamingpb.SegmentAssignmentMeta
	// closingTimeTick is runtime-only. Flush/Drop replay reconstructs it until
	// final commit installs a stable tombstone.
	closingTimeTick uint64
	// durableMeta contains only effects whose object/lifecycle work has
	// completed. It is the sole source of catalog snapshots and its checkpoint
	// (the largest timetick whose data is durably flushed) is therefore the
	// recovery anchor: data at or below it is guaranteed to be in object
	// storage, and it never advances past the observation watermark.
	durableMeta *streamingpb.SegmentAssignmentMeta
	// layout is the immutable V3 writer layout at durableMeta's checkpoint.
	// After recovery the first append restores it from the pinned manifest.
	layout []storagecommon.ColumnGroup
	// persistedCheckpointTimeTick is the latest durable snapshot checkpoint
	// already stored in the recovery catalog.
	persistedCheckpointTimeTick uint64
	// dirty means durableMeta contains changes not yet persisted into the catalog.
	dirty bool
	// pendingDirtySnapshot is the stable in-flight catalog view returned by
	// ConsumeDirtyAndGetSnapshot and cleared by MarkSnapshotPersisted.
	pendingDirtySnapshot *streamingpb.SegmentAssignmentMeta
	publicationChanged   chan struct{}

	// lifecycle commits data-side segment state to the coordinator after object
	// storage output is ready.
	lifecycle  Lifecycle
	packWriter PackWriter        // writes pending insert data to object storage.
	runtime    moduleapi.Runtime // schedules segment-owned data tasks.
	// pendingTasks is the segment's task queue. The head is the task currently
	// submitted to the scheduler; later entries wait until the head finishes
	// (see maybeSubmitNextLocked/finishTask), so tasks run strictly one at a
	// time in creation order without predecessor bookkeeping.
	pendingTasks []segmentTask
	// pendingFinalCommit keeps repeated flush messages from enqueueing another
	// final commit while the current one is pending or retrying.
	pendingFinalCommit segmentTask
	// unrecoverableError records the segment's terminal unrecoverable task
	// error. Once set, every later task fails fast with the same error instead
	// of executing (see execute). Stored as a pointer to keep the atomic free
	// of the different-concrete-type panic that atomic.Value would raise on a
	// second Store.
	unrecoverableError atomic.Pointer[error]
	// finalCommitDone is process-local task state. Recovery restores it from the
	// persisted publication version or confirmed terminal lifecycle. Object
	// durability alone does not prove coordinator acceptance. It is published atomically so the
	// vchannel module can scan views without taking the per-view lock on the WAL
	// observation hot path.
	finalCommitDone atomic.Bool
	// createSegmentTimeTick mirrors meta.Stat.CreateSegmentTimeTick and is
	// immutable after construction; the module reads it lock-free when
	// recomputing the L1 materialization bound.
	createSegmentTimeTick uint64
	// segmentID and vchannel mirror meta and are immutable after construction;
	// log paths read them lock-free (meta is otherwise mutated under the lock).
	segmentID int64
	vchannel  string
	pending   writeOnlyInsertBuffer // in-memory insert buffer not yet written as L1.
	// pendingFlushChunks keeps chunks already handed to pending/running flush tasks,
	// ordered by toTimeTick. Chunks stay here until the segment checkpoint
	// advances over them.
	pendingFlushChunks []writeOnlyInsertBuffer
	pendingDataHandles []pendingDataHandle
	flushPolicy        flushPolicy                // decides when pending insert data should be flushed.
	schema             *schemapb.CollectionSchema // schema used to encode pending insert data.
	owner              ViewOwner
}

// Registered reports completion of the initial DataCoord growing registration.
// The serial queue cannot advance its stable checkpoint past CreateSegment
// until AllocSegment succeeds, including when recovering a newer snapshot.
func (s *SegmentView) Registered() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.durableMeta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED ||
		s.durableMeta.GetCheckpointTimeTick() >= s.createSegmentTimeTick
}

func (s *SegmentView) ID() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta.GetSegmentId()
}

func (s *SegmentView) ObserveCreateSegmentMessageV2(
	_ context.Context,
	owned message.RetainedImmutableCreateSegmentMessageV2,
) bool {
	msg := owned.Message()
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unrecoverableErr() != nil {
		// Terminal segment: the create observation can never be persisted. Do
		// not drop it silently — poison it so a consumer can handle it
		// separately — and do not retain it. Return false: no state change.
		owned.IntoPoisoned()
		return false
	}
	timetick := msg.TimeTick()
	if !s.shouldObserveCreateSegmentLocked(timetick) {
		return false
	}
	s.meta.CheckpointTimeTick = timetick
	s.retainDataHandleLocked(timetick, owned.CloneHandle())
	s.newEnsureGrowingSegmentTaskLocked(timetick)
	s.maybeSubmitNextLocked()
	return true
}

// shouldObserveLocked is the durable-checkpoint watermark: it reports whether
// data up to timetick is already persisted to object storage. Unlike the
// observation watermark on meta, it only advances when a flush commit lands,
// so it is the correct test for flush/commit decisions (a flush point usually
// equals the largest observed insert timetick, which the observation watermark
// would misjudge as already handled).
func (s *SegmentView) shouldObserveLocked(timetick uint64) bool {
	return timetick > s.durableMeta.GetCheckpointTimeTick()
}

// shouldObserveCreateSegmentLocked filters a create segment message for an
// already-tracked view: the message must be a new observation (the WAL
// delivers in timetick order, so anything at or below the observation
// watermark is a duplicate delivery) and the allocation must still be
// growing. An inherited sealed segment is already registered in DataCoord. An
// unrecoverable segment does not reject here: the entry points poison the
// incoming message instead (see ObserveCreateSegmentMessageV2), so this
// predicate stays a pure lifecycle/watermark test.
func (s *SegmentView) shouldObserveCreateSegmentLocked(timetick uint64) bool {
	return s.closingTimeTick == 0 && timetick > s.meta.GetCheckpointTimeTick() &&
		s.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
}

// shouldObserveInsertLocked filters an insert batch for the pending buffer:
// the message must be a new observation (the WAL delivers in timetick order, so
// anything at or below the observation watermark is a duplicate delivery) and
// the segment must still be GROWING — a FLUSHED segment's data is already
// covered by its L1 commit and no flush task will ever run for it again, so
// accepting anything would strand it in the buffer forever or release it
// without persisting it. An unrecoverable segment does not reject here: the
// entry points poison the incoming message instead (see ObserveInsert), so
// this predicate stays a pure lifecycle/watermark test.
func (s *SegmentView) shouldObserveInsertLocked(timetick uint64) bool {
	return s.closingTimeTick == 0 && timetick > s.meta.GetCheckpointTimeTick() &&
		(s.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING ||
			s.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED)
}

func (s *SegmentView) ObserveInsert(
	_ context.Context,
	owned message.RetainedImmutableMessage,
	batch InsertBatch,
) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unrecoverableErr() != nil {
		// Terminal segment: its data can never be persisted. Do not drop the
		// message silently — poison it so a consumer can enumerate and handle
		// it separately — and do not buffer it. Return false: no state change,
		// so the caller needs no extra work beyond observing the poison.
		owned.IntoPoisoned()
		return false
	}
	if len(batch.assignments) == 0 || !s.shouldObserveInsertLocked(batch.timeTick) {
		return false
	}
	s.meta.CheckpointTimeTick = batch.timeTick
	for _, assignment := range batch.assignments {
		s.observeInsertMetaLocked(batch.timeTick, assignment)
	}
	s.pending.appendMessage(owned.Clone(), batch.rows, batch.binarySize)
	if s.flushPolicy != nil && s.flushPolicy.ShouldFlush(s.pending, batch.timeTick) {
		s.newFlushL1BufferTaskLocked()
		s.maybeSubmitNextLocked()
	}
	return true
}

func (s *SegmentView) observeInsertMetaLocked(timetick uint64, assignment *messagespb.PartitionSegmentAssignment) {
	s.ensureStat()
	s.meta.Stat.ModifiedBinarySize += assignment.GetBinarySize()
	s.meta.Stat.ModifiedRows += assignment.GetRows()
	s.meta.Stat.LastModifiedTimestamp = tsoutil.PhysicalTime(timetick).Unix()
}

func (s *SegmentView) Flush(
	_ context.Context,
	owned message.RetainedImmutableMessage,
) bool {
	msg := owned.Message()
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.unrecoverableErr() != nil {
		// Terminal segment: nothing can be persisted, so do not observe the
		// flush or retain anything — the commit task it would enqueue fails
		// fast and the retained handle would never be released. Poison the
		// incoming flush message instead of dropping it silently, so a
		// consumer can handle it separately.
		owned.IntoPoisoned()
		return false
	}
	timetick := msg.TimeTick()
	closed, flushTimeTick, metaChanged := s.observeFlushMeta(timetick)
	if !closed {
		return metaChanged
	}
	s.retainDataHandleLocked(flushTimeTick, owned.Clone())
	task := s.newCommitL1SegmentTaskLocked(flushTimeTick)
	if task != nil {
		s.maybeSubmitNextLocked()
	}
	return metaChanged || task != nil
}

func (s *SegmentView) FlushInsertChunk(ctx context.Context, targetTimeTick uint64) error {
	if targetTimeTick == 0 {
		return nil
	}
	s.mu.Lock()
	if err := s.unrecoverableErr(); err != nil {
		// Terminal segment: its data can never be committed to DataCoord, so
		// writing another chunk to object storage would orphan binlogs with no
		// L1 commit to register them, and markCheckpointDurableLocked would
		// release retained handles and let the WAL truncate past data that must
		// stay recoverable. Reject instead (see also Flush and
		// RequestPersistThrough).
		s.mu.Unlock()
		return err
	}
	pack := s.flushPackForTimeTickLocked(targetTimeTick)
	if pack == nil {
		s.mu.Unlock()
		return nil
	}
	result := s.pendingFlushChunkLocked(targetTimeTick).persisted
	s.mu.Unlock()
	if result == nil {
		var err error
		result, err = s.packWriter.FlushInsertBuffer(ctx, pack)
		if err != nil {
			return err
		}
		if result == nil || result.PersistedStorage == nil {
			return retry.Unrecoverable(merr.WrapErrServiceInternalMsg("growing segment pack writer returned empty persisted storage"))
		}
		s.mu.Lock()
		if err := s.unrecoverableErr(); err != nil {
			s.mu.Unlock()
			return err
		}
		s.pendingFlushChunkLocked(targetTimeTick).persisted = result
		s.mu.Unlock()
	}
	// Publish exactly this stable pack before exposing its recovery snapshot
	// or releasing the Insert handles. QueryView's W/A Transform coverage
	// requires the first StartPosition registration in this ordering.
	installPersistedStorage(pack.Meta, result.PersistedStorage, pack.Meta)
	var start *msgpb.MsgPosition
	if pack.Meta.GetStat().GetModifiedRows() == pack.Rows {
		// Only the first data pack publishes StartPosition. Once its recovery
		// snapshot exists, DataCoord already owns the position across restarts.
		start = utility.NewMessagePosition(pack.Inserts[0], pack.VChannel)
	}
	checkpoint := utility.NewMessagePosition(pack.Inserts[len(pack.Inserts)-1], pack.VChannel)
	if err := s.lifecycle.PersistGrowingSegment(ctx, pack.Meta, start, checkpoint); err != nil {
		return err
	}

	s.mu.Lock()
	if err := s.unrecoverableErr(); err != nil {
		s.mu.Unlock()
		return err
	}
	chunk := s.pendingFlushChunkLocked(targetTimeTick)
	installPersistedStorage(pack.Meta, result.PersistedStorage, s.meta, s.durableMeta)
	if pack.Meta.GetStorageVersion() == storage.StorageV3 {
		s.layout = result.layout
	}
	applyInsertStat(s.durableMeta, *chunk)
	handles := s.markPendingDataDurableLocked(targetTimeTick)
	s.mu.Unlock()
	s.NotifyDataUpdated()
	releaseMessages(handles)
	return nil
}

// RequestPersistThrough schedules persistence for buffered inserts whose
// TimeTick is not greater than targetTimeTick. The whole current buffer may be
// persisted, so the scheduled task can cover a later TimeTick as well.
func (s *SegmentView) RequestPersistThrough(targetTimeTick uint64) bool {
	return s.requestPersistThrough(targetTimeTick, false)
}

// RequestPersistThroughUnderPressure promotes persistence needed by the recovery tail.
func (s *SegmentView) RequestPersistThroughUnderPressure(targetTimeTick uint64) bool {
	return s.requestPersistThrough(targetTimeTick, true)
}

func (s *SegmentView) requestPersistThrough(targetTimeTick uint64, underPressure bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unrecoverableErr() != nil {
		return false
	}
	scheduled := len(s.pending.entries) > 0 && s.pending.fromTimeTick <= targetTimeTick
	if scheduled {
		s.newFlushL1BufferTaskLocked()
	}
	hasPendingTarget := (len(s.pendingDataHandles) > 0 && s.pendingDataHandles[0].timetick <= targetTimeTick) ||
		(len(s.pendingFlushChunks) > 0 && s.pendingFlushChunks[0].fromTimeTick <= targetTimeTick)
	promotionTarget := targetTimeTick
	if underPressure && s.pendingFinalCommit != nil && s.createSegmentTimeTick < targetTimeTick {
		// L0 through the target also waits for final publication of earlier L1
		// segments. Its queued commit may have a later flush boundary.
		hasPendingTarget = true
		promotionTarget = max(promotionTarget, s.pendingFinalCommit.timeTick())
	}
	if underPressure && hasPendingTarget {
		// Promote the serial prefix, including already submitted work. A target
		// whose buffer was sealed earlier must not lose its pressure signal.
		for _, task := range s.pendingTasks {
			task.taskPriority().Promote()
			if task.timeTick() >= promotionTarget {
				break
			}
		}
	}
	s.maybeSubmitNextLocked()
	return scheduled
}

func (info *SegmentView) AssignmentMeta() *streamingpb.SegmentAssignmentMeta {
	info.mu.Lock()
	defer info.mu.Unlock()
	return proto.Clone(info.meta).(*streamingpb.SegmentAssignmentMeta)
}

// SchemaReference is what keeps a retained segment's schema versions alive.
// Schema GC reads it on every cleanup pass, so it avoids cloning the assignment.
type SchemaReference struct {
	CreateTimeTick uint64
	SchemaVersion  int32
}

func (info *SegmentView) SchemaReference() SchemaReference {
	info.mu.Lock()
	defer info.mu.Unlock()
	return SchemaReference{
		CreateTimeTick: info.createSegmentTimeTick,
		SchemaVersion:  info.meta.GetSchemaVersion(),
	}
}

func (info *SegmentView) WritePathRecoveryState() (moduleapi.SegmentWritePathRecoveryState, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	// Pure lifecycle-state predicate: only the segment assignment state machine
	// decides whether this segment is a growing target. The unrecoverable
	// health marker never touches the state machine — it only fast-fails the
	// persistence tasks (see task execution and the observation gates).
	if info.closingTimeTick != 0 || info.meta.GetState() != streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING {
		return moduleapi.SegmentWritePathRecoveryState{}, false
	}
	state := moduleapi.SegmentWritePathRecoveryState{
		VChannel:     info.meta.GetVchannel(),
		CollectionID: info.meta.GetCollectionId(),
		PartitionID:  info.meta.GetPartitionId(),
		SegmentID:    info.meta.GetSegmentId(),
	}
	if info.meta.GetStat() != nil {
		state.Stat = proto.Clone(info.meta.GetStat()).(*streamingpb.SegmentAssignmentStat)
	}
	return state, true
}

func (info *SegmentView) IDAndVChannel() (int64, string) {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.meta.GetSegmentId(), info.meta.GetVchannel()
}

func (info *SegmentView) CollectionID() int64 {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.meta.GetCollectionId()
}

func (info *SegmentView) VChannel() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.meta.GetVchannel()
}

func (info *SegmentView) PartitionID() int64 {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.meta.GetPartitionId()
}

func (info *SegmentView) CreateTimeTick() uint64 {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.meta.GetStat().GetCreateSegmentTimeTick()
}

// L1MaterializationBlockerTimeTick reports the inclusive L0 materialization
// materialization frontier imposed by an L1 segment whose final commit has not
// completed yet. Lock-free by design: finalCommitDone is published atomically
// and createSegmentTimeTick is immutable, so the vchannel module may scan every
// view on the WAL observation hot path without acquiring the per-view lock.
// The level is not re-checked here because the vchannel recovery module only
// tracks L1 segments.
func (info *SegmentView) L1MaterializationBlockerTimeTick() (uint64, bool) {
	if info.finalCommitDone.Load() {
		return 0, false
	}
	return info.createSegmentTimeTick, true
}

func (info *SegmentView) markCheckpointPersistedLocked(timetick uint64) {
	if timetick > info.persistedCheckpointTimeTick {
		info.persistedCheckpointTimeTick = timetick
	}
}

func (info *SegmentView) MarkSnapshotPersisted(snapshot *streamingpb.SegmentAssignmentMeta) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.markCheckpointPersistedLocked(snapshot.GetCheckpointTimeTick())
	if info.pendingDirtySnapshot != nil && proto.Equal(info.pendingDirtySnapshot, snapshot) {
		info.pendingDirtySnapshot = nil
	}
	info.dirty = !proto.Equal(info.durableMeta, snapshot)
	if info.publicationChanged != nil && finalCommitDoneFromMeta(snapshot) {
		close(info.publicationChanged)
		info.publicationChanged = nil
	}
}

// PublicationWait captures a final commit already in flight for this View.
// A later Flush cannot have published into an already allocated DataView.
func (s *SegmentView) PublicationWait(required int64) (<-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if (s.closingTimeTick == 0 && !s.finalCommitDone.Load()) || s.meta.GetSealedAtDataVersion().GetStreamingVersion() > required {
		return nil, nil
	}
	if s.finalCommitDone.Load() && !s.dirty && s.pendingDirtySnapshot == nil {
		return nil, nil
	}
	if !s.finalCommitDone.Load() {
		if err := s.unrecoverableErr(); err != nil {
			return nil, err
		}
	}
	if s.publicationChanged == nil {
		s.publicationChanged = make(chan struct{})
	}
	return s.publicationChanged, nil
}

// NotifyDataUpdated reports data changes to the owning module. Must not be
// called with the view's lock held: the module takes its own lock and may
// re-enter the view.
func (info *SegmentView) NotifyDataUpdated() {
	info.owner.SegmentDataUpdated(info.ID(), info)
}

func (info *SegmentView) markCheckpointDurableLocked(timetick uint64) {
	if !info.shouldObserveLocked(timetick) {
		return
	}
	// Only the durable checkpoint advances here. The observation watermark on
	// meta already covers timetick (the flushed data was observed first), so
	// it needs no write.
	info.durableMeta.CheckpointTimeTick = timetick
	info.dirty = true
	info.prunePendingFlushChunksLocked()
}

func (info *SegmentView) TryFinalizeTombstone() bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.maybeMarkTombstonedLocked()
}

// EnsureFinalCommit reports whether a flushed segment has completed its durable
// DataCoord commit. Otherwise it schedules or reuses the segment final task.
//
// finalCommitDone is the authoritative commit fact and is checked first: a
// segment whose L1 commit has landed is durably committed regardless of any
// later task failure, so a terminal error must not invert the answer for an
// already-committed segment. A terminal segment that has not committed can
// never complete its commit, so it returns false — the same value as "not
// committed yet" — rather than true ("durably committed, safe to forget").
// Returning true for a segment that never committed would tell the caller it
// may drop the segment, abandoning uncommitted data that exists only in the
// WAL (its in-memory handles were already poisoned and released by
// markUnrecoverable). No task is scheduled for a terminal segment because
// canScheduleFinalCommitLocked is permanently false once unrecoverable, so
// returning false does not spin anything.
func (info *SegmentView) EnsureFinalCommit() bool {
	info.mu.Lock()
	if info.finalCommitDone.Load() {
		info.mu.Unlock()
		return true
	}
	if info.unrecoverableErr() != nil {
		info.mu.Unlock()
		return false
	}
	if info.closingTimeTick == 0 {
		info.mu.Unlock()
		return true
	}
	task := info.newCommitL1SegmentTaskLocked(info.closingTimeTick)
	if task != nil {
		info.maybeSubmitNextLocked()
	}
	info.mu.Unlock()
	return false
}

// ResumePendingRecovery retries legacy recovered final-commit work that was
// durable before restart but had not reached the coordinator.
func (info *SegmentView) ResumePendingRecovery() {
	info.mu.Lock()
	if info.unrecoverableErr() != nil {
		// Terminal segment: its commit can never reach the coordinator, so
		// there is nothing to resume — an enqueued recovered commit task would
		// only fail fast (see FlushInsertChunk for the same gate).
		info.mu.Unlock()
		return
	}
	// Legacy allocation metadata can retire before the flusher finishes. Keep
	// the recovered view sealed while replay fills its missing tail; only the
	// recovery barrier may submit the final commit without another WAL Flush.
	if info.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED &&
		info.closingTimeTick == 0 && info.meta.GetCheckpointTimeTick() != 0 {
		info.closingTimeTick = info.meta.GetCheckpointTimeTick()
		if info.newCommitL1SegmentTaskLocked(info.closingTimeTick) != nil {
			info.maybeSubmitNextLocked()
		}
	}
	if shouldRetryRecoveredFinalCommit(info.meta) {
		if task := info.newRecoveredCommitL1SegmentTaskLocked(info.meta.GetCheckpointTimeTick()); task != nil {
			info.maybeSubmitNextLocked()
		}
	}
	info.mu.Unlock()
}

func (info *SegmentView) IsGrowing() bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	// A runtime close stops allocation before it becomes a durable tombstone.
	return info.closingTimeTick == 0 && info.meta.State == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING
}

// PersistedCheckpointTimeTick returns the checkpoint already stored in the
// recovery catalog (the largest timetick whose insert data was durably
// flushed and whose segment meta was persisted). It is the conservative bound
// a crash-recovery would observe; vchannel-level flush checkpoints reported
// to DataCoord must not advance past it.
func (info *SegmentView) PersistedCheckpointTimeTick() uint64 {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.persistedCheckpointTimeTick
}

func (info *SegmentView) TombstonePersisted() bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	checkpointTimeTick := info.meta.GetCheckpointTimeTick()
	return info.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED &&
		checkpointTimeTick > 0 &&
		!info.dirty &&
		info.persistedCheckpointTimeTick >= checkpointTimeTick
}

func (info *SegmentView) TombstonedCleanupReady(physicalTimeTick uint64) bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.tombstonedCleanupReadyLocked(physicalTimeTick)
}

func (info *SegmentView) tombstonedCleanupReadyLocked(physicalTimeTick uint64) bool {
	checkpointTimeTick := info.meta.GetCheckpointTimeTick()
	return info.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED &&
		checkpointTimeTick > 0 &&
		!info.dirty &&
		info.persistedCheckpointTimeTick >= checkpointTimeTick &&
		physicalTimeTick > checkpointTimeTick
}

func (info *SegmentView) observeFlushMeta(timetick uint64) (bool, uint64, bool) {
	if info.finalCommitDone.Load() {
		return false, info.durableMeta.GetCheckpointTimeTick(), false
	}
	if info.closingTimeTick != 0 {
		return true, info.closingTimeTick, false
	}
	if timetick <= info.durableMeta.GetCheckpointTimeTick() {
		return false, info.durableMeta.GetCheckpointTimeTick(), false
	}
	info.closingTimeTick = timetick
	return true, timetick, true
}

func (s *SegmentView) markPendingDataDurableLocked(timetick uint64) []message.RetainedImmutableMessage {
	if timetick <= s.durableMeta.GetCheckpointTimeTick() {
		return nil
	}
	completed := s.takeDataHandlesThroughLocked(timetick)
	for _, chunk := range s.pendingFlushChunks {
		if chunk.toTimeTick > timetick {
			break
		}
		completed = append(completed, chunk.retainedHandles()...)
	}
	s.markCheckpointDurableLocked(timetick)
	return completed
}

func (s *SegmentView) retainDataHandleLocked(
	timetick uint64,
	retained message.RetainedImmutableMessage,
) {
	s.pendingDataHandles = append(s.pendingDataHandles, pendingDataHandle{
		timetick: timetick,
		message:  retained,
	})
}

func (s *SegmentView) takeDataHandlesThroughLocked(timetick uint64) []message.RetainedImmutableMessage {
	completed := make([]message.RetainedImmutableMessage, 0)
	pending := s.pendingDataHandles[:0]
	for _, item := range s.pendingDataHandles {
		if item.timetick <= timetick {
			completed = append(completed, item.message)
			continue
		}
		pending = append(pending, item)
	}
	clear(s.pendingDataHandles[len(pending):])
	s.pendingDataHandles = pending
	return completed
}

// releaseMessages releases retained messages once their data has been flushed
// and marked durable. Releasing is a memory-reclaim signal — it does NOT by
// itself drive WAL truncation. WAL truncation is synchronized with dirty
// persistence: the segment's dirty snapshot (containing the released data's
// binlog paths) is persisted to the recovery catalog first, advancing
// persistedCheckpointTimeTick, and only then does truncation advance. Because
// markCheckpointDurableLocked (which sets dirty=true) always precedes
// releaseMessages, the released data is already in durableMeta and cannot be
// truncated away before it reaches the catalog. The terminal path does not use
// this helper: markUnrecoverable poisons every retained message instead (see
// collectAllPendingLocked), since a terminal segment's data was never durable.
func releaseMessages(messages []message.RetainedImmutableMessage) {
	for _, msg := range messages {
		msg.Release()
	}
}

// collectAllPendingLocked collects every retained handle in the three pending
// structures and clears them. It is the terminal sweep of markUnrecoverable:
// a segment that can never persist again poisons every message it was holding,
// so a consumer can enumerate and handle them separately, rather than dropping
// them (which would make the failure invisible). The handles are returned
// rather than released inline because releasing must happen outside the lock:
// PoisonedRelease() runs the message finalizer (a flush-completed
// memory-reclaim signal in the real scanner wiring, which must not execute
// under s.mu). Must be called with s.mu held.
func (s *SegmentView) collectAllPendingLocked() []message.RetainedImmutableMessage {
	var handles []message.RetainedImmutableMessage
	handles = append(handles, s.pending.entries...)
	for _, item := range s.pendingDataHandles {
		handles = append(handles, item.message)
	}
	for _, chunk := range s.pendingFlushChunks {
		handles = append(handles, chunk.entries...)
	}
	// Clear the structures so the handles are released and no dangling
	// reference remains; a terminal segment accepts no new data and runs no
	// tasks, so nothing reads them afterwards.
	s.pending.reset()
	s.pendingDataHandles = nil
	s.pendingFlushChunks = nil
	return handles
}

type pendingDataHandle struct {
	timetick uint64
	message  message.RetainedImmutableMessage
}

func (s *SegmentView) maybeMarkTombstonedLocked() bool {
	if !s.tombstoneFinalizeReadyLocked() {
		return false
	}
	s.meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
	s.durableMeta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
	s.dirty = true
	return true
}

func (s *SegmentView) tombstoneFinalizeReadyLocked() bool {
	return s.meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED &&
		s.meta.GetCheckpointTimeTick() > 0 &&
		s.finalCommitDone.Load() &&
		s.durableMeta.GetCheckpointTimeTick() >= s.meta.GetCheckpointTimeTick()
}

func (s *SegmentView) enqueuePendingFlushChunkLocked() uint64 {
	chunk := s.pending.takeAll()
	if len(chunk.entries) == 0 {
		return 0
	}
	s.pendingFlushChunks = append(s.pendingFlushChunks, chunk)
	return chunk.toTimeTick
}

func (s *SegmentView) flushPackForTimeTickLocked(timetick uint64) *flushPack {
	index := s.pendingFlushChunkIndexLocked(timetick)
	if index < 0 {
		return nil
	}
	chunk := &s.pendingFlushChunks[index]
	pack := chunk.flushPack(s.durableMeta, s.schema)
	pack.layout = s.layout
	applyInsertStat(pack.Meta, *chunk)
	pack.Meta.CheckpointTimeTick = chunk.toTimeTick
	return pack
}

func (s *SegmentView) pendingFlushChunkLocked(timetick uint64) *writeOnlyInsertBuffer {
	index := s.pendingFlushChunkIndexLocked(timetick)
	if index < 0 {
		return nil
	}
	return &s.pendingFlushChunks[index]
}

func (s *SegmentView) pendingFlushChunkIndexLocked(timetick uint64) int {
	index := firstPendingFlushChunkAtOrAfter(s.pendingFlushChunks, timetick)
	if index == len(s.pendingFlushChunks) || s.pendingFlushChunks[index].toTimeTick != timetick {
		return -1
	}
	return index
}

func applyInsertStat(meta *streamingpb.SegmentAssignmentMeta, chunk writeOnlyInsertBuffer) {
	if len(chunk.entries) == 0 {
		return
	}
	if meta.Stat == nil {
		meta.Stat = &streamingpb.SegmentAssignmentStat{}
	}
	meta.Stat.ModifiedRows += chunk.rows
	meta.Stat.ModifiedBinarySize += chunk.binarySize
	meta.Stat.LastModifiedTimestamp = tsoutil.PhysicalTime(chunk.toTimeTick).Unix()
}

func (s *SegmentView) prunePendingFlushChunksLocked() {
	checkpoint := s.durableMeta.GetCheckpointTimeTick()
	firstRemaining := firstPendingFlushChunkAfter(s.pendingFlushChunks, checkpoint)
	if firstRemaining == 0 {
		return
	}
	remaining := copy(s.pendingFlushChunks, s.pendingFlushChunks[firstRemaining:])
	clear(s.pendingFlushChunks[remaining:cap(s.pendingFlushChunks)])
	s.pendingFlushChunks = s.pendingFlushChunks[:remaining]
}

func firstPendingFlushChunkAtOrAfter(chunks []writeOnlyInsertBuffer, timetick uint64) int {
	return sort.Search(len(chunks), func(index int) bool {
		return chunks[index].toTimeTick >= timetick
	})
}

func firstPendingFlushChunkAfter(chunks []writeOnlyInsertBuffer, timetick uint64) int {
	return sort.Search(len(chunks), func(index int) bool {
		return chunks[index].toTimeTick > timetick
	})
}

// manifestCheckpoint keeps just the original column layout and one cumulative
// row count for older StreamingNodes. On rollback they append new batches and
// prefer the sum of nonempty batch counts over Stat.ModifiedRows. An empty
// prefix would make them load only the tail's row count from a full manifest.
// The descriptor carries no paths or file IDs and is never published as a file.
func manifestCheckpoint(frontier *streamingpb.SegmentAssignmentMeta, storage *streamingpb.L1SegmentPersistedStorage) *streamingpb.L1SegmentBinLogs {
	hasDeltas := len(frontier.GetPersistedStorage().GetDeltaBinlog()) > 0 || len(storage.GetDeltaBinlog()) > 0
	if !syncmgr.CanPublishManifestOnly(frontier.GetStorageVersion(), frontier.GetStat().GetLevel(), storage.GetManifestPath(), storage.GetStatistics(), hasDeltas) ||
		len(storage.GetBinlogs()) != 1 || len(storage.GetBinlogs()[0].GetFieldBinlog()) == 0 {
		return nil
	}
	batch := storage.GetBinlogs()[0]
	prefix := &streamingpb.L1SegmentBinLogs{
		FieldBinlog:  make([]*datapb.FieldBinlog, 0, len(batch.GetFieldBinlog())),
		FromTimeTick: storage.GetStatistics().GetTimestampFrom(),
		ToTimeTick:   batch.GetToTimeTick(),
	}
	for _, group := range batch.GetFieldBinlog() {
		if len(group.GetChildFields()) == 0 {
			return nil
		}
		prefix.FieldBinlog = append(prefix.FieldBinlog, &datapb.FieldBinlog{
			FieldID: group.GetFieldID(), ChildFields: slices.Clone(group.GetChildFields()), Format: group.GetFormat(),
		})
	}
	// persistedRowCount takes the largest group count in each batch.
	prefix.FieldBinlog[0].Binlogs = []*datapb.Binlog{{EntriesNum: int64(frontier.GetStat().GetModifiedRows())}}
	return prefix
}

// installPersistedStorage gives each target an independent storage container
// and list. Only cloned, immutable entries are shared. Use the pack's frontier
// for both targets because live metadata may already include pending inserts.
func installPersistedStorage(frontier *streamingpb.SegmentAssignmentMeta, storage *streamingpb.L1SegmentPersistedStorage, metas ...*streamingpb.SegmentAssignmentMeta) {
	prefix := manifestCheckpoint(frontier, storage)
	var binlogs []*streamingpb.L1SegmentBinLogs
	if prefix == nil {
		binlogs = cloneL1SegmentBinLogs(storage.GetBinlogs())
	}
	statistics := proto.CloneOf(storage.GetStatistics())
	for _, meta := range metas {
		if meta.PersistedStorage == nil {
			meta.PersistedStorage = &streamingpb.L1SegmentPersistedStorage{}
		}
		target := meta.PersistedStorage
		if storage.GetManifestPath() != "" {
			target.ManifestPath = storage.GetManifestPath()
		}
		if statistics != nil {
			target.Statistics = statistics
		}
		if prefix != nil {
			target.Binlogs = []*streamingpb.L1SegmentBinLogs{prefix}
			target.MergedStatsBinlog = nil
			target.DeltaBinlog = nil
			continue
		}
		target.Binlogs = append(target.Binlogs, binlogs...)
		if storage.GetMergedStatsBinlog() != nil {
			target.MergedStatsBinlog = cloneFieldBinlog(storage.GetMergedStatsBinlog())
		}
		target.DeltaBinlog = append(target.DeltaBinlog, cloneFieldBinlogs(storage.GetDeltaBinlog())...)
	}
}

func cloneFieldBinlogs(values []*datapb.FieldBinlog) []*datapb.FieldBinlog {
	if len(values) == 0 {
		return nil
	}
	cloned := make([]*datapb.FieldBinlog, 0, len(values))
	for _, value := range values {
		cloned = append(cloned, cloneFieldBinlog(value))
	}
	return cloned
}

func (info *SegmentView) ensureStat() {
	if info.meta.Stat == nil {
		info.meta.Stat = &streamingpb.SegmentAssignmentStat{}
	}
}

func (info *SegmentView) ConsumeDirtyAndGetSnapshot() *streamingpb.SegmentAssignmentMeta {
	info.mu.Lock()
	defer info.mu.Unlock()
	if info.pendingDirtySnapshot != nil {
		return proto.Clone(info.pendingDirtySnapshot).(*streamingpb.SegmentAssignmentMeta)
	}
	if !info.dirty {
		return nil
	}
	info.pendingDirtySnapshot = proto.Clone(info.durableMeta).(*streamingpb.SegmentAssignmentMeta)
	return proto.Clone(info.pendingDirtySnapshot).(*streamingpb.SegmentAssignmentMeta)
}
