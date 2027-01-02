package vchannel

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ModuleConfig contains the initial state and dependencies for one vchannel
// recovery module.
type ModuleConfig struct {
	createdAt                  uint64 // live CreateCollection or RestoreSnapshot before VChannelMeta exists
	QueryRetention             QueryRetention
	QueryScheduler             nodescheduler.Scheduler
	QueryStatsChunkManager     storage.ChunkManager
	QueryRuntimeModuleBuilders []queryresource.QueryRuntimeModuleBuilder
	QueryViewLoadInfoProvider  queryresource.LoadInfoProvider
	QueryDispatcher            *queryresource.Dispatcher
	TransformLogStream         wal.TransformLogStream
	SummaryManager             *walsummary.Manager

	PChannel string
	VChannel string

	VChannelMeta *streamingpb.VChannelMeta
	Segments     map[int64]*streamingpb.SegmentAssignmentMeta

	Runtime            moduleapi.Runtime
	Logger             *mlog.Logger
	SegmentLifecycle   segment.Lifecycle
	SegmentPackWriter  segment.PackWriter
	L0Materializer     l0materializer.Materializer
	L0Policy           func() l0materializer.Policy
	L0MaterializeRows  uint64
	L0MaterializeBytes uint64
	OnCleanup          func(*VChannelRecoveryModule)
	OnL0Materialized   func(uint64)
	OnFatal            func(error)
}

// VChannelRecoveryModule owns all recovery_storage state for one vchannel.
type VChannelRecoveryModule struct {
	queryResources          *queryresource.Manager
	queryTransformLogStream wal.TransformLogStream
	querySealed             map[int64]bool
	queryRetention          QueryRetention
	queryObservedTimeTick   uint64
	queryBarrierTimeTick    uint64
	summaryManager          *walsummary.Manager

	// mu serializes WAL observation with snapshot state transitions. In
	// particular, segments may grow when CreateSegment is observed while the
	// recovery background task is collecting dirty snapshots.
	//
	// Lock order is m.mu -> SegmentView.mu. Never take a SegmentView lock
	// (directly or via a Locked helper) while holding another module's mu, and
	// never call SegmentView.NotifyDataUpdated with a view lock held (it
	// re-enters the module).
	mu       sync.Mutex
	pchannel string
	vchannel string

	runtime moduleapi.Runtime
	logger  *mlog.Logger

	vchannelView                   *VChannelView
	segments                       map[int64]*segment.SegmentView
	confirmedQueryStreamingVersion int64 // catalog-confirmed prefix for this writer lifetime
	dirtyMu                        sync.Mutex
	dirtySegments                  map[int64]*segment.SegmentView
	cleanupSegments                map[int64]*segment.SegmentView

	l0Materializer      *l0materializer.L0Materializer
	l0UpperBoundSeq     uint64
	pendingDrops        []message.RetainedImmutableMessage
	pendingMetaPersists []pendingMetaPersist

	segmentLifecycle  segment.Lifecycle
	segmentPackWriter segment.PackWriter

	removed          bool
	onCleanup        func(*VChannelRecoveryModule)
	onL0Materialized func(uint64)
}

// pendingMetaPersist holds a RetainedImmutableMessage until VChannelView
// persists a snapshot whose version is at least targetVersion.
type pendingMetaPersist struct {
	targetVersion uint64
	handle        message.RetainedImmutableMessage
}

// NewModule creates a single-vchannel recovery module.
func NewModule(config ModuleConfig) (*VChannelRecoveryModule, error) {
	return newModule(config, false)
}

func newModuleFromOwnedRecoveryState(config ModuleConfig) (*VChannelRecoveryModule, error) {
	return newModule(config, true)
}

func newModule(config ModuleConfig, adoptVChannelMeta bool) (*VChannelRecoveryModule, error) {
	if config.PChannel == "" {
		return nil, merr.WrapErrServiceInternalMsg("vchannel recovery module pchannel is empty")
	}
	if config.VChannel == "" {
		return nil, merr.WrapErrServiceInternalMsg("vchannel recovery module vchannel is empty")
	}
	if config.QueryScheduler == nil {
		config.QueryScheduler = config.Runtime.Scheduler
	}
	module := &VChannelRecoveryModule{
		pchannel:       config.PChannel,
		queryRetention: config.QueryRetention,
		summaryManager: config.SummaryManager,

		vchannel:          config.VChannel,
		runtime:           config.Runtime,
		logger:            config.Logger,
		segments:          make(map[int64]*segment.SegmentView),
		segmentLifecycle:  config.SegmentLifecycle,
		segmentPackWriter: config.SegmentPackWriter,
		onCleanup:         config.OnCleanup,
		onL0Materialized:  config.OnL0Materialized,
	}
	if config.QueryRetention == nil {
		module.queryResources = queryresource.NewManager(queryresource.Config{
			ChunkManager:     config.QueryStatsChunkManager,
			Builders:         config.QueryRuntimeModuleBuilders,
			Scheduler:        config.QueryScheduler,
			Dispatcher:       config.QueryDispatcher,
			LoadInfoProvider: config.QueryViewLoadInfoProvider,
		})
		module.queryTransformLogStream = config.TransformLogStream
		module.querySealed = make(map[int64]bool)
	}
	if config.VChannelMeta != nil {
		if adoptVChannelMeta {
			module.vchannelView = newVChannelViewFromOwnedMeta(config.VChannelMeta)
		} else {
			module.vchannelView = NewVChannelViewFromMeta(config.VChannelMeta)
		}
	}
	for id, meta := range config.Segments {
		if meta.GetVchannel() != config.VChannel {
			continue
		}
		var schema *schemapb.CollectionSchema
		if module.vchannelView != nil {
			if meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED {
				// A DataCoord-only legacy segment has no allocation timestamp.
				// Resolve its stored encoding version, not the schema at first data.
				for _, version := range config.VChannelMeta.GetCollectionInfo().GetSchemas() {
					if version.GetState() == streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL &&
						version.GetSchema().GetVersion() == meta.GetSchemaVersion() {
						schema = version.GetSchema()
					}
				}
				if schema == nil {
					return nil, merr.WrapErrDataIntegrityMsg("missing schema version %d for sealed segment %d", meta.GetSchemaVersion(), id)
				}
			} else if meta.GetState() == streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING {
				// Migration may recover the encoding version even when the schema
				// at the original allocation timetick is no longer retained.
				schema = module.vchannelView.restoreSegmentSchema(meta.GetPartitionId(), meta.GetStat().GetCreateSegmentTimeTick(), meta.GetSchemaVersion())
			} else {
				schema = module.vchannelView.CreateSegmentSchema(meta.GetPartitionId(), meta.GetStat().GetCreateSegmentTimeTick())
			}
		}
		view := segment.NewSegmentViewFromMetaWithConfig(meta, schema, module.segmentViewConfig())
		module.segments[id] = view
		if view.TombstonePersisted() {
			if module.cleanupSegments == nil {
				module.cleanupSegments = make(map[int64]*segment.SegmentView)
			}
			module.cleanupSegments[id] = view
		}
	}
	var reader walsummary.TransformReader
	initialM := max(config.createdAt, config.VChannelMeta.GetTransformMaterializedTimeTick(), config.VChannelMeta.GetCreateCollectionTimeTick())
	if config.SummaryManager != nil {
		reader = config.SummaryManager
		initialM = max(initialM, config.SummaryManager.InitialCoverageFloor())
	}
	module.l0Materializer = l0materializer.New(l0materializer.Config{
		SchemaAt: func(tt uint64) *schemapb.CollectionSchema {
			module.mu.Lock()
			view := module.vchannelView
			module.mu.Unlock()
			if view == nil {
				return nil
			}
			_, schema := view.GetSchema(tt)
			return schema
		},
		Reader:               reader,
		VChannel:             config.VChannel,
		MaterializedTimeTick: initialM,
		Policy:               config.L0Policy,
		MaterializeMaxRows:   config.L0MaterializeRows,
		MaterializeMaxBytes:  config.L0MaterializeBytes,
		Materializer:         config.L0Materializer,
		Runtime:              config.Runtime,
		OnMaterialized:       module.markL0Materialized,
		OnFatal:              config.OnFatal,
	})
	module.l0Materializer.SyncMaterializeUpperBound(module.nextL0UpperBoundLocked())
	module.initializeDataViewRetentionLocked()
	return module, nil
}

func (m *VChannelRecoveryModule) segmentViewConfig() segment.ViewConfig {
	return segment.ViewConfig{
		Runtime:    m.runtime,
		Lifecycle:  m.segmentLifecycle,
		PackWriter: m.segmentPackWriter,
		Owner:      m,
	}
}

// ObserveMessage returns false only when the module was concurrently removed;
// the manager can then retry a CreateCollection against a fresh module.
func (m *VChannelRecoveryModule) ObserveMessage(
	ctx context.Context,
	retained message.RetainedImmutableMessage,
) (bool, error) {
	if m == nil {
		return true, nil
	}
	msg := retained.Message()
	if !m.shouldObserve(msg) {
		return true, nil
	}
	if funcutil.IsControlChannel(msg.VChannel()) && !msg.IsPChannelLevel() {
		return true, nil
	}
	m.mu.Lock()
	if m.removed {
		m.mu.Unlock()
		return false, nil
	}
	if m.vchannelView != nil && (m.vchannelView.IsClosing() || m.vchannelView.IsTombstoned()) {
		m.mu.Unlock()
		return true, nil
	}
	var seq, upper uint64
	switch msg.MessageType() {
	case message.MessageTypeCreateCollection:
		m.handleCreateCollectionMessage(message.MustAsImmutableCreateCollectionMessageV1(msg))
	case message.MessageTypeRestoreSnapshot:
		if created := messageutil.RestoreCollectionMessage(msg); created != nil {
			m.handleCreateCollectionMessage(created)
			m.observeRestoreSnapshot(created.TimeTick())
		}
	case message.MessageTypeCreatePartition:
		m.handleCreatePartitionMessage(message.MustAsImmutableCreatePartitionMessageV1(msg))
	case message.MessageTypeSchemaChange:
		m.handleSchemaChangeMessage(message.MustAsImmutableSchemaChangeMessageV2(msg))
	case message.MessageTypeAlterCollection:
		m.handleAlterCollectionMessage(ctx, retained)
	case message.MessageTypeDropCollection:
		m.handleDropCollectionMessage(ctx, retained)
	case message.MessageTypeDropPartition:
		m.handleDropPartitionMessage(ctx, retained)
	case message.MessageTypeTruncateCollection:
		m.handleTruncateCollectionMessage(ctx, retained)
	case message.MessageTypeCreateSegment:
		m.handleCreateSegmentMessage(ctx, message.MustAsRetainedImmutableCreateSegmentMessageV2(retained))
		seq, upper = m.nextL0UpperBoundLocked()
	case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeTxn:
		m.observeWrite(msg.TimeTick())
		if err := m.handleInsertMessage(ctx, retained); err != nil {
			m.mu.Unlock()
			retained.IntoPoisoned()
			return true, merr.Wrap(err, "dispatch insert batches")
		}
	case message.MessageTypeImport, message.MessageTypeCommitImport:
		m.observeWrite(msg.TimeTick())
	case message.MessageTypeCreateIndex:
		m.handleCreateIndexMessage(message.MustAsImmutableCreateIndexMessageV2(msg))
	case message.MessageTypeDropIndex:
		m.handleDropIndexMessage(message.MustAsImmutableDropIndexMessageV2(msg))
	case message.MessageTypeFlush:
		m.handleFlushMessage(ctx, retained)
	case message.MessageTypeManualFlush, message.MessageTypeFlushAll, message.MessageTypeAlterWAL, message.MessageTypeCreateSnapshot, message.MessageTypePreparePKIndexBackfill:
		m.flushAllSegmentsCreatedBefore(ctx, retained)
	}
	m.queryObservedTimeTick = max(m.queryObservedTimeTick, msg.TimeTick())
	if m.queryResources != nil {
		m.queryResources.ObserveEvent(ctx, walview.VChannelResourceEvent{Message: msg})
		m.queryResources.TryBuildLocked(m.queryWALViewLocked)
	}
	completed := m.completeDropsLocked()
	m.mu.Unlock()
	releaseDropHandles(completed)

	// Submission may call markL0Materialized synchronously. Publish L before W
	// and borrow the dispatch handle until RequestFlush takes its own clone.
	if seq != 0 {
		m.l0Materializer.SyncMaterializeUpperBound(seq, upper)
	}
	if isL0FlushMessage(msg.MessageType()) {
		m.l0Materializer.RequestFlush(retained)
	}
	m.l0Materializer.ObserveMessage(msg)
	return true, nil
}

// isL0FlushMessage identifies explicit WAL boundaries for L0 materialization.
func isL0FlushMessage(t message.MessageType) bool {
	switch t {
	case message.MessageTypeManualFlush, message.MessageTypeFlushAll,
		message.MessageTypeDropCollection, message.MessageTypeDropPartition,
		message.MessageTypeTruncateCollection, message.MessageTypeAlterWAL,
		message.MessageTypeCreateSnapshot, message.MessageTypePreparePKIndexBackfill:
		return true
	default:
		return false
	}
}

func (m *VChannelRecoveryModule) RecoverySnapshot() *moduleapi.WritePathRecoveryModuleSnapshot {
	snapshot := &moduleapi.WritePathRecoveryModuleSnapshot{
		VChannels:       make(map[string]moduleapi.VChannelWritePathRecoveryState),
		GrowingSegments: make(map[int64]moduleapi.SegmentWritePathRecoveryState),
	}
	if m == nil {
		return snapshot
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.vchannelView != nil {
		if state, ok := m.vchannelView.WritePathRecoveryState(); ok {
			snapshot.VChannels[m.vchannel] = state
		}
	}
	for id, view := range m.segments {
		// Older snapshots may already contain the final publication version
		// without the assignment tombstone. New commits publish them together.
		if view.TryFinalizeTombstone() {
			m.markSegmentDirty(id, view)
			if m.runtime.Notifier != nil {
				m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameSegment)
			}
		}
		view.ResumePendingRecovery()
		if state, ok := view.WritePathRecoveryState(); ok {
			snapshot.GrowingSegments[id] = state
		}
	}
	return snapshot
}

func (m *VChannelRecoveryModule) ConsumeDirtySnapshots() []moduleapi.DirtySnapshot {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	snapshots := make([]moduleapi.DirtySnapshot, 0)
	if m.vchannelView != nil {
		if meta, saveSchemas := m.vchannelView.ConsumeDirtyAndGetSnapshot(); meta != nil {
			owner := m.vchannelView
			snapshot := meta
			op := moduleapi.SnapshotOpUpsertBase
			if saveSchemas {
				op = moduleapi.SnapshotOpUpsert
			}
			snapshots = append(snapshots, newDirtySnapshot(
				moduleapi.ModuleNameVChannel,
				moduleapi.SnapshotKey{PChannel: m.pchannel, VChannel: m.vchannel},
				op,
				snapshot,
				func() { m.markVChannelSnapshotPersisted(owner, snapshot) },
			))
		}
	}
	for id, view := range m.takeDirtySegments() {
		if meta := view.ConsumeDirtyAndGetSnapshot(); meta != nil {
			owner := view
			snapshot := meta
			snapshots = append(snapshots, newDirtySnapshot(
				moduleapi.ModuleNameSegment,
				moduleapi.SnapshotKey{PChannel: m.pchannel, SegmentID: id},
				moduleapi.SnapshotOpUpsert,
				snapshot,
				func() {
					m.markSegmentSnapshotPersisted(id, owner, snapshot)
				},
			))
		}
	}
	return snapshots
}

func (m *VChannelRecoveryModule) IsActive() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.vchannelView != nil && m.vchannelView.IsActive()
}

// RequestPersistThrough schedules persistence for buffered data observed by
// this VChannel through targetTimeTick.
func (m *VChannelRecoveryModule) RequestPersistThrough(targetTimeTick uint64) {
	m.requestPersistThrough(targetTimeTick, false)
}

// RequestPersistThroughUnderPressure promotes persistence needed by the recovery tail.
func (m *VChannelRecoveryModule) RequestPersistThroughUnderPressure(targetTimeTick uint64) {
	m.requestPersistThrough(targetTimeTick, true)
}

func (m *VChannelRecoveryModule) requestPersistThrough(targetTimeTick uint64, underPressure bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.removed {
		m.mu.Unlock()
		return
	}
	for _, view := range m.segments {
		if underPressure {
			view.RequestPersistThroughUnderPressure(targetTimeTick)
		} else {
			view.RequestPersistThrough(targetTimeTick)
		}
	}
	m.mu.Unlock()
	if underPressure {
		m.l0Materializer.PromoteThrough(targetTimeTick)
	}
}

func (m *VChannelRecoveryModule) EvaluateL0Policy(now time.Time) {
	m.mu.Lock()
	removed := m.removed
	m.mu.Unlock()
	if !removed {
		m.l0Materializer.EvaluatePolicy(now)
	}
}

// RequestL0BacklogThrough asks for Summary consumption within the observed window.
func (m *VChannelRecoveryModule) RequestL0BacklogThrough(through uint64) {
	m.mu.Lock()
	removed := m.removed
	m.mu.Unlock()
	if !removed {
		m.l0Materializer.RequestBacklogThrough(through)
	}
}

func (m *VChannelRecoveryModule) handleCreateCollectionMessage(msg message.ImmutableCreateCollectionMessageV1) {
	if m.vchannelView == nil {
		m.vchannelView = NewVChannelViewFromCreateCollectionMessage(msg)
		m.initializeDataViewRetentionLocked()
	} else {
		replacement, _ := m.vchannelView.ObserveCreateCollectionMessageV1(msg)
		if replacement != nil {
			m.vchannelView = replacement
			m.initializeDataViewRetentionLocked()
		}
	}
}

func (m *VChannelRecoveryModule) handleCreatePartitionMessage(msg message.ImmutableCreatePartitionMessageV1) {
	if m.vchannelView == nil {
		return
	}
	m.vchannelView.ObserveCreatePartitionMessageV1(msg)
}

func (m *VChannelRecoveryModule) handleSchemaChangeMessage(msg message.ImmutableSchemaChangeMessageV2) {
	if m.vchannelView == nil {
		return
	}
	m.vchannelView.ObserveSchemaChangeMessageV2(msg)
}

func (m *VChannelRecoveryModule) handleAlterCollectionMessage(
	ctx context.Context,
	owned message.RetainedImmutableMessage,
) {
	msg := message.MustAsImmutableAlterCollectionMessageV2(owned.Message())
	if m.vchannelView != nil {
		m.vchannelView.ObserveAlterCollectionMessageV2(msg)
	}
	if messageutil.IsSchemaChange(msg.Header()) {
		m.flushAllSegmentsCreatedBefore(ctx, owned)
	}
}

func (m *VChannelRecoveryModule) handleDropCollectionMessage(
	ctx context.Context,
	owned message.RetainedImmutableMessage,
) {
	msg := message.MustAsImmutableDropCollectionMessageV1(owned.Message())
	if m.vchannelView != nil {
		if m.vchannelView.ObserveDropCollectionMessageV1(msg) {
			m.pendingDrops = append(m.pendingDrops, owned.Clone())
		}
	}
	m.flushAllSegmentsCreatedBefore(ctx, owned)
}

func (m *VChannelRecoveryModule) handleDropPartitionMessage(
	ctx context.Context,
	owned message.RetainedImmutableMessage,
) {
	msg := message.MustAsImmutableDropPartitionMessageV1(owned.Message())
	if m.vchannelView != nil {
		if m.vchannelView.ObserveDropPartitionMessageV1(msg) {
			m.pendingDrops = append(m.pendingDrops, owned.Clone())
		}
	}
	// L0 completion is VChannel-wide, so every earlier L1 blocker must flush,
	// including segments belonging to partitions that remain live.
	m.flushAllSegmentsCreatedBefore(ctx, owned)
}

func (m *VChannelRecoveryModule) handleTruncateCollectionMessage(
	ctx context.Context,
	owned message.RetainedImmutableMessage,
) {
	msg := message.MustAsImmutableTruncateCollectionMessageV2(owned.Message())
	if m.vchannelView != nil {
		m.vchannelView.ObserveTruncateCollectionMessageV2(msg)
	}
	m.flushAllSegmentsCreatedBefore(ctx, owned)
}

func (m *VChannelRecoveryModule) handleCreateSegmentMessage(
	ctx context.Context,
	msg message.RetainedImmutableCreateSegmentMessageV2,
) {
	raw := msg.Message()
	id := raw.Header().GetSegmentId()
	view := m.segments[id]
	created := false
	if view == nil {
		var schema *schemapb.CollectionSchema
		if m.vchannelView != nil {
			schema = m.vchannelView.CreateSegmentSchema(raw.Header().GetPartitionId(), raw.TimeTick())
		}
		if schema == nil {
			// The collection schema is unresolvable for this segment. Skipping
			// the create-segment message silently would make every later insert
			// of the segment disappear without a trace, so surface it.
			mlog.Warn(ctx, "create segment message skipped: collection schema unresolvable",
				mlog.String("pchannel", m.pchannel),
				mlog.String("vchannel", m.vchannel),
				mlog.Int64("segmentID", id),
				mlog.Int64("partitionID", raw.Header().GetPartitionId()),
				mlog.Uint64("timetick", raw.TimeTick()))
			return
		}
		view = segment.NewSegmentViewFromCreateSegmentMessageWithConfig(raw, schema, m.segmentViewConfig())
		m.segments[id] = view
		created = true
	}
	if view.ObserveCreateSegmentMessageV2(ctx, msg) || created {
		m.markSegmentUpdatedLocked(id)
	}
}

func (m *VChannelRecoveryModule) handleInsertMessage(
	ctx context.Context,
	owned message.RetainedImmutableMessage,
) error {
	batches, err := segment.BuildInsertBatches(owned.Message())
	if err != nil {
		return err
	}
	for segmentID, batch := range batches {
		view := m.segments[segmentID]
		if view == nil {
			// The insert targets a segment this module does not track (e.g.
			// already dropped/cleaned up). Its rows are intentionally skipped,
			// but log it so a legitimate segment is never silently starved.
			mlog.Warn(ctx, "insert message skipped: segment view not found",
				mlog.String("pchannel", m.pchannel),
				mlog.String("vchannel", m.vchannel),
				mlog.Int64("segmentID", segmentID),
				mlog.Uint64("timetick", owned.Message().TimeTick()))
			continue
		}
		if view.ObserveInsert(ctx, owned, batch) {
			m.markSegmentUpdatedLocked(segmentID)
		}
	}
	return nil
}

func (m *VChannelRecoveryModule) handleFlushMessage(
	ctx context.Context,
	owned message.RetainedImmutableMessage,
) {
	msg := message.MustAsImmutableFlushMessageV2(owned.Message())
	id := msg.Header().GetSegmentId()
	if segment := m.segments[id]; segment != nil {
		if segment.Flush(ctx, owned) {
			m.markSegmentUpdatedLocked(id)
		}
	}
}

func (m *VChannelRecoveryModule) flushAllSegmentsCreatedBefore(
	ctx context.Context,
	msg message.RetainedImmutableMessage,
) {
	for _, view := range m.segments {
		if view.CreateTimeTick() >= msg.Message().TimeTick() {
			continue
		}
		if view.Flush(ctx, msg) {
			m.markSegmentUpdatedLocked(view.ID())
		}
	}
}

func (m *VChannelRecoveryModule) shouldObserve(msg message.ImmutableMessage) bool {
	return msg.VChannel() == m.vchannel || msg.VChannel() == "" || msg.IsPChannelLevel()
}

func (m *VChannelRecoveryModule) markSegmentUpdatedLocked(segmentID int64) {
	view := m.segments[segmentID]
	m.markSegmentViewUpdatedLocked(segmentID, view)
}

func (m *VChannelRecoveryModule) SegmentDataUpdated(segmentID int64, view *segment.SegmentView) {
	m.markSegmentViewUpdated(segmentID, view)
	if m.runtime.Notifier != nil {
		m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameSegment)
	}
}

func (m *VChannelRecoveryModule) markSegmentViewUpdated(segmentID int64, view *segment.SegmentView) {
	m.mu.Lock()
	m.markSegmentViewUpdatedLocked(segmentID, view)
	if m.queryResources != nil {
		m.publishSegmentSealedLocked(segmentID)
		m.queryResources.TryBuildLocked(m.queryWALViewLocked)
	}
	completed := m.completeDropsLocked()
	seq, upper := m.nextL0UpperBoundLocked()
	m.mu.Unlock()
	releaseDropHandles(completed)
	m.l0Materializer.SyncMaterializeUpperBound(seq, upper)
}

func (m *VChannelRecoveryModule) markSegmentViewUpdatedLocked(segmentID int64, view *segment.SegmentView) {
	if view == nil {
		return
	}
	m.markSegmentDirty(segmentID, view)
}

// GrowingTransformStartAfterTimeTick captures a conditional publication proof.
// Only this request's Segment may be excluded before its final commit succeeds.
func (m *VChannelRecoveryModule) GrowingTransformStartAfterTimeTick(publishingSegmentID int64) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	start := m.queryObservedTimeTick
	for id, view := range m.segments {
		if id == publishingSegmentID {
			continue
		}
		if created, pending := view.L1MaterializationBlockerTimeTick(); pending {
			start = min(start, created)
		}
	}
	return start
}

func (m *VChannelRecoveryModule) nextL0UpperBoundLocked() (uint64, uint64) {
	m.l0UpperBoundSeq++
	return m.l0UpperBoundSeq, m.l1MaterializeUpperBoundLocked()
}

// Creation itself is safe. Rows on any still-unpublished L1 arrive later.
func (m *VChannelRecoveryModule) l1MaterializeUpperBoundLocked() uint64 {
	upper := uint64(math.MaxUint64)
	for _, view := range m.segments {
		if created, pending := view.L1MaterializationBlockerTimeTick(); pending {
			upper = min(upper, created)
		}
	}
	return upper
}

// markL0Materialized mirrors a successfully registered L0 frontier into dirty
// VChannel metadata. RecoveryStorage reports the captured frontier to Summary
// only after the corresponding full or base-only snapshot has been persisted.
func (m *VChannelRecoveryModule) markL0Materialized(timeTick uint64) {
	m.mu.Lock()
	// Drop's materialization is durable before the checkpoint permits a
	// tombstone. A later empty flush must not dirty a pending cleanup snapshot.
	if m.removed || m.vchannelView != nil && m.vchannelView.IsTombstoned() {
		m.mu.Unlock()
		return
	}
	if m.vchannelView != nil {
		m.vchannelView.SetTransformMaterializedTimeTick(timeTick)
	}
	completed := m.completeDropsLocked()
	m.mu.Unlock()
	releaseDropHandles(completed)
	if m.onL0Materialized != nil {
		m.onL0Materialized(timeTick)
	}
	if m.runtime.Notifier != nil {
		m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameVChannel)
	}
}

// completeDropsLocked joins only work preceding each captured Drop boundary.
// The retained Drop is released after its stable tombstone is installed, outside
// m.mu: release may wake BroadcastAck and other message finalizers.
func (m *VChannelRecoveryModule) completeDropsLocked() []message.RetainedImmutableMessage {
	var completed []message.RetainedImmutableMessage
	for len(m.pendingDrops) > 0 {
		handle := m.pendingDrops[0]
		through := handle.Message().TimeTick()
		if handle.IsPoisoned() || m.vchannelView.MaterializedTimeTick() < through {
			break
		}
		for _, view := range m.segments {
			// Catalog's chunked write publishes VChannel ownership first. Wait
			// for child tombstones to be durable before retiring that owner, so
			// a crash cannot leave a terminal parent with unfinished children.
			if view.CreateTimeTick() < through && !view.TombstonePersisted() {
				return completed
			}
		}
		m.vchannelView.CompleteDrop(through)
		m.pendingDrops[0] = nil
		m.pendingDrops = m.pendingDrops[1:]
		completed = append(completed, handle)
	}
	return completed
}

func releaseDropHandles(handles []message.RetainedImmutableMessage) {
	for _, handle := range handles {
		if msg := handle.Message(); msg.MessageType() == message.MessageTypeDropCollection {
			drop := message.MustAsImmutableDropCollectionMessageV1(msg)
			metrics.CleanupDataNodeWriteMetrics(paramtable.GetNodeID(), drop.Header().GetCollectionId())
		}
		handle.Release()
	}
}

func (m *VChannelRecoveryModule) markVChannelSnapshotPersisted(
	owner *VChannelView,
	snapshot *streamingpb.VChannelMeta,
) {
	var released []message.RetainedImmutableMessage
	m.mu.Lock()
	persistedVer, stillDirty := owner.markSnapshotPersisted(snapshot)
	if len(m.pendingMetaPersists) > 0 {
		remaining := m.pendingMetaPersists[:0]
		for _, item := range m.pendingMetaPersists {
			if persistedVer >= item.targetVersion {
				released = append(released, item.handle)
			} else {
				remaining = append(remaining, item)
			}
		}
		for i := len(remaining); i < len(m.pendingMetaPersists); i++ {
			m.pendingMetaPersists[i] = pendingMetaPersist{}
		}
		m.pendingMetaPersists = remaining
	}
	reNotify := stillDirty && len(m.pendingMetaPersists) > 0
	m.mu.Unlock()
	for _, h := range released {
		h.Release()
	}
	if reNotify && m.runtime.Notifier != nil {
		m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameVChannel)
	}
}

func (m *VChannelRecoveryModule) markSegmentSnapshotPersisted(
	segmentID int64,
	view *segment.SegmentView,
	snapshot *streamingpb.SegmentAssignmentMeta,
) {
	m.mu.Lock()
	view.MarkSnapshotPersisted(snapshot)
	tombstonePersisted := view.TombstonePersisted()
	if tombstonePersisted {
		if m.cleanupSegments == nil {
			m.cleanupSegments = make(map[int64]*segment.SegmentView)
		}
		m.cleanupSegments[segmentID] = view
	}
	completed := m.completeDropsLocked()
	m.mu.Unlock()
	releaseDropHandles(completed)
	if tombstonePersisted && m.runtime.Notifier != nil {
		m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameSegment)
	}
}

func (m *VChannelRecoveryModule) HasCleanupCandidates() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hasCleanupCandidatesLocked()
}

func (m *VChannelRecoveryModule) hasCleanupCandidatesLocked() bool {
	return !m.removed && (len(m.cleanupSegments) > 0 ||
		m.vchannelView != nil && m.vchannelView.HasCleanupCandidate())
}

func (m *VChannelRecoveryModule) ConsumeCleanupSnapshots(cleanup moduleapi.CleanupContext) []moduleapi.DirtySnapshot {
	m.mu.Lock()
	if m.removed {
		m.mu.Unlock()
		return nil
	}
	vchannelChanged := m.vchannelView != nil && m.vchannelView.TryFinalizeTombstone(cleanup.PhysicalTimeTick)
	// Existing cleanup checks require physical > tombstone. A buffer at
	// exactly the tombstone already excludes it from every replay window.
	physical := cleanup.PhysicalTimeTick
	schemaFloor := physical
	if cleanup.Replicated && cleanup.ReplayFloor < physical {
		physical = cleanup.ReplayFloor + 1
		schemaFloor = cleanup.ReplayFloor
	}
	var snapshots []moduleapi.DirtySnapshot
	for segmentID, view := range m.cleanupSegments {
		if !m.segmentCleanupReadyLocked(view, physical) {
			continue
		}
		meta := view.AssignmentMeta()
		owner := view
		snapshots = append(snapshots, newDirtySnapshot(
			moduleapi.ModuleNameSegment,
			moduleapi.SnapshotKey{PChannel: m.pchannel, SegmentID: segmentID},
			moduleapi.SnapshotOpDelete,
			meta,
			func() { m.completeSegmentCleanup(segmentID, owner) },
		))
	}
	_, queryReferenced := m.oldestQueryVersionLocked()
	if m.vchannelView != nil {
		persistedM := m.vchannelView.PersistedMaterializedTimeTick()
		dropSnapshot, cleanupPartitions := m.vchannelView.TombstonedCleanupPlan(physical, persistedM)
		dropReady := dropSnapshot != nil && len(m.segments) == 0 && !queryReferenced
		if dropReady && m.summaryManager != nil {
			// The durable tombstone rejects new query references, and all existing
			// references and Segment recovery state are gone. Release Summary's
			// pin before waiting for SummaryRetired to avoid a cleanup cycle.
			m.summaryManager.SetDataViewRetention(m.vchannel, walsummary.DroppedVChannelTimeTick)
		}
		if len(cleanupPartitions) > 0 {
			if cleanup.Replicated {
				owner := m.vchannelView
				if meta := owner.partitionCleanupSnapshot(cleanupPartitions); meta != nil {
					snapshots = append(snapshots, newDirtySnapshot(moduleapi.ModuleNameVChannel,
						moduleapi.SnapshotKey{PChannel: m.pchannel, VChannel: m.vchannel},
						moduleapi.SnapshotOpUpsertBase, meta, func() { owner.markPartitionCleanupPersisted(cleanupPartitions) }))
				}
			} else {
				vchannelChanged = m.vchannelView.ApplyPartitionCleanup(cleanupPartitions) || vchannelChanged
			}
		} else if dropReady &&
			cleanup.SummaryRetired != nil && cleanup.SummaryRetired(m.vchannel, dropSnapshot.GetCheckpointTimeTick()) {
			checkpointTimeTick := dropSnapshot.GetCheckpointTimeTick()
			snapshots = append(snapshots,
				newDirtySnapshot(
					moduleapi.ModuleNameVChannel,
					moduleapi.SnapshotKey{PChannel: m.pchannel, VChannel: m.vchannel},
					moduleapi.SnapshotOpDelete,
					dropSnapshot,
					func() { m.completeVChannelCleanup(checkpointTimeTick) },
				),
			)
		} else {
			// Keep references until segment catalog deletion has completed; pending
			// cleanup entries still belong to m.segments.
			segments := make([]segment.SchemaReference, 0, len(m.segments))
			for _, view := range m.segments {
				segments = append(segments, view.SchemaReference())
			}
			// Summary can outlive WAL replay. Keep the schema covering the first
			// unmaterialized mutation until the L0 frontier is durable.
			if m.summaryManager != nil && persistedM < schemaFloor {
				if first := m.summaryManager.TransformStats(m.vchannel, persistedM, schemaFloor).FirstTimeTick; first != 0 {
					schemaFloor = first
				}
			}
			owner := m.vchannelView
			schema, marked := owner.schemaCleanupPlan(schemaFloor, segments, cleanup.Replicated)
			if schema == nil {
				vchannelChanged = marked || vchannelChanged
			} else {
				op := moduleapi.SnapshotOpDeleteSchemas
				if marked {
					op = moduleapi.SnapshotOpMarkSchemas
				}
				snapshots = append(snapshots, newDirtySnapshot(
					moduleapi.ModuleNameVChannel,
					moduleapi.SnapshotKey{PChannel: m.pchannel, VChannel: m.vchannel},
					op,
					schema,
					func() {
						owner.applySchemaCleanup(schema, marked)
						if m.runtime.Notifier != nil {
							m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameVChannel)
						}
					},
				))
			}
		}
	}
	m.mu.Unlock()
	if vchannelChanged && m.runtime.Notifier != nil {
		m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameVChannel)
	}
	return snapshots
}

func (m *VChannelRecoveryModule) completeVChannelCleanup(checkpointTimeTick uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removed || len(m.segments) > 0 || m.vchannelView == nil ||
		m.vchannelView.VChannelDropCleanupSnapshot(checkpointTimeTick, checkpointTimeTick) == nil {
		return
	}
	m.removed = true
	if m.onCleanup != nil {
		m.onCleanup(m)
	}
}

func (m *VChannelRecoveryModule) segmentCleanupReadyLocked(view *segment.SegmentView, physical uint64) bool {
	if m.vchannelView == nil || !view.TombstonedCleanupReady(physical) {
		return false
	}
	// TombstonedCleanupReady implies the TOMBSTONED state SealedDataVersion
	// requires, and every view of this module belongs to m.vchannel.
	if version, sealed := view.SealedDataVersion(m.vchannel); sealed {
		if oldest, ok := m.oldestQueryVersionLocked(); ok && version.GT(oldest) {
			return false
		}
		if m.vchannelView.AdvanceSegmentDataVersionSummary(version) && m.runtime.Notifier != nil {
			m.runtime.Notifier.NotifyModuleUpdated(moduleapi.ModuleNameVChannel)
		}
		if !m.vchannelView.SegmentDataVersionSummaryPersisted(version) {
			return false
		}
	}
	return true
}

func (m *VChannelRecoveryModule) completeSegmentCleanup(segmentID int64, view *segment.SegmentView) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cleanupSegments[segmentID] != view || m.segments[segmentID] != view {
		return
	}
	delete(m.cleanupSegments, segmentID)
	delete(m.segments, segmentID)
	if m.queryResources != nil {
		delete(m.querySealed, segmentID)
	}
	m.dirtyMu.Lock()
	delete(m.dirtySegments, segmentID)
	m.dirtyMu.Unlock()
}

func (m *VChannelRecoveryModule) markSegmentDirty(segmentID int64, view *segment.SegmentView) {
	m.dirtyMu.Lock()
	if m.dirtySegments == nil {
		m.dirtySegments = make(map[int64]*segment.SegmentView)
	}
	m.dirtySegments[segmentID] = view
	m.dirtyMu.Unlock()
}

func (m *VChannelRecoveryModule) takeDirtySegments() map[int64]*segment.SegmentView {
	m.dirtyMu.Lock()
	dirty := m.dirtySegments
	m.dirtySegments = nil
	m.dirtyMu.Unlock()
	return dirty
}
