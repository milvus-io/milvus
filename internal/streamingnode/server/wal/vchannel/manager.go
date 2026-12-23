package vchannel

import (
	"context"
	"maps"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryRetention reads admitted local QueryView references. Writer admission and
// cleanup both hold the VChannelRecoveryModule lock while using these references.
type QueryRetention interface {
	OldestDataVersion(vchannel string) (qviews.DataVersion, bool)
}

type PChannelManagerConfig struct {
	QueryRetention             QueryRetention
	QueryScheduler             nodescheduler.Scheduler
	QueryStatsChunkManager     storage.ChunkManager
	QueryRuntimeModuleBuilders []queryresource.QueryRuntimeModuleBuilder
	QueryViewLoadInfoProvider  queryresource.LoadInfoProvider

	PChannel                string
	InitialObservedTimeTick uint64

	VChannelMetas map[string]*streamingpb.VChannelMeta
	Segments      map[int64]*streamingpb.SegmentAssignmentMeta

	Runtime           moduleapi.Runtime
	Logger            *mlog.Logger
	SegmentLifecycle  segment.Lifecycle
	SegmentPackWriter segment.PackWriter
	// SummaryManager accepts durable materialization and GC frontiers.
	SummaryManager *walsummary.Manager
	// L0Materializer writes and registers L0 output.
	L0Materializer     l0materializer.Materializer
	L0MaterializeRows  uint64
	L0MaterializeBytes uint64
}

// PChannelRecoveryManager owns all vchannel recovery modules on one pchannel.
type PChannelRecoveryManager struct {
	observedTimeTick        atomic.Uint64
	pendingTargets          map[pendingTarget]int
	bindingMu               sync.RWMutex
	inputs                  map[string][]boundInput
	inputSources            map[string]boundInput
	queryDispatcher         *queryresource.Dispatcher
	queryTransformLogStream wal.TransformLogStream

	pchannel string
	modules  *typeutil.ConcurrentMap[string, *VChannelRecoveryModule]

	segmentsByVChannel map[string]map[int64]*streamingpb.SegmentAssignmentMeta
	dirtyMu            sync.Mutex
	dirtyModules       map[string]*VChannelRecoveryModule
	cleanupModules     map[string]*VChannelRecoveryModule

	closeCtx    context.Context
	closeCancel context.CancelFunc
	closeOnce   sync.Once
	wg          sync.WaitGroup
	config      PChannelManagerConfig
}

func NewPChannelRecoveryManager(config PChannelManagerConfig) (*PChannelRecoveryManager, error) {
	if config.PChannel == "" {
		return nil, merr.WrapErrServiceInternalMsg("pchannel recovery manager pchannel is empty")
	}
	segmentsByVChannel := groupSegmentsByVChannel(config.Segments)
	manager := &PChannelRecoveryManager{
		pchannel:           config.PChannel,
		modules:            typeutil.NewConcurrentMap[string, *VChannelRecoveryModule](),
		segmentsByVChannel: segmentsByVChannel,
		dirtyModules:       make(map[string]*VChannelRecoveryModule),
		config:             config,
	}
	manager.closeCtx, manager.closeCancel = context.WithCancel(context.Background()) // #nosec G118 -- Close cancels the manager lifetime, including on initialization failure.
	manager.observedTimeTick.Store(config.InitialObservedTimeTick)
	if config.QueryRetention == nil {
		manager.queryDispatcher = queryresource.NewConfiguredDispatcher()

		manager.queryTransformLogStream = &materializedTransformStream{TransformLogStream: walsummary.NewStream(config.SummaryManager), manager: manager}
	}
	for _, vchannel := range manager.initialVChannels(config) {
		module, err := manager.newModule(vchannel)
		if err != nil {
			manager.Close()
			return nil, err
		}
		manager.modules.Insert(vchannel, module)
		meta := config.VChannelMetas[vchannel]
		if state := meta.GetMaterializedView(); state != nil {
			source, err := messageutil.MaterializedViewChannel(vchannel, state.SourceCollectionId)
			if err != nil {
				manager.Close()
				return nil, err
			}
			if meta.GetState() != streamingpb.VChannelState_VCHANNEL_STATE_NORMAL {
				// Closing targets still retain source deletes until their module is cleaned up.
				if config.SummaryManager != nil {
					config.SummaryManager.BindMaterializedView(source, vchannel, meta.GetCreateCollectionTimeTick())
				}
				continue
			}
			_, schema := module.vchannelView.GetSchema(^uint64(0))
			input, err := materializedview.NewInput(vchannel, meta.GetCollectionInfo().GetCollectionId(), state, schema)
			if err != nil {
				manager.Close()
				return nil, err
			}
			input.DurableDeleteThrough = meta.GetTransformMaterializedTimeTick()
			manager.addInput(source, boundInput{input: input, start: meta.GetCreateCollectionTimeTick(), restoredDDLThrough: meta.GetCheckpointTimeTick(), module: module})
		}
	}
	if config.SummaryManager != nil {
		config.SummaryManager.RestoreTransformGCTimeTicks(config.VChannelMetas)
	}
	manager.releaseInitialState()
	return manager, nil
}

func (m *PChannelRecoveryManager) initialVChannels(config PChannelManagerConfig) []string {
	index := make(map[string]struct{})
	for vchannel := range config.VChannelMetas {
		index[vchannel] = struct{}{}
	}
	for vchannel := range m.segmentsByVChannel {
		index[vchannel] = struct{}{}
	}
	vchannels := make([]string, 0, len(index))
	for vchannel := range index {
		vchannels = append(vchannels, vchannel)
	}
	sort.Strings(vchannels)
	return vchannels
}

func groupSegmentsByVChannel(segments map[int64]*streamingpb.SegmentAssignmentMeta) map[string]map[int64]*streamingpb.SegmentAssignmentMeta {
	grouped := make(map[string]map[int64]*streamingpb.SegmentAssignmentMeta)
	for id, meta := range segments {
		vchannel := meta.GetVchannel()
		if vchannel == "" {
			continue
		}
		if grouped[vchannel] == nil {
			grouped[vchannel] = make(map[int64]*streamingpb.SegmentAssignmentMeta)
		}
		grouped[vchannel][id] = meta
	}
	return grouped
}

func (m *PChannelRecoveryManager) releaseInitialState() {
	m.config.VChannelMetas = nil
	m.config.Segments = nil
	m.segmentsByVChannel = nil
}

// SummaryStream isolates replay errors per capture while sharing the writer's
// reader and cancellation signal across all shards.
func (m *PChannelRecoveryManager) SummaryStream() wal.TransformLogStream {
	if m.config.SummaryManager == nil {
		return nil
	}
	return walsummary.NewStreamWithContext(m.closeCtx, m.config.SummaryManager)
}

func (m *PChannelRecoveryManager) ObservedTimeTick() uint64 {
	return m.observedTimeTick.Load()
}

// ObserveProgress publishes a complete prefix after ordered recovery dispatch.
func (m *PChannelRecoveryManager) ObserveProgress(tt uint64) {
	for prev := m.observedTimeTick.Load(); tt > prev; prev = m.observedTimeTick.Load() {
		if m.observedTimeTick.CompareAndSwap(prev, tt) {
			return
		}
	}
}

func (m *PChannelRecoveryManager) ObserveMessage(
	ctx context.Context,
	retained message.RetainedImmutableMessage,
) error {
	if m == nil {
		return nil
	}
	if err := m.dispatchMessage(ctx, retained); err != nil {
		return err
	}
	m.ObserveProgress(retained.Message().TimeTick())
	return nil
}

func (m *PChannelRecoveryManager) dispatchMessage(ctx context.Context, retained message.RetainedImmutableMessage) error {
	msg := retained.Message()
	if funcutil.IsControlChannel(msg.VChannel()) && !msg.IsPChannelLevel() {
		return nil
	}
	if err := m.observeBoundDDL(ctx, retained); err != nil {
		retained.IntoPoisoned()
		return err
	}
	if m.shouldBroadcast(msg) {
		return m.observeBroadcastMessage(ctx, retained)
	}
	for {
		module := m.moduleForMessage(msg)
		if module == nil {
			return nil
		}
		observed, err := module.ObserveMessage(ctx, retained)
		if err != nil {
			return err
		}
		if !observed {
			continue
		}
		m.markModuleUpdated(module)
		// Sealing either layout publishes on the shared clock. Notify readers only
		// after the target has consumed the entire prefix, including this boundary.
		if msg.MessageType() != message.MessageTypeDelete && msg.MessageType() != message.MessageTypeUpsert && messageutil.AdvancesQueryTransformMVCC(msg) {
			source := m.QueryMVCCChannel(msg.VChannel())
			if source != msg.VChannel() {
				if src := m.Module(source); src != nil {
					if m.config.SummaryManager != nil {
						m.config.SummaryManager.ObserveQueryBarrier(source, msg.TimeTick())
					}
					src.ObserveQueryBarrier(ctx, msg.TimeTick())
				}
			}
			m.ObserveBoundQueryBarrier(ctx, source, msg.TimeTick())
		}
		return nil
	}
}

func (m *PChannelRecoveryManager) RecoverySnapshot() *moduleapi.WritePathRecoveryModuleSnapshot {
	snapshot := &moduleapi.WritePathRecoveryModuleSnapshot{
		VChannels:       make(map[string]moduleapi.VChannelWritePathRecoveryState),
		GrowingSegments: make(map[int64]moduleapi.SegmentWritePathRecoveryState),
	}
	if m == nil {
		return snapshot
	}
	m.modules.Range(func(_ string, module *VChannelRecoveryModule) bool {
		moduleSnapshot := module.RecoverySnapshot()
		maps.Copy(snapshot.VChannels, moduleSnapshot.VChannels)
		maps.Copy(snapshot.GrowingSegments, moduleSnapshot.GrowingSegments)
		return true
	})
	return snapshot
}

func (m *PChannelRecoveryManager) ConsumeDirtySnapshots() []moduleapi.DirtySnapshot {
	if m == nil {
		return nil
	}
	snapshots := make([]moduleapi.DirtySnapshot, 0)
	for _, module := range m.takeDirtyModules() {
		dirty := module.ConsumeDirtySnapshots()
		snapshots = append(snapshots, dirty...)
		if module.HasCleanupCandidates() {
			m.markCleanupCandidate(module)
		}
	}
	return snapshots
}

func (m *PChannelRecoveryManager) ConsumeCleanupSnapshots(cleanup moduleapi.CleanupContext) []moduleapi.DirtySnapshot {
	m.dirtyMu.Lock()
	candidates := m.cleanupModules
	m.cleanupModules = nil
	m.dirtyMu.Unlock()
	var snapshots []moduleapi.DirtySnapshot
	for _, module := range candidates {
		snapshots = append(snapshots, module.ConsumeCleanupSnapshots(cleanup)...)
		if module.HasCleanupCandidates() {
			m.markCleanupCandidate(module)
		}
	}
	return snapshots
}

func (m *PChannelRecoveryManager) markCleanupCandidate(module *VChannelRecoveryModule) {
	m.dirtyMu.Lock()
	if m.cleanupModules == nil {
		m.cleanupModules = make(map[string]*VChannelRecoveryModule)
	}
	m.cleanupModules[module.vchannel] = module
	m.dirtyMu.Unlock()
}

func (m *PChannelRecoveryManager) Module(vchannel string) *VChannelRecoveryModule {
	module, _ := m.modules.Get(vchannel)
	return module
}

// RequestPersistAllThrough drains replayed data before the first migration checkpoint.
func (m *PChannelRecoveryManager) RequestPersistAllThrough(targetTimeTick uint64) {
	m.modules.Range(func(_ string, module *VChannelRecoveryModule) bool {
		module.RequestPersistThrough(targetTimeTick)
		return true
	})
}

// RequestPersistThrough schedules persistence for buffered data of one
// VChannel through targetTimeTick.
func (m *PChannelRecoveryManager) RequestPersistThrough(vchannel string, targetTimeTick uint64) {
	m.requestPersistThrough(vchannel, targetTimeTick, false)
}

// RequestPersistThroughUnderPressure promotes persistence needed by the recovery tail.
func (m *PChannelRecoveryManager) RequestPersistThroughUnderPressure(vchannel string, targetTimeTick uint64) {
	m.requestPersistThrough(vchannel, targetTimeTick, true)
}

func (m *PChannelRecoveryManager) requestPersistThrough(vchannel string, targetTimeTick uint64, underPressure bool) {
	if m == nil || vchannel == "" {
		return
	}
	for target := range m.pendingMaterializedTargets(vchannel, targetTimeTick) {
		target.requestPersistThrough(targetTimeTick, underPressure)
	}
	module := m.Module(vchannel)
	if module == nil {
		return
	}
	module.requestPersistThrough(targetTimeTick, underPressure)
}

// Start runs one shared L0 age check.
func (m *PChannelRecoveryManager) Start() {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-m.closeCtx.Done():
				return
			case now := <-ticker.C:
				maxAge := paramtable.Get().DataNodeCfg.SyncPeriod.GetAsDuration(time.Second)
				m.modules.Range(func(_ string, module *VChannelRecoveryModule) bool {
					module.l0Materializer.FlushStale(now, maxAge)
					return true
				})
			}
		}
	}()
}

func (m *PChannelRecoveryManager) Close() {
	m.closeOnce.Do(func() {
		m.closeCancel()
		if m.queryDispatcher != nil {
			m.modules.Range(func(_ string, module *VChannelRecoveryModule) bool { module.CloseQueryResources(); return true })
			m.queryDispatcher.Close()
		}
		if m.queryTransformLogStream != nil {
			_ = m.queryTransformLogStream.Close()
		}
	})
	m.wg.Wait()
}

func (m *PChannelRecoveryManager) shouldBroadcast(msg message.ImmutableMessage) bool {
	return msg.VChannel() == "" || msg.IsPChannelLevel()
}

func (m *PChannelRecoveryManager) observeBroadcastMessage(
	ctx context.Context,
	retained message.RetainedImmutableMessage,
) error {
	var observeErr error
	m.modules.Range(func(_ string, module *VChannelRecoveryModule) bool {
		dispatch := retained.Clone()
		observed, err := module.ObserveMessage(ctx, dispatch)
		dispatch.Release()
		if err != nil {
			observeErr = err
			return false
		}
		if observed {
			m.markModuleUpdated(module)
		}
		return true
	})
	return observeErr
}

func (m *PChannelRecoveryManager) moduleForMessage(
	msg message.ImmutableMessage,
) *VChannelRecoveryModule {
	vchannel := msg.VChannel()
	if vchannel == "" {
		return nil
	}
	module, _ := m.modules.Get(vchannel)
	createsCollection := msg.MessageType() == message.MessageTypeCreateCollection ||
		(msg.MessageType() == message.MessageTypeRestoreSnapshot && messageutil.RestoreCollectionMessage(msg) != nil)
	if module != nil || !createsCollection {
		return module
	}
	module, err := m.newModule(vchannel)
	if err != nil {
		return nil
	}
	module, _ = m.modules.GetOrInsert(vchannel, module)
	return module
}

func (m *PChannelRecoveryManager) newModule(vchannel string) (*VChannelRecoveryModule, error) {
	runtime := m.config.Runtime
	runtime.Notifier = &dirtyTrackingNotifier{
		inner: runtime.Notifier,
		onDirty: func() {
			m.markModuleUpdatedByVChannel(vchannel)
		},
	}
	module, err := newModuleFromOwnedRecoveryState(ModuleConfig{
		QueryRetention:             m.config.QueryRetention,
		QueryScheduler:             m.config.QueryScheduler,
		QueryRuntimeModuleBuilders: m.config.QueryRuntimeModuleBuilders,
		QueryViewLoadInfoProvider:  m.config.QueryViewLoadInfoProvider,
		QueryStatsChunkManager:     m.config.QueryStatsChunkManager,
		QueryDispatcher:            m.queryDispatcher,
		TransformLogStream:         m.queryTransformLogStream,
		SummaryManager:             m.config.SummaryManager,
		PChannel:                   m.pchannel,
		VChannel:                   vchannel,
		VChannelMeta:               m.config.VChannelMetas[vchannel],
		Segments:                   m.segmentsByVChannel[vchannel],
		Runtime:                    runtime,
		Logger:                     m.config.Logger,
		SegmentLifecycle:           m.config.SegmentLifecycle,
		SegmentPackWriter:          m.config.SegmentPackWriter,
		L0Materializer:             m.config.L0Materializer,
		L0MaterializeRows:          m.config.L0MaterializeRows,
		L0MaterializeBytes:         m.config.L0MaterializeBytes,
		OnCleanup:                  m.removeModule,
		OnL0Materialized: func(through uint64) {
			if m.config.SummaryManager != nil {
				m.config.SummaryManager.ReportMaterialized(vchannel, through)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	if module.HasCleanupCandidates() {
		m.markCleanupCandidate(module)
	}
	return module, nil
}

func (m *PChannelRecoveryManager) removeModule(module *VChannelRecoveryModule) {
	if module == nil {
		return
	}
	current, ok := m.modules.Get(module.vchannel)
	if !ok || current != module {
		return
	}
	m.modules.Remove(module.vchannel)
	m.dirtyMu.Lock()
	if m.dirtyModules[module.vchannel] == module {
		delete(m.dirtyModules, module.vchannel)
	}
	if m.cleanupModules[module.vchannel] == module {
		delete(m.cleanupModules, module.vchannel)
	}
	m.dirtyMu.Unlock()
	// VChannelMeta deletion is durable and Summary retirement already completed.
	// Remove the lifetime's retention entry and query barriers from Summary.
	if m.config.SummaryManager != nil {
		m.config.SummaryManager.AdvanceGCTimeTick(module.vchannel, walsummary.DroppedVChannelTimeTick)
		m.config.SummaryManager.ReleaseMaterializedView(module.vchannel)
	}
}

func (m *PChannelRecoveryManager) markModuleUpdatedByVChannel(vchannel string) {
	if module := m.Module(vchannel); module != nil {
		m.markModuleUpdated(module)
	}
}

func (m *PChannelRecoveryManager) markModuleUpdated(module *VChannelRecoveryModule) {
	if module == nil {
		return
	}
	m.markModuleDirty(module)
}

func (m *PChannelRecoveryManager) markModuleDirty(module *VChannelRecoveryModule) {
	m.dirtyMu.Lock()
	defer m.dirtyMu.Unlock()
	if current, ok := m.modules.Get(module.vchannel); ok && current == module {
		m.dirtyModules[module.vchannel] = module
	}
}

func (m *PChannelRecoveryManager) takeDirtyModules() map[string]*VChannelRecoveryModule {
	m.dirtyMu.Lock()
	dirty := m.dirtyModules
	m.dirtyModules = make(map[string]*VChannelRecoveryModule)
	m.dirtyMu.Unlock()
	return dirty
}

type dirtyTrackingNotifier struct {
	inner   moduleapi.ModuleNotifier
	onDirty func()
}

func (n *dirtyTrackingNotifier) NotifyModuleUpdated(name moduleapi.ModuleName) {
	n.onDirty()
	if n.inner != nil {
		n.inner.NotifyModuleUpdated(name)
	}
}

func (m *PChannelRecoveryManager) Acquire(req snview.AcquireResource) {
	if m == nil || req.Meta == nil {
		panic("query resource acquire misses meta")
	}
	module := m.Module(req.Meta.GetVchannel())
	if module == nil {
		go func() {
			if req.OnUnrecoverable != nil {
				req.OnUnrecoverable()
			}
		}()
		return
	}
	module.AcquireQueryResource(req)
}

func (m *PChannelRecoveryManager) Release(req snview.ReleaseResource) {
	if m == nil {
		return
	}
	module := m.Module(req.Key.ShardID.VChannel)
	if module == nil {
		go func() {
			if req.OnDropped != nil {
				req.OnDropped()
			}
		}()
		return
	}
	module.ReleaseQueryResource(req)
}

func (m *PChannelRecoveryManager) QueryRuntime(key qviews.QueryViewKey) (snview.QueryRuntime, bool) {
	runtime, ok := m.GetQueryReadRuntime(key)
	if !ok {
		return nil, false
	}
	return runtime, true
}

func (m *PChannelRecoveryManager) GetQueryRuntime(key qviews.QueryViewKey) (*queryresource.QueryRuntime, bool) {
	if m == nil {
		return nil, false
	}
	module := m.Module(key.ShardID.VChannel)
	if module == nil {
		return nil, false
	}
	return module.QueryRuntime(key)
}

// AcquireStream gives each consumer an independent subscription lifetime while
// retaining the recovery manager's single authoritative summary reader.
func (m *PChannelRecoveryManager) AcquireStream(ctx context.Context, pchannel string) (wal.TransformLogStream, error) {
	if pchannel != m.pchannel {
		return nil, wal.ErrTransformLogVChannelUnavailable
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.closeCtx.Done():
		return nil, wal.ErrTransformLogVChannelUnavailable
	default:
	}
	stream := walsummary.NewDispatchStream(m.config.SummaryManager)
	go func() {
		select {
		case <-ctx.Done():
		case <-m.closeCtx.Done():
		case <-stream.Done():
		}
		_ = stream.Close()
	}()
	return &materializedTransformStream{TransformLogStream: stream, manager: m}, nil
}

func (m *PChannelRecoveryManager) GetQueryReadRuntime(key qviews.QueryViewKey) (*queryresource.ReadRuntime, bool) {
	module := m.Module(key.ShardID.VChannel)
	if module == nil {
		return nil, false
	}
	return module.QueryReadRuntime(key)
}
