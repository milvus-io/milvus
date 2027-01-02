package recovery

import (
	"context"
	"math"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/idf"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/segment"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

const (
	componentRecoveryStorage = "recovery-storage"

	recoveryStorageStatePersistRecovering = "persist-recovering"
	recoveryStorageStateStreamRecovering  = "stream-recovering"
	recoveryStorageStateWorking           = "working"
)

// RecoverRecoveryStorage creates a new recovery storage.
func RecoverRecoveryStorage(
	ctx context.Context,
	recoveryStreamBuilder RecoveryStreamBuilder,
	cp *utility.WALCheckpoint,
	lastTimeTickMessage message.ImmutableMessage,
	opts ...RecoveryStorageOption,
) (RecoveryStorage, *RecoverySnapshot, error) {
	if cp == nil {
		cp = InitialCheckpointFromBarrier(lastTimeTickMessage)
	}
	rs := newRecoveryStorage(recoveryStreamBuilder.Channel(), cp, opts...)
	if err := rs.recoverRecoveryInfoFromMeta(ctx, recoveryStreamBuilder.Channel()); err != nil {
		rs.closeRecoveryResources()
		rs.Logger().Warn(context.TODO(), "recovery storage failed", mlog.Err(err))
		return nil, nil, err
	}
	return rs.activate(ctx, recoveryStreamBuilder, lastTimeTickMessage)
}

func (rs *recoveryStorageImpl) activate(ctx context.Context, recoveryStreamBuilder RecoveryStreamBuilder, lastTimeTickMessage message.ImmutableMessage) (RecoveryStorage, *RecoverySnapshot, error) {
	snapshot, err := rs.runBoundedRecovery(ctx, recoveryStreamBuilder, lastTimeTickMessage)
	if err != nil {
		rs.Logger().Warn(context.TODO(), "recovery storage failed", mlog.Err(err))
		// The recovery modules are already started at this point; release them
		// so no goroutine or scheduler keeps a half-built store alive. The full
		// Close() cannot be used: the background task has not started yet, so
		// BlockUntilFinish would never return.
		rs.closeRecoveryResources()
		return nil, nil, err
	}
	if rs.recoveryComplete != nil {
		rs.recoveryComplete(snapshot)
	}
	rs.setStaging(false)
	// Register recovered QueryView references before background cleanup can
	// advance the segment-version floor or reclaim their bootstrap resources.
	if rs.recoverQueryViews != nil {
		rs.detachWriterQueries = rs.recoverQueryViews(rs.vchannelManager)
	}
	// recovery storage start work.
	rs.metrics.ObserveStateChange(recoveryStorageStateWorking)
	rs.SetLogger(resource.Resource().Logger().With(
		mlog.Int64("nodeID", paramtable.GetNodeID()),
		mlog.FieldComponent(componentRecoveryStorage),
		mlog.String("channel", recoveryStreamBuilder.Channel().String()),
		mlog.String("state", recoveryStorageStateWorking)))
	rs.truncator = recoveryStreamBuilder.RWWALImpls()
	go rs.backgroundTask()
	rs.startAckTracker()
	rs.startSummaryWorkers()
	rs.startLiveScanner()
	if rs.firstCheckpoint != nil {
		if snapshot != nil && snapshot.RecoveryBarrier != nil && snapshot.RecoveryBarrier.TimeTick() > 0 {
			through := snapshot.RecoveryBarrier.TimeTick()
			rs.vchannelManager.RequestPersistAllThrough(through)
			if rs.summaryManager != nil {
				rs.summaryManager.RequestFlushThrough(through)
			}
			rs.notifyPersist()
		}
		select {
		case err = <-rs.firstCheckpoint:
		case <-ctx.Done():
			err = ctx.Err()
		case <-rs.backgroundTaskNotifier.FinishChan():
			err = merr.WrapErrServiceUnavailableMsg("writer stopped before publishing its first recovery checkpoint")
		}
		if err != nil {
			rs.Close()
			return nil, nil, err
		}
	}
	return rs, snapshot, nil
}

type RecoveryStorageOption func(*recoveryStorageImpl)

// WithQueryRetention lets a replica writer reclaim metadata against the query
// references owned by its read side. The writer never closes those resources.
func WithQueryRetention(retention vchannel.QueryRetention) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.queryRetention = retention }
}

// WithRecoveryComplete installs the live WAL only after bounded replay succeeds,
// before starting persistence, truncation or live consumption.
func WithRecoveryComplete(complete func(*RecoverySnapshot)) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.recoveryComplete = complete }
}

// WithQueryViewRecovery installs query references at the startup barrier, before
// background persistence and cleanup begin. The callback must not block on I/O.
func WithQueryViewRecovery(recoverViews func(*vchannel.PChannelRecoveryManager) func()) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.recoverQueryViews = recoverViews }
}

func WithNodeScheduler(scheduler nodescheduler.Scheduler) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) {
		r.nodeScheduler = scheduler
	}
}

// WithWriterPersistence gates external side effects during cooperative handoff.
func WithWriterPersistence(gate *replica.PersistenceAdmission) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.persistence = gate }
}

func WithReplicaCleanup(publisher *replica.Publisher, buffer *replica.Buffer) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) {
		r.cleanupFloor = func() (int64, uint64) {
			local, _ := buffer.Floor()
			return publisher.CleanupFloor(local)
		}
		r.cleanupChanged = publisher.CleanupChanged()
	}
}

func WithWriterCatalog(c metastore.StreamingNodeCataLog) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.writerCatalog = c }
}

func WithFrozenSnapshot(snapshot *FrozenSnapshot) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.frozen = snapshot }
}

// WithPublishedCheckpoint observes durable global progress after the catalog commit.
func WithPublishedCheckpoint(publish func(*utility.WALCheckpoint)) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.publishedCheckpoint = publish }
}

// WithConsumedThrough releases WAB messages after complete ordered observation.
func WithConsumedThrough(release func(uint64)) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) { r.consumedThrough = release }
}

func WithRecoveryTailRateLimiter(rateLimiter RecoveryTailRateLimiter) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) {
		r.recoveryTailRateLimiter = rateLimiter
	}
}

// WithRecoveryFatalHandler reports a terminal persistence failure to the WAL
// owner. The handler must not synchronously close recovery storage.
func WithRecoveryFatalHandler(onFatal func(error)) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) {
		r.onFatal = onFatal
	}
}

// WithBackfillScannerOpener supplies an independent read-only ordered WAL
// scanner opener for primary-key-index backfill prewarm.
// When applied during FrozenSnapshot.Recover after Stage already initialized
// r.pkindex, propagate the opener into r.pkindex so backfill prewarm remains
// available after PChannel failover or StreamingNode restart.
func WithBackfillScannerOpener(opener func(ctx context.Context, vchannel string, startFrom message.MessageID) (snpkindex.BackfillScanner, error)) RecoveryStorageOption {
	return func(r *recoveryStorageImpl) {
		r.openBackfillScanner = opener
		if r.pkindex != nil {
			r.pkindex.SetOpenBackfillScanner(opener)
		}
	}
}

// InitialCheckpointFromBarrier establishes the first position of a new PChannel.
func InitialCheckpointFromBarrier(lastTimeTickMessage message.ImmutableMessage) *utility.WALCheckpoint {
	return &utility.WALCheckpoint{
		MessageID: lastTimeTickMessage.LastConfirmedMessageID(),
		TimeTick:  lastTimeTickMessage.TimeTick(),
		Magic:     utility.RecoveryMagicRecoveryStorageV2,
	}
}

// newRecoveryStorage creates a new recovery storage.
func newRecoveryStorage(channel types.PChannelInfo, cp *utility.WALCheckpoint, opts ...RecoveryStorageOption) *recoveryStorageImpl {
	cfg := newConfig()
	metrics := newRecoveryStorageMetrics(channel)
	rs := &recoveryStorageImpl{
		backgroundTaskNotifier: syncutil.NewAsyncTaskNotifier[struct{}](),
		cfg:                    cfg,
		mu:                     sync.Mutex{},
		currentClusterID:       paramtable.Get().CommonCfg.ClusterPrefix.GetValue(),
		channel:                channel,
		dirtyCounter:           0,
		persistNotifier:        make(chan struct{}, 1),
		metrics:                metrics,
		pendingActivationHolds: make(map[string]pendingActivationHold),
	}
	if cp != nil {
		rs.installCheckpoint(cp)
	}
	// Restore the latest control state and its own replay boundary, which may
	// be ahead of the global WAL checkpoint (see utility.WALCheckpoint).
	rs.installPChannelControl(utility.PChannelControlFromCheckpoint(cp))
	for _, opt := range opts {
		opt(rs)
	}
	if cp != nil && (cp.Magic == utility.RecoveryMagicStreamingInitialized || isLegacyReplayStart(cp)) {
		// A migrating writer admits appends only after normal persistence
		// commits its first real prefix. Surface asynchronous failures to Open.
		rs.firstCheckpoint = make(chan error, 1)
		onFatal := rs.onFatal
		rs.onFatal = func(err error) {
			select {
			case rs.firstCheckpoint <- err:
			default:
			}
			if onFatal != nil {
				onFatal(err)
			}
		}
	}
	rs.tailController = newRecoveryTailController(cfg, rs.recoveryTailRateLimiter, metrics)
	rs.refreshRecoveryTail()
	if rs.nodeScheduler == nil {
		rs.nodeScheduler = nodescheduler.Get()
	}
	rs.taskScheduler = newScopedTaskScheduler(rs.nodeScheduler)
	rs.flushBarrier = &moduleapi.FlushBarrier{}
	rs.broadcastAck = newBroadcastAckModule(moduleapi.Runtime{
		Notifier:     rs,
		FlushBarrier: rs.flushBarrier,
	})
	rs.setPersistenceAdmission(rs.persistence)
	return rs
}

func (rs *recoveryStorageImpl) setStaging(staging bool) {
	rs.taskScheduler.staging.Store(staging)
	rs.broadcastAck.setStaging(staging)
}

func (rs *recoveryStorageImpl) setPersistenceAdmission(admission *replica.PersistenceAdmission) {
	rs.taskScheduler.admission = admission
	rs.broadcastAck.setAdmission(admission)
}

// recoveryStorageImpl is a component that manages the recovery info for the streaming service.
// It will consume the message from the wal, consume the message in wal, and update the checkpoint for it.
type recoveryStorageImpl struct {
	writerCatalog           metastore.StreamingNodeCataLog
	frozen                  *FrozenSnapshot
	persistence             *replica.PersistenceAdmission
	queryRetention          vchannel.QueryRetention
	detachWriterQueries     func()
	publishedCheckpoint     func(*utility.WALCheckpoint)
	firstCheckpoint         chan error
	cleanupFloor            func() (int64, uint64)
	cleanupChanged          <-chan struct{}
	rejectedCleanupRevision int64
	consumedThrough         func(uint64)
	flushBarrier            *moduleapi.FlushBarrier
	mlog.Binder
	backgroundTaskNotifier  *syncutil.AsyncTaskNotifier[struct{}]
	cfg                     *config
	mu                      sync.Mutex
	currentClusterID        string
	channel                 types.PChannelInfo
	checkpoint              *WALCheckpoint
	pchannelControl         *streamingpb.PChannelRecoveryControlMeta
	ackTracker              *messageack.Tracker
	tailController          *recoveryTailController
	recoveryTailRateLimiter RecoveryTailRateLimiter
	broadcastAck            *broadcastAckModule
	recoverQueryViews       func(*vchannel.PChannelRecoveryManager) func()
	vchannelManager         *vchannel.PChannelRecoveryManager
	summaryManager          *walsummary.Manager
	// pkindex is the recovery module of the primary key index of the pchannel,
	// nil when the node has no index manager. RecoveryStorage owns it: it
	// creates it in initRecoveryModules, feeds it every persisted message,
	// starts its installs and handover driver in Run at the barrier, and closes
	// it in closeRecoveryResources.
	pkindex             *snpkindex.Recovery
	openBackfillScanner func(ctx context.Context, vchannel string, startFrom message.MessageID) (snpkindex.BackfillScanner, error)
	// currentDispatch holds the RetainedImmutableMessage currently being
	// observed inside observeModulesMessage under r.mu so pkindex activation
	// callbacks can clone durability holds on ActivatePKIndex. Cleared via defer.
	currentDispatch message.RetainedImmutableMessage
	// pendingActivationMu guards pendingActivationHolds. Lock order:
	// r.mu -> pkindex.Recovery.mu -> pendingActivationMu. Never acquire r.mu or
	// vchannel locks or call handle.Release() while holding pendingActivationMu.
	pendingActivationMu    sync.Mutex
	pendingActivationHolds map[string]pendingActivationHold
	nodeScheduler          nodescheduler.Scheduler
	taskScheduler          *scopedTaskScheduler
	dirtyCounter           int // records the message count since last persist snapshot.
	// used to trigger the recovery persist operation.
	onFatal                func(error)
	persistNotifier        chan struct{}
	truncator              walimpls.WALImpls
	metrics                *recoveryMetrics
	pendingPersistSnapshot *dirtyPersistSnapshot
	scannerWG              sync.WaitGroup
	recoveryStream         RecoveryStream
	recoveryComplete       func(*RecoverySnapshot)
	ackTrackerWG           sync.WaitGroup
	summaryWG              sync.WaitGroup
	// pendingSalvageCheckpoint holds the salvage checkpoint captured during force promote.
	// Set under r.mu; consumed and persisted by the background task to avoid holding the lock.
	pendingSalvageCheckpoint *utility.ReplicateCheckpoint
}

type pendingActivationHold struct {
	indexID    int64
	activateTT uint64
	handle     message.RetainedImmutableMessage
}

func (r *recoveryStorageImpl) storePendingActivationHold(
	vchannel string,
	indexID int64,
	activateTT uint64,
	hold message.RetainedImmutableMessage,
) {
	if hold == nil {
		return
	}
	var replaced message.RetainedImmutableMessage
	r.pendingActivationMu.Lock()
	if prev, ok := r.pendingActivationHolds[vchannel]; ok {
		replaced = prev.handle
	}
	r.pendingActivationHolds[vchannel] = pendingActivationHold{
		indexID:    indexID,
		activateTT: activateTT,
		handle:     hold.Clone(),
	}
	r.pendingActivationMu.Unlock()
	if replaced != nil {
		replaced.Release()
	}
}

func (r *recoveryStorageImpl) takePendingActivationHold(
	vchannel string,
	indexID int64,
	activateTT uint64,
) message.RetainedImmutableMessage {
	r.pendingActivationMu.Lock()
	defer r.pendingActivationMu.Unlock()
	cur, ok := r.pendingActivationHolds[vchannel]
	if !ok {
		return nil
	}
	if (indexID != 0 && cur.indexID != indexID) || (activateTT != 0 && cur.activateTT != activateTT) {
		return nil
	}
	delete(r.pendingActivationHolds, vchannel)
	return cur.handle
}

func (r *recoveryStorageImpl) installCheckpoint(checkpoint *WALCheckpoint) {
	if checkpoint == nil {
		checkpoint = &WALCheckpoint{}
	}
	r.checkpoint = checkpoint.Clone()
	if r.metrics != nil {
		r.metrics.ObserveObservedTimeTick(checkpoint.TimeTick)
		r.metrics.ObServeInMemMetrics(checkpoint.TimeTick)
		r.metrics.ObServePersistedMetrics(checkpoint.TimeTick)
	}
	point := utility.WALCheckpoint{
		MessageID: checkpoint.MessageID,
		TimeTick:  checkpoint.TimeTick,
		Magic:     checkpoint.Magic,
	}
	var tracker *messageack.Tracker
	tracker = messageack.NewTracker(point, func(utility.WALCheckpoint) {
		observed, completed, count, lastMessageAt := tracker.LogicalState()
		if r.tailController != nil {
			r.tailController.UpdateTrackerFrontiers(observed, completed, count, lastMessageAt)
		}
		r.notifyPersist()
	}, r.vchannelManager)
	r.ackTracker = tracker
	if r.tailController != nil {
		r.tailController.Reset()
	}
	r.refreshRecoveryTail()
}

func (r *recoveryStorageImpl) installPChannelControl(control *streamingpb.PChannelRecoveryControlMeta) {
	if control == nil {
		control = &streamingpb.PChannelRecoveryControlMeta{}
	}
	r.pchannelControl = proto.Clone(control).(*streamingpb.PChannelRecoveryControlMeta)
}

func (r *recoveryStorageImpl) OldestDataVersion(vc string) (qviews.DataVersion, bool) {
	return r.queryRetention.OldestDataVersion(vc)
}

func (r *recoveryStorageImpl) initRecoveryModules(
	ctx context.Context,
	vchannels map[string]*streamingpb.VChannelMeta,
	segments map[int64]*streamingpb.SegmentAssignmentMeta,
	summaryManager *walsummary.Manager,
) error {
	coord, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	if err != nil {
		return err
	}
	// An incoming writer may have cached IDs below the previous owner's logs.
	// Drop that range once, after loading the durable prefix and before any
	// recovered V2 segment can flush. Older releases still sort V2 files by ID.
	for _, segment := range segments {
		if segment.GetStorageVersion() == storagecommon.StorageV2 && len(segment.GetPersistedStorage().GetBinlogs()) > 0 {
			resource.Resource().IDAllocator().Sync()
			break
		}
	}
	moduleRuntime := moduleapi.Runtime{
		Scheduler:    r.taskScheduler,
		Notifier:     r,
		FlushBarrier: r.flushBarrier,
	}
	l0Writer := l0materializer.NewSyncMaterializer(
		resource.Resource().ChunkManager(),
		idalloc.NewMAllocator(resource.Resource().IDAllocator()),
		syncmgr.BrokerMetaWriter(broker.NewCoordBroker(coord, paramtable.GetNodeID()), paramtable.GetNodeID(), retry.Attempts(1)),
	)
	// Establish the pre-Summary floor before constructing any L0 reader.
	if summaryManager != nil {
		summaryManager.InitLastAcked(r.checkpoint.TimeTick)
	}
	config := vchannel.PChannelManagerConfig{
		InitialObservedTimeTick: r.checkpoint.TimeTick,
		PChannel:                r.channel.Name,
		VChannelMetas:           vchannels,
		Segments:                segments,
		Runtime:                 moduleRuntime,
		Logger:                  r.Logger(),
		SegmentLifecycle:        segment.NewSegmentLifecycleWriter(coord, paramtable.GetNodeID()),
		SegmentPackWriter: segment.NewBulkPackWriter(
			resource.Resource().ChunkManager(),
			idalloc.NewMAllocator(resource.Resource().IDAllocator()),
			packed.CreateStorageConfig(),
		),
		SummaryManager: summaryManager,
		L0Materializer: l0Writer,
		OnFatal:        r.fatalHandler("L0 materialization stopped"),
		L0Policy:       liveL0Policy,
	}
	if r.queryRetention == nil {
		config.QueryRuntimeModuleBuilders = []queryresource.QueryRuntimeModuleBuilder{
			queryresource.NewGrowingRuntimeModuleBuilder(nil),
			queryresource.NewReadSchemaModuleBuilder(),
			idf.NewFutureProvider(resource.Resource().MixCoordClient(), idf.WithChunkManager(resource.Resource().ChunkManager())),
		}
		config.QueryScheduler = r.taskScheduler
		config.QueryStatsChunkManager = resource.Resource().ChunkManager()
		config.QueryViewLoadInfoProvider = queryresource.NewFutureLoadInfoProvider(resource.Resource().MixCoordClient())
	} else {
		// Staged modules outlive promotion. Resolve retention through the writer
		// so activation can include its newly created replica publisher.
		config.QueryRetention = r
	}
	manager, err := vchannel.NewPChannelRecoveryManager(config)
	if err != nil {
		return err
	}
	r.vchannelManager = manager
	r.summaryManager = summaryManager
	r.installCheckpoint(r.checkpoint)
	if mgr := resource.Resource().PKIndexManager(); mgr != nil {
		rec, err := snpkindex.Recover(ctx, mgr, snpkindex.RecoveryParam{
			PChannelConfig: snpkindex.PChannelConfig{
				PChannel: r.channel,
				Seed:     r.checkpoint.TimeTick,
				OnFatal:  r.fatalHandler("primary key index stopped"),
				VChannelState: func(vch string) (snpkindex.VChannelState, bool) {
					st, ok := r.vchannelManager.PKIndexState(vch)
					if !ok {
						return snpkindex.VChannelState{}, false
					}
					return snpkindex.VChannelState{
						EverWritten:                st.EverWritten,
						PKIndex:                    st.PKIndex,
						Schema:                     st.Schema,
						VChannelCheckpointTimeTick: st.VChannelCheckpointTimeTick,
					}, true
				},
			},
			Metas:               vchannels,
			Sched:               r.nodeScheduler,
			Tail:                r.pkindexTailLocked,
			OpenBackfillScanner: r.openBackfillScanner,
			ApplyActivateOutcome: func(vchannel string, indexID int64, activateTT uint64, activateNow, deferredSecondary bool, failReason string) {
				if activateNow {
					// Keep VChannelMeta in BACKFILLING and hold ActivatePKIndex's
					// RetainedImmutableMessage until the first post-activation
					// handover commits a manifest covering activateTT and
					// WALCheckpoint, after which MarkBackfillActivated flips
					// VChannelMeta to ACTIVE and persists it before ACK.
					r.storePendingActivationHold(vchannel, indexID, activateTT, r.currentDispatch)
					return
				}
				if r.vchannelManager.ApplyActivatePKIndexOutcomeWithHold(
					vchannel, indexID, activateTT, false, deferredSecondary, failReason, r.currentDispatch,
				) {
					r.notifyPersist()
				}
			},
			MarkBackfillActivated: func(vchannel string, indexID int64, activateTT uint64) {
				hold := r.takePendingActivationHold(vchannel, indexID, activateTT)
				changed := r.vchannelManager.MarkBackfillActivatedWithHold(vchannel, indexID, activateTT, hold)
				if hold != nil {
					hold.Release()
				}
				if changed {
					r.notifyPersist()
				}
			},
			OnBackfillActivationAborted: func(vchannel string, indexID int64) {
				if hold := r.takePendingActivationHold(vchannel, indexID, 0); hold != nil {
					hold.Release()
				}
			},
		})
		if err != nil {
			return merr.Wrap(err, "recover the primary key index")
		}
		r.pkindex = rec
	} else if err := checkNoActivePKIndexWhenManagerNil(vchannels); err != nil {
		return err
	}
	return nil
}

// checkNoActivePKIndexWhenManagerNil fails WAL open when PKIndexManager is nil
// while any non-dropped vchannel still carries an active KV primary key index,
// preventing silent deduplication bypass and WAL checkpoint advancement past
// uncommitted index writes.
func checkNoActivePKIndexWhenManagerNil(vchannels map[string]*streamingpb.VChannelMeta) error {
	for _, vch := range vchannels {
		if vch.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_DROPPED {
			continue
		}
		if pkIdx := vch.GetCollectionInfo().GetPkIndex(); pkIdx != nil {
			return merr.WrapErrServiceInternalMsg(
				"primary key index manager is nil while vchannel %s has active primary key index %d",
				vch.GetVchannel(), pkIdx.GetIndexId(),
			)
		}
	}
	return nil
}

// pkindexTailLocked reports the WAL tail to the primary key index at a
// persisted TimeTick. The observe calls it while holding r.mu, so it reads
// the tail controller and the ack tracker (which have their own locks) and
// never calls Metrics.
func (r *recoveryStorageImpl) pkindexTailLocked() snpkindex.WALTailSnapshot {
	tail := snpkindex.WALTailSnapshot{}
	if r.tailController != nil {
		tail.Bytes = r.tailController.Snapshot().RecoveryTail
	}
	if r.ackTracker != nil {
		tail.CompletedTimeTick = r.ackTracker.CompletedPoint().TimeTick
	}
	return tail
}

// fatalHandler returns the fatal handler of a module: it forwards the error to
// the WAL owner with what, unless the storage is already closing.
func (r *recoveryStorageImpl) fatalHandler(what string) func(error) {
	return func(err error) {
		if r.backgroundTaskNotifier.Context().Err() == nil && r.onFatal != nil {
			r.onFatal(merr.Wrap(err, what))
		}
	}
}

func liveL0MaxBytes() uint64 {
	return uint64(max(0, paramtable.Get().StreamingCfg.FlushL0MaxSize.GetAsSize()))
}

func liveL0Policy() l0materializer.Policy {
	cfg := &paramtable.Get().StreamingCfg
	return l0materializer.Policy{
		MaxRows:           uint64(max(0, cfg.FlushL0MaxRowNum.GetAsInt64())),
		MaxBytes:          liveL0MaxBytes(),
		MaxIdleTime:       cfg.FlushL0MaxIdleTime.GetAsDurationByParse(),
		MinRowNumFromIdle: uint64(max(0, cfg.FlushL0MinRowNumFromIdle.GetAsInt64())),
	}
}

// newSummaryManager creates the pchannel-scoped WALSummary manager and wires
// it to the recovery runtime.
func (r *recoveryStorageImpl) newSummaryManager(runtime moduleapi.Runtime) (*walsummary.Manager, error) {
	retentionBytes, err := parseSummaryRetentionBytes(paramtable.Get().StreamingCfg.SummaryMaxRetentionBytes.GetValue())
	if err != nil {
		return nil, err
	}
	return walsummary.NewManager(walsummary.ManagerConfig{
		PChannel: r.channel.Name,
		Term:     r.channel.Term,
		Store: walsummary.NewStore(
			resource.Resource().ChunkManager(),
			r.channel.Name,
			r.channel.Term,
		),
		Runtime:                runtime,
		FlushMaxBytesFunc:      liveL0MaxBytes,
		CacheMaxBytes:          uint64(max(0, paramtable.Get().StreamingCfg.SummaryCacheBytesPerPChannel.GetAsSize())),
		MaxRetentionBytes:      retentionBytes,
		MaxRetentionDuration:   max(0, paramtable.Get().StreamingCfg.SummaryMaxRetentionDuration.GetAsDurationByParse()),
		GCInterval:             paramtable.Get().StreamingCfg.SummaryGCIntervalDuration.GetAsDurationByParse(),
		OrphanGCInterval:       paramtable.Get().StreamingCfg.SummaryOrphanGCIntervalDuration.GetAsDurationByParse(),
		IdempotencyRetention:   idempotencyview.LoadRetentionConfig(),
		FetchDataViewRetention: r.fetchDataViewRetention,
		EvaluateMaterialization: func(vc string, now time.Time) {
			if r.vchannelManager != nil {
				r.vchannelManager.EvaluateL0Policy(vc, now)
			}
		},
		RequestMaterialization: func(vc string, through uint64) {
			if r.vchannelManager != nil {
				r.vchannelManager.RequestL0BacklogThrough(vc, through)
			}
		},
		Logger:  r.Logger(),
		OnFatal: r.fatalHandler("WAL summary persistence stopped"),
	}), nil
}

func (r *recoveryStorageImpl) NotifyModuleUpdated(moduleapi.ModuleName) {
	r.notifyPersist()
}

// Metrics gets the metrics of the wal.
func (r *recoveryStorageImpl) Metrics() RecoveryMetrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	checkpoint := r.checkpoint
	if r.ackTracker != nil {
		completed := r.ackTracker.CompletedPoint()
		checkpoint = &completed
	}
	tail := recoveryTailSnapshot{}
	if r.tailController != nil {
		tail = r.tailController.Snapshot()
	}
	return RecoveryMetrics{
		RecoveryTimeTick:  checkpoint.TimeTick,
		RecoveryTailBytes: tail.RecoveryTail,
		BlockingBytes:     tail.Blocking,
		PublishLagBytes:   tail.PublishLag,
	}
}

func (r *recoveryStorageImpl) VChannelManager() *vchannel.PChannelRecoveryManager {
	return r.vchannelManager
}

func (r *recoveryStorageImpl) PKIndex() *snpkindex.Recovery {
	return r.pkindex
}

// Close closes the recovery storage and wait the background task stop.
func (r *recoveryStorageImpl) Close() {
	r.backgroundTaskNotifier.Cancel()
	r.backgroundTaskNotifier.BlockUntilFinish()
	r.scannerWG.Wait()
	r.ackTrackerWG.Wait()
	r.summaryWG.Wait()
	r.closeRecoveryResources()
}

// closeRecoveryResources releases the goroutines and schedulers started during
// recovery. It is shared by Close (after the background task finished) and by
// the failed-recovery path (where the background task never started, so
// BlockUntilFinish must not be called).
func (r *recoveryStorageImpl) closeRecoveryResources() {
	if r.recoveryStream != nil {
		r.recoveryStream.Close()
	}
	if r.broadcastAck != nil {
		r.broadcastAck.Close()
	}
	if r.detachWriterQueries != nil {
		r.detachWriterQueries()
	}
	if r.vchannelManager != nil {
		r.vchannelManager.Close()
	}
	if r.pkindex != nil {
		r.pkindex.Close(context.TODO())
	}
	if r.taskScheduler != nil {
		r.taskScheduler.Close()
	}
	// Clear pending activation holds without releasing unpersisted handles so
	// shutdown never fake-completes an unpersisted ActivatePKIndex ACK.
	r.pendingActivationMu.Lock()
	clear(r.pendingActivationHolds)
	r.pendingActivationMu.Unlock()
	r.metrics.Close()
}

func (r *recoveryStorageImpl) startAckTracker() {
	if r.ackTracker == nil {
		return
	}
	r.ackTrackerWG.Add(1)
	go func() {
		defer r.ackTrackerWG.Done()
		var shouldFlush func() bool
		if r.tailController != nil {
			shouldFlush = r.tailController.ShouldFlush
		}
		r.ackTracker.Run(r.backgroundTaskNotifier.Context(), r.cfg.ackStallTimeout, shouldFlush)
	}()
}

func (r *recoveryStorageImpl) startSummaryWorkers() {
	if r.summaryManager == nil {
		return
	}
	r.summaryWG.Add(2)
	go func() {
		defer r.summaryWG.Done()
		r.summaryManager.RunGC(r.backgroundTaskNotifier.Context())
	}()
	go func() {
		defer r.summaryWG.Done()
		pressureTarget := func() uint64 {
			if r.ackTracker == nil || r.tailController == nil || !r.tailController.ShouldFlush() {
				return 0
			}
			return r.ackTracker.CompletedPoint().TimeTick
		}
		maxAge := max(0, paramtable.Get().StreamingCfg.SummaryMaxRetentionDuration.GetAsDurationByParse())
		r.summaryManager.Run(r.backgroundTaskNotifier.Context(), maxAge, pressureTarget)
	}()
}

// notifyPersist notifies a persist operation.
func (r *recoveryStorageImpl) notifyPersist() {
	select {
	case r.persistNotifier <- struct{}{}:
	default:
	}
}

// consumeDirtySnapshot consumes the dirty state and returns a snapshot to persist.
// A snapshot is always a consistent state (fully consume a message or a txn message) of the recovery storage.
func (r *recoveryStorageImpl) consumeDirtySnapshot() *dirtyPersistSnapshot {
	r.mu.Lock()
	if r.checkpoint == nil {
		r.installCheckpoint(nil)
	}
	if r.pchannelControl == nil {
		r.installPChannelControl(nil)
	}
	var checkpoint *WALCheckpoint
	if r.checkpoint != nil {
		checkpoint = r.checkpoint.Clone()
	}
	summaryThrough := uint64(math.MaxUint64)
	if r.summaryManager != nil {
		summaryThrough = r.summaryManager.LastAcked()
	}
	if r.pkindex != nil {
		// The index holds the checkpoint at the oldest write it did not commit.
		summaryThrough = min(summaryThrough, r.pkindex.LastAcked())
	}
	completedPoint, completedLogicalOffset, completedMessageCount := r.ackTracker.CheckpointThroughWithCount(summaryThrough)

	if checkpoint != nil && !shouldAdvanceConsumePoint(*checkpoint, completedPoint) {
		completedPoint = *checkpoint.Clone()
		if r.tailController != nil {
			published := r.tailController.Snapshot()
			completedLogicalOffset = published.PublishedOffset
			completedMessageCount = published.PublishedMessages
		}
	}
	frozenCheckpoint := &WALCheckpoint{
		MessageID: completedPoint.MessageID,
		TimeTick:  completedPoint.TimeTick,
		Magic:     r.checkpoint.Magic,
		Term:      r.channel.Term,
	}
	// Freeze the latest control state with its own applied frontier. Its
	// derived salvage metadata is saved before this checkpoint becomes visible.
	frozenCheckpoint.ApplyControl(r.pchannelControl)
	checkpointDirty := checkpoint == nil ||
		!consumeCheckpointEqual(checkpoint, frozenCheckpoint)
	migrating := isLegacyReplayStart(checkpoint)
	if migrating && frozenCheckpoint.TimeTick == 0 {
		checkpointDirty = false
	}
	salvageCP := r.pendingSalvageCheckpoint
	r.pendingSalvageCheckpoint = nil
	r.dirtyCounter = 0
	r.mu.Unlock()

	moduleSnapshots := make([]moduleapi.DirtySnapshot, 0)
	if r.vchannelManager != nil {
		if r.cleanupFloor == nil {
			cleanup := r.cleanupContext(checkpoint)
			moduleSnapshots = append(moduleSnapshots, r.vchannelManager.ConsumeCleanupSnapshots(cleanup)...)
		}
		moduleSnapshots = append(moduleSnapshots, r.vchannelManager.ConsumeDirtySnapshots()...)
	}
	if !checkpointDirty && salvageCP == nil && len(moduleSnapshots) == 0 {
		return nil
	}
	return &dirtyPersistSnapshot{
		Checkpoint:             frozenCheckpoint,
		LogicalEndOffset:       completedLogicalOffset,
		LogicalEndMessageCount: completedMessageCount,
		CheckpointDirty:        checkpointDirty,
		FinishLegacyMigration:  migrating && checkpointDirty,
		SalvageCheckpoint:      salvageCP,
		ModuleDirtySnaps:       moduleSnapshots,
	}
}

// A migrated writer uses the inclusive seek privately until normal replay
// confirms a prefix. All published v2 checkpoints have a positive TimeTick.
func isLegacyReplayStart(cp *WALCheckpoint) bool {
	return cp.Magic == utility.RecoveryMagicRecoveryStorageV2 && cp.TimeTick == 0
}

func consumeCheckpointEqual(left, right *utility.WALCheckpoint) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	if left.TimeTick != right.TimeTick {
		return false
	}
	if left.Magic != right.Magic {
		return false
	}
	// A frontier below the global position covers no additional replay work.
	// Treat its normalization during recovery (including old checkpoints) as
	// equivalent, but persist any control-only advancement beyond that floor.
	if max(left.TimeTick, left.ControlCheckpointTimeTick) != max(right.TimeTick, right.ControlCheckpointTimeTick) {
		return false
	}
	if !proto.Equal(left.ReplicateConfig, right.ReplicateConfig) ||
		!proto.Equal(left.ReplicateCheckpoint, right.ReplicateCheckpoint) {
		return false
	}
	if left.MessageID == nil || right.MessageID == nil {
		return left.MessageID == nil && right.MessageID == nil
	}
	return left.MessageID.EQ(right.MessageID)
}

func shouldAdvanceConsumePoint(current, next utility.WALCheckpoint) bool {
	if next.TimeTick != current.TimeTick {
		return next.TimeTick > current.TimeTick
	}
	if current.MessageID == nil {
		return next.MessageID != nil
	}
	return next.MessageID != nil && current.MessageID.LT(next.MessageID)
}

// observeMessage observes a message and update the recovery storage.
func (r *recoveryStorageImpl) observeMessage(ctx context.Context, msg message.ImmutableMessage) (err error) {
	// after is the work of the message that waits, see observeModulesMessage.
	// It runs after r.mu is released, on this goroutine, so the next message
	// is observed after it.
	var after func(context.Context)
	defer func() {
		if after != nil {
			after(ctx)
		}
	}()
	r.mu.Lock()
	defer r.mu.Unlock()
	// Scoped query progress follows the ordered prefix. Only persisted
	// confirmations enter the recovery tracker and dirty a snapshot.
	defer func() {
		if err != nil {
			return
		}
		r.observeQueryBarriers(ctx, msg)
		if r.consumedThrough != nil && (message.IsTimeTickConfirmBarrier(msg)) {
			r.consumedThrough(msg.TimeTick())
		}
	}()
	if !msg.IsPersisted() {
		if r.pkindex != nil && message.IsTimeTickConfirmBarrier(msg) {
			r.pkindex.ObserveVolatileTimeTick(msg.TimeTick())
		}
		return nil
	}
	owner := r.ackTracker.Track(msg)
	if message.IsAckBarrier(msg) {
		if msg.IsPChannelLevel() {
			r.flushBarrier.BlockPChannelAfter(msg.TimeTick(), msg.TimeTick())
		} else if !funcutil.IsControlChannel(msg.VChannel()) {
			r.flushBarrier.BlockAfter(msg.VChannel(), msg.TimeTick(), msg.TimeTick())
		}
	}
	r.refreshRecoveryTail()
	r.metrics.ObserveObservedTimeTick(msg.TimeTick())
	dispatch := owner.Clone()
	after, err = r.observeModulesMessage(ctx, dispatch)
	dispatch.Release()
	if err != nil {
		owner.Release()
		return err
	}
	r.updatePChannelControl(msg)
	r.broadcastAck.Accept(owner, r.broadcastAckExtraLocked(msg))
	completed := r.ackTracker.CompletedPoint()
	r.metrics.ObServeInMemMetrics(completed.TimeTick)

	r.dirtyCounter++
	if r.dirtyCounter > r.cfg.maxDirtyMessages {
		r.notifyPersist()
	}
	return nil
}

func (r *recoveryStorageImpl) refreshRecoveryTail() {
	if r.ackTracker == nil || r.tailController == nil {
		return
	}
	observed, completed, count, lastMessageAt := r.ackTracker.LogicalState()
	r.tailController.UpdateTrackerFrontiers(observed, completed, count, lastMessageAt)
}

// observeModulesMessage passes the message to the recovery modules. It returns
// the work of the message that waits and must run after r.mu is released, nil
// when there is none: the close of the primary key index of a dropped
// collection.
func (r *recoveryStorageImpl) observeModulesMessage(
	ctx context.Context,
	retained message.RetainedImmutableMessage,
) (func(context.Context), error) {
	if r.vchannelManager == nil {
		panic("recovery modules are not initialized")
	}
	r.currentDispatch = retained
	defer func() {
		r.currentDispatch = nil
	}()
	// Publish Summary records and complete coverage before VChannel tasks
	// can request the new materialization boundary.
	msg := retained.Message()
	if r.summaryManager != nil {
		if err := r.summaryManager.ObserveForRecovery(ctx, msg); err != nil {
			if ctx.Err() == nil {
				retained.IntoPoisoned()
			}
			return nil, merr.Wrap(err, "observe WAL summary")
		}
	}
	// Ordinary confirmations are PChannel recovery progress, not VChannel
	// resource events. Keep Tracker/Summary/PKIndex coverage without a
	// shard-wide fanout.
	if msg.MessageType() == message.MessageTypeTimeTick {
		r.vchannelManager.ObserveProgress(msg.TimeTick())
		if r.pkindex != nil {
			return r.pkindex.ObserveMessage(ctx, msg), nil
		}
		return nil, nil
	}
	// Old WALs may contain empty transactions. They have no resource or query
	// effects, but their Summary/AckTracker progress must still be consumed.
	if msg.MessageType() == message.MessageTypeTxn && message.AsImmutableTxnMessage(msg).Size() == 0 {
		r.vchannelManager.ObserveProgress(msg.TimeTick())
		return nil, nil
	}
	// RecoveryBarrier and persisted MVCCBarrier still retain their complete-prefix
	// effects. The extra scoped query-plan progress is dispatched separately.
	if err := r.vchannelManager.ObserveMessage(ctx, retained); err != nil {
		return nil, err
	}
	if r.pkindex != nil {
		if msg.MessageType() == message.MessageTypePreparePKIndexBackfill && !funcutil.IsControlChannel(msg.VChannel()) {
			if r.vchannelManager.ObservePreparePKIndexBackfill(message.MustAsImmutablePreparePKIndexBackfillMessageV2(msg)) {
				r.notifyPersist()
			}
		}
		// Before and after the barrier: the index applies live messages
		// through the same call as startup replay.
		return r.pkindex.ObserveMessage(ctx, msg), nil
	}
	return nil, nil
}

// startLiveScanner continues the same stream after its startup barrier.
func (r *recoveryStorageImpl) startLiveScanner() {
	rs := r.recoveryStream
	r.scannerWG.Add(1)
	go func() {
		defer r.scannerWG.Done()
		r.runLiveScanner(rs)
	}()
}

func (r *recoveryStorageImpl) runLiveScanner(rs RecoveryStream) {
	defer rs.Close()
	ctx := r.backgroundTaskNotifier.Context()
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-rs.Chan():
			if !ok {
				if err := rs.Error(); err != nil {
					r.Logger().Warn(context.TODO(), "wal recovery live scanner stopped with error", mlog.Err(err))
				}
				return
			}
			if err := r.observeMessage(ctx, msg); err != nil {
				if ctx.Err() == nil && r.onFatal != nil {
					r.onFatal(merr.Wrap(err, "WAL recovery dispatch stopped"))
				}
				return
			}
		}
	}
}

// updatePChannelControl applies pchannel-scoped recovery control effects. The
// global WAL checkpoint is bounded by AckTracker completion and Summary confirmation.
func (r *recoveryStorageImpl) updatePChannelControl(msg message.ImmutableMessage) {
	if r.pchannelControl == nil {
		r.installPChannelControl(nil)
	}
	if msg.TimeTick() <= r.pchannelControl.GetCheckpointTimeTick() {
		return
	}
	changed := false
	if msg.MessageType() == message.MessageTypeAlterReplicateConfig {
		cfg := message.MustAsImmutableAlterReplicateConfigMessageV2(msg)
		header := cfg.Header()

		// Check ignore field - if true, skip updating ReplicateConfig and ReplicateCheckpoint
		// This is used for incomplete switchover messages that should be ignored after force promote
		if header.Ignore {
			r.Logger().Info(context.TODO(), "AlterReplicateConfig message has ignore flag set, skipping checkpoint update",
				mlog.Bool("forcePromote", header.ForcePromote))
		} else {
			r.pchannelControl.ReplicateConfig = proto.Clone(header.ReplicateConfiguration).(*commonpb.ReplicateConfiguration)
			changed = true
			clusterRole := replicateutil.MustNewConfigHelper(r.currentClusterID, header.ReplicateConfiguration).GetCurrentCluster()
			switch clusterRole.Role() {
			case replicateutil.RolePrimary:
				if header.GetForcePromote() && r.pchannelControl.ReplicateCheckpoint != nil {
					// Store for background task to persist; never call etcd while holding r.mu.
					r.pendingSalvageCheckpoint = utility.NewReplicateCheckpointFromProto(r.pchannelControl.ReplicateCheckpoint)
					r.notifyPersist()
				}
				r.pchannelControl.ReplicateCheckpoint = nil
			case replicateutil.RoleSecondary:
				// Update the replicate checkpoint if the cluster role is secondary.
				sourceClusterID := clusterRole.SourceCluster().GetClusterId()
				sourcePChannel := clusterRole.MustGetSourceChannel(r.channel.Name)
				if r.pchannelControl.ReplicateCheckpoint == nil || r.pchannelControl.ReplicateCheckpoint.GetClusterId() != sourceClusterID {
					r.pchannelControl.ReplicateCheckpoint = (&utility.ReplicateCheckpoint{
						ClusterID: sourceClusterID,
						PChannel:  sourcePChannel,
						MessageID: nil,
						TimeTick:  0,
					}).IntoProto()
					changed = true
				}
			}
		}
	}
	// update the replicate checkpoint.
	replicateHeader := msg.ReplicateHeader()
	if replicateHeader != nil && r.pchannelControl.ReplicateCheckpoint == nil {
		r.Logger().Warn(context.TODO(), "replicate checkpoint is nil when incoming replicate message", mlog.FieldMessage(msg))
	} else if replicateHeader != nil && replicateHeader.ClusterID != r.pchannelControl.ReplicateCheckpoint.GetClusterId() {
		r.Logger().Warn(context.TODO(), "replicate header cluster id mismatch",
			mlog.FieldMessage(msg),
			mlog.String("expected", r.pchannelControl.ReplicateCheckpoint.GetClusterId()),
			mlog.String("actual", replicateHeader.ClusterID))
	} else if replicateHeader != nil {
		r.pchannelControl.ReplicateCheckpoint.MessageId = message.MustMarshalMessageID(replicateHeader.LastConfirmedMessageID)
		r.pchannelControl.ReplicateCheckpoint.TimeTick = replicateHeader.TimeTick
		changed = true
	}
	if changed {
		r.pchannelControl.CheckpointTimeTick = msg.TimeTick()
	}
}

// GetCheckpoint returns the latest catalog-published recovery checkpoint.
func (r *recoveryStorageImpl) GetCheckpoint(_ context.Context) *WALCheckpoint {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.checkpoint == nil {
		return nil
	}
	return r.checkpoint.Clone()
}

func (r *recoveryStorageImpl) getCompletedCheckpoint() *WALCheckpoint {
	if r.ackTracker == nil {
		return nil
	}
	point := r.ackTracker.CompletedPoint()
	if point.MessageID == nil {
		return nil
	}
	return &WALCheckpoint{
		MessageID: point.MessageID,
		TimeTick:  point.TimeTick,
		Magic:     r.checkpoint.Magic,
		Term:      r.channel.Term,
	}
}

func (r *recoveryStorageImpl) cleanupContext(cp *WALCheckpoint) moduleapi.CleanupContext {
	var cleanup moduleapi.CleanupContext
	if cp != nil {
		cleanup.PhysicalTimeTick = cp.TimeTick
	}
	if r.summaryManager != nil {
		cleanup.SummaryRetired = r.summaryManager.CanCleanupVChannel
	}
	return cleanup
}
