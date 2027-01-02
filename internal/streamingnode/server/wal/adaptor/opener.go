package adaptor

import (
	"context"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/metastore"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate/replicates"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/autowalimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type replicaQueryRetention struct {
	local     vchannel.QueryRetention
	publisher *replica.Publisher
}

func (r replicaQueryRetention) OldestDataVersion(vc string) (qviews.DataVersion, bool) {
	oldest, ok := r.local.OldestDataVersion(vc)
	if pending, found := r.publisher.PendingSealVersion(vc); found && (!ok || oldest.GT(pending)) {
		return pending, true
	}
	return oldest, ok
}

var _ wal.Opener = (*openerAdaptorImpl)(nil)

// adaptImplsToOpener creates a new wal opener with opener impls.
// Test Only
// Deprecated: Use NewOpenerAdaptor instead.
func adaptImplsToOpener(basicOpener walimpls.OpenerImpls, interceptorBuilders []interceptors.InterceptorBuilder) wal.Opener {
	o := &openerAdaptorImpl{
		lifetime:            typeutil.NewLifetime(),
		openerCache:         make(map[message.WALName]walimpls.OpenerImpls),
		idAllocator:         typeutil.NewIDAllocator(),
		walInstances:        typeutil.NewConcurrentMap[int64, wal.WAL](),
		interceptorBuilders: interceptorBuilders,
	}
	o.openerCache[message.WALNameTest] = basicOpener
	o.SetLogger(resource.Resource().Logger().With(mlog.FieldComponent("wal-opener")))
	return o
}

// NewOpenerAdaptor creates a new dynamic wal opener that can open different MQ types at runtime.
// It doesn't bind to a specific walName at construction time, instead it selects the appropriate
// wal implementation based on the walName in OpenOption when Open() is called.
func NewOpenerAdaptor(builders []interceptors.InterceptorBuilder) wal.Opener {
	o := &openerAdaptorImpl{
		lifetime:            typeutil.NewLifetime(),
		openerCache:         make(map[message.WALName]walimpls.OpenerImpls),
		idAllocator:         typeutil.NewIDAllocator(),
		walInstances:        typeutil.NewConcurrentMap[int64, wal.WAL](),
		interceptorBuilders: builders,
	}
	o.SetLogger(resource.Resource().Logger().With(mlog.FieldComponent("wal-opener")))
	return o
}

// openerAdaptorImpl is the wrapper that adapts walimpls.OpenerImpls to wal.Opener.
// It supports opening different WALImpls dynamically at runtime.
type openerAdaptorImpl struct {
	mlog.Binder
	diskOnce   sync.Once
	diskBudget *replica.DiskBudget

	lifetime            *typeutil.Lifetime
	mu                  sync.Mutex                               // protects openerCache
	openerCache         map[message.WALName]walimpls.OpenerImpls // cache of opened walimpls.OpenerImpls, dynamically created based on walName
	idAllocator         *typeutil.IDAllocator
	walInstances        *typeutil.ConcurrentMap[int64, wal.WAL] // store all wal instances allocated by these allocator.
	interceptorBuilders []interceptors.InterceptorBuilder
}

// Open opens a wal instance for the channel.
func (o *openerAdaptorImpl) Open(ctx context.Context, opt *wal.OpenOption) (wal.WAL, error) {
	if !o.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("wal opener is on shutdown")
	}
	defer o.lifetime.Done()

	if opt.Channel.AccessMode == types.AccessModeRO && opt.Channel.WALReplicaID != 0 {
		return o.openReadReplica(ctx, opt.Channel)
	}

	// Determine which walName to use
	walName, err := o.determineWALName(ctx, opt)
	if err != nil {
		return nil, err
	}

	logger := mlog.With(mlog.String("channel", opt.Channel.String()), mlog.Stringer("walName", walName))

	// Get or create the underlying walimpls.OpenerImpls for this walName
	openerImpl, err := o.getOrCreateOpenerImpl(ctx, walName)
	if err != nil {
		logger.Warn(ctx, "get or create underlying wal impls opener failed", mlog.Err(err))
		return nil, err
	}

	// Open the underlying WAL implementation
	l, err := openerImpl.Open(ctx, &walimpls.OpenOption{
		Channel: opt.Channel,
	})
	if err != nil {
		logger.Warn(ctx, "open wal impls failed", mlog.Err(err))
		return nil, err
	}

	var wal wal.WAL
	switch opt.Channel.AccessMode {
	case types.AccessModeRW:
		wal, err = o.openWriter(ctx, l, opt, nil, nil, nil, nil)
	case types.AccessModeRO:
		wal, err = o.openROWAL(o.replicaReadBackend(l))
	default:
		panic("unknown access mode")
	}
	if err != nil {
		logger.Warn(ctx, "open wal failed", mlog.Err(err))
		return nil, err
	}
	logger.Info(ctx, "open wal done", mlog.Stringer("walName", walName), mlog.String("pchannel", opt.Channel.Name))
	return wal, nil
}

// backendOpener supplies physical handles to auto during recovery and live use.
func (o *openerAdaptorImpl) backendOpener(channel types.PChannelInfo) autowalimpls.OpenBackend {
	return func(ctx context.Context, name message.WALName, mode types.AccessMode) (walimpls.WALImpls, error) {
		opener, err := o.getOrCreateOpenerImpl(ctx, name)
		if err != nil {
			return nil, err
		}
		info := channel
		info.AccessMode = mode
		return opener.Open(ctx, &walimpls.OpenOption{Channel: info})
	}
}

// determineWALName determines which walName to use for the given channel.
func (o *openerAdaptorImpl) determineWALName(ctx context.Context, opt *wal.OpenOption) (message.WALName, error) {
	walName := message.WALNameUnknown
	catalog := resource.Resource().StreamingNodeCatalog()
	cpProto, err := catalog.GetConsumeCheckpoint(ctx, opt.Channel.Name)
	if err != nil {
		return message.WALNameUnknown, errors.Wrap(err, "failed to get checkpoint from catalog")
	}
	if cpProto != nil {
		checkpoint := utility.NewWALCheckpointFromProto(cpProto)
		fields := []mlog.Field{
			mlog.String("channel", opt.Channel.Name),
			mlog.Stringer("checkpoint", checkpoint.MessageID),
			mlog.Uint64("checkpointTimeTick", checkpoint.TimeTick),
			mlog.Stringer("currentWAL", checkpoint.MessageID.WALName()),
		}
		mlog.Info(ctx, "get checkpoint from catalog", fields...)
		walName = checkpoint.MessageID.WALName()
	}

	if walName == message.WALNameUnknown {
		// Use default WAL if already register
		walName = message.GetDefaultWALName()
	}

	if walName == message.WALNameUnknown {
		// Use wal selector to choose one
		walName = util.MustSelectWALName()
	}
	return walName, nil
}

// getOrCreateOpenerImpl gets an existing opener from cache or creates a new one.
func (o *openerAdaptorImpl) getOrCreateOpenerImpl(ctx context.Context, walName message.WALName) (walimpls.OpenerImpls, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if opener, ok := o.openerCache[walName]; ok {
		return opener, nil
	}

	// Double-check after acquiring write lock
	if opener, ok := o.openerCache[walName]; ok {
		return opener, nil
	}

	// Build and cache new opener
	builderImpl := registry.MustGetBuilder(walName)
	opener, err := builderImpl.Build()
	if err != nil {
		return nil, errors.Wrapf(err, "failed to build walimpls opener for %s", walName)
	}

	o.openerCache[walName] = opener
	mlog.Info(ctx, "created and cached new walimpls opener", mlog.Stringer("walName", walName))
	return opener, nil
}

func (o *openerAdaptorImpl) openWriter(ctx context.Context, l walimpls.WALImpls, opt *wal.OpenOption, readSide *roWALAdaptorImpl, cursor *replica.RecoveryCursor, frozen *recovery.FrozenSnapshot, activate func(context.Context, message.WALName) error) (opened wal.WAL, openErr error) {
	l = autowalimpls.New(l, o.backendOpener(opt.Channel))
	id := o.idAllocator.Allocate()
	roWAL := adaptImplsToROWAL(l, func() {
		o.walInstances.Remove(id)
	})
	resources := &walOpenResources{roWAL: roWAL}
	defer resources.Close()

	var catalog metastore.StreamingNodeCataLog
	var cpProto *streamingpb.WALCheckpoint
	var err error
	if frozen != nil {
		catalog, cpProto = frozen.WriterCatalog, frozen.Checkpoint
	} else {
		catalog, err = resource.Resource().StreamingNodeCatalog().ClaimRecoveryWriter(ctx, opt.Channel.Name, opt.Channel.Term)
		if err != nil {
			return nil, err
		}
		cpProto, err = catalog.GetConsumeCheckpoint(ctx, opt.Channel.Name)
		if err != nil {
			return nil, err
		}
	}
	cp := utility.NewWALCheckpointFromProto(cpProto)
	migratingV1 := cpProto.GetRecoveryMagic() == utility.RecoveryMagicStreamingInitialized
	if opt.Channel.WALReplicaID != 0 {
		if readSide == nil {
			cp, err = coldReplicaCheckpoint(ctx, l, opt.Channel, cp, catalog)
			if err != nil {
				return nil, err
			}
			readTarget := opt.Channel
			readTarget.AccessMode, readTarget.Term = types.AccessModeRO, 0
			raw, err := o.backendOpener(readTarget)(ctx, cp.MessageID.WALName(), types.AccessModeRO)
			if err != nil {
				return nil, err
			}
			// The scanner feeds bounded recovery. Its persisted views need the
			// recovered writer and are registered at the startup barrier below.
			readSide, err = o.startReadReplica(ctx, o.replicaReadBackend(raw), cp, false, false)
			if err != nil {
				return nil, err
			}
			resources.coldReader = readSide
			cursor, _, err = readSide.replicaBuffer.Pin(true)
			resources.cursor = cursor
			if err != nil {
				return nil, err
			}
		}
		roWAL.writerPersistence = replica.NewPersistenceAdmission(roWAL.availableCtx)

		published := cp.IntoProto()
		if migratingV1 {
			// The inclusive legacy seek is private to this writer until replay commits.
			published = nil
		}
		roWAL.replicaPublisher = replica.NewPublisher(published, replica.WithSelfReplicaID(opt.Channel.WALReplicaID))
	}

	var firstPosition message.MessageID
	if cp != nil {
		firstPosition = cp.MessageID
	}
	var param *interceptors.InterceptorBuildParam
	persistedViews, err := catalog.ListQueryViews(ctx, opt.Channel.Name)
	if err != nil {
		return nil, merr.Wrap(err, "load streaming node query views")
	}
	// Recovery may publish this term's manifest before Open returns. Cleanup
	// discards the writer on failure, so Sync must not reopen the same term.
	if opt.Channel.WALReplicaID != 0 {
		defer func() {
			if openErr != nil {
				openErr = errors.Join(openErr, wal.ErrWriterTermConsumed)
			}
		}()
	}
	liveReady := make(chan struct{})
	builder := newRecoveryStreamBuilder(roWAL, nil, liveReady)
	builder.flushLegacySegments = migratingV1
	var firstBarrier message.ImmutableMessage
	if cursor == nil {
		firstBarrier, err = builder.appendRecoveryBarrier(ctx, firstPosition)
	} else {
		firstBarrier, err = prepareReplicaWriter(ctx, builder, cursor, readSide.replicaBuffer, firstPosition, activate)
	}
	if err != nil {
		return nil, err
	}
	if cp == nil {
		cp, err = publishInitialCheckpoint(ctx, catalog, opt.Channel, firstBarrier)
		if err != nil {
			return nil, err
		}
	}
	var streamBuilder recovery.RecoveryStreamBuilder = builder
	if cursor != nil {
		streamBuilder = &replicaRecoveryBuilder{WALImpls: l, cursor: cursor, ready: liveReady, onFatal: roWAL.markUnavailable}
	}
	var retention vchannel.QueryRetention
	if readSide != nil {
		retention = replicaQueryRetention{local: readSide.readQueries, publisher: roWAL.replicaPublisher}
	}
	opts := []recovery.RecoveryStorageOption{
		recovery.WithWriterCatalog(catalog),
		recovery.WithWriterPersistence(roWAL.writerPersistence),
		recovery.WithQueryRetention(retention),
		recovery.WithRecoveryTailRateLimiter(roWAL.RecoveryStorage),
		recovery.WithConsumedThrough(func(tt uint64) {
			// Bounded recovery precedes WAB construction. Live input starts only
			// after the completion callback has bound the final buffer.
			if param != nil {
				param.WriteAheadBuffer.ReleaseThrough(tt)
			}
		}),
		recovery.WithRecoveryComplete(func(snapshot *recovery.RecoverySnapshot) {
			param = newInterceptorParams(ctx, l, snapshot.RecoveryBarrier)
			resources.param = param
			param.WriteAheadBuffer.SetPressureController(roWAL.MuxRateLimitObserverRegistryImpl)
			builder.writeAheadBuffer = param.WriteAheadBuffer
		}),
		recovery.WithPublishedCheckpoint(func(cp *utility.WALCheckpoint) {
			if readSide != nil {
				readSide.replicaBuffer.TruncateWithID(cp.TimeTick, cp.MessageID)
				roWAL.replicaPublisher.PublishCheckpoint(cp.IntoProto())
			}
		}),
		recovery.WithRecoveryFatalHandler(roWAL.markUnavailable),
		recovery.WithBackfillScannerOpener(func(ctx context.Context, vchannel string, startFrom message.MessageID) (snpkindex.BackfillScanner, error) {
			return roWAL.Read(ctx, wal.ReadOption{
				VChannel:               vchannel,
				DeliverPolicy:          options.DeliverPolicyStartFrom(startFrom),
				IgnorePauseConsumption: true,
			})
		}),
		recovery.WithQueryViewRecovery(func(manager *vchannel.PChannelRecoveryManager) func() {
			if readSide != nil {
				detach := readSide.readQueries.BindWriter(manager)
				if resources.coldReader != nil {
					readSide.recoverReplicaViews(persistedViews)
				}
				return detach
			}
			resources.queryViewHandler = snview.RecoverPChannelSNQueryViewHandler(roWAL.availableCtx, opt.Channel.Name, catalog, manager, persistedViews)
			return nil
		}),
	}
	if readSide != nil {
		opts = append(opts, recovery.WithReplicaCleanup(roWAL.replicaPublisher, readSide.replicaBuffer))
	}
	rs, snapshot, err := frozen.Recover(ctx, streamBuilder, cp, firstBarrier, opts...)
	if err != nil {
		return nil, errors.Wrap(err, "when recovering recovery storage")
	}
	param.RecoveryStorage = rs

	param.LastConfirmedMessageID = determineLastConfirmedMessageID(param.LastTimeTickMessage.MessageID(), snapshot.TxnBuffer)
	param.InitialRecoverSnapshot = snapshot
	var onPromote func(uint64)
	if snapshot.PKIndex != nil {
		pkAdapter := newPKIndexWALAdapter(snapshot.PKIndex)
		param.PKIndexLookup = pkAdapter
		onPromote = func(tt uint64) {
			pkAdapter.OnPromote(tt)
			snapshot.PKIndex.WaitUntilAll(tt)
		}
	}
	param.TxnManager = txn.NewTxnManager(param.ChannelInfo, snapshot.TxnBuffer.GetUncommittedMessageBuilder())
	param.ShardManager = shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo:            param.ChannelInfo,
		WAL:                    param.WAL,
		InitialRecoverSnapshot: snapshot,
		TxnManager:             param.TxnManager,
	})
	// Load salvage checkpoints from etcd (one per source cluster that was force-promoted from).
	var salvageCheckpoints []*utility.ReplicateCheckpoint
	if salvageCPProtos, err := resource.Resource().StreamingNodeCatalog().GetSalvageCheckpoint(ctx, param.ChannelInfo.Name); err != nil {
		mlog.Info(ctx, "failed to load salvage checkpoints", mlog.Err(err))
	} else {
		for _, proto := range salvageCPProtos {
			salvageCheckpoints = append(salvageCheckpoints, utility.NewReplicateCheckpointFromProto(proto))
		}
	}

	if param.ReplicateManager, err = replicates.RecoverReplicateManager(
		&replicates.ReplicateManagerRecoverParam{
			ChannelInfo:            param.ChannelInfo,
			CurrentClusterID:       paramtable.Get().CommonCfg.ClusterPrefix.GetValue(),
			InitialRecoverSnapshot: snapshot,
			SalvageCheckpoints:     salvageCheckpoints,
			OnPromote:              onPromote,
		},
	); err != nil {
		return nil, err
	}

	for vchannel := range snapshot.WritePathRecovery.VChannels {
		param.MVCCManager.ApplyRecoveryBarrier(vchannel, param.LastTimeTickMessage.TimeTick())
	}
	wal := adaptImplsToRWWAL(roWAL, o.interceptorBuilders, param)
	wal.readSide = readSide
	wal.queryViewHandler = resources.queryViewHandler

	wal.viewResourceManager = rs.VChannelManager()
	if readSide != nil {
		readSide.stopFollowing()
		if cp != nil {
			readSide.replicaBuffer.TruncateWithID(cp.TimeTick, cp.MessageID)
		}
		readSide.replicaBuffer.SetCacheEnabled(false)
		readSide.readQueries.SetWriter(true)
		// Discard any window retained across demotion before this writer starts reporting.
		_ = readSide.readViews.TakeViewFeedback()
		wal.queryViewHandler = readSide.readViews
		wal.replicaViews = newWriterViewControl(roWAL.availableCtx, readSide, roWAL.replicaPublisher, persistedViews, catalog)
		wal.replicaViews.persistence = roWAL.writerPersistence
		wal.replicaViews.seed(opt.Channel.Name, persistedViews)
		if readSide.replicaScanner != nil && param.WriteAheadBuffer != nil {
			readSide.replicaScanner.BindWriteAheadBuffer(param.WriteAheadBuffer)
		}
	}
	close(liveReady)
	o.walInstances.Insert(id, wal)
	resources.Release()
	return wal, nil
}

// determineLastConfirmedMessageID determines the last confirmed message id after recovery.
// The last confirmed message id is the minimum last confirmed message id of all uncommitted txn messages.
func determineLastConfirmedMessageID(lastTimeTickMessageID message.MessageID, txnBuffer *utility.TxnBuffer) message.MessageID {
	// From here, we can read all messages which timetick is greater than timetick of LastTimeTickMessage sent at these term.
	lastConfirmedMessageID := lastTimeTickMessageID
	for _, builder := range txnBuffer.GetUncommittedMessageBuilder() {
		if builder.LastConfirmedMessageID().LT(lastConfirmedMessageID) {
			// use the minimum last confirmed message id of all uncommitted txn messages to protect the `LastConfirmedMessageID` promise.
			lastConfirmedMessageID = builder.LastConfirmedMessageID()
		}
	}
	return lastConfirmedMessageID
}

// coldReplicaCheckpoint resolves the writer's scanner start. Migration publishes its checkpoint after replay.
func coldReplicaCheckpoint(ctx context.Context, l walimpls.WALImpls, channel types.PChannelInfo, cp *utility.WALCheckpoint, catalog metastore.StreamingNodeCataLog) (*utility.WALCheckpoint, error) {
	if cp != nil {
		return recovery.MigrateReplicaCheckpoint(ctx, channel, cp, catalog)
	}
	barrier, err := sendFirstTimeTick(ctx, l, nil)
	if err != nil {
		return nil, err
	}
	return publishInitialCheckpoint(ctx, catalog, channel, barrier)
}

func publishInitialCheckpoint(ctx context.Context, catalog metastore.StreamingNodeCataLog, channel types.PChannelInfo, barrier message.ImmutableMessage) (*utility.WALCheckpoint, error) {
	cp := recovery.InitialCheckpointFromBarrier(barrier)
	cp.Term = channel.Term
	if err := catalog.SaveRecoverySnapshot(ctx, channel.Name, &metastore.WALRecoverySnapshot{
		ConsumeCheckpoint: cp.IntoProto(), CreateOnly: true,
	}); err != nil {
		return nil, err
	}
	return cp, nil
}

func (o *openerAdaptorImpl) replicaReadBackend(l walimpls.WALImpls) walimpls.WALImpls {
	if l.WALName() == message.WALNameTest {
		return l
	}
	return autowalimpls.New(l, o.backendOpener(l.Channel()))
}

// openReadReplica uses the same durable checkpoint to select the backend and start the scanner.
func (o *openerAdaptorImpl) openReadReplica(ctx context.Context, channel types.PChannelInfo) (wal.WAL, error) {
	stored, err := resource.Resource().StreamingNodeCatalog().GetConsumeCheckpoint(ctx, channel.Name)
	if err != nil {
		return nil, err
	}
	// The previous writer may have crashed before creating the physical log.
	if stored == nil || stored.RecoveryMagic == utility.RecoveryMagicStreamingInitialized {
		return nil, errors.Mark(merr.WrapErrServiceUnavailable("waiting for writer to publish the replica recovery checkpoint"), wal.ErrReplicaCheckpointNotReady)
	}
	if stored.RecoveryMagic != utility.RecoveryMagicRecoveryStorageV2 {
		return nil, merr.WrapErrDataIntegrityMsg("unsupported recovery checkpoint magic %d", stored.RecoveryMagic)
	}
	cp := utility.NewWALCheckpointFromProto(stored)
	l, err := o.backendOpener(channel)(ctx, cp.MessageID.WALName(), types.AccessModeRO)
	if err != nil {
		return nil, err
	}
	r, err := o.startReadReplica(ctx, o.replicaReadBackend(l), cp, true, true)
	if err != nil {
		return nil, err
	}
	r.startFollowing()
	return r, nil
}

func (o *openerAdaptorImpl) startReadReplica(ctx context.Context, l walimpls.WALImpls, cp *utility.WALCheckpoint, recoverViews, cacheEnabled bool) (*roWALAdaptorImpl, error) {
	id := o.idAllocator.Allocate()
	r := adaptImplsToROWAL(l, func() { o.walInstances.Remove(id) })
	r.replicaOpener = o
	cfg := paramtable.Get()
	stream := &cfg.StreamingCfg
	channel := l.Channel()
	o.diskOnce.Do(func() { o.diskBudget = replica.NewDiskBudget(stream.WALReplicaReadAheadBufferDiskCapacity.GetAsSize()) })
	dir := filepath.Join(pathutil.GetPath(pathutil.WALReadAheadPath, paramtable.GetNodeID()), base64.RawURLEncoding.EncodeToString([]byte(channel.Name)), strconv.FormatInt(channel.WALReplicaID, 10))
	r.replicaBuffer = replica.NewBuffer(cp.TimeTick,
		replica.WithCheckpointID(cp.MessageID), replica.WithRangeReader(r), replica.WithCacheEnabled(cacheEnabled),
		replica.WithL1MaxBytes(stream.WALReplicaReadAheadBufferMemoryCapacity.GetAsSize()),
		replica.WithDiskBudget(dir, stream.WALReplicaReadAheadBufferDiskSegmentSize.GetAsSize(), o.diskBudget))
	r.readQueries = vchannel.NewReplicaQueries(r.availableCtx, l.Channel().Name, r.replicaBuffer, cp.TimeTick)
	if recoverViews {
		persisted, err := resource.Resource().StreamingNodeCatalog().ListQueryViews(ctx, l.Channel().Name)
		if err != nil {
			r.Close()
			return nil, err
		}
		r.recoverReplicaViews(persisted)
	}
	r.replicaReaderDone = make(chan struct{})
	r.replicaScanner = newScannerAdaptor(fmt.Sprintf("replica-%d", l.Channel().WALReplicaID), l,
		wal.ReadOption{DeliverPolicy: options.DeliverPolicyStartFrom(cp.MessageID), IgnorePauseConsumption: true}, r.scanMetrics.NewScannerMetrics(), nil, scannerConfig{replicaBuffer: r.replicaBuffer, replicaObserve: r.readQueries.Observe})
	go func() {
		defer close(r.replicaReaderDone)
		for range r.replicaScanner.Chan() {
		}
		r.replicaBuffer.Close()
		if err := r.replicaScanner.Error(); err != nil && r.availableCtx.Err() == nil {
			r.markUnavailable(err)
		}
	}()
	o.walInstances.Insert(id, r)
	return r, nil
}

// The WAL catalog owns committed Up records. The writer's first complete
// snapshot reconciles pending targets and retires locally recovered views.
func (r *roWALAdaptorImpl) recoverReplicaViews(persisted []*viewpb.QueryViewOfShard) {
	channel := r.Channel().Name
	r.readViews = snview.RecoverPChannelSNQueryViewHandler(r.availableCtx, channel, nil, r.readQueries, persisted)
	r.follower = newFollower(channel, r.readViews, persisted)
}

// openROWAL opens a read only wal instance for the channel.
func (o *openerAdaptorImpl) openROWAL(l walimpls.WALImpls) (wal.WAL, error) {
	id := o.idAllocator.Allocate()
	wal := adaptImplsToROWAL(l, func() {
		o.walInstances.Remove(id)
	})
	o.walInstances.Insert(id, wal)
	return wal, nil
}

// Close the wal opener, release the underlying resources.
func (o *openerAdaptorImpl) Close() {
	o.lifetime.SetState(typeutil.LifetimeStateStopped)
	o.lifetime.Wait()

	o.Logger().Info(context.TODO(), "wal opener closing...")

	// close all wal instances.
	o.walInstances.Range(func(id int64, l wal.WAL) bool {
		l.Close()
		o.Logger().Info(context.TODO(), "close wal by opener", mlog.Int64("id", id), mlog.String("channel", l.Channel().String()))
		return true
	})

	// close all cached opener impls
	o.mu.Lock()
	defer o.mu.Unlock()
	for walName, opener := range o.openerCache {
		o.Logger().Info(context.TODO(), "closing underlying walimpls opener", mlog.Stringer("walName", walName))
		opener.Close()
	}
	o.openerCache = nil

	o.Logger().Info(context.TODO(), "wal opener closed")
}

// Promote installs a writer beside the long-lived read side. The source
// persistence fence is already in effect when seal is supplied by the caller.
func (r *roWALAdaptorImpl) Promote(ctx context.Context, target types.PChannelInfo, activate func(context.Context, message.WALName) error) (wal.WAL, error) {
	cursor, floor, err := r.replicaBuffer.Pin(true)
	if err != nil {
		return nil, err
	}
	var writer wal.WAL
	defer func() {
		if writer == nil {
			cursor.Close()
		}
	}()
	snapshot, err := recovery.PrepareWriterSnapshot(ctx, target, cursor, floor, r.readQueries)
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	backend, err := r.openPromotionBackend(ctx, target, snapshot, activate)
	if err != nil {
		return nil, err
	}
	writer, err = r.replicaOpener.openWriter(ctx, backend, &wal.OpenOption{Channel: target}, r, cursor, snapshot, activate)
	return writer, err
}

// Keep the staged snapshot and cursor while the broker retires the old writer.
// Once openWriter starts, the term may be consumed and must not be retried here.
func (r *roWALAdaptorImpl) openPromotionBackend(ctx context.Context, target types.PChannelInfo, snapshot *recovery.FrozenSnapshot, activate func(context.Context, message.WALName) error) (walimpls.WALImpls, error) {
	availableCtx := r.availableCtx
	if availableCtx == nil {
		availableCtx = context.Background()
	}
	checkpointName := message.MustUnmarshalMessageID(snapshot.Checkpoint.MessageId).WALName()
	for delay := 200 * time.Millisecond; ; delay = min(2*delay, time.Second) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := availableCtx.Err(); err != nil {
			return nil, err
		}
		// The scanner can observe AlterWAL between attempts. Check authority
		// and the takeover grace for the exact backend we are about to open.
		name := checkpointName
		if _, start := r.replicaBuffer.WriterPosition(); start != nil {
			name = start.WALName()
		}
		if err := activate(ctx, name); err != nil {
			return nil, err
		}
		impl, err := r.replicaOpener.getOrCreateOpenerImpl(ctx, name)
		if err != nil {
			return nil, err
		}
		backend, err := impl.Open(ctx, &walimpls.OpenOption{Channel: target})
		if err == nil {
			return backend, nil
		}
		if ctx.Err() != nil || errors.IsAny(err, wal.ErrWriterTermConsumed, merr.ErrDataIntegrity) || status.AsStreamingError(err).IsUnrecoverable() {
			return nil, err
		}
		if err := availableCtx.Err(); err != nil {
			return nil, err
		}
		mlog.RatedWarn(ctx, 1, "retrying WAL backend open during promotion", mlog.String("channel", target.Name), mlog.Stringer("walName", name), mlog.Duration("delay", delay), mlog.Err(err))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-availableCtx.Done():
			return nil, availableCtx.Err()
		case <-time.After(delay):
		}
	}
}
