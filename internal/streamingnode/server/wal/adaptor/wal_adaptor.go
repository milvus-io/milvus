package adaptor

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"go.opentelemetry.io/otel/codes"
	"go.uber.org/atomic"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/adaptor/rate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ wal.WAL = (*walAdaptorImpl)(nil)

type gracefulCloseFunc func()

// adaptImplsToROWAL creates a new readonly wal from wal impls.
func adaptImplsToROWAL(
	basicWAL walimpls.WALImpls,
	cleanup func(),
) *roWALAdaptorImpl {
	logger := resource.Resource().Logger().With(
		mlog.FieldComponent("wal"),
		mlog.String("channel", basicWAL.Channel().String()),
	)
	ctx, cancel := context.WithCancel(context.Background()) //nolint:gosec // cancel is stored in availableCancel and called in Close()
	roWAL := &roWALAdaptorImpl{
		WALRateLimitComponent: rate.NewWALRateLimitComponent(basicWAL.Channel()),

		roWALImpls:      basicWAL,
		lifetime:        typeutil.NewLifetime(),
		availableCtx:    ctx,
		availableCancel: cancel,
		idAllocator:     typeutil.NewIDAllocator(),
		scannerRegistry: scannerRegistry{
			channel:     basicWAL.Channel(),
			idAllocator: typeutil.NewIDAllocator(),
		},
		scanners:    typeutil.NewConcurrentMap[int64, wal.Scanner](),
		cleanup:     cleanup,
		scanMetrics: metricsutil.NewScanMetrics(basicWAL.Channel()),
	}
	roWAL.SetLogger(logger)
	return roWAL
}

// adaptImplsToRWWAL creates a new wal from wal impls.
func adaptImplsToRWWAL(
	roWAL *roWALAdaptorImpl,
	builders []interceptors.InterceptorBuilder,
	interceptorParam *interceptors.InterceptorBuildParam,
) *walAdaptorImpl {
	if roWAL.Channel().AccessMode != types.AccessModeRW {
		panic("wal should be read-write")
	}
	// End writer-only waits on Seal while the WAL context continues draining accepted writes.
	writerCtx, cancelWriter := context.WithCancel(roWAL.availableCtx)
	interceptorParam.WriterDone = writerCtx.Done()
	wal := &walAdaptorImpl{
		roWALAdaptorImpl: roWAL,
		writerCtx:        writerCtx,
		cancelWriter:     cancelWriter,
		rwWALImpls:       roWAL.roWALImpls.(walimpls.WALImpls),
		// TODO: remove the pool, use a queue instead.
		appendExecutionPool:    conc.NewPool[struct{}](0),
		param:                  interceptorParam,
		interceptorBuildResult: buildInterceptorsAndReleaseInitialSnapshot(builders, interceptorParam),
		writeMetrics:           metricsutil.NewWriteMetrics(roWAL.Channel(), roWAL.WALName()),
		isFenced:               atomic.NewBool(false),
		appendRateCounter:      utility.NewAverageRateCounter(10 * time.Second), // 10 second sliding window
	}
	wal.writeMetrics.SetLogger(wal.Logger())
	interceptorParam.WAL.Set(wal)
	wal.RegisterMemoryObserver()
	wal.RegisterAppendRateObserver(wal.appendRateCounter)
	return wal
}

// walAdaptorImpl is a wrapper of WALImpls to extend it into a WAL interface.
type walAdaptorImpl struct {
	readSide            *roWALAdaptorImpl
	writerCtx           context.Context
	cancelWriter        context.CancelFunc
	writeAdmission      replica.Admission
	queryViewHandler    *snview.SNQueryViewHandler
	viewResourceManager *vchannel.PChannelRecoveryManager
	replicaViews        *writerViewControl
	*roWALAdaptorImpl

	rwWALImpls             walimpls.WALImpls
	appendExecutionPool    *conc.Pool[struct{}]
	param                  *interceptors.InterceptorBuildParam
	interceptorBuildResult interceptorBuildResult
	writeMetrics           *metricsutil.WriteMetrics
	isFenced               *atomic.Bool
	appendRateCounter      *utility.AverageRateCounter // tracks append rate (bytes/sec)
	chunkPayloadSizeValue  atomic.Int64                // cached payload budget per chunked WAL record; 0 until first computed.
	chunkPayloadSizeAt     atomic.Int64                // unixnano of the last chunk-payload-size recompute.
}

func (w *walAdaptorImpl) PrepareHandoff(ctx context.Context) error {
	err := w.writerPersistence.Drain(ctx, walCloseGrace)
	if (err == nil || status.IsHandoffForced(err)) && w.replicaViews != nil {
		w.replicaViews.Stop()
	}
	return err
}

func (w *walAdaptorImpl) SealHandoff(ctx context.Context) error {
	w.cancelWriter()
	err := w.writeAdmission.DrainWithGrace(ctx, walCloseGrace, w.availableCancel)
	if err == nil || status.IsHandoffForced(err) {
		w.replicaPublisher.Close()
	}
	return err
}

// ReadReplica stays available while writer admission and writer resources drain.
func (w *walAdaptorImpl) ReadReplica() wal.WAL { return w.readSide }

func (w *walAdaptorImpl) Demote() wal.WAL {
	reader := w.readSide
	w.closeWriter()
	reader.replicaBuffer.SetCacheEnabled(true)
	reader.startFollowing()
	return reader
}

func (w *walAdaptorImpl) PersistedTimeTick() (uint64, error) {
	return w.param.WriteAheadBuffer.PersistedTimeTick()
}

// ReplicaPublisher exposes writer signals only on the read-write adaptor.
func (w *walAdaptorImpl) ReplicaPublisher() *replica.Publisher { return w.replicaPublisher }

// Metrics returns the metrics of the wal.
func (w *walAdaptorImpl) Metrics() types.WALMetrics {
	confirmedTimeTick := w.param.MVCCManager.GetConfirmedTimeTick()
	recoveryTimeTick := uint64(0)
	if w.param.RecoveryStorage != nil {
		recoveryTimeTick = w.param.RecoveryStorage.Metrics().RecoveryTimeTick
	}
	return types.RWWALMetrics{
		ChannelInfo:      w.Channel(),
		MVCCTimeTick:     confirmedTimeTick,
		RecoveryTimeTick: recoveryTimeTick,
	}
}

// GetLatestMVCCTimestamp get the latest mvcc timestamp of the wal at vchannel.
func (w *walAdaptorImpl) GetLatestMVCCTimestamp(ctx context.Context, vchannel string) (uint64, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return 0, status.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()
	currentMVCC := w.param.MVCCManager.GetMVCCOfVChannel(vchannel)
	if !currentMVCC.Confirmed {
		// if the mvcc is not confirmed, trigger a sync operation to make it confirmed as soon as possible.
		resource.Resource().TimeTickInspector().TriggerSync(w.rwWALImpls.Channel(), false)
	}
	return currentMVCC.Timetick, nil
}

// GetReplicateCheckpoint returns the replicate checkpoint of the wal.
func (w *walAdaptorImpl) GetReplicateCheckpoint() (*utility.ReplicateCheckpoint, error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("wal is on shutdown")
	}
	defer w.lifetime.Done()

	return w.param.ReplicateManager.GetReplicateCheckpoint()
}

// GetSalvageCheckpoint returns all salvage checkpoints captured during force promote.
func (w *walAdaptorImpl) GetSalvageCheckpoint() []*utility.ReplicateCheckpoint {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil
	}
	defer w.lifetime.Done()

	return w.param.ReplicateManager.GetSalvageCheckpoint()
}

// Append writes a record to the log.
func (w *walAdaptorImpl) Append(ctx context.Context, msg message.MutableMessage) (_ *wal.AppendResult, err error) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.MarkAppendNotSubmitted(status.NewOnShutdownError("wal is on shutdown"))
	}
	defer w.lifetime.Done()

	if !w.writeAdmission.Enter() {
		return nil, status.MarkAppendNotSubmitted(status.NewChannelFenced(w.Channel().Name))
	}
	defer w.writeAdmission.Leave()
	ctx, span := message.StartSpanForMessage(ctx, msg, message.SpanNameWALAppend)
	defer func() {
		if err != nil && !status.AsStreamingError(err).IsIgnoredOperation() {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	if w.isFenced.Load() {
		// if the wal is fenced, we should reject all append operations.
		return nil, status.MarkAppendNotSubmitted(status.NewChannelFenced(w.Channel().String()))
	}

	if msg.MessageType().IsDMLMessageType() && w.IsRejected() {
		// if the wal is rate limit rejected, we reject all the DML operation to protect the wal from being overloaded.
		return nil, status.NewRateLimitRejected("")
	}

	// Check if interceptor is ready.
	select {
	case <-ctx.Done():
		return nil, status.MarkAppendNotSubmitted(ctx.Err())
	case <-w.availableCtx.Done():
	case <-w.interceptorBuildResult.Interceptor.Ready():
	}
	// Ready is closed in steady state, so select can pick it even when ctx or
	// availableCtx is already done.
	if err := ctx.Err(); err != nil {
		return nil, status.MarkAppendNotSubmitted(err)
	}
	if w.availableCtx.Err() != nil {
		return nil, status.MarkAppendNotSubmitted(status.NewOnShutdownError("wal is on shutdown"))
	}

	// Setup the term of wal.
	msg = msg.WithWALTerm(w.Channel().Term)

	ctx = redo.WithCallerContext(ctx)

	// we need to promise the state of wal kept consistent with the memory state of streamingnode.
	// So we don't allow the append operation can be canceled by the append caller to avoid leave a inconsistent state of alive wal,
	// the wal append operation can only be canceled when the wal is shutting down.
	ctx, cancel := contextutil.MergeContext(context.WithoutCancel(ctx), w.availableCtx)
	defer cancel()

	appendMetrics := w.writeMetrics.StartAppend(msg)
	ctx = utility.WithAppendMetricsContext(ctx, appendMetrics)

	// Metrics for append message.
	metricsGuard := appendMetrics.StartAppendGuard()

	// Execute the interceptor and wal append.
	var extraAppendResult utility.ExtraAppendResult
	ctx = utility.WithExtraAppendResult(ctx, &extraAppendResult)
	messageID, err := w.interceptorBuildResult.Interceptor.DoAppend(ctx, msg,
		func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
			// The writer may have been fenced or marked unavailable while this append
			// waited for the interceptor lock or PK lock. Recheck before attempting a
			// physical write.
			if w.isFenced.Load() {
				return nil, walimpls.ErrFenced
			}
			if w.availableCtx.Err() != nil {
				return nil, status.NewOnShutdownError("wal is on shutdown")
			}

			if notPersistHint := utility.GetNotPersisted(ctx); notPersistHint != nil {
				// do not persist the message if the hint is set.
				return notPersistHint.MessageID, nil
			}

			// Prepare the outbound message (WAL-boundary encryption + _ce backstop)
			// BEFORE attempting any physical write. Cipher / _ce errors occur before
			// storage is touched, so physical durability is not ambiguous and they
			// must never call markUnavailable on the shared PChannel WAL.
			outbound, plaintextPayload, err := prepareOutboundForWAL(ctx, msg)
			if err != nil {
				return nil, err
			}

			metricsGuard.StartWALImplAppend()
			msgID, err := w.appendOutboundWithOptionalChunking(ctx, outbound)
			metricsGuard.FinishWALImplAppend()
			if err != nil {
				if errors.Is(err, walimpls.ErrFenced) {
					// Fence BEFORE unwinding through lock's deferred PKIndexGuard release,
					// so no woken same-PK writer can pass the isFenced guard above.
					w.markFenced(ctx, err)
				} else if w.availableCtx.Err() == nil {
					// Any unexpected non-fenced physical WAL error while availableCtx is
					// alive leaves physical durability ambiguous. Mark unavailable BEFORE
					// unwinding so no woken writer can append to a broken WAL.
					w.Logger().Error(ctx, "physical wal append failed unexpectedly, marking wal unavailable", mlog.Err(err))
					w.markUnavailable(err)
				}
				return msgID, err
			}

			if outbound != msg {
				// Hand the encrypted outbound message (carrying _ch + ciphertext + updated _tc)
				// and its plaintext body back to timetick so WAB retains encrypted wire bytes
				// while local hot reads hit globalBodyCache without decrypting.
				utility.SetAppendResultMessage(ctx, outbound)
				utility.SetAppendResultPlaintextPayload(ctx, plaintextPayload)
			}

			if message.IsWALSwitch(msg) {
				// Publish the new backend's metrics and budget before releasing the exclusive
				// PChannel lock and admitting any waiting business append.
				w.writeMetrics.UpdateWALName(w.rwWALImpls.WALName())
				w.chunkPayloadSizeAt.Store(0)
			}

			return msgID, nil
		})
	metricsGuard.FinishAppend()
	if err != nil {
		// A 0-match single-partition Delete returns IgnoreOperation from
		// shard.handleDeleteMessage WITHOUT entering the physical-append closure
		// above. If a prior writer on the same PK failed at physical append,
		// called markFenced/markUnavailable, and woke this Delete via
		// NotAppended(), IgnoreOperation must never escape as a no-op success.
		if sErr := status.AsStreamingError(err); sErr != nil && sErr.IsIgnoredOperation() {
			if w.isFenced.Load() {
				err = status.NewChannelFenced(w.Channel().String())
			} else if w.availableCtx.Err() != nil {
				err = status.NewOnShutdownError("wal is on shutdown")
			}
		}
		appendMetrics.Done(ctx, nil, err)
		if errors.Is(err, walimpls.ErrFenced) {
			w.markFenced(ctx, err)
			return nil, status.NewChannelFenced(w.Channel().String())
		}
		return nil, err
	}
	w.appendRateCounter.Add(int64(appendMetrics.Message().EstimateSize()))

	var extra *anypb.Any
	if extraAppendResult.Extra != nil {
		var err error
		if extra, err = anypb.New(extraAppendResult.Extra); err != nil {
			panic("unreachable: failed to marshal extra append result")
		}
	}

	// unwrap the messageID if needed.
	r := &wal.AppendResult{
		MessageID:              messageID,
		LastConfirmedMessageID: extraAppendResult.LastConfirmedMessageID,
		TimeTick:               extraAppendResult.TimeTick,
		TxnCtx:                 extraAppendResult.TxnCtx,
		Extra:                  extra,
	}
	appendMetrics.Done(ctx, r, nil)
	return r, nil
}

func (w *walAdaptorImpl) markFenced(ctx context.Context, err error) {
	if w.isFenced.CompareAndSwap(false, true) {
		w.forceCancelAfterGracefulTimeout()
		w.Logger().Warn(ctx, "wal is fenced, mark as unavailable, all append operations will be rejected", mlog.Err(err))
	}
}

// prepareOutboundForWAL runs WAL-boundary encryption (when a WALCipherTarget is
// attached to ctx) and enforces the fail-closed _ce backstop before any
// physical WAL write. All errors returned here happen strictly before storage
// persistence and are marked via utility.MarkPrePersistenceError so upstream
// interceptors can roll back pre-allocated accounting.
// When encryption runs, it returns the owned encrypted outbound message along
// with the original plaintext body bytes so timetick can seed the plaintext
// cache on the encrypted WAB immutable message.
func prepareOutboundForWAL(ctx context.Context, msg message.MutableMessage) (message.MutableMessage, []byte, error) {
	outbound := msg
	var plaintextPayload []byte
	if target, ok := utility.GetWALCipherTarget(ctx); ok {
		var err error
		outbound, err = message.EncryptMutableMessageForWAL(msg, target.EzID, target.CollectionID)
		if err != nil {
			return nil, nil, utility.MarkPrePersistenceError(classifyWALCipherAppendError(ctx, err))
		}
		plaintextPayload = msg.Payload()
	}
	// Safety backstop: never persist an unencrypted message marked cipher-expected.
	if message.HasCipherExpected(outbound) {
		return nil, nil, utility.MarkPrePersistenceError(
			status.NewUnrecoverableError("refusing to persist unencrypted message carrying cipher expected marker"),
		)
	}
	return outbound, plaintextPayload, nil
}

// appendWithOptionalChunking prepares and appends a logical message, splitting
// it into WAL records when the payload exceeds the selected backend's payload
// budget.
//
// The timetick durability barrier does not depend on record adjacency: a
// TimeTick(T) message is only published after every message with ts <= T has
// been fully appended and acknowledged (the ack manager advances its
// watermark over the consecutive acknowledged prefix, and a chunked message
// acknowledges exactly once -- when its whole run is persisted), so no
// downstream component can ever observe a half-written pack.
func (w *walAdaptorImpl) appendWithOptionalChunking(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
	outbound, plaintextPayload, err := prepareOutboundForWAL(ctx, msg)
	if err != nil {
		return nil, err
	}
	msgID, err := w.appendOutboundWithOptionalChunking(ctx, outbound)
	if err != nil {
		return nil, err
	}
	if outbound != msg {
		utility.SetAppendResultMessage(ctx, outbound)
		utility.SetAppendResultPlaintextPayload(ctx, plaintextPayload)
	}
	return msgID, nil
}

func (w *walAdaptorImpl) appendOutboundWithOptionalChunking(ctx context.Context, outbound message.MutableMessage) (message.MessageID, error) {
	// A switch link must be one complete physical record: splitting it would
	// switch the backend before its remaining chunks were appended.
	if outbound.MessageType() == message.MessageTypeAlterWAL {
		return w.appendOne(ctx, outbound)
	}

	chunkPayloadSize := w.chunkPayloadSize()
	// Split into chunks when the payload exceeds the backend's per-message
	// limit, so the backend never sees an oversized record. Backends without
	// a per-record cap (RocksMQ) get a zero budget and keep the pre-chunking
	// single-record behavior. The successful append attempt of the first chunk
	// supplies the logical message ID returned to the caller. On durable replay,
	// the assembler keeps the later payload-identical retry observation, so its
	// reassembled ID matches the acknowledged one.
	chunks := message.SplitIntoChunks(outbound, chunkPayloadSize)

	var firstID message.MessageID
	for i, chunk := range chunks {
		msgID, err := w.appendOne(ctx, chunk)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			firstID = msgID
			if chunk != outbound {
				// Copy the wal.appendimpl trace context written onto chunk 0 back
				// onto outbound when SplitIntoChunks returned a cloned chunk or
				// legacy-normalized message.
				message.OverwriteTraceContext(message.ExtractTraceContext(context.Background(), chunk), outbound)
			}
		}
	}
	return firstID, nil
}

func classifyWALCipherAppendError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Do not errors.Join the raw plugin error: a retriable merr (such as
	// merr.ErrServiceUnavailable) would leak through errors.As to merr.Status
	// on the local WAL path and mark a partial multi-shard write retriable.
	if message.IsKmsKeyInvalidError(err) {
		return status.NewUnrecoverableError("kms key invalid when encrypting message at WAL boundary: %s", err.Error())
	}
	return status.NewUnrecoverableError("failed to encrypt message at WAL boundary: %s", err.Error())
}

// chunkPayloadSizeRefresh bounds how stale the cached chunk-payload budget may
// be. The underlying config items (pulsar.maxMessageSize,
// pulsar.messageReserveSize) are refreshable; a live DOWNWARD refresh takes
// effect for chunking within this window. Note a message already stuck in
// autowalimpls' physical retry loop never re-reads config regardless --
// that exposure is pre-existing, and the cache only widens it by this window
// for newly arriving appends.
const chunkPayloadSizeRefresh = time.Second

// chunkPayloadSize reports the physical record budget per WAL record: the
// active backend's enforced limit, or Woodpecker's configured Milvus chunk
// threshold, minus reserve headroom for framing and bounded metadata added
// during append. A zero value disables chunking because no
// limit/threshold is configured (RocksMQ or an unrecognized WAL); bounded WAL
// configuration is normalized to at least 256 KiB before reaching this path.
//
// Served from a cache refreshed at most once per chunkPayloadSizeRefresh:
// GetConfig traverses two concurrent lookup structures plus source resolution,
// which is not per-append work the hot path should pay.
func (w *walAdaptorImpl) chunkPayloadSize() int {
	now := time.Now().UnixNano()
	last := w.chunkPayloadSizeAt.Load()
	if last != 0 && now-last < int64(chunkPayloadSizeRefresh) {
		return int(w.chunkPayloadSizeValue.Load())
	}
	size := w.computeChunkPayloadSize()
	w.chunkPayloadSizeValue.Store(int64(size))
	w.chunkPayloadSizeAt.Store(now)
	return size
}

func (w *walAdaptorImpl) computeChunkPayloadSize() int {
	walName := w.rwWALImpls.WALName()
	params := paramtable.Get()
	maxMessageSize := params.WALMaxMessageSize(walName.String())
	_, reserve := params.PulsarCfg.GetMessageSizeLimitsFor(maxMessageSize)
	if maxMessageSize <= 0 || reserve < 0 || reserve >= maxMessageSize {
		return 0
	}
	return maxMessageSize - reserve
}

// appendOne observes one call into the WAL implementation, including all of
// autowalimpls' internal retries. A successful append must remain successful so
// the interceptors can complete their in-memory state transitions.
func (w *walAdaptorImpl) appendOne(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
	if message.HasCipherExpected(msg) {
		return nil, status.NewUnrecoverableError("refusing to persist unencrypted message carrying cipher expected marker")
	}
	ctx, span := message.StartSpanForMessage(ctx, msg, message.SpanNameWALAppendImpl)
	defer span.End()
	message.OverwriteTraceContext(ctx, msg)
	id, err := w.rwWALImpls.Append(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return id, err
}

// AppendAsync writes a record to the log asynchronously.
func (w *walAdaptorImpl) AppendAsync(ctx context.Context, msg message.MutableMessage, cb func(*wal.AppendResult, error)) {
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		cb(nil, status.NewOnShutdownError("wal is on shutdown"))
		return
	}

	// Submit async append to a background execution pool.
	_ = w.appendExecutionPool.Submit(func() (struct{}, error) {
		defer w.lifetime.Done()

		msgID, err := w.Append(ctx, msg)
		cb(msgID, err)
		return struct{}{}, nil
	})
}

// Close overrides Scanner Close function.
func (w *walAdaptorImpl) Close() {
	if w.readSide != nil {
		// Full retirement also stops the replica scanner and its runtime.
		w.readSide.availableCancel()
	}
	w.closeWriter()
	if w.readSide != nil {
		w.readSide.Close()
	}
}

func (w *walAdaptorImpl) closeWriter() {
	w.cancelWriter()
	if w.replicaViews != nil {
		w.replicaViews.Stop()
	}
	w.Logger().Info(context.TODO(), "wal begin to close, start graceful close...")
	// graceful close the interceptors before wal closing.
	w.interceptorBuildResult.GracefulCloseFunc()
	w.Logger().Info(context.TODO(), "wal graceful close done, wait for operation to be finished...")

	// begin to close the wal.
	w.lifetime.SetState(typeutil.LifetimeStateStopped)
	cancelAvailable := w.forceCancelAfterGracefulTimeout()
	if w.readSide == nil && w.queryViewHandler != nil {
		// Recovery waiters hold a lifetime reference. Wake them before waiting
		// for in-flight operations, without releasing their query resources yet.
		w.queryViewHandler.StopQueryAcquisition()
	}
	w.lifetime.Wait()
	cancelAvailable()
	if w.queryViewHandler != nil && w.readSide == nil {
		w.queryViewHandler.CloseForHandoff()
	}

	// close the recovery-owned persistence path.
	w.Logger().Info(context.TODO(), "wal begin to close recovery storage...")
	if w.param.RecoveryStorage != nil {
		w.param.RecoveryStorage.Close()
	}
	if w.replicaPublisher != nil {
		w.replicaPublisher.Close()
	}
	if w.replicaBuffer != nil {
		w.replicaBuffer.Close()
	}

	w.Logger().Info(context.TODO(), "wal begin to close scanners...")

	// close all wal instances.
	w.scanners.Range(func(id int64, s wal.Scanner) bool {
		s.Close()
		mlog.Info(context.TODO(), "close scanner by wal adaptor", mlog.Int64("id", id), mlog.Any("channel", w.Channel()))
		return true
	})

	w.Logger().Info(context.TODO(), "scanner close done, close inner wal...")
	w.rwWALImpls.Close()

	w.Logger().Info(context.TODO(), "wal close done, close interceptors...")
	w.interceptorBuildResult.Close()

	w.Logger().Info(context.TODO(), "close the write ahead buffer...")
	w.param.WriteAheadBuffer.Close()

	w.Logger().Info(context.TODO(), "close the segment assignment manager...")
	w.param.ShardManager.Close()

	w.Logger().Info(context.TODO(), "call wal cleanup function...")
	w.cleanup()
	w.Logger().Info(context.TODO(), "wal closed")

	// close all metrics.
	w.scanMetrics.Close()
	w.writeMetrics.Close()

	// close the rate limit component.
	w.WALRateLimitComponent.Close()

	if w.appendExecutionPool != nil {
		w.appendExecutionPool.Release()
	}
}

type interceptorBuildResult struct {
	Interceptor       interceptors.InterceptorWithReady
	GracefulCloseFunc gracefulCloseFunc
}

func (r interceptorBuildResult) Close() {
	r.Interceptor.Close()
}

// newWALWithInterceptors creates a new wal with interceptors.
func buildInterceptor(builders []interceptors.InterceptorBuilder, param *interceptors.InterceptorBuildParam) interceptorBuildResult {
	// Build all interceptors.
	builtIterceptors := make([]interceptors.Interceptor, 0, len(builders))
	for _, b := range builders {
		builtIterceptors = append(builtIterceptors, b.Build(param))
	}
	return interceptorBuildResult{
		Interceptor: interceptors.NewChainedInterceptor(builtIterceptors...),
		GracefulCloseFunc: func() {
			for _, i := range builtIterceptors {
				if c, ok := i.(interceptors.InterceptorWithGracefulClose); ok {
					c.GracefulClose()
				}
			}
		},
	}
}

func buildInterceptorsAndReleaseInitialSnapshot(
	builders []interceptors.InterceptorBuilder,
	param *interceptors.InterceptorBuildParam,
) interceptorBuildResult {
	result := buildInterceptor(builders, param)
	param.InitialRecoverSnapshot = nil
	return result
}

func (w *walAdaptorImpl) TransformLog() wal.TransformLogAccesser {
	return w.viewResourceManager
}
