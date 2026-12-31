package timetick

import (
	"context"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/ack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/inspector"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// timeTickSyncOperator is a time tick sync operator.
var _ inspector.TimeTickSyncOperator = &timeTickSyncOperator{}

// NewTimeTickSyncOperator creates a new time tick sync operator.
func newTimeTickSyncOperator(param *interceptors.InterceptorBuildParam) *timeTickSyncOperator {
	metrics := metricsutil.NewTimeTickMetrics(param.ChannelInfo.Name)
	var recovered []*ack.AckDetail
	if param.InitialRecoverSnapshot != nil && param.InitialRecoverSnapshot.TxnBuffer != nil {
		for id, builder := range param.InitialRecoverSnapshot.TxnBuffer.GetUncommittedMessageBuilder() {
			session, err := param.TxnManager.GetSessionOfTxn(id)
			if err != nil {
				panic(err) // The manager and ACK state are built from the same startup snapshot.
			}
			begin, bodies := builder.Messages()
			for _, msg := range append([]message.ImmutableMessage{begin}, bodies...) {
				recovered = append(recovered, &ack.AckDetail{
					Message: msg, TxnSession: session,
					// The barrier fences every old-writer append, including its
					// transient concurrency boundary that is not recorded in WAL.
					EndTimestamp: param.LastTimeTickMessage.TimeTick(),
				})
			}
		}
	}
	return &timeTickSyncOperator{
		logger: resource.Resource().Logger().With(
			mlog.FieldComponent("timetick-sync"),
			mlog.Any("pchannel", param.ChannelInfo),
		),
		interceptorBuildParam: param,
		ackManager:            ack.NewAckManager(param.LastTimeTickMessage.TimeTick(), param.LastConfirmedMessageID, metrics, recovered...),
		ackDetails:            ack.NewAckDetails(),
		sourceID:              paramtable.GetNodeID(),
		metrics:               metrics,
	}
}

// timeTickSyncOperator is a time tick sync operator.
type timeTickSyncOperator struct {
	logger                *mlog.Logger
	interceptorBuildParam *interceptors.InterceptorBuildParam // interceptor build param.
	ackManager            *ack.AckManager                     // ack manager.
	ackDetails            *ack.AckDetails                     // all acknowledged details, all acked messages but not sent to wal will be kept here.
	sourceID              int64                               // source id of the time tick sync operator.
	metrics               *metricsutil.TimeTickMetrics
	walShutdownOrFenced   atomic.Bool
	lastPublishedTick     uint64
}

// Channel returns the pchannel info.
func (impl *timeTickSyncOperator) Channel() types.PChannelInfo {
	return impl.interceptorBuildParam.ChannelInfo
}

// WriteAheadBuffer returns the write ahead buffer.
func (impl *timeTickSyncOperator) WriteAheadBuffer() wab.ROWriteAheadBuffer {
	return impl.interceptorBuildParam.WriteAheadBuffer
}

// MVCCManager returns the mvcc manager.
func (impl *timeTickSyncOperator) MVCCManager() *mvcc.MVCCManager {
	return impl.interceptorBuildParam.MVCCManager
}

func (impl *timeTickSyncOperator) Sync(ctx context.Context, persisted bool) {
	_, _ = impl.sync(ctx, syncRequest{persist: persisted})
}

func (impl *timeTickSyncOperator) SyncWithQueryBarriers(ctx context.Context, persisted bool, barriers map[string]uint64) (map[string]uint64, error) {
	published, _, err := impl.syncBarriers(ctx, syncRequest{persist: persisted, barriers: barriers})
	return published, err
}

// SyncRecoveryBarrier shares the confirmed prefix with pending scoped barriers.
// A blocked ACK prefix yields no publication, even after a previous successful sync.
func (impl *timeTickSyncOperator) SyncRecoveryBarrier(ctx context.Context, barriers map[string]uint64) (map[string]uint64, bool, error) {
	return impl.syncBarriers(ctx, syncRequest{persist: true, recovery: true, barriers: barriers})
}

type syncRequest struct {
	persist  bool
	recovery bool
	barriers map[string]uint64
}

func (impl *timeTickSyncOperator) syncBarriers(ctx context.Context, req syncRequest) (map[string]uint64, bool, error) {
	tick, err := impl.sync(ctx, req)
	if err != nil || tick == 0 {
		return nil, false, err
	}
	published := make(map[string]uint64, len(req.barriers))
	for channel := range req.barriers {
		published[channel] = tick
	}
	return published, true, nil
}

func (impl *timeTickSyncOperator) sync(ctx context.Context, req syncRequest) (uint64, error) {
	impl.interceptorBuildParam.TimeTickSyncMu.Lock()
	defer impl.interceptorBuildParam.TimeTickSyncMu.Unlock()
	if impl.walShutdownOrFenced.Load() {
		// skip append tt msg to a shutdown or fenced wal
		return 0, status.NewChannelFenced(impl.Channel().Name)
	}

	// Sync operation cannot trigger until isReady.
	wal, err := impl.interceptorBuildParam.WAL.GetWithContext(ctx)
	if err != nil {
		impl.logger.Warn(ctx, "unreachable: get wal failed", mlog.Err(err))
		return 0, err
	}

	var target uint64
	for _, tick := range req.barriers {
		target = max(target, tick)
	}
	if target > impl.lastPublishedTick {
		if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, target); err != nil {
			return 0, err
		}
	}
	impl.lastPublishedTick = 0

	err = impl.sendTsMsg(ctx, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendResult, err := wal.Append(ctx, msg)
		if err != nil {
			return nil, err
		}
		return appendResult.MessageID, nil
	}, req)
	if err != nil {
		impl.logger.Warn(ctx, "send time tick sync message failed", mlog.Err(err))
		if s := status.AsStreamingError(err); s.IsFenced() || s.IsOnShutdown() {
			impl.walShutdownOrFenced.Store(true)
		}
		return 0, err
	}
	return impl.lastPublishedTick, nil
}

// AckManager returns the ack manager.
func (impl *timeTickSyncOperator) AckManager() *ack.AckManager {
	return impl.ackManager
}

// WaitConfirmed waits for the appends that keep the ACK prefix below target.
func (impl *timeTickSyncOperator) WaitConfirmed(ctx context.Context, target uint64) error {
	return impl.ackManager.WaitConfirmed(ctx, target)
}

// Close close the time tick sync operator.
func (impl *timeTickSyncOperator) Close() {
	impl.metrics.Close()
}

// sendTsMsg sends first timestamp message to wal.
// TODO: TT lag warning.
func (impl *timeTickSyncOperator) sendTsMsg(ctx context.Context, appender func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error), req syncRequest) error {
	// Sync the timestamp acknowledged details.
	impl.syncAcknowledgedDetails(ctx)

	if impl.ackDetails.Empty() {
		// No acknowledged info can be sent.
		// Some message sent operation is blocked, new TT cannot be pushed forward.
		return nil
	}

	// Construct time tick message.
	ts := impl.ackDetails.LastAllAcknowledgedTimestamp()
	lastConfirmedMessageID := impl.ackDetails.EarliestLastConfirmedMessageID()
	req.persist = !impl.ackDetails.IsNoPersistedMessage() || req.persist

	return impl.sendTsMsgToWAL(ctx, ts, lastConfirmedMessageID, req, appender)
}

// sendTsMsgToWAL publishes the confirmed prefix and delivers it to the WAB.
func (impl *timeTickSyncOperator) sendTsMsgToWAL(ctx context.Context,
	ts uint64,
	lastConfirmedMessageID message.MessageID,
	req syncRequest,
	appender func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error),
) error {
	persist := req.persist
	// Legacy readers consume scoped barriers from WAB, and every reader advances
	// at a durable RecoveryBarrier. Otherwise replica readers follow persisted
	// data only, so publish the ACK prefix and its actual data frontiers. An idle
	// read then needs no WAL record.
	var channels []string
	if req.recovery || impl.Channel().WALReplicaID == 0 {
		channels = slices.Sorted(maps.Keys(req.barriers))
	}
	var msg message.MutableMessage
	switch {
	case req.recovery:
		msg = message.NewRecoveryBarrierMessageBuilderV2().
			WithHeader(&message.RecoveryBarrierMessageHeader{}).
			WithBody(&message.RecoveryBarrierMessageBody{}).
			WithAllVChannel().MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(lastConfirmedMessageID)
	case len(channels) > 0:
		// All pending scopes share one confirmation. Its properties must fit one
		// physical record; WAL admission/append panic if that invariant is broken.
		builder := message.NewMVCCBarrierMessageBuilderV2().
			WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: channels}).
			WithBody(&message.MVCCBarrierMessageBody{}).WithAllVChannel()
		if !persist {
			builder.WithNotPersisted()
		}
		msg = builder.MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(lastConfirmedMessageID)
	default:
		msg = NewTimeTickMsg(ts, lastConfirmedMessageID, impl.sourceID, persist)
	}
	if !persist {
		// there's no persisted message, so no need to send persistent time tick message.
		// With the hint of not persisted message, the underlying wal will not persist it.
		// but the interceptors will still be triggered.
		ctx = utility.WithNotPersisted(ctx, &utility.NotPersistedHint{
			MessageID: lastConfirmedMessageID,
		})
	}

	// ACKed data already forms a complete durable prefix. Publish its query
	// targets before the confirmation can reach any WAL/WAB consumer and
	// expose a newer View. Queries still wait for runtime data visibility.
	impl.MVCCManager().QueryMVCC().Publish(func(yield func(message.ImmutableMessage, bool) bool) {
		impl.ackDetails.Range(func(detail *ack.AckDetail) bool {
			if detail.IsSync || detail.Err != nil {
				return true
			}
			insertOnly := detail.Message.MessageType() == message.MessageTypeCommitTxn && detail.TxnSession != nil && detail.TxnSession.IsInsertOnly()
			return yield(detail.Message, insertOnly)
		})
	}, ts, channels)

	// Append it to wal.
	msgID, err := appender(ctx, msg)
	if err != nil {
		return merr.Wrapf(err,
			"append time tick msg to wal failed, timestamp: %d, previous message counter: %d",
			impl.ackDetails.LastAllAcknowledgedTimestamp(),
			impl.ackDetails.Len(),
		)
	}

	// metrics updates
	impl.metrics.CountTimeTickSync(ts, persist)
	msgs := make([]message.ImmutableMessage, 0, impl.ackDetails.Len())
	impl.ackDetails.Range(func(detail *ack.AckDetail) bool {
		impl.metrics.CountSyncTimeTick(detail.IsSync)
		if !detail.IsSync && detail.Err == nil {
			msgs = append(msgs, detail.Message)
		}
		return true
	})
	tsMsg := msg.IntoImmutableMessage(msgID)
	// Add it into write ahead buffer.
	impl.interceptorBuildParam.WriteAheadBuffer.Append(msgs, tsMsg)

	impl.ackDetails.Clear()
	impl.lastPublishedTick = ts
	return nil
}

// syncAcknowledgedDetails syncs the timestamp acknowledged details.
func (impl *timeTickSyncOperator) syncAcknowledgedDetails(ctx context.Context) {
	// Sync up and get last confirmed timestamp.
	ackDetails, err := impl.ackManager.SyncAndGetAcknowledged(ctx)
	if err != nil {
		impl.logger.Warn(ctx, "sync timestamp ack manager failed", mlog.Err(err))
	}

	// Add ack details to ackDetails.
	impl.ackDetails.AddDetails(ackDetails)
}
