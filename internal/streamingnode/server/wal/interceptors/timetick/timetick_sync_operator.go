package timetick

import (
	"context"
	"slices"
	"sync/atomic"

	"github.com/cockroachdb/errors"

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
	queryBarriers         map[string]uint64 // scoped frontiers for the current serialized Sync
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
	_, _ = impl.sync(ctx, persisted, nil)
}

func (impl *timeTickSyncOperator) SyncWithQueryBarriers(ctx context.Context, persisted bool, barriers map[string]uint64) (map[string]uint64, error) {
	tick, err := impl.sync(ctx, persisted, barriers)
	if err != nil || tick == 0 {
		return nil, err
	}
	published := make(map[string]uint64, len(barriers))
	for channel := range barriers {
		published[channel] = tick
	}
	return published, nil
}

func (impl *timeTickSyncOperator) sync(ctx context.Context, persisted bool, barriers map[string]uint64) (uint64, error) {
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
	for _, tick := range barriers {
		target = max(target, tick)
	}
	if target > impl.lastPublishedTick {
		if err := resource.Resource().TSOAllocator().BarrierUntil(ctx, target); err != nil {
			return 0, err
		}
	}
	impl.queryBarriers = barriers
	impl.lastPublishedTick = 0
	defer func() { impl.queryBarriers = nil }()

	err = impl.sendTsMsg(ctx, func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error) {
		appendResult, err := wal.Append(ctx, msg)
		if err != nil {
			return nil, err
		}
		return appendResult.MessageID, nil
	}, persisted)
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

// Close close the time tick sync operator.
func (impl *timeTickSyncOperator) Close() {
	impl.metrics.Close()
}

// sendTsMsg sends first timestamp message to wal.
// TODO: TT lag warning.
func (impl *timeTickSyncOperator) sendTsMsg(ctx context.Context, appender func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error), forcePersisted bool) error {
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
	persist := !impl.ackDetails.IsNoPersistedMessage() || forcePersisted || (len(impl.queryBarriers) > 0 && impl.Channel().WALReplicaID != 0)

	return impl.sendTsMsgToWAL(ctx, ts, lastConfirmedMessageID, persist, appender)
}

// sendPersistentTsMsg sends persistent time tick message to wal.
func (impl *timeTickSyncOperator) sendTsMsgToWAL(ctx context.Context,
	ts uint64,
	lastConfirmedMessageID message.MessageID,
	persist bool,
	appender func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error),
) error {
	var channels []string
	msg := NewTimeTickMsg(ts, lastConfirmedMessageID, impl.sourceID, persist)
	if len(impl.queryBarriers) != 0 {
		channels = make([]string, 0, len(impl.queryBarriers))
		for channel := range impl.queryBarriers {
			channels = append(channels, channel)
		}
		slices.Sort(channels)
		// All pending scopes share one confirmation. Its properties must fit one
		// physical record; WAL admission/append panic if that invariant is broken.
		builder := message.NewMVCCBarrierMessageBuilderV2().
			WithHeader(&message.MVCCBarrierMessageHeader{Vchannels: channels}).
			WithBody(&message.MVCCBarrierMessageBody{}).WithAllVChannel()
		if !persist {
			builder.WithNotPersisted()
		}
		msg = builder.MustBuildMutable().WithTimeTick(ts).WithLastConfirmed(lastConfirmedMessageID)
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
	query := impl.MVCCManager().QueryMVCC()
	query.Publish(func(yield func(message.ImmutableMessage, bool) bool) {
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
		return errors.Wrapf(err,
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
	query.Confirm(ts, persist)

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
