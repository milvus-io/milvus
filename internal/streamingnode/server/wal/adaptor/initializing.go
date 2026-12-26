package adaptor

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// newInterceptorParams seeds the live write path from the FINAL recovery barrier.
func newInterceptorParams(ctx context.Context, underlyingWALImpls walimpls.WALImpls, msg message.ImmutableMessage) *interceptors.InterceptorBuildParam {
	capacity := int(paramtable.Get().StreamingCfg.WALWriteAheadBufferCapacity.GetAsSize())
	keepalive := paramtable.Get().StreamingCfg.WALWriteAheadBufferKeepalive.GetAsDurationByParse()
	writeAheadBuffer := wab.NewWriteAheadBuffer(
		underlyingWALImpls.Channel().Name,
		resource.Resource().Logger().With(),
		capacity,
		keepalive,
		msg,
	)
	mvccManager := mvcc.NewMVCCManager(msg.TimeTick())
	return &interceptors.InterceptorBuildParam{
		Context:             ctx,
		ChannelInfo:         underlyingWALImpls.Channel(),
		WAL:                 syncutil.NewFuture[wal.WAL](),
		LastTimeTickMessage: msg,
		WriteAheadBuffer:    writeAheadBuffer,
		MVCCManager:         mvccManager,
	}
}

// sendFirstTimeTick sends the first timetick message to walimpls.
// It is used to
// 1. make a fence operation with the underlying walimpls
// 2. get position of wal to determine the end of current wal.
// 3. make all un-synced messages synced by the timetick message, so the un-synced messages can be seen by the recovery storage.
func sendFirstTimeTick(ctx context.Context, underlyingWALImpls walimpls.WALImpls, lastConfirmedMessageID message.MessageID) (msg message.ImmutableMessage, err error) {
	logger := resource.Resource().Logger().With(mlog.String("channel", underlyingWALImpls.Channel().String()))
	if lastConfirmedMessageID != nil {
		logger = logger.With(mlog.Stringer("lastConfirmedMessageID", lastConfirmedMessageID))
	}

	logger.Info(ctx, "start to sync first time tick")
	defer func() {
		if err != nil {
			logger.Error(ctx, "sync first time tick failed", mlog.Err(err))
			return
		}
		logger.Info(ctx, "sync first time tick done", mlog.String("msgID", msg.MessageID().String()), mlog.Uint64("timetick", msg.TimeTick()))
	}()

	barrier := message.NewRecoveryBarrierMessageBuilderV2().
		WithHeader(&message.RecoveryBarrierMessageHeader{}).
		WithBody(&message.RecoveryBarrierMessageBody{}).
		WithAllVChannel().
		MustBuildMutable()
	msg, err = appendStartupMessage(ctx, underlyingWALImpls, barrier, lastConfirmedMessageID)
	if err == nil && lastConfirmedMessageID != nil {
		// A resumed writer can have cached IDs older than the previous owner's
		// binlogs. Sealed V2 readers and index builders order files by log ID.
		resource.Resource().IDAllocator().Sync()
	}
	return msg, err
}

// The physical writer is fenced before startup appends bypass the interceptors.
func appendStartupMessage(ctx context.Context, w walimpls.WALImpls, msg message.MutableMessage, confirmed message.MessageID) (message.ImmutableMessage, error) {
	allocator := resource.Resource().TSOAllocator()
	allocator.Sync()
	ts, err := allocator.Allocate(ctx)
	if err != nil {
		return nil, merr.Wrap(err, "allocate timestamp failed")
	}
	msg = msg.WithTimeTick(ts)
	if confirmed != nil {
		msg = msg.WithLastConfirmed(confirmed)
	} else {
		msg = msg.WithLastConfirmedUseMessageID()
	}
	id, err := w.Append(ctx, msg)
	if err != nil {
		return nil, merr.Wrapf(err, "append startup %s", msg.MessageType())
	}
	return msg.IntoImmutableMessage(id), nil
}
