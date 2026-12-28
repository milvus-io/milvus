package broadcaster

import (
	"context"

	"go.opentelemetry.io/otel/codes"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type broadcasterWithRK struct {
	broadcaster    *broadcastTaskManager
	broadcastID    uint64
	controlChannel string
	unreplicable   bool // the message must be unreplicable, see WithUnreplicableResourceKeys.
	guards         *lockGuards
}

func (b *broadcasterWithRK) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	if b.unreplicable && !msg.IsUnreplicable() {
		// The guards are still the caller's here, so its Close() releases them.
		return nil, merr.WrapErrServiceInternalMsg("a broadcast started without the primary check must carry an unreplicable message, got %s", msg.MessageType())
	}

	// The idempotency decision lives in the manager, under the same lock that
	// registers the task: see getOrAddBroadcastTask. It used to live here, as a
	// lookup separate from the registration, with the resource keys this object
	// holds expected to keep two same-key requests apart in between. They do not,
	// whenever the lock names a different object than the scope does.
	//
	// Consume the guards up front: broadcast takes ownership on every path -- the
	// registered task owns them, or broadcast releases them itself -- so Close()
	// must stay a no-op from here on, panic paths included.
	guards := b.guards
	b.guards = nil

	// Stamping the header, opening the span and injecting the trace context all
	// operate on this call's own values, so they stay outside the manager lock.
	// Every broadcast goes to the control channel: its ack joins the task into the
	// ack callback scheduler, and its time tick orders the ack callbacks.
	// Keep a trace context in the broadcast message so that the DDL ack callback
	// can still extract it after the original caller span is long gone.
	msg = msg.OverwriteBroadcastHeader(b.broadcastID, guards.ResourceKeys()...)
	msg = message.WithBroadcastControlChannel(msg, b.controlChannel)
	ctx, span := message.StartSpanForMessage(ctx, msg, message.SpanNameWALBroadcast)
	defer span.End()
	message.InjectTraceContext(ctx, msg)

	result, err := b.broadcaster.broadcast(ctx, msg, b.broadcastID, guards)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		if IsBroadcastTaskNotCreated(err) && status.AsStreamingError(err).IsOnShutdown() {
			// On-shutdown classification boundaries across broadcast entry points:
			// - StartUnreplicableBroadcastWithResourceKeys wraps pre-acquisition shutdown
			//   from WithUnreplicableResourceKeys (StartBroadcastWithResourceKeys/WithResourceKeys
			//   does not return ON_SHUTDOWN).
			// - broadcasterWithRK.Broadcast wraps only pre-registration rejections
			//   (IsBroadcastTaskNotCreated && IsOnShutdown), which are safe for any caller
			//   to retry, while preserving the inner StreamingError and marker via Unwrap().
			// - Post-registration shutdown stays unwrapped here; callers carrying an
			//   idempotency key (e.g. datacoord broadcastManualFlush) opt into retry locally.
			err = merr.WrapErrServiceUnavailableErr(err, "broadcast unavailable")
		}
		return nil, err
	}
	return result, nil
}

func (b *broadcasterWithRK) Close() {
	if b.guards != nil {
		b.guards.Unlock()
	}
}
