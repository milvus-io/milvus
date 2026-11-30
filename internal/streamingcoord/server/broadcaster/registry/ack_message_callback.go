package registry

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// MessageAckCallback is the callback function for the message type.
// It will be called when all the message are acked.
type (
	MessageAckCallback[H proto.Message, B proto.Message] = func(ctx context.Context, result message.BroadcastResult[H, B]) error
	messageInnerAckCallback                              = func(ctx context.Context, msg message.BroadcastMutableMessage, result map[string]*message.AppendResult) error
)

// AckCallbackRejection ends a broadcast with a caller-visible error. A
// callback can reject only if it has left the operation unapplied.
type AckCallbackRejection struct{ error }

func (r *AckCallbackRejection) Unwrap() error { return r.error }

// RejectAckCallback reports a rejection. Ordinary errors retry the callback.
func RejectAckCallback(err error) error { return &AckCallbackRejection{err} }

// messageAckCallbacks is the map of message type to the callback function.
// Protected by messageAckCallbacksMu for concurrent access from tests (ResetRegistration)
// and broadcaster goroutines (CallMessageAckCallback).
var (
	messageAckCallbacksMu sync.RWMutex
	messageAckCallbacks   map[message.MessageTypeWithVersion]*syncutil.Future[messageInnerAckCallback]
)

// registerMessageAckCallback registers the callback function for the message type.
func registerMessageAckCallback[H proto.Message, B proto.Message](callback MessageAckCallback[H, B]) {
	typ := message.MustGetMessageTypeWithVersion[H, B]()
	messageAckCallbacksMu.RLock()
	future, ok := messageAckCallbacks[typ]
	messageAckCallbacksMu.RUnlock()
	if !ok {
		panic(fmt.Sprintf("the future of message callback for type %s is not registered", typ))
	}
	if future.Ready() {
		// only for test, the register callback should be called once and only once
		return
	}
	future.Set(func(ctx context.Context, msgs message.BroadcastMutableMessage, result map[string]*message.AppendResult) error {
		return callback(ctx, message.BroadcastResult[H, B]{
			Message: message.MustAsSpecializedBroadcastMessage[H, B](msgs),
			Results: result,
		})
	})
}

// CallMessageAckCallback calls the callback function for the message type.
func CallMessageAckCallback(ctx context.Context, msg message.BroadcastMutableMessage, result map[string]*message.AppendResult) error {
	version := msg.MessageTypeWithVersion()
	messageAckCallbacksMu.RLock()
	callbackFuture, ok := messageAckCallbacks[version]
	messageAckCallbacksMu.RUnlock()
	if !ok {
		// No callback need tobe called, return nil
		return nil
	}
	callback, err := callbackFuture.GetWithContext(ctx)
	if err != nil {
		return merr.Wrap(err, "when waiting callback registered")
	}
	return callback(ctx, msg, result)
}
