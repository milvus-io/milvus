package registry

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// MessageAckOnceCallback is the callback function for the message type.
// It will be called when the message is acked by streamingnode at one channel at a time.
type (
	MessageAckOnceCallback[H proto.Message, B proto.Message] = func(ctx context.Context, result message.AckResult[H, B]) error
	// ResolvedMessageAckOnceCallback is an ack-once callback whose registration
	// future has already been resolved. Resolving and invoking are deliberately
	// separate so callers can wait for component registration without holding
	// task-local locks.
	ResolvedMessageAckOnceCallback     func(ctx context.Context, msg message.ImmutableMessage) error
	ResolvedMessageAckOnceMetaCallback func(context.Context, message.ImmutableMessage, *viewpb.DataVersion) (*anypb.Any, error)
	messageInnerAckOnceCallback        = ResolvedMessageAckOnceMetaCallback
)

// messageAckOnceCallbacks is the map of message type to the ack once callback function.
// Protected by messageAckOnceCallbacksMu for concurrent access from tests (ResetRegistration)
// and broadcaster goroutines (CallMessageAckOnceCallbacks).
var (
	messageAckOnceCallbacksMu sync.RWMutex
	messageAckOnceCallbacks   map[message.MessageTypeWithVersion]*syncutil.Future[messageInnerAckOnceCallback]
)

// registerMessageAckOnceCallback registers the ack once callback function for the message type.
func registerMessageAckOnceCallback[H proto.Message, B proto.Message](callback MessageAckOnceCallback[H, B]) {
	registerMessageAckOnceMetaCallback(func(ctx context.Context, result message.AckResult[H, B]) (proto.Message, error) {
		return nil, callback(ctx, result)
	})
}

// registerMessageAckOnceMetaCallback adapts typed business metadata to opaque Any.
func registerMessageAckOnceMetaCallback[H proto.Message, B proto.Message](callback func(context.Context, message.AckResult[H, B]) (proto.Message, error)) {
	typ := message.MustGetMessageTypeWithVersion[H, B]()
	messageAckOnceCallbacksMu.RLock()
	future, ok := messageAckOnceCallbacks[typ]
	messageAckOnceCallbacksMu.RUnlock()
	if !ok {
		panic(fmt.Sprintf("the future of ack once callback for type %s is not registered", typ))
	}
	if future.Ready() {
		return
	} // Test registrations may repeat.
	future.Set(func(ctx context.Context, msg message.ImmutableMessage, version *viewpb.DataVersion) (*anypb.Any, error) {
		result, err := callback(ctx, message.AckResult[H, B]{AckDataVersion: version, Message: message.MustAsSpecializedImmutableMessage[H, B](msg)})
		if err != nil || result == nil {
			return nil, err
		}
		metadata, err := anypb.New(result)
		if err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "invalid AckOnce metadata")
		}
		return metadata, nil
	})
}

// CallMessageAckOnceCallbacks calls the ack callback function for the message type in batch.
func CallMessageAckOnceCallbacks(ctx context.Context, msgs ...message.ImmutableMessage) error {
	if len(msgs) == 0 {
		return nil
	}
	if len(msgs) == 1 {
		return callMessageAckOnceCallback(ctx, msgs[0])
	}
	wg := &sync.WaitGroup{}
	wg.Add(len(msgs))
	errc := make(chan error, len(msgs))
	for _, msg := range msgs {
		msg := msg
		go func() {
			defer wg.Done()
			errc <- callMessageAckOnceCallback(ctx, msg)
		}()
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		if err != nil {
			return err
		}
	}
	return nil
}

// ResolveMessageAckOnceCallback waits until the ack-once callback for typ is
// registered. A nil callback means the message type has no ack-once callback.
func ResolveMessageAckOnceCallback(ctx context.Context, typ message.MessageTypeWithVersion) (ResolvedMessageAckOnceCallback, error) {
	callback, err := ResolveMessageAckOnceMetaCallback(ctx, typ)
	if err != nil || callback == nil {
		return nil, err
	}
	return func(ctx context.Context, msg message.ImmutableMessage) error {
		_, err := callback(ctx, msg, nil)
		return err
	}, nil
}

// ResolveMessageAckOnceMetaCallback resolves registration without task locks.
func ResolveMessageAckOnceMetaCallback(ctx context.Context, typ message.MessageTypeWithVersion) (ResolvedMessageAckOnceMetaCallback, error) {
	messageAckOnceCallbacksMu.RLock()
	callbackFuture, ok := messageAckOnceCallbacks[typ]
	messageAckOnceCallbacksMu.RUnlock()
	if !ok {
		return nil, nil
	}
	callback, err := callbackFuture.GetWithContext(ctx)
	if err != nil {
		return nil, merr.Wrap(err, "when waiting callback registered")
	}
	return callback, nil
}

// CallResolvedMessageAckOnceCallbacks invokes a callback that has already been
// resolved. Multiple messages retain the existing parallel invocation behavior.
func CallResolvedMessageAckOnceCallbacks(ctx context.Context, callback ResolvedMessageAckOnceCallback, msgs ...message.ImmutableMessage) error {
	if callback == nil || len(msgs) == 0 {
		return nil
	}
	if len(msgs) == 1 {
		return callback(ctx, msgs[0])
	}
	wg := &sync.WaitGroup{}
	wg.Add(len(msgs))
	errc := make(chan error, len(msgs))
	for _, msg := range msgs {
		msg := msg
		go func() {
			defer wg.Done()
			errc <- callback(ctx, msg)
		}()
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		if err != nil {
			return err
		}
	}
	return nil
}

// callMessageAckOnceCallback calls the ack once callback function for the message type.
func callMessageAckOnceCallback(ctx context.Context, msg message.ImmutableMessage) error {
	callback, err := ResolveMessageAckOnceCallback(ctx, msg.MessageTypeWithVersion())
	if err != nil {
		return err
	}
	return CallResolvedMessageAckOnceCallbacks(ctx, callback, msg)
}
