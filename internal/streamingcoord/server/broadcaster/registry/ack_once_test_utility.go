//go:build test && dynamic
// +build test,dynamic

package registry

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// PrepareAckOnceForTest installs an unresolved registration so tests can
// exercise the optional callback framework without a production subscriber.
func PrepareAckOnceForTest[H proto.Message, B proto.Message]() func(MessageAckOnceCallback[H, B]) {
	typ := message.MustGetMessageTypeWithVersion[H, B]()
	messageAckOnceCallbacksMu.Lock()
	defer messageAckOnceCallbacksMu.Unlock()
	messageAckOnceCallbacks[typ] = syncutil.NewFuture[messageInnerAckOnceCallback]()
	return registerMessageAckOnceCallback[H, B]
}
