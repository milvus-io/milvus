package redo

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestTargetResourceWait(t *testing.T) {
	for _, outcome := range []string{"ready", "cancel", "shutdown"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			writerDone := make(chan struct{})
			impl := &redoAppendInterceptor{writerDone: writerDone}
			msg := message.NewDeleteMessageBuilderV1().WithVChannel("p_1v0").WithHeader(&message.DeleteMessageHeader{}).WithBody(&message.DeleteRequest{}).MustBuildMutable()
			ready := make(chan struct{})
			attempts := 0
			id, err := impl.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				attempts++
				if attempts == 1 {
					switch outcome {
					case "ready":
						close(ready)
					case "cancel":
						cancel()
					case "shutdown":
						close(writerDone)
					}
					return nil, &interceptors.WaitForWALResource{Ready: ready}
				}
				if attempts == 2 {
					return nil, ErrRedo
				}
				return walimplstest.NewTestMessageID(3), nil
			})
			if outcome == "ready" {
				require.NoError(t, err)
				require.Equal(t, walimplstest.NewTestMessageID(3), id)
				require.Equal(t, 3, attempts)
			} else {
				require.Error(t, err)
				require.Nil(t, id)
				require.Equal(t, 1, attempts)
			}
		})
	}
}
