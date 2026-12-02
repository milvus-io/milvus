package growingruntime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestCatchupCancellationDoesNotAdvanceFrontiers(t *testing.T) {
	for _, build := range []func(*testing.T) message.ImmutableMessage{
		func(t *testing.T) message.ImmutableMessage {
			source := newTestAssignedInsertMessage(t, "ch", 100, 40)
			return message.NewInsertMessageBuilderV2().WithVChannel("ch").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, Partitions: message.MustAsImmutableInsertMessageV1(source).Header().Partitions}).WithBody(&message.InsertMessageBody{}).MustBuildMutable().WithTimeTick(40).WithLastConfirmedUseMessageID().IntoImmutableMessage(source.MessageID())
		},
		func(t *testing.T) message.ImmutableMessage {
			source := newTestAssignedInsertMessage(t, "ch", 100, 40)
			return message.NewUpsertMessageBuilderV2().WithVChannel("ch").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, Partitions: message.MustAsImmutableInsertMessageV1(source).Header().Partitions}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(40).WithLastConfirmedUseMessageID().IntoImmutableMessage(source.MessageID())
		},
		func(t *testing.T) message.ImmutableMessage { return newTestTransformDeleteMessage(t, "ch", 40) },
		func(t *testing.T) message.ImmutableMessage { return newTestInsertDeleteTxnMessage(t, "ch", 100, 40) },
	} {
		msg := build(t)
		t.Run(msg.MessageType().String(), func(t *testing.T) {
			r := newRuntime()
			defer r.Close()
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, r.ApplyCatchupEvent(ctx, walview.VChannelResourceEvent{Message: msg}), context.Canceled)
			require.Zero(t, r.appliedGrowingTimeTick.Load())
			require.Zero(t, r.appliedTransformTimeTick.Load())
			// A Txn may already have applied an earlier body; the owner discards all state.
		})
	}
}
