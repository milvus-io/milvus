package message_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestSplitTargetOrdinalPresence(t *testing.T) {
	for _, ordinal := range []*uint32{nil, proto.Uint32(0), proto.Uint32(1)} {
		name := ""
		if ordinal != nil {
			name = []string{"target-a", "target-b"}[*ordinal]
		}
		for _, header := range []proto.Message{
			&message.InsertMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name},
			&message.DeleteMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name},
			&message.CreateSegmentMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name},
		} {
			wire, err := proto.Marshal(header)
			require.NoError(t, err)
			got := header.ProtoReflect().New()
			require.NoError(t, proto.Unmarshal(wire, got.Interface()))
			require.True(t, proto.Equal(header, got.Interface()))
			field := got.Descriptor().Fields().ByName("split_target_ordinal")
			require.Equal(t, ordinal != nil, got.Has(field))
		}
		msg := message.NewInsertMessageBuilderV1().WithHeader(&message.InsertMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name}).
			WithBody(&msgpb.InsertRequest{}).WithVChannel("source").MustBuildMutable()
		require.Equal(t, "source", msg.VChannel())
		require.Equal(t, ordinal, message.MustAsMutableInsertMessageV1(msg).Header().SplitTargetOrdinal)
	}
}

func TestSplitControlMessageSemantics(t *testing.T) {
	for _, typ := range []message.MessageType{
		message.MessageTypePrepareSplit, message.MessageTypeAbortSplit, message.MessageTypeFenceSplit,
		message.MessageTypeActivateSplit, message.MessageTypeRetireSplitShard,
	} {
		require.True(t, typ.Valid())
		require.True(t, typ.IsExclusiveRequired())
		require.False(t, typ.IsSelfControlled())
	}
	source := "source"
	channels := []string{source, "target-a", "target-b"}
	_, err := message.NewActivateSplitMessageBuilderV2().WithHeader(&message.ActivateSplitMessageHeader{}).
		WithBody(&message.ActivateSplitMessageBody{}).WithBroadcast(channels).BuildBroadcast()
	require.Error(t, err)

	activate := message.NewActivateSplitMessageBuilderV2().WithHeader(&message.ActivateSplitMessageHeader{
		CollectionId: 5, SplitTaskId: 7, SourceVchannel: source, TargetVchannels: channels[1:], FenceTimeTick: 40,
	}).WithBody(&message.ActivateSplitMessageBody{}).WithBroadcast(channels).MustBuildBroadcast()
	copies := activate.WithBroadcastID(9).SplitIntoMutableMessage()
	require.Len(t, copies, 3)
	for _, copy := range copies {
		require.False(t, copy.IsUnreplicable())
		require.Equal(t, uint64(40), copy.BarrierTimeTick())

		id := walimplstest.NewTestMessageID(1)
		immutable := copy.WithTimeTick(41).WithLastConfirmed(id).IntoImmutableMessage(id)
		replica := message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("", immutable))
		require.Zero(t, replica.BarrierTimeTick())
		replica.WithBarrierTimeTick(18)
		require.Equal(t, uint64(18), replica.BarrierTimeTick())
	}
	retire := message.NewRetireSplitShardMessageBuilderV2().WithHeader(&message.RetireSplitShardMessageHeader{
		CollectionId: 5, SplitTaskId: 7, SourceVchannel: source,
	}).WithBody(&message.RetireSplitShardMessageBody{}).WithVChannel(source).MustBuildMutable()
	require.True(t, retire.IsUnreplicable())
}
