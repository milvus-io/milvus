package message_test

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSplitTargetOrdinalPresence(t *testing.T) {
	for _, ordinal := range []*uint32{nil, proto.Uint32(0), proto.Uint32(1)} {
		name := ""
		if ordinal != nil {
			name = []string{"target-a", "target-b"}[*ordinal]
		}
		for _, header := range []proto.Message{
			&message.InsertMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name},
			&message.InsertMessageHeaderV2{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name},
			&message.UpsertMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name},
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

		msgV2 := message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name}).
			WithBody(&message.InsertMessageBody{}).WithVChannel("source").MustBuildMutable()
		require.Equal(t, ordinal, message.MustAsMutableInsertMessageV2(msgV2).Header().SplitTargetOrdinal)
		require.Equal(t, name, message.MustAsMutableInsertMessageV2(msgV2).Header().GetSplitTargetVchannel())

		upsertV2 := message.NewUpsertMessageBuilderV2().WithHeader(&message.UpsertMessageHeader{SplitTargetOrdinal: ordinal, SplitTargetVchannel: name}).
			WithBody(&message.UpsertMessageBody{}).WithVChannel("source").MustBuildMutable()
		require.Equal(t, ordinal, message.MustAsMutableUpsertMessageV2(upsertV2).Header().SplitTargetOrdinal)
		require.Equal(t, name, message.MustAsMutableUpsertMessageV2(upsertV2).Header().GetSplitTargetVchannel())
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
	require.True(t, errors.Is(err, merr.ErrServiceInternal))
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))

	require.Panics(t, func() {
		_, _ = message.NewActivateSplitMessageBuilderV2().
			WithBody(&message.ActivateSplitMessageBody{}).WithBroadcast(channels).BuildBroadcast()
	})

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
	// Primary-cluster _btt must also be stripped on non-ActivateSplit replicated messages.
	insert := message.NewInsertMessageBuilderV1().WithHeader(&message.InsertMessageHeader{CollectionId: 5}).
		WithBody(&msgpb.InsertRequest{}).WithVChannel(source).MustBuildMutable()
	insert.WithBarrierTimeTick(55)
	require.Equal(t, uint64(55), insert.BarrierTimeTick())
	insertID := walimplstest.NewTestMessageID(2)
	insertImmutable := insert.WithTimeTick(56).WithLastConfirmed(insertID).IntoImmutableMessage(insertID)
	insertReplica := message.MustNewReplicateMessage("primary", message.ImmutableMessageToMilvusMessage("", insertImmutable))
	require.Zero(t, insertReplica.BarrierTimeTick())
	insertReplica.WithBarrierTimeTick(22)
	require.Equal(t, uint64(22), insertReplica.BarrierTimeTick())
	retire := message.NewRetireSplitShardMessageBuilderV2().WithHeader(&message.RetireSplitShardMessageHeader{
		CollectionId: 5, SplitTaskId: 7, SourceVchannel: source,
	}).WithBody(&message.RetireSplitShardMessageBody{}).WithVChannel(source).MustBuildMutable()
	require.True(t, retire.IsUnreplicable())
}

func TestSplitPreflushProtocol(t *testing.T) {
	key := message.NewSplitPreflushIdempotencyKey(17, 1)
	require.Equal(t, key, message.NewSplitPreflushIdempotencyKey(17, 1))
	require.NotEqual(t, key, message.NewCollectionScopedIdempotencyKey(17, "1"))
	require.NotEqual(t, key, message.NewSplitPreflushIdempotencyKey(17, 2))
	require.NotEqual(t, key, message.NewSplitPreflushIdempotencyKey(18, 1))
	for _, msg := range []proto.Message{
		&message.ManualFlushMessageHeader{CollectionId: 3, SplitTaskId: 17, SplitPreflushRound: 1, SegmentIds: []int64{9, 10}},
		&streamingpb.VChannelSplitState{SplitTaskId: 17, Preflush: &streamingpb.ShardSplitPreflushCheckpoint{Round: 1, TimeTick: 91, SealedSegmentIds: []int64{9, 10}}},
		&datapb.ShardSplitTaskInfo{
			TaskId:           17,
			PreflushCount:    1,
			PreflushTimeTick: 91,
			BaseRoutingImage: &etcdpb.SplitRoutingImage{
				ShardModulus:           2,
				NextVchannelIndex:      2,
				VirtualChannelNames:    []string{"s0", "s1"},
				PhysicalChannelNames:   []string{"p0", "p1"},
				ShardInfos:             []*etcdpb.CollectionShardInfo{{Residues: []uint32{0}}, {Residues: []uint32{1}}},
				PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadShardEpoch: 1, ReadVchannels: []string{"s0", "s1"}},
			},
			PreflushDataviewVersion: &viewpb.DataVersion{CompactVersion: 8},
		},
		&datapb.CompactionPlan{
			PlanID: 42,
			Type:   datapb.CompactionType_HashSplitCompaction,
			ShardSplit: &datapb.HashSplitRouting{
				TaskId:          17,
				SourceVchannel:  "s0",
				NewShardModulus: 4,
				TargetVchannels: []string{"t1", "t2"},
				TargetResidues:  map[string]*datapb.Uint32List{"t1": {Values: []uint32{0}}, "t2": {Values: []uint32{2}}},
			},
		},
		&datapb.CompactionTask{
			PlanID: 42,
			Type:   datapb.CompactionType_HashSplitCompaction,
			ShardSplit: &datapb.HashSplitRouting{
				TaskId:          17,
				SourceVchannel:  "s0",
				NewShardModulus: 4,
				TargetVchannels: []string{"t1", "t2"},
				TargetResidues:  map[string]*datapb.Uint32List{"t1": {Values: []uint32{0}}, "t2": {Values: []uint32{2}}},
			},
		},
		&streamingpb.VChannelMeta{
			Vchannel:             "t1",
			SplitGenesisTimeTick: 120,
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:     29,
				State:           etcdpb.ShardState_ShardPreparingSplit,
				SourceVchannel:  "t1",
				TargetVchannels: []string{"t3", "t4"},
				PrepareTimeTick: 240,
			},
		},
	} {
		raw, err := proto.Marshal(msg)
		require.NoError(t, err)
		decoded := msg.ProtoReflect().New().Interface()
		require.NoError(t, proto.Unmarshal(raw, decoded))
		require.True(t, proto.Equal(msg, decoded))
	}
}
