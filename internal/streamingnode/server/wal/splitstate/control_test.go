package splitstate

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestSplitLifecycleAndOrdinal(t *testing.T) {
	c := control(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}})
	source, err := c.Next(message.MessageTypePrepareShardSplit, "s", 10, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, source.VChannelState)
	_, err = Target(source, "s", nil, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	_, err = Target(source, "s", &message.SplitTarget{Ordinal: 1, Vchannel: "primary-b"}, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	tag, err := Target(source, "s", &message.SplitTarget{Ordinal: 1, Vchannel: "primary-b"}, true)
	require.NoError(t, err)
	require.Equal(t, "b", tag)
	tag, err = Target(source, "s", &message.SplitTarget{Ordinal: 0, Vchannel: "a"}, false)
	require.NoError(t, err)
	require.Equal(t, "a", tag)

	activated, err := c.Next(message.MessageTypeSwitchShardSplit, "s", 21, source)
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED, activated.VChannelState)
	require.EqualValues(t, 21, activated.Split.SwitchTimeTick)
	_, err = Target(activated, "s", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	dup, err := c.Next(message.MessageTypeSwitchShardSplit, "s", 22, activated)
	require.NoError(t, err)
	require.Equal(t, activated.VChannelState, dup.VChannelState)
	require.Same(t, activated.Split, dup.Split)

	retired, err := c.Next(message.MessageTypeRetireSplitSource, "s", 24, activated)
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, retired.VChannelState)
	_, err = Target(retired, "s", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	target, err := c.Next(message.MessageTypePrepareShardSplit, "a", 12, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, target.VChannelState)
	_, err = Target(target, "a", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	_, err = c.Next(message.MessageTypeSwitchShardSplit, "a", 22, target)
	require.Error(t, err, "target switch without source switch_time_tick must be rejected")
	sw := control(&message.SwitchShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 21})
	on, err := sw.Next(message.MessageTypeSwitchShardSplit, "a", 22, target)
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_NORMAL, on.VChannelState)
	require.EqualValues(t, 21, on.Split.SwitchTimeTick)
	_, err = Target(on, "a", nil, false)
	require.NoError(t, err)
	_, err = Target(on, "a", &message.SplitTarget{Ordinal: 0, Vchannel: "a"}, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	_, err = c.Next(message.MessageTypePrepareShardSplit, "other", 10, State{})
	require.Error(t, err)
}

func TestSourceControlRedelivery(t *testing.T) {
	const source = "s"
	first := control(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: source, TargetVchannels: []string{"a", "b"}})
	other := control(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 8, SourceVchannel: source, TargetVchannels: []string{"c", "d"}})
	var state State
	applyTwice := func(c Control, kind message.MessageType, tick uint64) {
		t.Helper()
		next, err := c.Next(kind, source, tick, state)
		require.NoError(t, err)
		replay, err := c.Next(kind, source, tick+1, next)
		require.NoError(t, err)
		require.Equal(t, next.VChannelState, replay.VChannelState)
		require.True(t, proto.Equal(next.Split, replay.Split), "redelivery of %s at %d changed the first transition", kind, tick+1)
		state = replay
	}
	applyTwice(first, message.MessageTypePrepareShardSplit, 10)
	_, err := other.Next(message.MessageTypePrepareShardSplit, source, 12, state)
	require.Error(t, err)
	_, err = other.Next(message.MessageTypeSwitchShardSplit, source, 13, state)
	require.Error(t, err)
	_, err = first.Next(message.MessageTypeRetireSplitSource, source, 14, state)
	require.Error(t, err)
	applyTwice(first, message.MessageTypeSwitchShardSplit, 24)
	applyTwice(first, message.MessageTypeRetireSplitSource, 32)
	require.EqualValues(t, 24, state.Split.SwitchTimeTick)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, state.VChannelState)
}

func TestControlExtractionAndTargetGenesis(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "c"}
	id := walimplstest.NewTestMessageID(10)
	lcmID := walimplstest.NewTestMessageID(8)
	prepMut := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel("a").
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{100}}).MustBuildMutable().WithTimeTick(10).WithLastConfirmed(lcmID)
	actMut := message.NewSwitchShardSplitMessageBuilderV2().WithVChannel("s").
		WithHeader(&message.SwitchShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 20}).
		WithBody(&message.SwitchShardSplitMessageBody{}).MustBuildMutable().WithTimeTick(20).WithLastConfirmed(id)
	retMut := message.NewRetireSplitSourceMessageBuilderV2().WithVChannel("s").
		WithHeader(&message.RetireSplitSourceMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s"}).
		WithBody(&message.RetireSplitSourceMessageBody{}).MustBuildMutable().WithTimeTick(30).WithLastConfirmed(id)

	for _, m := range []message.MutableMessage{prepMut, actMut, retMut} {
		mc := Mutable(m)
		ic := Immutable(m.IntoImmutableMessage(id))
		require.EqualValues(t, 7, mc.GetSplitTaskId())
		require.EqualValues(t, 7, ic.GetSplitTaskId())
	}

	// Source shard persists PrepareLastConfirmedMessageId and PrepareTimeTick across Switch and Retire;
	// target shards never record a P_target MessageID as the source prepare anchor.
	prepImm := prepMut.IntoImmutableMessage(id)
	prepCtrl := Immutable(prepImm)
	require.True(t, proto.Equal(lcmID.IntoProto(), prepCtrl.PrepareLastConfirmedMessageID))

	srcState, err := prepCtrl.Next(message.MessageTypePrepareShardSplit, "s", 10, State{})
	require.NoError(t, err)
	require.EqualValues(t, 10, srcState.Split.GetPrepareTimeTick())
	require.True(t, proto.Equal(lcmID.IntoProto(), srcState.Split.GetPrepareLastConfirmedMessageId()))

	swState, err := Immutable(actMut.IntoImmutableMessage(id)).Next(message.MessageTypeSwitchShardSplit, "s", 20, srcState)
	require.NoError(t, err)
	require.EqualValues(t, 10, swState.Split.GetPrepareTimeTick())
	require.True(t, proto.Equal(lcmID.IntoProto(), swState.Split.GetPrepareLastConfirmedMessageId()))

	retState, err := Immutable(retMut.IntoImmutableMessage(id)).Next(message.MessageTypeRetireSplitSource, "s", 30, swState)
	require.NoError(t, err)
	require.EqualValues(t, 10, retState.Split.GetPrepareTimeTick())
	require.True(t, proto.Equal(lcmID.IntoProto(), retState.Split.GetPrepareLastConfirmedMessageId()))

	tgtState, err := prepCtrl.Next(message.MessageTypePrepareShardSplit, "a", 12, State{})
	require.NoError(t, err)
	require.Zero(t, tgtState.Split.GetPrepareTimeTick())
	require.Nil(t, tgtState.Split.GetPrepareLastConfirmedMessageId())

	genesis := TargetGenesis(prepImm)
	require.Equal(t, "a", genesis.VChannel())
	require.EqualValues(t, 4, genesis.Header().GetCollectionId())
	require.Equal(t, []int64{100}, genesis.Header().GetPartitionIds())
	require.Equal(t, "c", genesis.MustBody().GetCollectionSchema().GetName())
}

func TestValidateAdmission(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	splitMeta := &streamingpb.VChannelSplitState{
		SplitTaskId:     42,
		SourceVchannel:  src,
		TargetVchannels: []string{t1, t2},
	}
	normal := State{}
	preparingSrc := State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta}
	preparingTgt := State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, Split: splitMeta}
	fencedSrc := State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED, Split: splitMeta}
	retiredSrc := State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, Split: splitMeta}
	fencedStates := []State{preparingTgt, fencedSrc, retiredSrc}

	localTag := &message.SplitTarget{Ordinal: 0, Vchannel: t1}
	remoteTag := &message.SplitTarget{Ordinal: 0, Vchannel: "remote_10v1"}
	replHdr := &message.ReplicateHeader{
		ClusterID:              "primary",
		MessageID:              walimplstest.NewTestMessageID(1),
		LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
		TimeTick:               10,
		VChannel:               "remote_10v0",
	}

	buildDML := func(st *message.SplitTarget, replicated bool) []message.MutableMessage {
		insV1 := message.NewInsertMessageBuilderV1().WithVChannel(src).
			WithHeader(&message.InsertMessageHeader{CollectionId: 10}).
			WithBody(&msgpb.InsertRequest{CollectionID: 10})
		insV2 := message.NewInsertMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10}).
			WithBody(&message.InsertMessageBody{})
		upsert := message.NewUpsertMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.UpsertMessageHeader{CollectionId: 10}).
			WithBody(&message.UpsertMessageBody{})
		del := message.NewDeleteMessageBuilderV1().WithVChannel(src).
			WithHeader(&message.DeleteMessageHeader{CollectionId: 10}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 10})
		if st != nil {
			insV1 = insV1.WithSplitTarget(st)
			insV2 = insV2.WithSplitTarget(st)
			upsert = upsert.WithSplitTarget(st)
			del = del.WithSplitTarget(st)
		}
		msgs := []message.MutableMessage{insV1.MustBuildMutable(), insV2.MustBuildMutable(), upsert.MustBuildMutable(), del.MustBuildMutable()}
		if replicated {
			for i := range msgs {
				msgs[i] = msgs[i].WithReplicateHeader(replHdr)
			}
		}
		return msgs
	}

	for _, m := range buildDML(nil, false) {
		require.NoError(t, ValidateAdmission(m, normal))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingSrc)).IsRoutingStale())
		for _, f := range fencedStates {
			require.True(t, status.AsStreamingError(ValidateAdmission(m, f)).IsShardFenced())
		}
	}
	for _, m := range buildDML(localTag, false) {
		require.True(t, status.AsStreamingError(ValidateAdmission(m, normal)).IsRoutingStale())
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		for _, f := range fencedStates {
			require.True(t, status.AsStreamingError(ValidateAdmission(m, f)).IsShardFenced())
		}
	}
	for _, m := range buildDML(remoteTag, false) {
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingSrc)).IsRoutingStale())
	}
	for _, m := range buildDML(remoteTag, true) {
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, fencedSrc)).IsShardFenced())
	}

	buildUpdate := func(st *message.SplitTarget) message.MutableMessage {
		b := message.NewUpdateMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.UpdateMessageHeader{CollectionId: 10}).
			WithBody(&message.UpdateMessageBody{})
		if st != nil {
			b = b.WithSplitTarget(st)
		}
		return b.MustBuildMutable()
	}
	require.NoError(t, ValidateAdmission(buildUpdate(nil), normal))
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(localTag), normal)).IsRoutingStale())
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(nil), preparingSrc)).IsRoutingStale())
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(localTag), preparingSrc)).IsRoutingStale())
	for _, f := range fencedStates {
		require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(nil), f)).IsShardFenced())
		require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(localTag), f)).IsShardFenced())
	}

	txnAndCreate := []message.MutableMessage{
		message.NewCreateSegmentMessageBuilderV2().WithVChannel(src).WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 10}).WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable(),
		message.NewBeginTxnMessageBuilderV2().WithVChannel(src).WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable(),
		message.NewCommitTxnMessageBuilderV2().WithVChannel(src).WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable(),
	}
	for _, m := range txnAndCreate {
		require.NoError(t, ValidateAdmission(m, normal))
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		for _, f := range fencedStates {
			require.True(t, status.AsStreamingError(ValidateAdmission(m, f)).IsShardFenced())
		}
	}

	// ManualFlush and WAL-internal Flush remain admissible in all split states.
	alwaysAdmitted := []message.MutableMessage{
		message.NewManualFlushMessageBuilderV2().WithVChannel(src).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 10}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable(),
		message.NewFlushMessageBuilderV2().WithVChannel(src).WithSplitTarget(localTag).WithHeader(&message.FlushMessageHeader{CollectionId: 10}).WithBody(&message.FlushMessageBody{}).MustBuildMutable(),
	}
	for _, m := range alwaysAdmitted {
		for _, st := range []State{normal, preparingSrc, preparingTgt, fencedSrc, retiredSrc} {
			require.NoError(t, ValidateAdmission(m, st), st.VChannelState.String())
		}
	}
}
