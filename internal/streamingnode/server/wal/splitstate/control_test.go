package splitstate

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestSplitLifecycleAndOrdinal(t *testing.T) {
	c := control(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}})
	source, err := c.Next(message.MessageTypePrepareShardSplit, "s", 10, nil)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardSplitSourcePreparing, source.State)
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
	require.Equal(t, etcdpb.ShardState_ShardFenced, activated.State)
	require.EqualValues(t, 21, activated.SwitchTimeTick)
	require.EqualValues(t, 21, activated.SwitchTimeTick)
	_, err = Target(activated, "s", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	dup, err := c.Next(message.MessageTypeSwitchShardSplit, "s", 22, activated)
	require.NoError(t, err)
	require.Same(t, activated, dup)

	retired, err := c.Next(message.MessageTypeRetireSplitSource, "s", 24, activated)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardRetired, retired.State)
	_, err = Target(retired, "s", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	target, err := c.Next(message.MessageTypePrepareShardSplit, "a", 12, nil)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardSplitTargetPreparing, target.State)
	_, err = Target(target, "a", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	on, err := c.Next(message.MessageTypeSwitchShardSplit, "a", 22, target)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardNormal, on.State)
	_, err = Target(on, "a", nil, false)
	require.NoError(t, err)
	_, err = Target(on, "a", &message.SplitTarget{Ordinal: 0, Vchannel: "a"}, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	_, err = c.Next(message.MessageTypePrepareShardSplit, "other", 10, nil)
	require.Error(t, err)
}

func TestSourceControlRedelivery(t *testing.T) {
	const source = "s"
	first := control(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: source, TargetVchannels: []string{"a", "b"}})
	other := control(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 8, SourceVchannel: source, TargetVchannels: []string{"c", "d"}})
	var state *streamingpb.VChannelSplitState
	applyTwice := func(c Control, kind message.MessageType, tick uint64) {
		t.Helper()
		next, err := c.Next(kind, source, tick, state)
		require.NoError(t, err)
		replay, err := c.Next(kind, source, tick+1, next)
		require.NoError(t, err)
		require.True(t, proto.Equal(next, replay), "redelivery of %s at %d changed the first transition", kind, tick+1)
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
	require.EqualValues(t, 10, state.PrepareTimeTick)
	require.EqualValues(t, 24, state.SwitchTimeTick)
	require.EqualValues(t, 24, state.SwitchTimeTick)
	require.Equal(t, etcdpb.ShardState_ShardRetired, state.State)
}

func TestControlExtractionAndTargetGenesis(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "c"}
	id := walimplstest.NewTestMessageID(10)
	prepMut := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel("a").
		WithHeader(&message.PrepareShardSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{100}}).MustBuildMutable().WithTimeTick(10).WithLastConfirmed(id)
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

	genesis := TargetGenesis(prepMut.IntoImmutableMessage(id))
	require.Equal(t, "a", genesis.VChannel())
	require.EqualValues(t, 4, genesis.Header().GetCollectionId())
	require.Equal(t, []int64{100}, genesis.Header().GetPartitionIds())
	require.Equal(t, "c", genesis.MustBody().GetCollectionSchema().GetName())
}
