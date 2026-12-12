package splitstate

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestSplitLifecycleAndOrdinal(t *testing.T) {
	c := control(&message.PrepareSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}})
	source, err := c.Next(message.MessageTypePrepareSplit, "s", 10, nil)
	require.NoError(t, err)
	_, err = Target(source, "s", nil, "", false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	_, err = Target(source, "s", proto.Uint32(1), "primary-b", false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	tag, err := Target(source, "s", proto.Uint32(1), "primary-b", true)
	require.NoError(t, err)
	require.Equal(t, "b", tag)
	aborted, err := c.Next(message.MessageTypeAbortSplit, "s", 11, source)
	require.NoError(t, err)
	_, err = Target(aborted, "s", nil, "", false)
	require.NoError(t, err)
	_, err = Target(aborted, "s", proto.Uint32(0), "a", false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	fence, err := c.Next(message.MessageTypeFenceSplit, "s", 15, source)
	require.NoError(t, err)
	_, err = Target(fence, "s", nil, "", false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	dup, err := c.Next(message.MessageTypeFenceSplit, "s", 19, fence)
	require.NoError(t, err)
	require.Same(t, fence, dup)
	_, err = c.Next(message.MessageTypeAbortSplit, "s", 20, fence)
	require.Error(t, err)
	activated, err := c.Next(message.MessageTypeActivateSplit, "s", 21, fence)
	require.NoError(t, err)
	retired, err := c.Next(message.MessageTypeRetireSplitShard, "s", 24, activated)
	require.NoError(t, err)
	require.Equal(t, etcdpb.ShardState_ShardRetired, retired.State)
	target, err := c.Next(message.MessageTypePrepareSplit, "a", 12, nil)
	require.NoError(t, err)
	_, err = Target(target, "a", nil, "", false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())
	_, err = c.Next(message.MessageTypeFenceSplit, "a", 15, target)
	require.Error(t, err)
	on, err := c.Next(message.MessageTypeActivateSplit, "a", 22, target)
	require.NoError(t, err)
	_, err = Target(on, "a", nil, "", false)
	require.NoError(t, err)
	_, err = c.Next(message.MessageTypePrepareSplit, "other", 10, nil)
	require.Error(t, err)
}

func TestSourceControlRedeliveryAcrossTasks(t *testing.T) {
	const source = "s"
	first := control(&message.PrepareSplitMessageHeader{CollectionId: 4, SplitTaskId: 7, SourceVchannel: source, TargetVchannels: []string{"a", "b"}})
	second := control(&message.PrepareSplitMessageHeader{CollectionId: 4, SplitTaskId: 8, SourceVchannel: source, TargetVchannels: []string{"c", "d"}})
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
	applyTwice(first, message.MessageTypePrepareSplit, 10)
	_, err := second.Next(message.MessageTypePrepareSplit, source, 12, state)
	require.Error(t, err)
	_, err = first.Next(message.MessageTypeActivateSplit, source, 13, state)
	require.Error(t, err)
	applyTwice(first, message.MessageTypeAbortSplit, 14)
	applyTwice(second, message.MessageTypePrepareSplit, 20)
	_, err = first.Next(message.MessageTypeFenceSplit, source, 22, state)
	require.Error(t, err)
	applyTwice(second, message.MessageTypeFenceSplit, 24)
	applyTwice(second, message.MessageTypeActivateSplit, 28)
	applyTwice(second, message.MessageTypeRetireSplitShard, 32)
	require.EqualValues(t, 20, state.PrepareTimeTick)
	require.EqualValues(t, 24, state.FenceTimeTick)
	require.EqualValues(t, 28, state.ActivateTimeTick)
	require.Equal(t, etcdpb.ShardState_ShardRetired, state.State)
}
