package splitstate

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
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
