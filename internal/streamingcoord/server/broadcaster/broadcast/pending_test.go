package broadcast

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	kvstreaming "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestHasPendingBroadcast(t *testing.T) {
	ResetBroadcaster()
	defer ResetBroadcaster()
	require.False(t, HasPendingBroadcast(42, message.MessageTypeTruncateCollection))
	require.Zero(t, PendingCommitImportAckTimeTick(42, 10, "p_42v0"))

	paramtable.Init()
	msg := message.NewTruncateCollectionMessageBuilderV2().
		WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 42}).
		WithBody(&message.TruncateCollectionMessageBody{}).
		WithBroadcast([]string{"p_42v0"}).MustBuildBroadcast().WithBroadcastID(7)
	commit := message.NewCommitImportMessageBuilderV2().
		WithHeader(&message.CommitImportMessageHeader{CollectionId: 42, JobId: 10}).
		WithBody(&message.CommitImportMessageBody{}).
		WithBroadcast([]string{"p_42v0", "p_42v1", "p_vcchan"}).MustBuildBroadcast().WithBroadcastID(8)
	tasks := []*streamingpb.BroadcastTask{{
		Message: commit.IntoMessageProto(),
		State:   streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
	}, {
		Message: msg.IntoMessageProto(),
		State:   streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_REPLICATED,
	}}
	ticks := map[string]uint64{"p_42v0": 200, "p_vcchan": 900}
	channels := commit.BroadcastHeader().VChannels
	tasks[0].AckedVchannelBitmap = make([]byte, len(channels))
	tasks[0].AckedCheckpoints = make([]*streamingpb.AckedCheckpoint, len(channels))
	for i, channel := range channels {
		if tick := ticks[channel]; tick != 0 {
			tasks[0].AckedVchannelBitmap[i] = 1
			tasks[0].AckedCheckpoints[i] = &streamingpb.AckedCheckpoint{TimeTick: tick}
		}
	}
	catalog := kvstreaming.NewCataLog(nil)
	defer mockey.Mock(mockey.GetMethod(catalog, "ListBroadcastTask")).Return(tasks, nil).Build().UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	bm, err := broadcaster.RecoverBroadcaster(t.Context())
	require.NoError(t, err)
	Register(bm)
	require.EqualValues(t, 200, PendingCommitImportAckTimeTick(42, 10, "p_42v0"))
	require.Zero(t, PendingCommitImportAckTimeTick(42, 10, "p_vcchan"))
	require.Zero(t, PendingCommitImportAckTimeTick(42, 10, "p_42v1"))
	require.True(t, HasPendingBroadcast(42, message.MessageTypeDropPartition, message.MessageTypeTruncateCollection))
	require.False(t, HasPendingBroadcast(42, message.MessageTypeDropPartition))
	require.False(t, HasPendingBroadcast(43))
}
