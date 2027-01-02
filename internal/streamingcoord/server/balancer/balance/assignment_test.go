package balance

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type assignmentBalancer struct{ balancer.Balancer }

func TestLocalAssignmentWatcher(t *testing.T) {
	paramtable.Init()
	ResetBalancer()
	t.Cleanup(ResetBalancer)
	watcher := LocalAssignmentWatcher{}
	ctx := t.Context()
	writer := types.StreamingNodeInfo{ServerID: 1, Address: "writer"}
	idle := types.StreamingNodeInfo{ServerID: 2, Address: "idle"}
	first := types.PChannelInfo{Name: "p1", Term: 7, AccessMode: types.AccessModeRW, WALReplicaID: 11}
	second := types.PChannelInfo{Name: "p2", Term: 9, AccessMode: types.AccessModeRW, WALReplicaID: 12}
	param := balancer.WatchChannelAssignmentsCallbackParam{
		Version:          typeutil.VersionInt64Pair{Global: 7, Local: 4},
		StreamingVersion: &streamingpb.StreamingVersion{},
		ReplicateConfiguration: &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{{ClusterId: paramtable.Get().CommonCfg.ClusterPrefix.GetValue()}},
		},
		Relations: []types.PChannelInfoAssigned{{Node: writer, Channel: first}, {Node: writer, Channel: second}},
	}

	t.Run("standby cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, watcher.AssignmentDiscover(ctx, nil), context.Canceled)
		require.ErrorIs(t, watcher.ReportAssignmentError(ctx, first, nil), context.Canceled)
		_, err := watcher.GetLatestAssignments(ctx)
		require.ErrorIs(t, err, context.Canceled)
	})

	Register(&assignmentBalancer{})
	mockey.PatchConvey("watch and snapshot preserve the same confirmed assignments", t, func() {
		mockey.Mock((*assignmentBalancer).WatchChannelAssignments).To(func(_ *assignmentBalancer, _ context.Context, cb balancer.WatchChannelAssignmentsCallback) error {
			return cb(param)
		}).Build()
		latest := mockey.Mock((*assignmentBalancer).GetLatestChannelAssignment).Return(&param, nil).Build()
		nodes := mockey.Mock((*assignmentBalancer).GetAllStreamingNodes).Return(map[int64]*types.StreamingNodeInfoWithResourceGroup{
			1: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 1, Address: "stale"}},
			2: {StreamingNodeInfo: idle},
		}, nil).Build()
		snapshot, err := watcher.GetLatestAssignments(ctx)
		require.NoError(t, err)
		require.Equal(t, param.Version, snapshot.Version)
		require.Equal(t, param.StreamingVersion, snapshot.StreamingVersion)
		require.Equal(t, param.ReplicateConfiguration, snapshot.ReplicateConfigHelper.GetReplicateConfiguration())
		require.Equal(t, map[int64]types.StreamingNodeAssignment{
			1: {NodeInfo: writer, Channels: map[string]types.PChannelInfo{"p1": first, "p2": second}},
			2: {NodeInfo: idle, Channels: map[string]types.PChannelInfo{}},
		}, snapshot.Assignments)
		err = watcher.AssignmentDiscover(ctx, func(update *types.VersionedStreamingNodeAssignments) error {
			require.Equal(t, snapshot, update)
			return context.Canceled
		})
		require.ErrorIs(t, err, context.Canceled)

		nodes.Return(nil, context.DeadlineExceeded)
		partial, err := watcher.GetLatestAssignments(ctx)
		require.NoError(t, err)
		require.Len(t, partial.Assignments, 1)
		require.Equal(t, snapshot.Assignments[1], partial.Assignments[1])

		nodes.Return(nil, nil)
		latest.Return(&balancer.WatchChannelAssignmentsCallbackParam{}, nil)
		empty, err := watcher.GetLatestAssignments(ctx)
		require.NoError(t, err)
		require.NotNil(t, empty.Assignments)
		require.Empty(t, empty.Assignments)
		require.Nil(t, empty.ReplicateConfigHelper)

		latest.Return(nil, balancer.ErrBalancerClosed)
		_, err = watcher.GetLatestAssignments(ctx)
		require.ErrorIs(t, err, balancer.ErrBalancerClosed)
	})

	mockey.PatchConvey("report the exact failed writer", t, func() {
		mockey.Mock((*assignmentBalancer).MarkAsUnavailable).To(func(_ *assignmentBalancer, _ context.Context, channels []types.PChannelInfo) error {
			require.Equal(t, []types.PChannelInfo{first}, channels)
			return balancer.ErrBalancerClosed
		}).Build()
		require.ErrorIs(t, watcher.ReportAssignmentError(ctx, first, context.Canceled), balancer.ErrBalancerClosed)
	})
}
