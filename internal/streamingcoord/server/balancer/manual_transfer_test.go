package balancer

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func assignedTransferChannel(name string, nodeID int64) *channel.PChannelMeta {
	m := channel.NewPChannelMeta(name, types.AccessModeRW).CopyForWrite()
	m.TryAssignToServerID(types.AccessModeRW, types.StreamingNodeInfo{ServerID: nodeID})
	m.AssignToServerDone()
	return m.PChannelMeta
}

func TestBalanceLayoutDuringHandoff(t *testing.T) {
	paramtable.Init()
	old := assignedTransferChannel("moving", 1)
	gap := channel.NewPChannelMeta("sealed", types.AccessModeRW)
	stable := assignedTransferChannel("stable", 1)
	view := &channel.PChannelView{Channels: map[channel.ChannelID]*channel.PChannelMeta{
		old.ChannelID(): old, gap.ChannelID(): gap, stable.ChannelID(): stable,
	}}
	nodes := map[int64]*types.StreamingNodeStatus{1: {}, 2: {}}
	desired := map[string]int64{"moving": 2, "sealed": 2, "stable": 1}
	layout := generateCurrentLayout(view, nodes, desired, types.AccessModeRW)
	layout.Config.AllowRebalance = true
	for _, ch := range []*channel.PChannelMeta{old, gap} {
		require.EqualValues(t, 2, layout.ChannelsToNodes[ch.ChannelID()])
		require.False(t, layout.AllowRebalance(ch.ChannelID()))
	}
	require.True(t, layout.AllowRebalance(stable.ChannelID()))
	delete(nodes, 2)
	layout = generateCurrentLayout(view, nodes, desired, types.AccessModeRW)
	require.EqualValues(t, 1, layout.ChannelsToNodes[old.ChannelID()])
	require.NotContains(t, layout.ChannelsToNodes, gap.ChannelID())
}

func TestPlanChannelTransfer(t *testing.T) {
	p1, p2, p3 := assignedTransferChannel("p1", 1), assignedTransferChannel("p2", 1), assignedTransferChannel("p3", 2)
	view := &channel.PChannelView{
		Channels: map[types.ChannelID]*channel.PChannelMeta{p1.ChannelID(): p1, p2.ChannelID(): p2, p3.ChannelID(): p3},
		Stats:    map[types.ChannelID]channel.PChannelStatsView{p1.ChannelID(): {VChannels: map[string]int64{"p1_100v0": 100, "p1_200v0": 200}}},
	}
	nodes := map[int64]*types.StreamingNodeStatus{
		1: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 1}},
		2: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 2}},
		3: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 3}},
		4: {StreamingNodeInfo: types.StreamingNodeInfo{ServerID: 4}, Err: types.ErrFrozen},
	}
	t.Run("vchannel selects whole pchannel", func(t *testing.T) {
		assignments, err := planChannelTransfer(view, nodes, TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 2, ChannelName: "p1_100v0"})
		require.NoError(t, err)
		require.Len(t, assignments, 1)
		require.Equal(t, int64(2), assignments[p1.ChannelID()].Node.ServerID)
		require.Equal(t, p1.ChannelInfo(), assignments[p1.ChannelID()].Channel)
	})
	t.Run("automatic destination excludes source and frozen nodes", func(t *testing.T) {
		assignments, err := planChannelTransfer(view, nodes, TransferChannelsRequest{SourceNodeID: 1})
		require.NoError(t, err)
		require.Len(t, assignments, 2)
		require.Equal(t, int64(3), assignments[p1.ChannelID()].Node.ServerID)
		require.Equal(t, int64(2), assignments[p2.ChannelID()].Node.ServerID)
	})
	for _, name := range []string{"missing", "p3", "p1_999v0"} {
		t.Run(name, func(t *testing.T) {
			_, err := planChannelTransfer(view, nodes, TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 2, ChannelName: name})
			require.ErrorIs(t, err, merr.ErrChannelNotFound)
		})
	}
	for _, target := range []int64{4, 99} {
		_, err := planChannelTransfer(view, nodes, TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: target})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	}
	t.Run("empty source", func(t *testing.T) {
		assignments, err := planChannelTransfer(view, nodes, TransferChannelsRequest{SourceNodeID: 3})
		require.NoError(t, err)
		require.Empty(t, assignments)
	})
	t.Run("pending assignment", func(t *testing.T) {
		pending := p1.CopyForWrite()
		pending.TryAssignToServerID(types.AccessModeRW, types.StreamingNodeInfo{ServerID: 1})
		// Force a new assignment to a different node, still in ASSIGNING.
		pending.TryAssignToServerID(types.AccessModeRW, types.StreamingNodeInfo{ServerID: 3})
		v := &channel.PChannelView{Channels: map[types.ChannelID]*channel.PChannelMeta{p1.ChannelID(): pending.PChannelMeta}}
		_, err := planChannelTransfer(v, nodes, TransferChannelsRequest{SourceNodeID: 3})
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})
}

func TestTransferChannelsWaitsForWALConfirmation(t *testing.T) {
	mockey.PatchConvey("manual transfer waits for the destination session", t, func() {
		p := assignedTransferChannel("p1", 1)
		source := p.CurrentAssignment()
		dest := source
		dest.Node.ServerID = 2
		b := &balancerImpl{ctx: t.Context(), lifetime: typeutil.NewLifetime(), reqCh: make(chan *request, 1)}
		mockey.Mock((*balancerImpl).requestChannelTransfer).Return(map[types.ChannelID]types.PChannelInfoAssigned{p.ChannelID(): dest}, nil).Build()
		mockey.Mock((*balancerImpl).WatchChannelAssignments).To(func(_ *balancerImpl, ctx context.Context, cb WatchChannelAssignmentsCallback) error {
			for _, routes := range [][]types.PChannelInfoAssigned{{source}, {}, {dest}} {
				require.NoError(t, cb(WatchChannelAssignmentsCallbackParam{Relations: routes}))
			}
			dest.Channel.Term++
			return cb(WatchChannelAssignmentsCallbackParam{Relations: []types.PChannelInfoAssigned{dest}})
		}).Build()
		go func() { (<-b.reqCh).apply(b) }()
		require.NoError(t, b.TransferChannels(t.Context(), TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 2}))
	})
}

func TestTransferChannelsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	b := &balancerImpl{ctx: t.Context(), lifetime: typeutil.NewLifetime(), reqCh: make(chan *request)}
	result := make(chan error, 1)
	go func() { result <- b.TransferChannels(ctx, TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 2}) }()
	// Cancel after enqueue but before the serialized worker can apply the request.
	req := <-b.reqCh
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("queued transfer ignored cancellation")
	}
	// Applying the canceled request must not dereference the uninitialized manager.
	req.apply(b)
	require.ErrorIs(t, req.future.Get().err, context.Canceled)
}

func TestTransferChannelsValidation(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name      string
		req       TransferChannelsRequest
		nodes     map[int64]*types.StreamingNodeInfoWithResourceGroup
		listErr   error
		statusErr error
		expected  error
	}{
		{name: "invalid source", req: TransferChannelsRequest{SourceNodeID: -1}, expected: merr.ErrParameterInvalid},
		{name: "same destination", req: TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 1}, expected: merr.ErrParameterInvalid},
		{name: "invalid destination", req: TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: -1}, expected: merr.ErrParameterInvalid},
		{name: "missing source", req: TransferChannelsRequest{SourceNodeID: 1}, expected: merr.ErrNodeNotFound},
		{name: "discovery failed", req: TransferChannelsRequest{SourceNodeID: 1}, listErr: merr.ErrServiceUnavailable, expected: merr.ErrServiceUnavailable},
		{name: "status failed", req: TransferChannelsRequest{SourceNodeID: 1}, nodes: map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {}}, statusErr: merr.ErrServiceUnavailable, expected: merr.ErrServiceUnavailable},
		{name: "channel absent", req: TransferChannelsRequest{SourceNodeID: 1, ChannelName: "missing"}, nodes: map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {}}, expected: merr.ErrChannelNotFound},
		{name: "registered empty source", req: TransferChannelsRequest{SourceNodeID: 1}, nodes: map[int64]*types.StreamingNodeInfoWithResourceGroup{1: {}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("reject before any assignment write", t, func() {
				b := &balancerImpl{channelMetaManager: &channel.ChannelManager{}}
				mockey.Mock((*balancerImpl).GetAllStreamingNodes).Return(tc.nodes, tc.listErr).Build()
				mockey.Mock((*balancerImpl).placementNodes).Return(&placementNodes{}, nil).Build()
				mockey.Mock((*balancerImpl).fetchStreamingNodeStatus).Return(nil, tc.statusErr).Build()
				mockey.Mock((*channel.ChannelManager).CurrentPChannelsView).Return(&channel.PChannelView{}).Build()
				_, err := b.requestChannelTransfer(t.Context(), tc.req)
				if tc.expected == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, tc.expected)
				}
			})
		})
	}
	b := &balancerImpl{lifetime: typeutil.NewLifetime()}
	b.lifetime.SetState(typeutil.LifetimeStateStopped)
	require.ErrorContains(t, b.TransferChannels(t.Context(), TransferChannelsRequest{}), "balancer is closing")
}

func TestPlacementSessionEligibility(t *testing.T) {
	mockey.PatchConvey("all registrations participate in drain, only active V2 can receive replicas", t, func() {
		b := &balancerImpl{freezeNodes: typeutil.NewConcurrentSet[int64]()}
		b.freezeNodes.Insert(4)
		resource.InitForTest(resource.OptSession(&sessionutil.Session{}))
		sessions := map[string]*sessionutil.Session{
			"old":      {SessionRaw: sessionutil.SessionRaw{ServerID: 1, Version: "3.0.1"}},
			"new":      {SessionRaw: sessionutil.SessionRaw{ServerID: 2, Version: "3.1.0-beta"}},
			"stopping": {SessionRaw: sessionutil.SessionRaw{ServerID: 3, Version: "3.1.0", Stopping: true}},
			"frozen":   {SessionRaw: sessionutil.SessionRaw{ServerID: 4, Version: "3.1.1"}},
			"unknown":  {SessionRaw: sessionutil.SessionRaw{ServerID: 5}},
		}
		list := mockey.Mock((*sessionutil.Session).GetSessions).Return(sessions, int64(1), nil).Build()
		nodes, err := b.placementNodes(t.Context())
		require.NoError(t, err)
		require.Len(t, nodes.live, 5)
		require.Equal(t, map[int64]bool{1: true, 5: true}, nodes.legacy)
		require.Len(t, nodes.eligible, 1)
		require.Equal(t, common.DefaultResourceGroupName, nodes.eligible[2].ResourceGroup)
		list.Return(nil, int64(0), context.DeadlineExceeded)
		mockey.Mock((*balancerImpl).GetAllStreamingNodes).Return(nodes.live, nil).Build()
		_, err = b.requestChannelTransfer(t.Context(), TransferChannelsRequest{SourceNodeID: 1, TargetNodeID: 2})
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestPrimaryResourceGroupReadiness(t *testing.T) {
	paramtable.Init()
	mockey.PatchConvey("readiness checks a single channel snapshot", t, func() {
		cfg := &paramtable.Get().StreamingCfg.PrimaryResourceGroup
		old := cfg.SwapTempValue("")
		defer cfg.SwapTempValue(old)
		b := &balancerImpl{lifetime: typeutil.NewLifetime(), channelMetaManager: &channel.ChannelManager{}}
		ctx := t.Context()
		require.NoError(t, b.ConfirmPrimaryResourceGroupReady(ctx))
		cfg.SwapTempValue("green")
		list := mockey.Mock((*balancerImpl).GetAllStreamingNodes).Return(nil, context.DeadlineExceeded).Build()
		require.ErrorIs(t, b.ConfirmPrimaryResourceGroupReady(ctx), context.DeadlineExceeded)
		nodes := map[int64]*types.StreamingNodeInfoWithResourceGroup{}
		list.Return(nodes, nil)
		snapshot := mockey.Mock((*channel.ChannelManager).GetLatestChannelAssignment).Return(nil, context.Canceled).Build()
		require.ErrorIs(t, b.ConfirmPrimaryResourceGroupReady(ctx), context.Canceled)
		view := &channel.PChannelView{Channels: map[types.ChannelID]*channel.PChannelMeta{}}
		snapshot.Return(&channel.WatchChannelAssignmentsCallbackParam{PChannelView: view}, nil)
		reader := channel.NewPChannelMeta("reader", types.AccessModeRO)
		view.Channels[reader.ChannelID()] = reader
		require.NoError(t, b.ConfirmPrimaryResourceGroupReady(ctx))
		writer := assignedTransferChannel("writer", 1)
		view.Channels[writer.ChannelID()] = writer
		require.ErrorContains(t, b.ConfirmPrimaryResourceGroupReady(ctx), "not found")
		nodes[1] = &types.StreamingNodeInfoWithResourceGroup{ResourceGroup: "blue"}
		require.ErrorContains(t, b.ConfirmPrimaryResourceGroupReady(ctx), "still on rg=blue")
		nodes[1].ResourceGroup = "green"
		require.NoError(t, b.ConfirmPrimaryResourceGroupReady(ctx))
		b.lifetime.SetState(typeutil.LifetimeStateStopped)
		require.Error(t, b.ConfirmPrimaryResourceGroupReady(ctx))
	})
}
