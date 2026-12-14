package coordview

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCollectionPinRevokeRecoveredView(t *testing.T) {
	view := buildTestView(1)
	view.Meta.Vchannel = "by-dev-rootcoord-dml_100v0"
	shard := qviews.ShardID{ReplicaID: view.Meta.ReplicaId, VChannel: view.Meta.Vchannel}
	view.Meta.Pin = true
	view.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	catalog, transport := newMockCatalog(), newMockSyncer()
	catalog.listed = []*viewpb.QueryViewOfShard{view}
	registry := newTestRegistry(t, catalog, transport)
	require.Equal(t, 1, transport.syncViewCount())
	transport.reset()

	registry.RevokeCachePins(view.Meta.CollectionId)
	registry.RevokeCachePins(view.Meta.CollectionId)
	require.NoError(t, registry.flushScheduler.Flush(t.Context()))
	require.Equal(t, 1, transport.syncViewCount())
	target := transport.syncedViews[0].View
	require.Equal(t, testQN1, target.WorkNode())
	require.False(t, target.IntoProto().GetMeta().GetPin())
	require.NotNil(t, registry.Get(shard).Stats().UpVersion)
}

func TestCollectionPinRequiresFreshProofFromEveryOwner(t *testing.T) {
	view := buildTestView(2)
	view.Meta.Pin = true
	view.Meta.LoadInfoVersion = 42
	view.QueryNode[1].Partitions[0].SegmentManifestVersions = []int64{3}
	sm := NewCoordQueryViewStateMachine(view)
	sm.OnNodeStateReported(snReport(view, qviews.QueryViewStateReady))
	report := func(node int64, state qviews.QueryViewState, code int32) {
		ack := qnReport(view, node, state, 999+node).(*qviews.QueryViewAtQueryNode)
		partition := ack.ViewOfQueryNode().Partitions[0]
		partition.SegmentIds = []int64{999 + node}
		partition.SegmentManifestVersions = view.QueryNode[node-1].Partitions[0].SegmentManifestVersions
		ack.ViewOfQueryNode().PinReady = state == qviews.QueryViewStateReady
		ack.ViewOfQueryNode().PinErrorCode = code
		sm.OnNodeStateReported(ack)
	}
	report(1, qviews.QueryViewStateReady, 0)
	duplicate := qnReport(view, 1, qviews.QueryViewStateReady, 1000, 1000).(*qviews.QueryViewAtQueryNode)
	duplicate.ViewOfQueryNode().PinReady = true
	require.False(t, sm.matchesPinAssignment(duplicate.ViewOfQueryNode()))
	report(2, qviews.QueryViewStatePreparing, merr.Code(merr.ErrServiceDiskLimitExceeded))
	require.Equal(t, merr.Code(merr.ErrServiceDiskLimitExceeded), sm.pinProgress().ErrorCode)
	require.False(t, sm.pinProgress().Ready)
	// An older node can report all segments loaded without cache pins.
	sm.OnNodeStateReported(qnReport(view, 2, qviews.QueryViewStateReady, 1001))
	require.Equal(t, merr.Code(merr.ErrServiceUnimplemented), sm.pinProgress().ErrorCode)
	require.Equal(t, qviews.QueryViewStatePreparing, sm.State())
	wrong := qnReport(view, 2, qviews.QueryViewStateReady, 1000).(*qviews.QueryViewAtQueryNode)
	wrong.ViewOfQueryNode().PinReady = true
	sm.OnNodeStateReported(wrong)
	require.Equal(t, merr.Code(merr.ErrDataIntegrity), sm.pinProgress().ErrorCode)
	require.Equal(t, qviews.QueryViewStatePreparing, sm.State())
	stale := qnReport(view, 2, qviews.QueryViewStateReady, 1001).(*qviews.QueryViewAtQueryNode)
	stale.ViewOfQueryNode().PinReady = true
	stale.ViewOfQueryNode().Partitions[0].SegmentIds = []int64{1001}
	stale.ViewOfQueryNode().Partitions[0].SegmentManifestVersions = []int64{2}
	sm.OnNodeStateReported(stale)
	require.Equal(t, merr.Code(merr.ErrDataIntegrity), sm.pinProgress().ErrorCode)
	require.False(t, sm.pinProgress().Ready)
	report(2, qviews.QueryViewStateReady, 0)
	sm.OnNodeStateReported(snReport(view, qviews.QueryViewStateUp))
	require.True(t, sm.pinProgress().Ready)
	view.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	sm = RecoverCoordQueryViewStateMachine(view)
	require.False(t, sm.pinProgress().Ready)
	require.Len(t, consumePendingSyncForTest(sm), 2)
	report(2, qviews.QueryViewStateReady, 0)
	require.False(t, sm.pinProgress().Ready)
	report(1, qviews.QueryViewStateReady, 0)
	require.True(t, sm.pinProgress().Ready)
	require.True(t, sm.revokeCachePin())
	require.False(t, sm.revokeCachePin())
	targets := consumePendingSyncForTest(sm)
	require.Len(t, targets, 2)
	for _, target := range targets {
		require.False(t, target.IntoProto().GetMeta().GetPin())
	}
	require.False(t, sm.pinProgress().Ready)
	sm.OnQueryNodeLost(qviews.QueryNode{ID: 2})
	require.False(t, sm.pinProgress().Ready)
}
