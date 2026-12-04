package snview

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSchemaSelectionReturnsFailureWithoutHidingHealthyReplica(t *testing.T) {
	h, serving, _, _, reports := leasedUpView(t, 0)
	failed := newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateUnrecoverable).IntoProto()
	failed.Meta.SchemaVersion = 1
	failed.Meta.PreparationFailure = merr.Status(merr.Wrap(merr.ErrSegcoreUnsupported, "backend unavailable"))
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(failed), OnReport: reports.onReport}})
	_, err := h.AcquireUpViewAtSchema(t.Context(), serving.shardID, 1)
	require.ErrorIs(t, err, merr.ErrSegcoreUnsupported)
	lease, err := h.AcquireUpViewAtSchema(t.Context(), serving.shardID, 0)
	require.NoError(t, err)
	lease.Release()
	_, err = h.AcquireUpViewAtSchema(t.Context(), serving.shardID, 2)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound(), "another schema's failure does not apply")

	meta := buildHandlerTestMeta(1)
	meta.ReplicaId++
	meta.SchemaVersion = 1
	view := qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
	h.ApplyViews([]handler.ApplyView{{View: view}})
	resources := serving.resMgr.(*mockResourceManager)
	req, ok := resources.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	req.OnReady()
	up := view.IntoProto()
	up.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(up)}})
	unknown := qviews.ShardID{VChannel: serving.shardID.VChannel}
	for i := 0; i < 32; i++ {
		lease, err := h.AcquireUpViewAtSchema(t.Context(), unknown, 1)
		require.NoError(t, err)
		require.Equal(t, meta.ReplicaId, lease.Meta.GetReplicaId())
		lease.Release()
	}
}

func TestAcquireUpViewAtExactSchema(t *testing.T) {
	cat, resources, reports := newMockCatalog(), newMockResourceManager(), &reportCollector{}
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, resources, nil)
	for _, pair := range []struct {
		view   int64
		schema int32
	}{{1, 0}, {2, 1}, {3, 0}} {
		meta := buildHandlerTestMeta(pair.view)
		meta.SchemaVersion = pair.schema
		view := qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
		h.ApplyViews([]handler.ApplyView{{View: view, OnReport: reports.onReport}})
		acquired, ok := resources.getAcquired(view.QueryViewKey())
		require.True(t, ok)
		acquired.OnReady()
		next := buildHandlerTestMeta(pair.view)
		next.SchemaVersion, next.State = pair.schema, viewpb.QueryViewState_QueryViewStateUp
		h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtStreamingNode(next, &viewpb.QueryViewOfStreamingNode{}), OnReport: reports.onReport}})
	}
	shard := qviews.ShardID{ReplicaID: testReplicaID, VChannel: testVChannel}
	for _, replica := range []int64{testReplicaID, qviews.UnknownReplicaID} {
		shard.ReplicaID = replica
		for schema, expected := range map[int32]int64{0: 3, 1: 2} {
			lease, err := h.AcquireUpViewAtSchema(t.Context(), shard, schema)
			require.NoError(t, err)
			require.Equal(t, schema, lease.Meta.GetSchemaVersion())
			require.Equal(t, expected, lease.Version.QueryVersion)
			lease.Release()
		}
		_, err := h.AcquireUpViewAtSchema(t.Context(), shard, 2)
		require.True(t, viewerror.AsViewError(err).IsViewNotFound())
	}
}
