package snview

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan/provider"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func TestPChannelSegmentProviderRoutesToWAL(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		raw := &fakeViewQueryWAL{}
		manager := &fakeViewQueryWALManager{wal: raw}
		if wrapped {
			manager.wal = wrappedTestWAL{WAL: raw, raw: raw}
		}
		scheduler := sqscheduler.NewSQScheduler(0, metrics.StreamingNodeSQScheduler)
		defer scheduler.Close()
		server := viewquery.NewFramework(NewPChannelSegmentProvider(manager), optimizer.NewNoopLocalOptimizer(), scheduler)
		channel := types.PChannelInfo{Name: "p0", Term: 7, AccessMode: types.AccessModeRW}
		req := &viewpb.SearchOnViewRequest{
			LegacyReq: &internalpb.SearchRequest{CollectionID: 10},
			ShardId:   &viewpb.ShardID{ReplicaId: 1, Vchannel: "p0_100v0"},
			Version:   testViewQueryVersion().IntoProto(),
			Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: 10, TransformingTimetick: 9},
		}
		result, err := server.SearchOnView(newIncomingViewSyncContext(channel), req)
		require.NoError(t, err)
		require.NotNil(t, result.GetLegacyResults())
		assert.Equal(t, channel, manager.channel)
		assert.Equal(t, qviews.ShardID{ReplicaID: 1, VChannel: "p0_100v0"}, raw.scope.ShardID)
		assert.Equal(t, req.Mvcc, raw.scope.MVCC)
		assert.Equal(t, 1, raw.releases)
	}
}

func TestPChannelPrewarmRequiresPinnedWriter(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		raw := &fakeViewQueryWAL{}
		manager := &fakeViewQueryWALManager{wal: raw}
		if wrapped {
			manager.wal = wrappedTestWAL{WAL: raw, raw: raw}
		}
		server := viewquery.NewFramework(NewPChannelSegmentProvider(manager), nil, nil)
		req := &viewpb.PrewarmOnViewRequest{
			ShardId: &viewpb.ShardID{ReplicaId: 1, Vchannel: "p0_100v0"},
			Version: testViewQueryVersion().IntoProto(),
		}
		route := types.PChannelInfo{Name: "p0", WALReplicaID: 42, AccessMode: types.AccessModeRW}
		_, err := server.PrewarmOnView(newIncomingViewSyncContext(route), req)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		route.Term, route.AccessMode = 7, types.AccessModeRO
		_, err = server.PrewarmOnView(newIncomingViewSyncContext(route), req)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		require.Nil(t, raw.warmed)

		route.AccessMode = types.AccessModeRW
		_, err = server.PrewarmOnView(newIncomingViewSyncContext(route), req)
		require.NoError(t, err)
		require.Equal(t, route, manager.channel)
		require.Same(t, req, raw.warmed)
		require.Zero(t, raw.releases, "prewarm must not open an MVCC scope")
	}
}

func TestPChannelViewQueryServerRejectsMismatchedPChannelMetadata(t *testing.T) {
	manager := &fakeViewQueryWALManager{wal: &fakeViewQueryWAL{}}
	scheduler := sqscheduler.NewSQScheduler(0, metrics.StreamingNodeSQScheduler)
	defer scheduler.Close()
	server := viewquery.NewFramework(NewPChannelSegmentProvider(manager), optimizer.NewNoopLocalOptimizer(), scheduler)

	_, err := server.SearchOnView(newIncomingViewSyncContext(types.PChannelInfo{
		Name:       "other",
		Term:       7,
		AccessMode: types.AccessModeRW,
	}), &viewpb.SearchOnViewRequest{
		LegacyReq: &internalpb.SearchRequest{CollectionID: 10},
		ShardId:   (&viewpb.ShardID{ReplicaId: 1, Vchannel: "p0_100v0"}),
		Version:   testViewQueryVersion().IntoProto(),
		Mvcc:      &viewpb.QueryPlanMVCC{GrowingTimetick: 10, TransformingTimetick: 9},
	})

	require.Error(t, err)
	assert.Equal(t, codes.Unknown, status.Code(err))
}

type fakeViewQueryWALManager struct {
	channel types.PChannelInfo
	wal     wal.WAL
	err     error
}

func testViewQueryVersion() qviews.QueryViewVersion {
	return qviews.QueryViewVersion{
		DataVersion:  qviews.DataVersion{StreamingVersion: 1, CompactVersion: 1},
		QueryVersion: 1,
	}
}

func (m *fakeViewQueryWALManager) GetAvailableWAL(channel types.PChannelInfo) (wal.WAL, error) {
	m.channel = channel
	return m.wal, m.err
}

func (m *fakeViewQueryWALManager) GetAvailableRawWALByPChannel(string) (wal.WAL, error) {
	return m.wal, m.err
}

type fakeViewQueryWAL struct {
	wal.WAL
	warmed   *viewpb.PrewarmOnViewRequest
	scope    viewquery.ReadScope
	releases int
}

var _ viewquery.SegmentHandleProvider = (*fakeViewQueryWAL)(nil)

func (w *fakeViewQueryWAL) Prewarm(_ context.Context, req *viewpb.PrewarmOnViewRequest) error {
	w.warmed = req
	return nil
}

func (w *fakeViewQueryWAL) OpenScope(_ context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
	w.scope = scope
	return &viewquery.OpenedReadScope{Release: func() { w.releases++ }, Pin: func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
		return sqscheduler.NewPinnedSegments(nil, querypb.DataScope_Streaming, scope.MVCC.GetGrowingTimetick(), scope.ShardID.VChannel, nil, nil), nil
	}}, nil
}

func TestPChannelSegmentProviderUnavailable(t *testing.T) {
	scope := viewquery.ReadScope{ShardID: qviews.ShardID{VChannel: "p0_100v0"}}
	ctx := newIncomingViewSyncContext(types.PChannelInfo{Name: "p0", Term: 7, AccessMode: types.AccessModeRW})
	for _, manager := range []provider.WALManager{nil, &fakeViewQueryWALManager{err: context.Canceled}} {
		_, err := NewPChannelSegmentProvider(manager).OpenScope(ctx, scope)
		require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	}
	provider := NewPChannelSegmentProvider(&fakeViewQueryWALManager{wal: &struct{ wal.WAL }{}})
	for _, tc := range []struct {
		ctx   context.Context
		scope viewquery.ReadScope
		cause string
	}{
		{ctx, scope, "does not implement segment provider"},
		{t.Context(), scope, "pchannel"},
		{ctx, viewquery.ReadScope{}, "empty vchannel"},
	} {
		_, err := provider.OpenScope(tc.ctx, tc.scope)
		require.ErrorContains(t, err, tc.cause)
	}
}
