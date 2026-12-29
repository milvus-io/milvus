package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryViewBalanceProviderUsesPublishedStats(t *testing.T) {
	mockey.PatchConvey("balance snapshots preserve published membership and stats", t, func() {
		mockey.Mock(metastore.ListDataViews).Return(nil, nil).Build()
		mockey.Mock((*catalogkv.Catalog).Update).Return(nil).Build()
		mockey.Mock((*catalogkv.Catalog).UpdateAtomic).Return(nil).Build()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		manager, err := dataview.RecoverManager(ctx, &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
		require.NoError(t, err)
		_, err = manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"p0_1v0"}})
		require.NoError(t, err)
		firstVersion, err := manager.RecomputeNow(ctx, 1, func(context.Context, int64, *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
			return []dataview.LoadableSegment{{SegmentID: 10, PartitionID: 2, VChannel: "p0_1v0", ManifestVersion: 3, RowNum: 100}}, nil
		})
		require.NoError(t, err)
		provider := (&Server{dataViewManager: manager}).DataViewProvider()
		var published *api.CollectionDataView
		stop := provider.RegisterDataViewListener(func(id int64, view *api.CollectionDataView) {
			if id == 1 {
				published = view
			}
		})
		defer stop()
		require.NotNil(t, published)
		snapshot := published
		shard := snapshot.Shard("p0_1v0")
		require.NotNil(t, shard)
		require.Equal(t, int64(10), shard.Partitions[0].Segments[0].SegmentID)
		require.Equal(t, int64(3), shard.Partitions[0].Segments[0].ManifestVersion)
		stats, ok := snapshot.Segment(10)
		require.True(t, ok)
		require.Equal(t, int64(100), stats.RowNum)

		_, err = manager.RecomputeNow(ctx, 1, func(context.Context, int64, *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
			return []dataview.LoadableSegment{{SegmentID: 11, PartitionID: 2, VChannel: "p0_1v0", RowNum: 200}}, nil
		})
		require.NoError(t, err)
		require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
		ref, err := manager.Get(ctx, 1, firstVersion)
		require.NoError(t, err)
		require.Nil(t, ref, "snapshot adapter must release its manager reference")
		require.Equal(t, int64(10), shard.Partitions[0].Segments[0].SegmentID)
		require.Equal(t, int64(100), stats.RowNum)
	})
}

func TestRefreshDataViewPublishesBeforeReturning(t *testing.T) {
	mockey.PatchConvey("refresh fences committed segment mutations, not a queued recompute", t, func() {
		mockey.Mock(metastore.ListDataViews).Return(nil, nil).Build()
		mockey.Mock((*catalogkv.Catalog).Update).Return(nil).Build()
		manager, err := dataview.RecoverManager(t.Context(), &catalogkv.Catalog{}, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
		require.NoError(t, err)
		_, err = manager.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"v1"}})
		require.NoError(t, err)
		var projectionErr error
		segments := []dataview.LoadableSegment{{SegmentID: 10, PartitionID: 2, VChannel: "v1", RowNum: 100}}
		mockey.Mock((*meta.Meta).LoadableProjection).To(func(_ *meta.Meta, _ context.Context, _ int64, _ *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
			return segments, projectionErr
		}).Build()
		s := &Server{dataViewManager: manager, meta: &meta.Meta{}}
		s.UpdateStateCode(commonpb.StateCode_Healthy)
		version, err := s.RefreshDataView(t.Context(), 1)
		require.NoError(t, err)
		ref, err := manager.Get(t.Context(), 1, version)
		require.NoError(t, err)
		require.NotNil(t, ref)
		require.Equal(t, []int64{10}, ref.DataView().Shards[0].Partitions[0].SegmentIds)
		ref.Deref()
		// Truncate's empty projection is a newer, immediately readable DataView.
		segments = nil
		next, err := s.RefreshDataView(t.Context(), 1)
		require.NoError(t, err)
		require.True(t, qviews.FromProtoDataVersion(next).GT(qviews.FromProtoDataVersion(version)))
		ref, err = manager.Get(t.Context(), 1, next)
		require.NoError(t, err)
		require.Empty(t, ref.DataView().Shards[0].Partitions)
		ref.Deref()
		projectionErr = merr.WrapErrServiceUnavailableMsg("projection unavailable")
		_, err = s.RefreshDataView(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		_, err = manager.OnDropCollection(t.Context(), 1)
		require.NoError(t, err)
		s.SetCollectionDroppedChecker(func(context.Context, int64) (bool, error) { return true, nil })
		_, err = s.RefreshDataView(t.Context(), 1)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	})
}

func TestRefreshDataViewChecksCollectionMetaWithoutSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dropped bool
		err     error
		want    error
	}{
		{name: "deleted", dropped: true, want: merr.ErrCollectionNotFound},
		{name: "live but unpublished", want: merr.ErrServiceNotReady},
		{name: "metadata unavailable", err: context.DeadlineExceeded, want: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey("absence of a snapshot is not proof of collection deletion", t, func() {
				catalog := &catalogkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}
				manager, err := dataview.RecoverManager(t.Context(), catalog,
					func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil,
					dataview.WithFrontierProjector(func(context.Context, int64) (map[string]uint64, error) {
						return nil, nil
					}))
				require.NoError(t, err)
				s := &Server{dataViewManager: manager, meta: &meta.Meta{}}
				s.UpdateStateCode(commonpb.StateCode_Healthy)
				lookups := 0
				s.SetCollectionDroppedChecker(func(ctx context.Context, id int64) (bool, error) {
					lookups++
					require.Equal(t, int64(1), id)
					return tc.dropped, tc.err
				})
				version, err := s.RefreshDataView(t.Context(), 1)
				require.Nil(t, version)
				require.ErrorIs(t, err, tc.want)
				require.Equal(t, 1, lookups)
				views, err := metastore.ListDataViews(t.Context(), catalog)
				require.NoError(t, err)
				require.Empty(t, views, "late refresh must not recreate a deleted collection")
			})
		})
	}
}

func TestBroadcastDataViewsProtectExactVersionThroughGC(t *testing.T) {
	mockey.PatchConvey("a pin and a recovered reference protect the same historical version", t, func() {
		ctx := t.Context()
		catalog := &catalogkv.Catalog{MetaKv: meta.NewMetaMemoryKV()}
		manager, err := dataview.RecoverManager(ctx, catalog, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil)
		require.NoError(t, err)
		_, err = manager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: []string{"p_1v0"}})
		require.NoError(t, err)
		segments := []dataview.LoadableSegment{{SegmentID: 10, PartitionID: 2, VChannel: "p_1v0", RowNum: 100}}
		projection := mockey.Mock((*meta.Meta).LoadableProjection).To(func(_ *meta.Meta, _ context.Context, _ int64, _ *viewpb.DataViewOfCollection) ([]dataview.LoadableSegment, error) {
			return segments, nil
		}).Build()
		s := &Server{dataViewManager: manager, meta: &meta.Meta{}}
		s.UpdateStateCode(commonpb.StateCode_Healthy)
		source := s.BroadcastDataViews()
		coll := &meta.CollectionInfo{State: etcdpb.CollectionState_CollectionCreating}
		mockey.Mock((*meta.Meta).GetCollection).Return(coll).Build()
		_, err = source.Refresh(ctx, 1)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		coll.State = etcdpb.CollectionState_CollectionRestoring
		_, err = source.Refresh(ctx, 1)
		require.ErrorIs(t, err, merr.ErrServiceNotReady)
		for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionRestoreFailed, etcdpb.CollectionState_CollectionDropping, etcdpb.CollectionState_CollectionDropped} {
			coll.State = state
			initial, err := source.Refresh(ctx, 1)
			require.NoError(t, err)
			require.NotNil(t, initial)
			require.EqualValues(t, 1, initial.Version().GetStreamingVersion())
			require.Zero(t, initial.Version().GetCompactVersion())
			require.Empty(t, initial.DataView().GetShards()[0].GetPartitions())
			initial.Deref()
		}
		require.Zero(t, projection.Times(), "a failed restore must not publish partial segments while acknowledging a barrier")
		coll.State = etcdpb.CollectionState_CollectionCreated
		pin, err := source.Refresh(ctx, 1)
		require.NoError(t, err)
		version := pin.Version()
		segments = nil
		_, err = s.RefreshDataView(ctx, 1)
		require.NoError(t, err)
		require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
		recovered, err := source.Get(ctx, 1, version)
		require.NoError(t, err)
		require.NotNil(t, recovered)
		pin.Deref()
		require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
		require.Equal(t, []int64{10}, recovered.DataView().Shards[0].Partitions[0].SegmentIds)
		recovered.Deref()
		require.NoError(t, manager.GarbageCollect(ctx, 1, 1))
		missing, err := source.Get(ctx, 1, version)
		require.NoError(t, err)
		require.Nil(t, missing)
	})
}
