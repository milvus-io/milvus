package adaptor

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/lb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestQueryMVCCShutdownPreservesViewError(t *testing.T) {
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}}
	w.lifetime.SetState(typeutil.LifetimeStateStopped)
	_, err := w.GetLatestQueryPlanMVCC(context.Background(), "p_1v0")
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	wire := viewerror.NewGRPCStatusFromViewError(viewerror.AsViewError(err)).Err()
	require.True(t, viewerror.AsViewError(viewerror.ConvertViewError("GetMVCCTimestamp", wire)).IsRetryable())
}

func TestQueryPlanForwardsHandoffRetryAndExactSchema(t *testing.T) {
	for _, req := range []*viewpb.GetQueryPlanRequest{
		{PartitionIds: []int64{20}, Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{SchemaVersion: 7}}},
		{PartitionIds: []int64{10}, Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{SchemaVersion: 7, PartitionIDs: []int64{20}}}},
		{PartitionIds: []int64{10}, Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{SchemaVersion: 7, PartitionIDs: []int64{20}}}},
		{Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{PartitionIds: []int64{20}}}},
	} {
		for _, bypass := range []bool{false, true} {
			req.Vchannel = "p_1v0"
			req.BypassHandoff = bypass
			unavailable := viewerror.NewViewNotFound("not ready")
			patch := mockey.Mock((*lb.QueryViewLB).Acquire).To(func(_ *lb.QueryViewLB, _ context.Context, route lb.RouteRequest, _ map[int64]struct{}) (*snview.QueryViewLease, error) {
				require.Equal(t, req.GetVchannel(), route.VChannel)
				require.Equal(t, []int64{20}, route.PartitionIDs)
				require.Equal(t, req.GetBypassHandoff(), route.BypassHandoff)
				require.Equal(t, req.GetStatisticsRequest() != nil, route.TargetOnly)
				if req.GetStatisticsRequest() != nil {
					require.Nil(t, route.SchemaVersion)
				} else {
					require.NotNil(t, route.SchemaVersion)
					require.EqualValues(t, 7, *route.SchemaVersion)
				}
				return nil, unavailable
			}).Build()
			w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}}
			_, err := w.GetQueryPlan(t.Context(), req)
			require.ErrorIs(t, err, unavailable)
			require.Equal(t, 1, patch.Times())
			patch.UnPatch()
		}
	}
}

func TestQueryPlanReturnsAlternativeReplicaHint(t *testing.T) {
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}}
	for _, alternative := range []bool{true, false} {
		patch := mockey.Mock((*lb.QueryViewLB).Select).Return(&viewpb.GetQueryPlanResponse{}, alternative, nil).Build()
		resp, err := w.GetQueryPlan(t.Context(), &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0"})
		patch.UnPatch()
		require.NoError(t, err)
		require.Equal(t, alternative, resp.GetRoutingHints().GetHasAlternativeReplica())
	}
}

func TestPlanningAllExcludedDoesNotExecuteInlineStatistics(t *testing.T) {
	patch := mockey.Mock((*lb.QueryViewLB).Acquire).To(func(_ *lb.QueryViewLB, _ context.Context, route lb.RouteRequest, _ map[int64]struct{}) (*snview.QueryViewLease, error) {
		require.Equal(t, "p_1v0", route.VChannel)
		require.Nil(t, route.SchemaVersion)
		require.True(t, route.Exclusions.ExcludesNode(11))
		return nil, viewerror.NewAllCandidatesExcluded()
	}).Build()
	defer patch.UnPatch()
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}}
	// No runtime, MVCC manager or inline executor is installed: exclusion
	// must stop before any of these dependencies are accessed.
	_, err := w.GetQueryPlan(t.Context(), &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", RoutingConstraints: &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}}, Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}}})
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
}

func TestStatisticsPlanCountsSNAndReturnsOnlySelectedQNs(t *testing.T) {
	patchQueryReadRuntime(t)
	mockey.PatchConvey("statistics samples the latest View without a logical schema request", t, func() {
		view := &viewpb.QueryViewOfShard{
			Meta:          &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 3, SchemaVersion: 7, LoadInfoVersion: 2, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 8}, QueryVersion: 9}},
			StreamingNode: &viewpb.QueryViewOfStreamingNode{},
			QueryNode: []*viewpb.QueryViewOfQueryNode{
				{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}},
				{NodeId: 12, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 20, SegmentIds: []int64{200}}}},
			},
		}
		counted, released := false, false
		lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() { require.True(t, counted); require.False(t, released) }, Release: func() { released = true }}
		mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
		mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{10}, nil).Build()
		mockey.Mock((*snview.SNQueryViewHandler).Statistics).To(func(_ *snview.SNQueryViewHandler, _ context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
			require.Equal(t, lease.Version.IntoProto(), req.GetVersion())
			require.EqualValues(t, 3, req.GetShardId().GetReplicaId())
			require.Equal(t, []int64{10}, req.GetPartitionIds())
			require.EqualValues(t, 99, req.GetMvcc().GetGrowingTimetick())
			require.EqualValues(t, 99, req.GetMvcc().GetTransformingTimetick())
			counted = true
			return 23, nil
		}).Build()
		manager := mvcc.NewMVCCManager(100)
		manager.ApplyRecoveryBarrier("p_1v0", 100)
		mockey.Mock((*roWALAdaptorImpl).Channel).Return(types.PChannelInfo{AccessMode: types.AccessModeRW}).Build()
		w := &walAdaptorImpl{param: &interceptors.InterceptorBuildParam{MVCCManager: manager}, roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
		plan, err := w.GetQueryPlan(t.Context(), &viewpb.GetQueryPlanRequest{
			CollectionId: 1, Vchannel: "p_1v0",
			RoutingConstraints: &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{12}},
			Mvcc:               &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 99},
			Request:            &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{PartitionIds: []int64{10}}},
		})
		require.NoError(t, err)
		require.True(t, released)
		feedback := w.queryViewHandler.TakeViewFeedback().Shards
		require.Len(t, feedback, 1)
		require.EqualValues(t, 1, feedback[qviews.NewShardIDFromQVMeta(view.Meta)].RequestCount)
		require.EqualValues(t, 3, feedback[qviews.NewShardIDFromQVMeta(view.Meta)].ShardID.ReplicaID)
		require.Nil(t, plan.Mirror)
		require.EqualValues(t, 23, plan.GetPrimary().GetGrowingInlineResponse().GetStatisticsResponse().GetRowCount())
		require.Len(t, plan.GetPrimary().GetPlan().GetWorkNodes(), 1)
		require.EqualValues(t, 11, plan.GetPrimary().GetPlan().GetWorkNodes()[0].GetQueryNode().GetNodeId())
	})
}

func TestQueryPlanTriesOtherReplicaBeforeInlineStatistics(t *testing.T) {
	patchQueryReadRuntime(t)
	mockey.PatchConvey("only admitted replicas count growing rows", t, func() {
		w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
		var released, renewed, counted []int64
		mockey.Mock((*lb.QueryViewLB).Acquire).To(func(_ *lb.QueryViewLB, _ context.Context, route lb.RouteRequest, _ map[int64]struct{}) (*snview.QueryViewLease, error) {
			for _, replica := range []int64{1, 2} {
				meta := &viewpb.QueryViewMeta{Vchannel: route.VChannel, ReplicaId: replica, Version: &viewpb.QueryViewVersion{QueryVersion: 1}}
				if route.ExcludesView(qviews.QueryViewKey{ShardID: qviews.NewShardIDFromQVMeta(meta), QueryViewVersion: qviews.FromProtoQueryViewVersion(meta.Version)}) {
					continue
				}
				view := &viewpb.QueryViewOfShard{Meta: meta, QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: replica + 10, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 20, SegmentIds: []int64{1}}}}}}
				return &snview.QueryViewLease{Meta: meta, View: view, Version: qviews.FromProtoQueryViewVersion(meta.Version), Renew: func() { renewed = append(renewed, replica) }, Release: func() { released = append(released, replica) }}, nil
			}
			return nil, viewerror.NewAllCandidatesExcluded()
		}).Build()
		mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{20}, nil).Build()
		mockey.Mock((*snview.SNQueryViewHandler).Statistics).To(func(_ *snview.SNQueryViewHandler, _ context.Context, req *viewpb.StatisticsOnViewRequest) (int64, error) {
			counted = append(counted, req.GetShardId().GetReplicaId())
			return 9, nil
		}).Build()
		req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0", RoutingConstraints: &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}}, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}}, Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{PartitionIds: []int64{20}}}}
		resp, err := w.GetQueryPlan(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 2, resp.GetPrimary().GetPlan().GetShardId().GetReplicaId())
		require.EqualValues(t, 12, resp.GetPrimary().GetPlan().GetWorkNodes()[0].GetQueryNode().GetNodeId())
		require.Equal(t, []int64{1, 2}, released)
		req.RoutingConstraints.ExcludedQueryNodeIds = append(req.RoutingConstraints.ExcludedQueryNodeIds, 12)
		resp, err = w.GetQueryPlan(t.Context(), req)
		require.Nil(t, resp)
		require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
		require.Equal(t, []int64{1, 2, 1, 2}, released)
		require.Equal(t, []int64{2}, counted)
		require.Equal(t, []int64{2}, renewed)
	})
}

func TestQueryPlanPrunesSNUsingSelectedViewDataVersion(t *testing.T) {
	sealedAt := qviews.DataVersion{StreamingVersion: 10, CompactVersion: 2}
	patch := mockey.Mock((*queryresource.QueryRuntime).MayHaveVisibleGrowingSegments).To(func(_ *queryresource.QueryRuntime, version qviews.DataVersion, growing uint64, transform uint64, partitions []int64) bool {
		require.Equal(t, uint64(100), growing)
		require.Equal(t, uint64(90), transform)
		require.Equal(t, []int64{100}, partitions)
		return sealedAt.GT(version)
	}).Build()
	defer patch.UnPatch()
	options := queryPlanWorkNodeOptions{runtime: &queryresource.QueryRuntime{}, partitionIDs: []int64{100}, mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}}
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{Vchannel: "p_1v0", Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 9}}}, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}
	require.True(t, queryPlanIncludesStreamingNode(view, options))
	view.Meta.Version.DataVersion = sealedAt.IntoProto()
	require.False(t, queryPlanIncludesStreamingNode(view, options))
}

func TestQueryPlanRenewsLeaseOnlyOnSuccessfulReturn(t *testing.T) {
	patchQueryReadRuntime(t)
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}}}
	for _, valid := range []bool{false, true} {
		renewed, released := false, false
		lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() { require.False(t, released); renewed = true }, Release: func() { released = true }}
		patch := mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
		w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
		req := &viewpb.GetQueryPlanRequest{Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}}}
		if valid {
			req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{CollectionID: 1}}
		}
		plan, err := w.GetQueryPlan(context.Background(), req)
		patch.UnPatch()
		if valid {
			require.NoError(t, err)
			require.Empty(t, plan.GetPrimary().GetPlan().GetWorkNodes())
		} else {
			require.Error(t, err)
		}
		require.EqualValues(t, 1, w.queryViewHandler.TakeViewFeedback().Shards[qviews.NewShardIDFromQVMeta(view.Meta)].RequestCount)
		require.Equal(t, valid, renewed)
		require.True(t, released)
	}
}

func TestQueryPlanCannotUseOldSchemaView(t *testing.T) {
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, SchemaVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}}}
	lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() { t.Fatal("incompatible view must not renew a serving lease") }, Release: func() {}}
	patch := mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
	defer patch.UnPatch()
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
	req := &viewpb.GetQueryPlanRequest{Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}}}
	req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{SchemaVersion: 2}}
	_, err := w.GetQueryPlan(t.Context(), req)
	require.True(t, viewerror.AsViewError(err).IsSchemaMismatch())
	req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{SchemaVersion: 2}}
	_, err = w.GetQueryPlan(t.Context(), req)
	require.True(t, viewerror.AsViewError(err).IsSchemaMismatch())
	req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{SchemaVersion: 0}}
	_, err = w.GetQueryPlan(t.Context(), req)
	require.True(t, viewerror.AsViewError(err).IsSchemaMismatch(), "newer schema cannot satisfy an old request")
	require.Empty(t, w.queryViewHandler.TakeViewFeedback().Shards)
}

func TestQueryPlanRejectsUnloadedPartitionBeforePruning(t *testing.T) {
	patchQueryReadRuntime(t)
	mockey.PatchConvey("even an empty shard must validate the leased scope", t, func() {
		view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, LoadInfoVersion: 2, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}}}
		lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() { t.Fatal("invalid partition must not renew lease") }, Release: func() {}}
		mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
		mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).To(func(_ *queryresource.QueryRuntime, version uint64, partitions []int64) ([]int64, error) {
			require.Equal(t, uint64(2), version)
			if len(partitions) == 0 {
				return nil, nil
			}
			require.Equal(t, []int64{20}, partitions)
			return nil, merr.WrapErrPartitionNotLoaded(20)
		}).Build()
		w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
		req := &viewpb.GetQueryPlanRequest{Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}}}
		req.PartitionIds = []int64{20}
		req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{IgnoreGrowing: true}}
		_, err := w.GetQueryPlan(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
		req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{IgnoreGrowing: true}}
		_, err = w.GetQueryPlan(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
		req.PartitionIds = nil
		req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{20}, IgnoreGrowing: true}}}}
		_, err = w.GetQueryPlan(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
		req.Request = &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{PartitionIds: []int64{20}}}
		_, err = w.GetQueryPlan(t.Context(), req)
		require.ErrorIs(t, err, merr.ErrPartitionNotLoaded)
		req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{}
		_, err = w.GetQueryPlan(t.Context(), req)
		require.ErrorContains(t, err, "misses legacy search request")
		req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{}
		_, err = w.GetQueryPlan(t.Context(), req)
		require.ErrorContains(t, err, "misses legacy retrieve request")
		require.EqualValues(t, 6, w.queryViewHandler.TakeViewFeedback().Shards[qviews.NewShardIDFromQVMeta(view.Meta)].RequestCount)
	})
}

func patchQueryReadRuntime(t *testing.T) *mockey.Mocker {
	t.Helper()
	info := mockey.Mock((*queryresource.ReadRuntime).SearchOptimizationInfo).To(func(_ *queryresource.ReadRuntime, field int64, count uint32, rows []int64) (*viewpb.SearchOptimizationInfo, error) {
		return &viewpb.SearchOptimizationInfo{SealedSegmentCount: count, SealedSegmentRowCounts: rows, VectorDim: field}, nil
	}).Build()
	t.Cleanup(func() { info.UnPatch() })
	runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
	patch := mockey.Mock((*vchannel.PChannelRecoveryManager).GetQueryReadRuntime).Return(runtime, true).Build()
	t.Cleanup(func() { patch.UnPatch() })
	optimizer := mockey.Mock((*queryresource.ReadRuntime).GlobalOptimizer).Return(optimizer.NewNoopGlobalOptimizer()).Build()
	t.Cleanup(func() { optimizer.UnPatch() })
	wait := mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).Return(nil).Build()
	t.Cleanup(func() { wait.UnPatch() })
	return wait
}

func TestQueryPlanWaitsForFixedMVCCBeforePlanning(t *testing.T) {
	wait := patchQueryReadRuntime(t)
	wait.UnPatch()
	calls := 0
	waiting := mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).To(func(_ *queryresource.QueryRuntime, ctx context.Context, growing, transform uint64) error {
		calls++
		require.EqualValues(t, 123, growing)
		require.EqualValues(t, 122, transform)
		return context.DeadlineExceeded
	}).Build()
	defer waiting.UnPatch()
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}}}
	released := false
	lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() { t.Fatal("waiting for WAL coverage cannot issue a plan") }, Release: func() { released = true }}
	patch := mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
	defer patch.UnPatch()
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
	request := &viewpb.GetQueryPlanRequest{
		Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel,
		Mvcc:     &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 123, TransformingTimetick: 122}},
		Request:  &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{}},
	}
	plan, err := w.GetQueryPlan(t.Context(), request)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, plan)
	require.Equal(t, 1, calls)
	require.True(t, released)
}

func TestQueryPlanRequiresServingViewBeforeResolvingMVCC(t *testing.T) {
	for _, unavailable := range []error{
		viewerror.NewViewNotFound("view released"),
		viewerror.NewViewInvalidated("view is down"),
	} {
		mockey.PatchConvey("MVCC cannot grant access without a serving View", t, func() {
			mockey.Mock((*lb.QueryViewLB).Acquire).Return(nil, unavailable).Build()
			resolve := mockey.Mock((*walAdaptorImpl).resolveQueryPlanMVCC).Return(&viewpb.QueryPlanMVCC{GrowingTimetick: 120, TransformingTimetick: 120}, nil).Build()
			w := &walAdaptorImpl{
				roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()},
				queryViewHandler: &snview.SNQueryViewHandler{},
			}
			req := &viewpb.GetQueryPlanRequest{
				Vchannel: "v",
				Mvcc:     &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong},
			}
			req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{SchemaVersion: 1}}
			plan, err := w.GetQueryPlan(t.Context(), req)
			require.ErrorIs(t, err, unavailable)
			require.Nil(t, plan)
			req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{SchemaVersion: 1}}
			plan, err = w.GetQueryPlan(t.Context(), req)
			require.ErrorIs(t, err, unavailable)
			require.Nil(t, plan)
			require.Zero(t, resolve.Times())
		})
	}
}

func TestQueryPlanReturnsOptimizerSummarySeparately(t *testing.T) {
	patchQueryReadRuntime(t)
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}},
			{NodeId: 12, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 20, SegmentIds: []int64{200}}}},
		},
	}
	lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() {}, Release: func() {}}
	patch := mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
	defer patch.UnPatch()
	partitions := mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).To(func(_ *queryresource.QueryRuntime, _ uint64, ids []int64) ([]int64, error) {
		return ids, nil
	}).Build()
	defer partitions.UnPatch()
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
	for _, ids := range [][]int64{{10}, {10, 20}} {
		response, err := w.GetQueryPlan(t.Context(), &viewpb.GetQueryPlanRequest{
			Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel,
			Mvcc:     &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}},
			Request:  &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{CollectionID: 1, PartitionIDs: ids}},
		})
		require.NoError(t, err)
		require.Len(t, response.GetPrimary().GetPlan().GetWorkNodes(), len(ids))
		if len(ids) == 1 {
			require.Equal(t, uint32(1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByPartitionFiltering), response.GetPrimary().GetExecutionSummary().GetGlobalOptimizer().GetFlags())
		} else {
			require.Nil(t, response.GetPrimary().GetExecutionSummary())
		}
	}
}

func TestQueryPlanPartitionSelectionAndSummary(t *testing.T) {
	view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{
		{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1, SegmentIds: []int64{11}}, {PartitionId: 2, SegmentIds: []int64{12}}}},
		{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 2, SegmentIds: []int64{22}}}},
		{NodeId: 3, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 3, SegmentIds: []int64{33}}}},
		{NodeId: 4, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 99}}},
	}}
	for _, tc := range []struct {
		name     string
		req      *internalpb.SearchRequest
		nodes    []int64
		filtered bool
	}{
		{"unrestricted", &internalpb.SearchRequest{}, []int64{1, 2, 3}, false},
		{"all_selected", &internalpb.SearchRequest{PartitionIDs: []int64{1, 2, 3}}, []int64{1, 2, 3}, false},
		{"partial_worker", &internalpb.SearchRequest{PartitionIDs: []int64{1}}, []int64{1}, true},
		{"shared_partition", &internalpb.SearchRequest{PartitionIDs: []int64{2}}, []int64{1, 2}, true},
		{"all_excluded", &internalpb.SearchRequest{PartitionIDs: []int64{99}}, nil, true},
		{"hybrid_union_all", &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{1, 2}}, {PartitionIDs: []int64{2, 3}}}}, []int64{1, 2, 3}, true},
		{"hybrid_identical_all", &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{1, 2, 3}}, {PartitionIDs: []int64{1, 2, 3}}}}, []int64{1, 2, 3}, false},
		{"hybrid_unrestricted_and_bounded", &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{}, {PartitionIDs: []int64{2}}}}, []int64{1, 2, 3}, true},
		{"hybrid_skipped_and_unrestricted", &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{2}, Skip: true}, {}}}, []int64{1, 2, 3}, false},
		{"hybrid_disjoint", &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{1}}, {PartitionIDs: []int64{3}}}}, []int64{1, 3}, true},
		{"hybrid_duplicate_ids", &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{PartitionIDs: []int64{2, 2}}, {PartitionIDs: []int64{2}}}}, []int64{1, 2}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := searchQueryPlanWorkNodeOptions(tc.req, nil, nil)
			workers, filtered := buildQueryPlanWorkNodes(view, options)
			var ids []int64
			for _, worker := range workers {
				ids = append(ids, worker.GetQueryNode().GetNodeId())
			}
			require.Equal(t, tc.nodes, ids)
			require.Equal(t, tc.filtered, filtered)
			// Empty partitions/views are not proof of any candidate exclusion.
			workers, filtered = buildQueryPlanWorkNodes(&viewpb.QueryViewOfShard{QueryNode: view.QueryNode[3:]}, options)
			require.Empty(t, workers)
			require.False(t, filtered)
		})
	}
}

func BenchmarkQueryPlanPartitionSelection(b *testing.B) {
	for _, count := range []int{32, 1024, 8192} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			ids := make([]int64, count)
			partitions := make([]*viewpb.QueryViewOfPartition, count)
			for i := range ids {
				ids[i] = int64(i)
				partitions[i] = &viewpb.QueryViewOfPartition{PartitionId: ids[i], SegmentIds: []int64{ids[i]}}
			}
			view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 1, Partitions: partitions}}}
			options := queryPlanWorkNodeOptions{partitionIDs: ids}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				workers, filtered := buildQueryPlanWorkNodes(view, options)
				if len(workers) != 1 || filtered {
					b.Fatal("all partitions must remain selected")
				}
			}
		})
	}
}

func TestQueryPlanMergesOptimizerAndPartitionSummary(t *testing.T) {
	patchQueryReadRuntime(t)
	global := optimizer.NewNoopGlobalOptimizer()
	for _, flags := range []uint32{
		1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering,
		1 << viewpb.GlobalOptimizerExecutionSummary_PrunedByVectorFiltering,
		1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByScalarFiltering | 1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByVectorFiltering,
	} {
		t.Run(strconv.FormatUint(uint64(flags), 10), func(t *testing.T) {
			mockey.PatchConvey("partition diagnostics augment existing optimizer facts", t, func() {
				view := &viewpb.QueryViewOfShard{
					Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}},
					QueryNode: []*viewpb.QueryViewOfQueryNode{
						{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}},
						{NodeId: 12, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 20, SegmentIds: []int64{200}}}},
					},
				}
				lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() {}, Release: func() {}}
				mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
				mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).To(func(_ *queryresource.QueryRuntime, _ uint64, ids []int64) ([]int64, error) { return ids, nil }).Build()
				mockey.Mock(mockey.GetMethod(global, "OptimizePlan")).To(func(context.Context, *viewpb.QueryPlan, *viewpb.QueryViewOfShard) (*viewpb.GlobalOptimizerExecutionSummary, error) {
					return &viewpb.GlobalOptimizerExecutionSummary{Flags: flags}, nil
				}).Build()
				w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
				for _, search := range []bool{false, true} {
					req := &viewpb.GetQueryPlanRequest{Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}}}
					req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{12}}
					if search {
						req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{CollectionID: 1, PartitionIDs: []int64{10}}}
					} else {
						req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{CollectionID: 1, PartitionIDs: []int64{10}}}
					}
					response, err := w.GetQueryPlan(t.Context(), req)
					require.NoError(t, err)
					require.Equal(t, flags|1<<viewpb.GlobalOptimizerExecutionSummary_PrunedByPartitionFiltering, response.GetPrimary().GetExecutionSummary().GetGlobalOptimizer().GetFlags())
					require.Len(t, response.Primary.Plan.WorkNodes, 1)
					require.EqualValues(t, 11, response.Primary.Plan.WorkNodes[0].GetQueryNode().GetNodeId())
					require.True(t, proto.Equal(req.GetQueryPlanMvcc(), response.Primary.Plan.Mvcc))
				}
			})
		})
	}
}

func TestQueryPlanAllSubqueriesSkipped(t *testing.T) {
	patchQueryReadRuntime(t)
	mockey.PatchConvey("a fully skipped optimization still returns the bound plan", t, func() {
		view := &viewpb.QueryViewOfShard{
			Meta:          &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}},
			StreamingNode: &viewpb.QueryViewOfStreamingNode{},
			QueryNode:     []*viewpb.QueryViewOfQueryNode{{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}}},
		}
		renewed, released := false, false
		lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() { require.False(t, released); renewed = true }, Release: func() { released = true }}
		mirrorView := proto.CloneOf(view)
		mirrorView.Meta.Version.QueryVersion++
		lease.Mirror = &snview.QueryViewLease{Meta: mirrorView.Meta, View: mirrorView, Version: qviews.FromProtoQueryViewVersion(mirrorView.Meta.Version), Renew: func() {}}
		mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
		mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{10}, nil).Build()
		mockey.Mock(mockey.GetMethod(optimizer.NewNoopGlobalOptimizer(), "OptimizeSearch")).To(func(_ context.Context, req *internalpb.SearchRequest) (optimizer.SearchOptimization, error) {
			for _, sub := range req.SubReqs {
				sub.Skip = true
			}
			return optimizer.SearchOptimization{Skip: true}, nil
		}).Build()
		w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
		req := &viewpb.GetQueryPlanRequest{
			Vchannel: qviews.NewShardIDFromQVMeta(view.Meta).VChannel,
			Mvcc:     &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 100, TransformingTimetick: 90}},
			Request:  &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{CollectionID: 1, IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{Nq: 2, Topk: 3}, {Nq: 2, Topk: 4}}}},
		}
		req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}}
		before := proto.Clone(req)
		response, err := w.GetQueryPlan(t.Context(), req)
		require.NoError(t, err)
		require.True(t, renewed)
		require.True(t, released)
		require.Empty(t, response.Primary.Plan.WorkNodes)
		require.NotNil(t, response.GetMirror().GetTarget().GetPlan())
		require.Empty(t, response.Mirror.Target.Plan.WorkNodes)
		require.True(t, proto.Equal(req.GetQueryPlanMvcc(), response.Primary.Plan.Mvcc))
		require.True(t, proto.Equal(view.Meta.Version, response.Primary.Plan.Version))
		require.True(t, proto.Equal(qviews.NewShardIDFromQVMeta(view.Meta).IntoProto(), response.Primary.Plan.ShardId))
		require.Nil(t, response.Primary.ExecutionSummary, "skipping is not evidence of partition/statistics pruning")
		require.NoError(t, qviews.RestoreQueryPlanPayloads(response, req))
		subs := response.Primary.Plan.GetLegacySearchRequest().GetSubReqs()
		require.Len(t, subs, 2)
		for i, sub := range subs {
			require.True(t, sub.Skip)
			require.Equal(t, req.GetLegacySearchRequest().SubReqs[i].Topk, sub.Topk)
			require.Equal(t, []int64{10}, sub.PartitionIDs)
		}
		require.True(t, proto.Equal(before, req), "planning must not mutate the input")
	})
}

func TestQueryPlanSealedSegmentCountRespectsPartitionAndPruning(t *testing.T) {
	view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{
		{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1, SegmentIds: []int64{10, 11, 12}}, {PartitionId: 2, SegmentIds: []int64{20, 21}}}},
		{NodeId: 12, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1, SegmentIds: []int64{30, 31}}}},
	}}
	for _, tc := range []struct {
		name  string
		mode  viewpb.SegmentSelection_Mode
		ids   []int64
		count uint32
	}{
		{"all", viewpb.SegmentSelection_All, nil, 3},
		{"include", viewpb.SegmentSelection_Include, []int64{11}, 1},
		{"include_other_partition", viewpb.SegmentSelection_Include, []int64{11, 20}, 1},
		{"exclude", viewpb.SegmentSelection_Exclude, []int64{11}, 2},
		{"exclude_other_partition", viewpb.SegmentSelection_Exclude, []int64{20, 21}, 3},
		{"exclude_both_partitions", viewpb.SegmentSelection_Exclude, []int64{11, 20, 21}, 2},
		{"none", viewpb.SegmentSelection_None, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{PartitionIDs: []int64{1}}}, WorkNodes: []*viewpb.QueryPlanWorkNode{{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}}, SegmentSelection: &viewpb.SegmentSelection{Mode: tc.mode, SegmentIds: tc.ids}}}}
			count, rows := queryPlanSealedSegmentStats(plan, view, plan.GetLegacySearchRequest().GetPartitionIDs(), -1)
			require.Equal(t, tc.count, count)
			require.Nil(t, rows)
		})
	}
}

func TestQueryPlanSealedSegmentCountWithFullNodeSelection(t *testing.T) {
	view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{
		{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{
			{PartitionId: 1, SegmentIds: []int64{10, 11, 12, 13, 14, 15, 16, 17, 18, 19}},
			{PartitionId: 2, SegmentIds: []int64{20, 21}},
		}},
	}}
	// OptimizePlan encodes worker selections against full node membership,
	// including excluded segments outside the search's partition scope.
	selection := qviews.SelectSegments(
		[]int64{10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21},
		map[int64]struct{}{11: {}, 20: {}, 21: {}},
	)
	require.Equal(t, viewpb.SegmentSelection_Exclude, selection.GetMode())
	for _, tc := range []struct {
		name       string
		partitions []int64
		count      uint32
	}{
		{"requested_partition", []int64{1}, 9},
		{"all_partitions", nil, 9},
		{"excluded_partition", []int64{2}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &viewpb.QueryPlan{
				Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{PartitionIDs: tc.partitions}},
				WorkNodes: []*viewpb.QueryPlanWorkNode{{
					Node:             &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 11}},
					SegmentSelection: selection,
				}},
			}
			count, rows := queryPlanSealedSegmentStats(plan, view, plan.GetLegacySearchRequest().GetPartitionIDs(), -1)
			require.Equal(t, tc.count, count)
			require.Nil(t, rows)
		})
	}
}

func TestQueryPlanFeedbackAdmissionBoundary(t *testing.T) {
	mockey.PatchConvey("only admitted shard planning attempts are counted", t, func() {
		h := &snview.SNQueryViewHandler{}
		w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: h}
		req := &viewpb.GetQueryPlanRequest{CollectionId: 1, Vchannel: "p_1v0", Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}}}
		w.lifetime.SetState(typeutil.LifetimeStateStopped)
		_, err := w.GetQueryPlan(t.Context(), req)
		require.True(t, viewerror.AsViewError(err).IsOnShutdown())
		w.lifetime.SetState(typeutil.LifetimeStateWorking)
		_, err = w.GetQueryPlan(t.Context(), nil)
		require.Error(t, err)
		w.queryViewHandler = nil
		_, err = w.GetQueryPlan(t.Context(), req)
		require.Error(t, err)
		w.queryViewHandler = h
		meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 7}
		lease := &snview.QueryViewLease{Meta: meta, Release: func() {}}
		mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
		req.CollectionId = 2
		_, err = w.GetQueryPlan(t.Context(), req)
		require.Error(t, err)
		require.Empty(t, h.TakeViewFeedback().Shards)
		req.CollectionId = 1
		_, err = w.GetQueryPlan(t.Context(), req)
		require.Error(t, err, "missing read resources fails after admission")
		samples := h.TakeViewFeedback().Shards
		require.Len(t, samples, 1)
		require.EqualValues(t, 7, samples[qviews.NewShardIDFromQVMeta(meta)].ShardID.ReplicaID)
		require.EqualValues(t, 1, samples[qviews.NewShardIDFromQVMeta(meta)].RequestCount)
	})
}

func TestWALReadPreservesCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	available, retire := context.WithCancel(t.Context())
	defer retire()
	cause := viewerror.NewViewNotFound("caller lost its view")
	_, err := whileWALAvailable(ctx, available, func(merged context.Context) (int, error) {
		cancel(cause)
		<-merged.Done()
		return 0, merged.Err()
	})
	require.ErrorIs(t, err, cause)
	retire()
	unexpected := func(context.Context) (int, error) {
		t.Fatal("read started after cancellation")
		return 0, nil
	}
	_, err = whileWALAvailable(ctx, available, unexpected)
	require.ErrorIs(t, err, cause)
	_, err = whileWALAvailable(t.Context(), available, unexpected)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
}

func TestQueryViewScopeCancelsAtWALHandoff(t *testing.T) {
	for _, phase := range []string{"open", "pin"} {
		t.Run(phase, func(t *testing.T) {
			available, retire := context.WithCancel(t.Context())
			defer retire()
			handler := &snview.SNQueryViewHandler{}
			w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: available, lifetime: typeutil.NewLifetime()}}
			defer mockey.Mock((*walAdaptorImpl).queryViewTaskHandler).Return(handler, nil).Build().UnPatch()
			entered := make(chan struct{})
			wait := func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() }
			defer mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(_ *snview.SNQueryViewHandler, ctx context.Context, _ viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
				if phase == "open" {
					return nil, wait(ctx)
				}
				return &viewquery.OpenedReadScope{Release: func() {}, Pin: func(ctx context.Context, _ *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
					return nil, wait(ctx)
				}}, nil
			}).Build().UnPatch()
			done := make(chan error, 1)
			go func() {
				opened, err := w.OpenScope(t.Context(), viewquery.ReadScope{})
				if err == nil {
					_, err = opened.Pin(t.Context(), nil)
					opened.Release()
				}
				done <- err
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("WAL read did not start")
			}
			retire()
			select {
			case err := <-done:
				require.True(t, viewerror.AsViewError(err).IsOnShutdown())
			case <-time.After(5 * time.Second):
				t.Fatal("handoff did not wake read")
			}
			w.lifetime.Wait()
			w.lifetime.SetState(typeutil.LifetimeStateStopped)
			_, err := w.OpenScope(t.Context(), viewquery.ReadScope{})
			require.True(t, viewerror.AsViewError(err).IsOnShutdown())
		})
	}
}

func TestQueryPlanBypassesHandoffForSealedOnlyRequests(t *testing.T) {
	for _, tc := range []struct {
		name       string
		retrieve   *internalpb.RetrieveRequest
		search     *internalpb.SearchRequest
		targetOnly bool
	}{
		{name: "retrieve", retrieve: &internalpb.RetrieveRequest{}},
		{name: "sealed retrieve", retrieve: &internalpb.RetrieveRequest{IgnoreGrowing: true}, targetOnly: true},
		{name: "search", search: &internalpb.SearchRequest{}},
		{name: "sealed search", search: &internalpb.SearchRequest{IgnoreGrowing: true}, targetOnly: true},
		{name: "hybrid active", search: &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{nil, {}, {IgnoreGrowing: true}}}, targetOnly: true},
		{name: "hybrid skipped", search: &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{Skip: true, IgnoreGrowing: true}, {}}}},
		{name: "sealed hybrid", search: &internalpb.SearchRequest{IsAdvanced: true, IgnoreGrowing: true, SubReqs: []*internalpb.SubSearchRequest{{}}}, targetOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &viewpb.GetQueryPlanRequest{Vchannel: "p_1v0"}
			if tc.retrieve != nil {
				req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: tc.retrieve}
			} else {
				req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: tc.search}
			}
			patch := mockey.Mock((*lb.QueryViewLB).Acquire).To(func(_ *lb.QueryViewLB, _ context.Context, route lb.RouteRequest, _ map[int64]struct{}) (*snview.QueryViewLease, error) {
				require.Equal(t, tc.targetOnly, route.TargetOnly)
				require.Equal(t, req.GetBypassHandoff(), route.BypassHandoff)
				return nil, context.Canceled
			}).Build()
			defer patch.UnPatch()
			w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}}
			for _, bypass := range []bool{false, true} {
				req.BypassHandoff = bypass
				_, err := w.GetQueryPlan(t.Context(), req)
				require.ErrorIs(t, err, context.Canceled)
			}
			require.Equal(t, 2, patch.Times())
		})
	}
}

func TestInlineStatisticsFailureReleasesWithoutRenewal(t *testing.T) {
	patchQueryReadRuntime(t)
	mockey.PatchConvey("inline failure is final for the current admission", t, func() {
		w := &walAdaptorImpl{
			roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()},
			readSide:         &roWALAdaptorImpl{readQueries: &vchannel.ReplicaQueries{}},
			queryViewHandler: &snview.SNQueryViewHandler{},
		}
		releases := 0
		meta := &viewpb.QueryViewMeta{Vchannel: "p_1v0", ReplicaId: 1}
		lease := &snview.QueryViewLease{
			Meta: meta, View: &viewpb.QueryViewOfShard{Meta: meta},
			Release: func() { releases++ },
			Renew:   func() { t.Fatal("failed inline statistics must not renew") },
		}
		pins := mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
		mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(&queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}, true).Build()
		mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{10}, nil).Build()
		failure := viewerror.NewViewInvalidated("statistics could not acquire growing resources")
		mockey.Mock((*snview.SNQueryViewHandler).Statistics).Return(int64(0), failure).Build()
		resp, err := w.GetQueryPlan(t.Context(), &viewpb.GetQueryPlanRequest{
			Vchannel:           meta.Vchannel,
			Mvcc:               &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}},
			RoutingConstraints: &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}},
			Request:            &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}},
		})
		require.ErrorIs(t, err, failure)
		require.Nil(t, resp)
		require.Equal(t, 1, pins.Times())
		require.Equal(t, 1, releases)
	})
}

func TestMirroredPlannedQuery(t *testing.T) {
	wait := patchQueryReadRuntime(t)
	wait.UnPatch()
	paramtable.Init()
	for _, op := range []string{"search", "hybrid", "retrieve", "ro retrieve", "sealed", "primary only", "failed mirror", "excluded mirror worker", "excluded mirror view", "writer sealed", "caller canceled", "incompatible schema", "incompatible collection"} {
		t.Run(op, func(t *testing.T) {
			leaseFor := func(version int64, renewed *bool) *snview.QueryViewLease {
				meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{QueryVersion: version}}
				view := &viewpb.QueryViewOfShard{Meta: meta, QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: version, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}}}}
				return &snview.QueryViewLease{Meta: meta, View: view, Version: qviews.FromProtoQueryViewVersion(meta.Version), Renew: func() { *renewed = true }, Release: func() {}}
			}
			caller, cancelCaller := context.WithCancel(t.Context())
			defer cancelCaller()
			writer, seal := context.WithCancel(t.Context())
			defer seal()
			var renewedA, renewedB bool
			a, b := leaseFor(1, &renewedA), leaseFor(2, &renewedB)
			refs := 1
			b.Release = func() { refs-- }
			a.Release = func() {
				refs--
				if a.Mirror != nil {
					a.Mirror.Release()
				}
			}
			a.View.QueryNode[0].Partitions[0].SegmentRowCounts = []int64{5}
			b.View.QueryNode[0].Partitions[0].SegmentIds = []int64{200, 201}
			b.View.QueryNode[0].Partitions[0].SegmentRowCounts = []int64{7, 9}
			switch op {
			case "incompatible schema":
				b.Meta.SchemaVersion = 7
			case "incompatible collection":
				b.Meta.CollectionId = 2
			}
			patch := mockey.Mock((*lb.QueryViewLB).Acquire).To(func(_ *lb.QueryViewLB, _ context.Context, opts lb.RouteRequest, _ map[int64]struct{}) (*snview.QueryViewLease, error) {
				require.Equal(t, op == "sealed", opts.TargetOnly)
				require.False(t, opts.BypassHandoff)
				require.Equal(t, op == "primary only", opts.PrimaryOnly)
				if !opts.TargetOnly && !opts.BypassHandoff && !opts.PrimaryOnly {
					refs++
					a.Mirror = b
				}
				return a, nil
			}).Build()
			defer patch.UnPatch()
			calls := 0
			visibility := mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).To(func(_ *queryresource.QueryRuntime, planCtx context.Context, growing, transforming uint64) error {
				calls++
				require.EqualValues(t, 42, growing)
				require.EqualValues(t, 41, transforming)
				if calls == 2 {
					switch op {
					case "failed mirror":
						return context.DeadlineExceeded
					case "writer sealed":
						seal()
						<-planCtx.Done()
						return planCtx.Err()
					case "caller canceled":
						cancelCaller()
						return planCtx.Err()
					}
				}
				return nil
			}).Build()
			defer visibility.UnPatch()
			parts := mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{10}, nil).Build()
			defer parts.UnPatch()
			optimize := mockey.Mock(mockey.GetMethod(optimizer.NewNoopGlobalOptimizer(), "OptimizeSearch")).To(func(_ context.Context, search *internalpb.SearchRequest) (optimizer.SearchOptimization, error) {
				if op == "search" {
					search.PlaceholderGroup = []byte("optimized vectors")
				}
				return optimizer.SearchOptimization{}, nil
			}).Build()
			defer optimize.UnPatch()
			timeout := "173ms"
			var wantTimeout int64 = 173
			if op == "hybrid" {
				timeout = "250us"
				wantTimeout = 1
			}
			if op == "retrieve" || op == "ro retrieve" {
				timeout = "0s"
				wantTimeout = 0
			}
			key := paramtable.Get().QueryViewCfg.MirroringLinearTimeout.Key
			require.NoError(t, paramtable.Get().Save(key, timeout))
			t.Cleanup(func() { paramtable.Get().Reset(key) })
			mvcc := &viewpb.QueryPlanMVCC{GrowingTimetick: 42, TransformingTimetick: 41}
			req := &viewpb.GetQueryPlanRequest{CollectionId: 1, Vchannel: a.Meta.Vchannel, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: mvcc}}
			req.PrimaryOnly = op == "primary only"
			switch op {
			case "excluded mirror worker":
				req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{2}}
			case "excluded mirror view":
				req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedQueryViews: []*viewpb.QueryViewIdentity{{ReplicaId: b.Meta.ReplicaId, Version: b.Meta.Version}}}
			}
			if op == "search" || op == "hybrid" {
				search := &internalpb.SearchRequest{SerializedExprPlan: []byte("expr")}
				if op == "hybrid" {
					search.IsAdvanced = true
					search.SubReqs = []*internalpb.SubSearchRequest{{PlaceholderGroup: []byte("vector")}}
				}
				req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: search}
			} else {
				req.Request = &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{IgnoreGrowing: op == "sealed", SerializedExprPlan: []byte("expr")}}
			}
			w := &walAdaptorImpl{writerCtx: writer, roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
			getPlan := w.GetQueryPlan
			if op == "ro retrieve" {
				runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
				defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
				getPlan = newQueryReader(t, 100).GetQueryPlan
			}
			resp, err := getPlan(caller, req)
			require.Zero(t, refs)
			if op == "writer sealed" || op == "caller canceled" {
				require.Nil(t, resp)
				require.False(t, renewedA || renewedB)
				require.Equal(t, 2, calls)
				if op == "writer sealed" {
					require.NoError(t, caller.Err())
					require.True(t, viewerror.AsViewError(err).IsOnShutdown())
				} else {
					require.ErrorIs(t, err, context.Canceled)
				}
				return
			}
			require.NoError(t, err)
			require.True(t, renewedA)
			require.EqualValues(t, 1, resp.Primary.Plan.GetVersion().GetQueryVersion())
			require.EqualValues(t, 1, resp.Primary.Plan.GetWorkNodes()[0].GetQueryNode().GetNodeId())
			dual := op == "search" || op == "hybrid" || op == "retrieve" || op == "ro retrieve"
			require.Equal(t, dual, renewedB)
			require.Equal(t, dual, resp.Mirror != nil)
			if req.PrimaryOnly {
				require.Equal(t, 1, calls)
			}
			if dual {
				require.Equal(t, 2, calls)
				require.Equal(t, viewpb.MirrorExecution_RACE_FIRST_WIN, resp.Mirror.Mode)
				require.Equal(t, wantTimeout, resp.Mirror.WarmupTimeoutMs)
				if op != "retrieve" && op != "ro retrieve" {
					require.Equal(t, 1, optimize.Times())
					require.NotSame(t, resp.Primary.Plan.GetLegacySearchRequest(), resp.Mirror.Target.Plan.GetLegacySearchRequest())
				} else {
					require.NotSame(t, resp.Primary.Plan.GetLegacyRetrieveRequest(), resp.Mirror.Target.Plan.GetLegacyRetrieveRequest())
				}
				mirror := resp.Mirror.Target
				require.True(t, proto.Equal(mvcc, mirror.Plan.Mvcc))
				require.True(t, proto.Equal(resp.Primary.Plan.Mvcc, mirror.Plan.Mvcc))
				require.EqualValues(t, 2, mirror.Plan.GetWorkNodes()[0].GetQueryNode().GetNodeId())
				require.EqualValues(t, 2, mirror.Plan.Version.QueryVersion)
				require.NotSame(t, resp.Primary.ClientOptimizeInfo, mirror.ClientOptimizeInfo)
				switch op {
				case "search":
					require.EqualValues(t, 1, resp.Primary.ClientOptimizeInfo.SearchOptimization.SealedSegmentCount)
					require.EqualValues(t, 2, mirror.ClientOptimizeInfo.SearchOptimization.SealedSegmentCount)
					require.Equal(t, []int64{5}, resp.Primary.ClientOptimizeInfo.SearchOptimization.SealedSegmentRowCounts)
					require.Equal(t, []int64{7, 9}, mirror.ClientOptimizeInfo.SearchOptimization.SealedSegmentRowCounts)
					require.Equal(t, []byte("optimized vectors"), resp.Primary.Plan.GetLegacySearchRequest().PlaceholderGroup)
					require.Empty(t, mirror.Plan.GetLegacySearchRequest().PlaceholderGroup)
					require.True(t, mirror.ClientOptimizeInfo.ReusedPayloads.PlaceholderGroup)
				case "hybrid":
					require.Len(t, resp.Primary.ClientOptimizeInfo.SubSearchOptimizations, 1)
					require.Len(t, mirror.ClientOptimizeInfo.SubSearchOptimizations, 1)
					require.Equal(t, []int64{5}, resp.Primary.ClientOptimizeInfo.SubSearchOptimizations[0].SealedSegmentRowCounts)
					require.Equal(t, []int64{7, 9}, mirror.ClientOptimizeInfo.SubSearchOptimizations[0].SealedSegmentRowCounts)
				}
				require.NoError(t, qviews.RestoreQueryPlanPayloads(resp, req))
				require.True(t, proto.Equal(resp.Primary.Plan.GetLegacySearchRequest(), mirror.Plan.GetLegacySearchRequest()))
				require.True(t, proto.Equal(resp.Primary.Plan.GetLegacyRetrieveRequest(), mirror.Plan.GetLegacyRetrieveRequest()))
			}
		})
	}
}

func TestQueryPlanFilteredSearchPopulatesOptimizeInfoWhenAutoFilterEnabled(t *testing.T) {
	paramtable.Init()
	autoIndexKey := paramtable.Get().AutoIndexConfig.Enable.Key
	autoFilterKey := paramtable.Get().AutoIndexConfig.AutoFilterStrategyEnable.Key
	require.NoError(t, paramtable.Get().Save(autoIndexKey, "false"))
	require.NoError(t, paramtable.Get().Save(autoFilterKey, "true"))
	t.Cleanup(func() {
		paramtable.Get().Reset(autoIndexKey)
		paramtable.Get().Reset(autoFilterKey)
	})

	runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
	defer mockey.Mock((*vchannel.PChannelRecoveryManager).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
	defer mockey.Mock((*queryresource.ReadRuntime).GlobalOptimizer).Return(optimizer.NewNoopGlobalOptimizer()).Build().UnPatch()
	defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).Return(nil).Build().UnPatch()
	hints := mockey.Mock((*queryresource.ReadRuntime).SearchOptimizationInfo).To(func(_ *queryresource.ReadRuntime, fieldID int64, count uint32, rowCounts []int64) (*viewpb.SearchOptimizationInfo, error) {
		return &viewpb.SearchOptimizationInfo{
			SealedSegmentCount:     count,
			SealedSegmentRowCounts: rowCounts,
			IndexType:              "HNSW",
			FieldIndexTypes:        map[int64]*viewpb.FieldIndexTypes{103: {IndexTypes: []string{"STL_SORT"}}},
		}, nil
	}).Build()
	defer hints.UnPatch()

	meta := &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{QueryVersion: 1}}
	view := &viewpb.QueryViewOfShard{
		Meta:      meta,
		QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 10, SegmentIds: []int64{100}}}}},
	}
	lease := &snview.QueryViewLease{Meta: meta, View: view, Version: qviews.FromProtoQueryViewVersion(meta.Version), Renew: func() {}, Release: func() {}}
	acquire := mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build()
	defer acquire.UnPatch()

	w := &walAdaptorImpl{
		roWALAdaptorImpl:    &roWALAdaptorImpl{availableCtx: t.Context(), lifetime: typeutil.NewLifetime()},
		queryViewHandler:    &snview.SNQueryViewHandler{},
		viewResourceManager: &vchannel.PChannelRecoveryManager{},
	}
	req := &viewpb.GetQueryPlanRequest{
		CollectionId: 1,
		Vchannel:     meta.Vchannel,
		Mvcc:         &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}},
		Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{
			LegacySearchRequest: &internalpb.SearchRequest{
				CollectionID: 1,
				FieldId:      101,
				Topk:         5,
				SearchType:   internalpb.SearchType_PURE_ANN_SEARCH_WITH_FILTER,
			},
		},
	}
	resp, err := w.GetQueryPlan(t.Context(), req)
	require.NoError(t, err)
	opt := resp.GetPrimary().GetClientOptimizeInfo().GetSearchOptimization()
	require.NotNil(t, opt)
	require.EqualValues(t, 1, opt.GetSealedSegmentCount())
	require.Equal(t, "HNSW", opt.GetIndexType())
	require.Equal(t, []string{"STL_SORT"}, opt.GetFieldIndexTypes()[103].GetIndexTypes())
}

func TestSearchOptimizationInfoRejectsIncompleteMetadata(t *testing.T) {
	missing := merr.WrapErrServiceInternalMsg("missing vector field")
	defer mockey.Mock((*queryresource.ReadRuntime).SearchOptimizationInfo).Return(nil, missing).Build().UnPatch()
	for _, search := range []*internalpb.SearchRequest{
		{FieldId: 101},
		{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{Skip: true}, {FieldId: 101}}},
	} {
		plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: search}}
		info, err := searchOptimizationInfo(plan, &viewpb.QueryViewOfShard{}, &queryresource.ReadRuntime{})
		require.ErrorIs(t, err, missing)
		require.Nil(t, info)
	}
}

func TestQueryPlanSearchTuningInputs(t *testing.T) {
	patchQueryReadRuntime(t)
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{CollectionId: 1, Vchannel: "p_1v0", ReplicaId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1}},
		QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 11, Partitions: []*viewpb.QueryViewOfPartition{
			{PartitionId: 10, SegmentIds: []int64{1, 2}, SegmentRowCounts: []int64{5, 7}},
			{PartitionId: 20, SegmentIds: []int64{3, 4}, SegmentRowCounts: []int64{9}},
		}}},
	}
	lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Version: qviews.FromProtoQueryViewVersion(view.Meta.Version), Renew: func() {}, Release: func() {}}
	defer mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build().UnPatch()
	defer mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).To(func(_ *queryresource.QueryRuntime, _ uint64, ids []int64) ([]int64, error) { return ids, nil }).Build().UnPatch()
	defer mockey.Mock(mockey.GetMethod(optimizer.NewNoopGlobalOptimizer(), "OptimizePlan")).To(func(_ context.Context, plan *viewpb.QueryPlan, _ *viewpb.QueryViewOfShard) (*viewpb.GlobalOptimizerExecutionSummary, error) {
		if plan.GetLegacySearchRequest().GetIsAdvanced() {
			plan.WorkNodes[0].SubSelections = []*viewpb.SegmentSelection{
				{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{2}},
				{Mode: viewpb.SegmentSelection_None},
				{Mode: viewpb.SegmentSelection_Exclude, SegmentIds: []int64{3, 4}},
				{},
			}
		}
		return nil, nil
	}).Build().UnPatch()
	w := &walAdaptorImpl{roWALAdaptorImpl: &roWALAdaptorImpl{availableCtx: context.Background(), lifetime: typeutil.NewLifetime()}, queryViewHandler: &snview.SNQueryViewHandler{}, viewResourceManager: &vchannel.PChannelRecoveryManager{}}
	planFor := func(search *internalpb.SearchRequest) *viewpb.QueryPlanClientOptimizeInfo {
		response, err := w.GetQueryPlan(t.Context(), &viewpb.GetQueryPlanRequest{
			Vchannel: view.Meta.Vchannel,
			Mvcc:     &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1}},
			Request:  &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: search},
		})
		require.NoError(t, err)
		require.NotNil(t, response.GetPrimary().GetClientOptimizeInfo().GetReusedPayloads())
		return response.GetPrimary().GetClientOptimizeInfo()
	}
	info := planFor(&internalpb.SearchRequest{FieldId: 101, PartitionIDs: []int64{10}, IgnoreGrowing: true}).SearchOptimization
	require.Equal(t, []int64{5, 7}, info.SealedSegmentRowCounts)
	require.EqualValues(t, 2, info.SealedSegmentCount)
	empty := planFor(&internalpb.SearchRequest{FieldId: 102, PartitionIDs: []int64{30}, IgnoreGrowing: true}).SearchOptimization
	require.Zero(t, empty.SealedSegmentCount)
	require.EqualValues(t, 102, empty.VectorDim)
	subs := planFor(&internalpb.SearchRequest{IsAdvanced: true, IgnoreGrowing: true, SubReqs: []*internalpb.SubSearchRequest{
		{FieldId: 101, PartitionIDs: []int64{10}, IgnoreGrowing: true},
		{Skip: true},
		{FieldId: 102, IgnoreGrowing: true},
		{FieldId: 103, IgnoreGrowing: true},
	}}).SubSearchOptimizations
	require.Len(t, subs, 4)
	require.Equal(t, []int64{7}, subs[0].SealedSegmentRowCounts)
	require.True(t, proto.Equal(&viewpb.SearchOptimizationInfo{}, subs[1]))
	require.Equal(t, []int64{5, 7}, subs[2].SealedSegmentRowCounts)
	require.EqualValues(t, 102, subs[2].VectorDim)
	require.EqualValues(t, 4, subs[3].SealedSegmentCount)
	require.Nil(t, subs[3].SealedSegmentRowCounts)
}
