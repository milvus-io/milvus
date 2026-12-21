package viewquery_test

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	sq "github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestFrameworkOptimizerOwnsPrivateRequest(t *testing.T) {
	provider := &snview.SNQueryViewHandler{}
	opt := optimizer.NewNoopLocalOptimizer()
	scheduler := sq.NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer scheduler.Close()
	server := viewquery.NewFramework(provider, opt, scheduler)
	releases := 0
	marker := viewerror.NewViewInvalidated("optimizer rejected plan")
	pin := mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(_ *snview.SNQueryViewHandler, _ context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
		require.NotNil(t, scope.SchemaVersion)
		require.True(t, scope.SkipGrowing)
		return &viewquery.OpenedReadScope{Release: func() { releases++ }}, nil
	}).Build()
	defer pin.UnPatch()
	vectors, plan := []byte{1, 2, 3}, []byte{4, 5, 6}
	searchOpt := mockey.Mock(mockey.GetMethod(opt, "OptimizeSearch")).To(func(ctx context.Context, req *internalpb.SearchRequest, _ optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error) {
		require.Same(t, &vectors[0], &req.PlaceholderGroup[0])
		require.Same(t, &plan[0], &req.SerializedExprPlan[0])
		req.Topk = 33
		return optimizer.LocalOptimization{}, marker
	}).Build()
	defer searchOpt.UnPatch()
	queryOpt := mockey.Mock(mockey.GetMethod(opt, "OptimizeRetrieve")).To(func(ctx context.Context, req *internalpb.RetrieveRequest, _ optimizer.LocalSegmentScope) (optimizer.LocalOptimization, error) {
		req.Limit = 77
		return optimizer.LocalOptimization{}, marker
	}).Build()
	defer queryOpt.UnPatch()
	search := &viewpb.SearchOnViewRequest{ShardId: &viewpb.ShardID{Vchannel: "p0_1v0"}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}, Mvcc: &viewpb.QueryPlanMVCC{}, LegacyReq: &internalpb.SearchRequest{IgnoreGrowing: true, Topk: 4, PlaceholderGroup: vectors, SerializedExprPlan: plan}}
	copy := proto.CloneOf(search)
	_, err := server.SearchOnView(t.Context(), search)
	require.Same(t, marker, err)
	require.True(t, proto.Equal(search, copy))
	query := &viewpb.QueryOnViewRequest{ShardId: search.ShardId, Version: search.Version, Mvcc: search.Mvcc, LegacyReq: &internalpb.RetrieveRequest{Limit: 9, IgnoreGrowing: true}}
	_, err = server.QueryOnView(t.Context(), query)
	require.Same(t, marker, err)
	require.EqualValues(t, 9, query.LegacyReq.Limit)
	require.Equal(t, 2, releases)
}

func TestFrameworkHybridSkipsAndEmptySelections(t *testing.T) {
	provider := &snview.SNQueryViewHandler{}
	shard := &viewpb.ShardID{Vchannel: "p0_1v0"}
	selection := &viewpb.SegmentSelection{}
	version := &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}
	req := &viewpb.SearchOnViewRequest{ShardId: shard, Version: version, Mvcc: &viewpb.QueryPlanMVCC{}, LegacyReq: &internalpb.SearchRequest{
		IsAdvanced: true, CollectSearchReadUsage: true, SubReqs: []*internalpb.SubSearchRequest{{Skip: true, Nq: 2}, {Nq: 3}},
	}, SubSelections: []*viewpb.SegmentSelection{nil, selection}}
	scheduler := sq.NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer scheduler.Close()
	server := viewquery.NewFramework(provider, optimizer.NewNoopLocalOptimizer(), scheduler)
	var releases int
	pin := mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(_ *snview.SNQueryViewHandler, _ context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
		require.Same(t, selection, scope.Selection)
		return &viewquery.OpenedReadScope{Release: func() { releases++ }, Pin: func(context.Context, *viewpb.SegmentSelection) (*sq.PinnedSegments, error) {
			return sq.NewPinnedSegments(nil, 0, 0, scope.ShardID.VChannel, nil, nil), nil
		}}, nil
	}).Build()
	defer pin.UnPatch()
	result, err := server.SearchOnView(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, result.LegacyResults.SubResults, 2)
	require.EqualValues(t, 1, result.LegacyResults.SubResults[1].ReqIndex)
	require.NotNil(t, result.GetLegacyResults().GetSearchReadUsage())
	require.Zero(t, result.GetLegacyResults().GetSearchReadUsage().GetDataBytes())
	require.Equal(t, 1, releases)
	req.SubSelections = req.SubSelections[:1]
	_, err = server.SearchOnView(t.Context(), req)
	require.ErrorContains(t, err, "selections")
	req.SubSelections = nil
	req.LegacyReq.SubReqs = nil
	_, err = server.SearchOnView(t.Context(), req)
	require.ErrorContains(t, err, "no sub-requests")
}

func TestFrameworkShutdownWakesFirstViewAcquisition(t *testing.T) {
	for _, op := range []string{"search", "query"} {
		t.Run(op, func(t *testing.T) {
			scheduler := sq.NewSQScheduler(0, metrics.QueryNodeSQScheduler)
			defer scheduler.Close()
			provider := &snview.SNQueryViewHandler{}
			server := viewquery.NewFramework(provider, optimizer.NewNoopLocalOptimizer(), scheduler)
			entered := make(chan struct{})
			defer mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(_ *snview.SNQueryViewHandler, ctx context.Context, _ viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			}).Build().UnPatch()
			shard := &viewpb.ShardID{Vchannel: "p0_1v0"}
			version := &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}
			done := make(chan error, 1)
			go func() {
				if op == "search" {
					_, err := server.SearchOnView(t.Context(), &viewpb.SearchOnViewRequest{ShardId: shard, Version: version, Mvcc: &viewpb.QueryPlanMVCC{}, LegacyReq: &internalpb.SearchRequest{}})
					done <- err
				} else {
					_, err := server.QueryOnView(t.Context(), &viewpb.QueryOnViewRequest{ShardId: shard, Version: version, Mvcc: &viewpb.QueryPlanMVCC{}, LegacyReq: &internalpb.RetrieveRequest{}})
					done <- err
				}
			}()
			<-entered
			scheduler.Close()
			require.True(t, viewerror.AsViewError(<-done).IsOnShutdown())
		})
	}
}

func TestFrameworkHybridExecutionOptions(t *testing.T) {
	scheduler := sq.NewSQScheduler(0, metrics.QueryNodeSQScheduler)
	defer scheduler.Close()
	server := viewquery.NewFramework(&snview.SNQueryViewHandler{}, optimizer.NewNoopLocalOptimizer(), scheduler)
	req := &viewpb.SearchOnViewRequest{
		ShardId: &viewpb.ShardID{Vchannel: "p0_1v0"}, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}, Mvcc: &viewpb.QueryPlanMVCC{},
		LegacyReq:           &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{FieldId: 101}, {FieldId: 102}}},
		ExecutionOptions:    &viewpb.SearchExecutionOptions{FilterOnly: true},
		SubExecutionOptions: []*viewpb.SearchExecutionOptions{{EnableExprCache: true}},
	}
	_, err := server.SearchOnView(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "execution options")
	req.SubExecutionOptions = append(req.SubExecutionOptions, nil)
	defer mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(_ *snview.SNQueryViewHandler, _ context.Context, scope viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
		return &viewquery.OpenedReadScope{Release: func() {}, Pin: func(context.Context, *viewpb.SegmentSelection) (*sq.PinnedSegments, error) {
			return sq.NewPinnedSegments(nil, 0, 0, scope.ShardID.VChannel, []sq.PinnedSegment{{}}, nil), nil
		}}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*sq.PinnedSegments).IDs).Return([]int64{1}).Build().UnPatch()
	defer mockey.Mock((*execution.PreparedViewSearch).Release).Return().Build().UnPatch()
	stop := viewerror.NewViewInvalidated("stop after preparing both plans")
	var plans []*querypb.SearchRequest
	var prepared *execution.PreparedViewSearch
	defer mockey.Mock(execution.PrepareViewSearch).To(func(_ context.Context, _ *segments.Collection, plan *querypb.SearchRequest, _ []segments.Segment, _ int64) (*execution.PreparedViewSearch, error) {
		plans = append(plans, plan)
		if plan.Req.FieldId == 101 {
			prepared = &execution.PreparedViewSearch{}
			return prepared, nil
		}
		return nil, stop
	}).Build().UnPatch()
	for _, tc := range []struct {
		name          string
		parent, child *viewpb.SearchExecutionOptions
		collect       bool
	}{
		{"override parent filter", &viewpb.SearchExecutionOptions{FilterOnly: true, ReturnHitLocations: true}, &viewpb.SearchExecutionOptions{EnableExprCache: true}, true},
		{"cache keeps parent opt-in", &viewpb.SearchExecutionOptions{ReturnHitLocations: true}, &viewpb.SearchExecutionOptions{EnableExprCache: true}, true},
		{"child opt-in", nil, &viewpb.SearchExecutionOptions{ReturnHitLocations: true}, true},
		{"child filter", &viewpb.SearchExecutionOptions{ReturnHitLocations: true}, &viewpb.SearchExecutionOptions{FilterOnly: true}, false},
		{"no opt-in", nil, &viewpb.SearchExecutionOptions{EnableExprCache: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plans = nil
			req.ExecutionOptions = tc.parent
			req.SubExecutionOptions[0] = tc.child
			_, err := server.SearchOnView(t.Context(), req)
			require.ErrorIs(t, err, stop)
			require.Len(t, plans, 2)
			require.EqualValues(t, 101, plans[0].Req.FieldId)
			require.Equal(t, tc.child.GetEnableExprCache(), plans[0].EnableExprCache)
			require.Equal(t, tc.child.GetFilterOnly(), plans[0].FilterOnly)
			require.EqualValues(t, 102, plans[1].Req.FieldId)
			require.Equal(t, tc.parent.GetEnableExprCache(), plans[1].EnableExprCache)
			require.Equal(t, tc.parent.GetFilterOnly(), plans[1].FilterOnly)
			want := &execution.PreparedViewSearch{}
			if tc.collect {
				want.CollectHitLocations()
			}
			require.Equal(t, want, prepared)
		})
	}
}
