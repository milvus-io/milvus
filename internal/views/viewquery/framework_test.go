package viewquery_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	sq "github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/viewquery/viewquerytest"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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

// The provider is substituted; native scan/scoring, SQScheduler stages, reduction
// and late materialization are real. Both worker segment implementations run the
// same request through SearchOnView, not the legacy Search.Execute path.
func TestScheduledBoostScore(t *testing.T) {
	paramtable.Init()
	initcore.InitExecExpressionFunctionFactory()
	fixture := executiontest.NewSegments(t, 2, 3, executiontest.Options{
		SkipSearchReq: true,
		MutateInsertData: func(segment int, data *storage.InsertData) {
			ids := data.Data[109].(*storage.Int64FieldData)
			vectors := data.Data[107].(*storage.FloatVectorFieldData)
			outputs := data.Data[104].(*storage.FloatFieldData)
			timestamps := data.Data[common.TimeStampField].(*storage.Int64FieldData)
			clear(vectors.Data)
			for row := range ids.Data {
				id := int64(2*row + segment + 1)
				ids.Data[row], timestamps.Data[row] = id, 1
				vectors.Data[row*vectors.Dim] = float32(id)
				outputs.Data[row] = float32(id * 10)
			}
		},
	})
	defer fixture.Cleanup()

	// QN executes immutable pinned read states, rather than looking up the base
	// LocalSegment again when the scorer or field-fetch stage runs.
	var fields []int64
	for _, field := range typeutil.GetAllFieldSchemas(fixture.Collection.Schema()) {
		fields = append(fields, field.GetFieldID())
	}
	scoped := fixture.Collection.WithLoadScope([]int64{executiontest.PartitionID}, fields, fields)
	sealed := make([]segments.Segment, len(fixture.Segments))
	for i, segment := range fixture.Segments {
		local := segment.(*segments.LocalSegment)
		read, err := local.PinInitialReadState(t.Context(), local.LoadInfo(), scoped)
		require.NoError(t, err)
		defer read.ReleaseReadState()
		sealed[i] = read
	}

	growing := make([]segments.Segment, len(fixture.Segments))
	for i, data := range fixture.InsertData {
		native, err := fixture.Collection.CreateCSegment(t.Context(), &segcore.CreateCSegmentRequest{SegmentID: int64(i + 1), SegmentType: segcore.SegmentTypeGrowing})
		require.NoError(t, err)
		defer native.Release()
		record, err := storage.TransferInsertDataToInsertRecord(data)
		require.NoError(t, err)
		_, err = native.Insert(t.Context(), &segcore.InsertRequest{RowIDs: data.Data[common.RowIDField].(*storage.Int64FieldData).Data, Timestamps: []uint64{1, 1, 1}, Record: record})
		require.NoError(t, err)
		growing[i] = segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{CollectionID: executiontest.CollectionID, VChannel: "boost_100v0"}, native)
	}

	for _, worker := range []struct {
		name     string
		scope    querypb.DataScope
		selected []segments.Segment
	}{
		{"QN_sealed", querypb.DataScope_Historical, sealed},
		{"SN_growing", querypb.DataScope_Streaming, growing},
	} {
		t.Run(worker.name, func(t *testing.T) {
			for _, legacy := range []bool{false, true} {
				t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
					for _, zeroCopy := range []bool{false, true} {
						t.Run(fmt.Sprintf("zero_copy=%t", zeroCopy), func(t *testing.T) {
							cfg := &paramtable.Get().QueryNodeCfg.EnableResultZeroCopy
							old := cfg.SwapTempValue(fmt.Sprint(zeroCopy))
							defer cfg.SwapTempValue(old)
							scheduler := newBoostScheduler(t, worker.scope)
							var releases atomic.Int64
							req := boostSchedulerRequest(t, fixture, legacy)
							result, err := runBoostSearch(t.Context(), scheduler, fixture.Collection, worker.selected, worker.scope, req, &releases)
							require.NoError(t, err)
							decoded, err := segments.DecodeSearchResults(t.Context(), []*internalpb.SearchResults{result})
							require.NoError(t, err)
							require.Len(t, decoded, 1)
							rows := decoded[0]
							require.Equal(t, []int64{3, 3}, rows.Topks)
							// Each segment initially ranks smaller IDs first. Boost moves the last
							// candidates ahead; each NQ must merge both segments and fetch new offsets.
							require.Equal(t, []int64{4, 5, 6, 4, 5, 6}, rows.GetIds().GetIntId().GetData())
							require.Equal(t, []float32{84, 75, 64, 91, 84, 75}, rows.Scores)
							require.Len(t, rows.FieldsData, 1)
							require.Equal(t, []float32{40, 50, 60, 40, 50, 60}, rows.FieldsData[0].GetScalars().GetFloatData().GetData())
							scheduler.Close()
							require.EqualValues(t, 1, releases.Load())
						})
					}
				})
			}

			for _, cancelScoring := range []bool{false, true} {
				t.Run(fmt.Sprintf("scorer_cancel=%t", cancelScoring), func(t *testing.T) {
					// One slot makes segment 1 complete before segment 2 fails, so cleanup
					// must also discard a successfully boosted frame from the earlier stage.
					cfg := &paramtable.Get().QueryNodeCfg.SearchPoolSize
					old := cfg.SwapTempValue("1")
					defer cfg.SwapTempValue(old)
					scheduler := newBoostScheduler(t, worker.scope)
					var releases, calls, completed, resultReleases atomic.Int64
					var releaseResult func(*segcore.SearchResult)
					releasePatch := mockey.Mock((*segcore.SearchResult).Release).Origin(&releaseResult).To(func(r *segcore.SearchResult) {
						resultReleases.Add(1)
						releaseResult(r)
					}).Build()
					defer releasePatch.UnPatch()
					failure := merr.WrapErrServiceUnavailableMsg("injected scorer failure")
					started := make(chan struct{})
					var score func(context.Context, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction, *arrow.Chunked) (*arrow.Chunked, error)
					patch := mockey.Mock(segments.AsyncComputeScorerScoresOnChunkedOffsets).Origin(&score).To(func(ctx context.Context, segment segments.Segment, req *segcore.SearchRequest, scorer *planpb.ScoreFunction, offsets *arrow.Chunked) (*arrow.Chunked, error) {
						calls.Add(1)
						if segment.ID() == 1 {
							out, err := score(ctx, segment, req, scorer, offsets)
							if err == nil {
								completed.Add(1)
							}
							return out, err
						}
						close(started)
						if cancelScoring {
							<-ctx.Done()
							return nil, context.Cause(ctx)
						}
						return nil, failure
					}).Build()
					defer patch.UnPatch()
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					type response struct {
						result *internalpb.SearchResults
						err    error
					}
					done := make(chan response, 1)
					req := boostSchedulerRequest(t, fixture, false)
					go func() {
						result, err := runBoostSearch(ctx, scheduler, fixture.Collection, worker.selected, worker.scope, req, &releases)
						done <- response{result, err}
					}()
					// Join native workers before removing patches or destroying the fixture.
					defer func() { cancel(); scheduler.Close() }()
					if cancelScoring {
						select {
						case <-started:
						case <-time.After(10 * time.Second):
							t.Fatal("scorer did not start")
						}
						require.Zero(t, releases.Load(), "pinned reads must survive an active scorer")
						cancel()
					}
					select {
					case got := <-done:
						require.Nil(t, got.result, "partial boosted results must not escape")
						if cancelScoring {
							require.ErrorIs(t, got.err, context.Canceled)
						} else {
							require.ErrorIs(t, got.err, failure)
							require.Equal(t, merr.Code(failure), merr.Code(got.err))
						}
					case <-time.After(10 * time.Second):
						cancel()
						t.Fatal("search did not finish")
					}
					scheduler.Close()
					require.EqualValues(t, 2, calls.Load())
					require.EqualValues(t, 1, completed.Load())
					require.EqualValues(t, 2, resultReleases.Load(), "both native search results must be released")
					require.EqualValues(t, 1, releases.Load(), "release the pinned read set exactly once")
				})
			}
		})
	}
}

func newBoostScheduler(t *testing.T, scope querypb.DataScope) *sq.SQScheduler {
	t.Helper()
	group := metrics.QueryNodeSQScheduler
	if scope == querypb.DataScope_Streaming {
		group = metrics.StreamingNodeSQScheduler
	}
	scheduler := sq.NewSQScheduler(739, group)
	t.Cleanup(scheduler.Close)
	return scheduler
}

func runBoostSearch(ctx context.Context, scheduler *sq.SQScheduler, collection *segments.Collection, selected []segments.Segment, scope querypb.DataScope, req *querypb.SearchRequest, releases *atomic.Int64) (*internalpb.SearchResults, error) {
	items := make([]sq.PinnedSegment, len(selected))
	var releaseReads []func()
	for i, seg := range selected {
		items[i] = sq.PinnedSegment{Segment: seg, ReadIdentity: seg}
		if read, ok := seg.(segments.ReadState); ok {
			releaseReads = append(releaseReads, read.RetainReadState())
		}
	}
	reads := sq.NewPinnedSegments(collection, scope, 10, "boost_100v0", items, func() {
		for _, release := range releaseReads {
			release()
		}
		releases.Add(1)
	})
	return viewquerytest.Search(ctx, scheduler, reads, req, &viewpb.QueryPlanMVCC{GrowingTimetick: 10, TransformingTimetick: 10})
}

func boostSchedulerRequest(t *testing.T, fixture *executiontest.Segments, legacy bool) *querypb.SearchRequest {
	t.Helper()
	schema := fixture.Collection.Schema()
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	field := schema.Fields[9].Name
	plan := &planpb.PlanNode{Node: &planpb.PlanNode_VectorAnns{VectorAnns: &planpb.VectorANNS{FieldId: 107, VectorType: planpb.VectorType_FloatVector, PlaceholderTag: "$0", QueryInfo: &planpb.QueryInfo{Topk: 3, MetricType: "L2", SearchParams: "{}", RoundDecimal: -1}}}, OutputFieldIds: []int64{104}}
	if legacy {
		filter := field + " >= {threshold}"
		values := map[string]*schemapb.TemplateValue{"threshold": {Val: &schemapb.TemplateValue_Int64Val{Int64Val: 4}}}
		scorer, err := planparserv2.CreateSearchScorer(helper, &schemapb.FunctionSchema{Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "boost"}, {Key: "weight", Value: "100"}, {Key: "filter", Value: filter}}}, values, nil)
		require.NoError(t, err)
		plan.Scorers = []*planpb.ScoreFunction{scorer}
		plan.ScoreOption = &planpb.ScoreOption{FunctionMode: planpb.FunctionMode_FunctionModeSum, BoostMode: planpb.BoostMode_BoostModeSum}
	} else {
		filter := field + " >= 4"
		boost := executiontest.MapOpWithParams("bonus", "boost_score", map[string]*schemapb.FunctionParamValue{"weight": {Value: &schemapb.FunctionParamValue_DoubleValue{DoubleValue: 100}}, "filter": executiontest.StringParam(filter)})
		combine := executiontest.MapOpWithParams("$score", "num_combine", map[string]*schemapb.FunctionParamValue{"mode": executiontest.StringParam("sum"), "null_policy": executiontest.StringParam("skip")}, executiontest.ColumnArg("$score"), executiontest.ColumnArg("bonus"))
		plan.QuerynodeFunctionChains = []*schemapb.FunctionChain{executiontest.L0FunctionChain(boost, combine)}
	}
	blob, err := proto.Marshal(plan)
	require.NoError(t, err)
	dim := fixture.InsertData[0].Data[107].(*storage.FloatVectorFieldData).Dim
	first, second := make([]float32, dim), make([]float32, dim)
	second[0] = 1
	placeholders, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{typeutil.Float32ArrayToBytes(first), typeutil.Float32ArrayToBytes(second)}}}})
	require.NoError(t, err)
	return &querypb.SearchRequest{Req: &internalpb.SearchRequest{CollectionID: executiontest.CollectionID, Topk: 3, Nq: 2, DslType: commonpb.DslType_BoolExprV1, SerializedExprPlan: blob, PlaceholderGroup: placeholders, OutputFieldsId: []int64{104}}}
}
