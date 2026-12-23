package adaptor

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/querynodev2/transformlogbuffer"
	clientmanager "github.com/milvus-io/milvus/internal/streamingnode/client/manager"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/lb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const replicaVC = "p_1v0"

func newQueryReader(t *testing.T, through uint64) *roWALAdaptorImpl {
	impl := newFirstTimeTickWALImpls(nil)
	impl.channel = types.PChannelInfo{Name: "p", WALReplicaID: 42, AccessMode: types.AccessModeRO}
	buf := replica.NewBuffer(through)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &roWALAdaptorImpl{roWALImpls: impl, lifetime: typeutil.NewLifetime(), availableCtx: ctx, availableCancel: cancel, replicaBuffer: buf, queryMVCC: buf.QueryMVCC(), readViews: &snview.SNQueryViewHandler{}, readQueries: &vchannel.ReplicaQueries{}}
}

type replicaStreamManager struct{ wal.TransformLogStreamManager }

func (*replicaStreamManager) AcquireStream(context.Context, string) (wal.TransformLogStream, error) {
	panic("unpatched")
}

func TestROQueryPlanLiveTransformVisibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	writer := mvcc.NewQueryMVCCManager(100)
	writer.ApplyRecoveryBarrier(replicaVC, 100)
	pub := replica.NewPublisher(&streamingpb.WALCheckpoint{TimeTick: 100})
	defer pub.Close()
	pub.SetQueryMVCC(writer)
	pub.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 42}}}, true)
	sub, first, err := pub.Subscribe(42)
	require.NoError(t, err)
	defer sub.Close()
	ro := newQueryReader(t, 100)
	ro.queryMVCC.SeedReplica(first.MvccThrough, first.VchannelMvcc)

	manager := walsummary.NewManager(walsummary.ManagerConfig{})
	manager.ObserveQueryBarrier(replicaVC, 100)
	stream := walsummary.NewDispatchStream(manager)
	defer stream.Close()
	// The stream outlives the QN's Subscribe call, as with the production client.
	var subscribe func(*walsummary.DispatchStream, context.Context, wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error)
	defer mockey.Mock((*walsummary.DispatchStream).Subscribe).Origin(&subscribe).To(func(s *walsummary.DispatchStream, _ context.Context, opt wal.TransformLogSubscriptionOption) (wal.TransformLogSubscription, error) {
		return subscribe(s, ctx, opt)
	}).Build().UnPatch()
	defer mockey.Mock((*replicaStreamManager).AcquireStream).Return(stream, nil).Build().UnPatch()
	qn := transformlogbuffer.New(&replicaStreamManager{}, 1)
	view := qviews.NewQueryViewAtQueryNode(&viewpb.QueryViewMeta{Vchannel: replicaVC}, &viewpb.QueryViewOfQueryNode{NodeId: 1}).(*qviews.QueryViewAtQueryNode)
	guard, err := qn.Acquire(ctx, view)
	require.NoError(t, err)
	defer guard.Release()
	require.NoError(t, guard.WaitTransformVisible(ctx, 100))

	insert := message.NewInsertMessageBuilderV1().WithVChannel(replicaVC).WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 1, Rows: 1}}}).WithBody(&msgpb.InsertRequest{CollectionID: 1, NumRows: 1, RowIDs: []int64{1}, Timestamps: []uint64{120}}).MustBuildMutable().WithTimeTick(120).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(120))
	tick := message.NewTimeTickMessageBuilderV1().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).WithAllVChannel().MustBuildMutable().WithTimeTick(140).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(140))
	batch := []message.ImmutableMessage{insert, tick}
	for _, msg := range batch {
		manager.ObserveMessage(ctx, msg)
	}
	ro.replicaBuffer.Observe(batch, 140)
	for _, b := range []uint64{110, 130, 140} {
		pair, err := ro.resolveQueryPlanMVCC(ctx, &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: b}}, replicaVC)
		require.NoError(t, err)
		require.Equal(t, min(b, 120), pair.GrowingTimetick)
		require.EqualValues(t, 100, pair.TransformingTimetick)
		require.NoError(t, guard.WaitTransformVisible(ctx, pair.TransformingTimetick))
	}
	writer.Publish(queryMVCCMessages(batch), 140, nil)
	writer.Confirm(140, true)
	pub.PublishCheckpoint(&streamingpb.WALCheckpoint{TimeTick: 140})
	update, err := sub.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 140, update.MvccThrough)
	require.EqualValues(t, 120, update.VchannelMvcc[replicaVC].GrowingTimetick)
	require.EqualValues(t, 100, update.VchannelMvcc[replicaVC].TransformingTimetick)
	require.EqualValues(t, 100, first.VchannelMvcc[replicaVC].GrowingTimetick)

	// No additional TransformLog delivery or scanner progress on idle ticks.
	writer.Publish(nil, 500, nil)
	writer.Confirm(500, false)
	idle, err := sub.Next(ctx)
	require.NoError(t, err)
	ro.replicaBuffer.ObserveEmptyRange(1, idle.EmptyAfter, idle.EmptyThrough)
	pair, err := ro.resolveQueryPlanMVCC(ctx, &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 400}}, replicaVC)
	require.NoError(t, err)
	require.EqualValues(t, 120, pair.GrowingTimetick)
	require.EqualValues(t, 100, pair.TransformingTimetick)
	require.NoError(t, guard.WaitTransformVisible(ctx, pair.TransformingTimetick))
}

func TestROQueryPlanIdleRange(t *testing.T) {
	resource.InitForTest(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader := newQueryReader(t, 100)
	reader.readQueries = vchannel.NewReplicaQueries(reader.availableCtx, "p", reader.replicaBuffer, 100)
	defer reader.readQueries.Close()
	reader.follower = newFollower("p", reader.readViews, nil)
	writer := mvcc.NewQueryMVCCManager(100)
	writer.ApplyRecoveryBarrier(replicaVC, 100)
	pub := replica.NewPublisher(nil)
	defer pub.Close()
	pub.SetQueryMVCC(writer)
	pub.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 42}}}, true)
	sub, snapshot, err := pub.Subscribe(42)
	require.NoError(t, err)
	defer sub.Close()
	defer mockey.Mock((*clientmanager.WALReplicaClient).Follow).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _ types.PChannelInfo, apply func(context.Context, int64, *streamingpb.WALReplicaState, bool) error, _ func(context.Context) (*streamingpb.WatchWALReplicaStateRequest, error)) {
		if err := apply(ctx, 1, snapshot, true); err != nil {
			t.Error(err)
			return
		}
		change, err := sub.Next(ctx)
		if err != nil {
			t.Error(err)
			return
		}
		if err := apply(ctx, 1, change, false); err != nil {
			t.Error(err)
		}
	}).Build().UnPatch()
	reader.startFollowing()
	defer reader.stopFollowing()
	writer.Publish(nil, 500, nil)
	writer.Confirm(500, false)
	select {
	case <-reader.followDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
	lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}, Renew: func() {}}
	defer mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build().UnPatch()
	runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
	defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
	defer mockey.Mock((*queryresource.ReadRuntime).GlobalOptimizer).Return(optimizer.NewNoopGlobalOptimizer()).Build().UnPatch()
	defer mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{1}, nil).Build().UnPatch()
	wait := mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).To(func(_ *queryresource.QueryRuntime, _ context.Context, g, tr uint64) error {
		require.EqualValues(t, 100, g)
		require.EqualValues(t, 100, tr)
		return nil
	}).Build()
	defer wait.UnPatch()
	req := &viewpb.GetQueryPlanRequest{
		Vchannel: replicaVC,
		Mvcc:     &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded},
		Request:  &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: 400}},
	}
	check := func() {
		t.Helper()
		resp, err := reader.GetQueryPlan(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, 100, resp.Primary.Plan.Mvcc.GrowingTimetick)
		require.EqualValues(t, 100, resp.Primary.Plan.Mvcc.TransformingTimetick)
	}
	check()
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}
	check()
	req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 450}
	check()
	require.Equal(t, 3, wait.Times())
	require.EqualValues(t, 100, reader.Through())
	require.EqualValues(t, 500, reader.replicaBuffer.QueryThrough())
}

func TestROQueryPlanAdmission(t *testing.T) {
	w := newQueryReader(t, 100)
	ctx := t.Context()
	_, err := w.GetMVCCTimestamp(ctx, nil)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	req.Mvcc = nil
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.Error(t, err)
	req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{}
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.Error(t, err)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	_, err = newQueryReader(t, 0).resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound())
	w.queryMVCC.SeedReplica(100, map[string]*viewpb.QueryPlanMVCC{replicaVC: {GrowingTimetick: 98, TransformingTimetick: 90}})
	req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: 1}}
	snap, err := w.resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.NoError(t, err)
	require.EqualValues(t, 98, snap.GrowingTimetick)
	w.replicaBuffer.Close()
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	w.readQueries = nil
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound())
	w.lifetime.SetState(typeutil.LifetimeStateStopped)
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
}

func TestROQueryPlanWaitThrough(t *testing.T) {
	for _, mode := range []string{"Bounded", "Session", "Barrier", "Caller", "Shutdown"} {
		t.Run(mode, func(t *testing.T) {
			w := newQueryReader(t, 100)
			w.queryMVCC.SeedReplica(150, map[string]*viewpb.QueryPlanMVCC{replicaVC: {GrowingTimetick: 150, TransformingTimetick: 98}})
			req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}, Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: 120}}}
			if mode == "Barrier" {
				req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 120}
			}
			if mode == "Session" {
				req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}
			}
			entered := make(chan uint64, 1)
			var original func(*replica.Buffer, context.Context, uint64) error
			defer mockey.Mock((*replica.Buffer).WaitQueryThrough).Origin(&original).To(func(b *replica.Buffer, ctx context.Context, floor uint64) error {
				entered <- floor
				return original(b, ctx, floor)
			}).Build().UnPatch()
			view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
			lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}}
			defer mockey.Mock((*lb.QueryViewLB).Acquire).Return(lease, nil).Build().UnPatch()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			var pair *viewpb.QueryPlanMVCC
			go func() {
				var err error
				if mode == "Caller" || mode == "Shutdown" {
					_, err = w.GetQueryPlan(ctx, req)
				} else {
					pair, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC)
				}
				done <- err
			}()
			select {
			case floor := <-entered:
				require.EqualValues(t, 120, floor)
			case err := <-done:
				t.Fatalf("returned before waiting: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			switch mode {
			case "Caller":
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
			case "Shutdown":
				w.availableCancel()
				require.True(t, viewerror.AsViewError(<-done).IsOnShutdown())
			default:
				w.replicaBuffer.Observe(nil, 140)
				require.NoError(t, <-done)
				want := uint64(140)
				if mode == "Barrier" {
					want = 120
				}
				require.Equal(t, want, pair.GrowingTimetick)
				require.EqualValues(t, 98, pair.TransformingTimetick)
			}
		})
	}
}

func TestROQueryPlanReadinessBudget(t *testing.T) {
	for _, stage := range []string{"recovery", "floor", "explicit", "visibility"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newQueryReader(t, 100)
				id := qviews.ShardID{VChannel: replicaVC, ReplicaID: 1}
				candidate := lb.Candidate{ShardID: id, Recovering: true, Changed: make(chan struct{})}
				if stage != "recovery" {
					candidate = lb.Candidate{ShardID: id, Target: &qviews.QueryViewVersion{QueryVersion: 1}}
					view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
					lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}}
					defer mockey.Mock((*snview.SNQueryViewHandler).PinView).Return(lease, nil).Build().UnPatch()
				}
				defer mockey.Mock((*snview.SNQueryViewHandler).ListCandidates).Return(lb.Candidates{Shards: []qviews.ShardID{id}}, nil).Build().UnPatch()
				defer mockey.Mock((*snview.SNQueryViewHandler).InspectCandidate).Return(candidate, nil).Build().UnPatch()
				req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 120}}
				if stage == "explicit" || stage == "visibility" {
					req.Mvcc = &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 95, TransformingTimetick: 120}}
				}
				if stage == "explicit" {
					// A missing runtime would return ViewNotFound if the floor wait were skipped.
					defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(nil, false).Build().UnPatch()
				}
				if stage == "visibility" {
					w.replicaBuffer.Observe(nil, 120)
					runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
					defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
					defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).To(func(_ *queryresource.QueryRuntime, ctx context.Context, _, _ uint64) error {
						<-ctx.Done()
						return ctx.Err()
					}).Build().UnPatch()
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				start := time.Now()
				_, err := w.GetQueryPlan(ctx, req)
				require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
				require.NoError(t, ctx.Err())
				require.Equal(t, time.Second, time.Since(start))

				short, stop := context.WithTimeout(ctx, time.Millisecond)
				defer stop()
				_, err = w.GetQueryPlan(short, req)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				done := make(chan error, 1)
				go func() {
					_, err := w.GetQueryPlan(ctx, req)
					done <- err
				}()
				synctest.Wait()
				require.Empty(t, done)
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
			})
		})
	}
}

func TestROQueryPlanSelection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newQueryReader(t, 0)
		zero := &viewpb.QueryPlanMVCC{}
		pair, err := w.resolveQueryPlanMVCC(t.Context(), &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: zero}}, replicaVC)
		require.NoError(t, err)
		require.Same(t, zero, pair)
		defer mockey.Mock((*snview.SNQueryViewHandler).ListCandidates).Return(lb.Candidates{Shards: []qviews.ShardID{{VChannel: replicaVC, ReplicaID: 1}, {VChannel: replicaVC, ReplicaID: 2}}}, nil).Build().UnPatch()
		version := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
		var bypasses []bool
		defer mockey.Mock((*snview.SNQueryViewHandler).InspectCandidate).To(func(_ *snview.SNQueryViewHandler, _ context.Context, id qviews.ShardID, route lb.RouteRequest) (lb.Candidate, error) {
			require.True(t, route.TargetOnly)
			bypasses = append(bypasses, route.BypassHandoff)
			return lb.Candidate{ShardID: id, Target: &version}, nil
		}).Build().UnPatch()
		defer mockey.Mock((*snview.SNQueryViewHandler).PinView).To(func(_ *snview.SNQueryViewHandler, _ context.Context, id qviews.ShardID, _ qviews.QueryViewVersion, _ bool) (*snview.QueryViewLease, error) {
			view := newQueryShutdownTestView(replicaVC, id.ReplicaID, viewpb.QueryViewState_QueryViewStateUp)
			return &snview.QueryViewLease{Meta: view.Meta, View: view, Version: version, Release: func() {}, Renew: func() {}}, nil
		}).Build().UnPatch()
		runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
		defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
		defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).To(func(_ *queryresource.QueryRuntime, _ context.Context, g, tick uint64) error {
			require.EqualValues(t, 91, g)
			require.EqualValues(t, 88, tick)
			return nil
		}).Build().UnPatch()
		defer mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{1}, nil).Build().UnPatch()
		defer mockey.Mock((*snview.SNQueryViewHandler).Statistics).Return(int64(3), nil).Build().UnPatch()
		req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 91, TransformingTimetick: 88}}, Request: &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}}}
		// The explicit pair must survive waiting for the higher growing frontier.
		w.replicaBuffer.Observe(nil, 88)
		start := time.Now()
		advance := time.AfterFunc(time.Millisecond, func() { w.replicaBuffer.Observe(nil, 91) })
		defer advance.Stop()
		resp, err := w.GetQueryPlan(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, time.Millisecond, time.Since(start))
		require.True(t, resp.GetRoutingHints().GetHasAlternativeReplica())
		// Only the alternative probe forces bypass on the first request.
		require.Equal(t, []bool{req.GetBypassHandoff(), true}, bypasses)
		bypasses = nil
		req.BypassHandoff = true
		req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{1}}
		resp, err = w.GetQueryPlan(t.Context(), req)
		require.NoError(t, err)
		require.EqualValues(t, 2, resp.Primary.Plan.ShardId.ReplicaId)
		require.Equal(t, []bool{req.GetBypassHandoff()}, bypasses)
		require.Nil(t, resp.GetRoutingHints())
		req.RoutingConstraints.ExcludedReplicaIds = []int64{1, 2}
		_, err = w.GetQueryPlan(t.Context(), req)
		require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	})
}

func TestROQueryScopeSurvivesWriterSeal(t *testing.T) {
	reader := newQueryReader(t, 100)
	writerCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	writer := &walAdaptorImpl{readSide: reader, writerCtx: writerCtx, cancelWriter: cancel, roWALAdaptorImpl: newQueryReader(t, 100)}
	writer.replicaPublisher = replica.NewPublisher(nil)
	releases := 0
	defer mockey.Mock((*snview.SNQueryViewHandler).OpenScope).To(func(h *snview.SNQueryViewHandler, _ context.Context, _ viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
		require.Same(t, reader.readViews, h)
		return &viewquery.OpenedReadScope{Release: func() { releases++ }, Pin: func(ctx context.Context, _ *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error) {
			return nil, ctx.Err()
		}}, nil
	}).Build().UnPatch()
	scope := viewquery.ReadScope{ShardID: qviews.ShardID{VChannel: replicaVC}}
	opened, err := writer.OpenScope(t.Context(), scope)
	require.NoError(t, err)
	require.NoError(t, writer.SealHandoff(t.Context()))
	_, _, err = writer.admitQuery(t.Context())
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	_, err = opened.Pin(t.Context(), nil)
	require.NoError(t, err)
	opened.Release()
	writer.availableCancel()
	pending, err := writer.OpenScope(t.Context(), scope)
	require.NoError(t, err)
	reader.availableCancel()
	_, err = pending.Pin(t.Context(), nil)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	pending.Release()
	_, err = reader.OpenScope(t.Context(), scope)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	reader.lifetime.Wait()
	require.Equal(t, 2, releases)

	// Without a physical read side the original writer context still fences Pin.
	legacy := &walAdaptorImpl{roWALAdaptorImpl: newQueryReader(t, 100), queryViewHandler: reader.readViews}
	legacy.writerCtx, legacy.cancelWriter = context.WithCancel(t.Context())
	defer legacy.cancelWriter()
	before, err := legacy.OpenScope(t.Context(), scope)
	require.NoError(t, err)
	legacy.cancelWriter()
	_, err = before.Pin(t.Context(), nil)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	before.Release()
	_, err = legacy.OpenScope(t.Context(), scope)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	_, err = reader.OpenScope(t.Context(), viewquery.ReadScope{})
	require.True(t, viewerror.AsViewError(err).IsViewNotFound())
}

func TestROQueryPlanFollowWriterBaseline(t *testing.T) {
	resource.InitForTest(t)
	reader := newQueryReader(t, 100)
	reader.readQueries = vchannel.NewReplicaQueries(reader.availableCtx, "p", reader.replicaBuffer, 100)
	defer reader.readQueries.Close()
	reader.follower = newFollower("p", reader.readViews, nil)
	defer mockey.Mock((*clientmanager.WALReplicaClient).Follow).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _ types.PChannelInfo, apply func(context.Context, int64, *streamingpb.WALReplicaState, bool) error, reports func(context.Context) (*streamingpb.WatchWALReplicaStateRequest, error)) {
		state := &streamingpb.WALReplicaState{
			Checkpoint:  &streamingpb.WALCheckpoint{MessageId: walimplstest.NewTestMessageID(100).IntoProto(), TimeTick: 100},
			MvccThrough: 200, VchannelMvcc: map[string]*viewpb.QueryPlanMVCC{replicaVC: {GrowingTimetick: 95, TransformingTimetick: 80}},
			EmptyAfter: 100, EmptyThrough: 200,
		}
		if err := apply(ctx, 1, state, true); err != nil {
			t.Error(err)
			return
		}
		// A same-term reconnect can refresh the seed without
		// extending the previously confirmed interval.
		legacy := &streamingpb.WALReplicaState{MvccThrough: 220, VchannelMvcc: state.VchannelMvcc}
		if err := apply(ctx, 1, legacy, true); err != nil {
			t.Error(err)
			return
		}
		if reader.replicaBuffer.QueryThrough() != 200 {
			t.Error("missing proof on reconnect changed the confirmed prefix")
		}
		pair, ok := reader.queryMVCC.ReplicaSnapshot(replicaVC, 0)
		if !ok || pair.GrowingTimetick != 95 || pair.TransformingTimetick != 80 {
			t.Errorf("wrong execution frontiers after reconnect: %v", pair)
		}
		// The next writer's opening barrier is strictly beyond that prefix.
		// Its heartbeat cannot authorize a read across the unscanned barrier.
		next := &streamingpb.WALReplicaState{
			MvccThrough: 300, VchannelMvcc: map[string]*viewpb.QueryPlanMVCC{replicaVC: {GrowingTimetick: 250, TransformingTimetick: 250}},
			EmptyAfter: 250, EmptyThrough: 300,
		}
		if err := apply(ctx, 2, next, true); err != nil {
			t.Error(err)
			return
		}
		if err := apply(ctx, 2, &streamingpb.WALReplicaState{}, false); err != nil {
			t.Error(err)
			return
		}
		report, err := reports(ctx)
		if err != nil || report.GetBufferFloor() != 100 {
			t.Errorf("invalid floor report %v, %v", report, err)
		}
	}).Build().UnPatch()
	reader.startFollowing()
	reader.startFollowing()
	<-reader.followDone
	reader.stopFollowing()
	pair, ok := reader.queryMVCC.ReplicaSnapshot(replicaVC, 0)
	require.True(t, ok)
	require.EqualValues(t, 100, pair.GrowingTimetick)
	require.EqualValues(t, 100, pair.TransformingTimetick)
	// The higher term fences the old proof until the scanner reaches its barrier.
	require.EqualValues(t, 100, reader.replicaBuffer.QueryThrough())
	barrier := message.NewRecoveryBarrierMessageBuilderV2().
		WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
		WithAllVChannel().MustBuildMutable().WithTimeTick(250).IntoImmutableMessage(walimplstest.NewTestMessageID(250))
	reader.replicaBuffer.Observe([]message.ImmutableMessage{barrier}, 250)
	require.EqualValues(t, 300, reader.replicaBuffer.QueryThrough())
	pair, ok = reader.queryMVCC.ReplicaSnapshot(replicaVC, 280)
	require.True(t, ok)
	require.EqualValues(t, 250, pair.GrowingTimetick)
	require.EqualValues(t, 250, pair.TransformingTimetick)
}
