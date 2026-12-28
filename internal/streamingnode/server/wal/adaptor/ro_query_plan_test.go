package adaptor

import (
	"context"
	"io"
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
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/replica"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/queryresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const replicaVC = "p_1v0"

func newQueryReader(t *testing.T, through uint64) *roWALAdaptorImpl {
	impl := newFirstTimeTickWALImpls(nil)
	impl.channel = types.PChannelInfo{Name: "p", WALReplicaID: 42, AccessMode: types.AccessModeRO}
	buf := replica.NewBuffer(through)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return &roWALAdaptorImpl{roWALImpls: impl, lifetime: typeutil.NewLifetime(), availableCtx: ctx, availableCancel: cancel, replicaBuffer: buf, readViews: &snview.SNQueryViewHandler{}, readQueries: &vchannel.ReplicaQueries{}}
}

type replicaStreamManager struct{ wal.TransformLogStreamManager }

func (*replicaStreamManager) AcquireStream(context.Context, string) (wal.TransformLogStream, error) {
	panic("unpatched")
}

func TestROQueryPlanLiveTransformVisibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ro := newQueryReader(t, 90)
	manager := walsummary.NewManager(walsummary.ManagerConfig{})
	manager.ObserveQueryBarrier(replicaVC, 90)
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
	require.NoError(t, guard.WaitTransformVisible(ctx, 90))
	barrier := newScannerTestMessage(t, 100, "", message.MessageTypeRecoveryBarrier, true)
	manager.ObserveMessage(ctx, barrier)
	ro.replicaBuffer.Observe([]message.ImmutableMessage{barrier}, 100)
	require.NoError(t, guard.WaitTransformVisible(ctx, 100))

	insert := message.NewInsertMessageBuilderV1().WithVChannel(replicaVC).WithHeader(&message.InsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 1, Rows: 1}}}).WithBody(&msgpb.InsertRequest{CollectionID: 1, NumRows: 1, RowIDs: []int64{1}, Timestamps: []uint64{120}}).MustBuildMutable().WithTimeTick(120).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(120))
	tick := message.NewTimeTickMessageBuilderV1().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&message.TimeTickMsg{}).WithAllVChannel().MustBuildMutable().WithTimeTick(140).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(140))
	batch := []message.ImmutableMessage{insert, tick}
	for _, msg := range batch {
		manager.ObserveMessage(ctx, msg)
	}
	ro.replicaBuffer.Observe(batch, 140)
	for _, b := range []uint64{110, 130, 140} {
		pair, err := ro.resolveQueryPlanMVCC(ctx, &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: b}}, replicaVC, readWALWaitDeadline(ctx))
		require.NoError(t, err)
		require.Equal(t, min(b, 120), pair.GrowingTimetick)
		require.EqualValues(t, 100, pair.TransformingTimetick)
		require.NoError(t, guard.WaitTransformVisible(ctx, pair.TransformingTimetick))
	}
	last := newScannerTestMessage(t, 150, replicaVC, message.MessageTypeInsert, true)
	barrier = newScannerTestMessage(t, 150, "", message.MessageTypeRecoveryBarrier, true)
	manager.ObserveMessage(ctx, last)
	manager.ObserveMessage(ctx, barrier)
	ro.replicaBuffer.Observe([]message.ImmutableMessage{last, barrier}, 150)
	pair, ok := ro.replicaBuffer.QuerySnapshot(replicaVC, 0)
	require.True(t, ok)
	require.EqualValues(t, 150, pair.TransformingTimetick)
	require.NoError(t, guard.WaitTransformVisible(ctx, pair.TransformingTimetick))
}

func (w *roWALAdaptorImpl) resolveQueryPlanMVCC(ctx context.Context, req *viewpb.GetQueryPlanRequest, vc string, deadline time.Time) (*viewpb.QueryPlanMVCC, error) {
	q := roQuery{w}
	target, barrier, err := q.parseQueryPlanMVCC(req)
	if err != nil {
		return nil, err
	}
	pair, err := q.resolve(ctx, deadline, req, vc, target, barrier)
	return pair, q.mapPlanError(ctx, err)
}

func TestROQueryPlanIdleBounded(t *testing.T) {
	ctx := t.Context()
	reader := newQueryReader(t, 90)
	reader.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 100, "", message.MessageTypeRecoveryBarrier, true)}, 100)
	reader.writerClock.Observe(1, 100, 400)
	defer mockey.Mock(candidate.Scan).To(func(_ context.Context, _ candidate.CandidateStore, route candidate.RouteRequest, _ bool) (*candidate.Snapshot, error) {
		return &candidate.Snapshot{Replicas: []candidate.Candidate{{
			ShardID: qviews.ShardID{VChannel: route.VChannel, ReplicaID: 1}, Target: &qviews.QueryViewVersion{},
		}}}, nil
	}).Build().UnPatch()
	defer mockey.Mock((*snview.SNQueryViewHandler).PinView).To(func(_ *snview.SNQueryViewHandler, _ context.Context, id qviews.ShardID, _ qviews.QueryViewVersion, _ bool) (*snview.QueryViewLease, error) {
		view := newQueryShutdownTestView(id.VChannel, id.ReplicaID, viewpb.QueryViewState_QueryViewStateUp)
		return &snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}, Renew: func() {}}, nil
	}).Build().UnPatch()
	runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
	defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
	defer mockey.Mock((*queryresource.ReadRuntime).GlobalOptimizer).Return(optimizer.NewNoopGlobalOptimizer()).Build().UnPatch()
	defer mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{1}, nil).Build().UnPatch()
	wait := mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisibleUntil).To(func(_ *queryresource.QueryRuntime, _ context.Context, _ time.Time, g, tr uint64) error {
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
		require.EqualValues(t, 100, resp.Mvcc.GrowingTimetick)
		require.EqualValues(t, 100, resp.Mvcc.TransformingTimetick)
	}
	check()
	reader.writerClock.Reset(1)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}
	writer := &walAdaptorImpl{readSide: newQueryReader(t, 100), param: &interceptors.InterceptorBuildParam{MVCCManager: mvcc.NewMVCCManager(100)}}
	persisted, confirmed := writer.ReplicaTimeTick()
	require.EqualValues(t, 100, persisted)
	require.EqualValues(t, 100, confirmed)
	var previous int64
	for round := range 2 {
		for _, vc := range []string{"p_2v0", replicaVC, "p_2v0"} {
			req.Vchannel = vc
			check()
		}
		next := time.Now()
		request, err := reader.nextReplicaRequest(ctx, &next)
		require.NoError(t, err)
		for _, sample := range request.GetShardAccess().GetShardAccess() {
			writer.MergeShardAccess(qviews.ShardID{ReplicaID: sample.ReplicaId, VChannel: sample.Vchannel}, sample.RequestCount)
		}
		window := writer.readSide.readViews.TakeViewFeedback()
		require.Len(t, window.Shards, 2)
		for id, access := range window.Shards {
			require.EqualValues(t, 1, id.ReplicaID)
			require.Greater(t, access.LastAccessUnixNanos, previous)
		}
		require.EqualValues(t, 2, window.Shards[qviews.ShardID{VChannel: "p_2v0", ReplicaID: 1}].RequestCount)
		require.EqualValues(t, 2, window.Shards[qviews.ShardID{VChannel: replicaVC, ReplicaID: 1}].RequestCount)
		previous = window.EndUnixNanos
		if round == 0 {
			req.Vchannel = replicaVC
			check()
		}
	}
	require.Equal(t, 8, wait.Times())
	require.Empty(t, reader.readViews.TakeViewFeedback().Shards)
	require.EqualValues(t, 100, reader.replicaBuffer.Through())
}

func TestROQueryPlanBoundedReadiness(t *testing.T) {
	grace := &paramtable.Get().CommonCfg.GracefulTime
	defer grace.SwapTempValue(grace.SwapTempValue("1000"))
	synctest.Test(t, func(t *testing.T) {
		w := newQueryReader(t, 0)
		through := tsoutil.ComposeTSByTime(time.Now().Add(-time.Second))
		w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, through, "", message.MessageTypeRecoveryBarrier, true)}, through)
		req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}}
		check := func(serve bool) {
			t.Helper()
			pair, err := w.resolveQueryPlanMVCC(t.Context(), req, replicaVC, time.Now())
			if !serve {
				require.True(t, viewerror.AsViewError(err).IsNotPrimary())
				return
			}
			require.NoError(t, err)
			require.Equal(t, through, pair.GrowingTimetick)
		}
		check(true)
		time.Sleep(time.Millisecond)
		check(false)
		w.writerClock.Observe(1, through, tsoutil.ComposeTSByTime(time.Now()))
		check(true)
		grace.SwapTempValue("0")
		check(false)
		req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: through + 1}}
		check(true)
		w.writerClock.Reset(1)
		check(false)
		req.GetLegacySearchRequest().GuaranteeTimestamp = through
		check(true)
	})
}

func TestROQueryPlanAdmission(t *testing.T) {
	w := newQueryReader(t, 100)
	ctx := t.Context()
	_, err := w.GetMVCCTimestamp(ctx, nil)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}}
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	req.Mvcc = nil
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
	req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{}
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel(-1)}
	_, err = w.GetQueryPlan(ctx, req)
	require.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	_, err = newQueryReader(t, 0).resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 101, "", message.MessageTypeRecoveryBarrier, true)}, 101)
	req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: 1}}
	snap, err := w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.NoError(t, err)
	require.EqualValues(t, 101, snap.GrowingTimetick)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Customized}
	custom, err := w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.NoError(t, err)
	require.Equal(t, snap, custom)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}
	w.replicaBuffer.Close()
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	w.readQueries = nil
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound())
	w.lifetime.SetState(typeutil.LifetimeStateStopped)
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Strong}
	_, err = w.GetQueryPlan(ctx, req)
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
}

func TestROQueryPlanUncoveredTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  *viewpb.GetQueryPlanRequest
	}{
		{"SessionSearch", &viewpb.GetQueryPlanRequest{
			Mvcc:    &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session},
			Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: 101}},
		}},
		{"SessionRetrieve", &viewpb.GetQueryPlanRequest{
			Mvcc:    &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session},
			Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: 101}},
		}},
		{"Barrier", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 101}}},
		{"Explicit", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{
			QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 99, TransformingTimetick: 101},
		}}},
		{"BoundedRecovering", &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newQueryReader(t, 100)
				tc.req.Vchannel = replicaVC
				start := time.Now()
				_, err := w.resolveQueryPlanMVCC(t.Context(), tc.req, replicaVC, readWALWaitDeadline(t.Context()))
				require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
				require.Equal(t, 800*time.Millisecond, time.Since(start))
			})
		})
	}
}

func TestROQueryPlanWaitThrough(t *testing.T) {
	for _, mode := range []string{"Session", "Barrier", "Caller", "Shutdown"} {
		t.Run(mode, func(t *testing.T) {
			w := newQueryReader(t, 90)
			w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 98, "", message.MessageTypeRecoveryBarrier, true)}, 100)
			req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}, Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: 120}}}
			if mode == "Barrier" {
				req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 120}
			}
			entered := make(chan uint64, 1)
			var original func(*replica.WriterClock, context.Context, time.Time, *replica.Buffer, uint64) error
			defer mockey.Mock((*replica.WriterClock).WaitCovered).Origin(&original).To(func(r *replica.WriterClock, ctx context.Context, deadline time.Time, b *replica.Buffer, target uint64) error {
				entered <- target
				return original(r, ctx, deadline, b, target)
			}).Build().UnPatch()
			view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
			lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}}
			defer stubPins(t, lease).UnPatch()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			var pair *viewpb.QueryPlanMVCC
			go func() {
				var err error
				if mode == "Caller" || mode == "Shutdown" {
					_, err = w.GetQueryPlan(ctx, req)
				} else {
					pair, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, readWALWaitDeadline(ctx))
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
				w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 140, replicaVC, message.MessageTypeInsert, true)}, 140)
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
				cand := candidate.Candidate{Generation: &candidate.GenerationSnapshot{}, RecoveryVersion: &qviews.QueryViewVersion{}, ShardID: id, Recovering: true, Changed: make(chan struct{})}
				if stage != "recovery" {
					cand = candidate.Candidate{Generation: &candidate.GenerationSnapshot{}, ShardID: id, Target: &qviews.QueryViewVersion{QueryVersion: 1}}
					view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
					lease := &snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}}
					defer mockey.Mock((*snview.SNQueryViewHandler).PinView).Return(lease, nil).Build().UnPatch()
				}
				defer mockey.Mock((*snview.SNQueryViewHandler).ListCandidates).Return(candidate.Candidates{Shards: []qviews.ShardID{id}}, nil).Build().UnPatch()
				defer mockey.Mock((*snview.SNQueryViewHandler).InspectCandidate).Return(cand, nil).Build().UnPatch()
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
					defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisibleUntil).To(func(_ *queryresource.QueryRuntime, ctx context.Context, deadline time.Time, _, _ uint64) error {
						ctx, cancel := context.WithDeadline(ctx, deadline)
						defer cancel()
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
				require.Equal(t, 800*time.Millisecond, time.Since(start))

				shortStart := time.Now()
				short, stop := context.WithTimeout(ctx, time.Millisecond)
				defer stop()
				_, err = w.GetQueryPlan(short, req)
				require.True(t, viewerror.AsViewError(err).IsNotPrimary())
				require.NoError(t, short.Err())
				require.Equal(t, 500*time.Microsecond, time.Since(shortStart))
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
		pair, err := w.resolveQueryPlanMVCC(t.Context(), &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: zero}}, replicaVC, readWALWaitDeadline(t.Context()))
		require.NoError(t, err)
		require.Same(t, zero, pair)
		defer mockey.Mock((*snview.SNQueryViewHandler).ListCandidates).Return(candidate.Candidates{Shards: []qviews.ShardID{{VChannel: replicaVC, ReplicaID: 1}, {VChannel: replicaVC, ReplicaID: 2}}}, nil).Build().UnPatch()
		version := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
		var bypasses []bool
		defer mockey.Mock((*snview.SNQueryViewHandler).InspectCandidate).To(func(_ *snview.SNQueryViewHandler, _ context.Context, id qviews.ShardID, route candidate.RouteRequest) (candidate.Candidate, error) {
			require.True(t, route.TargetOnly)
			bypasses = append(bypasses, route.PrimaryOnly)
			return candidate.Candidate{Generation: &candidate.GenerationSnapshot{DataVersion: version.DataVersion}, ShardID: id, Target: &version}, nil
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
		w.observeWriterTimeTick(1, &streamingpb.WALReplicaTimeTick{PersistedTimeTick: 91, ConfirmedTimeTick: 91})
		w.clearWriterTimeTick(1)
		start := time.Now()
		advance := time.AfterFunc(time.Millisecond, func() { w.replicaBuffer.Observe(nil, 91) })
		defer advance.Stop()
		resp, err := w.GetQueryPlan(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, time.Millisecond, time.Since(start))
		require.Len(t, resp.Groups[0].Routes, 2)
		require.Equal(t, []bool{false, false}, bypasses)
		bypasses = nil
		req.PrimaryOnly = true
		req.RoutingConstraints = &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{1}}
		// The scanner already covers the floor even if the latest sample trails it.
		w.observeWriterTimeTick(2, &streamingpb.WALReplicaTimeTick{PersistedTimeTick: 90, ConfirmedTimeTick: 90})
		start = time.Now()
		resp, err = w.GetQueryPlan(t.Context(), req)
		require.NoError(t, err)
		require.Zero(t, time.Since(start))
		require.EqualValues(t, 2, resp.Groups[0].Routes[0].ReplicaId)
		require.Equal(t, []bool{true, true}, bypasses)
		require.Len(t, resp.Groups[0].Routes, 1)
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
	defer mockey.Mock((*snview.SNQueryViewHandler).OpenScopeWithWaitDeadline).To(func(h *snview.SNQueryViewHandler, _ context.Context, _ time.Time, _ viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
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
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
}

func TestROQueryPlanFollowWriterBaseline(t *testing.T) {
	resource.InitForTest(t)
	reader := newQueryReader(t, 100)
	reader.readQueries = vchannel.NewReplicaQueries(reader.availableCtx, "p", reader.replicaBuffer, 100)
	defer reader.readQueries.Close()
	reader.follower = newFollower("p", reader.readViews, nil)
	covered := func() bool {
		return reader.writerClock.WaitCovered(t.Context(), time.Now(), reader.replicaBuffer, 120) == nil
	}
	defer mockey.Mock((*clientmanager.WALReplicaClient).Follow).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _ types.PChannelInfo, handler clientmanager.ReplicaWatchHandler) {
		state := &streamingpb.WALReplicaState{Checkpoint: &streamingpb.WALCheckpoint{MessageId: walimplstest.NewTestMessageID(100).IntoProto(), TimeTick: 100}}
		// An idle reader sends its floor without waiting for a writer sample.
		if err := handler.Apply(ctx, 1, &streamingpb.WALReplicaState{}, true); err != nil {
			t.Error(err)
			return
		}
		if report, err := handler.NextReport(ctx); err != nil || report.GetBufferFloor().GetTimeTick() != 100 {
			t.Errorf("writer expected buffer floor, got %v, %v", report, err)
			return
		}
		for _, term := range []int64{1, 1, 2} {
			if err := handler.Apply(ctx, term, state, true); err != nil {
				t.Error(err)
				return
			}
			if covered() {
				t.Error("snapshot retained a stale sample")
			}
			handler.TimeTick(term, &streamingpb.WALReplicaTimeTick{PersistedTimeTick: 100, ConfirmedTimeTick: 120})
			if !covered() {
				t.Error("missing writer sample")
			}
		}
		handler.Disconnected(2)
		report, err := handler.NextReport(ctx)
		if err != nil || report.GetBufferFloor().GetTimeTick() != 100 {
			t.Errorf("invalid floor report %v, %v", report, err)
		}
	}).Build().UnPatch()
	reader.startFollowing()
	reader.startFollowing()
	<-reader.followDone
	reader.stopFollowing()
	require.False(t, covered())
	_, ok := reader.replicaBuffer.QuerySnapshot(replicaVC, 0)
	require.False(t, ok)
	require.EqualValues(t, 100, reader.replicaBuffer.Through())
	barrier := message.NewRecoveryBarrierMessageBuilderV2().
		WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
		WithAllVChannel().MustBuildMutable().WithTimeTick(250).IntoImmutableMessage(walimplstest.NewTestMessageID(250))
	reader.replicaBuffer.Observe([]message.ImmutableMessage{barrier}, 250)
	require.EqualValues(t, 250, reader.replicaBuffer.Through())
	pair, ok := reader.replicaBuffer.QuerySnapshot(replicaVC, 280)
	require.True(t, ok)
	require.EqualValues(t, 250, pair.GrowingTimetick)
	require.EqualValues(t, 250, pair.TransformingTimetick)
}

func TestReadWALWaitBudget(t *testing.T) {
	cfg := paramtable.Get()
	multiplier := &cfg.QueryViewCfg.ReadWaitTimeTickMultiplier
	tick := &cfg.ProxyCfg.TimeTickInterval
	require.Equal(t, 4.0, multiplier.GetAsFloat())
	require.Equal(t, 200*time.Millisecond, tick.GetAsDuration(time.Millisecond))
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		require.Equal(t, 800*time.Millisecond, readWALWaitBudget(ctx))
		for timeout, want := range map[time.Duration]time.Duration{
			10 * time.Second:       800 * time.Millisecond,
			400 * time.Millisecond: 200 * time.Millisecond,
			100 * time.Millisecond: 50 * time.Millisecond,
			time.Nanosecond:        0,
			-time.Millisecond:      0,
		} {
			caller, cancel := context.WithTimeout(ctx, timeout)
			require.Equal(t, want, readWALWaitBudget(caller))
			cancel()
		}
		defer multiplier.SwapTempValue(multiplier.SwapTempValue("2"))
		require.Equal(t, 400*time.Millisecond, readWALWaitBudget(ctx))
		multiplier.SwapTempValue("0")
		require.Zero(t, readWALWaitBudget(ctx))
		multiplier.SwapTempValue("-1")
		require.Zero(t, readWALWaitBudget(ctx))
		multiplier.SwapTempValue("0.5")
		require.Equal(t, 100*time.Millisecond, readWALWaitBudget(ctx))
		defer tick.SwapTempValue(tick.SwapTempValue("0"))
		require.Zero(t, readWALWaitBudget(ctx))
	})
}

func TestROQueryPlanSharesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _, ready := phase2Readers(t)(nil)
		runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
		defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
		var waited time.Duration
		defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisibleUntil).To(func(_ *queryresource.QueryRuntime, ctx context.Context, deadline time.Time, _, _ uint64) error {
			ctx, cancel := context.WithDeadline(ctx, deadline)
			defer cancel()
			start := time.Now()
			<-ctx.Done()
			waited = time.Since(start)
			return ctx.Err()
		}).Build().UnPatch()
		req := &viewpb.GetQueryPlanRequest{
			Vchannel: replicaVC,
			Mvcc:     &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: phase2Scope(20, 10).MVCC},
			Request:  &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}},
		}
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		start := time.Now()
		time.AfterFunc(50*time.Millisecond, ready)
		time.AfterFunc(120*time.Millisecond, func() { w.replicaBuffer.Observe(nil, 20) })
		_, err := w.GetQueryPlan(ctx, req)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
		require.Equal(t, 80*time.Millisecond, waited)
		require.Equal(t, 200*time.Millisecond, time.Since(start))
		require.NoError(t, ctx.Err())
	})
}

func TestROQueryPlanZeroBudget(t *testing.T) {
	multiplier := &paramtable.Get().QueryViewCfg.ReadWaitTimeTickMultiplier
	defer multiplier.SwapTempValue(multiplier.SwapTempValue("0"))
	synctest.Test(t, func(t *testing.T) {
		w, _, ready := phase2Readers(t)(nil)
		local, ok := w.readQueries.QueryRuntime(qviews.QueryViewKey{})
		require.True(t, ok)
		runtime := &queryresource.ReadRuntime{QueryRuntime: local.(*queryresource.QueryRuntime)}
		defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		req := &viewpb.GetQueryPlanRequest{
			Vchannel: replicaVC,
			Mvcc:     &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: phase2Scope(2, 1).MVCC},
			Request:  &viewpb.GetQueryPlanRequest_StatisticsRequest{StatisticsRequest: &viewpb.StatisticsRequest{}},
		}
		reject := func() {
			t.Helper()
			_, err := w.GetQueryPlan(ctx, req)
			require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
			require.Equal(t, start, time.Now())
		}
		reject() // View recovery
		ready()
		reject() // Physical coverage
		w.replicaBuffer.Observe(nil, 2)
		reject() // Runtime visibility
		req.Mvcc = &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: phase2Scope(1, 1).MVCC}
		resp, err := w.GetQueryPlan(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp.Groups[0])
		require.Equal(t, start, time.Now())
	})
}

func TestReplicaLogicalCoverage(t *testing.T) {
	for _, mode := range []string{"writer", "buffer", "disconnect", "close", "explicit"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newQueryReader(t, 90)
				w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 100, "", message.MessageTypeRecoveryBarrier, true)}, 100)
				req := &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 150}}
				if mode == "explicit" {
					req.Mvcc = &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 120, TransformingTimetick: 150}}
				}
				done := make(chan error, 1)
				var result *viewpb.QueryPlanMVCC
				go func() {
					var err error
					result, err = w.resolveQueryPlanMVCC(t.Context(), req, replicaVC, time.Now().Add(time.Second))
					done <- err
				}()
				synctest.Wait()
				require.Empty(t, done)
				push := func(term int64, p, c uint64) {
					w.writerClock.Observe(term, p, c)
				}
				push(2, 110, 160)
				push(2, 90, 140)
				push(1, 100, 180)
				w.writerClock.Reset(1)
				synctest.Wait()
				require.Empty(t, done)
				switch mode {
				case "writer":
					push(3, 100, 150)
				case "buffer":
					w.replicaBuffer.Observe(nil, 110)
				case "disconnect", "explicit":
					if mode == "disconnect" {
						w.writerClock.Reset(2)
					}
					w.replicaBuffer.Observe(nil, 110)
					synctest.Wait()
					require.Empty(t, done)
					w.replicaBuffer.Observe(nil, 150)
				case "close":
					w.replicaBuffer.Close()
					require.True(t, viewerror.AsViewError(<-done).IsOnShutdown())
					return
				}
				require.NoError(t, <-done)
				if mode == "explicit" {
					require.Same(t, req.GetQueryPlanMvcc(), result)
				} else {
					require.EqualValues(t, 100, result.GrowingTimetick)
				}
			})
		})
	}
}

func TestReplicaFeedbackIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newQueryReader(t, 100)
		w.follower = newFollower("p", w.readViews, nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var next time.Time
		floor, err := w.nextReplicaRequest(ctx, &next)
		require.NoError(t, err)
		require.EqualValues(t, 100, floor.GetBufferFloor().TimeTick)
		done := make(chan *streamingpb.WatchWALReplicaStateRequest, 1)
		go func() { req, _ := w.nextReplicaRequest(ctx, &next); done <- req }()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.Empty(t, done)
		w.readViews.RecordShardAccess(qviews.ShardID{ReplicaID: 1, VChannel: replicaVC})
		require.Len(t, (<-done).GetShardAccess().ShardAccess, 1)
		cancel()
		_, err = w.nextReplicaRequest(ctx, &next)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestQueryPlanReadyWait(t *testing.T) {
	for _, role := range []string{"RO", "RW"} {
		t.Run(role, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newQueryReader(t, 1)
				res := newQueryShutdownTestResMgr(nil)
				h := snview.RecoverPChannelSNQueryViewHandler(t.Context(), "p", nil, res, nil)
				defer h.CloseForHandoff()
				r.readViews = h
				rw := &walAdaptorImpl{roWALAdaptorImpl: r, readSide: r, queryViewHandler: h}
				plan := r.GetQueryPlan
				if role == "RW" {
					plan = rw.GetQueryPlan
				}
				apply := func(version int64, state viewpb.QueryViewState) {
					v := newQueryShutdownTestView(replicaVC, 1, state)
					v.Meta.Version.QueryVersion = version
					h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v)}})
					if state == viewpb.QueryViewState_QueryViewStatePreparing {
						acquired, ok := res.getAcquired(viewKey(v))
						require.True(t, ok)
						acquired.OnReady()
					}
				}
				runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
				defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
				defer mockey.Mock((*queryresource.ReadRuntime).GlobalOptimizer).Return(optimizer.NewNoopGlobalOptimizer()).Build().UnPatch()
				defer mockey.Mock((*queryresource.QueryRuntime).ResolvePartitions).Return([]int64{1}, nil).Build().UnPatch()
				defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisibleUntil).Return(nil).Build().UnPatch()
				req := &viewpb.GetQueryPlanRequest{
					ShardId: &viewpb.ShardID{Vchannel: replicaVC, ReplicaId: 1},
					Mvcc:    &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 1, TransformingTimetick: 1}},
					Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{}},
				}
				apply(1, viewpb.QueryViewState_QueryViewStatePreparing)
				start := time.Now()
				_, err := plan(t.Context(), req)
				if role == "RW" {
					require.True(t, viewerror.AsViewError(err).IsViewNotFound())
				} else {
					require.True(t, viewerror.AsViewError(err).IsNotPrimary())
				}
				require.Equal(t, 800*time.Millisecond, time.Since(start))
				start = time.Now()
				time.AfterFunc(time.Millisecond, func() { apply(1, viewpb.QueryViewState_QueryViewStateUp) })
				resp, err := plan(t.Context(), req)
				require.NoError(t, err)
				require.NotNil(t, resp.Primary)
				require.Equal(t, time.Millisecond, time.Since(start))
				apply(2, viewpb.QueryViewState_QueryViewStatePreparing)
				start = time.Now()
				_, err = plan(t.Context(), req)
				require.NoError(t, err)
				require.Zero(t, time.Since(start))
			})
		})
	}
}

func TestROScopeCancellationAfterAcquisition(t *testing.T) {
	reader := newQueryReader(t, 100)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var releases int
	defer mockey.Mock((*snview.SNQueryViewHandler).OpenScopeWithWaitDeadline).To(func(_ context.Context, _ time.Time, _ viewquery.ReadScope) (*viewquery.OpenedReadScope, error) {
		cancel()
		return &viewquery.OpenedReadScope{Release: func() { releases++ }}, nil
	}).Build().UnPatch()
	opened, err := reader.OpenScope(ctx, phase2Scope(1, 1))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, opened)
	require.Equal(t, 1, releases)
	reader.lifetime.Wait()
}

func TestROQueryErrorMapping(t *testing.T) {
	q := roQuery{newQueryReader(t, 100)}
	ctx := t.Context()
	for _, err := range []error{viewerror.NewViewNotFound("missing candidate"), viewerror.NewViewInvalidated("schema changed")} {
		require.Same(t, err, q.mapPlanError(ctx, err))
		require.True(t, viewerror.AsViewError(q.mapScopeError(ctx, err)).IsNotPrimary())
	}
	// EOF outside the replica buffer and writer clock belongs to its source.
	require.ErrorIs(t, q.mapPlanError(ctx, io.EOF), io.EOF)
	require.ErrorIs(t, q.mapScopeError(ctx, io.EOF), io.EOF)
	q.reader.replicaBuffer.Close()
	_, err := q.reader.OpenScope(ctx, phase2Scope(101, 101))
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
	q.reader.readViews = nil
	_, err = q.reader.OpenScope(ctx, phase2Scope(101, 101))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "validate the scope before waiting on the closed buffer")
	// An unrelated deadline from the optimizer must not be mistaken for a wait.
	require.ErrorIs(t, q.mapPlanError(ctx, context.DeadlineExceeded), context.DeadlineExceeded)
	require.ErrorIs(t, q.mapPlanError(ctx, readWaitError(ctx, time.Time{}, context.DeadlineExceeded)), context.DeadlineExceeded)
}
