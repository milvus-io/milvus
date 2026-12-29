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
	return &roWALAdaptorImpl{roWALImpls: impl, lifetime: typeutil.NewLifetime(), availableCtx: ctx, availableCancel: cancel, replicaBuffer: buf, queryMVCC: buf.QueryMVCC(), readViews: &snview.SNQueryViewHandler{}, readQueries: &vchannel.ReplicaQueries{}}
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
		pair, err := ro.resolveQueryPlanMVCC(ctx, &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: b}}, replicaVC, roWALWaitDeadline(ctx))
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
	pair, ok := ro.queryMVCC.ReplicaSnapshot(replicaVC, 0)
	require.True(t, ok)
	require.EqualValues(t, 150, pair.TransformingTimetick)
	require.NoError(t, guard.WaitTransformVisible(ctx, pair.TransformingTimetick))
}

func probeWriter(w *roWALAdaptorImpl, term int64, tick uint64) {
	if term > w.writerSyncTerm {
		w.clearWriterPersistedTimeTick(term)
	}
	w.observeWriterPersistedTimeTick(term, &streamingpb.WALReplicaPersistedTimeTick{TimeTick: tick, ProbeSeq: w.beginProbe()})
}

func TestROQueryPlanIdleBounded(t *testing.T) {
	ctx := t.Context()
	reader := newQueryReader(t, 90)
	reader.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 100, "", message.MessageTypeRecoveryBarrier, true)}, 100)
	probeWriter(reader, 1, 100)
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
		require.EqualValues(t, 100, resp.Mvcc.GrowingTimetick)
		require.EqualValues(t, 100, resp.Mvcc.TransformingTimetick)
	}
	check()
	reader.clearWriterPersistedTimeTick(1)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}
	writer := &snview.SNQueryViewHandler{}
	pub := replica.NewPublisher(nil)
	defer pub.Close()
	pub.SetMembers(&streamingpb.WALReplicaTopology{WriterReplicaId: 1, Members: []*streamingpb.WALReplicaPlacement{{WalReplicaId: 2}}}, true)
	pub.SetProbeHandler(func() (uint64, bool) { return 100, false }, writer.MergeShardAccess)
	sub, _, err := pub.Subscribe(2)
	require.NoError(t, err)
	defer sub.Close()
	var previous int64
	for round := range 2 {
		for _, vc := range []string{"p_2v0", replicaVC, "p_2v0"} {
			req.Vchannel = vc
			check()
		}
		next := time.Now()
		request, err := reader.nextReplicaRequest(ctx, &next)
		require.NoError(t, err)
		require.NotNil(t, sub.Probe(request.GetPersistedTimeTickProbe()))
		window := writer.TakeViewFeedback()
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
	require.EqualValues(t, 100, reader.Through())
}

func TestROQueryPlanBoundedReadiness(t *testing.T) {
	paramtable.Init()
	graceful := &paramtable.Get().CommonCfg.GracefulTime
	old := graceful.SwapTempValue("1000")
	t.Cleanup(func() { graceful.SwapTempValue(old) })
	synctest.Test(t, func(t *testing.T) {
		w := newQueryReader(t, 0)
		req := &viewpb.GetQueryPlanRequest{
			Mvcc:    &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded},
			Request: &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: tsoutil.ComposeTS(99999, 0)}},
		}
		through := tsoutil.ComposeTSByTime(time.Now())
		check := func(serve bool) {
			t.Helper()
			start := time.Now()
			pair, err := w.resolveQueryPlanMVCC(t.Context(), req, replicaVC, roWALWaitDeadline(t.Context()))
			require.Zero(t, time.Since(start))
			if serve {
				require.NoError(t, err)
				require.Equal(t, through, pair.GrowingTimetick)
				require.Equal(t, through, pair.TransformingTimetick)
			} else {
				require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
			}
		}
		check(false)
		probeWriter(w, 1, through)
		check(false)
		w.replicaBuffer.Observe(nil, through-1)
		check(false) // A heartbeat alone never establishes the execution baseline.
		w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, through, "", message.MessageTypeRecoveryBarrier, true)}, through)
		check(true)

		// Caught up (through >= persisted) stays serviceable on an idle channel across fresh heartbeats.
		time.Sleep(5 * time.Minute)
		probeWriter(w, 1, through)
		check(true)
		time.Sleep(time.Second + time.Nanosecond)
		check(false) // Stale heartbeat expires after gracefulTime.

		// Behind a committed write (through < persisted): bounded by time.Since(PhysicalTime(through)) <= gracefulTime,
		// so repeated idle heartbeats of the frozen persisted tick cannot mask a stalled RO scanner.
		through = tsoutil.ComposeTSByTime(time.Now())
		w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, through, "", message.MessageTypeRecoveryBarrier, true)}, through)
		persisted := tsoutil.ComposeTSByTime(time.Now().Add(100 * time.Millisecond))
		probeWriter(w, 2, persisted)
		time.Sleep(400 * time.Millisecond)
		check(true)
		time.Sleep(600*time.Millisecond + time.Nanosecond)
		probeWriter(w, 2, persisted) // Fresh heartbeat, but through is > gracefulTime old.
		check(false)

		probeWriter(w, 2, through)
		w.clearWriterPersistedTimeTick(1)
		check(true)
		w.clearWriterPersistedTimeTick(2)
		probeWriter(w, 1, through)
		probeWriter(w, 2, 0)
		check(false)
		probeWriter(w, 3, through)
		check(true)
		graceful.SwapTempValue("0")
		check(false)
		req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}
		req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: through + 1}}
		probeWriter(w, 3, through+1)
		start := time.Now()
		_, err := w.resolveQueryPlanMVCC(t.Context(), req, replicaVC, roWALWaitDeadline(t.Context()))
		require.True(t, viewerror.AsViewError(err).IsNotPrimary())
		require.Equal(t, 800*time.Millisecond, time.Since(start))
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
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	req.Mvcc = nil
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
	req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{}
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel(-1)}
	_, err = w.GetQueryPlan(ctx, req)
	require.Equal(t, viewpb.ViewCode_VIEW_CODE_UNKNOWN, viewerror.AsViewError(err).Code)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Eventually}
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	_, err = newQueryReader(t, 0).resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.True(t, viewerror.AsViewError(err).IsNotPrimary())
	w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 101, "", message.MessageTypeRecoveryBarrier, true)}, 101)
	req.Request = &viewpb.GetQueryPlanRequest_LegacySearchRequest{LegacySearchRequest: &internalpb.SearchRequest{GuaranteeTimestamp: 1}}
	snap, err := w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.NoError(t, err)
	require.EqualValues(t, 101, snap.GrowingTimetick)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Customized}
	custom, err := w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
	require.NoError(t, err)
	require.Equal(t, snap, custom)
	req.Mvcc = &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}
	w.replicaBuffer.Close()
	_, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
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

func TestROQueryPlanFastReject(t *testing.T) {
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
				id := qviews.ShardID{VChannel: replicaVC, ReplicaID: 1}
				cand := candidate.Candidate{Generation: &candidate.GenerationSnapshot{}, ShardID: id, Target: &qviews.QueryViewVersion{QueryVersion: 1}}
				if tc.req.GetConsistencyLevel() == commonpb.ConsistencyLevel_Bounded {
					cand = candidate.Candidate{Generation: &candidate.GenerationSnapshot{}, RecoveryVersion: &qviews.QueryViewVersion{}, ShardID: id, Recovering: true, Changed: make(chan struct{})}
				} else {
					probeWriter(w, 1, 100)
				}
				selection := mockey.Mock(candidate.Scan).Build()
				defer selection.UnPatch()
				defer mockey.Mock((*snview.SNQueryViewHandler).ListCandidates).Return(candidate.Candidates{Shards: []qviews.ShardID{id}}, nil).Build().UnPatch()
				defer mockey.Mock((*snview.SNQueryViewHandler).InspectCandidate).Return(cand, nil).Build().UnPatch()
				view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
				pin := mockey.Mock((*snview.SNQueryViewHandler).PinView).Return(&snview.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}}, nil).Build()
				defer pin.UnPatch()
				wait := mockey.Mock((*replica.Buffer).WaitThrough).Build()
				defer wait.UnPatch()

				start := time.Now()
				_, err := w.GetQueryPlan(t.Context(), tc.req)
				require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
				require.Zero(t, time.Since(start))
				_, err = w.resolveQueryPlanMVCC(t.Context(), tc.req, replicaVC, roWALWaitDeadline(t.Context()))
				require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
				require.Zero(t, time.Since(start))
				require.Zero(t, selection.Times())
				require.Zero(t, pin.Times())
				require.Zero(t, wait.Times())
			})
		})
	}
}

func TestROQueryPlanBoundedExpiresDuringSelection(t *testing.T) {
	graceful := &paramtable.Get().CommonCfg.GracefulTime
	old := graceful.SwapTempValue("100")
	t.Cleanup(func() { graceful.SwapTempValue(old) })
	synctest.Test(t, func(t *testing.T) {
		w := newQueryReader(t, 90)
		w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 100, "", message.MessageTypeRecoveryBarrier, true)}, 100)
		probeWriter(w, 1, 100)
		view := newQueryShutdownTestView(replicaVC, 1, viewpb.QueryViewState_QueryViewStateUp)
		defer mockey.Mock(candidate.Scan).Return(&candidate.Snapshot{Replicas: []candidate.Candidate{{ShardID: qviews.NewShardIDFromQVMeta(view.Meta), Target: &qviews.QueryViewVersion{}}}}, nil).Build().UnPatch()
		defer mockey.Mock((*snview.SNQueryViewHandler).PinView).To(func(*snview.SNQueryViewHandler, context.Context, qviews.ShardID, qviews.QueryViewVersion, bool) (*candidate.QueryViewLease, error) {
			time.Sleep(101 * time.Millisecond)
			return &candidate.QueryViewLease{Meta: view.Meta, View: view, Release: func() {}}, nil
		}).Build().UnPatch()
		req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Bounded}}
		start := time.Now()
		_, err := w.GetQueryPlan(t.Context(), req)
		require.True(t, viewerror.AsViewError(err).IsNotPrimary(), "%v", err)
		require.Equal(t, 101*time.Millisecond, time.Since(start))
	})
}

func TestROQueryPlanWaitThrough(t *testing.T) {
	for _, mode := range []string{"Session", "Barrier", "Caller", "Shutdown"} {
		t.Run(mode, func(t *testing.T) {
			w := newQueryReader(t, 90)
			probeWriter(w, 1, 120)
			w.replicaBuffer.Observe([]message.ImmutableMessage{newScannerTestMessage(t, 98, "", message.MessageTypeRecoveryBarrier, true)}, 100)
			req := &viewpb.GetQueryPlanRequest{Vchannel: replicaVC, Mvcc: &viewpb.GetQueryPlanRequest_ConsistencyLevel{ConsistencyLevel: commonpb.ConsistencyLevel_Session}, Request: &viewpb.GetQueryPlanRequest_LegacyRetrieveRequest{LegacyRetrieveRequest: &internalpb.RetrieveRequest{GuaranteeTimestamp: 120}}}
			if mode == "Barrier" {
				req.Mvcc = &viewpb.GetQueryPlanRequest_BarrierMvcc{BarrierMvcc: 120}
			}
			entered := make(chan uint64, 1)
			var original func(*replica.Buffer, context.Context, uint64) error
			defer mockey.Mock((*replica.Buffer).WaitThrough).Origin(&original).To(func(b *replica.Buffer, ctx context.Context, floor uint64) error {
				entered <- floor
				return original(b, ctx, floor)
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
					pair, err = w.resolveQueryPlanMVCC(ctx, req, replicaVC, roWALWaitDeadline(ctx))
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
				probeWriter(w, 1, 120)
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
		pair, err := w.resolveQueryPlanMVCC(t.Context(), &viewpb.GetQueryPlanRequest{Mvcc: &viewpb.GetQueryPlanRequest_QueryPlanMvcc{QueryPlanMvcc: zero}}, replicaVC, roWALWaitDeadline(t.Context()))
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
		probeWriter(w, 1, 91)
		w.clearWriterPersistedTimeTick(1) // A disconnect retains the last known persisted prefix.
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
		probeWriter(w, 2, 90)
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
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
}

func TestROQueryPlanFollowWriterBaseline(t *testing.T) {
	resource.InitForTest(t)
	reader := newQueryReader(t, 100)
	reader.readQueries = vchannel.NewReplicaQueries(reader.availableCtx, "p", reader.replicaBuffer, 100)
	defer reader.readQueries.Close()
	reader.follower = newFollower("p", reader.readViews, nil)
	defer mockey.Mock((*clientmanager.WALReplicaClient).Follow).To(func(_ *clientmanager.WALReplicaClient, ctx context.Context, _ types.PChannelInfo, handler clientmanager.ReplicaWatchHandler) {
		state := &streamingpb.WALReplicaState{SupportsPersistedTimeTickProbe: true, Checkpoint: &streamingpb.WALCheckpoint{MessageId: walimplstest.NewTestMessageID(100).IntoProto(), TimeTick: 100}}
		for _, term := range []int64{1, 1, 2} {
			if err := handler.Apply(ctx, term, state, true); err != nil {
				t.Error(err)
				return
			}
			if reader.canServeBounded() {
				t.Error("reconnected reader retained stale heartbeat")
			}
			req, err := handler.NextReport(ctx)
			if err != nil || req.GetPersistedTimeTickProbe() == nil {
				t.Errorf("expected immediate probe: %v, %v", req, err)
				return
			}
			handler.PersistedTimeTick(term, &streamingpb.WALReplicaPersistedTimeTick{TimeTick: 100, ProbeSeq: req.GetPersistedTimeTickProbe().Seq})
			if !reader.canServeBounded() {
				t.Error("missing heartbeat")
			}
		}
		handler.Disconnected(2)
		report, err := handler.NextReport(ctx)
		if err != nil || report.GetBufferFloor() != 100 {
			t.Errorf("invalid floor report %v, %v", report, err)
		}
	}).Build().UnPatch()
	reader.startFollowing()
	reader.startFollowing()
	<-reader.followDone
	reader.stopFollowing()
	require.False(t, reader.canServeBounded())
	_, ok := reader.queryMVCC.ReplicaSnapshot(replicaVC, 0)
	require.False(t, ok)
	require.EqualValues(t, 100, reader.Through())
	barrier := message.NewRecoveryBarrierMessageBuilderV2().
		WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
		WithAllVChannel().MustBuildMutable().WithTimeTick(250).IntoImmutableMessage(walimplstest.NewTestMessageID(250))
	reader.replicaBuffer.Observe([]message.ImmutableMessage{barrier}, 250)
	require.EqualValues(t, 250, reader.Through())
	pair, ok := reader.queryMVCC.ReplicaSnapshot(replicaVC, 280)
	require.True(t, ok)
	require.EqualValues(t, 250, pair.GrowingTimetick)
	require.EqualValues(t, 250, pair.TransformingTimetick)
}

func TestROWALWaitBudget(t *testing.T) {
	cfg := paramtable.Get()
	multiplier := &cfg.QueryViewCfg.ROWaitTimeTickMultiplier
	tick := &cfg.ProxyCfg.TimeTickInterval
	require.Equal(t, 4.0, multiplier.GetAsFloat())
	require.Equal(t, 200*time.Millisecond, tick.GetAsDuration(time.Millisecond))
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		require.Equal(t, 800*time.Millisecond, roWALWaitBudget(ctx))
		for timeout, want := range map[time.Duration]time.Duration{
			10 * time.Second:       800 * time.Millisecond,
			400 * time.Millisecond: 200 * time.Millisecond,
			100 * time.Millisecond: 50 * time.Millisecond,
			time.Nanosecond:        0,
			-time.Millisecond:      0,
		} {
			caller, cancel := context.WithTimeout(ctx, timeout)
			require.Equal(t, want, roWALWaitBudget(caller))
			cancel()
		}
		defer multiplier.SwapTempValue(multiplier.SwapTempValue("2"))
		require.Equal(t, 400*time.Millisecond, roWALWaitBudget(ctx))
		multiplier.SwapTempValue("0")
		require.Zero(t, roWALWaitBudget(ctx))
		multiplier.SwapTempValue("-1")
		require.Zero(t, roWALWaitBudget(ctx))
		multiplier.SwapTempValue("0.5")
		require.Equal(t, 100*time.Millisecond, roWALWaitBudget(ctx))
		defer tick.SwapTempValue(tick.SwapTempValue("0"))
		require.Zero(t, roWALWaitBudget(ctx))
	})
}

func TestROQueryPlanSharesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _, ready := phase2Readers(t)(nil)
		probeWriter(w, 1, 20)
		runtime := &queryresource.ReadRuntime{QueryRuntime: queryresource.NewQueryRuntime()}
		defer mockey.Mock((*vchannel.ReplicaQueries).GetQueryReadRuntime).Return(runtime, true).Build().UnPatch()
		var waited time.Duration
		defer mockey.Mock((*queryresource.QueryRuntime).WaitMVCCVisible).To(func(_ *queryresource.QueryRuntime, ctx context.Context, _, _ uint64) error {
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
	multiplier := &paramtable.Get().QueryViewCfg.ROWaitTimeTickMultiplier
	defer multiplier.SwapTempValue(multiplier.SwapTempValue("0"))
	synctest.Test(t, func(t *testing.T) {
		w, _, ready := phase2Readers(t)(nil)
		probeWriter(w, 1, 2)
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

func TestBoundedProbeFreshness(t *testing.T) {
	paramtable.Init()
	graceful := &paramtable.Get().CommonCfg.GracefulTime
	old := graceful.SwapTempValue("1000")
	defer graceful.SwapTempValue(old)
	synctest.Test(t, func(t *testing.T) {
		w := newQueryReader(t, 100)
		w.follower = newFollower("p", w.readViews, nil)
		w.clearWriterPersistedTimeTick(2)
		next := time.Now()
		request := func() *streamingpb.WatchWALReplicaStateRequest {
			req, err := w.nextReplicaRequest(t.Context(), &next)
			require.NoError(t, err)
			return req
		}
		first := request().GetPersistedTimeTickProbe()
		require.NotNil(t, first)
		require.EqualValues(t, 100, request().GetBufferFloor())
		reply := func(seq uint64, pending bool) {
			w.observeWriterPersistedTimeTick(2, &streamingpb.WALReplicaPersistedTimeTick{TimeTick: 100, ProbeSeq: seq, HasUnconfirmedWrites: pending})
		}
		time.Sleep(2 * time.Second)
		reply(first.Seq, false)
		require.False(t, w.canServeBounded(), "delayed reply must expire from send time")
		reply(request().GetPersistedTimeTickProbe().Seq, true)
		require.False(t, w.canServeBounded(), "completed write above confirmed prefix")
		start := time.Now()
		reply(request().GetPersistedTimeTickProbe().Seq, false)
		require.Equal(t, 500*time.Millisecond, time.Since(start))
		require.True(t, w.canServeBounded())
		for range maxPendingProbes + 1 {
			request()
		}
		require.Len(t, w.pendingProbes, maxPendingProbes)
		reply(w.probeSeq-1, true)
		require.Len(t, w.pendingProbes, 1)
		reply(w.probeSeq-2, false)
		require.False(t, w.canServeBounded())
		w.clearWriterPersistedTimeTick(2)
		reply(w.probeSeq, false)
		require.Empty(t, w.pendingProbes)
		require.False(t, w.canServeBounded())
		graceful.SwapTempValue("0")
		w.readViews.RecordShardAccess(qviews.ShardID{VChannel: replicaVC, ReplicaID: 1})
		require.Len(t, request().GetPersistedTimeTickProbe().ShardAccess, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, err := w.nextReplicaRequest(ctx, &next)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		_, err = w.nextReplicaRequest(ctx, &next)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		next = time.Time{}
		_, err = w.nextReplicaRequest(ctx, &next)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
