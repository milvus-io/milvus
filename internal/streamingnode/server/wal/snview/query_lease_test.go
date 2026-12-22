package snview

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func leasedUpView(t *testing.T, duration time.Duration) (*SNQueryViewHandler, *snShardView, *snViewEntry, *mockCatalog, *reportCollector) {
	t.Helper()
	cat, mgr, reports := newMockCatalog(), newMockResourceManager(), &reportCollector{}
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, nil)
	h.leaseDuration = duration
	view := newPreparingSNView(1)
	h.ApplyViews([]handler.ApplyView{{View: view, OnReport: reports.onReport}})
	resource, ok := mgr.getAcquired(view.QueryViewKey())
	require.True(t, ok)
	resource.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp), OnReport: reports.onReport}})
	shard := h.shards[view.ShardID()]
	entry := shard.views[view.QueryViewKey().QueryViewVersion]
	t.Cleanup(func() {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		for _, entry := range shard.views {
			entry.cancelPendingDown()
		}
	})
	return h, shard, entry, cat, reports
}

func pushLeaseDown(h *SNQueryViewHandler, reports *reportCollector) {
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown), OnReport: reports.onReport}})
}

func TestExecutionLeaseDoesNotSnapshotTopology(t *testing.T) {
	h, shard, entry, _, reports := leasedUpView(t, time.Minute)
	version := newPreparingSNView(1).QueryViewKey().QueryViewVersion
	lease, err := h.acquireUpView(context.Background(), shard.shardID, version, false)
	require.NoError(t, err)
	defer lease.Release()
	require.Nil(t, lease.View)
	require.Equal(t, shard.shardID.VChannel, lease.Meta.GetVchannel())
	lease.Meta.Vchannel = "caller-owned"
	require.Equal(t, shard.shardID.VChannel, entry.sm.meta.GetVchannel())
	pushLeaseDown(h, reports)
	full, err := h.AcquireUpView(context.Background(), shard.shardID, version)
	require.NoError(t, err)
	defer full.Release()
	require.NotNil(t, full.View, "public snapshot API is preserved")
	require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, full.Meta.GetState())
	require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, full.View.GetMeta().GetState())
	full.Meta.Vchannel = "separate-meta"
	require.Equal(t, shard.shardID.VChannel, full.View.GetMeta().GetVchannel())
}

func TestServingLeaseRenewalAndDownCallbackReplacement(t *testing.T) {
	h, shard, entry, cat, reports := leasedUpView(t, time.Minute)
	// Deliver timer callbacks deterministically, including an early callback
	// left over from the deadline preceding renewal.
	var callbacks []func()
	patch := mockey.Mock(time.AfterFunc).IncludeCurrentGoRoutine().To(func(_ time.Duration, fn func()) *time.Timer {
		callbacks = append(callbacks, fn)
		timer := time.NewTimer(time.Hour)
		t.Cleanup(func() { timer.Stop() })
		return timer
	}).Build()
	defer patch.UnPatch()
	lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	lease.Release()
	deadline := entry.leaseExpireAt
	pushLeaseDown(h, reports)
	require.Equal(t, qviews.QueryViewStateUp, entry.sm.State())
	require.Equal(t, 1, cat.savedCount())
	require.Len(t, callbacks, 1)
	newReports := &reportCollector{}
	pushLeaseDown(h, newReports)
	require.Equal(t, deadline, entry.leaseExpireAt)
	require.Zero(t, newReports.count(), "duplicate Down must not cause an Up/Down sync loop")
	require.Len(t, callbacks, 1)
	phase2, err := h.AcquireUpView(context.Background(), shard.shardID, lease.Version)
	require.NoError(t, err)
	require.True(t, entry.leaseExpireAt.After(deadline))
	require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, phase2.Meta.State)
	require.Equal(t, viewpb.QueryViewState_QueryViewStateUp, phase2.View.Meta.State)
	phase2.Release()
	callbacks[0]() // Original deadline: renewal must keep the view Up.
	require.Equal(t, qviews.QueryViewStateUp, entry.sm.State())
	require.Len(t, callbacks, 2)
	entry.leaseExpireAt = time.Now().Add(-time.Second)
	callbacks[1]()
	require.Equal(t, qviews.QueryViewStateDown, entry.sm.State())
	require.Zero(t, cat.savedCount())
	require.Equal(t, qviews.QueryViewStateDown, newReports.last().State())
	require.Equal(t, qviews.QueryViewStateUp, reports.last().State())
	_, err = h.AcquireUpView(context.Background(), shard.shardID, lease.Version)
	require.Error(t, err)
}

func TestServingLeaseExpiryWithoutAnotherRequest(t *testing.T) {
	h, shard, _, cat, reports := leasedUpView(t, 40*time.Millisecond)
	lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	lease.Release()
	pushLeaseDown(h, reports)
	require.Eventually(t, func() bool { return reports.last().State() == qviews.QueryViewStateDown }, 3*time.Second, time.Millisecond)
	require.Zero(t, cat.savedCount())
}

func TestServingLeaseActivePlanningRenewsBeforeReturn(t *testing.T) {
	h, shard, entry, _, reports := leasedUpView(t, time.Minute)
	lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	entry.leaseExpireAt = time.Now().Add(-time.Second) // Simulate a slow Phase 1.
	pushLeaseDown(h, reports)
	require.Equal(t, qviews.QueryViewStateUp, entry.sm.State())
	require.Nil(t, entry.downTimer, "active call release will recheck the deadline")
	lease.Renew()
	require.Greater(t, time.Until(entry.leaseExpireAt), 59*time.Second)
	lease.Release()
	require.NotNil(t, entry.downTimer)
	deadline := entry.leaseExpireAt
	lease.Release()
	lease.Renew() // Released references cannot keep renewing the view.
	require.Equal(t, deadline, entry.leaseExpireAt)
	require.Zero(t, entry.queryRefs)
}

func TestServingLeaseExpiredPendingDownCannotBeRevived(t *testing.T) {
	for _, latest := range []bool{false, true} {
		t.Run(map[bool]string{false: "explicit version", true: "latest version"}[latest], func(t *testing.T) {
			h, shard, entry, _, reports := leasedUpView(t, time.Minute)
			lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
			require.NoError(t, err)
			lease.Release()
			pushLeaseDown(h, reports)
			shard.mu.Lock()
			entry.downTimer.Stop() // Simulate a delayed callback.
			entry.leaseExpireAt = time.Now().Add(-time.Second)
			shard.mu.Unlock()
			if latest {
				_, err = h.AcquireLatestUpView(context.Background(), shard.shardID)
			} else {
				_, err = h.AcquireUpView(context.Background(), shard.shardID, lease.Version)
			}
			require.Error(t, err)
			require.Equal(t, qviews.QueryViewStateDown, reports.last().State())
		})
	}
}

func TestServingLeaseNoAccessAndDisabledDuration(t *testing.T) {
	h, _, entry, _, reports := leasedUpView(t, time.Minute)
	pushLeaseDown(h, reports)
	require.Equal(t, qviews.QueryViewStateDown, entry.sm.State(), "unused Up views have no lease")
	h, shard, entry, _, reports := leasedUpView(t, 0)
	lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	pushLeaseDown(h, reports)
	require.Equal(t, qviews.QueryViewStateUp, entry.sm.State(), "an active call still protects the view")
	lease.Release()
	require.Equal(t, qviews.QueryViewStateDown, entry.sm.State())
}

func TestServingLeaseForcedDropCancelsTimer(t *testing.T) {
	h, shard, entry, _, reports := leasedUpView(t, time.Minute)
	lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	lease.Release()
	pushLeaseDown(h, reports)
	require.NotNil(t, entry.downTimer)
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDropped), OnReport: reports.onReport}})
	require.Nil(t, entry.downTimer)
	require.False(t, entry.pendingDown)
	require.Equal(t, qviews.QueryViewStateDropping, entry.sm.State())
}

func TestServingLeaseConfigurationIsCaptured(t *testing.T) {
	params := paramtable.Get()
	key := params.QueryViewCfg.LeaseDuration.Key
	require.Equal(t, "5s", params.QueryViewCfg.LeaseDuration.DefaultValue)
	original := params.QueryViewCfg.LeaseDuration.GetValue()
	t.Cleanup(func() { require.NoError(t, params.Save(key, original)) })
	require.NoError(t, params.Save(key, "3s"))
	h := recoverSNQueryViewHandler(context.Background(), testPChannel, newMockCatalog(), newMockResourceManager(), nil)
	require.Equal(t, 3*time.Second, h.leaseDuration)
	require.NoError(t, params.Save(key, "4s"))
	shard := h.getOrCreateShard(newPreparingSNView(1).ShardID())
	require.Equal(t, 3*time.Second, shard.leaseDuration)
}

func TestServingLeaseCancellationReleasesMVCCWait(t *testing.T) {
	h, shard, entry, _, reports := leasedUpView(t, time.Minute)
	h.resMgr.(*mockResourceManager).runtime = &mockQueryRuntime{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	patch := mockey.Mock((*mockQueryRuntime).WaitMVCCVisible).To(func(_ *mockQueryRuntime, ctx context.Context, _, _ uint64) error {
		shard.mu.Lock()
		entry.leaseExpireAt = time.Now().Add(-time.Second)
		shard.mu.Unlock()
		pushLeaseDown(h, reports)
		require.Equal(t, qviews.QueryViewStateUp, entry.sm.State())
		cancel()
		return ctx.Err()
	}).Build()
	defer patch.UnPatch()
	version := newPreparingSNView(1).QueryViewKey().QueryViewVersion
	_, err := h.OpenScope(ctx, viewquery.ReadScope{ShardID: shard.shardID, Version: version, MVCC: &viewpb.QueryPlanMVCC{}})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, entry.queryRefs)
	require.Equal(t, qviews.QueryViewStateDown, reports.last().State())
}

func TestServingLeaseLatestViewAndOldVersionAccess(t *testing.T) {
	useImmediateHandoff(t)
	h, shard, entry, _, reports := leasedUpView(t, time.Minute)
	old, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	old.Release()
	pushLeaseDown(h, reports)
	view := newPreparingSNView(2)
	h.ApplyViews([]handler.ApplyView{{View: view}})
	resource, _ := h.resMgr.(*mockResourceManager).getAcquired(view.QueryViewKey())
	resource.OnReady()
	h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateUp)}})
	latest, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	require.Equal(t, view.QueryViewKey().QueryViewVersion, latest.Version)
	latest.Release()
	oldAgain, err := h.AcquireUpView(context.Background(), shard.shardID, old.Version)
	require.NoError(t, err)
	oldAgain.Release()
	require.Equal(t, qviews.QueryViewStateUp, entry.sm.State())
}

func TestServingLeaseHandoffCancelsTimerAndRecoveryDoesNotInheritLease(t *testing.T) {
	h, shard, entry, cat, reports := leasedUpView(t, time.Minute)
	var expire func()
	timerPatch := mockey.Mock(time.AfterFunc).IncludeCurrentGoRoutine().To(func(_ time.Duration, fn func()) *time.Timer {
		expire = fn
		return time.NewTimer(time.Hour)
	}).Build()
	defer timerPatch.UnPatch()
	lease, err := h.AcquireLatestUpView(context.Background(), shard.shardID)
	require.NoError(t, err)
	lease.Release()
	pushLeaseDown(h, reports)
	saved, err := cat.ListQueryViews(context.Background(), testPChannel)
	require.NoError(t, err)
	require.Len(t, saved, 1)
	mgr := h.resMgr.(*mockResourceManager)
	patch := mockey.Mock((*mockResourceManager).Release).To(func(_ *mockResourceManager, req ReleaseResource) {
		go req.OnDropped()
	}).Build()
	h.CloseForHandoff()
	patch.UnPatch()
	expire() // A callback already queued before cancellation must be harmless.
	require.Nil(t, entry.downTimer)
	require.False(t, entry.pendingDown)
	lease.Renew()
	h = recoverSNQueryViewHandler(context.Background(), testPChannel, cat, mgr, saved)
	resource, _ := mgr.getAcquired(newPreparingSNView(1).QueryViewKey())
	resource.OnReady()
	pushLeaseDown(h, reports)
	require.Equal(t, qviews.QueryViewStateDown, reports.last().State())
}

func TestServingLeaseCancelledAndMissingAcquisitionDoesNotRenew(t *testing.T) {
	h, shard, entry, _, _ := leasedUpView(t, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	version := newPreparingSNView(1).QueryViewKey().QueryViewVersion
	_, err := h.AcquireUpView(ctx, shard.shardID, version)
	require.ErrorIs(t, err, context.Canceled)
	_, err = shard.acquireUpView(ctx, version, false)
	require.ErrorIs(t, err, context.Canceled)
	_, err = shard.acquireLatestUpView(ctx)
	require.ErrorIs(t, err, context.Canceled)
	_, err = h.AcquireUpView(context.Background(), qviews.ShardID{}, version)
	require.Error(t, err)
	_, err = h.AcquireUpView(context.Background(), shard.shardID, qviews.QueryViewVersion{})
	require.Error(t, err)
	require.True(t, entry.leaseExpireAt.IsZero())
	require.Zero(t, entry.queryRefs)
}

func TestPreemptServingLeaseWithdrawsAdmissionAndDrainsCalls(t *testing.T) {
	h, shard, entry, _, reports := leasedUpView(t, time.Hour)
	lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err)
	lease.Release()
	pushLeaseDown(h, reports)
	require.NotNil(t, entry.downTimer)
	lease, err = h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err, "ordinary pending Down protects inter-phase access")
	view := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	view.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view), OnReport: reports.onReport}})
	require.True(t, entry.leaseDisabled)
	require.True(t, entry.leaseExpireAt.IsZero())
	require.Nil(t, entry.downTimer)
	require.Equal(t, qviews.QueryViewStateUp, entry.sm.State(), "active reference still protects Down completion")
	_, err = h.AcquireUpView(t.Context(), shard.shardID, lease.Version)
	require.Error(t, err)
	_, err = h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.Error(t, err)
	deadline := entry.leaseExpireAt
	lease.Renew()
	require.Equal(t, deadline, entry.leaseExpireAt)
	pushLeaseDown(h, reports) // An older control-free push cannot undo preemption.
	require.True(t, entry.leaseDisabled)
	lease.Release()
	require.Equal(t, qviews.QueryViewStateDown, entry.sm.State(), "an hour-long lease is bypassed")
	require.Nil(t, entry.downTimer)
}

func TestControlledDownClearsFreshLeaseWithoutActiveCalls(t *testing.T) {
	h, shard, entry, _, reports := leasedUpView(t, time.Hour)
	lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err)
	lease.Release()
	require.True(t, entry.leaseExpireAt.After(time.Now()))
	view := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	view.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view), OnReport: reports.onReport}})
	require.True(t, entry.leaseExpireAt.IsZero())
	require.True(t, entry.leaseDisabled)
	require.Equal(t, qviews.QueryViewStateDown, entry.sm.State())
	require.Nil(t, entry.downTimer)
}

func TestSNStillLeasesV1UntilDroppedOrSameSchemaV2Up(t *testing.T) {
	cat, mgr, reports := newMockCatalog(), newMockResourceManager(), &reportCollector{}
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, mgr, nil)

	// V1 (schema 0, LoadInfoVersion=1) becomes persisted Up on SN (even if its Up
	// report to Coord is delayed so Coord still treats V1 as Ready and preempts it).
	v1Prep := newPreparingSNView(1).IntoProto()
	v1Prep.Meta.LoadInfoVersion = 1
	v1PrepView := qviews.NewQueryViewAtWorkNodeFromProto(v1Prep)
	h.ApplyViews([]handler.ApplyView{{View: v1PrepView, OnReport: reports.onReport}})
	res1, ok := mgr.getAcquired(v1PrepView.QueryViewKey())
	require.True(t, ok)
	res1.OnReady()

	v1Up := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp).IntoProto()
	v1Up.Meta.LoadInfoVersion = 1
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v1Up), OnReport: reports.onReport}})
	shardID := v1PrepView.ShardID()

	// V2 (schema 0, LoadInfoVersion=2) starts Preparing while V1's Dropped sync is
	// still undelivered -> SN STILL grants new leases to V1!
	v2Prep := newPreparingSNView(2).IntoProto()
	v2Prep.Meta.LoadInfoVersion = 2
	v2PrepView := qviews.NewQueryViewAtWorkNodeFromProto(v2Prep)
	h.ApplyViews([]handler.ApplyView{{View: v2PrepView, OnReport: reports.onReport}})

	lease, err := h.AcquireLatestUpView(t.Context(), shardID)
	require.NoError(t, err)
	require.EqualValues(t, 1, lease.Meta.GetLoadInfoVersion(), "SN still leases V1 while V2 is Preparing and Dropped is undelivered")
	lease.Release()

	// Once same-schema V2 reaches Up, SN fences V1 immediately (even without V1 Dropped).
	res2, ok := mgr.getAcquired(v2PrepView.QueryViewKey())
	require.True(t, ok)
	res2.OnReady()
	v2Up := newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateUp).IntoProto()
	v2Up.Meta.LoadInfoVersion = 2
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v2Up), OnReport: reports.onReport}})

	lease, err = h.AcquireLatestUpView(t.Context(), shardID)
	require.NoError(t, err)
	require.EqualValues(t, 2, lease.Meta.GetLoadInfoVersion(), "same-schema V2 Up fences V1")
	lease.Release()
}

func TestReplicaRetirementNeverReselectsOrResurrectsSupersededLoadInfo(t *testing.T) {
	cat, mgr, reports := newMockCatalog(), newMockResourceManager(), &reportCollector{}
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, mgr, nil)
	h.leaseDuration = time.Hour

	applyAndDriveUp := func(dv int64, schema int32, loadInfo uint64) qviews.QueryViewKey {
		t.Helper()
		prep := newPreparingSNView(dv).IntoProto()
		prep.Meta.SchemaVersion = schema
		prep.Meta.LoadInfoVersion = loadInfo
		prepView := qviews.NewQueryViewAtWorkNodeFromProto(prep)
		h.ApplyViews([]handler.ApplyView{{View: prepView, OnReport: reports.onReport}})
		res, ok := mgr.getAcquired(prepView.QueryViewKey())
		require.True(t, ok)
		res.OnReady()
		up := newSNViewWithState(dv, viewpb.QueryViewState_QueryViewStateUp).IntoProto()
		up.Meta.SchemaVersion = schema
		up.Meta.LoadInfoVersion = loadInfo
		h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(up), OnReport: reports.onReport}})
		return prepView.QueryViewKey()
	}

	// Step 1: V1 (schema=0, LoadInfoVersion=1) becomes Up and an active query pins it.
	v1Key := applyAndDriveUp(1, 0, 1)
	shardID := v1Key.ShardID
	v1Lease, err := h.AcquireLatestUpView(t.Context(), shardID)
	require.NoError(t, err)
	require.EqualValues(t, 1, v1Lease.Meta.GetLoadInfoVersion())

	// Step 2: Partial ReleasePartitions brings same-schema V2 (LoadInfoVersion=2) Up
	// (no active queries on V2). V1's KV record is atomically removed when V2 persists Up.
	v2Key := applyAndDriveUp(2, 0, 2)
	persisted, err := cat.ListQueryViews(t.Context(), testPChannel)
	require.NoError(t, err)
	require.Len(t, persisted, 1, "superseded V1 must be removed from KV when V2 persists Up")
	require.EqualValues(t, 2, persisted[0].GetMeta().GetLoadInfoVersion())

	// Step 3: Replica retirement pushes ordinary Down (nil control) to both V1 and V2.
	// V2 (queryRefs==0) completes Down immediately while V1 (queryRefs==1) is still draining.
	v1Down := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	v1Down.Meta.LoadInfoVersion = 1
	v2Down := newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	v2Down.Meta.LoadInfoVersion = 2
	h.ApplyViews([]handler.ApplyView{
		{View: qviews.NewQueryViewAtWorkNodeFromProto(v1Down), OnReport: reports.onReport},
		{View: qviews.NewQueryViewAtWorkNodeFromProto(v2Down), OnReport: reports.onReport},
	})

	shard := h.shards[shardID]
	shard.mu.Lock()
	require.Equal(t, qviews.QueryViewStateDown, shard.views[v2Key.QueryViewVersion].sm.State())
	require.Equal(t, qviews.QueryViewStateUp, shard.views[v1Key.QueryViewVersion].sm.State(), "V1 still drains active query")
	require.Nil(t, shard.maxUpVersion, "retiring V2 must not re-advertise superseded V1 in replica directory")
	shard.mu.Unlock()
	h.replicas.mu.Lock()
	require.Empty(t, h.replicas.replicas[shardID.VChannel], "replicaDirectory must withdraw retiring replica B")
	h.replicas.mu.Unlock()

	// Step 4: New query planning (Latest, AtSchema(0), unfiltered Planning) MUST NOT select V1.
	_, err = h.AcquireLatestUpView(t.Context(), shardID)
	require.Error(t, err)
	_, err = h.AcquireUpViewAtSchema(t.Context(), shardID, 0)
	require.Error(t, err)
	_, err = h.AcquireUpViewForPlanning(t.Context(), shardID, nil, PlanningOptions{BypassHandoff: true})
	require.Error(t, err)

	// Step 5: SN restart right in this window (V2 Down completed, V1 still draining)
	// MUST NOT resurrect V1 from KV catalog.
	persistedAfterV2Down, err := cat.ListQueryViews(t.Context(), testPChannel)
	require.NoError(t, err)
	require.Empty(t, persistedAfterV2Down, "KV catalog must not retain superseded V1 after V2 completes Down")
	restarted := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, newMockResourceManager(), persistedAfterV2Down)
	_, err = restarted.AcquireLatestUpView(t.Context(), shardID)
	require.Error(t, err)
	_, err = restarted.AcquireUpViewAtSchema(t.Context(), shardID, 0)
	require.Error(t, err)

	// Step 6: Delayed stale Up push (schema=0, LoadInfoVersion=1) after floor=2 must not
	// persist to KV, advertise in replicaDirectory, or become selectable for new planning.
	applyAndDriveUp(3, 0, 1)
	persistedAfterStaleUp, err := cat.ListQueryViews(t.Context(), testPChannel)
	require.NoError(t, err)
	require.Empty(t, persistedAfterStaleUp, "stale LoadInfoVersion must not write back to KV")
	h.replicas.mu.Lock()
	require.Empty(t, h.replicas.replicas[shardID.VChannel], "stale Up must not re-advertise in replicaDirectory")
	h.replicas.mu.Unlock()
	_, err = h.AcquireLatestUpView(t.Context(), shardID)
	require.Error(t, err)

	// Step 7: Existing in-flight query on V1 can renew/drain cleanly and V1 finishes Down.
	v1Lease.Renew()
	v1Lease.Release()
	// Bypass remaining timed lease via PreemptServingLease Down to verify V1 completes Down cleanly.
	v1FinalDown := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	v1FinalDown.Meta.LoadInfoVersion = 1
	v1FinalDown.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v1FinalDown), OnReport: reports.onReport}})
	shard.mu.Lock()
	require.Equal(t, qviews.QueryViewStateDown, shard.views[v1Key.QueryViewVersion].sm.State())
	shard.mu.Unlock()
	// Also test multi-schema isolation: schema=1 LoadInfoVersion=2 does NOT supersede schema=0 LoadInfoVersion=1.
	cat2, mgr2, rep2 := newMockCatalog(), newMockResourceManager(), &reportCollector{}
	h2 := recoverSNQueryViewHandler(t.Context(), testPChannel, cat2, mgr2, nil)
	drive := func(dv int64, schema int32, loadInfo uint64) qviews.ShardID {
		prep := newPreparingSNView(dv).IntoProto()
		prep.Meta.SchemaVersion = schema
		prep.Meta.LoadInfoVersion = loadInfo
		pv := qviews.NewQueryViewAtWorkNodeFromProto(prep)
		h2.ApplyViews([]handler.ApplyView{{View: pv, OnReport: rep2.onReport}})
		r, ok := mgr2.getAcquired(pv.QueryViewKey())
		require.True(t, ok)
		r.OnReady()
		up := newSNViewWithState(dv, viewpb.QueryViewState_QueryViewStateUp).IntoProto()
		up.Meta.SchemaVersion = schema
		up.Meta.LoadInfoVersion = loadInfo
		h2.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(up), OnReport: rep2.onReport}})
		return pv.ShardID()
	}
	sid2 := drive(1, 0, 1)
	drive(2, 1, 2)
	views2, err := cat2.ListQueryViews(t.Context(), testPChannel)
	require.NoError(t, err)
	require.Len(t, views2, 2, "different SchemaVersion must not evict older schema's KV record")
	l0, err := h2.AcquireUpViewAtSchema(t.Context(), sid2, 0)
	require.NoError(t, err)
	require.EqualValues(t, 1, l0.Meta.GetLoadInfoVersion())
	l0.Release()
}

func TestLegacyDualUpRecoveryV2DownRemovesV1FromKV(t *testing.T) {
	cat, mgr, reports := newMockCatalog(), newMockResourceManager(), &reportCollector{}
	// Seed KV directly as an older Milvus version would: both V1 (LoadInfoVersion=1)
	// and V2 (LoadInfoVersion=2) coexist as persisted Up in KV.
	v1 := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateUp).IntoProto()
	v1.Meta.LoadInfoVersion = 1
	v2 := newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateUp).IntoProto()
	v2.Meta.LoadInfoVersion = 2
	require.NoError(t, cat.SaveQueryViews(t.Context(), testPChannel, []*viewpb.QueryViewOfShard{v1, v2}))
	initial, err := cat.ListQueryViews(t.Context(), testPChannel)
	require.NoError(t, err)
	require.Len(t, initial, 2)

	h := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, mgr, initial)
	h.leaseDuration = time.Hour
	v1Key := qviews.NewQueryViewAtWorkNodeFromProto(v1).QueryViewKey()
	v2Key := qviews.NewQueryViewAtWorkNodeFromProto(v2).QueryViewKey()
	shardID := v1Key.ShardID

	// Finish recovery for both V1 and V2.
	r1, ok := mgr.getAcquired(v1Key)
	require.True(t, ok)
	r1.OnReady()
	r2, ok := mgr.getAcquired(v2Key)
	require.True(t, ok)
	r2.OnReady()

	// Pin V1 with an active in-flight query (explicit version) while V2 has zero queries.
	v1Lease, err := h.AcquireUpView(t.Context(), shardID, v1Key.QueryViewVersion)
	require.NoError(t, err)

	// Replica retirement sends Down to both V1 and V2; V2 finishes Down first!
	v1Down := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	v1Down.Meta.LoadInfoVersion = 1
	v2Down := newSNViewWithState(2, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	v2Down.Meta.LoadInfoVersion = 2
	h.ApplyViews([]handler.ApplyView{
		{View: qviews.NewQueryViewAtWorkNodeFromProto(v1Down), OnReport: reports.onReport},
		{View: qviews.NewQueryViewAtWorkNodeFromProto(v2Down), OnReport: reports.onReport},
	})

	// V2's Down commit must have atomically deleted BOTH V2 and legacy V1 from KV.
	persisted, err := cat.ListQueryViews(t.Context(), testPChannel)
	require.NoError(t, err)
	require.Empty(t, persisted, "V2 Down must atomically delete legacy V1 from KV too")

	h.replicas.mu.Lock()
	require.Empty(t, h.replicas.replicas[shardID.VChannel], "replicaDirectory must not advertise V1")
	h.replicas.mu.Unlock()
	_, err = h.AcquireLatestUpView(t.Context(), shardID)
	require.Error(t, err)
	_, err = h.AcquireUpViewAtSchema(t.Context(), shardID, 0)
	require.Error(t, err)

	// A second SN restart right now recovers 0 views — V1 never resurrects!
	restarted := recoverSNQueryViewHandler(t.Context(), testPChannel, cat, newMockResourceManager(), persisted)
	_, err = restarted.AcquireLatestUpView(t.Context(), shardID)
	require.Error(t, err)

	// In-flight V1 query can renew and finish draining, then V1 completes Down cleanly.
	v1Lease.Renew()
	v1Lease.Release()
	v1FinalDown := newSNViewWithState(1, viewpb.QueryViewState_QueryViewStateDown).IntoProto()
	v1FinalDown.Meta.LoadInfoVersion = 1
	v1FinalDown.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: true}
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v1FinalDown), OnReport: reports.onReport}})
	shard := h.shards[shardID]
	shard.mu.Lock()
	require.Equal(t, qviews.QueryViewStateDown, shard.views[v1Key.QueryViewVersion].sm.State())
	shard.mu.Unlock()
}
