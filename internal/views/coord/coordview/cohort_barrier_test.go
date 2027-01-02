package coordview

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type cohortFixture struct {
	t       *testing.T
	reg     *ShardViewRegistry
	b       *CohortPromotionBarrier
	catalog *mockCatalog
	s       *mockSyncer
	ms      []*ShardViewManager
}

func cohortBuilder(id int64, change string) *qviews.QueryViewAtCoordBuilder {
	dv := qviews.DataVersion{StreamingVersion: 2}
	minimum := qviews.DataVersion{StreamingVersion: 1}
	if change == "minimum" {
		minimum = dv
	}
	if change == "different" {
		dv.StreamingVersion++
	}
	meta := qviews.QueryViewBuilderMetadata{CollectionID: testCollectionID, DataVersion: dv, MinimumHandoffDataVersion: minimum, SchemaVersion: 1}
	if change == "schema" {
		meta.SchemaVersion++
	}
	return qviews.NewQueryViewAtCoordBuilderFromMetadata(qviews.ShardID{ReplicaID: id, VChannel: testVChannel}, meta).
		SetLoadInfoVersion(2).SetAssignments(map[int64]map[int64][]int64{id + 10: {10: {1000}}})
}

func cohortSetup(t *testing.T, n int64, change string) *cohortFixture {
	t.Helper()
	s, c := newMockSyncer(), newMockCatalog()
	active := make(map[int64]bool)
	for id := int64(1); id <= n; id++ {
		active[id] = true
		if change == "cold" {
			continue
		}
		v := buildTestView(1)
		v.Meta.ReplicaId = id
		v.Meta.State = viewpb.QueryViewState_QueryViewStateUp
		v.Meta.SchemaVersion = 1
		v.Meta.LoadInfoVersion = 2
		if change == "load" {
			v.Meta.LoadInfoVersion = 1
		}
		v.QueryNode[0].NodeId = id
		c.listed = append(c.listed, v)
	}
	reg := newTestRegistry(t, c, s)
	b := reg.PromotionBarrier()
	if change == "suspended" {
		active[2], active[3] = false, false
	}
	b.PublishPlacement(testCollectionID, 2, active)
	f := &cohortFixture{t: t, reg: reg, b: b, s: s, catalog: c}
	for id := int64(1); id <= n; id++ {
		if change != "unknown" {
			b.PublishNode(id, true)
		}
		b.PublishNode(id+10, true)
		m := reg.Ensure(qviews.ShardID{ReplicaID: id, VChannel: testVChannel})
		if change == "public-mismatch" {
			m.PublishSchema(0)
		}
		f.ms = append(f.ms, m)
		builder := cohortBuilder(id, change)
		if change == "different" && id == 1 {
			builder = cohortBuilder(id, "")
		}
		if change == "manual" && id == 1 {
			_, err := m.AddManualPreparing(t.Context(), builder, *m.Stats().UpVersion)
			require.NoError(t, err)
		} else {
			require.NoError(t, m.AddPreparing(t.Context(), builder))
		}
	}
	f.flush()
	s.reset()
	c.reset()
	return f
}

func (f *cohortFixture) flush() {
	f.t.Helper()
	require.NoError(f.t, f.reg.flushScheduler.Flush(f.t.Context()))
}

func (f *cohortFixture) report(i int, state qviews.QueryViewState) {
	m := f.ms[i]
	v := m.PlacementBuilder().Build()
	resp := snReport(v, state)
	m.makeOnSyncResponse(resp.Version(), snReport(v, qviews.QueryViewStatePreparing))(resp)
}

func (f *cohortFixture) ready(i int) {
	m := f.ms[i]
	v := m.PlacementBuilder().Build()
	qn := qnReport(v, v.QueryNode[0].GetNodeId(), qviews.QueryViewStateReady)
	m.makeOnSyncResponse(qn.Version(), qn)(qn)
	f.report(i, qviews.QueryViewStateReady)
	f.flush()
}

func (f *cohortFixture) group() (string, *promotionGroup) {
	f.t.Helper()
	f.b.mu.Lock()
	defer f.b.mu.Unlock()
	require.Len(f.t, f.b.groups, 1)
	return testVChannel, f.b.groups[testVChannel]
}

func (f *cohortFixture) ups() []int64 {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	var ids []int64
	for _, sv := range f.s.syncedViews {
		if sv.View.State() == qviews.QueryViewStateUp {
			ids = append(ids, sv.View.QueryViewKey().ShardID.ReplicaID)
		}
	}
	return ids
}

func TestCohortAllReady(t *testing.T) {
	f := cohortSetup(t, 2, "")
	f.ready(0)
	key, g := f.group()
	f.report(0, qviews.QueryViewStateReady)
	_, again := f.group()
	require.Same(t, g, again)
	require.Empty(t, f.ups())
	require.Empty(t, f.catalog.savedStates())
	f.ready(1)
	f.b.expire(key, g)
	f.flush()
	require.ElementsMatch(t, []int64{1, 2}, f.ups())
	require.Equal(t, 1, f.s.numSyncCalls())
	for _, sv := range f.s.syncedViews {
		require.True(t, sv.OnSyncResponse(snReport(sv.View.IntoProto(), qviews.QueryViewStateUp)))
	}
	f.flush()
	for _, m := range f.ms {
		require.Equal(t, int64(2), m.Stats().UpVersion.DataVersion.StreamingVersion)
	}
}

func TestCohortBypass(t *testing.T) {
	for _, change := range []string{"cold", "public-mismatch", "unknown", "manual", "suspended", "different", "disabled", "no-peer", "generation"} {
		t.Run(change, func(t *testing.T) {
			if change == "disabled" {
				setPromotionTimeout(t, "0", "0")
			}
			f := cohortSetup(t, 2, change)
			if change == "no-peer" {
				require.NoError(t, f.ms[1].RequestRelease(t.Context()))
			}
			if change == "generation" {
				f.b.PublishPlacement(testCollectionID, 3, map[int64]bool{1: true, 2: true})
			}
			f.ready(0)
			require.Equal(t, []int64{1}, f.ups())
		})
	}
}

func setPromotionTimeout(t *testing.T, short, long string) {
	cfg := paramtable.Get()
	for key, value := range map[string]string{cfg.QueryViewCfg.CohortPromoteTimeout.Key: short, cfg.QueryViewCfg.NonEquivalentCohortPromoteTimeout.Key: long} {
		require.NoError(t, cfg.Save(key, value))
		t.Cleanup(func() { require.NoError(t, cfg.Reset(key)) })
	}
}

func TestCohortBoundedTimeout(t *testing.T) {
	for _, change := range []string{"equivalent", "minimum", "schema", "load"} {
		t.Run(change, func(t *testing.T) {
			if change == "equivalent" {
				setPromotionTimeout(t, "80ms", "0")
			} else {
				setPromotionTimeout(t, "0", "80ms")
			}
			f := cohortSetup(t, 2, change)
			start := time.Now()
			f.ready(0)
			key, g := f.group()
			f.report(0, qviews.QueryViewStateReady)
			require.Eventually(t, func() bool { return len(f.ups()) == 1 }, time.Second, time.Millisecond)
			require.GreaterOrEqual(t, time.Since(start), 80*time.Millisecond)
			f.b.expire(key, g)
			f.flush()
			require.Equal(t, []int64{1}, f.ups())
		})
	}
}

func TestCohortRevokeBeforeExpiredCallback(t *testing.T) {
	for _, action := range []string{"preempt", "release", "unrecoverable", "down", "dropped", "peer-preparing-dropped", "schema", "close", "recreate", "syncer-lost", "target-lost", "old-lost", "same-size", "withdraw", "publish-valid", "peer"} {
		t.Run(action, func(t *testing.T) {
			f := cohortSetup(t, 3, "")
			f.ready(0)
			f.ready(1)
			key, g := f.group()
			m := f.ms[0]
			want := []int64{2}
			switch action {
			case "preempt":
				require.NoError(t, m.AddPreparing(t.Context(), cohortBuilder(1, "")))
			case "release":
				require.NoError(t, m.RequestRelease(t.Context()))
			case "unrecoverable":
				f.report(0, qviews.QueryViewStateUnrecoverable)
			case "down":
				f.report(0, qviews.QueryViewStateDown)
			case "dropped":
				f.report(0, qviews.QueryViewStateDropped)
			case "peer-preparing-dropped":
				f.report(2, qviews.QueryViewStateDropped)
				want = append(want, 1)
			case "schema":
				m.PublishSchema(2)
			case "close":
				f.reg.Close()
				f.b.expire(key, g)
				require.Empty(t, f.ups())
				return
			case "recreate":
				m.abortRecovery()
				f.reg.removeReleasedManager(m.shardID, m)
				replacement := f.reg.Ensure(m.shardID)
				require.NotEqual(t, m.managerGen, replacement.managerGen)
				require.NoError(t, replacement.AddPreparing(t.Context(), cohortBuilder(1, "")))
			case "syncer-lost":
				m.makeOnQueryNodeLost(*m.Stats().PreparingVersion)(qviews.NewQueryNode(11))
			case "target-lost":
				f.b.PublishNode(11, false)
				require.Eventually(t, func() bool { return m.Stats().HasUnrecoverable }, time.Second, time.Millisecond)
			case "old-lost":
				f.b.PublishNode(1, false)
				want = append(want, 1)
			case "same-size":
				f.b.PublishPlacement(testCollectionID, 2, map[int64]bool{1: true, 2: true, 3: true, 9: false})
				_, same := f.group()
				require.Same(t, g, same)
				f.b.PublishPlacement(testCollectionID, 2, map[int64]bool{1: true, 2: true, 4: true})
				want = append(want, 1)
			case "withdraw":
				f.b.PublishPlacement(testCollectionID, 3, nil)
				want = append(want, 1)
			case "publish-valid":
				m.PublishSchema(1)
				want = append(want, 1)
			case "peer":
				require.NoError(t, f.ms[2].RequestRelease(t.Context()))
				want = append(want, 1)
			}
			f.flush()
			require.ElementsMatch(t, want, f.ups())
			f.b.expire(key, g)
			f.flush()
			require.ElementsMatch(t, want, f.ups())
		})
	}
}

func TestCohortRetirementAckKeepsPromotion(t *testing.T) {
	f := cohortSetup(t, 2, "")
	m := f.ms[0]
	retired := *m.Stats().UpVersion
	m.mu.Lock()
	sm := m.views[retired]
	m.mu.Unlock()
	f.ready(0)
	f.ready(1)
	f.report(0, qviews.QueryViewStateUp)
	f.report(1, qviews.QueryViewStateUp)
	for i, next := range f.ms {
		require.NoError(t, next.AddPreparing(t.Context(), cohortBuilder(int64(i+1), "")))
	}
	f.flush()
	f.s.reset()
	f.ready(0)
	_, g := f.group()
	for _, ack := range []qviews.QueryViewState{qviews.QueryViewStateDown, qviews.QueryViewStateDropped} {
		report := snReport(sm.View(), ack)
		require.True(t, m.makeOnSyncResponse(retired, report)(report))
		f.flush()
		m.mu.Lock()
		state := sm.State()
		m.mu.Unlock()
		require.Equal(t, qviews.QueryViewStateDropping, state)
		_, same := f.group()
		require.Same(t, g, same)
		require.Empty(t, f.ups())
	}
}

func TestCohortMixedEvent(t *testing.T) {
	f := cohortSetup(t, 2, "")
	m := f.ms[0]
	v := m.PlacementBuilder().Build()
	m.mu.Lock()
	sm := m.preparingView
	sm.OnNodeStateReported(qnReport(v, 11, qviews.QueryViewStateReady))
	sm.OnNodeStateReported(snReport(v, qviews.QueryViewStateReady))
	m.processStateMachine(sm)
	e := m.consumeDirtyEventLocked()
	old := buildTestViewWithVersion(1, 1, 1, 1)
	old.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	e.persists = append(e.persists, old)
	e.syncs = append(e.syncs, syncer.SyncView{View: snReport(old, qviews.QueryViewStateDown)}, syncer.SyncView{View: snReport(buildTestViewWithVersion(1, 1, 0, 1), qviews.QueryViewStateDropped)})
	done := make(chan struct{})
	e.afterPersist = append(e.afterPersist, func() { close(done) })
	m.submitDirtyEvent(e)
	m.mu.Unlock()
	f.flush()
	require.Empty(t, f.ups())
	require.Equal(t, []viewpb.QueryViewState{viewpb.QueryViewState_QueryViewStateDown}, f.catalog.savedStates())
	require.Equal(t, 2, f.s.syncViewCount())
	select {
	case <-done:
	default:
		t.Fatal("cleanup callback held")
	}
	key, g := f.group()
	batch := f.reg.Begin()
	deadline := time.Now().Add(time.Minute)
	f.reg.flushScheduler.Submit(dirtyViewEvent{shardID: m.shardID, persists: e.persists, notBefore: deadline})
	f.b.expire(key, g)
	s := f.reg.flushScheduler
	s.mu.Lock()
	got := s.pending[m.shardID].notBefore
	s.mu.Unlock()
	require.Equal(t, deadline, got)
	s.Submit(dirtyViewEvent{shardID: m.shardID, persists: e.persists})
	batch.Commit()
	f.flush()
	require.Equal(t, []int64{1}, f.ups())
}

func TestCohortFastForward(t *testing.T) {
	v := buildTestView(1)
	c := newMockCatalog()
	c.listed = []*viewpb.QueryViewOfShard{v}
	s := newMockSyncer()
	r := newTestRegistry(t, c, s)
	r.PromotionBarrier().PublishPlacement(testCollectionID, 0, map[int64]bool{1: true, 2: true})
	version := testVersion(1, 1, 1)
	simulateNodeResponse(t, s, testSN, version, qviews.QueryViewStateUp)
	simulateNodeResponse(t, s, testQN1, version, qviews.QueryViewStateReady)
	require.NoError(t, r.flushScheduler.Flush(t.Context()))
	require.Equal(t, []viewpb.QueryViewState{viewpb.QueryViewState_QueryViewStateUp}, c.savedStates())
	require.Equal(t, 2, s.syncViewCount())
}

func TestCohortTimerRacesRelease(t *testing.T) {
	f := cohortSetup(t, 2, "")
	f.ready(0)
	key, g := f.group()
	batch := f.reg.Begin()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); f.b.expire(key, g) }()
	require.NoError(t, f.ms[0].RequestRelease(t.Context()))
	wg.Wait()
	batch.Commit()
	f.flush()
	require.Empty(t, f.ups())
	var dropped bool
	for _, sv := range f.s.syncedViews {
		dropped = dropped || sv.View.State() == qviews.QueryViewStateDropped
	}
	require.True(t, dropped)
}

func TestCohortStaleLossAndManagerGeneration(t *testing.T) {
	f := cohortSetup(t, 2, "")
	m := f.ms[0]
	f.ready(0)
	_, g := f.group()
	stale := g.members[1]
	require.NoError(t, m.AddPreparing(t.Context(), cohortBuilder(1, "")))
	require.NoError(t, f.ms[1].AddPreparing(t.Context(), cohortBuilder(2, "")))
	m.failLostTarget(stale, 11)
	require.False(t, m.Stats().HasUnrecoverable)
	f.ready(0)
	channel, current := f.group()
	require.NotSame(t, g, current)
	f.b.expire(channel, g)
	require.Empty(t, f.ups())
	// A different manager with this shard ID cannot cancel its successor.
	retired := &ShardViewManager{shardID: m.shardID, barrier: f.b}
	retired.revokePromotion(true)
	_, same := f.group()
	require.Same(t, current, same)
	// A late loss for another version must also invalidate Ready on that QN.
	m.makeOnQueryNodeLost(stale.version)(qviews.NewQueryNode(11))
	f.b.expire(channel, current)
	f.flush()
	require.True(t, m.Stats().HasUnrecoverable)
	require.Empty(t, f.ups())
}

func TestCohortDroppingLossFailsPreparingOnSameNode(t *testing.T) {
	for _, order := range []string{"callback-first", "publish-first"} {
		t.Run(order, func(t *testing.T) {
			f := cohortSetup(t, 2, "")
			m, node := f.ms[0], qviews.NewQueryNode(11)
			old := *m.Stats().PreparingVersion
			require.NoError(t, m.AddPreparing(t.Context(), cohortBuilder(1, "")))
			f.flush()
			lost := f.s.findOnQueryNodeLost(node, old)
			require.NotNil(t, lost)
			current := *m.Stats().PreparingVersion
			require.True(t, simulateNodeResponse(t, f.s, node, current, qviews.QueryViewStateReady))
			f.catalog.reset()

			if order == "publish-first" {
				// Hold asynchronous cleanup until both syncer callbacks have run.
				resume := make(chan struct{})
				var original func(*ShardViewManager, *promotionTarget, int64)
				patch := mockey.Mock((*ShardViewManager).failLostTarget).Origin(&original).
					To(func(m *ShardViewManager, target *promotionTarget, id int64) {
						<-resume
						original(m, target, id)
					}).Build()
				defer patch.UnPatch()
				defer f.b.wg.Wait()
				defer close(resume)
				f.b.PublishNode(node.ID, false)
			}
			lost(node)
			if order == "callback-first" {
				f.b.PublishNode(node.ID, false)
			}
			simulateNodeResponse(t, f.s, testSN, current, qviews.QueryViewStateReady)
			f.flush()
			require.Empty(t, f.ups())
			require.Nil(t, m.Stats().PreparingVersion)
			require.Equal(t, []viewpb.QueryViewState{viewpb.QueryViewState_QueryViewStateUnrecoverable}, f.catalog.savedStates())
		})
	}
}

func TestCohortLostTargetDuringBackoff(t *testing.T) {
	f := cohortSetup(t, 2, "")
	m := f.ms[0]
	f.report(0, qviews.QueryViewStateUnrecoverable)
	f.flush()
	f.catalog.reset()
	m.mu.Lock()
	m.prepareBackoff.notBefore = time.Now().Add(time.Hour)
	m.mu.Unlock()
	require.NoError(t, m.AddPreparing(t.Context(), cohortBuilder(1, "")))
	require.Empty(t, f.catalog.savedStates())
	require.Zero(t, f.s.syncViewCount())

	f.b.PublishNode(11, false)
	f.b.wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, f.reg.flushScheduler.Flush(ctx))
	require.Equal(t, []viewpb.QueryViewState{viewpb.QueryViewState_QueryViewStateUnrecoverable}, f.catalog.savedStates())
	require.Len(t, f.s.syncedViews, 2)
	for _, sv := range f.s.syncedViews {
		require.Equal(t, qviews.QueryViewStateDropped, sv.View.State(), "only the previous view needs cleanup")
	}
}

func TestCohortNonMemberDoesNotReleasePeers(t *testing.T) {
	for _, action := range []string{"release", "remove", "up"} {
		t.Run(action, func(t *testing.T) {
			f := cohortSetup(t, 3, "")
			m := f.ms[2]
			// R3 has a tracked target on this channel, but a different handoff.
			require.NoError(t, m.AddPreparing(t.Context(), cohortBuilder(3, "different")))
			f.flush()
			if action == "remove" {
				// Delay the empty manager's removal callback until the group opens.
				m = f.reg.Ensure(qviews.ShardID{ReplicaID: 4, VChannel: testVChannel})
				m.setOnReleasedEmpty(nil)
				require.NoError(t, m.RequestRelease(t.Context()))
			}
			f.ready(0)
			_, group := f.group()
			require.NotContains(t, group.members, m.shardID.ReplicaID)
			switch action {
			case "release":
				require.NoError(t, m.RequestRelease(t.Context()))
			case "remove":
				f.reg.removeReleasedManager(m.shardID, m)
				require.Nil(t, f.reg.Get(m.shardID))
			case "up":
				f.ready(2)
				require.Equal(t, []int64{3}, f.ups())
				f.s.reset()
				f.report(2, qviews.QueryViewStateUp)
			}
			f.flush()
			require.Empty(t, f.ups())
			_, same := f.group()
			require.Same(t, group, same)
			f.ready(1)
			require.ElementsMatch(t, []int64{1, 2}, f.ups())
		})
	}
}

func TestCohortRejectedEnsureDoesNotResetGeneration(t *testing.T) {
	f := cohortSetup(t, 2, "")
	f.ready(0)
	_, g := f.group()
	reject := func() bool { return false }
	require.Nil(t, f.reg.EnsureIf(f.ms[0].shardID, reject))
	require.Nil(t, f.reg.EnsureIf(qviews.ShardID{ReplicaID: 3, VChannel: testVChannel}, reject))
	_, same := f.group()
	require.Same(t, g, same)
	f.ready(1)
	require.ElementsMatch(t, []int64{1, 2}, f.ups())
}

func TestCohortLatePeersCannotReopenTimeout(t *testing.T) {
	f := cohortSetup(t, 3, "")
	f.ready(0)
	channel, g := f.group()
	f.b.expire(channel, g)
	f.ready(1)
	require.ElementsMatch(t, []int64{1, 2}, f.ups())
	f.ready(2)
	require.ElementsMatch(t, []int64{1, 2, 3}, f.ups())
}

func TestCohortBeyondSyncerChunk(t *testing.T) {
	setPromotionTimeout(t, "10s", "10s")
	f := cohortSetup(t, 17, "")
	for i := range f.ms {
		require.Empty(t, f.ups())
		f.ready(i)
	}
	require.Len(t, f.ups(), 17)
	// Delivery may span multiple RPCs. Each released callback remains live.
	for _, sv := range f.s.syncedViews {
		require.True(t, sv.OnSyncResponse(snReport(sv.View.IntoProto(), qviews.QueryViewStateUp)))
	}
	f.flush()
	for _, m := range f.ms {
		require.Nil(t, m.Stats().PreparingVersion)
	}
}

func TestCohortLossAfterEnqueueKeepsConfirmation(t *testing.T) {
	f := cohortSetup(t, 2, "")
	f.ready(0)
	f.ready(1)
	m := f.ms[0]
	m.makeOnQueryNodeLost(*m.Stats().PreparingVersion)(qviews.NewQueryNode(11))
	require.False(t, m.Stats().HasUnrecoverable)
	f.report(0, qviews.QueryViewStateUp)
	f.flush()
	require.Nil(t, m.Stats().PreparingVersion)
}

func TestCohortCloseRejectsReadyWhileDrainingNodeLoss(t *testing.T) {
	f := cohortSetup(t, 2, "")
	m := f.ms[0]
	// Block R1 cleanup so registry shutdown cannot close the scheduler.
	// R2 has no terminal persist that could mask a wrongly submitted Up.
	m.mu.Lock()
	defer m.mu.Unlock()
	f.b.PublishNode(11, false)
	closed := make(chan struct{})
	go func() {
		f.reg.Close()
		close(closed)
	}()
	t.Cleanup(func() { <-closed })
	require.Eventually(t, func() bool {
		f.b.mu.Lock()
		defer f.b.mu.Unlock()
		return f.b.closed
	}, time.Second, time.Millisecond)
	f.ready(1)
	require.Empty(t, f.ups())
}

func TestCohortCloseDrainsAsyncNodeLossAndIgnoresLatePublishes(t *testing.T) {
	f := cohortSetup(t, 2, "")
	f.ready(0)
	m := f.ms[0]
	m.mu.Lock()
	f.b.PublishNode(11, false)
	closed := make(chan struct{})
	go func() {
		f.b.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned before draining async failLostTarget")
	case <-time.After(20 * time.Millisecond):
	}
	m.mu.Unlock()
	<-closed
	f.b.PublishPlacement(testCollectionID, 99, map[int64]bool{1: true, 2: true})
	f.b.PublishNode(11, true)
	m.mu.Lock()
	m.trackPromotion(m.preparingView)
	m.mu.Unlock()
	f.b.mu.Lock()
	require.Empty(t, f.b.active)
	require.Empty(t, f.b.targets)
	f.b.mu.Unlock()
}
