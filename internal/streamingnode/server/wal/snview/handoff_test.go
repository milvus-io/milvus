package snview

import (
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func useLinearHandoff(t *testing.T) {
	t.Helper()
	paramtable.Init()
	for key, value := range map[string]string{"queryView.handoffPolicy.type": string(paramtable.HandoffPolicyLinear), "queryView.handoffPolicy.linear.duration": "30s", "queryView.handoffPolicy.linear.initialRatio": "0.1"} {
		require.NoError(t, paramtable.Get().Save(key, value))
		t.Cleanup(func() { paramtable.Get().Reset(key) })
	}
}

func addHandoffView(t *testing.T, h *SNQueryViewHandler, version int64, schema int32, load uint64) *snViewEntry {
	t.Helper()
	meta := buildHandlerTestMeta(version)
	meta.SchemaVersion, meta.LoadInfoVersion = schema, load
	meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 1}
	return promoteHandoffView(t, h, meta)
}

func promoteHandoffView(t *testing.T, h *SNQueryViewHandler, meta *viewpb.QueryViewMeta) *snViewEntry {
	t.Helper()
	view := qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
	h.ApplyViews([]handler.ApplyView{{View: view}})
	acquired, ok := h.resMgr.(*mockResourceManager).getAcquired(view.QueryViewKey())
	require.True(t, ok)
	acquired.OnReady()
	up := view.IntoProto()
	up.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(up)}})
	return h.shards[view.ShardID()].views[view.QueryViewKey().QueryViewVersion]
}

func TestHandoffLinearWeight(t *testing.T) {
	w := linearHandoff{started: time.Now(), duration: 30 * time.Second, initial: .1}
	for offset, want := range map[time.Duration]float64{-time.Second: .1, 0: .1, 15 * time.Second: .55, 30 * time.Second: 1, time.Hour: 1} {
		require.InDelta(t, want, w.targetWeight(w.started.Add(offset)), 1e-12)
	}
}

func TestHandoffRetrySelectsTargetWithinEligibility(t *testing.T) {
	useLinearHandoff(t)
	h, shard, old, _, _ := leasedUpView(t, time.Minute)
	schema, load := old.sm.meta.GetSchemaVersion(), old.sm.meta.GetLoadInfoVersion()
	target := addHandoffView(t, h, 2, schema, load)
	patch := mockey.Mock(rand.Float64).Return(.99).Build()
	defer patch.UnPatch()
	for _, bypass := range []bool{false, true, false} {
		lease, err := h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard.shardID, &schema, PlanningOptions{BypassHandoff: bypass})
		require.NoError(t, err)
		want := old.View.QueryViewKey().QueryViewVersion
		if bypass {
			want = target.View.QueryViewKey().QueryViewVersion
		}
		require.Equal(t, want, lease.Version)
		lease.Release()
		require.NotNil(t, target.handoff, "retry must not change the policy for other requests")
	}
	addHandoffView(t, h, 3, schema+1, load)
	lease, err := h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard.shardID, &schema, PlanningOptions{BypassHandoff: true})
	require.NoError(t, err)
	require.EqualValues(t, 2, lease.Version.QueryVersion, "retry preserves exact schema")
	lease.Release()
	addHandoffView(t, h, 4, schema, load+1)
	lease, err = h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard.shardID, &schema, PlanningOptions{BypassHandoff: true})
	require.NoError(t, err)
	require.EqualValues(t, 4, lease.Version.QueryVersion, "retry respects the greatest Up LoadInfoVersion")
	lease.Release()
}

func TestHandoffRoutingExclusions(t *testing.T) {
	useLinearHandoff(t)
	h, shard, source, _, _ := leasedUpView(t, time.Minute)
	schema := source.sm.meta.GetSchemaVersion()
	target := addHandoffView(t, h, 2, schema, source.sm.meta.GetLoadInfoVersion())
	patch := mockey.Mock(rand.Float64).Return(.99).Build()
	defer patch.UnPatch()
	id := shard.shardID
	exclude := func(entry *snViewEntry) *qviews.QueryRoutingExclusions {
		return qviews.NewQueryRoutingExclusions(id.VChannel, &viewpb.QueryRoutingConstraints{
			ExcludedQueryNodeIds: []int64{11},
			ExcludedQueryViews:   []*viewpb.QueryViewIdentity{{ReplicaId: id.ReplicaID, Version: entry.View.QueryViewKey().QueryViewVersion.IntoProto()}},
		})
	}
	lease, err := h.AcquireUpViewForRouting(t.Context(), id.VChannel, &schema, PlanningOptions{}, exclude(source), nil)
	require.NoError(t, err)
	require.Equal(t, target.View.QueryViewKey().QueryViewVersion, lease.Version)
	require.Zero(t, source.queryRefs)
	require.True(t, source.leaseExpireAt.IsZero())
	require.True(t, target.leaseExpireAt.IsZero(), "worker admission still pending")
	lease.Renew()
	lease.Release()
	require.False(t, target.leaseExpireAt.IsZero())

	// A client retry skips sampling and can still use the source.
	lease, err = h.AcquireUpViewForRouting(t.Context(), id.VChannel, &schema, PlanningOptions{BypassHandoff: true}, exclude(target), nil)
	require.NoError(t, err)
	require.Equal(t, source.View.QueryViewKey().QueryViewVersion, lease.Version)
	require.Nil(t, lease.Mirror)
	lease.Release()
	// Statistics and ignore_growing must use the target, even on retry.
	for _, bypass := range []bool{false, true} {
		opts := PlanningOptions{TargetOnly: true, BypassHandoff: bypass}
		lease, err = h.AcquireUpViewForRouting(t.Context(), id.VChannel, &schema, opts, exclude(target), nil)
		require.Nil(t, lease)
		require.Error(t, err)
		require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
		require.Zero(t, source.queryRefs)
	}
	require.NotNil(t, target.handoff)
	lease, err = h.AcquireUpViewForRouting(t.Context(), id.VChannel, &schema, PlanningOptions{}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, source.View.QueryViewKey().QueryViewVersion, lease.Version)
	lease.Release()
}

func TestHandoffPlanningAndExplicitVersions(t *testing.T) {
	useLinearHandoff(t)
	h, shard, old, _, reports := leasedUpView(t, time.Minute)
	oldVersion := old.View.QueryViewKey().QueryViewVersion
	lease, err := h.AcquireUpView(t.Context(), shard.shardID, oldVersion)
	require.NoError(t, err)
	lease.Release()
	target := addHandoffView(t, h, 2, old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion())
	require.NotNil(t, target.handoff)
	started := target.handoff.started
	h.ApplyViews([]handler.ApplyView{{View: target.View}})
	require.Equal(t, started, target.handoff.started, "duplicate Up cannot reset the window")
	pushLeaseDown(h, reports)
	var random float64
	patch := mockey.Mock(rand.Float64).To(func() float64 { return random }).Build()
	defer patch.UnPatch()
	for _, test := range []struct {
		random  float64
		version int64
	}{{0, 2}, {.99, 1}} {
		random = test.random
		planned, err := h.AcquireUpViewAtSchema(t.Context(), shard.shardID, old.sm.Meta().GetSchemaVersion())
		require.NoError(t, err)
		require.Equal(t, test.version, planned.Version.QueryVersion)
		planned.Release()
	}
	explicit, err := h.AcquireUpView(t.Context(), shard.shardID, target.View.QueryViewKey().QueryViewVersion)
	require.NoError(t, err)
	require.Equal(t, int64(2), explicit.Version.QueryVersion, "Phase 2 bypasses sampling")
	explicit.Release()
	old.leaseExpireAt = time.Now().Add(-time.Second)
	planned, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err)
	require.Equal(t, int64(2), planned.Version.QueryVersion, "expired source ends handoff immediately")
	planned.Release()
	require.Nil(t, target.handoff)
	require.Equal(t, qviews.QueryViewStateDown, old.sm.State())
}

func TestHandoffBoundariesAndGenerations(t *testing.T) {
	useLinearHandoff(t)
	h, shard, old, _, _ := leasedUpView(t, time.Minute)
	schema, load := old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion()
	b := addHandoffView(t, h, 2, schema, load)
	require.NotNil(t, b.handoff)
	c := addHandoffView(t, h, 3, schema, load)
	require.NotNil(t, c.handoff, "third generation restarts linear handoff")
	require.Equal(t, old.View.QueryViewKey().QueryViewVersion, c.handoff.source)
	require.Nil(t, b.handoff)
	d := addHandoffView(t, h, 4, schema, load+1)
	require.Nil(t, d.handoff, "never mix load configurations")
	// A late historical-schema replacement has a larger QV but older LoadInfo.
	e := addHandoffView(t, h, 5, schema, load)
	require.Nil(t, e.handoff)
	planned, err := h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
	require.NoError(t, err)
	require.Equal(t, int64(4), planned.Version.QueryVersion)
	planned.Release()
	f := addHandoffView(t, h, 6, schema+1, load+1)
	require.Nil(t, f.handoff, "never mix schemas")
	planned, err = h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err)
	require.Equal(t, int64(6), planned.Version.QueryVersion)
	planned.Release()
}

func TestHandoffTermination(t *testing.T) {
	for _, reason := range []string{"elapsed", "policy_changed", "source missing", "source preempted", "source down"} {
		t.Run(reason, func(t *testing.T) {
			useLinearHandoff(t)
			h, shard, old, _, _ := leasedUpView(t, time.Minute)
			target := addHandoffView(t, h, 2, old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion())
			require.NotNil(t, target.handoff)
			switch reason {
			case "elapsed":
				target.handoff.started = time.Now().Add(-time.Minute)
			case "policy_changed":
				require.NoError(t, paramtable.Get().Save("queryView.handoffPolicy.type", string(paramtable.HandoffPolicyImmediate)))
			case "source missing":
				delete(shard.views, old.View.QueryViewKey().QueryViewVersion)
			case "source preempted":
				old.disableServingLease()
			case "source down":
				old.sm.OnCoordStateDelivered(qviews.QueryViewStateDown)
			}
			candidate, err := h.InspectCandidate(t.Context(), shard.shardID, candidate.RouteRequest{})
			require.NoError(t, err)
			require.Nil(t, candidate.HandoffSource)
			require.Equal(t, int64(2), candidate.Target.QueryVersion)
			require.Nil(t, target.handoff)
		})
	}
}

func TestHandoffDisabledAndInvalidConfiguration(t *testing.T) {
	for _, config := range []struct{ key, value string }{{"type", "immediate"}, {"type", "unknown"}, {"linear.duration", "0s"}, {"linear.initialRatio", "1"}, {"linear.initialRatio", "-0.1"}, {"linear.initialRatio", "NaN"}} {
		t.Run(config.key+config.value, func(t *testing.T) {
			useLinearHandoff(t)
			require.NoError(t, paramtable.Get().Save("queryView.handoffPolicy."+config.key, config.value))
			h, _, old, _, _ := leasedUpView(t, 0)
			target := addHandoffView(t, h, 2, old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion())
			require.Nil(t, target.handoff)
		})
	}
}

func TestHandoffRecoverySkipsWindow(t *testing.T) {
	useLinearHandoff(t)
	resources := newMockResourceManager()
	var views []*viewpb.QueryViewOfShard
	for _, version := range []int64{1, 2} {
		meta := buildHandlerTestMeta(version)
		meta.State = viewpb.QueryViewState_QueryViewStateUp
		views = append(views, &viewpb.QueryViewOfShard{Meta: meta, StreamingNode: &viewpb.QueryViewOfStreamingNode{}})
	}
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, newMockCatalog(), resources, views)
	shard := h.shards[qviews.NewShardIDFromQVMeta(views[0].Meta)]
	for _, entry := range shard.views {
		acquired, ok := resources.getAcquired(entry.View.QueryViewKey())
		require.True(t, ok)
		acquired.OnReady()
		require.Nil(t, entry.handoff)
	}
	lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err)
	require.Equal(t, int64(2), lease.Version.QueryVersion)
	lease.Release()
}

func TestHandoffUnavailableTargetAndExpiredPreviousWindow(t *testing.T) {
	useLinearHandoff(t)
	h, shard, old, _, _ := leasedUpView(t, 0)
	target := addHandoffView(t, h, 2, old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion())
	target.handoff.started = time.Now().Add(-time.Minute)
	next := addHandoffView(t, h, 3, old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion())
	require.NotNil(t, next.handoff, "an expired window does not suppress the next handoff")
	require.Equal(t, target.View.QueryViewKey().QueryViewVersion, next.handoff.source)
	next.disableServingLease()
	lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.NoError(t, err)
	require.Equal(t, int64(2), lease.Version.QueryVersion)
	lease.Release()
	require.Nil(t, target.handoff)
}

func TestHandoffRecoveryNeverFallsBackToOlderLoadInfo(t *testing.T) {
	useLinearHandoff(t)
	resources := newMockResourceManager()
	var views []*viewpb.QueryViewOfShard
	for _, version := range []int64{1, 2} {
		meta := buildHandlerTestMeta(version)
		meta.LoadInfoVersion = uint64(version)
		meta.State = viewpb.QueryViewState_QueryViewStateUp
		views = append(views, &viewpb.QueryViewOfShard{Meta: meta, StreamingNode: &viewpb.QueryViewOfStreamingNode{}})
	}
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, newMockCatalog(), resources, views)
	shard := h.shards[qviews.NewShardIDFromQVMeta(views[0].Meta)]
	old, ok := resources.getAcquired(qviews.NewQueryViewAtWorkNodeFromProto(views[0]).QueryViewKey())
	require.True(t, ok)
	old.OnReady()
	inspected, err := h.InspectCandidate(t.Context(), shard.shardID, candidate.RouteRequest{})
	require.NoError(t, err)
	require.Nil(t, inspected.Target)
	require.True(t, inspected.Recovering)
	require.NotNil(t, inspected.Changed, "newer load config recovery must block older admission")
	newest, ok := resources.getAcquired(qviews.NewQueryViewAtWorkNodeFromProto(views[1]).QueryViewKey())
	require.True(t, ok)
	newest.OnUnrecoverable()
	inspected, err = h.InspectCandidate(t.Context(), shard.shardID, candidate.RouteRequest{})
	require.NoError(t, err)
	require.False(t, inspected.Recovering)
	require.NotNil(t, inspected.Changed, "other replicas waiting on recovery must observe this shard too")
	lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound(), "failed recovery cannot roll back the load boundary")
	require.Nil(t, lease)
}

// Tests that specifically require the latest version use immediate explicitly.
func useImmediateHandoff(t *testing.T) {
	t.Helper()
	paramtable.Init()
	key := paramtable.Get().QueryViewCfg.HandoffPolicy.Key
	require.NoError(t, paramtable.Get().Save(key, string(paramtable.HandoffPolicyImmediate)))
	t.Cleanup(func() { paramtable.Get().Reset(key) })
}

func TestDefaultLinearHandoff(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().QueryViewCfg
	require.Equal(t, paramtable.HandoffPolicyLinear, cfg.GetHandoffPolicy())
	h, _, old, _, _ := leasedUpView(t, time.Minute)
	target := addHandoffView(t, h, 2, old.sm.Meta().GetSchemaVersion(), old.sm.Meta().GetLoadInfoVersion())
	require.NotNil(t, target.handoff)
	require.Equal(t, 30*time.Second, target.handoff.duration)
	require.Equal(t, .1, target.handoff.initial)
}

func TestLinearHandoffReplacesTargetAndRetainsSource(t *testing.T) {
	useLinearHandoff(t)
	h, shard, a, _, reports := leasedUpView(t, time.Minute)
	versionA := a.View.QueryViewKey().QueryViewVersion
	lease, err := h.AcquireUpView(t.Context(), shard.shardID, versionA)
	require.NoError(t, err)
	lease.Release()
	pushLeaseDown(h, reports)
	require.True(t, a.pendingDown, "existing serving lease keeps the source eligible")
	schema, load := a.sm.Meta().GetSchemaVersion(), a.sm.Meta().GetLoadInfoVersion()
	previous := addHandoffView(t, h, 2, schema, load)
	var random float64
	patch := mockey.Mock(rand.Float64).To(func() float64 { return random }).Build()
	defer patch.UnPatch()
	for _, version := range []int64{3, 4, 5} {
		originalStarted := time.Now().Add(-15 * time.Second)
		previous.handoff.started = originalStarted
		target := addHandoffView(t, h, version, schema, load)
		require.Nil(t, previous.handoff, "superseded target cannot keep an active window")
		require.NotNil(t, target.handoff)
		require.Equal(t, versionA, target.handoff.source)
		require.Equal(t, originalStarted, target.handoff.started, "supersession must carry the original start time to bound source lifetime")
		for _, sample := range []struct {
			random float64
			want   int64
		}{{.9, 1}, {0, version}} {
			random = sample.random
			planned, err := h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
			require.NoError(t, err)
			require.Equal(t, sample.want, planned.Version.QueryVersion)
			planned.Release()
		}
		explicit, err := h.AcquireUpView(t.Context(), shard.shardID, previous.View.QueryViewKey().QueryViewVersion)
		require.NoError(t, err, "existing plans may still execute on the superseded target")
		explicit.Release()
		previous = target
	}
	// If the handoff duration is shortened so the carried start time already
	// elapsed, the next replacement ends handoff immediately.
	previous.handoff.started = time.Now().Add(-15 * time.Second)
	require.NoError(t, paramtable.Get().Save("queryView.handoffPolicy.linear.duration", "10s"))
	ended := addHandoffView(t, h, 6, schema, load)
	require.Nil(t, previous.handoff)
	require.Nil(t, ended.handoff)
}

func TestLinearHandoffReplacesUnavailableSource(t *testing.T) {
	for _, state := range []string{"missing", "disabled", "down", "expired"} {
		t.Run(state, func(t *testing.T) {
			useLinearHandoff(t)
			h, shard, a, _, reports := leasedUpView(t, time.Minute)
			schema, load := a.sm.Meta().GetSchemaVersion(), a.sm.Meta().GetLoadInfoVersion()
			b := addHandoffView(t, h, 2, schema, load)
			switch state {
			case "missing":
				delete(shard.views, a.View.QueryViewKey().QueryViewVersion)
			case "disabled":
				a.disableServingLease()
			case "down":
				a.sm.OnCoordStateDelivered(qviews.QueryViewStateDown)
			case "expired":
				lease, err := h.AcquireUpView(t.Context(), shard.shardID, a.View.QueryViewKey().QueryViewVersion)
				require.NoError(t, err)
				lease.Release()
				pushLeaseDown(h, reports)
				a.leaseExpireAt = time.Now().Add(-time.Second)
			}
			c := addHandoffView(t, h, 3, schema, load)
			require.Nil(t, b.handoff)
			require.NotNil(t, c.handoff)
			require.Equal(t, b.View.QueryViewKey().QueryViewVersion, c.handoff.source)
			require.InDelta(t, .1, c.handoff.targetWeight(c.handoff.started), 1e-12)
			if state == "expired" {
				require.Equal(t, qviews.QueryViewStateDown, a.sm.State(), "expired pending Down source is not revived")
			}
		})
	}
}

func TestLinearHandoffDoesNotRetainSupersededTargets(t *testing.T) {
	useLinearHandoff(t)
	h, shard, a, _, _ := leasedUpView(t, time.Minute)
	schema, load := a.sm.Meta().GetSchemaVersion(), a.sm.Meta().GetLoadInfoVersion()
	var target *snViewEntry
	for _, version := range []int64{2, 3, 4, 5} {
		target = addHandoffView(t, h, version, schema, load)
	}
	require.Equal(t, a.View.QueryViewKey().QueryViewVersion, target.handoff.source)
	resources := h.resMgr.(*mockResourceManager)
	for _, version := range []int64{2, 3, 4} {
		key := newPreparingSNView(version).QueryViewKey()
		entry := shard.views[key.QueryViewVersion]
		require.Nil(t, entry.handoff)
		require.Zero(t, entry.queryRefs, "handoff metadata does not pin superseded targets")
		lease, err := h.AcquireUpView(t.Context(), shard.shardID, key.QueryViewVersion)
		require.NoError(t, err)
		entry.leaseExpireAt = time.Now().Add(-time.Second)
		h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(version, viewpb.QueryViewState_QueryViewStateDown)}})
		require.Equal(t, qviews.QueryViewStateUp, entry.sm.State(), "in-flight execution still protects Down")
		lease.Release()
		require.Equal(t, qviews.QueryViewStateDown, entry.sm.State(), "latest handoff window does not block Down")
		h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(version, viewpb.QueryViewState_QueryViewStateDropped)}})
		require.True(t, entry.releaseStarted)
		resources.invokeReleaseCallback(key)
		require.Equal(t, qviews.QueryViewStateDropped, entry.sm.State())
		require.NotContains(t, shard.views, key.QueryViewVersion)
		require.NotNil(t, target.handoff)
		require.Less(t, target.handoff.targetWeight(time.Now()), 1.0)
	}
	require.Equal(t, 3, resources.releasedCount())
	require.Equal(t, qviews.QueryViewStateUp, a.sm.State())
	require.Equal(t, qviews.QueryViewStateUp, target.sm.State())
}

func TestHandoffPolicyHotUpdate(t *testing.T) {
	useLinearHandoff(t)
	params := paramtable.Get()
	cfg := &params.QueryViewCfg
	h, shard, a, _, _ := leasedUpView(t, time.Minute)
	schema, load := a.sm.Meta().GetSchemaVersion(), a.sm.Meta().GetLoadInfoVersion()
	b := addHandoffView(t, h, 2, schema, load)
	require.NotNil(t, b.handoff)
	patch := mockey.Mock(rand.Float64).Return(.9).Build()
	defer patch.UnPatch()
	planned, err := h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
	require.NoError(t, err)
	require.Equal(t, int64(1), planned.Version.QueryVersion)
	planned.Release()

	require.NoError(t, params.Save(cfg.LinearHandoffDuration.Key, "60s"))
	require.NoError(t, params.Save(cfg.LinearHandoffInitialRatio.Key, "0.25"))
	require.Equal(t, 30*time.Second, b.handoff.duration, "active windows retain sampled parameters")
	require.Equal(t, .1, b.handoff.initial)
	require.NoError(t, params.Save(cfg.HandoffPolicy.Key, string(paramtable.HandoffPolicyImmediate)))
	planned, err = h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
	require.NoError(t, err)
	require.Equal(t, int64(2), planned.Version.QueryVersion)
	planned.Release()
	require.Nil(t, b.handoff)

	require.NoError(t, params.Save(cfg.HandoffPolicy.Key, string(paramtable.HandoffPolicyLinear)))
	planned, err = h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
	require.NoError(t, err)
	require.Equal(t, int64(2), planned.Version.QueryVersion, "switching back does not retroactively start a window")
	planned.Release()
	c := addHandoffView(t, h, 3, schema, load)
	require.NotNil(t, c.handoff)
	require.Equal(t, b.View.QueryViewKey().QueryViewVersion, c.handoff.source)
	require.Equal(t, 60*time.Second, c.handoff.duration)
	require.Equal(t, .25, c.handoff.initial)
	planned, err = h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
	require.NoError(t, err)
	require.Equal(t, int64(2), planned.Version.QueryVersion)
	planned.Release()
}

func TestHandoffDataVisibility(t *testing.T) {
	for _, policy := range []paramtable.HandoffPolicy{paramtable.HandoffPolicyLinear, paramtable.HandoffPolicyMirroringLinear} {
		t.Run(string(policy), func(t *testing.T) {
			useLinearHandoff(t)
			require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryViewCfg.HandoffPolicy.Key, string(policy)))
			checkHandoffDataVisibility(t)
		})
	}
}

func checkHandoffDataVisibility(t *testing.T) {
	t.Helper()
	a := qviews.DataVersion{StreamingVersion: 7}
	flush := qviews.DataVersion{StreamingVersion: 8}
	imported := qviews.DataVersion{StreamingVersion: 7, CompactVersion: 1}
	for _, tc := range []struct {
		name     string
		data     qviews.DataVersion
		min      *viewpb.DataVersion
		eligible bool
	}{
		{"legacy rebalance", a, nil, true},
		{"legacy flush", flush, nil, false},
		{"flush", flush, &viewpb.DataVersion{StreamingVersion: 1}, true},
		{"import", imported, imported.IntoProto(), false},
		{"flush after unseen import", flush, imported.IntoProto(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := recoverSNQueryViewHandler(t.Context(), testPChannel, newMockCatalog(), newMockResourceManager(), nil)
			source := buildHandlerTestMeta(1)
			source.Version.DataVersion = a.IntoProto()
			old := promoteHandoffView(t, h, source)
			target := buildHandlerTestMeta(2)
			target.Version.DataVersion = tc.data.IntoProto()
			target.MinimumHandoffDataVersion = tc.min
			current := promoteHandoffView(t, h, target)
			shard := current.View.ShardID()
			if tc.eligible {
				require.NotNil(t, current.handoff)
				require.Equal(t, old.View.QueryViewKey().QueryViewVersion, current.handoff.source)
			} else {
				require.Nil(t, current.handoff)
			}
			patch := mockey.Mock(rand.Float64).Return(.99).Build()
			defer patch.UnPatch()
			for _, bypass := range []bool{false, true} {
				lease, err := h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard, nil, PlanningOptions{BypassHandoff: bypass})
				require.NoError(t, err)
				want := current
				if tc.eligible && !bypass {
					want = old
				}
				require.Equal(t, want.View.QueryViewKey().QueryViewVersion, lease.Version)
				lease.Release()
			}
			// A replacement with a legacy bound may share the target's exact data
			// version, but must discard an inherited source below its own bound.
			replacement := buildHandlerTestMeta(3)
			replacement.Version.DataVersion = tc.data.IntoProto()
			next := promoteHandoffView(t, h, replacement)
			require.NotNil(t, next.handoff)
			if tc.data != a {
				require.Equal(t, current.View.QueryViewKey().QueryViewVersion, next.handoff.source)
			}
		})
	}
}

func TestHandoffRecoveryDataVisibility(t *testing.T) {
	for _, tc := range []struct {
		name      string
		data, min qviews.DataVersion
		allowOld  bool
	}{
		{"import", qviews.DataVersion{StreamingVersion: 7, CompactVersion: 1}, qviews.DataVersion{StreamingVersion: 7, CompactVersion: 1}, false},
		{"flush", qviews.DataVersion{StreamingVersion: 8}, qviews.DataVersion{StreamingVersion: 1}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old, newest := buildHandlerTestMeta(1), buildHandlerTestMeta(2)
			old.Version.DataVersion = &viewpb.DataVersion{StreamingVersion: 7}
			newest.Version.DataVersion = tc.data.IntoProto()
			newest.MinimumHandoffDataVersion = tc.min.IntoProto()
			old.State, newest.State = viewpb.QueryViewState_QueryViewStateUp, viewpb.QueryViewState_QueryViewStateUp
			resources := newMockResourceManager()
			views := []*viewpb.QueryViewOfShard{{Meta: old, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}, {Meta: newest, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}}
			h := recoverSNQueryViewHandler(t.Context(), testPChannel, newMockCatalog(), resources, views)
			shard := h.shards[qviews.NewShardIDFromQVMeta(old)]
			oldResource, ok := resources.getAcquired(qviews.NewQueryViewAtWorkNodeFromProto(views[0]).QueryViewKey())
			require.True(t, ok)
			oldResource.OnReady()
			for _, bypass := range []bool{false, true} {
				candidate, err := h.InspectCandidate(t.Context(), shard.shardID, candidate.RouteRequest{BypassHandoff: bypass})
				require.NoError(t, err)
				if tc.allowOld {
					require.Equal(t, qviews.FromProtoQueryViewVersion(old.Version), *candidate.Target)
					lease, err := h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard.shardID, nil, PlanningOptions{BypassHandoff: bypass})
					require.NoError(t, err)
					require.Equal(t, *candidate.Target, lease.Version)
					lease.Release()
				} else {
					require.NotNil(t, candidate.Changed)
					require.True(t, candidate.Recovering)
					require.Nil(t, candidate.Target)
				}
			}
			target, ok := resources.getAcquired(qviews.NewQueryViewAtWorkNodeFromProto(views[1]).QueryViewKey())
			require.True(t, ok)
			target.OnReady()
			lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
			require.NoError(t, err)
			require.Equal(t, qviews.FromProtoQueryViewVersion(newest.Version), lease.Version)
			lease.Release()
		})
	}
}

func TestFenceCommittedUpViewsAndNonEquivalentReplacement(t *testing.T) {
	ctx := t.Context()
	resources := newMockResourceManager()
	h := recoverSNQueryViewHandler(ctx, testPChannel, newMockCatalog(), resources, nil)

	// Empty and invalid inputs are no-ops.
	h.FenceCommittedUpViews(nil)
	h.FenceCommittedUpViews([]*viewpb.QueryViewOfShard{{}})
	require.False(t, h.IsNonEquivalentReplacement(nil))
	require.False(t, h.IsNonEquivalentReplacement(&viewpb.QueryViewOfShard{}))

	v1Meta := buildHandlerTestMeta(1)
	v1Meta.Version.DataVersion = &viewpb.DataVersion{StreamingVersion: 7}
	v1Meta.State = viewpb.QueryViewState_QueryViewStatePreparing
	v1View := &viewpb.QueryViewOfShard{Meta: v1Meta, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}
	// First load with no existing Up view is not a non-equivalent replacement.
	require.False(t, h.IsNonEquivalentReplacement(v1View))

	v1Key := qviews.NewQueryViewAtWorkNodeFromProto(v1View).QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v1View)}})
	acq1, ok := resources.getAcquired(v1Key)
	require.True(t, ok)
	acq1.OnReady()
	v1Up := proto.CloneOf(v1View)
	v1Up.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v1Up)}})

	// Equivalent Flush replacement vs non-equivalent changes (minDV, schema, loadInfo).
	flushMeta := buildHandlerTestMeta(2)
	flushMeta.Version.DataVersion = &viewpb.DataVersion{StreamingVersion: 8}
	flushMeta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 7}
	require.False(t, h.IsNonEquivalentReplacement(&viewpb.QueryViewOfShard{Meta: flushMeta}))

	truncMeta := buildHandlerTestMeta(2)
	truncMeta.Version.DataVersion = &viewpb.DataVersion{StreamingVersion: 8}
	truncMeta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 8}
	require.True(t, h.IsNonEquivalentReplacement(&viewpb.QueryViewOfShard{Meta: truncMeta}))

	schemaMeta := proto.CloneOf(flushMeta)
	schemaMeta.SchemaVersion++
	require.True(t, h.IsNonEquivalentReplacement(&viewpb.QueryViewOfShard{Meta: schemaMeta}))

	loadMeta := proto.CloneOf(flushMeta)
	loadMeta.LoadInfoVersion++
	require.True(t, h.IsNonEquivalentReplacement(&viewpb.QueryViewOfShard{Meta: loadMeta}))

	// Replayed same/older version is not a replacement.
	require.False(t, h.IsNonEquivalentReplacement(v1Up))

	// Warm promotion: V2 enters Preparing and is fenced as durably Up.
	truncMeta.State = viewpb.QueryViewState_QueryViewStatePreparing
	v2View := &viewpb.QueryViewOfShard{Meta: truncMeta, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}
	v2Key := qviews.NewQueryViewAtWorkNodeFromProto(v2View).QueryViewKey()
	h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v2View)}})
	h.FenceCommittedUpViews([]*viewpb.QueryViewOfShard{v1Up, v2View, {}})

	cand, err := h.InspectCandidate(ctx, v1Key.ShardID, candidate.RouteRequest{})
	require.NoError(t, err)
	require.Nil(t, cand.Target)
	require.NotNil(t, cand.Changed)
	require.True(t, cand.Recovering)

	// Exact-version snapshot acquisition on a Preparing view still fails immediately
	// without blocking callers (only UpRecovering blocks exact-version acquisition).
	_, err = h.AcquireUpView(ctx, v2Key.ShardID, v2Key.QueryViewVersion)
	require.Error(t, err)

	// If V2 becomes Unrecoverable, V1 stays fenced out rather than serving stale data.
	acq2, ok := resources.getAcquired(v2Key)
	require.True(t, ok)
	acq2.OnUnrecoverable()
	cand, err = h.InspectCandidate(ctx, v1Key.ShardID, candidate.RouteRequest{})
	require.NoError(t, err)
	require.Nil(t, cand.Target)
	require.False(t, cand.Recovering)
	_, err = h.AcquireLatestUpView(ctx, v1Key.ShardID)
	require.Error(t, err)
}

func TestMirroringLinearRoundRobin(t *testing.T) {
	for _, tc := range []struct {
		ratio  float64
		period int
		hits   []int
	}{
		{.3, 10, []int{1, 5, 8}},
		{.75, 4, []int{1, 3, 4}},
		{1, 1, []int{1}},
	} {
		w := linearHandoff{mirrorRatio: tc.ratio}
		for n := range 10000 {
			if w.nextMirror() != slices.Contains(tc.hits, n%tc.period+1) {
				t.Fatalf("unexpected mirror decision at plan %d for ratio %g", n+1, tc.ratio)
			}
		}
	}
}

func TestMirroringLinearConcurrentPlanning(t *testing.T) {
	useLinearHandoff(t)
	require.NoError(t, paramtable.Get().Save(paramtable.Get().QueryViewCfg.HandoffPolicy.Key, "mirroringLinear"))
	h, shard, old, _, _ := leasedUpView(t, time.Minute)
	schema := old.sm.meta.GetSchemaVersion()
	addHandoffView(t, h, 2, schema, old.sm.meta.GetLoadInfoVersion())
	var wg sync.WaitGroup
	var hits atomic.Int32
	for range 201 {
		wg.Go(func() {
			lease, err := h.AcquireUpViewAtSchema(t.Context(), shard.shardID, schema)
			if err != nil {
				t.Error(err)
				return
			}
			if lease.Mirror != nil {
				hits.Add(1)
			}
			lease.Release()
		})
	}
	wg.Wait()
	require.EqualValues(t, 3, hits.Load())
}

func TestMirroringLinearPlanning(t *testing.T) {
	useLinearHandoff(t)
	cfg := &paramtable.Get().QueryViewCfg
	require.NoError(t, paramtable.Get().Save(cfg.HandoffPolicy.Key, string(paramtable.HandoffPolicyMirroringLinear)))
	h, shard, old, _, _ := leasedUpView(t, time.Minute)
	schema, load := old.sm.meta.GetSchemaVersion(), old.sm.meta.GetLoadInfoVersion()
	target := addHandoffView(t, h, 2, schema, load)
	var sample float64
	patch := mockey.Mock(rand.Float64).IncludeCurrentGoRoutine().To(func() float64 { return sample }).Build()
	defer patch.UnPatch()
	acquire := func(opts PlanningOptions) *QueryViewLease {
		t.Helper()
		lease, err := h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard.shardID, &schema, opts)
		require.NoError(t, err)
		return lease
	}
	t.Run("primary only", func(t *testing.T) {
		lease, err := h.AcquireUpViewForPlanning(t.Context(), time.Time{}, time.Time{}, shard.shardID, &schema, PlanningOptions{PrimaryOnly: true})
		require.NoError(t, err)
		defer lease.Release()
		require.EqualValues(t, 1, lease.Version.QueryVersion)
		require.Nil(t, lease.Mirror)
		require.EqualValues(t, 1, old.queryRefs)
		require.Zero(t, target.queryRefs)
		require.True(t, target.leaseExpireAt.IsZero())
	})
	t.Run("bypass exposes the source without sampling", func(t *testing.T) {
		candidate, err := h.InspectCandidate(t.Context(), shard.shardID, candidate.RouteRequest{SchemaVersion: &schema, BypassHandoff: true})
		require.NoError(t, err)
		require.NotNil(t, candidate.HandoffSource)
		require.Equal(t, old.View.QueryViewKey().QueryViewVersion, *candidate.HandoffSource)
		require.NotNil(t, candidate.AdvanceMirror)
		require.Zero(t, target.handoff.mirrorOrdinal)
	})
	t.Run("excluded mirror does not consume the first sample", func(t *testing.T) {
		exclusions := qviews.NewQueryRoutingExclusions(shard.shardID.VChannel, &viewpb.QueryRoutingConstraints{
			ExcludedQueryViews: []*viewpb.QueryViewIdentity{{ReplicaId: shard.shardID.ReplicaID, Version: target.View.QueryViewKey().QueryViewVersion.IntoProto()}},
		})
		lease, err := h.AcquireUpViewForRouting(t.Context(), shard.shardID.VChannel, &schema, PlanningOptions{}, exclusions, nil)
		require.NoError(t, err)
		defer lease.Release()
		require.EqualValues(t, 1, lease.Version.QueryVersion)
		require.Nil(t, lease.Mirror)
		require.Zero(t, target.queryRefs)
		require.True(t, target.leaseExpireAt.IsZero())
	})
	t.Run("target only preserves the first mirror sample", func(t *testing.T) {
		candidate, err := h.InspectCandidate(t.Context(), shard.shardID, candidate.RouteRequest{SchemaVersion: &schema, TargetOnly: true})
		require.NoError(t, err)
		require.Nil(t, candidate.HandoffSource)
		require.Zero(t, candidate.TargetWeight)
		require.Nil(t, candidate.AdvanceMirror)
		lease := acquire(PlanningOptions{TargetOnly: true})
		defer lease.Release()
		require.Equal(t, target.View.QueryViewKey().QueryViewVersion, lease.Version)
		require.Nil(t, lease.Mirror)
		require.Zero(t, target.handoff.mirrorOrdinal)
	})
	bypass := PlanningOptions{BypassHandoff: true}
	lease := acquire(bypass)
	require.EqualValues(t, 2, lease.Version.QueryVersion)
	require.Nil(t, lease.Mirror)
	lease.Release()
	explicit, err := h.AcquireUpView(t.Context(), shard.shardID, target.View.QueryViewKey().QueryViewVersion)
	require.NoError(t, err)
	explicit.Release()
	lease = acquire(PlanningOptions{})
	require.EqualValues(t, 1, lease.Version.QueryVersion)
	require.NotNil(t, lease.Mirror)
	require.EqualValues(t, 2, lease.Mirror.Version.QueryVersion)
	require.EqualValues(t, 1, old.queryRefs)
	require.EqualValues(t, 1, target.queryRefs)
	lease.Release()
	lease.Release()
	lease.Mirror.Release()
	require.Zero(t, old.queryRefs)
	require.Zero(t, target.queryRefs)
	for i := 2; i <= 201; i++ {
		if i == 101 {
			lease = acquire(PlanningOptions{PrimaryOnly: true})
			require.EqualValues(t, 1, lease.Version.QueryVersion)
			require.Nil(t, lease.Mirror)
			lease.Release()
			acquire(bypass).Release()
		}
		lease = acquire(PlanningOptions{})
		require.EqualValues(t, 1, lease.Version.QueryVersion)
		require.Equal(t, i == 101 || i == 201, lease.Mirror != nil, "plan %d", i)
		lease.Release()
	}
	for _, elapsed := range []time.Duration{time.Second, 45 * time.Second} {
		started := time.Now().Add(-elapsed)
		target.handoff.started = started
		previous := target
		duration := previous.handoff.totalDuration()
		target = addHandoffView(t, h, previous.View.QueryViewKey().QueryViewVersion.QueryVersion+1, schema, load)
		require.Nil(t, previous.handoff)
		require.Equal(t, started, target.handoff.started)
		require.Equal(t, duration, target.handoff.totalDuration())
		require.Equal(t, old.View.QueryViewKey().QueryViewVersion, target.handoff.source)
		if elapsed < target.handoff.mirrorDuration {
			lease = acquire(PlanningOptions{})
			require.NotNil(t, lease.Mirror)
			require.Equal(t, target.View.QueryViewKey().QueryViewVersion, lease.Mirror.Version)
			lease.Release()
		}
	}
	require.Zero(t, patch.MockTimes(), "mirroring must not sample rand.Float64")
	require.InDelta(t, .55, target.handoff.targetWeight(target.handoff.started.Add(45*time.Second)), 1e-12)
	for _, opts := range []PlanningOptions{{}, {PrimaryOnly: true}} {
		for _, v := range []float64{.5, .6} {
			sample = v
			lease = acquire(opts)
			require.Nil(t, lease.Mirror)
			require.Equal(t, sample < .55, lease.Version == target.View.QueryViewKey().QueryViewVersion)
			lease.Release()
		}
	}
	require.Equal(t, 4, patch.MockTimes())
	previous := target
	previous.handoff.started = time.Now().Add(-time.Minute)
	target = addHandoffView(t, h, 5, schema, load)
	require.Nil(t, previous.handoff)
	require.Equal(t, previous.View.QueryViewKey().QueryViewVersion, target.handoff.source)
	target.handoff.started = time.Now().Add(-time.Minute)
	lease = acquire(PlanningOptions{})
	require.Nil(t, lease.Mirror)
	require.EqualValues(t, 5, lease.Version.QueryVersion)
	require.Nil(t, target.handoff)
	lease.Release()
}

func TestMirroringLinearConfigTransitions(t *testing.T) {
	for _, tc := range []struct {
		name, mirrorDuration, ratio, linearDuration, hot string
		window, dual                                     bool
	}{
		{"mirror only", "30s", "1", "-1s", "", true, true},
		{"negative mirror duration", "-1s", "1", "30s", "", true, false},
		{"zero ratio", "30s", "0", "30s", "", true, false},
		{"both disabled", "30s", "0", "0s", "", false, false},
		{"bad ratio", "30s", "0.1x", "30s", "", false, false},
		{"switch to linear", "30s", "1", "30s", "linear", true, false},
		{"switch to immediate", "30s", "1", "30s", "immediate", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useLinearHandoff(t)
			cfg := &paramtable.Get().QueryViewCfg
			for key, value := range map[string]string{
				cfg.HandoffPolicy.Key:                     "mirroringLinear",
				cfg.MirroringLinearMirrorDuration.Key:     tc.mirrorDuration,
				cfg.MirroringLinearMirrorRatio.Key:        tc.ratio,
				cfg.MirroringLinearLinearDuration.Key:     tc.linearDuration,
				cfg.MirroringLinearLinearInitialRatio.Key: "0.25",
				// Changing linear.* must not affect mirroringLinear.
				cfg.LinearHandoffDuration.Key:     "0s",
				cfg.LinearHandoffInitialRatio.Key: "0.9",
			} {
				require.NoError(t, paramtable.Get().Save(key, value))
				t.Cleanup(func() { paramtable.Get().Reset(key) })
			}
			h, shard, a, _, _ := leasedUpView(t, time.Minute)
			target := addHandoffView(t, h, 2, a.sm.meta.GetSchemaVersion(), a.sm.meta.GetLoadInfoVersion())
			if tc.window {
				require.NotNil(t, target.handoff)
				require.InDelta(t, .25, target.handoff.initial, 1e-12)
			}
			if tc.hot != "" {
				require.NoError(t, paramtable.Get().Save(cfg.HandoffPolicy.Key, tc.hot))
			}
			lease, err := h.AcquireLatestUpView(t.Context(), shard.shardID)
			require.NoError(t, err)
			require.Equal(t, tc.window, target.handoff != nil)
			require.Equal(t, tc.dual, lease.Mirror != nil)
			lease.Release()
			if tc.hot == "linear" {
				require.Zero(t, target.handoff.mirrorDuration)
				require.NoError(t, paramtable.Get().Save(cfg.HandoffPolicy.Key, "mirroringLinear"))
				lease, err = h.AcquireLatestUpView(t.Context(), shard.shardID)
				require.NoError(t, err)
				require.Nil(t, lease.Mirror)
				lease.Release()
			}
		})
	}
}

func TestRetiringUpRejectsActivation(t *testing.T) {
	for _, preempt := range []bool{false, true} {
		h := recoverSNQueryViewHandler(t.Context(), testPChannel, nil, newMockResourceManager(), nil)
		h.leaseDuration = 0
		if preempt {
			h.leaseDuration = time.Hour
		}
		entry := addHandoffView(t, h, 1, 0, 0)
		key := entry.View.QueryViewKey()
		lease, err := h.AcquireLatestUpView(t.Context(), key.ShardID)
		require.NoError(t, err)
		down := entry.View.IntoProto()
		down.Meta.State = viewpb.QueryViewState_QueryViewStateDown
		down.Meta.Control = &viewpb.QueryViewControl{PreemptServingLease: preempt}
		var drain, stale reportCollector
		h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(down), OnReport: drain.onReport}})
		for _, state := range []viewpb.QueryViewState{viewpb.QueryViewState_QueryViewStatePreparing, viewpb.QueryViewState_QueryViewStateUp} {
			h.ApplyViews([]handler.ApplyView{{View: newSNViewWithState(1, state), OnReport: stale.onReport}})
			require.Equal(t, qviews.QueryViewStateDown, stale.last().State())
			require.True(t, entry.pendingDown)
			require.Equal(t, qviews.QueryViewStateUp, entry.sm.State())
			require.Equal(t, 1, entry.queryRefs)
			lease.Renew()
			if preempt {
				require.True(t, entry.leaseDisabled)
				require.True(t, entry.leaseExpireAt.IsZero())
				_, err = h.AcquireUpView(t.Context(), key.ShardID, key.QueryViewVersion)
				require.Error(t, err)
			}
		}
		require.Zero(t, drain.count())
		lease.Release()
		require.Equal(t, qviews.QueryViewStateDown, entry.sm.State())
		require.Equal(t, qviews.QueryViewStateDown, drain.last().State())
		require.Equal(t, 2, stale.count())
	}
}

func TestCommittedFenceSurvivesLocalTeardown(t *testing.T) {
	for _, tc := range []struct {
		name     string
		minimum  int64
		load     uint64
		allowOld bool
	}{{"truncate", 2, 1, false}, {"load", 1, 2, false}, {"flush", 1, 1, true}} {
		t.Run(tc.name, func(t *testing.T) {
			res := newMockResourceManager()
			h := recoverSNQueryViewHandler(t.Context(), testPChannel, nil, res, nil)
			h.leaseDuration = 0
			old := addHandoffView(t, h, 1, 0, 1)
			meta := buildHandlerTestMeta(2)
			meta.LoadInfoVersion = tc.load
			meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: tc.minimum}
			current := promoteHandoffView(t, h, meta)
			key := current.View.QueryViewKey()
			shard := h.shards[key.ShardID]
			committed := current.View.IntoProto()
			apply := func(state viewpb.QueryViewState) {
				v := proto.CloneOf(committed)
				v.Meta.State = state
				h.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(v)}})
			}
			check := func() {
				t.Helper()
				cand, err := h.InspectCandidate(t.Context(), key.ShardID, candidate.RouteRequest{SchemaVersion: &meta.SchemaVersion})
				require.NoError(t, err)
				if tc.allowOld {
					require.NotNil(t, cand.Target)
					require.Equal(t, old.View.Version(), *cand.Target)
					lease, err := h.AcquireUpViewAtSchema(t.Context(), key.ShardID, meta.SchemaVersion)
					require.NoError(t, err)
					require.Equal(t, old.View.Version(), lease.Version)
					lease.Release()
				} else {
					require.Nil(t, cand.Target)
					require.NotNil(t, cand.Changed)
					require.True(t, cand.Recovering)
				}
			}
			apply(viewpb.QueryViewState_QueryViewStateDown)
			h.FenceCommittedUpViews([]*viewpb.QueryViewOfShard{committed})
			check()
			apply(viewpb.QueryViewState_QueryViewStateDropped)
			check()
			res.invokeReleaseCallback(key)
			require.NotContains(t, shard.views, key.QueryViewVersion)
			check()
			apply(viewpb.QueryViewState_QueryViewStatePreparing)
			check()
			acq, ok := res.getAcquired(key)
			require.True(t, ok)
			acq.OnReady()
			check()
			apply(viewpb.QueryViewState_QueryViewStateUp)
			require.Empty(t, shard.committedUpFences)
			lease, err := h.AcquireUpView(t.Context(), key.ShardID, key.QueryViewVersion)
			require.NoError(t, err)
			lease.Release()
		})
	}
}

func TestCommittedFenceOnlyShard(t *testing.T) {
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, nil, newMockResourceManager(), nil)
	view := newPreparingSNView(1)
	key := view.QueryViewKey()
	fence := []*viewpb.QueryViewOfShard{view.IntoProto()}
	h.FenceCommittedUpViews(fence)
	nextView := newPreparingSNView(2).IntoProto()
	require.True(t, h.IsNonEquivalentReplacement(nextView))
	cand, err := h.InspectCandidate(t.Context(), key.ShardID, candidate.RouteRequest{})
	require.NoError(t, err)
	require.Nil(t, cand.Target)
	require.True(t, cand.Recovering)
	h.ClearCommittedUpFence(key)
	require.Empty(t, h.shards)
	select {
	case <-cand.Changed:
	default:
		t.Fatal("clear did not wake planning")
	}
	h.FenceCommittedUpViews(fence)
	shard := h.shards[key.ShardID]
	h.CloseForHandoff()
	require.Empty(t, shard.committedUpFences)
	require.Empty(t, h.shards)
	h.FenceCommittedUpViews(fence)
	require.Empty(t, h.shards)
}

func TestCommittedFenceExcludesOlderHandoffSource(t *testing.T) {
	useLinearHandoff(t)
	h := recoverSNQueryViewHandler(t.Context(), testPChannel, nil, newMockResourceManager(), nil)
	addHandoffView(t, h, 1, 0, 1)
	current := addHandoffView(t, h, 2, 0, 1)
	require.NotNil(t, current.handoff)
	defer mockey.Mock(rand.Float64).Return(.99).Build().UnPatch()
	next := newPreparingSNView(3).IntoProto()
	next.Meta.LoadInfoVersion = 1
	next.Meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 2}
	h.FenceCommittedUpViews([]*viewpb.QueryViewOfShard{next})
	lease, err := h.AcquireLatestUpView(t.Context(), current.View.ShardID())
	require.NoError(t, err)
	require.Equal(t, current.View.Version(), lease.Version)
	require.Nil(t, lease.Mirror)
	lease.Release()
}
