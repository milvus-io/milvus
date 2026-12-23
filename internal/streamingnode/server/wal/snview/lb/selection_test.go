package lb_test

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/lb"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const channel = "p_1v0"

// Drive the real store synchronously. Tests decide when each resource becomes
// ready after ApplyViews has returned and released the shard lock.
type resources map[qviews.QueryViewKey]snview.AcquireResource

func (r resources) Acquire(req snview.AcquireResource) { r[req.Key] = req }
func (r resources) Release(req snview.ReleaseResource) {
	delete(r, req.Key)
	go req.OnDropped()
}

type fixture struct {
	*snview.SNQueryViewHandler
	resources resources
	route     lb.RouteRequest
}

func view(replica, version int64, state viewpb.QueryViewState) *viewpb.QueryViewOfShard {
	return &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1, ReplicaId: replica, Vchannel: channel, State: state,
			SchemaVersion: 7, LoadInfoVersion: 3,
			Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: version},
		},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}
}

func newFixture(t *testing.T, recovering ...*viewpb.QueryViewOfShard) *fixture {
	r := make(resources)
	h := snview.RecoverPChannelSNQueryViewHandler(t.Context(), "p", nil, r, recovering)
	schema := int32(7)
	return &fixture{h, r, lb.RouteRequest{VChannel: channel, SchemaVersion: &schema}}
}

func (f *fixture) prepare(replica, version int64) func() {
	v := view(replica, version, viewpb.QueryViewState_QueryViewStatePreparing)
	preparing := qviews.NewQueryViewAtWorkNodeFromProto(v)
	f.ApplyViews([]handler.ApplyView{{View: preparing}})
	return func() {
		f.resources[preparing.QueryViewKey()].OnReady()
		f.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view(replica, version, viewpb.QueryViewState_QueryViewStateUp))}})
	}
}

func (f *fixture) publish(replica, version int64) {
	ready := f.prepare(replica, version)
	ready()
}

func admit(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
	return &viewpb.GetQueryPlanResponse{Primary: &viewpb.PlannedQuery{Plan: &viewpb.QueryPlan{
		ShardId: qviews.NewShardIDFromQVMeta(lease.Meta).IntoProto(),
		Version: lease.Version.IntoProto(),
	}}}, nil
}

func exclude(replica, version int64) *qviews.QueryRoutingExclusions {
	return qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{
		ExcludedQueryViews: []*viewpb.QueryViewIdentity{{ReplicaId: replica, Version: view(replica, version, 0).Meta.Version}},
	})
}

type reversePolicy struct{}

func (reversePolicy) Order(_ lb.RouteRequest, candidates lb.Candidates) []qviews.ShardID {
	slices.Reverse(candidates.Shards)
	return candidates.Shards
}

func TestReplicaPolicyAndAlternatives(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	router := lb.New(f, nil)
	check := func(replica int64, alternative bool) {
		t.Helper()
		resp, other, err := router.Select(t.Context(), f.route, admit)
		require.NoError(t, err)
		require.Equal(t, replica, resp.Primary.Plan.ShardId.ReplicaId)
		require.Equal(t, alternative, other)
	}
	check(1, false)
	f.publish(2, 1)
	for _, replica := range []int64{2, 1, 2, 1} {
		check(replica, true)
	}
	f.route.Exclusions = exclude(2, 1)
	check(1, false)
	f.route.Exclusions = nil
	f.route.ShardID = &qviews.ShardID{ReplicaID: 1, VChannel: channel}
	check(1, false)
	f.route.ShardID = nil
	router = lb.New(f, reversePolicy{})
	check(2, true)
	router = lb.New(f, nil)
	check(1, true) // explicit lookup and custom policy did not advance rotation
}

func TestConcurrentRotation(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	for _, replica := range []int64{1, 2, 3} {
		f.publish(replica, 1)
	}
	router := lb.New(f, nil)
	results := make(chan int64, 30)
	for range cap(results) {
		go func() {
			resp, _, err := router.Select(t.Context(), f.route, admit)
			if err != nil {
				t.Error(err)
			}
			results <- resp.GetPrimary().GetPlan().GetShardId().GetReplicaId()
		}()
	}
	counts := make(map[int64]int)
	for range cap(results) {
		counts[<-results]++
	}
	require.Equal(t, map[int64]int{1: 10, 2: 10, 3: 10}, counts)
}

func TestReplicaExclusionsAndAlternatives(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	f.publish(2, 1)
	router := lb.New(f, nil)
	f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{1}})
	resp, other, err := router.Select(t.Context(), f.route, admit)
	require.NoError(t, err)
	require.EqualValues(t, 2, resp.Primary.Plan.ShardId.ReplicaId)
	require.False(t, other)
	_, _, err = router.Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
		require.EqualValues(t, 2, lease.Meta.ReplicaId)
		return nil, viewerror.NewAllCandidatesExcluded()
	})
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	f.publish(3, 1)
	resp, other, err = router.Select(t.Context(), f.route, admit)
	require.NoError(t, err)
	require.NotEqualValues(t, 1, resp.Primary.Plan.ShardId.ReplicaId)
	require.True(t, other)
	f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{1, 2, 3}})
	_, other, err = router.Select(t.Context(), f.route, admit)
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	require.False(t, other)
}

func TestAlternativeRequiresMatchingSchema(t *testing.T) {
	paramtable.Init()
	newer := view(2, 1, viewpb.QueryViewState_QueryViewStateUp)
	newer.Meta.SchemaVersion++
	f := newFixture(t, newer)
	f.resources[qviews.NewQueryViewAtWorkNodeFromProto(newer).QueryViewKey()].OnReady()
	f.publish(1, 1)
	router := lb.New(f, nil)
	resp, other, err := router.Select(t.Context(), f.route, admit)
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.Primary.Plan.ShardId.ReplicaId)
	require.False(t, other)

	// Shutdown during an admitted plan cannot invalidate its success.
	resp, other, err = router.Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
		f.StopQueryAcquisition()
		return admit(lease)
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.Primary.Plan.ShardId.ReplicaId)
	require.False(t, other)
}

func TestHandoff(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	f.publish(1, 2)
	router := lb.New(f, nil)
	var sample float64
	random := mockey.Mock(rand.Float64).IncludeCurrentGoRoutine().To(func() float64 { return sample }).Build()
	defer random.UnPatch()
	for _, tc := range []struct {
		name    string
		sample  float64
		bypass  bool
		exclude int64
		want    int64
	}{
		{"source", .99, false, 0, 1},
		{"target", 0, false, 0, 2},
		{"bypass", .99, true, 0, 2},
		{"source excluded", .99, false, 1, 2},
		{"selected target excluded", 0, false, 2, 1},
		{"bypassed target excluded", .99, true, 2, 1},
		{"window remains active", .99, false, 0, 1},
	} {
		sample = tc.sample
		f.route.BypassHandoff = tc.bypass
		f.route.Exclusions = nil
		if tc.exclude != 0 {
			f.route.Exclusions = exclude(1, tc.exclude)
		}
		resp, other, err := router.Select(t.Context(), f.route, admit)
		require.False(t, other, tc.name)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, resp.Primary.Plan.Version.QueryVersion, tc.name)
	}
	require.Equal(t, 3, random.Times())
}

func TestHandoffAdmission(t *testing.T) {
	paramtable.Init()
	key := paramtable.Get().QueryViewCfg.HandoffPolicy.Key
	old := paramtable.Get().GetWithDefault(key, "")
	require.NoError(t, paramtable.Get().Save(key, string(paramtable.HandoffPolicyMirroringLinear)))
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(key, old)) })

	for _, tc := range []struct {
		name                string
		bypass, nextReplica bool
		reject              []int64
		want                []int64
	}{
		{"zero weight source rejected", false, true, []int64{11}, []int64{11, 12}},
		{"bypass target rejected", true, false, []int64{12}, []int64{12, 11}},
		{"both rejected", false, false, []int64{11, 12}, []int64{11, 12}},
		{"next replica", true, true, []int64{11, 12}, []int64{12, 11, 21}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.publish(1, 1)
			f.publish(1, 2)
			if tc.nextReplica {
				f.publish(2, 1)
			}
			f.route.BypassHandoff = tc.bypass
			f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: tc.reject})
			var attempts []int64
			resp, other, err := lb.New(f, nil).Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
				node := lease.Meta.ReplicaId*10 + lease.Version.QueryVersion
				attempts = append(attempts, node)
				if tc.bypass || len(attempts) > 1 {
					require.Nil(t, lease.Mirror)
				} else {
					require.NotNil(t, lease.Mirror)
				}
				if f.route.Exclusions.ExcludesNode(node) {
					return nil, viewerror.NewAllCandidatesExcluded()
				}
				return admit(lease)
			})
			require.Equal(t, tc.want, attempts)
			if tc.name == "both rejected" {
				require.Nil(t, resp)
				require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.nextReplica && resp.Primary.Plan.ShardId.ReplicaId == 1, other)
			}
		})
	}
	f := newFixture(t)
	f.publish(1, 1)
	f.publish(2, 1)
	f.publish(2, 2)
	f.route.Exclusions = exclude(2, 2)
	_, other, err := lb.New(f, nil).Select(t.Context(), f.route, admit)
	require.NoError(t, err)
	require.True(t, other, "the second replica can serve through its handoff source")
	f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{
		ExcludedQueryViews: []*viewpb.QueryViewIdentity{
			{ReplicaId: 2, Version: view(2, 1, 0).Meta.Version},
			{ReplicaId: 2, Version: view(2, 2, 0).Meta.Version},
		},
	})
	_, other, err = lb.New(f, nil).Select(t.Context(), f.route, admit)
	require.NoError(t, err)
	require.False(t, other)
}

func TestTargetOnlyHandoffExclusions(t *testing.T) {
	paramtable.Init()
	// Exercise the LB independently of the store's own TargetOnly filtering.
	source := qviews.FromProtoQueryViewVersion(view(1, 1, 0).Meta.Version)
	target := qviews.FromProtoQueryViewVersion(view(1, 2, 0).Meta.Version)
	for _, tc := range []struct {
		name     string
		reject   bool
		replicas int64
		want     []int64
	}{
		{"excluded", false, 1, nil},
		{"rejected", true, 1, []int64{1}},
		{"excluded with another target", false, 2, []int64{2}},
		{"rejected with another target", true, 2, []int64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			for id := int64(1); id <= tc.replicas; id++ {
				f.publish(id, 1)
				f.publish(id, 2)
			}
			defer mockey.Mock((*snview.SNQueryViewHandler).InspectCandidate).To(func(_ *snview.SNQueryViewHandler, _ context.Context, id qviews.ShardID, req lb.RouteRequest) (lb.Candidate, error) {
				require.True(t, req.TargetOnly)
				return lb.Candidate{ShardID: id, Target: &target, HandoffSource: &source}, nil
			}).Build().UnPatch()
			f.route.TargetOnly = true
			if tc.reject {
				f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}})
			} else {
				f.route.Exclusions = exclude(1, 2)
			}
			var attempts []int64
			resp, other, err := lb.New(f, nil).Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
				require.Equal(t, target, lease.Version)
				attempts = append(attempts, lease.Meta.ReplicaId)
				if f.route.Exclusions.ExcludesNode(lease.Meta.ReplicaId + 10) {
					return nil, viewerror.NewAllCandidatesExcluded()
				}
				return admit(lease)
			})
			require.Equal(t, tc.want, attempts)
			require.False(t, other, "a healthy source alone is not an alternative")
			if tc.replicas == 1 {
				require.Nil(t, resp)
				require.Error(t, err)
				require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
			} else {
				require.NoError(t, err)
				require.EqualValues(t, 2, resp.Primary.Plan.ShardId.ReplicaId)
			}
		})
	}
}

func TestWorkerRejectionReleasesBeforeRetry(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	f.publish(2, 1)
	f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{11}})
	var attempts []int64
	var down bool
	resp, other, err := lb.New(f, nil).Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
		id := lease.Meta.ReplicaId
		attempts = append(attempts, id)
		if id == 1 {
			// A normal Down must wait for the active reference, then complete
			// immediately on rejection because the pin did not renew.
			f.ApplyViews([]handler.ApplyView{{
				View:     qviews.NewQueryViewAtWorkNodeFromProto(view(1, 1, viewpb.QueryViewState_QueryViewStateDown)),
				OnReport: func(report qviews.QueryViewAtWorkNode) { down = report.State() == qviews.QueryViewStateDown },
			}})
			require.False(t, down)
			return nil, viewerror.NewAllCandidatesExcluded()
		}
		require.True(t, down)
		lease.Renew()
		return admit(lease)
	})
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, attempts)
	require.EqualValues(t, 2, resp.Primary.Plan.ShardId.ReplicaId)
	require.False(t, other)
}

func TestAdmissionErrorAndExhaustion(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	f.publish(2, 1)
	router := lb.New(f, nil)
	var attempts []int64
	reject := func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
		attempts = append(attempts, lease.Meta.ReplicaId)
		return nil, viewerror.NewAllCandidatesExcluded()
	}
	_, _, err := router.Select(t.Context(), f.route, reject)
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
	require.Equal(t, []int64{1, 2}, attempts)
	failure := viewerror.NewViewInvalidated("planning failed after pin")
	_, _, err = router.Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
		attempts = append(attempts, lease.Meta.ReplicaId)
		return nil, failure
	})
	require.ErrorIs(t, err, failure)
	require.Len(t, attempts, 3)
}

func TestRetirementBetweenInspectionAndPin(t *testing.T) {
	paramtable.Init()
	for _, code := range []string{"invalidated", "not found", "shutdown"} {
		t.Run(code, func(t *testing.T) {
			f := newFixture(t)
			f.publish(1, 1)
			// Pause the first pin until a concurrent state change is visible.
			entered, resume := make(chan struct{}), make(chan struct{})
			var original func(*snview.SNQueryViewHandler, context.Context, qviews.ShardID, qviews.QueryViewVersion, bool) (*snview.QueryViewLease, error)
			patch := mockey.Mock((*snview.SNQueryViewHandler).PinView).Origin(&original).To(func(h *snview.SNQueryViewHandler, ctx context.Context, id qviews.ShardID, v qviews.QueryViewVersion, renew bool) (*snview.QueryViewLease, error) {
				if v.QueryVersion == 1 {
					close(entered)
					<-resume
				}
				return original(h, ctx, id, v, renew)
			}).Build()
			defer patch.UnPatch()
			go func() {
				<-entered
				defer close(resume)
				if code == "shutdown" {
					f.StopQueryAcquisition()
					return
				}
				f.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view(1, 1, viewpb.QueryViewState_QueryViewStateDown))}})
				if code == "not found" {
					f.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view(1, 1, viewpb.QueryViewState_QueryViewStateDropped))}})
					// PinView will see the missing shard even if asynchronous
					// resource cleanup is still finishing.
					f.CloseForHandoff()
					return
				}
				f.publish(1, 2)
			}()
			resp, other, err := lb.New(f, nil).Select(t.Context(), f.route, admit)
			require.False(t, other)
			switch code {
			case "shutdown":
				require.True(t, viewerror.AsViewError(err).IsOnShutdown())
			case "not found":
				require.True(t, viewerror.AsViewError(err).IsViewNotFound())
				require.Nil(t, resp)
			default:
				require.NoError(t, err)
				require.EqualValues(t, 2, resp.Primary.Plan.Version.QueryVersion)
				require.Equal(t, 2, patch.Times())
			}
		})
	}
}

func TestRecoveryWait(t *testing.T) {
	paramtable.Init()
	for _, event := range []string{"recovered", "preparing up", "joined", "cancel", "shutdown", "budget"} {
		t.Run(event, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				persisted := view(1, 1, viewpb.QueryViewState_QueryViewStateUp)
				f := newFixture(t, persisted)
				var publish func()
				if event == "preparing up" {
					publish = f.prepare(2, 1)
				}
				if event == "budget" {
					f.route.RecoveryWaitBudget = time.Second
				}
				start := time.Now()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var resp *viewpb.GetQueryPlanResponse
				var other bool
				var err error
				done := make(chan struct{})
				go func() {
					defer close(done)
					resp, other, err = lb.New(f, nil).Select(ctx, f.route, admit)
				}()
				synctest.Wait()
				select {
				case <-done:
					t.Fatalf("left recovery before %s: %v", event, err)
				default:
				}
				switch event {
				case "recovered":
					time.Sleep(2 * time.Second) // No local limit for a writer.
					key := qviews.NewQueryViewAtWorkNodeFromProto(persisted).QueryViewKey()
					f.resources[key].OnReady()
				case "budget":
					time.Sleep(500 * time.Millisecond)
					f.prepare(2, 1) // A membership notification cannot restart the budget.
				case "preparing up":
					publish()
				case "joined":
					f.publish(2, 1)
				case "cancel":
					cancel()
				case "shutdown":
					f.StopQueryAcquisition()
				}
				<-done
				require.False(t, other)
				switch event {
				case "budget":
					require.True(t, viewerror.AsViewError(err).IsNotPrimary())
					require.Equal(t, time.Second, time.Since(start))
					require.NoError(t, ctx.Err())
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
				case "shutdown":
					require.True(t, viewerror.AsViewError(err).IsOnShutdown())
				default:
					require.NoError(t, err)
					want := int64(2)
					if event == "recovered" {
						want = 1
					}
					require.Equal(t, want, resp.Primary.Plan.ShardId.ReplicaId)
				}
			})
		})
	}
}

func TestRoutingErrorsAndPrecedence(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	router := lb.New(f, nil)
	_, _, err := router.Select(t.Context(), f.route, admit)
	require.True(t, viewerror.AsViewError(err).IsViewNotFound())
	f.publish(1, 1)
	*f.route.SchemaVersion = 6
	_, _, err = router.Select(t.Context(), f.route, admit)
	require.True(t, viewerror.AsViewError(err).IsSchemaMismatch())
	*f.route.SchemaVersion = 7
	f.StopQueryAcquisition()
	_, _, err = router.Select(t.Context(), f.route, admit)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())

	f = newFixture(t, view(1, 1, viewpb.QueryViewState_QueryViewStateUp))
	f.publish(2, 1)
	f.route.Exclusions = exclude(2, 1)
	_, _, err = lb.New(f, nil).Select(t.Context(), f.route, admit)
	require.True(t, viewerror.AsViewError(err).IsAllCandidatesExcluded())
}

func TestHandoffAdmissionRetryRotatesOnce(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	f.publish(1, 2)
	f.publish(2, 1)
	f.route.BypassHandoff = true
	f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedQueryNodeIds: []int64{42}})
	router := lb.New(f, nil)
	counts := make(map[int64]int)
	for range 20 {
		resp, _, err := router.Select(t.Context(), f.route, func(lease *snview.QueryViewLease) (*viewpb.GetQueryPlanResponse, error) {
			if lease.Meta.ReplicaId == 1 && lease.Version.QueryVersion == 2 {
				return nil, viewerror.NewAllCandidatesExcluded()
			}
			return admit(lease)
		})
		require.NoError(t, err)
		counts[resp.Primary.Plan.ShardId.ReplicaId]++
	}
	require.Equal(t, map[int64]int{1: 10, 2: 10}, counts)
}
