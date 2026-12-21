package querycoordv2

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/rgpb"
	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/coord/balancer"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/api"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type workerPlacement struct {
	id         qviews.ShardID
	registry   *coordview.ShardViewRegistry
	controller *balancer.DefaultBalancer
	syncs      *readinessSyncer
}

// Recover an optional serving view at schema 0. A newer target schema gates
// ordinary preparation so only published recovery can produce its replacement.
func (s *workerTestServer) newPlacement(t *testing.T, upNode int64, targetSchema int32) *workerPlacement {
	t.Helper()
	id := qviews.ShardID{ReplicaID: 11, VChannel: "p_1v0"}
	s.cache.PublishLoadConfig(1, &loadmgr.LoadConfig{
		CollectionID: 1, PartitionIDs: []int64{1},
		Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: id.ReplicaID, ResourceGroup: "rg", Priority: commonpb.LoadPriority_HIGH}},
	}, 1)
	s.cache.PublishDataView(1, api.PrepareCollectionDataView(&api.CollectionDataView{
		CollectionID: 1, DataVersion: qviews.DataVersion{StreamingVersion: 1, CompactVersion: 1},
		Shards: []*api.ShardDataView{{VChannel: id.VChannel, Partitions: []*api.PartitionDataView{{
			PartitionID: 1, Segments: []*api.SegmentDataView{{SegmentID: 101, LogicalSize: 100, ManifestVersion: 7}},
		}}}},
	}))
	catalog := &readinessCatalog{}
	if upNode != 0 {
		up := testPersistedQueryView(1, id)
		up.StreamingNode = &viewpb.QueryViewOfStreamingNode{}
		up.QueryNode = []*viewpb.QueryViewOfQueryNode{{NodeId: upNode, Partitions: []*viewpb.QueryViewOfPartition{{
			PartitionId: 1, SegmentIds: []int64{101}, SegmentManifestVersions: []int64{7},
		}}}}
		catalog.views = []*viewpb.QueryViewOfShard{up}
	}
	syncs := &readinessSyncer{sent: make(chan syncer.SyncView, 16)}
	registry, err := coordview.RecoverShardViewRegistry(t.Context(), catalog, syncs)
	require.NoError(t, err)
	t.Cleanup(registry.Close)
	t.Cleanup(registry.RegisterPublicationListener(s.cache.PublishShard))
	if upNode != 0 {
		registry.Get(id).PublishSchema(0)
	}
	s.cache.MarkReady()
	controller := balancer.NewDefaultBalancer(s.cache, registry, nil, func(context.Context, int64) (int32, error) {
		return targetSchema, nil
	})
	t.Cleanup(controller.Stop)
	return &workerPlacement{id: id, registry: registry, controller: controller, syncs: syncs}
}

func (p *workerPlacement) reconcile(t *testing.T) {
	t.Helper()
	p.controller.Trigger(balancer.TriggerScope{DirtyShards: []qviews.ShardID{p.id}})
	require.NoError(t, p.controller.Reconcile(t.Context()))
}

func TestWorkerPlacementAfterExclusion(t *testing.T) {
	for _, reason := range []string{"suspend", "filter"} {
		for _, path := range []string{"automatic", "manual", "published"} {
			t.Run(reason+"/"+path, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				target := createTestSession(10, "target", false)
				target.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "rg", "zone": "east"}
				nodes := []*sessionutil.Session{target}
				sessions := map[string]*sessionutil.Session{"target": target}
				var upNode int64
				var schema int32
				switch path {
				case "manual":
					upNode = 20
					source := createTestSession(20, "source", false)
					source.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "rg", "zone": "west"}
					sessions["source"] = source
					nodes = append(nodes, source)
					// Drive real manual admission and the exact-version wait.
					ack := mockey.Mock((*readinessSyncer).SyncViews).To(func(_ *readinessSyncer, _ context.Context, group syncer.SyncGroup) error {
						for _, views := range group.ViewsByNode {
							for _, v := range views {
								response := v.View.IntoProto()
								if v.View.State() == qviews.QueryViewStatePreparing {
									response.Meta.State = viewpb.QueryViewState_QueryViewStateReady
								}
								v.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(response))
							}
						}
						return nil
					}).Build()
					t.Cleanup(func() { ack.UnPatch() })
				case "published":
					upNode, schema = 20, 1 // the published view needs a replacement for a lost worker
				}
				s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Config: workerGroupConfig(2, "")}}, nodes...)
				s.listTestNodes(sessions)
				require.Contains(t, s.candidates("rg"), int64(10))
				setFilter := func(zone string) {
					require.NoError(t, s.meta.AlterResourceGroups(ctx, map[string]*rgpb.ResourceGroupConfig{"rg": workerGroupConfig(2, zone)}))
				}
				if reason == "suspend" {
					s.suspend(t, 10)
				} else {
					setFilter("west")
				}
				s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: target.Address, ServerLabels: target.ServerLabels})
				// All three operations begin after the exclusion succeeded.
				p := s.newPlacement(t, upNode, schema)
				p.reconcile(t)
				manager := p.registry.Get(p.id)
				move := func() (map[qviews.ShardID]balancer.ManualPlaceResult, error) {
					return p.controller.MoveSegmentsAndWait(ctx, 1, 20, []int64{10}, []int64{101})
				}
				switch path {
				case "automatic":
					require.Nil(t, manager, "a zero-target replica must wait")
				case "manual":
					_, err := move()
					require.ErrorIs(t, err, merr.ErrNodeNotFound)
					require.Equal(t, int64(20), manager.Stats().UpPlacement.Assignments[101])
				case "published":
					require.NotNil(t, manager.PublishedRecovery(schema))
					require.Nil(t, manager.Stats().PreparingVersion)
					require.Equal(t, int64(20), manager.Stats().UpPlacement.Assignments[101])
				}
				if reason == "suspend" {
					s.resume(t, 10)
				} else {
					setFilter("")
				}
				require.Contains(t, s.candidates("rg"), int64(10))
				p.reconcile(t)
				if path == "manual" {
					result, err := move()
					require.NoError(t, err)
					require.Equal(t, qviews.QueryViewStateUp, result[p.id].State)
					require.Equal(t, int64(10), manager.Stats().UpPlacement.Assignments[101])
					return
				}
				stats := p.registry.Get(p.id).Stats()
				require.NotNil(t, stats.PreparingVersion)
				require.Equal(t, int64(10), stats.PreparingPlacement.Assignments[101])
				if path == "published" {
					require.Zero(t, stats.PreparingSchemaVersion)
					require.Equal(t, stats.UpVersion.DataVersion, stats.PreparingVersion.DataVersion)
					require.True(t, stats.PreparingVersion.GT(*stats.UpVersion))
				}
			})
		}
	}
}

func TestWorkerExclusionPreservesServingViewAndCleanup(t *testing.T) {
	for _, reason := range []string{"suspend", "filter"} {
		t.Run(reason, func(t *testing.T) {
			worker := createTestSession(10, "worker", false)
			worker.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "rg", "zone": "east"}
			replacement := createTestSession(20, "replacement", false)
			replacement.ServerLabels = map[string]string{"zone": "west"}
			s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Config: workerGroupConfig(2, "")}}, worker, replacement)
			s.listTestNodes(map[string]*sessionutil.Session{"worker": worker, "replacement": replacement})
			p := s.newPlacement(t, 10, 0)
			manager := p.registry.Get(p.id)
			old := *manager.Stats().UpVersion
			if reason == "suspend" {
				s.suspend(t, 10)
			} else {
				require.NoError(t, s.meta.AlterResourceGroups(t.Context(), map[string]*rgpb.ResourceGroupConfig{"rg": workerGroupConfig(2, "west")}))
			}
			require.True(t, s.cache.GetNode(10).Info().Alive)
			require.Equal(t, []int64{20}, s.candidates("rg"))
			p.reconcile(t)
			stats := manager.Stats()
			require.Equal(t, old, *stats.UpVersion)
			require.Equal(t, []int64{10}, stats.UpNodes)
			require.Equal(t, []int64{20}, stats.PreparingNodes)
			for range 2 {
				preparing := receiveReadinessSync(t, p.syncs, qviews.QueryViewStatePreparing)
				require.EqualValues(t, -8, preparing.View.PreparationPriority(), "a live Up still counts as healthy at HIGH priority")
				ready := preparing.View.IntoProto()
				ready.Meta.State = viewpb.QueryViewState_QueryViewStateReady
				preparing.OnSyncResponse(qviews.NewQueryViewAtWorkNodeFromProto(ready))
			}
			up := receiveReadinessSync(t, p.syncs, qviews.QueryViewStateUp)
			require.Equal(t, old, *manager.Stats().UpVersion)
			up.OnSyncResponse(up.View)
			down := receiveReadinessSync(t, p.syncs, qviews.QueryViewStateDown)
			down.OnSyncResponse(down.View)
			var dropped []qviews.WorkNode
			for range 2 {
				drop := receiveReadinessSync(t, p.syncs, qviews.QueryViewStateDropped)
				dropped = append(dropped, drop.View.WorkNode())
				drop.OnSyncResponse(drop.View)
			}
			require.Contains(t, dropped, qviews.QueryNode{ID: 10})
			require.Equal(t, []int64{20}, manager.Stats().UpNodes)
			require.Empty(t, p.registry.NodeShards(10))
		})
	}
}

// The callback runs after the operation has pinned worker and layout facts.
// Drive real QC, RM and resolver publications before it returns the move.
func TestWorkerPlacementAdmissionDuringPublication(t *testing.T) {
	for _, change := range []string{"suspend-resume", "stopping", "superseded", "route-replay"} {
		t.Run(change, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			target := createTestSession(10, "target", false)
			source := createTestSession(20, "source", false)
			target.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "rg"}
			source.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "rg"}
			s := newWorkerTestServer(t, []*querypb.ResourceGroup{{Name: "rg", Config: workerGroupConfig(2, "")}}, target, source)
			sessions := map[string]*sessionutil.Session{"target": target, "source": source}
			s.listTestNodes(sessions)
			p := s.newPlacement(t, 20, 0)
			p.reconcile(t)
			manager := p.registry.Get(p.id)
			original := manager.Stats().UpVersion
			require.Nil(t, manager.Stats().PreparingVersion)
			pinned := s.cache.GetNode(10)
			require.True(t, pinned.EligibleFor("rg"))
			_, err := p.controller.ManualPlace(ctx, balancer.PlacementScope{NodeID: 20}, func(builders map[qviews.ShardID]*qviews.QueryViewAtCoordBuilder) error {
				builders[p.id].SetAssignments(map[int64]map[int64][]int64{10: {1: {101}}})
				s.listTestNodes(sessions)
				require.True(t, pinned.SameEligibility(s.cache.GetNode(10)))
				switch change {
				case "suspend-resume":
					s.suspend(t, 10)
					require.NotContains(t, s.candidates("rg"), int64(10))
					s.resume(t, 10)
					require.Contains(t, s.candidates("rg"), int64(10))
				case "stopping":
					target.Stopping = true
					s.listTestNodes(sessions)
					require.True(t, s.cache.GetNode(10).Info().Stopping)
				case "superseded":
					next := createTestSession(30, target.Address, false)
					next.ServerLabels = target.ServerLabels
					s.onNode(30, &qnmanager.NodeInfo{ServerID: 30, Address: next.Address})
					s.applyTestEvent(&sessionutil.SessionEvent{EventType: sessionutil.SessionAddEvent, Session: next})
					require.True(t, s.qviewsRuntime.nodePublisher.Lookup(10).Session.Superseded)
					require.Contains(t, s.candidates("rg"), int64(30))
				case "route-replay":
					s.onNode(10, nil)
					s.onNode(10, &qnmanager.NodeInfo{ServerID: 10, Address: target.Address})
					require.Contains(t, s.candidates("rg"), int64(10))
				}
				require.False(t, pinned.SameEligibility(s.cache.GetNode(10)))
				return nil
			})
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.Equal(t, original, manager.Stats().UpVersion)
			require.EqualValues(t, 20, manager.Stats().UpPlacement.Assignments[101])
			require.Nil(t, manager.Stats().PreparingVersion)
		})
	}
}
