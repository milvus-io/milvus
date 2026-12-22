package querycoordv2

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/coordview/syncer"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr/loadmgrtest"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReleasePartitionsWaitsForHandoff(t *testing.T) {
	for _, scenario := range []string{"partial", "repeat", "unchanged message", "cancel", "broadcast error"} {
		t.Run(scenario, func(t *testing.T) {
			s, up := newHandoffServer(t)
			partitionPatch := mockey.Mock(catalogkv.Catalog.ReleasePartition).Return(nil).Build()
			t.Cleanup(func() { partitionPatch.UnPatch() })
			store := s.qviewsRuntime.loadConfigStore
			cfg := store.GetConfig(1).Clone()
			cfg.PartitionIDs = []int64{10, 20}
			require.NoError(t, store.Put(t.Context(), cfg))
			up("v0", 1)
			up("v1", 1)
			cfg = cfg.Clone()
			cfg.PartitionIDs = []int64{10}
			if scenario == "repeat" || scenario == "unchanged message" {
				require.NoError(t, store.Put(t.Context(), cfg))
			}
			var closed atomic.Bool
			patches := []*mockey.Mocker{
				mockStartBroadcastWithCollectionIDLock(releasePartitionsBroadcaster{}),
				mockey.Mock(releasePartitionsBroadcaster.Close).To(func(releasePartitionsBroadcaster) { closed.Store(true) }).Build(),
				mockey.Mock(job.GenerateAlterLoadConfigMessage).To(func(_ context.Context, req *job.AlterLoadConfigRequest) (message.BroadcastMutableMessage, error) {
					require.Equal(t, []int64{10}, req.Expected.ExpectedPartitionIDs)
					if scenario == "unchanged message" {
						return nil, nil
					}
					return message.NewAlterLoadConfigMessageBuilderV2().WithHeader(&message.AlterLoadConfigMessageHeader{CollectionId: 1}).WithBody(&message.AlterLoadConfigMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast(), nil
				}).Build(),
				mockey.Mock(releasePartitionsBroadcaster.Broadcast).To(func(releasePartitionsBroadcaster, context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					if scenario == "broadcast error" {
						return nil, merr.ErrServiceUnavailable
					}
					return nil, store.Put(t.Context(), cfg)
				}).Build(),
			}
			for _, patch := range patches {
				t.Cleanup(func() { patch.UnPatch() })
			}
			// Force the generator's no-message path while the store already has the
			// desired configuration, as can happen on an idempotent admission replay.
			if scenario == "unchanged message" {
				old := cfg.Clone()
				old.PartitionIDs = []int64{10, 20}
				patch := mockey.Mock((*Server).getCurrentLoadConfig).Return(qviewsCurrentLoadConfig(old)).Build()
				t.Cleanup(func() { patch.UnPatch() })
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{CollectionID: 1, PartitionIDs: []int64{20}})
				done <- err
			}()
			if scenario == "broadcast error" {
				require.ErrorIs(t, <-done, merr.ErrServiceUnavailable)
				return
			}
			// Node reports must acknowledge the configuration published by the broadcast.
			require.Eventually(t, func() bool {
				return slices.Equal(store.GetConfig(1).PartitionIDs, cfg.PartitionIDs)
			}, 5*time.Second, 5*time.Millisecond)
			assertReadinessBlocked(t, done)
			require.False(t, closed.Load(), "handoff must retain collection serialization")
			up("v0", 1)
			assertReadinessBlocked(t, done)
			if scenario == "cancel" {
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
			} else {
				up("v1", 1)
				require.NoError(t, <-done)
			}
			require.True(t, closed.Load())
		})
	}
}

func TestReleasePartitionsRepeatedFullReleaseCleansResidentShard(t *testing.T) {
	s := newReleaseTestServer(t)
	s.qviewsRuntime.shardViewRegistry.Ensure(qviews.ShardID{ReplicaID: 1, VChannel: "p_100v0"})
	s.meta = newViewMeta(&metacache.CollectionInfo{ID: 100})
	patches := []*mockey.Mocker{
		mockStartBroadcastWithCollectionIDLock(stubBroadcaster{}),
		mockey.Mock((*Server).getCurrentLoadConfig).Return(job.CurrentLoadConfig{}).Build(),
	}
	for _, patch := range patches {
		t.Cleanup(func() { patch.UnPatch() })
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{CollectionID: 100, PartitionIDs: []int64{20}})
	require.NoError(t, err)
	require.False(t, s.qviewsRuntime.shardViewRegistry.HasCollectionShards(100))
}

type releasePartitionsBroadcaster struct{}

func (releasePartitionsBroadcaster) Broadcast(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	panic("unpatched")
}
func (releasePartitionsBroadcaster) Close() { panic("unpatched") }

type releasePartitionsTestSyncer struct {
	mu    sync.Mutex
	views map[qviews.WorkNodeKey][]syncer.SyncView
}

func newReleasePartitionsTestSyncer() *releasePartitionsTestSyncer {
	return &releasePartitionsTestSyncer{views: make(map[qviews.WorkNodeKey][]syncer.SyncView)}
}

func (s *releasePartitionsTestSyncer) SyncViews(_ context.Context, group syncer.SyncGroup) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for node, views := range group.ViewsByNode {
		s.views[node] = append(s.views[node], views...)
	}
	return nil
}

func (s *releasePartitionsTestSyncer) Close() error { return nil }

func (s *releasePartitionsTestSyncer) hasPreemptDown(node qviews.WorkNode, ver qviews.QueryViewVersion) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sv := range s.views[node.Key()] {
		if sv.View.Version() == ver && sv.View.State() == qviews.QueryViewStateDown && sv.View.IntoProto().GetMeta().GetControl().GetPreemptServingLease() {
			return true
		}
	}
	return false
}

func (s *releasePartitionsTestSyncer) report(collID int64, node qviews.WorkNode, ver qviews.QueryViewVersion, state qviews.QueryViewState) {
	s.mu.Lock()
	items := append([]syncer.SyncView(nil), s.views[node.Key()]...)
	s.mu.Unlock()
	for _, sv := range items {
		if sv.View.Version() != ver {
			continue
		}
		meta := &viewpb.QueryViewMeta{
			CollectionId: collID,
			ReplicaId:    sv.View.ShardID().ReplicaID,
			Vchannel:     sv.View.ShardID().VChannel,
			Version:      ver.IntoProto(),
			State:        viewpb.QueryViewState(state),
		}
		var resp qviews.QueryViewAtWorkNode
		switch n := node.(type) {
		case qviews.StreamingNode:
			resp = qviews.NewQueryViewAtStreamingNode(meta, &viewpb.QueryViewOfStreamingNode{})
		case qviews.QueryNode:
			resp = qviews.NewQueryViewAtQueryNode(meta, &viewpb.QueryViewOfQueryNode{NodeId: n.ID})
		}
		sv.OnSyncResponse(resp)
	}
}

func TestReleasePartitionsWaitsForOldViewDownConfirmationAndPreemptsLease(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		name := "preempts_and_waits_for_sn_down_ignoring_newer_load"
		if cancelWait {
			name = "respects_context_cancel_when_sn_down_stalls"
		}
		t.Run(name, func(t *testing.T) {
			const (
				collID   int64 = 100
				vchannel       = "by-dev-rootcoord-dml_0_100v0"
				p1       int64 = 10
				p2       int64 = 20
			)
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID:         1,
				CollectionID: collID,
				PartitionIDs: []int64{p1, p2},
				Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			v1 := store.GetConfigVersion(collID)

			qn := qviews.QueryNode{ID: 11}
			sn := qviews.StreamingNode{PChannel: "by-dev-rootcoord-dml_0"}
			v1View := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
				CollectionId: collID,
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel: vchannel,
					Partitions: []*viewpb.DataViewOfPartition{
						{PartitionId: p1, SegmentIds: []int64{1001}},
						{PartitionId: p2, SegmentIds: []int64{1002}},
					},
				}},
			}, vchannel).
				SetQueryVersion(1).
				SetAssignments(map[int64]map[int64][]int64{qn.ID: {p1: {1001}, p2: {1002}}}).
				SetLoadInfoVersion(v1).
				Build()
			v1View.Meta.State = viewpb.QueryViewState_QueryViewStateUp
			v1Ver := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}

			testSyncer := newReleasePartitionsTestSyncer()
			registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{views: []*viewpb.QueryViewOfShard{v1View}}, testSyncer)
			require.NoError(t, err)
			t.Cleanup(registry.Close)

			readyChanges := newCollectionReadiness(store, registry)
			t.Cleanup(readyChanges.Close)

			s := &Server{
				qviewsRuntime: &qviewsRuntime{
					loadConfigStore:   store,
					shardViewRegistry: registry,
					readyChanges:      readyChanges,
				},
				meta: newViewMeta(&metacache.CollectionInfo{
					ID:            collID,
					VChannelNames: []string{vchannel},
					Partitions:    []int64{p1, p2},
					Schema:        &schemapb.CollectionSchema{Name: "test_coll"},
				}),
			}
			s.UpdateStateCode(commonpb.StateCode_Healthy)

			cfgV2 := &loadmgr.LoadConfig{
				DbID:         1,
				CollectionID: collID,
				PartitionIDs: []int64{p1},
				Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}
			patches := []*mockey.Mocker{
				mockStartBroadcastWithCollectionIDLock(releasePartitionsBroadcaster{}),
				mockey.Mock(releasePartitionsBroadcaster.Close).Return().Build(),
				mockey.Mock(job.GenerateAlterLoadConfigMessage).Return(
					message.NewAlterLoadConfigMessageBuilderV2().WithHeader(&message.AlterLoadConfigMessageHeader{CollectionId: collID}).WithBody(&message.AlterLoadConfigMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast(),
					nil,
				).Build(),
				mockey.Mock(releasePartitionsBroadcaster.Broadcast).To(func(releasePartitionsBroadcaster, context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					return nil, store.Put(t.Context(), cfgV2)
				}).Build(),
			}
			for _, p := range patches {
				t.Cleanup(func() { p.UnPatch() })
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, callErr := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{
					CollectionID: collID,
					PartitionIDs: []int64{p2},
				})
				done <- callErr
			}()

			// Wait for Broadcast to publish V2, then drive V2 to Up on the shard
			// (which moves V1 Up -> ordinary Down without PreemptServingLease).
			require.Eventually(t, func() bool {
				return store.GetConfigVersion(collID) > v1
			}, 5*time.Second, 5*time.Millisecond)
			v2 := store.GetConfigVersion(collID)

			mgr := registry.Get(qviews.ShardID{ReplicaID: 1, VChannel: vchannel})
			require.NotNil(t, mgr)
			v2Builder := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
				CollectionId: collID,
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 2},
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel:   vchannel,
					Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p1, SegmentIds: []int64{1001}}},
				}},
			}, vchannel).
				SetAssignments(map[int64]map[int64][]int64{qn.ID: {p1: {1001}}}).
				SetLoadInfoVersion(v2)
			require.NoError(t, mgr.AddPreparing(t.Context(), v2Builder))
			v2Ver := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 2}, QueryVersion: 1}
			require.Eventually(t, func() bool {
				testSyncer.report(collID, qn, v2Ver, qviews.QueryViewStateReady)
				testSyncer.report(collID, sn, v2Ver, qviews.QueryViewStateReady)
				testSyncer.report(collID, sn, v2Ver, qviews.QueryViewStateUp)
				return mgr.Stats().UpLoadInfoVersion == v2
			}, 5*time.Second, 10*time.Millisecond)

			// Even after V2 reaches Up, ReleasePartitions MUST strengthen V1 with
			// PreemptServingLease and stay blocked until SN confirms V1 Down!
			require.Eventually(t, func() bool {
				return testSyncer.hasPreemptDown(sn, v1Ver)
			}, 5*time.Second, 10*time.Millisecond)
			assertReadinessBlocked(t, done)

			if cancelWait {
				cancel()
				require.ErrorIs(t, <-done, context.Canceled)
				return
			}

			// Concurrent LoadPartitions publishes V3 > V2 re-including p2; ReleasePartitions
			// must NOT hang on V3 once V1 (< V2) confirms Down!
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID:         1,
				CollectionID: collID,
				PartitionIDs: []int64{p1, p2},
				Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			v3 := store.GetConfigVersion(collID)
			v3Builder := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
				CollectionId: collID,
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 3},
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel:   vchannel,
					Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p1, SegmentIds: []int64{1001}}, {PartitionId: p2, SegmentIds: []int64{1002}}},
				}},
			}, vchannel).
				SetAssignments(map[int64]map[int64][]int64{qn.ID: {p1: {1001}, p2: {1002}}}).
				SetLoadInfoVersion(v3)
			require.NoError(t, mgr.AddPreparing(t.Context(), v3Builder))

			// Once SN reports V1 Down, ReleasePartitions completes immediately!
			require.Eventually(t, func() bool {
				testSyncer.report(collID, sn, v1Ver, qviews.QueryViewStateDown)
				select {
				case err := <-done:
					require.NoError(t, err)
					return true
				default:
					return false
				}
			}, 5*time.Second, 10*time.Millisecond)
		})
	}
}

func TestWaitReleasedPartitionsStoppedEdgeCases(t *testing.T) {
	const (
		collID = int64(200)
		p1     = int64(2001)
		p2     = int64(2002)
	)
	vchannel := "by-dev-rootcoord-dml_0_200v0"

	t.Run("nil_runtime_or_empty_partitions", func(t *testing.T) {
		s := &Server{}
		require.NoError(t, s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, nil))
		require.NoError(t, s.waitReleasedPartitionsStopped(t.Context(), collID, nil, nil))
	})

	t.Run("collection_not_loaded_returns_err", func(t *testing.T) {
		store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
		require.NoError(t, err)
		registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{}, newReleasePartitionsTestSyncer())
		require.NoError(t, err)
		t.Cleanup(registry.Close)
		readyChanges := newCollectionReadiness(store, registry)
		t.Cleanup(readyChanges.Close)
		s := &Server{qviewsRuntime: &qviewsRuntime{loadConfigStore: store, shardViewRegistry: registry, readyChanges: readyChanges}}
		err = s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, nil)
		require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	})

	t.Run("already_reloaded_partition_returns_nil", func(t *testing.T) {
		store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
		require.NoError(t, err)
		require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
			DbID:         1,
			CollectionID: collID,
			PartitionIDs: []int64{p1, p2},
			Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
		}))
		registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{}, newReleasePartitionsTestSyncer())
		require.NoError(t, err)
		t.Cleanup(registry.Close)
		readyChanges := newCollectionReadiness(store, registry)
		t.Cleanup(readyChanges.Close)
		s := &Server{qviewsRuntime: &qviewsRuntime{loadConfigStore: store, shardViewRegistry: registry, readyChanges: readyChanges}}
		require.NoError(t, s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, nil))
	})

	t.Run("concurrent_release_or_shutdown_unblocks_wait", func(t *testing.T) {
		for _, closeReadiness := range []bool{false, true} {
			name := "collection_released"
			if closeReadiness {
				name = "readiness_closed"
			}
			t.Run(name, func(t *testing.T) {
				store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
				require.NoError(t, err)
				require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
					DbID:         1,
					CollectionID: collID,
					PartitionIDs: []int64{p1, p2},
					Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
				}))
				v1 := store.GetConfigVersion(collID)
				require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
					DbID:         1,
					CollectionID: collID,
					PartitionIDs: []int64{p1},
					Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
				}))
				v1View := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
					CollectionId: collID,
					DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
					Shards: []*viewpb.DataViewOfShard{{
						Vchannel:   vchannel,
						Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p1, SegmentIds: []int64{1}}, {PartitionId: p2, SegmentIds: []int64{2}}},
					}},
				}, vchannel).
					SetQueryVersion(1).
					SetAssignments(map[int64]map[int64][]int64{10: {p1: {1}, p2: {2}}}).
					SetLoadInfoVersion(v1).
					Build()
				v1View.Meta.State = viewpb.QueryViewState_QueryViewStateDown
				registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{views: []*viewpb.QueryViewOfShard{v1View}}, newReleasePartitionsTestSyncer())
				require.NoError(t, err)
				t.Cleanup(registry.Close)
				readyChanges := newCollectionReadiness(store, registry)
				t.Cleanup(readyChanges.Close)
				s := &Server{qviewsRuntime: &qviewsRuntime{loadConfigStore: store, shardViewRegistry: registry, readyChanges: readyChanges}}

				done := make(chan error, 1)
				go func() {
					done <- s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, nil)
				}()
				assertReadinessBlocked(t, done)

				if closeReadiness {
					readyChanges.Close()
					require.ErrorIs(t, <-done, merr.ErrServiceUnavailable)
					return
				}
				store.StopPlanning(collID)
				require.ErrorIs(t, <-done, merr.ErrCollectionNotLoaded)
			})
		}
	})

	t.Run("full_release_races_return_collection_not_loaded", func(t *testing.T) {
		t.Run("release_between_stage1_and_stage2", func(t *testing.T) {
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1, p2},
				Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{}, newReleasePartitionsTestSyncer())
			require.NoError(t, err)
			t.Cleanup(registry.Close)
			readyChanges := newCollectionReadiness(store, registry)
			t.Cleanup(readyChanges.Close)
			s := &Server{qviewsRuntime: &qviewsRuntime{loadConfigStore: store, shardViewRegistry: registry, readyChanges: readyChanges}}

			// Subscription captured before stage 1 sees StopPlanning even if views are already empty.
			sub := readyChanges.Subscribe(collID)
			defer sub.Close()
			store.StopPlanning(collID)
			err = s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, sub)
			require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
		})

		t.Run("release_coalesced_with_final_sn_down_ack", func(t *testing.T) {
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1, p2},
				Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			v1 := store.GetConfigVersion(collID)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1},
				Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			v1View := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
				CollectionId: collID,
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel:   vchannel,
					Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p1, SegmentIds: []int64{1}}, {PartitionId: p2, SegmentIds: []int64{2}}},
				}},
			}, vchannel).
				SetQueryVersion(1).
				SetAssignments(map[int64]map[int64][]int64{10: {p1: {1}, p2: {2}}}).
				SetLoadInfoVersion(v1).
				Build()
			v1View.Meta.State = viewpb.QueryViewState_QueryViewStateDown
			v1Ver := qviews.QueryViewVersion{DataVersion: qviews.DataVersion{StreamingVersion: 1}, QueryVersion: 1}
			sn := qviews.StreamingNode{PChannel: "by-dev-rootcoord-dml_0"}

			testSyncer := newReleasePartitionsTestSyncer()
			registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{views: []*viewpb.QueryViewOfShard{v1View}}, testSyncer)
			require.NoError(t, err)
			t.Cleanup(registry.Close)
			readyChanges := newCollectionReadiness(store, registry)
			t.Cleanup(readyChanges.Close)
			s := &Server{qviewsRuntime: &qviewsRuntime{loadConfigStore: store, shardViewRegistry: registry, readyChanges: readyChanges}}

			// Pause inside HasActiveViewForPartitionsBeforeVersion while we deliver BOTH
			// SN Down ACK (making hasActive=false) AND full ReleaseCollection (StopPlanning)!
			enteredCheck := make(chan struct{})
			releaseCheck := make(chan struct{})
			var observedHasActive atomic.Bool
			observedHasActive.Store(true)
			var origHasActive func(*coordview.ShardViewRegistry, int64, uint64, []int64, func(uint64) bool) bool
			p := mockey.Mock((*coordview.ShardViewRegistry).HasActiveViewForPartitionsBeforeVersion).Origin(&origHasActive).To(
				func(r *coordview.ShardViewRegistry, c int64, bv uint64, pids []int64, vm func(uint64) bool) bool {
					select {
					case <-enteredCheck:
					default:
						close(enteredCheck)
					}
					<-releaseCheck
					res := origHasActive(r, c, bv, pids, vm)
					observedHasActive.Store(res)
					return res
				},
			).Build()
			t.Cleanup(func() { p.UnPatch() })

			sub := readyChanges.Subscribe(collID)
			defer sub.Close()
			done := make(chan error, 1)
			go func() {
				done <- s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, sub)
			}()
			<-enteredCheck

			// Coalesce both events before the check finishes.
			testSyncer.report(collID, sn, v1Ver, qviews.QueryViewStateDown)
			store.StopPlanning(collID)
			close(releaseCheck)

			// MUST return ErrCollectionNotLoaded even though hasActive became false!
			require.ErrorIs(t, <-done, merr.ErrCollectionNotLoaded)
			require.False(t, observedHasActive.Load(), "HasActiveViewForPartitionsBeforeVersion must have observed false")
		})

		t.Run("release_immediately_followed_by_reload_returns_not_loaded", func(t *testing.T) {
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1},
				Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{}, newReleasePartitionsTestSyncer())
			require.NoError(t, err)
			t.Cleanup(registry.Close)
			readyChanges := newCollectionReadiness(store, registry)
			t.Cleanup(readyChanges.Close)
			s := &Server{qviewsRuntime: &qviewsRuntime{loadConfigStore: store, shardViewRegistry: registry, readyChanges: readyChanges}}

			// Capture subscription before full release + immediate reload!
			sub := readyChanges.Subscribe(collID)
			defer sub.Close()

			store.StopPlanning(collID)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1, p2},
				Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))

			// Even though GetConfig(collID) is non-nil again and contains p2, the
			// older subscription was permanently invalidated by StopPlanning!
			err = s.waitReleasedPartitionsStopped(t.Context(), collID, []int64{p2}, sub)
			require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
		})

		t.Run("real_release_partitions_full_release_and_unready_reload_after_broadcast", func(t *testing.T) {
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1, p2},
				Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{}, newReleasePartitionsTestSyncer())
			require.NoError(t, err)
			t.Cleanup(registry.Close)
			readyChanges := newCollectionReadiness(store, registry)
			t.Cleanup(readyChanges.Close)

			s := &Server{
				qviewsRuntime: &qviewsRuntime{
					loadConfigStore:   store,
					shardViewRegistry: registry,
					readyChanges:      readyChanges,
				},
				meta: newViewMeta(&metacache.CollectionInfo{
					ID:            collID,
					VChannelNames: []string{vchannel},
					Partitions:    []int64{p1, p2},
					Schema:        &schemapb.CollectionSchema{Name: "test_coll"},
				}),
			}
			s.UpdateStateCode(commonpb.StateCode_Healthy)

			// Simulate Broadcast publishing V2 (releasing collection broadcast lock), then
			// BEFORE Stage 1 (loadstatus.WaitWithSubscription) begins, full ReleaseCollection
			// and an immediate LoadCollection reload run (leaving the reloaded view unready forever!).
			patches := []*mockey.Mocker{
				mockStartBroadcastWithCollectionIDLock(releasePartitionsBroadcaster{}),
				mockey.Mock(releasePartitionsBroadcaster.Close).Return().Build(),
				mockey.Mock(job.GenerateAlterLoadConfigMessage).Return(
					message.NewAlterLoadConfigMessageBuilderV2().WithHeader(&message.AlterLoadConfigMessageHeader{CollectionId: collID}).WithBody(&message.AlterLoadConfigMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast(),
					nil,
				).Build(),
				mockey.Mock(releasePartitionsBroadcaster.Broadcast).To(func(releasePartitionsBroadcaster, context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					if putErr := store.Put(t.Context(), &loadmgr.LoadConfig{
						DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1},
						Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
					}); putErr != nil {
						return nil, putErr
					}
					// Full release + immediate reload (unready forever: zero views in registry!)
					// occurring between Broadcast lock release and Stage 1 Wait!
					store.StopPlanning(collID)
					return nil, store.Put(t.Context(), &loadmgr.LoadConfig{
						DbID: 1, CollectionID: collID, PartitionIDs: []int64{p1, p2},
						Replicas: []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
					})
				}).Build(),
			}
			for _, p := range patches {
				t.Cleanup(func() { p.UnPatch() })
			}

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			released, callErr := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{
				CollectionID: collID,
				PartitionIDs: []int64{p2},
			})
			require.False(t, released)
			require.ErrorIs(t, callErr, merr.ErrCollectionNotLoaded,
				"Stage 1 must reuse lock-acquired subscription and fail promptly with ErrCollectionNotLoaded rather than timing out on unready reload")
		})
	})
}

type mutexCollectionBroadcaster struct {
	mu          *sync.Mutex
	onBroadcast func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error)
	closeCalls  *atomic.Int32
	closed      atomic.Bool
}

func (b *mutexCollectionBroadcaster) Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	return b.onBroadcast(ctx, msg)
}

func (b *mutexCollectionBroadcaster) Close() {
	b.closeCalls.Add(1)
	if b.closed.CompareAndSwap(false, true) {
		b.mu.Unlock()
	}
}

func TestReleasePartitionsNonBroadcastReleasesLockBeforeStage2ForReleaseCollection(t *testing.T) {
	for _, scenario := range []string{"repeat", "unchanged message"} {
		t.Run(scenario, func(t *testing.T) {
			const (
				collID   int64 = 300
				vchannel       = "by-dev-rootcoord-dml_0_300v0"
				p1       int64 = 3001
				p2       int64 = 3002
			)
			store, err := loadmgr.RecoverLoadConfigStore(t.Context(), loadmgrtest.Dependencies(t))
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), &loadmgr.LoadConfig{
				DbID:         1,
				CollectionID: collID,
				PartitionIDs: []int64{p1, p2},
				Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}))
			v1 := store.GetConfigVersion(collID)
			cfgV2 := &loadmgr.LoadConfig{
				DbID:         1,
				CollectionID: collID,
				PartitionIDs: []int64{p1},
				Replicas:     []*loadmgr.ReplicaAssignment{{ReplicaID: 1}},
			}
			require.NoError(t, store.Put(t.Context(), cfgV2))
			v2 := store.GetConfigVersion(collID)

			// V1 (covering p2) is Down with delayed SN ACK; V2 (excluding p2) is ALREADY Up!
			// So Stage 1 finishes immediately and Stage 2 blocks waiting for V1 SN Down ACK.
			v1View := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
				CollectionId: collID,
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 1},
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel: vchannel,
					Partitions: []*viewpb.DataViewOfPartition{
						{PartitionId: p1, SegmentIds: []int64{1}},
						{PartitionId: p2, SegmentIds: []int64{2}},
					},
				}},
			}, vchannel).
				SetQueryVersion(1).
				SetAssignments(map[int64]map[int64][]int64{10: {p1: {1}, p2: {2}}}).
				SetLoadInfoVersion(v1).
				Build()
			v1View.Meta.State = viewpb.QueryViewState_QueryViewStateDown

			v2View := qviews.NewQueryViewAtCoordBuilder(1, &viewpb.DataViewOfCollection{
				CollectionId: collID,
				DataVersion:  &viewpb.DataVersion{StreamingVersion: 2},
				Shards: []*viewpb.DataViewOfShard{{
					Vchannel:   vchannel,
					Partitions: []*viewpb.DataViewOfPartition{{PartitionId: p1, SegmentIds: []int64{1}}},
				}},
			}, vchannel).
				SetQueryVersion(1).
				SetAssignments(map[int64]map[int64][]int64{10: {p1: {1}}}).
				SetLoadInfoVersion(v2).
				Build()
			v2View.Meta.State = viewpb.QueryViewState_QueryViewStateUp

			testSyncer := newReleasePartitionsTestSyncer()
			registry, err := coordview.RecoverShardViewRegistry(t.Context(), &fakeQueryViewCatalog{views: []*viewpb.QueryViewOfShard{v1View, v2View}}, testSyncer)
			require.NoError(t, err)
			t.Cleanup(registry.Close)
			readyChanges := newCollectionReadiness(store, registry)
			t.Cleanup(readyChanges.Close)

			collInfo := &metacache.CollectionInfo{
				ID:            collID,
				DatabaseID:    1,
				VChannelNames: []string{vchannel},
				Partitions:    []int64{p1, p2},
				Schema:        &schemapb.CollectionSchema{Name: "test_coll"},
			}
			s := &Server{
				qviewsRuntime: &qviewsRuntime{
					loadConfigStore:   store,
					shardViewRegistry: registry,
					readyChanges:      readyChanges,
				},
				meta: newViewMeta(collInfo),
			}
			s.UpdateStateCode(commonpb.StateCode_Healthy)

			// Real mutex-backed broadcaster enforcing mutual exclusion on the collection lock
			// between ReleasePartitions and concurrent ReleaseCollection!
			var collLock sync.Mutex
			var rpCloseCalls atomic.Int32
			var rcCloseCalls atomic.Int32
			var lockSeq atomic.Int32

			patches := []*mockey.Mocker{
				mockey.Mock((*Server).startBroadcastWithCollectionIDLock).To(func(_ *Server, _ context.Context, id int64) (broadcaster.BroadcastAPI, *metacache.CollectionInfo, error) {
					require.Equal(t, collID, id)
					collLock.Lock()
					seq := lockSeq.Add(1)
					if seq == 1 {
						return &mutexCollectionBroadcaster{
							mu:         &collLock,
							closeCalls: &rpCloseCalls,
							onBroadcast: func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
								t.Fatalf("non-broadcast %s path must not call Broadcast", scenario)
								return nil, nil
							},
						}, collInfo, nil
					}
					return &mutexCollectionBroadcaster{
						mu:         &collLock,
						closeCalls: &rcCloseCalls,
						onBroadcast: func(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
							// Simulate DropLoadConfig ack callback stopping planning.
							store.StopPlanning(collID)
							return nil, nil
						},
					}, collInfo, nil
				}).Build(),
			}
			if scenario == "unchanged message" {
				old := cfgV2.Clone()
				old.PartitionIDs = []int64{p1, p2}
				patches = append(patches,
					mockey.Mock((*Server).getCurrentLoadConfig).Return(qviewsCurrentLoadConfig(old)).Build(),
					mockey.Mock(job.GenerateAlterLoadConfigMessage).Return(nil, nil).Build(),
				)
			}
			for _, p := range patches {
				t.Cleanup(func() { p.UnPatch() })
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			rpDone := make(chan error, 1)
			go func() {
				_, rpErr := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{
					CollectionID: collID,
					PartitionIDs: []int64{p2},
				})
				rpDone <- rpErr
			}()

			// Wait until ReleasePartitions enters Stage 2 and releases the collection broadcast lock!
			require.Eventually(t, func() bool {
				return rpCloseCalls.Load() == 1
			}, 2*time.Second, 5*time.Millisecond, "non-broadcast ReleasePartitions must release collection lock before Stage 2")
			assertReadinessBlocked(t, rpDone)

			// Concurrent ReleaseCollection acquires the SAME collection mutex without blocking,
			// broadcasts DropLoadConfig (StopPlanning), and wakes waiting ReleasePartitions!
			rcDone := make(chan error, 1)
			go func() {
				_, rcErr := s.broadcastDropLoadConfigCollectionV2ForReleaseCollection(ctx, &querypb.ReleaseCollectionRequest{
					CollectionID: collID,
				}, false)
				rcDone <- rcErr
			}()

			select {
			case rcErr := <-rcDone:
				require.NoError(t, rcErr)
			case <-time.After(3 * time.Second):
				t.Fatal("concurrent ReleaseCollection deadlocked behind ReleasePartitions Stage 2")
			}

			select {
			case rpErr := <-rpDone:
				require.ErrorIs(t, rpErr, merr.ErrCollectionNotLoaded)
			case <-time.After(3 * time.Second):
				t.Fatal("ReleasePartitions did not wake after ReleaseCollection StopPlanning")
			}

			require.EqualValues(t, 1, rpCloseCalls.Load(), "ReleasePartitions broadcaster.Close must be called exactly once")
			require.EqualValues(t, 1, rcCloseCalls.Load(), "ReleaseCollection broadcaster.Close must be called exactly once")
		})
	}
}
