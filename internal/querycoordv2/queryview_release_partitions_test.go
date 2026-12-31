package querycoordv2

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metacache"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/querycoord"
	"github.com/milvus-io/milvus/internal/querycoordv2/job"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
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
				mockey.Mock((*Server).startBroadcastWithCollectionIDLock).Return(releasePartitionsBroadcaster{}, nil).Build(),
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
		mockey.Mock((*Server).startBroadcastWithCollectionIDLock).Return(stubBroadcaster{}, nil).Build(),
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

func TestSplitPreparingTargetsExcludedFromReleaseAndReadinessChecks(t *testing.T) {
	s, up := newHandoffServer(t)
	partitionPatch := mockey.Mock(catalogkv.Catalog.ReleasePartition).Return(nil).Build()
	t.Cleanup(func() { partitionPatch.UnPatch() })

	// Collection 1 has two serving shards (v0, v1) and two quiet preparing targets (t0, t1)
	// that intentionally have no QueryViews in shardViewRegistry.
	coll := &metacache.CollectionInfo{
		ID:            1,
		VChannelNames: []string{"v0", "v1", "t0", "t1"},
		ShardModulus:  2,
		ShardInfos: []*etcdpb.CollectionShardInfo{
			{State: etcdpb.ShardState_ShardSplitSourcePreparing},
			{State: etcdpb.ShardState_ShardNormal, Residues: []uint32{1}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{0}},
			{State: etcdpb.ShardState_ShardSplitTargetPreparing, Residues: []uint32{2}},
		},
	}
	s.meta = newViewMeta(coll)

	store := s.qviewsRuntime.loadConfigStore
	cfg := store.GetConfig(1).Clone()
	cfg.PartitionIDs = []int64{10}
	require.NoError(t, store.Put(t.Context(), cfg))
	up("v0", 1)
	up("v1", 1)

	// 1. collectionUsageManager.collectionReady uses PublishedReadVChannels and reports ready.
	usageMgr := &collectionUsageManager{s: s}
	require.True(t, usageMgr.collectionReady(1))

	// 2. GetImportLoadDemandRecorder uses PublishedReadVChannels and returns a non-nil recorder.
	require.NotNil(t, s.GetImportLoadDemandRecorder(t.Context(), 1))

	// 3. ReleasePartitions repeat/handoff wait uses PublishedReadVChannels and does not block on quiet t0/t1.
	patches := []*mockey.Mocker{
		mockey.Mock((*Server).startBroadcastWithCollectionIDLock).Return(releasePartitionsBroadcaster{}, nil).Build(),
		mockey.Mock(releasePartitionsBroadcaster.Close).To(func(releasePartitionsBroadcaster) {}).Build(),
	}
	for _, patch := range patches {
		t.Cleanup(func() { patch.UnPatch() })
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := s.broadcastAlterLoadConfigCollectionV2ForReleasePartitions(ctx, &querypb.ReleasePartitionsRequest{CollectionID: 1, PartitionIDs: []int64{20}})
	require.NoError(t, err)
}

type releasePartitionsBroadcaster struct{}

func (releasePartitionsBroadcaster) Broadcast(context.Context, message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
	panic("unpatched")
}
func (releasePartitionsBroadcaster) Close() { panic("unpatched") }
