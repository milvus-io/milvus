package streamingnode

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// Interrupt every transaction boundary, then reopen the catalog as a new owner.
// Even a single channel's schemas can exceed the transaction limit.
func TestRecoverySnapshotSchemaPublication(t *testing.T) {
	for _, existing := range []bool{false, true} {
		for _, limit := range []int{1, 2, 128} {
			batches := 1
			if limit < 5 { // Two schemas, a base, a segment, and the global checkpoint.
				batches = (4+limit-1)/limit + 1
			}
			for completed := 0; completed <= batches; completed++ {
				t.Run(fmt.Sprintf("existing=%t/limit=%d/completed=%d", existing, limit, completed), func(t *testing.T) {
					ctx := context.Background()
					client, _ := kvfactory.GetEtcdAndPath()
					store := etcdkv.NewEtcdKV(client, "schema-publication-"+uuid.NewString())
					t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(ctx, "")) })
					catalog := claimWriter(t, NewCataLog(store), "p1", 1)
					cp := &streamingpb.WALCheckpoint{TimeTick: 100, Term: 1}
					require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp}))
					old := &streamingpb.VChannelMeta{
						Vchannel: "v1", CheckpointTimeTick: 100,
						State: streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
						CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1, Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
							CheckpointTimeTick: 100, Schema: &schemapb.CollectionSchema{Version: 1},
							State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
						}}},
					}
					if existing {
						require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
							ConsumeCheckpoint: cp, VChannels: map[string]*streamingpb.VChannelMeta{"v1": old},
						}))
					}
					next := proto.Clone(old).(*streamingpb.VChannelMeta)
					next.CheckpointTimeTick = 200
					next.CollectionInfo.Schemas = append(next.CollectionInfo.Schemas, &streamingpb.CollectionSchemaOfVChannel{
						CheckpointTimeTick: 200, Schema: &schemapb.CollectionSchema{Version: 2},
						State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					})
					snapshot := &metastore.WALRecoverySnapshot{
						ConsumeCheckpoint: &streamingpb.WALCheckpoint{TimeTick: 200, Term: 1},
						VChannels:         map[string]*streamingpb.VChannelMeta{"v1": next},
						SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{1: {
							SegmentId: 1, Vchannel: "v1", CheckpointTimeTick: 200,
						}},
					}
					limitPatch := mockey.Mock(mockey.GetMethod(store, "MaxTxnOps")).Return(limit).Build()
					t.Cleanup(func() { limitPatch.UnPatch() })
					calls := 0
					failure := merr.WrapErrIoFailedReason("interrupted snapshot")
					var write func(*recoverySnapshotKV, context.Context, map[string]string, []string, ...predicates.Predicate) error
					patch := mockey.Mock((*recoverySnapshotKV).MultiSaveAndRemove).Origin(&write).To(
						func(k *recoverySnapshotKV, ctx context.Context, saves map[string]string, removes []string, preds ...predicates.Predicate) error {
							calls++
							if calls > completed {
								return failure
							}
							return write(k, ctx, saves, removes, preds...)
						}).Build()
					t.Cleanup(func() { patch.UnPatch() })
					err := catalog.SaveRecoverySnapshot(ctx, "p1", snapshot)
					if completed < batches {
						require.ErrorIs(t, err, failure)
					} else {
						require.NoError(t, err)
					}
					patch.UnPatch()

					// Recovery claims ownership before loading partially published components.
					reopened := claimWriter(t, NewCataLog(store), "p1", 2)
					recoveredCP, err := reopened.GetConsumeCheckpoint(ctx, "p1")
					require.NoError(t, err)
					if completed < batches {
						require.Equal(t, uint64(100), recoveredCP.TimeTick)
					} else {
						require.Equal(t, uint64(200), recoveredCP.TimeTick)
					}
					recoveredCP.Term = 2
					require.NoError(t, reopened.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{ConsumeCheckpoint: recoveredCP}))
					channels, err := reopened.ListVChannel(ctx, "p1")
					require.NoError(t, err)
					basePublished := completed == batches || (limit < 5 && completed*limit >= 3)
					if basePublished {
						require.Len(t, channels, 1)
						require.True(t, proto.Equal(next, channels[0]), "published base must have all its schemas")
					} else if existing {
						require.Len(t, channels, 1)
						require.True(t, proto.Equal(old, channels[0]), "future schemas must not leak into the old base")
					} else {
						require.Empty(t, channels, "orphan schemas do not publish a channel")
					}
					segments, err := reopened.ListSegmentAssignment(ctx, "p1")
					require.NoError(t, err)
					if !basePublished {
						require.Empty(t, segments, "segments cannot precede their base and schemas")
					}

					// Replayed state can overwrite uncommitted schemas and publish normally.
					snapshot.ConsumeCheckpoint.Term = 2
					require.NoError(t, reopened.SaveRecoverySnapshot(ctx, "p1", snapshot))
					channels, err = reopened.ListVChannel(ctx, "p1")
					require.NoError(t, err)
					require.Len(t, channels, 1)
					require.True(t, proto.Equal(next, channels[0]))
				})
			}
		}
	}
}

func TestCatalogRejectsBaseWithOnlyFutureSchemas(t *testing.T) {
	catalog := newTestEtcdCatalog(t, t.Name())
	meta := &streamingpb.VChannelMeta{
		Vchannel: "v1", CheckpointTimeTick: 100,
		CollectionInfo: &streamingpb.CollectionInfoOfVChannel{Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
			CheckpointTimeTick: 200, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
		}}},
	}
	require.NoError(t, catalog.SaveRecoverySnapshot(context.Background(), "p1", &metastore.WALRecoverySnapshot{
		VChannels: map[string]*streamingpb.VChannelMeta{"v1": meta},
	}))
	_, err := catalog.ListVChannel(context.Background(), "p1")
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "missing schemas")
}

func TestLegacyMigrationPublishesCheckpointAfterComponentBatches(t *testing.T) {
	for completed := 0; completed <= 5; completed++ {
		t.Run(fmt.Sprint(completed), func(t *testing.T) {
			ctx := t.Context()
			client, _ := kvfactory.GetEtcdAndPath()
			store := etcdkv.NewEtcdKV(client, "legacy-migration-"+uuid.NewString())
			t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
			old := &streamingpb.WALCheckpoint{TimeTick: 900, Term: 1, RecoveryMagic: 1}
			// Pre-migration metadata exists without a writer-term key.
			segment, err := proto.Marshal(&streamingpb.SegmentAssignmentMeta{SegmentId: 1})
			require.NoError(t, err)
			require.NoError(t, store.MultiSave(ctx, map[string]string{
				buildConsumeCheckpointKey("p"):    checkpointBytesOf(t, old),
				buildSegmentAssignmentKey("p", 1): string(segment),
			}))
			catalog := claimWriter(t, NewCataLog(store), "p", 1)
			limit := mockey.Mock(mockey.GetMethod(store, "MaxTxnOps")).Return(2).Build()
			defer limit.UnPatch()
			snapshot := &metastore.WALRecoverySnapshot{
				FinishLegacyMigration: true,
				LegacyReplayAnchor:    &streamingpb.WALCheckpoint{TimeTick: 100},
				ConsumeCheckpoint:     &streamingpb.WALCheckpoint{Term: 1, RecoveryMagic: 2, TimeTick: 1000},
				RemovedSegmentIDs:     []int64{1},
				SegmentAssignments:    map[int64]*streamingpb.SegmentAssignmentMeta{2: {SegmentId: 2}, 3: {SegmentId: 3}, 4: {SegmentId: 4}},
			}
			count := 0
			var original func(*recoverySnapshotKV, context.Context, map[string]string, []string, ...predicates.Predicate) error
			patch := mockey.Mock((*recoverySnapshotKV).MultiSaveAndRemove).Origin(&original).To(func(k *recoverySnapshotKV, ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
				count++
				if count > completed {
					return context.DeadlineExceeded
				}
				return original(k, ctx, saves, removes, guards...)
			}).Build()
			defer patch.UnPatch()
			err = catalog.SaveRecoverySnapshot(ctx, "p", snapshot)
			patch.UnPatch()
			reopened := claimWriter(t, NewCataLog(store), "p", 2)
			cp, readErr := reopened.GetConsumeCheckpoint(ctx, "p")
			require.NoError(t, readErr)
			anchor, readErr := reopened.GetLegacyReplayAnchor(ctx, "p")
			require.NoError(t, readErr)
			if completed < 5 {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.True(t, proto.Equal(old, cp))
				if completed == 0 {
					require.Nil(t, anchor)
				} else {
					require.True(t, proto.Equal(snapshot.LegacyReplayAnchor, anchor))
				}
				// Take ownership and retry the partially applied delta.
				cp.Term++
				require.NoError(t, reopened.SaveRecoverySnapshot(ctx, "p", &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp}))
				require.Error(t, catalog.SaveRecoverySnapshot(ctx, "p", snapshot))
				snapshot.ConsumeCheckpoint.Term = cp.Term
				require.NoError(t, reopened.SaveRecoverySnapshot(ctx, "p", snapshot))
			} else {
				require.NoError(t, err)
			}
			cp, err = reopened.GetConsumeCheckpoint(ctx, "p")
			require.NoError(t, err)
			require.True(t, proto.Equal(snapshot.ConsumeCheckpoint, cp))
			anchor, err = reopened.GetLegacyReplayAnchor(ctx, "p")
			require.NoError(t, err)
			require.Nil(t, anchor)
			segments, err := reopened.ListSegmentAssignment(ctx, "p")
			require.NoError(t, err)
			require.Len(t, segments, 3)
		})
	}
}

func TestRetiredSplitSourceCompactionChunkedFallbackNeverOrphansUncompactedBase(t *testing.T) {
	const vc = "p1_10v0"
	for _, replicaGC := range []bool{false, true} {
		// 1 VChannelBaseMetas save + 2 RemovedVChannelSchemas deletes (+ 1 ConsumeCheckpoint save on writer path).
		totalBatches := 4
		if replicaGC {
			totalBatches = 3
		}
		for completed := 0; completed <= totalBatches; completed++ {
			t.Run(fmt.Sprintf("replicaGC=%t/completed=%d", replicaGC, completed), func(t *testing.T) {
				ctx := t.Context()
				client, _ := kvfactory.GetEtcdAndPath()
				store := etcdkv.NewEtcdKV(client, "retired-split-chunked-"+uuid.NewString())
				t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })

				if replicaGC {
					topo := streamingcoord.NewReplicaTopologyCatalog(store)
					require.NoError(t, topo.Save(ctx, nil, &streamingpb.WALReplicaTopology{Pchannel: "p1", Revision: 5}))
				}

				catalog := claimWriter(t, NewCataLog(store), "p1", 1)
				cp1 := &streamingpb.WALCheckpoint{TimeTick: 100, Term: 1}
				initial := &streamingpb.VChannelMeta{
					Vchannel:           vc,
					State:              streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
					CheckpointTimeTick: 100,
					CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
						CollectionId: 10,
						Partitions: []*streamingpb.PartitionInfoOfVChannel{
							{PartitionId: 100, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
						},
						Schemas: []*streamingpb.CollectionSchemaOfVChannel{
							{CheckpointTimeTick: 10, Schema: &schemapb.CollectionSchema{Version: 1}, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL},
							{CheckpointTimeTick: 50, Schema: &schemapb.CollectionSchema{Version: 2}, State: streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL},
						},
					},
					Split: &streamingpb.VChannelSplitState{
						SplitTaskId:    7,
						SourceVchannel: vc,
						SwitchTimeTick: 80,
					},
				}
				require.NoError(t, catalog.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
					ConsumeCheckpoint: cp1,
					VChannels:         map[string]*streamingpb.VChannelMeta{vc: initial},
				}))

				compactBase := proto.CloneOf(initial)
				compactBase.CollectionInfo.Partitions = nil
				compactBase.CollectionInfo.Schemas = nil
				compaction := &metastore.WALRecoverySnapshot{
					VChannelBaseMetas:      map[string]*streamingpb.VChannelMeta{vc: compactBase},
					RemovedVChannelSchemas: map[string][]uint64{vc: {10, 50}},
				}
				if replicaGC {
					compaction.CleanupRevision = 5
				} else {
					compaction.ConsumeCheckpoint = &streamingpb.WALCheckpoint{TimeTick: 120, Term: 1}
				}

				limitPatch := mockey.Mock(mockey.GetMethod(store, "MaxTxnOps")).Return(1).Build()
				defer limitPatch.UnPatch()

				calls := 0
				failure := merr.WrapErrIoFailedReason("interrupted retired split compaction")
				var write func(*recoverySnapshotKV, context.Context, map[string]string, []string, ...predicates.Predicate) error
				patch := mockey.Mock((*recoverySnapshotKV).MultiSaveAndRemove).Origin(&write).To(
					func(k *recoverySnapshotKV, ctx context.Context, saves map[string]string, removes []string, preds ...predicates.Predicate) error {
						calls++
						if calls > completed {
							return failure
						}
						return write(k, ctx, saves, removes, preds...)
					}).Build()
				err := catalog.SaveRecoverySnapshot(ctx, "p1", compaction)
				patch.UnPatch()
				if completed < totalBatches {
					require.ErrorIs(t, err, failure)
				} else {
					require.NoError(t, err)
				}

				// At EVERY crash point, ListVChannel MUST succeed without ErrDataIntegrity.
				reopened := claimWriter(t, NewCataLog(store), "p1", 2)
				channels, listErr := reopened.ListVChannel(ctx, "p1")
				require.NoError(t, listErr)
				require.Len(t, channels, 1)
				if completed >= 3 {
					require.True(t, metautil.IsCompactSplitTombstone(channels[0]))
				}

				// Retrying the compaction to completion leaves a clean compact split tombstone.
				if !replicaGC {
					compaction.ConsumeCheckpoint.Term = 2
				}
				require.NoError(t, reopened.SaveRecoverySnapshot(ctx, "p1", compaction))
				channels, listErr = reopened.ListVChannel(ctx, "p1")
				require.NoError(t, listErr)
				require.Len(t, channels, 1)
				require.True(t, metautil.IsCompactSplitTombstone(channels[0]))
			})
		}
	}
}
