package recovery

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Reconstruct each process from etcd. The failure is injected at the last
// physical transaction, after partial metadata is already visible on disk.
func TestRecoveryRestartsInterruptedMigration(t *testing.T) {
	for _, restartTerm := range []int64{1, 2} {
		t.Run(fmt.Sprintf("term_%d", restartTerm), func(t *testing.T) {
			ctx := t.Context()
			client, _ := kvfactory.GetEtcdAndPath()
			store := etcdkv.NewEtcdKV(client, "migration-restart-"+uuid.NewString())
			t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
			root := catalogkv.NewCataLog(store)
			ch := types.PChannelInfo{Name: "test-pchannel", Term: 1}
			writer, err := root.ClaimRecoveryWriter(ctx, ch.Name, ch.Term)
			require.NoError(t, err)
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(root), resource.OptChunkManager(cm))
			t.Cleanup(resource.Resource().TimeTickInspector().Close)
			cp := &utility.WALCheckpoint{
				MessageID: walimplstest.NewTestMessageID(90), TimeTick: 900, Magic: 1, Term: 1,
				ReplicateConfig: &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: "source"}}},
			}
			meta := legacySchemaMigrationVChannel()
			alloc := &streamingpb.SegmentAssignmentMeta{CollectionId: 10, PartitionId: 20, SegmentId: 1, Vchannel: "v1", CheckpointTimeTick: 900, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, Stat: &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 60}}
			require.NoError(t, writer.SaveRecoverySnapshot(ctx, ch.Name, &metastore.WALRecoverySnapshot{
				VChannels: map[string]*streamingpb.VChannelMeta{"v1": meta}, SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{1: alloc}, ConsumeCheckpoint: cp.IntoProto(),
			}))
			open := func() *recoveryStorageImpl {
				position, err := root.GetConsumeCheckpoint(ctx, ch.Name)
				require.NoError(t, err)
				return newRecoveryStorage(ch, utility.NewWALCheckpointFromProto(position), WithWriterCatalog(writer))
			}
			seek := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: 100}
			dcSeek := seek
			reads := 0
			defer mockey.Mock((*recoveryStorageImpl).getLegacyVChannelCheckpoint).To(func(*recoveryStorageImpl, context.Context, string) (*utility.WALCheckpoint, []int64, error) {
				reads++
				return dcSeek, []int64{1}, nil
			}).Build().UnPatch()
			defer mockey.Mock((*recoveryStorageImpl).getLegacySegmentInfo).Return(legacySchemaMigrationSegment(60, 1), nil).Build().UnPatch()
			aligned := proto.CloneOf(meta.CollectionInfo.Schemas[2].Schema)
			aligned.Description = "aligned from Coord"
			defer mockey.Mock((*recoveryStorageImpl).describeCollectionSchema).Return(aligned, nil).Build().UnPatch()
			defer mockey.Mock(mockey.GetMethod(store, "MaxTxnOps")).Return(2).Build().UnPatch()
			var write func(*kv.ReliableWriteMetaKv, context.Context, map[string]string, []string, ...predicates.Predicate) error
			fail := mockey.Mock((*kv.ReliableWriteMetaKv).MultiSaveAndRemove).Origin(&write).To(func(k *kv.ReliableWriteMetaKv, ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
				// The migration publishes its checkpoint and deletes the anchor together.
				if len(removes) > 0 && len(saves) > 0 {
					return context.DeadlineExceeded
				}
				return write(k, ctx, saves, removes, guards...)
			}).Build()
			rs := open()
			err = rs.recoverRecoveryInfoFromMeta(ctx, ch)
			fail.UnPatch()
			rs.closeRecoveryResources()
			require.ErrorIs(t, err, context.DeadlineExceeded)
			legacy, err := root.GetConsumeCheckpoint(ctx, ch.Name)
			require.NoError(t, err)
			require.True(t, proto.Equal(cp.IntoProto(), legacy))
			anchor, err := root.GetLegacyReplayAnchor(ctx, ch.Name)
			require.NoError(t, err)
			require.True(t, proto.Equal(seek.IntoProto(), anchor))
			segs, err := root.ListSegmentAssignment(ctx, ch.Name)
			require.NoError(t, err)
			require.Len(t, segs, 1)
			require.EqualValues(t, 5, segs[0].GetStat().GetModifiedRows())

			ch.Term = restartTerm
			writer, err = root.ClaimRecoveryWriter(ctx, ch.Name, ch.Term)
			require.NoError(t, err)
			dcSeek = cp
			rs = open()
			err = rs.recoverRecoveryInfoFromMeta(ctx, ch)
			rs.closeRecoveryResources()
			require.NoError(t, err)
			published, err := root.GetConsumeCheckpoint(ctx, ch.Name)
			require.NoError(t, err)
			require.EqualValues(t, 2, published.RecoveryMagic)
			require.Zero(t, published.TimeTick)
			require.Equal(t, restartTerm, published.Term)
			require.True(t, proto.Equal(cp.ReplicateConfig, published.ReplicateConfig))
			require.EqualValues(t, 900, published.ControlCheckpointTimeTick)
			require.True(t, seek.MessageID.EQ(utility.NewWALCheckpointFromProto(published).MessageID))
			anchor, err = root.GetLegacyReplayAnchor(ctx, ch.Name)
			require.NoError(t, err)
			require.Nil(t, anchor)

			rs = open()
			defer rs.closeRecoveryResources()
			require.NoError(t, rs.recoverRecoveryInfoFromMeta(ctx, ch))
			require.Equal(t, 2, reads, "V2 restart must bypass DataCoord migration")
			barrier := newAckTestRecoveryBarrier(t, 1000, 95)
			stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 1), closed: make(chan struct{})}
			stream.ch <- barrier
			builder := &recordingRecoveryStreamBuilder{stream: stream}
			snapshot, err := rs.runBoundedRecovery(ctx, builder, barrier)
			require.NoError(t, err)
			require.True(t, seek.MessageID.EQ(builder.param.StartCheckpoint))
			require.True(t, proto.Equal(aligned, snapshot.WritePathRecovery.VChannels["v1"].Schema))
			require.EqualValues(t, 5, snapshot.WritePathRecovery.GrowingSegments[1].Stat.GetModifiedRows())
		})
	}
}

// A corrupt anchor or a failed metadata read must not publish V2. In
// particular the earlier durable anchor cannot be replaced by today's DC seek.
func TestMigrationAnchorErrors(t *testing.T) {
	catalog := &legacyMigrationCatalog{}
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(catalog))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	cp := &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), TimeTick: 90, Magic: 1}
	rs := newTestRecoveryStorage(t, cp)
	defer rs.closeRecoveryResources()
	read := mockey.Mock((*legacyMigrationCatalog).GetLegacyReplayAnchor).Return(nil, context.DeadlineExceeded).Build()
	migrated, err := rs.migrateLegacyRecoveryInfo(t.Context(), nil, nil)
	read.UnPatch()
	require.False(t, migrated)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	catalog.anchor = (&utility.WALCheckpoint{MessageID: rmq.NewRmqID(3), TimeTick: 30}).IntoProto()
	migrated, err = rs.migrateLegacyRecoveryInfo(t.Context(), nil, nil)
	require.False(t, migrated)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, cp.Magic, rs.checkpoint.Magic)
}

func TestMigrationRejectsInvalidRebuiltMetadataBeforePublish(t *testing.T) {
	rs := newTestRecoveryStorage(t, &utility.WALCheckpoint{MessageID: walimplstest.NewTestMessageID(10), Magic: 1})
	defer rs.closeRecoveryResources()
	// DataCoord-only assignments did not exist at initial validation.
	err := rs.persistLegacyRecoveryMigration(t.Context(), &metastore.WALRecoverySnapshot{
		SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{1: {SegmentId: 1}},
		ConsumeCheckpoint:  rs.checkpoint.IntoProto(),
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "missing collection owner")
}
