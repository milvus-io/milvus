package recovery

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/dataview"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	catalogkv "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/growingruntime"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/idf"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/l0materializer"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	messageadaptor "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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
			defer mockey.Mock((*recoveryStorageImpl).getLegacyChannelRecoveryInfo).To(func(*recoveryStorageImpl, context.Context, string) (*utility.WALCheckpoint, []int64, error) {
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
				// Lose the reply after the last converted segment has reached etcd.
				if err := write(k, ctx, saves, removes, guards...); err != nil {
					return err
				}
				for key := range saves {
					if strings.HasSuffix(key, "/segment-assign/1") {
						return context.DeadlineExceeded
					}
				}
				return nil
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
			defer rs.closeRecoveryResources()
			require.NoError(t, err)
			published, err := root.GetConsumeCheckpoint(ctx, ch.Name)
			require.NoError(t, err)
			require.True(t, proto.Equal(cp.IntoProto(), published))
			require.EqualValues(t, 900, rs.checkpoint.ControlCheckpointTimeTick)
			anchor, err = root.GetLegacyReplayAnchor(ctx, ch.Name)
			require.NoError(t, err)
			require.True(t, proto.Equal(seek.IntoProto(), anchor))
			barrier := newAckTestRecoveryBarrier(t, 1000, 95)
			stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 1), closed: make(chan struct{})}
			stream.ch <- barrier
			builder := &recordingRecoveryStreamBuilder{stream: stream}
			snapshot, err := rs.runBoundedRecovery(ctx, builder, barrier)
			require.NoError(t, err)
			require.True(t, seek.MessageID.EQ(builder.param.StartCheckpoint))
			require.True(t, proto.Equal(aligned, snapshot.WritePathRecovery.VChannels["v1"].Schema))
			require.EqualValues(t, 5, snapshot.WritePathRecovery.GrowingSegments[1].Stat.GetModifiedRows())
			require.NoError(t, rs.persistDirtySnapshot(ctx, mlog.DebugLevel))
			published, err = root.GetConsumeCheckpoint(ctx, ch.Name)
			require.NoError(t, err)
			require.EqualValues(t, 2, published.RecoveryMagic)
			require.Equal(t, restartTerm, published.Term)
			require.Equal(t, barrier.TimeTick(), published.TimeTick)
			require.True(t, barrier.LastConfirmedMessageID().EQ(utility.NewWALCheckpointFromProto(published).MessageID))
			require.True(t, proto.Equal(cp.ReplicateConfig, published.ReplicateConfig))
			anchor, err = root.GetLegacyReplayAnchor(ctx, ch.Name)
			require.NoError(t, err)
			require.Nil(t, anchor)
			restarted := open()
			defer restarted.closeRecoveryResources()
			require.NoError(t, restarted.recoverRecoveryInfoFromMeta(ctx, ch))
			require.Equal(t, 2, reads, "a published v2 prefix bypasses migration")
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
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "missing collection owner")
}

// 3.0 removed SN allocations independently of the flusher. Recover from its
// catalog layout, then replay the old Creates through the writer's normal path.
func TestLegacyMigrationReplaysRetiredOriginalSegments(t *testing.T) {
	ctx := t.Context()
	client, _ := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, "migration-segments-"+uuid.NewString())
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	root := catalogkv.NewCataLog(store)
	ch := types.PChannelInfo{Name: "test-pchannel", Term: 2}
	writer, err := root.ClaimRecoveryWriter(ctx, ch.Name, ch.Term)
	require.NoError(t, err)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	resource.InitForTest(t, resource.OptStreamingNodeCatalog(root), resource.OptChunkManager(cm))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	cp := &utility.WALCheckpoint{Magic: utility.RecoveryMagicStreamingInitialized, TimeTick: 900, MessageID: rmq.NewRmqID(90)}
	vc := legacySchemaMigrationVChannel()
	require.NoError(t, writer.SaveRecoverySnapshot(ctx, ch.Name, &metastore.WALRecoverySnapshot{
		VChannels: map[string]*streamingpb.VChannelMeta{"v1": vc}, ConsumeCheckpoint: cp.IntoProto(),
	}))
	seekID := rmq.NewRmqID(1)
	coord, err := resource.Resource().MixCoordClient().GetWithContext(ctx)
	require.NoError(t, err)
	defer mockey.Mock(mockey.GetMethod(coord, "GetChannelRecoveryInfo")).Return(&datapb.GetChannelRecoveryInfoResponse{
		Status: merr.Success(), Info: &datapb.VchannelInfo{
			SeekPosition:      &msgpb.MsgPosition{MsgID: messageadaptor.MustGetMQWrapperIDFromMessage(seekID).Serialize(), Timestamp: 10, WALName: commonpb.WALName_RocksMQ},
			FlushedSegmentIds: []int64{1, 3, 4}, DroppedSegmentIds: []int64{2}, UnflushedSegmentIds: []int64{5},
		},
	}, nil).Build().UnPatch()
	durable := make(map[int64]*datapb.SegmentInfo)
	for id := int64(1); id <= 5; id++ {
		info := legacySchemaMigrationSegment(40, 1)
		info.ID, info.State, info.IsCreatedByStreaming = id, commonpb.SegmentState_Flushed, true
		durable[id] = info
	}
	durable[2].State = commonpb.SegmentState_Dropped
	durable[2].SealedAtDataVersion = &viewpb.DataVersion{StreamingVersion: 7}
	durable[3].CompactionFrom = []int64{2}
	durable[4].IsCreatedByStreaming = false
	durable[5].State = commonpb.SegmentState_Growing
	defer mockey.Mock(mockey.GetMethod(coord, "GetSegmentInfo")).To(func(_ context.Context, req *datapb.GetSegmentInfoRequest, _ ...grpc.CallOption) (*datapb.GetSegmentInfoResponse, error) {
		return &datapb.GetSegmentInfoResponse{Status: merr.Success(), Infos: []*datapb.SegmentInfo{durable[req.SegmentIDs[0]]}}, nil
	}).Build().UnPatch()
	committed := make(chan int64, 1)
	defer mockey.Mock(mockey.GetMethod(coord, "SaveBinlogPaths")).To(func(_ context.Context, req *datapb.SaveBinlogPathsRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
		if req.GetFlushed() {
			committed <- req.GetSegmentID()
		}
		return dataview.FlushResultStatus(&viewpb.DataVersion{StreamingVersion: 1}), nil
	}).Build().UnPatch()
	mockLegacySchemaLookup(t)
	rs := newRecoveryStorage(ch, cp, WithWriterCatalog(writer))
	defer rs.closeRecoveryResources()
	require.NoError(t, rs.recoverRecoveryInfoFromMeta(ctx, ch))
	segments, err := root.ListSegmentAssignment(ctx, ch.Name)
	require.NoError(t, err)
	assignments, err := segmentAssignmentMetaMap(segments)
	require.NoError(t, err)
	require.Len(t, assignments, 3)
	for _, id := range []int64{1, 2} {
		require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, assignments[id].GetState())
		require.EqualValues(t, 2, assignments[id].GetRecoveryVersion())
	}
	require.Empty(t, assignments[1].GetPersistedStorage().GetV2().GetBinlogs())
	require.NotEmpty(t, assignments[2].GetPersistedStorage().GetV2().GetBinlogs())
	require.True(t, proto.Equal(durable[2].SealedAtDataVersion, assignments[2].SealedAtDataVersion))
	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_SEALED, assignments[5].GetState())
	require.EqualValues(t, 5, assignments[5].GetStat().GetModifiedRows())
	require.NotEmpty(t, assignments[5].GetPersistedStorage().GetV2().GetBinlogs())
	stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 3), closed: make(chan struct{})}
	for _, id := range []int64{1, 2} {
		stream.ch <- message.NewCreateSegmentMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 10, PartitionId: 20, SegmentId: id, StorageVersion: 2}).
			WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable().WithTimeTick(uint64(20 + id)).
			WithLastConfirmed(seekID).IntoImmutableMessage(rmq.NewRmqID(id + 1))
	}
	barrier := message.NewRecoveryBarrierMessageBuilderV2().WithVChannel("").
		WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).
		MustBuildMutable().WithTimeTick(1000).WithLastConfirmed(rmq.NewRmqID(99)).IntoImmutableMessage(rmq.NewRmqID(100))
	stream.ch <- barrier
	snapshot, err := rs.runBoundedRecovery(ctx, &recordingRecoveryStreamBuilder{stream: stream}, barrier)
	require.NoError(t, err)
	require.NotContains(t, snapshot.WritePathRecovery.GrowingSegments, int64(1))
	require.NotContains(t, snapshot.WritePathRecovery.GrowingSegments, int64(2))
	select {
	case id := <-committed:
		require.EqualValues(t, 5, id, "only the unfinished allocation should issue a final flush")
	case <-time.After(5 * time.Second):
		t.Fatal("unfinished allocation was not flushed after replay")
	}
}

func TestMigrationActivationDrainsSmallDelete(t *testing.T) {
	for _, cancelFlush := range []bool{false, true} {
		t.Run(map[bool]string{false: "published", true: "canceled"}[cancelFlush], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client, _ := kvfactory.GetEtcdAndPath()
			store := etcdkv.NewEtcdKV(client, "migration-drain-"+uuid.NewString())
			defer func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) }()
			root := catalogkv.NewCataLog(store)
			ch := types.PChannelInfo{Name: "test-pchannel", Term: 1}
			writer, err := root.ClaimRecoveryWriter(ctx, ch.Name, ch.Term)
			require.NoError(t, err)
			seek := &utility.WALCheckpoint{MessageID: rmq.NewRmqID(10), TimeTick: 100, Magic: utility.RecoveryMagicStreamingInitialized, Term: 1}
			require.NoError(t, writer.SaveRecoverySnapshot(ctx, ch.Name, &metastore.WALRecoverySnapshot{ConsumeCheckpoint: seek.IntoProto(), LegacyReplayAnchor: seek.IntoProto()}))
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			resource.InitForTest(t, resource.OptStreamingNodeCatalog(root), resource.OptChunkManager(cm))
			defer resource.Resource().TimeTickInspector().Close()
			// This is the private inclusive checkpoint installed by legacy conversion.
			rs := newRecoveryStorage(ch, &utility.WALCheckpoint{MessageID: seek.MessageID, Magic: utility.RecoveryMagicRecoveryStorageV2, Term: 1}, WithWriterCatalog(writer))
			rs.cfg.ackStallTimeout = time.Hour
			// The checkpoint worker polls durable Summary progress independently of the ack stall timer.
			rs.cfg.persistInterval = 20 * time.Millisecond
			summary, err := rs.newSummaryManager(moduleapi.Runtime{Scheduler: rs.taskScheduler, Notifier: rs})
			require.NoError(t, err)
			require.NoError(t, summary.Restore(ctx))
			require.NoError(t, rs.initRecoveryModules(ctx, map[string]*streamingpb.VChannelMeta{"v1": legacySchemaMigrationVChannel()}, nil, summary))
			materialized := make(chan uint64, 1)
			defer mockey.Mock((*l0materializer.SyncMaterializer).Materialize).To(func(_ context.Context, req l0materializer.MaterializeRequest) error {
				if cancelFlush {
					cancel()
					return context.Canceled
				}
				materialized <- req.Entries[0].GetTimeTick()
				return nil
			}).Build().UnPatch()
			stream := &blockingRecoveryStream{ch: make(chan message.ImmutableMessage, 3), closed: make(chan struct{})}
			raw := message.MustAsImmutableDeleteMessageV1(newRecoveryTestDeleteMessage(t, "v1", 901))
			stream.ch <- message.NewDeleteMessageBuilderV1().WithVChannel("v1").WithHeader(raw.Header()).WithBody(raw.MustBody()).MustBuildMutable().WithTimeTick(901).WithLastConfirmed(seek.MessageID).IntoImmutableMessage(rmq.NewRmqID(11))
			// The migration writer inserts an explicit local FlushAll before the barrier.
			stream.ch <- message.NewFlushAllMessageBuilderV2().WithAllVChannel().WithUnreplicable().
				WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
				MustBuildMutable().WithTimeTick(950).WithLastConfirmed(rmq.NewRmqID(11)).IntoImmutableMessage(rmq.NewRmqID(12))
			barrier := message.NewRecoveryBarrierMessageBuilderV2().WithAllVChannel().WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).MustBuildMutable().WithTimeTick(1000).WithLastConfirmed(rmq.NewRmqID(12)).IntoImmutableMessage(rmq.NewRmqID(13))
			stream.ch <- barrier
			opened, _, err := rs.activate(ctx, &recordingRecoveryStreamBuilder{stream: stream}, barrier)
			if cancelFlush {
				require.ErrorIs(t, err, context.Canceled)
				anchor, err := root.GetLegacyReplayAnchor(t.Context(), ch.Name)
				require.NoError(t, err)
				require.NotNil(t, anchor)
				return
			}
			require.NoError(t, err)
			defer opened.Close()
			select {
			case tick := <-materialized:
				require.EqualValues(t, 901, tick)
			default:
				t.Fatal("migration returned before registering the replayed delete")
			}
			checkpoint, err := root.GetConsumeCheckpoint(ctx, ch.Name)
			require.NoError(t, err)
			require.EqualValues(t, utility.RecoveryMagicRecoveryStorageV2, checkpoint.GetRecoveryMagic())
			require.GreaterOrEqual(t, checkpoint.GetTimeTick(), uint64(901))
			anchor, err := root.GetLegacyReplayAnchor(ctx, ch.Name)
			require.NoError(t, err)
			require.Nil(t, anchor)
		})
	}
}

func TestLegacyPersistedStorageRejectsInvalidLogPath(t *testing.T) {
	info := &datapb.SegmentInfo{
		CollectionID: 1, PartitionID: 2, ID: 3, StorageVersion: storage.StorageV2,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogPath: "insert/11"}}}},
		Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: "bm25/invalid"}}}},
	}
	before := proto.CloneOf(info)
	persisted, err := legacyPersistedStorage(info)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Nil(t, persisted)
	require.True(t, proto.Equal(before, info))
}

// Feed the same 3.0 LogID-only snapshot into both consumers without a
// DataCoord round trip. Observe the native load boundary and read real BM25 data.
func TestLegacyCompressedSnapshotFeedsGrowingAndIDF(t *testing.T) {
	ctx := t.Context()
	params := paramtable.Get()
	dir := t.TempDir()
	oldType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(oldType)
	oldPath := params.LocalStorageCfg.Path.SwapTempValue(dir)
	defer params.LocalStorageCfg.Path.SwapTempValue(oldPath)
	oldLazy := params.QueryViewCfg.IDFLazyLoadSealedStats.SwapTempValue("true")
	defer params.QueryViewCfg.IDFLazyLoadSealedStats.SwapTempValue(oldLazy)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(dir))
	resource.InitForTest(t, resource.OptChunkManager(cm))
	t.Cleanup(resource.Resource().TimeTickInspector().Close)
	info := &datapb.SegmentInfo{
		CollectionID: 1, PartitionID: 2, ID: 3, StorageVersion: storage.StorageV2,
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 11, EntriesNum: 1}}}},
		Statslogs:     []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 12}}}},
		Bm25Statslogs: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogID: 13}}}},
	}
	persisted, err := legacyPersistedStorage(info)
	require.NoError(t, err)
	before := proto.CloneOf(persisted)
	schema := &schemapb.CollectionSchema{Name: "legacy_bm25", Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "1024"}}},
		{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
	}, Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}}}}
	view := walview.VChannelWALView{
		CollectionID: 1, VChannel: "v1", Schema: schema,
		RequiredFields: []*viewpb.LoadFieldConfig{{FieldId: 102}},
		SegmentSnapshot: walview.VisibleSegmentSnapshot{Segments: []walview.VisibleSegment{{
			SegmentID: 3, PartitionID: 2, Assignment: &streamingpb.SegmentAssignmentMeta{CollectionId: 1, PartitionId: 2, SegmentId: 3, PersistedStorage: persisted},
			Data: walview.SegmentSnapshotData{PersistedStorage: persisted},
		}}},
	}
	path := func(kind storage.BinlogType, field, logID int64) string {
		key, err := binlog.BuildLogPath(kind, 1, 2, 3, field, logID)
		require.NoError(t, err)
		return key
	}
	create := mockey.Mock(segcore.CreateCSegmentWithContext).To(func(_ context.Context, req *segcore.CreateCSegmentRequest) (segcore.CSegment, error) {
		require.Equal(t, path(storage.InsertBinlog, 100, 11), req.LoadInfo.BinlogPaths[0].Binlogs[0].LogPath)
		require.Equal(t, path(storage.StatsBinlog, 100, 12), req.LoadInfo.Statslogs[0].Binlogs[0].LogPath)
		require.Equal(t, path(storage.BM25Binlog, 102, 13), req.LoadInfo.Bm25Logs[0].Binlogs[0].LogPath)
		return nil, context.Canceled
	}).Build()
	defer create.UnPatch()
	growing, err := growingruntime.SnapshotBuilder{}.NewRuntime()
	require.NoError(t, err)
	defer growing.Close()
	require.ErrorIs(t, growing.Prepare(ctx, view), context.Canceled)
	require.Equal(t, 1, create.Times())

	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{7: 2})
	data, err := stats.Serialize()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, path(storage.BM25Binlog, 102, 13), data))
	decode := mockey.Mock((*storage.BM25Stats).DeserializeFromReader).Build()
	defer decode.UnPatch()
	module, err := idf.NewFutureProvider(resource.Resource().MixCoordClient(), idf.WithChunkManager(cm)).NewRuntime()
	require.NoError(t, err)
	defer module.Close()
	view.CaptureQueryView = func(_ *viewpb.QueryViewMeta, capture func(walview.VChannelWALView)) bool { capture(view); return true }
	require.NoError(t, module.Prepare(ctx, view))
	binding := module.(*idf.Runtime).BindView(&viewpb.QueryViewMeta{CollectionId: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}})
	defer binding.Release()
	require.NoError(t, binding.Prepare(ctx, nil))
	require.Equal(t, 1, decode.Times())
	require.True(t, proto.Equal(before, persisted))
}
