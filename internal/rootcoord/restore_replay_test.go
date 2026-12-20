package rootcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	kvrootcoord "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/rootcoord/tombstone"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/types"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type restoreReplayCoord struct{ types.MixCoord }

func (*restoreReplayCoord) DropCollectionDataView(context.Context, int64) error {
	panic("mock with mockey")
}

func newSnapshotRestoreReplay(t *testing.T) (*DDLCallback, message.BroadcastResultRestoreSnapshotMessageV2, func() *MetaTable) {
	t.Helper()
	ctx := t.Context()
	client, _ := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, "snapshot-replay-"+funcutil.RandomString(16))
	t.Cleanup(func() { require.NoError(t, store.RemoveWithPrefix(context.Background(), "")) })
	catalog := kvrootcoord.NewCatalog(store)
	require.NoError(t, catalog.CreateDatabase(ctx, model.NewDefaultDatabase(nil), 1))
	reload := func() *MetaTable {
		channel.ResetStaticPChannelStatsManager()
		mt, err := NewMetaTable(ctx, catalog, nil)
		require.NoError(t, err)
		return mt
	}
	t.Cleanup(channel.ResetStaticPChannelStatsManager)
	callback := &DDLCallback{Core: &Core{
		meta: reload(), mixCoord: &restoreReplayCoord{}, tombstoneSweeper: tombstone.NewTombstoneSweeper(),
		proxyClientManager: &proxyutil.ProxyClientManager{},
	}}
	t.Cleanup(callback.tombstoneSweeper.Close)
	create := collectionCreationWithSchemaVersion(7)
	body := create.Message.MustBody()
	header := create.Message.Header()
	header.PartitionIds = append(header.PartitionIds, 102)
	body.PartitionIDs = append(body.PartitionIDs, 102)
	body.PartitionNames = append(body.PartitionNames, "p")
	names := create.Message.BroadcastHeader().VChannels
	restore := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{
		CollectionId: 100, JobId: 500, SourceCollectionId: 99, SnapshotName: "snapshot", SnapshotId: 9001, PinId: 55,
	}).
		WithBody(&message.RestoreSnapshotMessageBody{CollectionHeader: header, Collection: body}).
		WithBroadcast(names, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(10)
	mockey.Mock((*DDLCallback).createCollectionShard).Return(nil).Build()
	mockey.Mock((*DDLCallback).ExpireCaches).Return(nil).Build()
	return callback, message.BroadcastResultRestoreSnapshotMessageV2{
		Message: message.MustAsBroadcastRestoreSnapshotMessageV2(replicatedShard(restore, names[0], 100).IntoBroadcastMutableMessage()),
		Results: create.Results,
	}, reload
}

// Reload the two-shard replica from the catalog before publication.
func replaySnapshotRestoreTarget(t *testing.T) (*DDLCallback, *MetaTable, []string) {
	t.Helper()
	callback, result, reload := newSnapshotRestoreReplay(t)
	require.NoError(t, callback.ApplyRestoreCollection(t.Context(), result))
	mt := reload()
	callback.meta = mt
	require.Equal(t, etcdpb.CollectionState_CollectionRestoring, mt.collID2Meta[100].State)
	require.Len(t, mt.collID2Meta[100].Partitions, 2)
	return callback, mt, result.Message.MustBody().GetCollection().GetVirtualChannelNames()
}

func TestRestoreReplayDropCollection(t *testing.T) {
	mockey.PatchConvey("a permanent replica failure keeps the target until replicated DropCollection", t, func() {
		ctx := t.Context()
		cb, restore, reload := newSnapshotRestoreReplay(t)
		require.NotNil(t, restore.Message.ReplicateHeader())
		source := snapshot.NewReplicaSnapshotTestMeta(t)
		data := snapshot.ReplicaSnapshotTestData()
		data.SnapshotInfo.CollectionId = 99
		require.NoError(t, source.SaveSnapshot(ctx, data))
		catalog := snapshot.SnapshotCatalogForTest(source)
		copies, err := copysegment.NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
		require.NoError(t, err)
		sm := snapshot.NewSnapshotManager(nil, source, copies, nil, nil, nil, nil, nil)
		sm.CollectionRestorer = cb.Core
		read := mockey.Mock((*snapshot.SnapshotMeta).ReadSnapshotDataByID).To(func(_ *snapshot.SnapshotMeta, _ context.Context, _ int64, _ string, _ bool, _ int64) (*snapshotstorage.SnapshotData, error) {
			require.True(t, source.IsPinActive(55))
			return nil, merr.ErrDataIntegrity
		}).Build()
		require.NoError(t, sm.ApplyRestoreCollection(ctx, restore))
		require.NoError(t, sm.ApplyRestoreCollection(ctx, restore))
		require.Equal(t, 1, read.Times())
		require.False(t, source.IsPinActive(55))
		copies, err = copysegment.NewCopySegmentMeta(ctx, catalog, nil, nil, source, nil)
		require.NoError(t, err)
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(ctx, 500).GetState())
		mt := reload()
		cb.meta = mt
		coll := mt.collID2Meta[100]
		require.Equal(t, etcdpb.CollectionState_CollectionRestoring, coll.State)
		require.ErrorIs(t, cb.CheckRestoreTargetAbsent(ctx, coll.DBName, coll.Name), merr.ErrParameterInvalid)
		require.Equal(t, 1, mt.availableCollectionCount)
		channels := coll.VirtualChannelNames
		control := funcutil.GetControlChannel("replica")
		raw := message.NewDropCollectionMessageBuilderV1().WithHeader(&message.DropCollectionMessageHeader{CollectionId: 100, DbId: 1}).
			WithBody(&message.DropCollectionRequest{CollectionID: 100, CollectionName: "wal_schema"}).
			WithBroadcast(append(channels, control), message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(11)
		result := message.BroadcastResultDropCollectionMessageV1{
			Message: message.MustAsBroadcastDropCollectionMessageV1(replicatedShard(raw, control, 200).IntoBroadcastMutableMessage()),
			Results: map[string]*message.AppendResult{control: {TimeTick: 200}, channels[0]: {TimeTick: 201}, channels[1]: {TimeTick: 202}},
		}
		sub := mockey.Mock(registry.CallMessageAckCallback).Return(nil).Build()
		drop := mockey.Mock((*restoreReplayCoord).DropVirtualChannel).Return(&datapb.DropVirtualChannelResponse{Status: merr.Success()}, nil).Build()
		views := mockey.Mock((*restoreReplayCoord).DropCollectionDataView).Return(merr.ErrServiceUnavailable).Build()
		refresh := mockey.Mock((*proxyutil.ProxyClientManager).RefreshPolicyInfoCache).Return(nil).Build()
		require.NotNil(t, result.Message.ReplicateHeader())
		alter := mockey.Mock((*kvrootcoord.Catalog).AlterCollection).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, cb.dropCollectionV1AckCallback(ctx, result), merr.ErrServiceUnavailable)
		require.Equal(t, etcdpb.CollectionState_CollectionRestoring, mt.collID2Meta[100].State)
		require.Zero(t, views.Times())
		require.Equal(t, 1, mt.availableCollectionCount)
		alter.UnPatch()
		require.ErrorIs(t, cb.dropCollectionV1AckCallback(ctx, result), merr.ErrServiceUnavailable)
		require.Equal(t, etcdpb.CollectionState_CollectionDropping, mt.collID2Meta[100].State)
		require.Equal(t, 6, sub.Times())
		require.Equal(t, 1, views.Times())
		views.Return(nil)
		drop.Return(nil, merr.ErrServiceUnavailable)
		require.ErrorIs(t, cb.dropCollectionV1AckCallback(ctx, result), merr.ErrServiceUnavailable)
		drop.Return(&datapb.DropVirtualChannelResponse{Status: merr.Success()}, nil)
		before := drop.Times()
		require.NoError(t, cb.dropCollectionV1AckCallback(ctx, result))
		require.Equal(t, before+2, drop.Times())
		require.Equal(t, 1, refresh.Times())
		require.Zero(t, mt.availableCollectionCount)
		require.Zero(t, mt.generalCnt)
		require.ErrorIs(t, cb.CheckRestoreTargetAbsent(ctx, coll.DBName, coll.Name), merr.ErrCollectionNotFound)
		require.NoError(t, mt.RemoveCollection(ctx, 100, 300))
		before = views.Times()
		refresh.Return(merr.ErrServiceUnavailable) // Policy refresh is best effort.
		require.NoError(t, cb.dropCollectionV1AckCallback(ctx, result))
		require.NotContains(t, mt.collID2Meta, int64(100))
		require.Equal(t, before+1, views.Times(), "cleanup retries even after tombstone removal")
	})
}

func TestRestoreReplayDropPartition(t *testing.T) {
	for _, mode := range []message.BroadcastAckMode{message.BroadcastAckModeBarrier, message.BroadcastAckModeSyncUp, message.BroadcastAckModeNone} {
		t.Run(mode.String(), func(t *testing.T) {
			mockey.PatchConvey("shard retirement and metadata commit both wait for publication", t, func() {
				ctx := t.Context()
				cb, mt, channels := replaySnapshotRestoreTarget(t)
				control := funcutil.GetControlChannel("replica")
				raw := message.NewDropPartitionMessageBuilderV1().WithHeader(&message.DropPartitionMessageHeader{CollectionId: 100, PartitionId: 102}).
					WithBody(&message.DropPartitionRequest{PartitionName: "p"}).
					WithBroadcast(append(channels, control), message.OptBuildBroadcastAckMode(mode)).MustBuildBroadcast().WithBroadcastID(12)
				dc, err := meta.NewMemoryMeta(t)
				require.NoError(t, err)
				all := message.BroadcastResultDropPartitionMessageV1{
					Message: message.MustAsBroadcastDropPartitionMessageV1(replicatedShard(raw, control, 200).IntoBroadcastMutableMessage()),
					Results: map[string]*message.AppendResult{control: {TimeTick: 200}, channels[0]: {TimeTick: 201}, channels[1]: {TimeTick: 202}},
				}
				for i, name := range channels {
					require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
						ID: int64(300 + i), CollectionID: 100, PartitionID: 102, InsertChannel: name, State: commonpb.SegmentState_Flushed, IsImporting: true,
					})))
				}
				notify := mockey.Mock((*restoreReplayCoord).NotifyDropPartition).To(func(_ *restoreReplayCoord, ctx context.Context, ch string, id int64, partitions []int64, tick uint64) error {
					require.EqualValues(t, 100, id)
					require.Contains(t, channels, ch)
					require.Equal(t, all.Results[ch].TimeTick, tick)
					return dc.DropPartitionSegmentsAt(ctx, ch, partitions, tick)
				}).Build()
				require.ErrorIs(t, cb.dropPartitionV1AckCallback(ctx, all), merr.ErrServiceNotReady)
				require.ErrorIs(t, mt.DropPartition(ctx, 100, 102, 200), merr.ErrServiceNotReady)
				require.Zero(t, notify.Times())
				require.True(t, dc.GetSegment(ctx, 300).GetIsImporting())
				require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 300).GetState())
				require.NoError(t, dc.UpdateSegmentsInfo(ctx, meta.UpdateIsImporting(300, false), meta.UpdateIsImporting(301, false)))
				require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
				// Even a versioned legacy checkpoint must retire its shard at AckAll.
				if mode == message.BroadcastAckModeBarrier {
					all.Results[channels[0]].AckDataVersion = &viewpb.DataVersion{CompactVersion: 1}
				}
				require.NoError(t, cb.dropPartitionV1AckCallback(ctx, all))
				require.Equal(t, 2, notify.Times())
				require.NoError(t, cb.dropPartitionV1AckCallback(ctx, all))
				require.Equal(t, 4, notify.Times())
				for _, id := range []int64{300, 301} {
					require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, id).GetState())
				}
				view, _ := mt.CollectionSource().GetCollection(100)
				require.Equal(t, []int64{102}, view.DroppingPartitions)
				require.Equal(t, []int64{101}, view.Partitions)
			})
		})
	}
}

func TestRestoreReplayTruncate(t *testing.T) {
	mockey.PatchConvey("AckAll applies both local cuts after restore publication", t, func() {
		ctx := t.Context()
		cb, mt, channels := replaySnapshotRestoreTarget(t)
		control := funcutil.GetControlChannel("replica")
		raw := message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 100}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			WithBroadcast(append(channels, control), message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(13)
		all := message.BroadcastResultTruncateCollectionMessageV2{
			Message: message.MustAsBroadcastTruncateCollectionMessageV2(replicatedShard(raw, control, 200).IntoBroadcastMutableMessage()),
			Results: map[string]*message.AppendResult{control: {TimeTick: 200}, channels[0]: {TimeTick: 201}, channels[1]: {TimeTick: 202}},
		}
		dc, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		for i, ch := range []string{channels[0], channels[1], channels[0]} {
			require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: int64(300 + i), CollectionID: 100, PartitionID: 101, InsertChannel: ch, State: commonpb.SegmentState_Flushed,
				DmlPosition: &msgpb.MsgPosition{ChannelName: ch, Timestamp: uint64(200 + i)},
			})))
		}
		drop := mockey.Mock((*restoreReplayCoord).DropSegmentsByTime).To(func(_ *restoreReplayCoord, ctx context.Context, id int64, cuts map[string]uint64) error {
			require.EqualValues(t, 100, id)
			require.Equal(t, map[string]uint64{channels[0]: 201, channels[1]: 202}, cuts)
			for ch, cut := range cuts {
				require.NoError(t, dc.TruncateChannelByTime(ctx, ch, cut))
			}
			return nil
		}).Build()
		refresh := mockey.Mock((*qvresource.Resources).Refresh).Return(nil).Build()
		require.ErrorIs(t, cb.truncateCollectionV2AckCallback(ctx, all), merr.ErrServiceNotReady)
		require.Zero(t, drop.Times()+refresh.Times())
		require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
		require.Empty(t, common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap()[common.CollectionOnTruncatingKey])
		require.Zero(t, drop.Times())
		all.Results[channels[0]].AckDataVersion = &viewpb.DataVersion{CompactVersion: 1}
		require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 300).GetState())
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
		require.Equal(t, 1, drop.Times())
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 300).GetState())
		all.Results[channels[1]].AckDataVersion = &viewpb.DataVersion{CompactVersion: 2}
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
		require.Equal(t, 2, drop.Times())
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 301).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 302).GetState())
		require.EqualValues(t, 201, mt.collID2Meta[100].ShardInfos[channels[0]].LastTruncateTimeTick)
		view, _ := mt.CollectionSource().GetCollection(100)
		require.Equal(t, map[string]uint64{channels[0]: 201, channels[1]: 202}, view.LastTruncateTimeTicks)
	})
}

func TestRestoreReplayLegacyReplicaTruncatePublication(t *testing.T) {
	mockey.PatchConvey("SYNC_UP retires data only after replica publication and clears the legacy guard", t, func() {
		ctx := t.Context()
		cb, mt, channels := replaySnapshotRestoreTarget(t)
		raw := message.NewTruncateCollectionMessageBuilderV2().
			WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 100}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(21)
		all := message.BroadcastResultTruncateCollectionMessageV2{
			Message: message.MustAsBroadcastTruncateCollectionMessageV2(replicatedShard(raw, channels[0], 201).IntoBroadcastMutableMessage()),
			Results: map[string]*message.AppendResult{channels[0]: {TimeTick: 201}, channels[1]: {TimeTick: 202}},
		}
		drop := mockey.Mock((*restoreReplayCoord).DropSegmentsByTime).Return(nil).Build()
		mockey.Mock((*qvresource.Resources).Refresh).Return(nil).Build()
		require.ErrorIs(t, cb.truncateCollectionV2AckCallback(ctx, all), merr.ErrServiceNotReady)
		require.Zero(t, drop.Times())
		require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
		require.NoError(t, mt.BeginTruncateCollection(ctx, 100))
		require.Equal(t, "1", common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap()[common.CollectionOnTruncatingKey])
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
		require.Equal(t, 1, drop.Times())
		require.Empty(t, common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap()[common.CollectionOnTruncatingKey])
	})
}

func TestRestoreDropSerializesWithCompletion(t *testing.T) {
	mockey.PatchConvey("completion cannot overwrite a durable drop before publication", t, func() {
		ctx := t.Context()
		_, mt, _ := replaySnapshotRestoreTarget(t)
		done := make(chan error, 1)
		var save func(*MetaTable, context.Context, *model.Collection, Timestamp) error
		mockey.Mock((*MetaTable).saveCollectionDroppingLocked).Origin(&save).To(func(m *MetaTable, ctx context.Context, coll *model.Collection, ts Timestamp) error {
			if err := save(m, ctx, coll, ts); err != nil {
				return err
			}
			// A shared lock here would let completion queue for the gap
			// between the catalog write and publication in collID2Meta.
			if m.ddLock.TryRLock() {
				m.ddLock.RUnlock()
				t.Fatal("drop persisted without the exclusive metadata lock")
			}
			started := make(chan struct{})
			go func() {
				close(started)
				done <- m.CompleteRestoreCollection(ctx, 100)
			}()
			<-started
			return nil
		}).Build()
		require.NoError(t, mt.DropCollection(ctx, 100, 200))
		require.ErrorIs(t, <-done, merr.ErrServiceNotReady)
		coll := mt.collID2Meta[100]
		durable, err := mt.catalog.GetCollectionByID(ctx, coll.DBID, typeutil.MaxTimestamp, 100)
		require.NoError(t, err)
		require.Equal(t, etcdpb.CollectionState_CollectionDropping, durable.State)
		require.Equal(t, durable.State, coll.State)
		require.Equal(t, durable.UpdateTimestamp, coll.UpdateTimestamp)
	})
}
