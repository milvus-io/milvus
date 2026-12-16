package rootcoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	dataddl "github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	kvrootcoord "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/rootcoord/tombstone"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/types"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

type retirementCoord struct{ types.MixCoord }

func replicatedShard(msg message.BroadcastMutableMessage, channel string, tick uint64) message.ImmutableMessage {
	for _, part := range msg.SplitIntoMutableMessage() {
		if part.VChannel() == channel {
			return part.WithReplicateHeader(&message.ReplicateHeader{
				ClusterID: "primary", MessageID: rmq.NewRmqID(2), LastConfirmedMessageID: rmq.NewRmqID(1), TimeTick: tick + 1000,
			}).WithTimeTick(tick).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(2))
		}
	}
	panic("missing test shard")
}

func replayRestoringTarget(t *testing.T) (*DDLCallback, *MetaTable, []string) {
	t.Helper()
	ctx := t.Context()
	client, _ := kvfactory.GetEtcdAndPath()
	store := etcdkv.NewEtcdKV(client, "retirement-replay-"+funcutil.RandomString(16))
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
		meta: reload(), mixCoord: &retirementCoord{}, tombstoneSweeper: tombstone.NewTombstoneSweeper(),
		proxyClientManager: &proxyutil.ProxyClientManager{},
	}}
	t.Cleanup(callback.tombstoneSweeper.Close)
	create := collectionCreationWithSchemaVersion(7)
	body := create.Message.MustBody()
	header := create.Message.Header()
	header.PartitionIds = append(header.PartitionIds, 102)
	body.PartitionIDs = append(body.PartitionIDs, 102)
	body.PartitionNames = append(body.PartitionNames, "p")

	coll := newCollectionModelWithMessage(header, body, create)
	coll.State = etcdpb.CollectionState_CollectionRestoring
	mockey.Mock((*DDLCallback).ExpireCaches).Return(nil).Build()
	require.NoError(t, callback.meta.AddCollection(ctx, coll))
	mt := reload()
	callback.meta = mt
	require.Equal(t, etcdpb.CollectionState_CollectionRestoring, mt.collID2Meta[100].State)
	require.Len(t, mt.collID2Meta[100].Partitions, 2)
	return callback, mt, body.VirtualChannelNames
}

func TestDropPartitionAckAllReplay(t *testing.T) {
	for _, mode := range []message.BroadcastAckMode{message.BroadcastAckModeSyncUp, message.BroadcastAckModeNone} {
		t.Run(mode.String(), func(t *testing.T) {
			mockey.PatchConvey("shard retirement and metadata commit both wait for publication", t, func() {
				ctx := t.Context()
				cb, mt, channels := replayRestoringTarget(t)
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
				var notifyErr error
				notify := mockey.Mock((*retirementCoord).NotifyDropPartition).To(func(_ *retirementCoord, ctx context.Context, ch string, id int64, partitions []int64) error {
					require.EqualValues(t, 100, id)
					require.Contains(t, channels, ch)
					require.Equal(t, []int64{102}, partitions)
					if notifyErr != nil {
						return notifyErr
					}
					return dc.DropPartitionSegmentsInChannel(ctx, ch, partitions)
				}).Build()
				require.ErrorIs(t, cb.dropPartitionV1AckCallback(ctx, all), merr.ErrServiceNotReady)
				require.ErrorIs(t, mt.DropPartition(ctx, 100, 102, 200), merr.ErrServiceNotReady)
				require.Zero(t, notify.Times())
				require.True(t, dc.GetSegment(ctx, 300).GetIsImporting())
				require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 300).GetState())
				require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
				require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 301).GetState())
				// An earlier CommitImport publishes on the replica after the fast ACK.
				require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: 302, CollectionID: 100, PartitionID: 102, InsertChannel: channels[0],
					State: commonpb.SegmentState_Flushed, CommitTimestamp: 199,
				})))
				notifyErr = merr.ErrServiceNotReady
				require.ErrorIs(t, cb.dropPartitionV1AckCallback(ctx, all), notifyErr)
				view, _ := mt.CollectionSource().GetCollection(100)
				require.Empty(t, view.DroppingPartitions)
				notifyErr = nil
				require.NoError(t, cb.dropPartitionV1AckCallback(ctx, all))
				require.Equal(t, 3, notify.Times())
				require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 302).GetState())
				require.NoError(t, cb.dropPartitionV1AckCallback(ctx, all))
				require.Equal(t, 5, notify.Times())
				for _, id := range []int64{300, 301} {
					require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, id).GetState())
				}
				view, _ = mt.CollectionSource().GetCollection(100)
				require.Equal(t, []int64{102}, view.DroppingPartitions)
				require.Equal(t, []int64{101}, view.Partitions)
			})
		})
	}
}

func TestDropPartitionAfterReplicatedCommitImport(t *testing.T) {
	mockey.PatchConvey("ordered retirement covers published and uncommitted imports", t, func() {
		ctx := t.Context()
		cb, mt, channels := replayRestoringTarget(t)
		require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
		ch, control := channels[0], funcutil.GetControlChannel("replica")
		dc, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		dc.MetaStore.SetCollectionSource(mt.CollectionSource())
		views, err := dataview.RecoverManager(ctx, dc.Catalog.(dataview.Catalog),
			func(_ context.Context, id int64) (bool, error) { return dc.GetCollection(id).IsCreated(), nil },
			dc.LoadableProjection, nil, nil)
		require.NoError(t, err)
		dc.DataViewManager = views
		_, err = views.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
			CollectionID: 100, VChannels: channels, TransformStarts: map[string]uint64{ch: 100, channels[1]: 100},
		})
		require.NoError(t, err)
		require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 300, CollectionID: 100, PartitionID: 102, InsertChannel: ch, SchemaVersion: 7,
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, IsImporting: true,
			NumOfRows: 1, Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
		})))
		// A separate import in the same partition has not broadcast CommitImport.
		require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 301, CollectionID: 100, PartitionID: 102, InsertChannel: ch,
			State: commonpb.SegmentState_Importing, Level: datapb.SegmentLevel_L1,
		})))
		imports, err := bulkimport.NewImportMeta(ctx, dc.Catalog, nil, dc)
		require.NoError(t, err)
		require.NoError(t, imports.AddJob(ctx, &bulkimport.Job{
			ImportJob: &datapb.ImportJob{
				JobID: 10, CollectionID: 100, Vchannels: []string{ch},
				State: internalpb.ImportJobState_Uncommitted, CommitByCoordinator: true,
			},
			Tr: timerecord.NewTimeRecorder("replicated import"),
		}))
		task := &bulkimport.Task{}
		task.Task.Store(&datapb.ImportTaskV2{
			JobID: 10, TaskID: 11, CollectionID: 100, SegmentIDs: []int64{300}, State: datapb.ImportTaskStateV2_Completed,
		})
		require.NoError(t, imports.AddTask(ctx, task))

		commit := message.NewCommitImportMessageBuilderV2().
			WithHeader(&message.CommitImportMessageHeader{JobId: 10, CommitByCoordinator: true}).
			WithBody(&message.CommitImportMessageBody{}).
			WithBroadcast([]string{ch, control}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(11)
		drop := message.NewDropPartitionMessageBuilderV1().
			WithHeader(&message.DropPartitionMessageHeader{CollectionId: 100, PartitionId: 102}).
			WithBody(&message.DropPartitionRequest{PartitionName: "p"}).
			WithBroadcast(append(channels, control), message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(12)
		data := &dataddl.Callbacks{Deps: dataddl.Deps{Meta: dc, ImportMeta: imports}}
		data.RefreshImportDataView = func(ctx context.Context, id int64) (dataview.DataViewRef, error) {
			return views.RecomputeNowWithRef(ctx, id, dc.LoadableProjection)
		}
		data.StageImportChange = func(ctx context.Context, job bulkimport.ImportJob, channel string, ids []int64, tick uint64, source model.SegmentChangeSource) (bool, error) {
			require.Equal(t, model.SegmentChangeSourceCDCReplicated, source)
			require.Equal(t, []int64{300}, ids)
			group, _, err := dc.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
				GroupID: 300, CollectionID: job.GetCollectionID(), VChannel: channel, NewSegmentIDs: ids,
				Source: source, SourceJobID: job.GetJobID(), AwaitCommitFence: true, CommitTS: tick,
			}, true)
			require.NoError(t, err)
			require.False(t, dc.GetSegment(ctx, 300).GetIsImporting())
			require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 300).GetState())
			require.True(t, dc.GetSegment(ctx, 300).GetIsInvisible())
			require.Equal(t, commonpb.SegmentState_Importing, dc.GetSegment(ctx, 301).GetState())
			group.State = model.SegmentChangeStateReady
			require.NoError(t, dc.UpdateSegmentChangeGroup(ctx, group))
			return true, dc.PublishGroup(ctx, group, nil)
		}
		require.NoError(t, data.CommitImportV2AckOnceCallback(ctx, message.AckResultCommitImportMessageV2{
			Message: message.MustAsImmutableCommitImportMessageV2(replicatedShard(commit, ch, 199)),
		}))
		require.NoError(t, data.CommitImportV2AckCallback(ctx, message.BroadcastResultCommitImportMessageV2{
			Message: message.MustAsBroadcastCommitImportMessageV2(replicatedShard(commit, control, 198).IntoBroadcastMutableMessage()),
			Results: map[string]*message.AppendResult{control: {TimeTick: 198}, ch: {TimeTick: 199}},
		}))
		require.Equal(t, internalpb.ImportJobState_Completed, imports.GetJob(ctx, 10).GetState())
		require.Equal(t, model.SegmentChangeStateCommitted, dc.GetSegmentChangeGroup(ctx, 100, 300).State)
		require.EqualValues(t, 199, dc.GetSegment(ctx, 300).GetCommitTimestamp())
		require.False(t, dc.GetSegment(ctx, 300).GetIsInvisible())

		mockey.Mock((*retirementCoord).NotifyDropPartition).To(func(ctx context.Context, ch string, _ int64, partitions []int64) error {
			return dc.DropPartitionSegmentsInChannel(ctx, ch, partitions)
		}).Build()
		require.NoError(t, cb.dropPartitionV1AckCallback(ctx, message.BroadcastResultDropPartitionMessageV1{
			Message: message.MustAsBroadcastDropPartitionMessageV1(replicatedShard(drop, control, 200).IntoBroadcastMutableMessage()),
			Results: map[string]*message.AppendResult{
				control: {TimeTick: 200}, ch: {TimeTick: 201}, channels[1]: {TimeTick: 202},
			},
		}))
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 300).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 301).GetState())
	})
}

func TestTruncateAckAllReplay(t *testing.T) {
	mockey.PatchConvey("AckOnce guards compaction and AckAll applies the persisted cuts", t, func() {
		ctx := t.Context()
		cb, mt, channels := replayRestoringTarget(t)
		control := funcutil.GetControlChannel("replica")
		raw := message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 100}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			WithBroadcast(append(channels, control), message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(13)
		once := func(ch string, tick uint64) error {
			return cb.truncateCollectionV2AckOnceCallback(ctx, message.AckResultTruncateCollectionMessageV2{
				Message: message.MustAsImmutableTruncateCollectionMessageV2(replicatedShard(raw, ch, tick)),
			})
		}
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
		expectedCuts := map[string]uint64{channels[0]: 201, channels[1]: 202}
		drop := mockey.Mock((*retirementCoord).DropSegmentsByTime).To(func(_ *retirementCoord, ctx context.Context, id int64, cuts map[string]uint64) error {
			require.EqualValues(t, 100, id)
			require.Equal(t, expectedCuts, cuts)
			for ch, cut := range cuts {
				require.NoError(t, dc.TruncateChannelByTime(ctx, ch, cut))
			}
			return nil
		}).Build()
		refresh := mockey.Mock((*qvresource.Resources).Refresh).Return(nil).Build()
		require.NoError(t, once(control, 200))
		require.ErrorIs(t, once(channels[0], 201), merr.ErrServiceNotReady)
		require.ErrorIs(t, cb.truncateCollectionV2AckCallback(ctx, all), merr.ErrServiceNotReady)
		require.ErrorIs(t, mt.TruncateCollection(ctx, all), merr.ErrServiceNotReady)
		require.Zero(t, drop.Times()+refresh.Times())
		require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
		require.NoError(t, once(channels[0], 201))
		require.Equal(t, "1", common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap()[common.CollectionOnTruncatingKey])
		require.NoError(t, once(channels[1], 202))
		require.Zero(t, drop.Times()+refresh.Times())
		require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 300).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 301).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 302).GetState())
		// An earlier CommitImport publishes after AckOnce while the shard
		// continues to register post-cut Growing segments.
		require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 303, CollectionID: 100, PartitionID: 101, InsertChannel: channels[0],
			State: commonpb.SegmentState_Flushed, CommitTimestamp: 199,
		})))
		require.NoError(t, dc.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 304, CollectionID: 100, PartitionID: 101, InsertChannel: channels[0], State: commonpb.SegmentState_Growing,
		})))
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
		require.Equal(t, 1, drop.Times())
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 300).GetState())
		require.NotContains(t, common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap(), common.CollectionOnTruncatingKey)
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 303).GetState())
		require.Equal(t, commonpb.SegmentState_Growing, dc.GetSegment(ctx, 304).GetState())
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
		require.Equal(t, 2, drop.Times())
		require.Equal(t, commonpb.SegmentState_Growing, dc.GetSegment(ctx, 304).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, dc.GetSegment(ctx, 301).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, dc.GetSegment(ctx, 302).GetState())
		require.EqualValues(t, 201, mt.collID2Meta[100].ShardInfos[channels[0]].LastTruncateTimeTick)
		require.EqualValues(t, 202, mt.collID2Meta[100].ShardInfos[channels[1]].LastTruncateTimeTick)
	})
}

func TestTruncateAckAllRetry(t *testing.T) {
	mockey.PatchConvey("keep the compaction guard until retirement and handoff succeed", t, func() {
		ctx := t.Context()
		cb, mt, channels := replayRestoringTarget(t)
		require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
		require.NoError(t, mt.BeginTruncateCollection(ctx, 100))
		raw := message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 100}).
			WithBody(&message.TruncateCollectionMessageBody{}).
			WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(14)
		all := message.BroadcastResultTruncateCollectionMessageV2{
			Message: message.MustAsBroadcastTruncateCollectionMessageV2(raw),
			Results: map[string]*message.AppendResult{
				channels[0]: {TimeTick: 201},
				channels[1]: {TimeTick: 202},
			},
		}
		drop := mockey.Mock((*retirementCoord).DropSegmentsByTime).Return(merr.ErrServiceNotReady).Build()
		refresh := mockey.Mock((*qvresource.Resources).Refresh).Return(merr.ErrServiceNotReady).Build()
		require.ErrorIs(t, cb.truncateCollectionV2AckCallback(ctx, all), merr.ErrServiceNotReady)
		require.Zero(t, refresh.Times())
		drop.UnPatch()
		mockey.Mock((*retirementCoord).DropSegmentsByTime).Return(nil).Build()
		require.ErrorIs(t, cb.truncateCollectionV2AckCallback(ctx, all), merr.ErrServiceNotReady)
		require.Equal(t, 1, refresh.Times())
		require.Equal(t, "1", common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap()[common.CollectionOnTruncatingKey])
		refresh.UnPatch()
		mockey.Mock((*qvresource.Resources).Refresh).Return(nil).Build()
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
		require.NotContains(t, common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap(), common.CollectionOnTruncatingKey)

		// A local replay after collection deletion is already complete.
		cb.meta = &MetaTable{}
		shard := raw.SplitIntoMutableMessage()[0].WithTimeTick(201).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(2))
		require.NoError(t, cb.truncateCollectionV2AckOnceCallback(ctx, message.AckResultTruncateCollectionMessageV2{
			Message: message.MustAsImmutableTruncateCollectionMessageV2(shard),
		}))
		require.NoError(t, cb.truncateCollectionV2AckCallback(ctx, all))
	})
}

func TestReplicaTruncatePublication(t *testing.T) {
	mockey.PatchConvey("SYNC_UP retains the compaction flag and waits for actual replica publication", t, func() {
		ctx := t.Context()
		cb, mt, channels := replayRestoringTarget(t)
		once := func(id int64) error {
			raw := message.NewTruncateCollectionMessageBuilderV2().
				WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: id}).
				WithBody(&message.TruncateCollectionMessageBody{}).
				WithBroadcast(channels, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(21)
			return cb.truncateCollectionV2AckOnceCallback(ctx, message.AckResultTruncateCollectionMessageV2{
				Message: message.MustAsImmutableTruncateCollectionMessageV2(replicatedShard(raw, channels[0], 201)),
			})
		}
		drop := mockey.Mock((*retirementCoord).DropSegmentsByTime).Return(nil).Build()
		require.ErrorIs(t, once(101), merr.ErrServiceNotReady)
		require.ErrorIs(t, once(100), merr.ErrServiceNotReady)
		require.Zero(t, drop.Times())
		require.NoError(t, cb.CompleteRestoreCollection(ctx, 100))
		require.NoError(t, once(100))
		require.Zero(t, drop.Times())
		require.Equal(t, "1", common.CloneKeyValuePairs(mt.collID2Meta[100].Properties).ToMap()[common.CollectionOnTruncatingKey])
	})
}
