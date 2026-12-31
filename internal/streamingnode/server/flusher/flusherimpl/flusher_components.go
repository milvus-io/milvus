package flusherimpl

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/flushcommon/broker"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/pipeline"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/flushcommon/util"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// flusherComponents is the components of the flusher.
type flusherComponents struct {
	wal                        wal.WAL
	broker                     broker.Broker
	cpUpdater                  *util.ChannelCheckpointUpdater
	chunkManager               storage.ChunkManager
	dataServices               map[string]*dataSyncServiceWrapper
	logger                     *mlog.Logger
	recoveryCheckPointTimeTick uint64 // The time tick of the recovery storage.
	rs                         recovery.RecoveryStorage
}

// WhenCreateCollection handles the create collection message.
func (impl *flusherComponents) WhenCreateCollection(ctx context.Context, createCollectionMsg message.ImmutableCreateCollectionMessageV1) error {
	// because we need to get the schema from the recovery storage, we need to observe the message at recovery storage first.
	if err := impl.rs.ObserveMessage(ctx, createCollectionMsg); err != nil {
		return err
	}
	if _, ok := impl.dataServices[createCollectionMsg.VChannel()]; ok {
		impl.logger.Info(context.TODO(), "the data sync service of current vchannel is built, skip it", mlog.FieldVChannel(createCollectionMsg.VChannel()))
		// May repeated consumed, so we ignore the message.
		return nil
	}
	if createCollectionMsg.TimeTick() <= impl.recoveryCheckPointTimeTick {
		// It should already be recovered from the recovery storage.
		// if it's not in recovery storage, it means the createCollection is already dropped.
		// so we can skip it.
		impl.logger.Info(context.TODO(), "the create collection message is older than the recovery checkpoint, skip it",
			mlog.FieldVChannel(createCollectionMsg.VChannel()),
			mlog.Uint64("timeTick", createCollectionMsg.TimeTick()),
			mlog.Uint64("recoveryCheckPointTimeTick", impl.recoveryCheckPointTimeTick))
		return nil
	}

	msgChan := make(chan *msgstream.MsgPack, 10)
	ds := pipeline.NewEmptyStreamingNodeDataSyncService(
		context.Background(), // There's no any rpc in this function, so the context is not used here.
		&util.PipelineParams{
			Ctx:                context.Background(),
			Broker:             impl.broker,
			SyncMgr:            resource.Resource().SyncManager(),
			ChunkManager:       impl.chunkManager,
			WriteBufferManager: resource.Resource().WriteBufferManager(),
			CheckpointUpdater:  impl.cpUpdater,
			Allocator:          idalloc.NewMAllocator(resource.Resource().IDAllocator()),
			MsgHandler:         newMsgHandler(resource.Resource().WriteBufferManager()),
			SchemaManager:      newVersionedSchemaManager(createCollectionMsg.VChannel(), impl.rs),
			FlushSourceModeNotifier: resource.Resource().SegmentStatsManager().
				UpdateFlushSourceMode,
		},
		msgChan,
		&datapb.VchannelInfo{
			CollectionID: createCollectionMsg.Header().GetCollectionId(),
			ChannelName:  createCollectionMsg.VChannel(),
			SeekPosition: &msgpb.MsgPosition{
				ChannelName: createCollectionMsg.VChannel(),
				// from the last confirmed message id, you can read all messages which timetick is greater or equal than current message id.
				MsgID:     adaptor.MustGetMQWrapperIDFromMessage(createCollectionMsg.LastConfirmedMessageID()).Serialize(),
				MsgGroup:  "", // Not important any more.
				Timestamp: createCollectionMsg.TimeTick(),
				WALName:   commonpb.WALName(createCollectionMsg.WALName()),
			},
		},
		func(t syncmgr.Task, err error) {
			if err != nil || t == nil {
				return
			}
			if tt, ok := t.(*syncmgr.SyncTask); ok {
				insertLogs, _, _, _ := tt.Binlogs()
				resource.Resource().SegmentStatsManager().UpdateOnSync(tt.SegmentID(), stats.SyncOperationMetrics{
					BinLogCounterIncr:     1,
					BinLogFileCounterIncr: uint64(len(insertLogs)),
				})
			}
		},
		nil,
	)
	impl.addNewDataSyncService(createCollectionMsg, msgChan, ds)
	return nil
}

// WhenDropCollection handles the drop collection message.
func (impl *flusherComponents) WhenDropCollection(vchannel string) {
	// flowgraph is removed by data sync service it self.
	if ds, ok := impl.dataServices[vchannel]; ok {
		ds.Close()
		delete(impl.dataServices, vchannel)
		impl.logger.Info(context.TODO(), "drop data sync service", mlog.FieldVChannel(vchannel))
	}
}

// HandleMessage handles the plain message.
func (impl *flusherComponents) HandleMessage(ctx context.Context, msg message.ImmutableMessage) error {
	// AlterReplicateConfig is a coordinator-only message, skip it in flusher.
	if msg.MessageType() == message.MessageTypeAlterReplicateConfig {
		return nil
	}
	vchannel := msg.VChannel()
	if vchannel == "" || msg.IsPChannelLevel() {
		return impl.broadcastToAllDataSyncService(ctx, msg)
	}
	if _, ok := impl.dataServices[vchannel]; !ok {
		return nil
	}
	return impl.dataServices[vchannel].HandleMessage(ctx, msg)
}

// broadcastToAllDataSyncService broadcasts the message to all data sync services.
func (impl *flusherComponents) broadcastToAllDataSyncService(ctx context.Context, msg message.ImmutableMessage) error {
	for _, ds := range impl.dataServices {
		if err := ds.HandleMessage(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

// addNewDataSyncService adds a new data sync service to the components when new collection is created.
func (impl *flusherComponents) addNewDataSyncService(
	createCollectionMsg message.ImmutableCreateCollectionMessageV1,
	input chan<- *msgstream.MsgPack,
	ds *pipeline.DataSyncService,
) {
	newDS := newDataSyncServiceWrapper(createCollectionMsg.VChannel(), input, ds, createCollectionMsg.TimeTick())
	newDS.Start()
	impl.dataServices[createCollectionMsg.VChannel()] = newDS
	impl.logger.Info(context.TODO(), "create data sync service done", mlog.FieldVChannel(createCollectionMsg.VChannel()))
}

// Close release all the resources of components.
func (impl *flusherComponents) Close() {
	for vchannel, ds := range impl.dataServices {
		ds.Close()
		impl.logger.Info(context.TODO(), "data sync service closed for flusher closing", mlog.FieldVChannel(vchannel))
	}
	impl.cpUpdater.Close()
}

// recover recover the components of the flusher.
func (impl *flusherComponents) recover(ctx context.Context, recoverInfos map[string]*datapb.GetChannelRecoveryInfoResponse) error {
	futures := make(map[string]*conc.Future[interface{}], len(recoverInfos))
	for vchannel, recoverInfo := range recoverInfos {
		recoverInfo := recoverInfo
		future := GetExecPool().Submit(func() (interface{}, error) {
			return impl.buildDataSyncServiceWithRetry(ctx, recoverInfo)
		})
		futures[vchannel] = future
	}
	dataServices := make(map[string]*dataSyncServiceWrapper, len(futures))
	var lastErr error
	for vchannel, future := range futures {
		ds, err := future.Await()
		if err != nil {
			lastErr = err
			continue
		}
		dataServices[vchannel] = ds.(*dataSyncServiceWrapper)
	}
	if lastErr != nil {
		// release all the data sync services if operation is canceled.
		// otherwise, the write buffer will leak.
		for _, ds := range dataServices {
			ds.Close()
		}
		impl.logger.Warn(ctx, "failed to build data sync service, may be canceled when recovering", mlog.Err(lastErr))
		return lastErr
	}
	impl.dataServices = dataServices
	// A previous writer may have used higher log IDs than this node's
	// cached range. Discard it once before any recovered service can flush,
	// because older releases still sort V2 files by ID.
	if impl.hasGrowingV2Binlogs() {
		resource.Resource().IDAllocator().Sync()
	}
	for vchannel, ds := range dataServices {
		ds.Start()
		impl.logger.Info(ctx, "start data sync service when recovering", mlog.FieldVChannel(vchannel))
	}
	return nil
}

func (impl *flusherComponents) hasGrowingV2Binlogs() bool {
	growing := metacache.WithSegmentState(commonpb.SegmentState_Growing)
	for _, service := range impl.dataServices {
		for _, segment := range service.ds.GetMetaCache().GetSegmentsBy(growing) {
			if segment.GetStorageVersion() == storage.StorageV2 && len(segment.Binlogs()) > 0 {
				return true
			}
		}
	}
	return false
}

// buildDataSyncServiceWithRetry builds the data sync service with retry.
func (impl *flusherComponents) buildDataSyncServiceWithRetry(ctx context.Context, recoverInfo *datapb.GetChannelRecoveryInfoResponse) (*dataSyncServiceWrapper, error) {
	// Flush all the growing segment that is not created by streaming.
	for _, segment := range recoverInfo.SegmentsNotCreatedByStreaming {
		logger := impl.logger.With(
			mlog.FieldCollectionID(segment.CollectionId),
			mlog.FieldVChannel(recoverInfo.GetInfo().GetChannelName()),
			mlog.FieldPartitionID(segment.PartitionId),
			mlog.FieldSegmentID(segment.SegmentId),
		)
		if err := retry.Do(ctx, func() error {
			msg := message.NewFlushMessageBuilderV2().
				WithVChannel(recoverInfo.GetInfo().GetChannelName()).
				WithHeader(&message.FlushMessageHeader{
					CollectionId: segment.CollectionId,
					PartitionId:  segment.PartitionId,
					SegmentId:    segment.SegmentId,
				}).
				WithBody(&message.FlushMessageBody{}).MustBuildMutable()
			appendResult, err := impl.wal.Append(utility.WithFlushFromOldArch(ctx), msg)
			if err != nil {
				logger.Warn(ctx, "fail to append flush message for segments that not created by streaming service into wal", mlog.Err(err))
				return err
			}
			logger.Info(ctx, "append flush message for segments that not created by streaming service into wal", mlog.Stringer("msgID", appendResult.MessageID), mlog.Uint64("timeTick", appendResult.TimeTick))
			return nil
		}, retry.AttemptAlways(), retry.RetryErr(func(error) bool { return true })); err != nil {
			return nil, err
		}
	}

	var ds *dataSyncServiceWrapper
	err := retry.Do(ctx, func() error {
		var err error
		ds, err = impl.buildDataSyncService(ctx, recoverInfo)
		return err
	}, retry.AttemptAlways(), retry.RetryErr(func(error) bool { return true }))
	if err != nil {
		return nil, err
	}
	return ds, nil
}

// buildDataSyncService builds the data sync service with given recovery info.
func (impl *flusherComponents) buildDataSyncService(ctx context.Context, recoverInfo *datapb.GetChannelRecoveryInfoResponse) (*dataSyncServiceWrapper, error) {
	// Build and add pipeline.
	input := make(chan *msgstream.MsgPack, 10)
	schemaManager := newVersionedSchemaManager(recoverInfo.GetInfo().GetChannelName(), impl.rs)
	schema := schemaManager.GetSchema(0)
	ds, err := pipeline.NewStreamingNodeDataSyncService(ctx,
		&util.PipelineParams{
			Ctx:                context.Background(),
			Broker:             impl.broker,
			SyncMgr:            resource.Resource().SyncManager(),
			ChunkManager:       impl.chunkManager,
			WriteBufferManager: resource.Resource().WriteBufferManager(),
			CheckpointUpdater:  impl.cpUpdater,
			Allocator:          idalloc.NewMAllocator(resource.Resource().IDAllocator()),
			MsgHandler:         newMsgHandler(resource.Resource().WriteBufferManager()),
			SchemaManager:      newVersionedSchemaManager(recoverInfo.GetInfo().GetChannelName(), impl.rs),
			FlushSourceModeNotifier: resource.Resource().SegmentStatsManager().
				UpdateFlushSourceMode,
		},
		&datapb.ChannelWatchInfo{Vchan: recoverInfo.GetInfo(), Schema: schema},
		input,
		func(t syncmgr.Task, err error) {
			if err != nil || t == nil {
				return
			}
			if tt, ok := t.(*syncmgr.SyncTask); ok {
				insertLogs, _, _, _ := tt.Binlogs()
				resource.Resource().SegmentStatsManager().UpdateOnSync(tt.SegmentID(), stats.SyncOperationMetrics{
					BinLogCounterIncr:     1,
					BinLogFileCounterIncr: uint64(len(insertLogs)),
				})
			}
		},
		nil,
	)
	if err != nil {
		return nil, err
	}
	return newDataSyncServiceWrapper(recoverInfo.Info.ChannelName, input, ds, recoverInfo.Info.GetSeekPosition().GetTimestamp()), nil
}
