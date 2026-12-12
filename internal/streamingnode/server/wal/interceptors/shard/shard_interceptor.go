package shard

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/redo"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/stats"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/fastpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const interceptorName = "shard"

var _ interceptors.InterceptorWithMetrics = (*shardInterceptor)(nil)

// shardInterceptor is the implementation of shard management interceptor.
type shardInterceptor struct {
	sourceChannels    sync.Map // target channel -> source channel
	materializedViews sync.Map // source vchannel -> []materializedViewTarget
	shardManager      shards.ShardManager
	pkIndex           *pkIndexAdapter
	ops               map[message.MessageType]interceptors.AppendInterceptorCall
}

// initOpTable initializes the operation table for the segment interceptor.
func (impl *shardInterceptor) initOpTable() {
	impl.ops = map[message.MessageType]interceptors.AppendInterceptorCall{
		message.MessageTypeCreateMaterializedView: impl.handleCreateMaterializedView,
		message.MessageTypeDropMaterializedView:   impl.handleDropMaterializedView,
		message.MessageTypeCreateCollection:       impl.handleCreateCollection,
		message.MessageTypeRestoreSnapshot:        impl.handleRestoreSnapshot,
		message.MessageTypeDropCollection:         impl.handleDropCollection,
		message.MessageTypeCreatePartition:        impl.handleCreatePartition,
		message.MessageTypeDropPartition:          impl.handleDropPartition,
		message.MessageTypeInsert:                 impl.handleInsertMessage,
		message.MessageTypeUpsert:                 impl.handleInsertOrUpsert,
		message.MessageTypeDelete:                 impl.handleDeleteMessage,
		message.MessageTypeManualFlush:            impl.handleManualFlushMessage,
		message.MessageTypeCreateSnapshot:         impl.handleCreateSnapshotMessage,
		message.MessageTypeSchemaChange:           impl.handleSchemaChange,
		message.MessageTypeAlterCollection:        impl.handleAlterCollection,
		message.MessageTypeCreateSegment:          impl.handleCreateSegment,
		message.MessageTypeFlush:                  impl.handleFlushSegment,
		message.MessageTypeFlushAll:               impl.handleFlushAllMessage,
		message.MessageTypeAlterWAL:               impl.handleFlushAllMessage,
		message.MessageTypeTruncateCollection:     impl.handleTruncateCollectionMessage,
	}
}

func (impl *shardInterceptor) handleRestoreSnapshot(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	body := message.MustAsMutableRestoreSnapshotMessageV2(msg).MustBody()
	if body.GetCollection() == nil {
		return appendOp(ctx, msg)
	}
	if body.GetCollectionHeader() == nil || body.GetCollection().GetCollectionSchema() == nil {
		return nil, status.NewUnrecoverableError("restore snapshot creation payload is incomplete")
	}
	id, err := appendOp(ctx, msg)
	if err != nil {
		return id, err
	}
	created := messageutil.RestoreCollectionMessage(msg.IntoImmutableMessage(id))
	impl.shardManager.CreateCollection(created)
	collectionID := created.Header().GetCollectionId()
	impl.allocFunctionRunners(collectionID, created.VChannel(), impl.shardManager.GetCollectionSchemaSnapshot(collectionID))
	return id, nil
}

// Name returns the name of the interceptor.
func (impl *shardInterceptor) Name() string {
	return interceptorName
}

// DoAppend assigns segment for every partition in the message.
func (impl *shardInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (msgID message.MessageID, err error) {
	op, ok := impl.ops[msg.MessageType()]
	if ok && (!funcutil.IsControlChannel(msg.VChannel()) || msg.IsPChannelLevel()) {
		// If the message type is registered in the interceptor, use the registered operation.
		// Control-channel messages skip shard effects unless they are PChannel-level.
		return op(ctx, msg, appendOp)
	}
	return appendOp(ctx, msg)
}

// handleCreateCollection handles the create collection message.
func (impl *shardInterceptor) handleCreateCollection(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	createCollectionMsg := message.MustAsMutableCreateCollectionMessageV1(msg)
	body := createCollectionMsg.MustBody()
	if body.GetCollectionSchema() == nil && len(body.GetSchema()) == 0 {
		return nil, status.NewUnrecoverableError("create collection message does not contain collection schema")
	}
	// Validate legacy serialized schemas before appending the creation message.
	messageutil.MustGetSchemaFromCreateCollectionMessageBody(body)
	header := createCollectionMsg.Header()
	if err := impl.shardManager.CheckIfCollectionCanBeCreated(header.GetCollectionId()); err != nil {
		impl.shardManager.Logger().Warn(ctx, "collection already exists when creating collection", mlog.FieldCollectionID(header.GetCollectionId()))
		// The collection can not be created at current shard, ignored
		// TODO: idompotent for wal is required in future, but current milvus state is not recovered from wal.
		// return nil, status.NewUnrecoverableError(err.Error())
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}
	impl.shardManager.CreateCollection(message.MustAsImmutableCreateCollectionMessageV1(msg.IntoImmutableMessage(msgID)))
	// Register the immutable snapshot retained by the shard manager, including
	// schemas decoded from legacy CreateCollection messages.
	schema := impl.shardManager.GetCollectionSchemaSnapshot(header.GetCollectionId())
	impl.allocFunctionRunners(header.GetCollectionId(), createCollectionMsg.VChannel(), schema)
	impl.pkIndex.onCreateCollection(ctx, createCollectionMsg.VChannel(), header.GetCollectionId(), schema)
	return msgID, nil
}

// handleDropCollection handles the drop collection message.
func (impl *shardInterceptor) handleDropCollection(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	dropCollectionMessage := message.MustAsMutableDropCollectionMessageV1(msg)
	if err := impl.shardManager.CheckIfCollectionExists(dropCollectionMessage.Header().GetCollectionId()); err != nil {
		impl.shardManager.Logger().Warn(ctx, "collection not found when dropping collection", mlog.FieldCollectionID(dropCollectionMessage.Header().GetCollectionId()))
		// The collection can not be dropped at current shard, ignored
		// TODO: idompotent for wal is required in future, but current milvus state is not recovered from wal.
		// return nil, status.NewUnrecoverableError(err.Error())
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}
	impl.shardManager.DropCollection(message.MustAsImmutableDropCollectionMessageV1(msg.IntoImmutableMessage(msgID)))
	for _, target := range impl.targets(msg.VChannel()) {
		impl.shardManager.DropCollection(messageutil.MaterializedViewDrop(msg.IntoImmutableMessage(msgID), target.vchannel, target.id))
		impl.sourceChannels.Delete(target.vchannel)
	}
	impl.materializedViews.Delete(msg.VChannel())
	function.GetManager().Release(dropCollectionMessage.Header().GetCollectionId(), WALFunctionRunnerKey(dropCollectionMessage.VChannel()))
	return msgID, nil
}

// handleCreatePartition handles the create partition message.
func (impl *shardInterceptor) handleCreatePartition(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	createPartitionMessage := message.MustAsMutableCreatePartitionMessageV1(msg)
	h := createPartitionMessage.Header()
	targets := impl.targets(msg.VChannel())
	pairs := h.GetMaterializedViewPartitions()
	if len(pairs) != len(targets) {
		return nil, status.NewUnrecoverableError("expected %d inherited partition assignments, received %d", len(targets), len(pairs))
	}
	if len(targets) > 0 {
		assigned := make(map[int64]int64, len(pairs))
		for _, pair := range pairs {
			assigned[pair.GetMaterializedViewId()] = pair.GetTargetPartitionId()
		}
		for _, target := range targets {
			if assigned[target.id] == 0 {
				return nil, status.NewUnrecoverableError("missing partition assignment for materialized view %d", target.id)
			}
		}
	}
	if err := impl.shardManager.CheckIfPartitionCanBeCreated(shards.PartitionUniqueKey{CollectionID: h.GetCollectionId(), PartitionID: h.GetPartitionId()}); err != nil {
		impl.shardManager.Logger().Warn(ctx, "partition already exists when creating partition", mlog.FieldCollectionID(h.GetCollectionId()), mlog.FieldPartitionID(h.GetPartitionId()))
		// TODO: idompotent for wal is required in future, but current milvus state is not recovered from wal.
		// return nil, status.NewUnrecoverableError(err.Error())
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return nil, err
	}
	created := message.MustAsImmutableCreatePartitionMessageV1(msg.IntoImmutableMessage(msgID))
	impl.shardManager.CreatePartition(created)
	for _, pair := range created.Header().GetMaterializedViewPartitions() {
		for _, target := range impl.targets(msg.VChannel()) {
			if target.id == pair.GetMaterializedViewId() {
				impl.shardManager.CreatePartition(messageutil.MaterializedViewPartitionCreate(created, target.vchannel, target.id, pair.GetTargetPartitionId()))
				target.partitions[created.Header().GetPartitionId()] = pair.GetTargetPartitionId()
			}
		}
	}
	return msgID, nil
}

// handleDropPartition handles the drop partition message.
func (impl *shardInterceptor) handleDropPartition(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	dropPartitionMessage := message.MustAsMutableDropPartitionMessageV1(msg)
	h := dropPartitionMessage.Header()
	if err := impl.shardManager.CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: h.GetCollectionId(), PartitionID: h.GetPartitionId()}); err != nil {
		impl.shardManager.Logger().Warn(ctx, "partition not found when dropping partition", mlog.FieldCollectionID(h.GetCollectionId()), mlog.FieldPartitionID(h.GetPartitionId()))
		// The partition can not be dropped at current shard, ignored
		// TODO: idompotent for wal is required in future, but current milvus state is not recovered from wal.
		// return nil, status.NewUnrecoverableError(err.Error())
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}
	impl.shardManager.DropPartition(message.MustAsImmutableDropPartitionMessageV1(msg.IntoImmutableMessage(msgID)))
	for _, target := range impl.targets(msg.VChannel()) {
		if partition, ok := target.partitions[h.PartitionId]; ok {
			impl.shardManager.DropPartition(messageutil.MaterializedViewPartitionDrop(msg.IntoImmutableMessage(msgID), target.vchannel, target.id, partition))
			delete(target.partitions, h.PartitionId)
		}
	}
	return msgID, nil
}

// handleInsertMessage handles the insert message.
func (impl *shardInterceptor) handleInsertMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	switch msg.Version() {
	case message.VersionOld, message.VersionV1:
		return impl.handleLegacyInsert(ctx, msg, appendOp)
	case message.VersionV2:
		return impl.handleInsertOrUpsert(ctx, msg, appendOp)
	default:
		panic("unexpected Insert message version")
	}
}

func (impl *shardInterceptor) handleLegacyInsert(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	if _, derived := impl.sourceChannels.Load(msg.VChannel()); derived {
		return nil, status.NewUnrecoverableError("direct writes to materialized view %s are not supported", msg.VChannel())
	}
	insertMsg := message.MustAsMutableInsertMessageV1(msg)
	// Assign segment for insert message.
	// Legacy Insert messages carry one partition.
	header := insertMsg.Header()
	collectionID := header.GetCollectionId()
	schemaVersion := header.GetSchemaVersion()
	correctSchemaVersion, err := impl.shardManager.CheckIfCollectionSchemaVersionMatch(header)
	if err != nil {
		if errors.Is(err, shards.ErrCollectionNotFound) {
			return nil, status.NewUnrecoverableError("collection %d not found", collectionID)
		}
		if errors.Is(err, shards.ErrCollectionSchemaNotFound) {
			return nil, status.NewUnrecoverableError("collection %d schema not provided by create collection message", collectionID)
		}
		if errors.Is(err, shards.ErrCollectionSchemaVersionNotMatch) {
			impl.shardManager.Logger().Warn(ctx, "insertMessage schema version mismatch",
				mlog.FieldCollectionID(collectionID),
				mlog.Bool("schemaVersionProvided", header.SchemaVersion != nil),
				mlog.Int32("schemaVersion", schemaVersion),
				mlog.Int32("collectionSchemaVersion", correctSchemaVersion),
				mlog.Err(err))
			return nil, status.NewSchemaVersionMismatch("schema version mismatch, input schema version: %d, collection schema version: %d",
				schemaVersion, correctSchemaVersion)
		}
		impl.shardManager.Logger().Error(ctx, "unexpected error from CheckIfCollectionSchemaVersionMatch",
			mlog.FieldCollectionID(collectionID),
			mlog.Bool("schemaVersionProvided", header.SchemaVersion != nil),
			mlog.Int32("schemaVersion", schemaVersion),
			mlog.Err(err))
		return nil, status.NewUnrecoverableError("unexpected error from CheckIfCollectionSchemaVersionMatch: %s", err.Error())
	}
	schemaVersion = correctSchemaVersion
	if header.SchemaVersion == nil {
		schemaVersion = function.LatestFunctionRunnerVersion
	}
	// Write-before function materialization is version-gated: it only runs once
	// the whole cluster has confirmed version >= GateVersion (config default
	// "auto"); before that the write path keeps the legacy format. The gate is
	// applied at the config-item read layer, so GetAsBool already returns the
	// effective value.
	if paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization.GetAsBool() {
		if err := impl.materializeFunctionFields(ctx, insertMsg, header.GetCollectionId(), schemaVersion); err != nil {
			var preparation *function.PreparationRequiredError
			if errors.As(err, &preparation) {
				// Unwind to redo before waiting for initialization. No
				// fields or segment assignments have changed on this path.
				return nil, err
			}
			impl.shardManager.Logger().Warn(ctx, "failed to materialize function fields before WAL append",
				mlog.Int64("collectionID", header.GetCollectionId()),
				mlog.Int32("schemaVersion", schemaVersion),
				mlog.Err(err))
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, status.NewUnrecoverableError("failed to materialize function fields before WAL append: %s", err.Error())
		}
	}
	for _, partition := range header.GetPartitions() {
		if partition.BinarySize == 0 {
			// Proxy does not estimate binary size today. Use the payload size;
			// note this excludes materialized function output fields while the
			// version gate is off (matching pre-feature behavior).
			partition.BinarySize = uint64(msg.EstimateSize())
		}
	}
	for _, partition := range header.GetPartitions() {
		req := &shards.AssignSegmentRequest{
			CollectionID: header.GetCollectionId(),
			PartitionID:  partition.GetPartitionId(),
			ModifiedMetrics: stats.ModifiedMetrics{
				Rows:       partition.GetRows(),
				BinarySize: partition.GetBinarySize(),
			},
			TimeTick: msg.TimeTick(),
		}
		if session := txn.GetTxnSessionFromContext(ctx); session != nil {
			// because the shard manager use the interface, txn is a struct,
			// so we need to check nil before the assignment.
			req.TxnSession = session
		}
		if len(impl.targets(msg.VChannel())) != 0 {
			assignments, err := impl.assignRowSegments(msg.VChannel(), []*message.PartitionSegmentAssignment{partition}, []*shards.AssignSegmentRequest{req})
			if errors.IsAny(err, shards.ErrTimeTickTooOld, shards.ErrWaitForNewSegment, shards.ErrFencedAssign) {
				return nil, redo.ErrRedo
			}
			if err != nil {
				return nil, insertOrUpsertMetadataError(err)
			}
			for _, assignment := range assignments {
				defer assignment.Ack()
			}
			continue
		}
		partition.MaterializedViewAssignments = nil
		result, err := impl.shardManager.AssignSegment(req)
		if errors.IsAny(err, shards.ErrTimeTickTooOld, shards.ErrWaitForNewSegment, shards.ErrFencedAssign) {
			// 1. time tick is too old for segment assignment.
			// 2. partition is fenced.
			// 3. segment is not ready.
			// we just redo it to refresh a new latest timetick.
			return nil, redo.ErrRedo
		}
		if errors.IsAny(err, shards.ErrPartitionNotFound, shards.ErrCollectionNotFound) {
			// The target metadata no longer exists, so retrying cannot recover the operation.
			impl.shardManager.Logger().Warn(ctx, "unrecoverable insert operation", mlog.Object("message", msg), mlog.Err(err))
			return nil, status.NewUnrecoverableError("fail to assign segment, %s", err.Error())
		}
		if err != nil {
			return nil, err
		}
		// once the segment assignment is done, we need to ack the result,
		// if other partitions failed to assign segment or wal write failure,
		// the segment assignment will not rolled back for simple implementation.
		defer result.Ack()
		// Attach segment assignment to message.
		partition.SegmentAssignment = &message.SegmentAssignment{
			SegmentId: result.SegmentID,
		}
	}
	// Update the insert message headers.
	insertMsg.OverwriteHeader(header)
	return appendOp(ctx, msg)
}

// handleDeleteMessage handles the delete message.
func (impl *shardInterceptor) handleDeleteMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	if _, derived := impl.sourceChannels.Load(msg.VChannel()); derived {
		return nil, status.NewUnrecoverableError("direct writes to materialized view %s are not supported", msg.VChannel())
	}
	deleteMessage := message.MustAsMutableDeleteMessageV1(msg)
	header := deleteMessage.Header()
	if err := impl.shardManager.CheckIfCollectionExists(header.GetCollectionId()); err != nil {
		// The collection can not be deleted at current shard, ignored
		return nil, status.NewUnrecoverableError(err.Error())
	}

	impl.shardManager.RecordDelete(msg.VChannel(), msg.TimeTick(), header.GetRows(), uint64(msg.EstimateSize()))
	return appendOp(ctx, msg)
}

// handleManualFlushMessage handles the manual flush message.
func (impl *shardInterceptor) handleManualFlushMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	manualFlushMsg := message.MustAsMutableManualFlushMessageV2(msg)
	header := manualFlushMsg.Header()
	segmentIDs, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(header.GetCollectionId(), msg.TimeTick())
	if err != nil {
		if !msg.IsUnreplicable() || msg.ReplicateHeader() != nil || !errors.Is(err, shards.ErrCollectionNotFound) {
			return nil, status.NewUnrecoverableError(err.Error())
		}
		// DataCoord admits a local flush only for an existing collection, after
		// CreateCollection's business-channel ACKs. Its ID is never reused, so a
		// missing shard here means Drop overtook the flush (including on retry
		// after WAL recovery). Append an empty best-effort flush for the dropped
		// collection. Its consuming ACK follows Drop in the same VChannel lane,
		// even when a rename changed the collection-name resource key. Never synthesize an ACK or
		// apply this exception to historical/replicated flushes or other errors.
		segmentIDs = nil
	}

	// Modify the extra response for manual flush message.
	utility.ModifyAppendResultExtra(ctx, func(old *message.ManualFlushExtraResponse) *message.ManualFlushExtraResponse {
		return &messagespb.ManualFlushExtraResponse{SegmentIds: segmentIDs}
	})
	header.SegmentIds = segmentIDs
	manualFlushMsg.OverwriteHeader(header)

	return appendOp(ctx, msg)
}

// handleCreateSnapshotMessage seals the old segments so later inserts cannot
// change the snapshot's L1 data. The consuming-side Ack waits for their output.
func (impl *shardInterceptor) handleCreateSnapshotMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	header := message.MustAsMutableCreateSnapshotMessageV2(msg).Header()
	if _, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(header.GetCollectionId(), msg.TimeTick()); err != nil {
		return nil, status.NewUnrecoverableError(err.Error())
	}
	return appendOp(ctx, msg)
}

// handleSchemaChange handles the schema change message.
func (impl *shardInterceptor) handleSchemaChange(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	schemaChangeMsg := message.MustAsMutableSchemaChangeMessageV2(msg)
	header := schemaChangeMsg.Header()
	segmentIDs, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(header.GetCollectionId(), msg.TimeTick())
	if err != nil {
		return nil, status.NewUnrecoverableError(err.Error())
	}

	// Modify the header of schema change message, carry with the all flushed segment ids.
	header.FlushedSegmentIds = segmentIDs
	schemaChangeMsg.OverwriteHeader(header)
	return appendOp(ctx, msg)
}

// handleAlterCollection handles the alter collection message.
func (impl *shardInterceptor) handleAlterCollection(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	putCollectionMsg := message.MustAsMutableAlterCollectionMessageV2(msg)
	header := putCollectionMsg.Header()

	// AlterCollection atomically flushes+fences segments (if schema change) and updates
	// in-memory schema — all within one critical region of the shard manager.
	segmentIDs, err := impl.shardManager.AlterCollection(putCollectionMsg)
	if err != nil {
		return nil, status.NewUnrecoverableError(err.Error())
	}

	// Replace source-local IDs even when this cluster has no segments to flush.
	if messageutil.IsSchemaChange(header) {
		header.FlushedSegmentIds = segmentIDs
		putCollectionMsg.OverwriteHeader(header)
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return msgID, err
	}
	if messageutil.IsSchemaChange(header) {
		if schema := impl.shardManager.GetCollectionSchemaSnapshot(header.GetCollectionId()); schema != nil {
			impl.updateFunctionRunners(header.GetCollectionId(), putCollectionMsg.VChannel(), schema)
		}
	}
	return msgID, nil
}

// handleCreateSegment handles the create segment message.
func (impl *shardInterceptor) handleCreateSegment(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	createSegmentMsg := message.MustAsMutableCreateSegmentMessageV2(msg)
	h := createSegmentMsg.Header()
	if err := impl.shardManager.CheckIfSegmentCanBeCreated(shards.PartitionUniqueKey{CollectionID: h.GetCollectionId(), PartitionID: h.GetPartitionId()}, h.GetSegmentId()); err != nil {
		// The segment can not be created at current shard, ignored
		return nil, status.NewUnrecoverableError(err.Error())
	}

	// The worker can start before a schema DDL. The outer VChannel lock
	// serializes this append (including registration) with the DDL.
	schema := impl.shardManager.GetCollectionSchemaSnapshot(h.GetCollectionId())
	h.SchemaVersion = schema.GetVersion()
	if typeutil.HasTextField(schema) {
		h.StorageVersion = storage.StorageV3
	}
	createSegmentMsg.OverwriteHeader(h)

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return nil, err
	}
	impl.shardManager.CreateSegment(message.MustAsImmutableCreateSegmentMessageV2(msg.IntoImmutableMessage(msgID)))
	return msgID, nil
}

func (impl *shardInterceptor) handleFlushSegment(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	flushMsg := message.MustAsMutableFlushMessageV2(msg)
	h := flushMsg.Header()
	if utility.GetFlushFromOldArch(ctx) {
		// The flush message come from old arch, so it's not managed by shard manager.
		// We need to flush it into wal directly.
		impl.shardManager.Logger().Info(ctx, "flush segment from old arch, skip checking of shard manager", mlog.FieldMessage(msg))
		return appendOp(ctx, msg)
	}

	if err := impl.shardManager.CheckIfSegmentCanBeFlushed(shards.PartitionUniqueKey{CollectionID: h.GetCollectionId(), PartitionID: h.GetPartitionId()}, h.GetSegmentId()); err != nil {
		// The segment can not be flushed at current shard, ignored
		return nil, status.NewUnrecoverableError(err.Error())
	}
	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return nil, err
	}
	impl.shardManager.FlushSegment(message.MustAsImmutableFlushMessageV2(msg.IntoImmutableMessage(msgID)))
	return msgID, nil
}

// handleFlushAllMessage handles the flush all message.
func (impl *shardInterceptor) handleFlushAllMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	_, err := impl.shardManager.FlushAllAndFenceSegmentAllocUntil(msg.TimeTick())
	if err != nil {
		return nil, status.NewUnrecoverableError(err.Error())
	}
	return appendOp(ctx, msg)
}

// handleTruncateCollectionMessage handles the truncate collection message.
func (impl *shardInterceptor) handleTruncateCollectionMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	truncateCollectionMsg := message.MustAsMutableTruncateCollectionMessageV2(msg)
	header := truncateCollectionMsg.Header()
	segmentIDs, err := impl.shardManager.FlushAndFenceSegmentAllocUntil(header.GetCollectionId(), msg.TimeTick())
	if err != nil {
		return nil, status.NewUnrecoverableError(err.Error())
	}

	header.SegmentIds = segmentIDs
	truncateCollectionMsg.OverwriteHeader(header)

	return appendOp(ctx, msg)
}

// Close closes the segment interceptor.
func (impl *shardInterceptor) Close() {
	if schemaProvider, ok := impl.shardManager.(collectionSchemaProvider); ok {
		for collectionID, schemaInfo := range schemaProvider.GetAllCollectionSchemaInfos() {
			function.GetManager().Release(collectionID, WALFunctionRunnerKey(schemaInfo.VChannel))
		}
	}
}

// mutableInsertOrUpsert exposes the shared row content to the function manager.
type mutableInsertOrUpsert struct {
	ctx              context.Context
	header           *message.InsertOrUpsertHeader
	primary          *schemapb.FieldSchema
	readRows         func(context.Context) (*message.InsertRows, error)
	overwriteColumns func([]*schemapb.FieldData)
	overwriteHeader  func()
}

func (u mutableInsertOrUpsert) Body(ctx context.Context) (*msgpb.InsertRequest, error) {
	rows, err := u.readRows(ctx)
	if err != nil {
		return nil, err
	}
	fields := append([]*schemapb.FieldData(nil), rows.GetColumns()...)
	fields = append(fields, message.UpsertPrimaryKeyColumn(u.primary, rows.GetPrimaryKeys()))
	return &msgpb.InsertRequest{CollectionID: u.header.GetCollectionId(), NumRows: uint64(len(rows.GetRowIds().GetData())), RowIDs: rows.GetRowIds().GetData(), FieldsData: fields, Version: msgpb.InsertDataVersion_ColumnBased}, nil
}

func (u mutableInsertOrUpsert) MustBody() *msgpb.InsertRequest {
	body, err := u.Body(u.ctx)
	if err != nil {
		panic(err)
	}
	return body
}

func (u mutableInsertOrUpsert) OverwriteBody(insert *msgpb.InsertRequest) {
	var columns []*schemapb.FieldData
	for _, field := range insert.GetFieldsData() {
		if field.GetFieldId() != u.primary.GetFieldID() {
			columns = append(columns, field)
		}
	}
	u.overwriteColumns(columns)
}

func (impl *shardInterceptor) handleInsertOrUpsert(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (msgID message.MessageID, err error) {
	attempt := getPKIndexAttempt(ctx)
	appendDispatched := false
	defer func() {
		if err != nil && !appendDispatched {
			attempt.markRejectedBeforeAppend()
		}
	}()

	if _, derived := impl.sourceChannels.Load(msg.VChannel()); derived {
		return nil, status.NewUnrecoverableError("direct writes to materialized view %s are not supported", msg.VChannel())
	}
	// Hold one specialized wrapper through validation, materialization and assignment.
	mutable := mutableInsertOrUpsert{ctx: ctx}
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		typed, convErr := message.AsMutableInsertMessageV2(msg)
		if convErr != nil {
			return nil, status.NewUnrecoverableError("invalid Insert V2 header: %v", convErr)
		}
		h := typed.Header()
		mutable.header = &message.InsertOrUpsertHeader{CollectionId: h.CollectionId, Partitions: h.Partitions, SchemaVersion: h.SchemaVersion}
		// Reuse this attempt's body for function reads, writeback and sizing.
		// The value does not escape into a message cache or survive a redo.
		var content *message.InsertMessageBody
		mutable.readRows = func(ctx context.Context) (*message.InsertRows, error) {
			if content == nil {
				var err error
				content, err = typed.Body(ctx)
				if err != nil {
					return nil, err
				}
			}
			// A reused body must preserve Body(ctx)'s cancellation boundary.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return content.GetRows(), nil
		}
		mutable.overwriteColumns = func(columns []*schemapb.FieldData) {
			content.Rows.Columns = columns
			typed.OverwriteBody(content)
		}
		mutable.overwriteHeader = func() { typed.OverwriteHeader(h) }
	case message.MessageTypeUpsert:
		typed, convErr := message.AsMutableUpsertMessageV2(msg)
		if convErr != nil {
			return nil, status.NewUnrecoverableError("invalid Upsert header: %v", convErr)
		}
		h := typed.Header()
		mutable.header = &message.InsertOrUpsertHeader{CollectionId: h.CollectionId, Partitions: h.Partitions, SchemaVersion: h.SchemaVersion, DeleteRows: h.DeleteRows}
		// Reuse this attempt's body for function reads, writeback and sizing.
		// The value does not escape into a message cache or survive a redo.
		var content *message.UpsertMessageBody
		mutable.readRows = func(ctx context.Context) (*message.InsertRows, error) {
			if content == nil {
				var err error
				content, err = typed.Body(ctx)
				if err != nil {
					return nil, err
				}
			}
			// A reused body must preserve Body(ctx)'s cancellation boundary.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return content.GetRows(), nil
		}
		mutable.overwriteColumns = func(columns []*schemapb.FieldData) {
			content.Rows.Columns = columns
			typed.OverwriteBody(content)
		}
		mutable.overwriteHeader = func() { typed.OverwriteHeader(h) }
	default:
		panic("unexpected row-write message type")
	}
	header := mutable.header
	collectionID := header.GetCollectionId()

	version, err := impl.shardManager.CheckIfCollectionSchemaVersionMatch(&message.InsertMessageHeader{CollectionId: collectionID, SchemaVersion: header.SchemaVersion})
	if errors.Is(err, shards.ErrCollectionSchemaVersionNotMatch) {
		return nil, status.NewSchemaVersionMismatch("schema version mismatch, input schema version: %d, collection schema version: %d", header.GetSchemaVersion(), version)
	}
	if err != nil {
		return nil, insertOrUpsertMetadataError(err)
	}
	if err := interceptors.ValidatePreShardWrite(ctx, msg); err != nil {
		return nil, err
	}
	schema := impl.shardManager.GetCollectionSchemaSnapshot(collectionID)
	if schema == nil {
		return nil, status.NewUnrecoverableError("collection %d schema not found", collectionID)
	}
	primary, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, errors.Join(status.NewUnrecoverableError("row-write schema has no primary key"), err)
	}
	mutable.primary = primary
	materialized := false
	if paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization.GetAsBool() {
		materialized, err = function.GetManager().Materialize(function.WithDeferredPreparation(ctx), collectionID, WALFunctionRunnerKey(msg.VChannel()), version, mutable)
		if err != nil {
			var preparation *function.PreparationRequiredError
			if errors.As(err, &preparation) {
				return nil, err
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// Keep the legacy execution policy and retain the original cause.
			return nil, errors.Join(status.NewUnrecoverableError("failed to materialize function fields before WAL append"), err)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Read the projection lazily only for single-partition logical sizing or
	// delete-effect byte accounting. Multi-partition writes compute sizes from
	// decoded rows directly.
	var projection *message.InsertOrUpsertProjection
	readProjection := func() (*message.InsertOrUpsertProjection, error) {
		if projection == nil {
			var err error
			projection, err = message.ReadInsertOrUpsertProjection(ctx, msg)
			if err != nil {
				return nil, err
			}
		}
		return projection, nil
	}
	sizes := []uint64(nil)
	if len(header.GetPartitions()) == 1 && !materialized {
		body, err := readProjection()
		if err != nil {
			return nil, insertOrUpsertBodyDecodeError(ctx, err)
		}
		size, exact, err := body.SinglePartitionBinarySize(primary)
		if err != nil {
			return nil, insertOrUpsertBodyDecodeError(ctx, err)
		}
		if exact {
			sizes = []uint64{size}
		}
	}
	if sizes == nil {
		content, err := mutable.readRows(ctx)
		if err != nil {
			return nil, insertOrUpsertBodyDecodeError(ctx, err)
		}
		// Visit rows in source order so nullable-vector positions advance once
		// across all partitions. Use columns after function materialization.
		primaryColumn := message.UpsertPrimaryKeyColumn(primary, content.GetPrimaryKeys())
		fields := append(append([]*schemapb.FieldData(nil), content.GetColumns()...), primaryColumn)
		source := &msgpb.InsertRequest{NumRows: uint64(len(content.GetRowIds().GetData())), RowIDs: content.GetRowIds().GetData(), FieldsData: fields, Version: msgpb.InsertDataVersion_ColumnBased}
		sizer, err := fastpb.NewInsertRowsSizer(source)
		if err != nil {
			return nil, insertOrUpsertSizingError(err)
		}
		for range header.GetPartitions() {
			sizer.AddPartition()
		}
		for row := range source.RowIDs {
			partition := 0
			if len(content.PartitionIndexes) > 0 {
				partition = int(content.PartitionIndexes[row])
			}
			if err := sizer.AddRow(row, partition); err != nil {
				return nil, insertOrUpsertSizingError(err)
			}
		}
		sizes, err = sizer.Sizes()
		if err != nil {
			return nil, insertOrUpsertSizingError(err)
		}
	}
	outMsg := msg
	var deleteBytes uint64
	rewritten, pkDeleteBytes, err := impl.pkIndex.buildUpsertWithCompanionDeletes(ctx, msg, readProjection)
	if err != nil {
		return nil, err
	}
	if rewritten != nil {
		outMsg = rewritten
		deleteBytes = pkDeleteBytes
		upserted := message.MustAsMutableUpsertMessageV2(outMsg)
		upsertedHeader := upserted.Header()
		header.DeleteRows = upsertedHeader.DeleteRows
		mutable.overwriteHeader = func() {
			upsertedHeader.Partitions = header.Partitions
			upserted.OverwriteHeader(upsertedHeader)
		}
	} else if header.GetDeleteRows() > 0 {
		body, err := readProjection()
		if err != nil {
			return nil, insertOrUpsertBodyDecodeError(ctx, err)
		}
		deleteBytes = uint64(proto.Size(&message.UpsertMessageBody{DeleteEffects: body.GetDeleteEffects()}))
	}
	session := txn.GetTxnSessionFromContext(ctx)
	requests := make([]*shards.AssignSegmentRequest, len(header.GetPartitions()))
	for index, partition := range header.GetPartitions() {
		partition.BinarySize = sizes[index]
		requests[index] = &shards.AssignSegmentRequest{CollectionID: collectionID, PartitionID: partition.GetPartitionId(), ModifiedMetrics: stats.ModifiedMetrics{Rows: partition.GetRows(), BinarySize: partition.GetBinarySize()}, TimeTick: msg.TimeTick()}
		if session != nil {
			requests[index].TxnSession = session
		}
	}
	assignments, err := impl.assignRowSegments(msg.VChannel(), header.Partitions, requests)
	if errors.IsAny(err, shards.ErrTimeTickTooOld, shards.ErrWaitForNewSegment, shards.ErrFencedAssign) {
		return nil, redo.ErrRedo
	}
	if err != nil {
		return nil, insertOrUpsertMetadataError(err)
	}
	for _, assignment := range assignments {
		defer assignment.Ack()
	}
	mutable.overwriteHeader()
	if header.GetDeleteRows() > 0 {
		impl.shardManager.RecordDelete(msg.VChannel(), msg.TimeTick(), header.GetDeleteRows(), deleteBytes)
	}

	if rewritten != nil {
		utility.SetAppendResultMessage(ctx, outMsg)
	}
	appendDispatched = true
	return appendOp(ctx, outMsg)
}

// Match legacy Insert's terminal metadata classification. Other failures keep
// their existing retry/cancellation semantics.
func insertOrUpsertMetadataError(err error) error {
	if errors.IsAny(err, shards.ErrCollectionNotFound, shards.ErrCollectionSchemaNotFound, shards.ErrPartitionNotFound) {
		return errors.Join(status.NewUnrecoverableError("row-write target metadata is missing"), err)
	}
	return err
}

// Sizing only reads the admitted row representation; retrying the same payload
// cannot repair a structural error. Keep the original cause for diagnostics.
func insertOrUpsertSizingError(err error) error {
	return errors.Join(status.NewUnrecoverableError("invalid row-write sizing data"), err)
}

func insertOrUpsertBodyDecodeError(ctx context.Context, err error) error {
	return status.RowWriteDecodeError(ctx, err)
}
