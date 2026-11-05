package shard

import (
	"context"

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
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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
	shardManager shards.ShardManager
	ops          map[message.MessageType]interceptors.AppendInterceptorCall
}

// initOpTable initializes the operation table for the segment interceptor.
func (impl *shardInterceptor) initOpTable() {
	impl.ops = map[message.MessageType]interceptors.AppendInterceptorCall{
		message.MessageTypeCreateCollection:   impl.handleCreateCollection,
		message.MessageTypeRestoreSnapshot:    impl.handleRestoreSnapshot,
		message.MessageTypeDropCollection:     impl.handleDropCollection,
		message.MessageTypeCreatePartition:    impl.handleCreatePartition,
		message.MessageTypeDropPartition:      impl.handleDropPartition,
		message.MessageTypeInsert:             impl.handleInsertMessage,
		message.MessageTypeUpsert:             impl.handleUpsert,
		message.MessageTypeDelete:             impl.handleDeleteMessage,
		message.MessageTypeManualFlush:        impl.handleManualFlushMessage,
		message.MessageTypeCreateSnapshot:     impl.handleCreateSnapshotMessage,
		message.MessageTypeSchemaChange:       impl.handleSchemaChange,
		message.MessageTypeAlterCollection:    impl.handleAlterCollection,
		message.MessageTypeCreateSegment:      impl.handleCreateSegment,
		message.MessageTypeFlush:              impl.handleFlushSegment,
		message.MessageTypeFlushAll:           impl.handleFlushAllMessage,
		message.MessageTypeAlterWAL:           impl.handleFlushAllMessage,
		message.MessageTypeTruncateCollection: impl.handleTruncateCollectionMessage,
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
	if ok && (msg.MessageType() == message.MessageTypeUpsert ||
		!funcutil.IsControlChannel(msg.VChannel()) || msg.IsPChannelLevel()) {
		// If the message type is registered in the interceptor, use the registered operation.
		// Upsert always reaches its handler for scope validation.
		// Other control-channel messages only order DDL/DCL and skip shard effects.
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
	impl.allocFunctionRunners(header.GetCollectionId(), createCollectionMsg.VChannel(), impl.shardManager.GetCollectionSchemaSnapshot(header.GetCollectionId()))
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
	function.GetManager().Release(dropCollectionMessage.Header().GetCollectionId(), WALFunctionRunnerKey(dropCollectionMessage.VChannel()))
	return msgID, nil
}

// handleCreatePartition handles the create partition message.
func (impl *shardInterceptor) handleCreatePartition(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	createPartitionMessage := message.MustAsMutableCreatePartitionMessageV1(msg)
	h := createPartitionMessage.Header()
	if err := impl.shardManager.CheckIfPartitionCanBeCreated(shards.PartitionUniqueKey{CollectionID: h.GetCollectionId(), PartitionID: h.GetPartitionId()}); err != nil {
		impl.shardManager.Logger().Warn(ctx, "partition already exists when creating partition", mlog.FieldCollectionID(h.GetCollectionId()), mlog.FieldPartitionID(h.GetPartitionId()))
		// TODO: idompotent for wal is required in future, but current milvus state is not recovered from wal.
		// return nil, status.NewUnrecoverableError(err.Error())
	}

	msgID, err := appendOp(ctx, msg)
	if err != nil {
		return nil, err
	}
	impl.shardManager.CreatePartition(message.MustAsImmutableCreatePartitionMessageV1(msg.IntoImmutableMessage(msgID)))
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
	return msgID, nil
}

// handleInsertMessage handles the insert message.
func (impl *shardInterceptor) handleInsertMessage(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	insertMsg := message.MustAsMutableInsertMessageV1(msg)
	// Assign segment for insert message.
	// !!! Current implementation a insert message only has one parition, but we need to merge the message for partition-key in future.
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
	deleteMessage := message.MustAsMutableDeleteMessageV1(msg)
	header := deleteMessage.Header()
	if err := impl.shardManager.CheckIfCollectionExists(header.GetCollectionId()); err != nil {
		// The collection can not be deleted at current shard, ignored
		return nil, status.NewUnrecoverableError(err.Error())
	}

	impl.shardManager.ApplyDelete(deleteMessage)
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
		// collection. It follows normal consuming ACK/resource-key ordering without
		// an additional dependency on Drop completion. Never synthesize an ACK or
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

	// Embed flushed segment IDs into the WAL message header before appending.
	if len(segmentIDs) > 0 {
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

type writeSchemaProvider interface {
	GetWriteSchema(int64, string) (*streamingpb.CollectionSchemaOfVChannel, error)
}

type deletePressureRecorder interface {
	RecordDelete(vchannel string, timeTick, rows, binarySize uint64)
}

// mutableUpsertInsert exposes nested row content to the existing function manager.
type mutableUpsertInsert struct {
	message.MutableUpsertMessageV2
	primary *schemapb.FieldSchema
}

func (u mutableUpsertInsert) MustBody() *msgpb.InsertRequest {
	body := u.MutableUpsertMessageV2.MustBody()
	fields := append([]*schemapb.FieldData(nil), body.GetColumns()...)
	fields = append(fields, message.UpsertPrimaryKeyColumn(u.primary, body.GetPrimaryKeys()))
	return &msgpb.InsertRequest{CollectionID: u.Header().GetCollectionId(), NumRows: message.UpsertRowCount(u.Header()), RowIDs: body.GetRowIds(), FieldsData: fields, Version: msgpb.InsertDataVersion_ColumnBased}
}

func (u mutableUpsertInsert) OverwriteBody(insert *msgpb.InsertRequest) {
	body := u.MutableUpsertMessageV2.MustBody()
	body.Columns = nil
	for _, field := range insert.GetFieldsData() {
		if field.GetFieldId() != u.primary.GetFieldID() {
			body.Columns = append(body.Columns, field)
		}
	}
	u.MutableUpsertMessageV2.OverwriteBody(body)
}

func (impl *shardInterceptor) writeSchema(collectionID int64, vchannel string) (*schemapb.CollectionSchema, error) {
	provider, ok := impl.shardManager.(writeSchemaProvider)
	if !ok {
		return nil, status.NewInner("shard write schema is not available")
	}
	schema, err := provider.GetWriteSchema(collectionID, vchannel)
	if err != nil {
		return nil, err
	}
	if schema.GetSchema() == nil {
		return nil, status.NewInner("shard write schema is not ready")
	}
	return schema.GetSchema(), nil
}

func (impl *shardInterceptor) handleUpsert(ctx context.Context, msg message.MutableMessage, appendOp interceptors.Append) (message.MessageID, error) {
	if err := message.ValidateUpsertEnvelope(msg); err != nil {
		return nil, status.NewUnrecoverableError("invalid Upsert envelope: %v", err)
	}
	upsert, err := message.AsMutableUpsertMessageV2(msg)
	if err != nil {
		return nil, status.NewUnrecoverableError("invalid Upsert envelope: %v", err)
	}
	header := upsert.Header()
	_, collectionID, _, parseErr := funcutil.ParseVChannel(msg.VChannel())
	if parseErr != nil || collectionID <= 0 || collectionID != header.GetCollectionId() || funcutil.IsControlChannel(msg.VChannel()) {
		return nil, status.NewUnrecoverableError("Upsert has an invalid collection or vchannel scope")
	}

	version, err := impl.shardManager.CheckIfCollectionSchemaVersionMatch(&message.InsertMessageHeader{CollectionId: collectionID, SchemaVersion: header.SchemaVersion})
	if errors.Is(err, shards.ErrCollectionSchemaVersionNotMatch) {
		return nil, status.NewSchemaVersionMismatch("schema version mismatch, input schema version: %d, collection schema version: %d", header.GetSchemaVersion(), version)
	}
	if err != nil {
		return nil, err
	}
	schema, err := impl.writeSchema(collectionID, msg.VChannel())
	if err != nil {
		return nil, err
	}

	if err := message.ValidateUpsertSchema(schema); err != nil {
		return nil, status.NewInvalidArgument("%v", err)
	}
	primary, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	body, err := message.ReadUpsertMetadata(ctx, msg)
	if err != nil {
		return nil, upsertBodyDecodeError(err)
	}
	if err := message.ValidateUpsert(header, body, primary); err != nil {
		return nil, status.NewUnrecoverableError("invalid Upsert body: %v", err)
	}
	if paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization.GetAsBool() {
		_, err := function.GetManager().Materialize(function.WithDeferredPreparation(ctx), collectionID, WALFunctionRunnerKey(msg.VChannel()), version, mutableUpsertInsert{MutableUpsertMessageV2: upsert, primary: primary})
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
	body, err = message.ReadUpsertMetadata(ctx, msg)
	if err != nil {
		return nil, upsertBodyDecodeError(err)
	}
	if err := message.ValidateUpsert(header, body, primary); err != nil {
		return nil, status.NewUnrecoverableError("invalid Upsert body: %v", err)
	}
	recorder, ok := impl.shardManager.(deletePressureRecorder)
	if !ok {
		return nil, status.NewInner("shard delete accounting is not available")
	}
	selections, err := message.UpsertSelections(header, body)
	if err != nil {
		return nil, err
	}
	if (body.GetPartialUpdateCas() != nil) != message.HasPartialUpdateCAS(msg) {
		return nil, status.NewUnrecoverableError("Upsert CAS marker and proof differ")
	}
	content, err := upsert.Body(ctx)
	if err != nil {
		return nil, upsertBodyDecodeError(err)
	}
	// Borrow all columns for exact selected-row sizing. The view encoder does not
	// copy vectors or materialize partition-sized FieldData objects.
	primaryColumn := message.UpsertPrimaryKeyColumn(primary, content.GetPrimaryKeys())
	fields := append(append([]*schemapb.FieldData(nil), content.GetColumns()...), primaryColumn)
	source := &msgpb.InsertRequest{NumRows: uint64(len(content.GetRowIds())), RowIDs: content.GetRowIds(), Timestamps: make([]uint64, len(content.GetRowIds())), FieldsData: fields, Version: msgpb.InsertDataVersion_ColumnBased}
	requests := make([]*shards.AssignSegmentRequest, len(header.GetPartitions()))
	for index, partition := range header.GetPartitions() {
		rows := make([]int, len(selections[index]))
		for i, row := range selections[index] {
			rows[i] = int(row)
		}
		selectedRowIDs := make([]int64, len(rows))
		for i, row := range rows {
			selectedRowIDs[i] = content.RowIds[row]
		}
		encoder, err := fastpb.NewUpsertViewEncoder(&message.UpsertMessageBody{RowIds: selectedRowIDs}, source, rows)
		if err != nil {
			return nil, err
		}
		size, err := encoder.EncodedSize()
		if err != nil {
			return nil, err
		}
		partition.BinarySize = uint64(size)
		requests[index] = &shards.AssignSegmentRequest{CollectionID: collectionID, PartitionID: partition.GetPartitionId(), ModifiedMetrics: stats.ModifiedMetrics{Rows: partition.GetRows(), BinarySize: partition.GetBinarySize()}, TimeTick: msg.TimeTick()}
		if session := txn.GetTxnSessionFromContext(ctx); session != nil {
			requests[index].TxnSession = session
		}
	}
	assigner, ok := impl.shardManager.(interface {
		AssignSegments([]*shards.AssignSegmentRequest) ([]*shards.AssignSegmentResult, error)
	})
	if !ok {
		return nil, status.NewInner("batch segment assignment is unavailable")
	}
	assignments, err := assigner.AssignSegments(requests)
	if errors.IsAny(err, shards.ErrTimeTickTooOld, shards.ErrWaitForNewSegment, shards.ErrFencedAssign) {
		return nil, redo.ErrRedo
	}
	if err != nil {
		return nil, err
	}
	for index, assignment := range assignments {
		defer assignment.Ack()
		header.Partitions[index].SegmentAssignment = &message.SegmentAssignment{SegmentId: assignment.SegmentID}
	}
	upsert.OverwriteHeader(header)
	if header.GetDeleteRows() > 0 {
		recorder.RecordDelete(msg.VChannel(), msg.TimeTick(), header.GetDeleteRows(), uint64(proto.Size(&message.UpsertMessageBody{DeleteEffects: body.GetDeleteEffects()})))
	}

	return appendOp(ctx, msg)
}

func upsertBodyDecodeError(err error) error {
	if errors.Is(err, message.ErrMalformedBody) {
		return status.NewUnrecoverableError("malformed Upsert transaction body: %v", err)
	}
	return err
}
