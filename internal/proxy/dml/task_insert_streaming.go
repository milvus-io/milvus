package dml

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus/internal/util/routing"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/fastpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// we only overwrite the Execute function
// TODO: InsertMessageHeader does not carry SchemaVersion, which means the consistency gate
// in StreamingNode cannot tell whether an insert was produced before or after a schema change.
// This can cause a deadlock when the gate waits for inserts at the new schema version that
// will never arrive. The companion PR https://github.com/milvus-io/milvus/pull/48139
// resolves this by propagating SchemaVersion through the insert path.
func (it *InsertTask) Execute(ctx context.Context) error {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Insert-Execute")
	defer sp.End()

	collID := it.collectionID
	it.insertMsg.CollectionID = collID

	channelNames := it.vChannels
	if len(channelNames) == 0 {
		var err error
		channelNames, err = it.chMgr.GetVChannels(collID)
		if err != nil {
			mlog.Warn(ctx, "get vChannels failed", mlog.FieldCollectionID(collID), mlog.Err(err))
			it.result.Status = merr.Status(err)
			return err
		}
	}

	rows := &splitWriteRows{}
	for attempt := 0; ; attempt++ {
		channelNames = it.writeRoute.ChannelNames(channelNames)
		mlog.Debug(ctx, "send insert request to virtual channels",
			mlog.String("partition", it.insertMsg.GetPartitionName()),
			mlog.FieldCollectionID(collID),
			mlog.Strings("virtual_channels", channelNames),
			mlog.FieldTaskID(it.ID()),
			mlog.Bool("is_parition_key", it.partitionKeys != nil))

		var ez *message.CipherConfig
		if hookutil.IsClusterEncryptionEnabled() {
			ez = hookutil.GetEzByCollProperties(it.schema.GetProperties(), it.collectionID).AsMessageConfig()
		}

		// start to repack insert data
		var msgs []message.MutableMessage
		var err error
		idempotency := it.idempotentInsertDecoration()
		if it.partitionKeys == nil {
			msgs, err = repackInsertDataForStreamingService(it.TraceCtx(), it.GetMetaCache(), channelNames, it.insertMsg, it.result, ez, it.schemaVersion, nil, idempotency, it.writeRoute, rows)
		} else {
			msgs, err = repackInsertDataWithPartitionKeyForStreamingService(it.TraceCtx(), it.GetMetaCache(), channelNames, it.insertMsg, it.result, it.partitionKeys, ez, it.schema, it.schemaVersion, nil, idempotency, it.writeRoute, rows)
		}
		if err != nil {
			mlog.Warn(ctx, "assign segmentID and repack insert data failed", mlog.Err(err))
			it.result.Status = merr.Status(err)
			return err
		}
		resp := streaming.WAL().AppendMessagesWithOptions(ctx, msgs, streaming.AppendOption{
			IdempotencyKey: it.idempotencyKey,
		})
		invalidateMismatchedWriteSchema(ctx, it.GetMetaCache(), collID, resp)
		refused, appendErr := splitRejections(msgs, resp)
		if appendErr != nil {
			if status.AsStreamingError(appendErr).IsSchemaVersionMismatch() {
				appendErr = merr.ErrCollectionSchemaMismatch
			}
			it.result.Status = merr.Status(appendErr)
			return nil
		}
		if len(refused) > 0 {
			info, err := refreshSplitRoute(ctx, it.GetMetaCache(), collID, attempt)
			if err != nil {
				return err
			}
			it.writeRoute = info.WriteRoute
			channelNames = info.VChannels
			it.result.Timestamp = max(it.result.Timestamp, resp.MaxTimeTick())
			if it.idempotencyEnabled {
				rows = &splitWriteRows{}
				if it.generatedPK != nil {
					if err = it.reassignAutoIDForStableIdempotency(it.generatedPK, channelNames); err != nil {
						return err
					}
				}
			} else {
				rows.retry(refused)
			}
			continue
		}
		// Update result.Timestamp for session consistency.
		it.result.Timestamp = max(it.result.Timestamp, resp.MaxTimeTick())

		if it.idempotencyEnabled {
			warnOnPartialIdempotentDuplicate(ctx, it.idempotencyKey, resp)
			if err := mergeDuplicateInsertResults(it.result, resp); err != nil {
				// The append itself already committed (or deduplicated) durably; the
				// only reachable cause of a merge failure is an EXPLICIT idempotency
				// key reused with a payload of a DIFFERENT SHAPE (row count / PK
				// type), so the stored duplicate result does not line up with this
				// request structurally (auto keys hash the payload and cannot
				// diverge). Surface that as an input error naming the misuse —
				// reporting an internal failure here would tell the client an insert
				// failed when its data exists, deterministically on every retry. The
				// mismatch detail goes to the log.
				//
				// NOTE: this is best-effort, not a payload-equality guarantee. The
				// key is trusted by design (no request fingerprint is stored): a key
				// reused with a same-shape but different payload merges cleanly and
				// returns the original insert's result. Key uniqueness per logical
				// request is the client's contract; see the WithIdempotencyKey docs.
				mlog.Warn(ctx, "idempotent duplicate insert result does not match this request", mlog.Err(err))
				it.result.Status = merr.Status(merr.WrapErrParameterInvalidMsg(
					"idempotency key was reused with a different payload; the server kept the original insert result",
				))
			}
		}
		return nil
	}
}

func repackInsertDataForStreamingService(
	ctx context.Context,
	metaCache Cache,
	channelNames []string,
	insertMsg *msgstream.InsertMsg,
	result *milvuspb.MutationResult,
	ez *message.CipherConfig,
	schemaVersion int32,
	partialUpdateCASGroups map[string]*messagespb.PartialUpdateCAS,
	idempotency *insertIdempotencyDecoration,
	route *routing.WriteRoute,
	rows *splitWriteRows,
) ([]message.MutableMessage, error) {
	messages := make([]message.MutableMessage, 0)
	channel2RowOffsets, err := assignChannelsByPK(result.IDs, channelNames, insertMsg, route)
	if err != nil {
		return nil, err
	}
	partitionName := insertMsg.PartitionName
	partitionID, err := metaCache.GetPartitionID(ctx, insertMsg.GetDbName(), insertMsg.CollectionName, partitionName)
	if err != nil {
		return nil, err
	}

	for channel, rowOffsets := range channel2RowOffsets {
		if rows != nil {
			group := rowOffsets[:0]
			physical := route.Target(channel).PhysicalWriteVChannel
			for _, offset := range rowOffsets {
				if rows.include(physical, offset) {
					group = append(group, offset)
				}
			}
			rowOffsets = group
			if len(rowOffsets) == 0 {
				continue
			}
		}

		partialUpdateCAS, err := getPartialUpdateCASForStreamingService(partialUpdateCASGroups, route.Target(channel).PhysicalWriteVChannel)
		if err != nil {
			return nil, err
		}

		// segment id is assigned at streaming node.
		msgs, err := repackInsertDataByPartitionForStreamingService(
			ctx,
			partitionID,
			partitionName,
			rowOffsets,
			channel,
			insertMsg,
			ez,
			schemaVersion,
			partialUpdateCAS,
			idempotency, route,
		)
		if err != nil {
			return nil, err
		}
		messages = append(messages, msgs...)
	}
	return messages, nil
}

func repackInsertDataWithPartitionKeyForStreamingService(
	ctx context.Context,
	metaCache Cache,
	channelNames []string,
	insertMsg *msgstream.InsertMsg,
	result *milvuspb.MutationResult,
	partitionKeys *schemapb.FieldData,
	ez *message.CipherConfig,
	schema *schemapb.CollectionSchema,
	schemaVersion int32,
	partialUpdateCASGroups map[string]*messagespb.PartialUpdateCAS,
	idempotency *insertIdempotencyDecoration,
	route *routing.WriteRoute,
	rows *splitWriteRows,
) ([]message.MutableMessage, error) {
	messages := make([]message.MutableMessage, 0)

	var channel2RowOffsets map[string][]int
	var err error
	if dql.NamespacePartitionKeyModeEnabled(schema) && insertMsg.Namespace != nil {
		channel2RowOffsets, err = assignChannelsByNamespace(*insertMsg.Namespace, channelNames, insertMsg)
	} else {
		channel2RowOffsets, err = assignChannelsByPK(result.IDs, channelNames, insertMsg, route)
	}
	if err != nil {
		return nil, err
	}
	partitionNames, err := getDefaultPartitionsInPartitionKeyMode(ctx, metaCache, insertMsg.GetDbName(), insertMsg.CollectionName)
	if err != nil {
		mlog.Warn(ctx, "get default partition names failed in partition key mode",
			mlog.FieldCollectionName(insertMsg.CollectionName),
			mlog.Err(err))
		return nil, err
	}

	// Get partition ids
	partitionIDs := make(map[string]int64, 0)
	for _, partitionName := range partitionNames {
		partitionID, err := metaCache.GetPartitionID(ctx, insertMsg.GetDbName(), insertMsg.CollectionName, partitionName)
		if err != nil {
			mlog.Warn(ctx, "get partition id failed",
				mlog.FieldCollectionName(insertMsg.CollectionName),
				mlog.FieldPartitionName(partitionName),
				mlog.Err(err))
			return nil, err
		}
		partitionIDs[partitionName] = partitionID
	}

	hashValues, err := typeutil.HashKey2Partitions(partitionKeys, partitionNames)
	if err != nil {
		mlog.Warn(ctx, "has partition keys to partitions failed",
			mlog.FieldCollectionName(insertMsg.CollectionName),
			mlog.Err(err))
		return nil, err
	}
	for channel, rowOffsets := range channel2RowOffsets {
		if rows != nil {
			group := rowOffsets[:0]
			physical := route.Target(channel).PhysicalWriteVChannel
			for _, offset := range rowOffsets {
				if rows.include(physical, offset) {
					group = append(group, offset)
				}
			}
			rowOffsets = group
			if len(rowOffsets) == 0 {
				continue
			}
		}

		partialUpdateCAS, err := getPartialUpdateCASForStreamingService(partialUpdateCASGroups, route.Target(channel).PhysicalWriteVChannel)
		if err != nil {
			return nil, err
		}

		partition2RowOffsets := make(map[string][]int)
		for _, idx := range rowOffsets {
			partitionName := partitionNames[hashValues[idx]]
			if _, ok := partition2RowOffsets[partitionName]; !ok {
				partition2RowOffsets[partitionName] = []int{}
			}
			partition2RowOffsets[partitionName] = append(partition2RowOffsets[partitionName], idx)
		}

		for partitionName, rowOffsets := range partition2RowOffsets {
			msgs, err := repackInsertDataByPartitionForStreamingService(
				ctx,
				partitionIDs[partitionName],
				partitionName,
				rowOffsets,
				channel,
				insertMsg,
				ez,
				schemaVersion,
				partialUpdateCAS,
				idempotency, route,
			)
			if err != nil {
				return nil, err
			}
			messages = append(messages, msgs...)
		}
	}
	return messages, nil
}

func getPartialUpdateCASForStreamingService(
	groups map[string]*messagespb.PartialUpdateCAS,
	channel string,
) (*messagespb.PartialUpdateCAS, error) {
	if groups == nil {
		return nil, nil
	}
	meta, ok := groups[channel]
	if !ok {
		return nil, merr.WrapErrServiceInternalMsg("partial update insert has no CAS metadata for vchannel %s", channel)
	}
	if meta == nil {
		return nil, merr.WrapErrServiceInternalMsg("partial update insert has nil CAS metadata for vchannel %s", channel)
	}
	return meta, nil
}

func repackInsertDataByPartitionForStreamingService(
	ctx context.Context,
	partitionID int64,
	partitionName string,
	rowOffsets []int,
	channel string,
	insertMsg *msgstream.InsertMsg,
	ez *message.CipherConfig,
	schemaVersion int32,
	partialUpdateCAS *messagespb.PartialUpdateCAS,
	idempotency *insertIdempotencyDecoration,
	route *routing.WriteRoute,
) ([]message.MutableMessage, error) {
	if paramtable.Get().ProxyCfg.SplitChunkProxy.GetAsBool() {
		return repackInsertDataAtProxyForStreamingService(
			ctx,
			partitionID,
			partitionName,
			rowOffsets,
			channel,
			insertMsg,
			ez,
			schemaVersion,
			partialUpdateCAS,
			channelmgr.GetActiveWALName(),
			idempotency, route,
		)
	}
	return buildSingleInsertMessageForStreamingService(
		partitionID,
		partitionName,
		rowOffsets,
		channel,
		insertMsg,
		ez,
		schemaVersion,
		partialUpdateCAS,
		idempotency, route,
	)
}

// buildSingleInsertMessageForStreamingService builds exactly one logical V1
// insert message per (channel, partition) group. The view encoder writes the
// selected rows directly into the final protobuf payload without materializing
// copied RowIDs, Timestamps, or FieldsData columns in Proxy.
func buildSingleInsertMessageForStreamingService(
	partitionID int64,
	partitionName string,
	rowOffsets []int,
	channel string,
	insertMsg *msgstream.InsertMsg,
	ez *message.CipherConfig,
	schemaVersion int32,
	partialUpdateCAS *messagespb.PartialUpdateCAS,
	idempotency *insertIdempotencyDecoration,
	route *routing.WriteRoute,
) ([]message.MutableMessage, error) {
	if len(rowOffsets) == 0 {
		return nil, nil
	}
	if err := insertMsg.CheckAligned(); err != nil {
		return nil, err
	}

	template := &msgpb.InsertRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_Insert),
			commonpbutil.WithTimeStamp(insertMsg.BeginTimestamp),
			commonpbutil.WithSourceID(insertMsg.GetBase().GetSourceID()),
		),
		DbID:           insertMsg.GetDbID(),
		CollectionID:   insertMsg.GetCollectionID(),
		PartitionID:    partitionID,
		DbName:         insertMsg.GetDbName(),
		CollectionName: insertMsg.GetCollectionName(),
		PartitionName:  partitionName,
		SegmentID:      0, // segment id is assigned at StreamingNode.
		ShardName:      route.Target(channel).PhysicalWriteVChannel,
		NumRows:        uint64(len(rowOffsets)),
		Version:        msgpb.InsertDataVersion_ColumnBased,
		Namespace:      insertMsg.Namespace,
	}
	if partialUpdateCAS != nil {
		// CAS lives in Base.Properties and must be present before the encoder
		// computes the exact body size.
		if err := message.EncodePartialUpdateCASIntoInsertTemplate(partialUpdateCAS, template); err != nil {
			return nil, err
		}
	}

	encoder, err := fastpb.NewInsertRequestViewEncoder(template, insertMsg.InsertRequest, rowOffsets)
	if err != nil {
		return nil, err
	}
	header := &message.InsertMessageHeader{
		CollectionId: insertMsg.GetCollectionID(),
		Partitions: []*message.PartitionSegmentAssignment{
			{
				PartitionId: partitionID,
				Rows:        uint64(len(rowOffsets)),
				BinarySize:  0, // StreamingNode uses the encoded message size when absent.
			},
		},
		SchemaVersion: &schemaVersion,
	}
	// The idempotency result is stamped on this path too: which layer splits the
	// payload is a transport decision, while what a duplicate is answered with
	// belongs to the write.
	target := route.Target(channel)
	if target.Preparing() {
		header.SplitTargetOrdinal = &target.SplitTargetOrdinal
		header.SplitTargetVchannel = target.LogicalVChannel
	}
	if err := idempotency.decorate(header, rowOffsets); err != nil {
		return nil, err
	}
	builder := message.NewInsertMessageBuilderV1().
		WithVChannel(target.PhysicalWriteVChannel).
		WithHeader(header).
		WithBodyEncoder(encoder).
		WithIdempotencyKey(idempotency.idempotencyKey())
	if partialUpdateCAS != nil {
		if err := builder.MarkPartialUpdateCASForBodyEncoder(); err != nil {
			return nil, err
		}
	}
	msg, err := builder.
		WithCipher(ez).
		BuildMutable()
	if err != nil {
		return nil, err
	}
	return []message.MutableMessage{msg}, nil
}

func repackInsertDataAtProxyForStreamingService(
	ctx context.Context,
	partitionID int64,
	partitionName string,
	rowOffsets []int,
	channel string,
	insertMsg *msgstream.InsertMsg,
	ez *message.CipherConfig,
	schemaVersion int32,
	partialUpdateCAS *messagespb.PartialUpdateCAS,
	walName message.WALName,
	idempotency *insertIdempotencyDecoration,
	route *routing.WriteRoute,
) ([]message.MutableMessage, error) {
	type pendingInsertPack struct {
		rowOffsets []int
		insertMsg  *msgstream.InsertMsg
	}

	maxMessageSize := paramtable.Get().PulsarCfg.MaxMessageSize.GetAsInt()
	messages := make([]message.MutableMessage, 0)
	pending := []pendingInsertPack{{rowOffsets: rowOffsets}}
	for len(pending) > 0 {
		pack := pending[0]
		pending = pending[1:]
		if pack.insertMsg == nil {
			packedMsgs, err := channelmgr.GenInsertMsgsByPartition(
				ctx,
				0,
				partitionID,
				partitionName,
				pack.rowOffsets,
				channel,
				insertMsg,
				walName,
			)
			if err != nil {
				return nil, err
			}

			generated := make([]pendingInsertPack, 0, len(packedMsgs))
			rowOffsetCursor := 0
			for _, packedMsg := range packedMsgs {
				packedInsertMsg := packedMsg.(*msgstream.InsertMsg)
				nextRowOffsetCursor := rowOffsetCursor + int(packedInsertMsg.GetNumRows())
				generated = append(generated, pendingInsertPack{
					rowOffsets: pack.rowOffsets[rowOffsetCursor:nextRowOffsetCursor],
					insertMsg:  packedInsertMsg,
				})
				rowOffsetCursor = nextRowOffsetCursor
			}
			pending = append(generated, pending...)
			continue
		}

		// packed insert data may share backing storage with insertMsg. Building
		// the streaming message serializes it before it leaves this function.
		msg, err := buildInsertMessageForStreamingService(
			pack.insertMsg.InsertRequest,
			insertMsg.CollectionID,
			partitionID,
			channel,
			schemaVersion,
			ez,
			partialUpdateCAS,
			pack.rowOffsets,
			idempotency, route,
		)
		if err != nil {
			return nil, err
		}

		// Entity-size packing counts only column bytes, so the built envelope is
		// always larger than the budget the packer spent: row ids, timestamps and
		// proto framing are never counted. That gap is deliberate and harmless for
		// a plain insert -- pulsar.maxMessageSize is set below the broker's own
		// limit precisely so the envelope fits in the headroom -- which is why an
		// oversized plain message is accepted here rather than re-split.
		//
		// CAS metadata and the idempotency result are different: both are attached
		// after packing and neither is bounded by the row budget. The idempotency
		// result carries every primary key the write unit produced, so it grows
		// with the row count and can exhaust the headroom outright. When a message
		// carrying one of them crosses the limit, split the row offsets and rebuild.
		//
		// Rejecting instead would make any insert large enough to be split fail
		// deterministically the moment idempotency is enabled, while the identical
		// batch succeeds with it off.
		carriesUnbudgetedMetadata := partialUpdateCAS != nil || idempotency.enabled()
		if maxMessageSize <= 0 || !carriesUnbudgetedMetadata || msg.EstimateSize() <= maxMessageSize {
			messages = append(messages, msg)
			continue
		}
		if len(pack.rowOffsets) == 1 {
			return nil, merr.WrapErrParameterTooLarge(fmt.Sprintf(
				"a single insert row does not fit in one WAL message: size=%d bytes, limit=%d bytes",
				msg.EstimateSize(), maxMessageSize,
			))
		}

		middle := len(pack.rowOffsets) / 2
		pending = append([]pendingInsertPack{
			{rowOffsets: pack.rowOffsets[:middle]},
			{rowOffsets: pack.rowOffsets[middle:]},
		}, pending...)
	}
	return messages, nil
}

func buildInsertMessageForStreamingService(
	insertRequest *message.InsertRequest,
	collectionID int64,
	partitionID int64,
	channel string,
	schemaVersion int32,
	ez *message.CipherConfig,
	partialUpdateCAS *messagespb.PartialUpdateCAS,
	rowOffsets []int,
	idempotency *insertIdempotencyDecoration,
	route *routing.WriteRoute,
) (message.MutableMessage, error) {
	insertRequest.ShardName = route.Target(channel).PhysicalWriteVChannel
	header := &message.InsertMessageHeader{
		CollectionId: collectionID,
		Partitions: []*message.PartitionSegmentAssignment{
			{
				PartitionId: partitionID,
				Rows:        insertRequest.GetNumRows(),
				BinarySize:  0, // TODO: current not used, message estimate size is used.
			},
		},
		SchemaVersion: &schemaVersion,
	}
	target := route.Target(channel)
	if target.Preparing() {
		header.SplitTargetOrdinal = &target.SplitTargetOrdinal
		header.SplitTargetVchannel = target.LogicalVChannel
	}
	if err := idempotency.decorate(header, rowOffsets); err != nil {
		return nil, err
	}
	builder := message.NewInsertMessageBuilderV1().
		WithVChannel(target.PhysicalWriteVChannel).
		WithHeader(header).
		WithBody(insertRequest).
		WithIdempotencyKey(idempotency.idempotencyKey())
	if partialUpdateCAS != nil {
		if err := builder.AddPartialUpdateCAS(partialUpdateCAS); err != nil {
			return nil, err
		}
	}
	return builder.
		WithCipher(ez).
		BuildMutable()
}
