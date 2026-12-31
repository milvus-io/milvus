package dml

import (
	"context"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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
	routeRetry := newSplitRouteRetry(it.routeUpdateTS)
	var committedResps types.AppendResponses
	projectPartialCommitErr := func(err error, sameRoundCommitted bool, msg string) error {
		if (len(committedResps.Responses) > 0 || sameRoundCommitted) && !it.idempotencyEnabled && triggersAutomaticClientReplay(err) {
			mlog.Warn(ctx, msg, mlog.FieldCollectionID(collID), mlog.Err(err))
			return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, msg)
		}
		return err
	}
	for {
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

		msgs, err := packInsertOrUpsertMessages(ctx, it.GetMetaCache(), channelNames, it.insertMsg, it.result.GetIDs(), it.partitionKeys, it.schema, it.schemaVersion, ez, nil, message.IdempotencyKey(it.idempotencyKey), nil, 0, message.MessageTypeInsert, it.writeRoute, rows)
		if err != nil {
			mlog.Warn(ctx, "failed to pack Insert WAL messages", mlog.Err(err))
			err = projectPartialCommitErr(err, false, "insert repack failed after partial shard commit")
			it.result.Status = merr.Status(err)
			return err
		}
		resp := streaming.WAL().AppendMessagesWithOptions(ctx, msgs, streaming.AppendOption{
			IdempotencyKey: it.idempotencyKey,
		})
		invalidateMismatchedWriteSchema(ctx, it.GetMetaCache(), collID, resp)
		outcome := evaluateSplitAppend(msgs, resp, false)
		refused, appendErr := outcome.refused, outcome.err
		if appendErr != nil {
			mlog.Warn(ctx, "append messages to wal failed", mlog.Err(appendErr))
			appendErr = translateInsertAppendError(appendErr)
			appendErr = projectPartialCommitErr(appendErr, outcome.hasCommitted, "insert failed after partial shard commit")
			it.result.Status = merr.Status(appendErr)
			return nil
		}
		if len(refused) > 0 {
			for i, msg := range msgs {
				if !refused[msg.VChannel()] && resp.Responses[i].Error == nil {
					committedResps.Responses = append(committedResps.Responses, resp.Responses[i])
				}
			}
			info, err := routeRetry.refreshRefused(ctx, it.GetMetaCache(), collID, channelNames, it.writeRoute, outcome.refusalErrs)
			if err != nil {
				err = projectPartialCommitErr(err, false, "insert split route refresh failed after partial shard commit")
				it.result.Status = merr.Status(err)
				return err
			}
			it.writeRoute = info.WriteRoute
			it.routeUpdateTS = info.UpdateTimestamp
			channelNames = info.VChannels
			rows.retry(refused)
			if err := it.restabilizePendingAutoIDForSplitRetry(channelNames, rows.pendingOffsets()); err != nil {
				mlog.Warn(ctx, "failed to restabilize idempotent autoID assignment after split refresh",
					mlog.FieldCollectionID(collID), mlog.Err(err))
				err = projectPartialCommitErr(err, false, "insert idempotent autoID restabilization failed after partial shard commit")
				it.result.Status = merr.Status(err)
				return err
			}
			continue
		}
		committedResps.Responses = append(committedResps.Responses, resp.Responses...)
		// Overwrite PreExecute's placeholder EndTs with the max WAL TimeTick across
		// all committed shards (preserving deduplicated idempotent retry timestamps).
		it.result.Timestamp = committedResps.MaxTimeTick()

		if it.idempotencyEnabled {
			warnOnPartialIdempotentDuplicate(ctx, it.idempotencyKey, committedResps)
			if err := mergeDuplicateInsertResults(it.result, committedResps); err != nil {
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

// translateInsertAppendError translates streaming-dialect insert rejections into
// public merr codes at the Proxy boundary. Already-translated Milvus errors
// (such as ErrServiceWriteOutcomeUnknown from evaluateSplitAppend) pass through
// untouched so an ambiguous lost-ACK outcome is never remapped.
func translateInsertAppendError(err error) error {
	if err == nil || merr.IsMilvusError(err) {
		return err
	}
	if se := status.AsStreamingError(err); se != nil {
		switch {
		case se.IsPrimaryKeyDuplicate():
			return merr.WrapErrDuplicatePrimaryKeyMsg("%s", se.Cause)
		case se.IsInvalidArgument():
			return merr.WrapErrParameterInvalidMsg("%s", se.Cause)
		case se.IsSchemaVersionMismatch():
			return merr.ErrCollectionSchemaMismatch
		}
	}
	return err
}
