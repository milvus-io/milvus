package dml

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type deleteWaveItem struct {
	msg     message.MutableMessage
	offsets []int
	rows    int64
}

// Execute is a function to delete task by streaming service
// we only overwrite the Execute function
func (dt *DeleteTask) Execute(ctx context.Context) (err error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Delete-Execute")
	defer sp.End()

	if len(dt.req.GetExpr()) == 0 {
		return merr.WrapErrParameterInvalid("valid expr", "empty expr", "invalid expression")
	}

	dt.tr = timerecord.NewTimeRecorder(fmt.Sprintf("proxy execute delete %d", dt.ID()))

	rows := &splitWriteRows{}
	routeRetry := newSplitRouteRetry(dt.routeUpdateTS)
	var maxTS uint64
	var committedRows int64
	committedAny := false
	anyIgnored := false
	for splitRound := 0; ; splitRound++ {
		result, _, err := packDeleteMessages(
			ctx, dt.primaryKeys,
			dt.vChannels, dt.idAllocator,
			dt.ts, dt.collectionID,
			dt.req.GetCollectionName(),
			dt.partitionID, dt.req.GetPartitionName(),
			dt.req.GetDbName(),
			dt.writeRoute, rows,
		)
		if err != nil {
			if committedAny && triggersAutomaticClientReplay(err) {
				mlog.Warn(ctx, "delete repack failed after earlier shards committed",
					mlog.FieldCollectionID(dt.collectionID), mlog.Err(err))
				return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "delete repack failed after earlier shards committed")
			}
			return err
		}

		var ez *message.CipherConfig
		if hookutil.IsClusterEncryptionEnabled() {
			ez = hookutil.GetEzByCollProperties(dt.schema.CollectionSchema.GetProperties(), dt.collectionID).AsMessageConfig()
		}

		items := make([]deleteWaveItem, 0, len(result))
		for idx, deleteMsg := range result {
			target := dt.writeRoute.Target(deleteMsg.GetShardName())
			header := &message.DeleteMessageHeader{
				CollectionId: dt.collectionID,
				Rows:         uint64(deleteMsg.NumRows),
			}
			var splitTarget *message.SplitTarget
			if target.Preparing() {
				splitTarget = &message.SplitTarget{
					Ordinal:  target.SplitTargetOrdinal,
					Vchannel: target.LogicalVChannel,
				}
			}
			deleteMsg.ShardName = target.PhysicalWriteVChannel
			msg, err := message.NewDeleteMessageBuilderV1().
				WithHeader(header).
				WithBody(deleteMsg.DeleteRequest).
				WithVChannel(target.PhysicalWriteVChannel).
				WithSplitTarget(splitTarget).
				WithCipher(ez).
				BuildMutable()
			if err != nil {
				return err
			}
			var offsets []int
			if idx < len(rows.messages) {
				offsets = rows.messages[idx]
			}
			items = append(items, deleteWaveItem{
				msg:     msg,
				offsets: offsets,
				rows:    deleteMsg.NumRows,
			})
		}

		mlog.Debug(ctx, "send delete request to virtual channels",
			mlog.String("collectionName", dt.req.GetCollectionName()),
			mlog.Int64("collectionID", dt.collectionID),
			mlog.Strings("virtual_channels", dt.vChannels),
			mlog.Int64("taskID", dt.ID()),
			mlog.Duration("prepare duration", dt.tr.RecordSpan()))

		waves := splitDeleteItemsIntoWaves(items)
		needSplitRetry := false
		var waveRefusalErrs map[string]error
		for waveIdx, wave := range waves {
			waveMsgs := make([]message.MutableMessage, len(wave))
			for j, item := range wave {
				waveMsgs[j] = item.msg
			}
			resp := streaming.WAL().AppendMessages(ctx, waveMsgs...)
			outcome := evaluateSplitAppend(waveMsgs, resp, true)
			refused, appendErr := outcome.refused, outcome.err
			if appendErr != nil {
				mlog.Warn(ctx, "append messages to wal failed", mlog.Int("wave", waveIdx), mlog.Err(appendErr))
				if status.AsStreamingError(appendErr).IsSchemaVersionMismatch() {
					appendErr = merr.ErrCollectionSchemaMismatch
				}
				sameWaveCompleted := outcome.hasCommitted || outcome.hasIgnored
				if (waveIdx > 0 || committedAny || (splitRound > 0 && sameWaveCompleted)) && triggersAutomaticClientReplay(appendErr) {
					// Earlier waves (including ignored waves that may come from a producer
					// retry of an earlier persisted attempt) or post-split-retry siblings
					// already completed; project replay-triggering errors to non-retriable
					// ErrServiceWriteOutcomeUnknown so SDK interceptors do not silently
					// replay the entire Delete request.
					return merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "delete wave=%d failed after earlier waves committed", waveIdx)
				}
				return appendErr
			}
			if len(refused) == 0 {
				anyIgnored = anyIgnored || outcome.hasIgnored
				maxTS = max(maxTS, resp.MaxTimeTick())
				for _, item := range wave {
					committedRows += item.rows
				}
				committedAny = true
				continue
			}
			var retrySlices [][]int
			for j, item := range wave {
				if refused[item.msg.VChannel()] {
					retrySlices = append(retrySlices, item.offsets)
				} else {
					committedRows += item.rows
					committedAny = true
					if resp.Responses[j].Error != nil && status.AsStreamingError(resp.Responses[j].Error).IsIgnoredOperation() {
						anyIgnored = true
					} else if resp.Responses[j].AppendResult != nil {
						maxTS = max(maxTS, resp.Responses[j].AppendResult.TimeTick)
					}
				}
			}
			for _, laterWave := range waves[waveIdx+1:] {
				for _, item := range laterWave {
					retrySlices = append(retrySlices, item.offsets)
				}
			}
			rows.retryOffsets(retrySlices...)
			waveRefusalErrs = outcome.refusalErrs
			needSplitRetry = true
			break
		}
		if !needSplitRetry {
			if anyIgnored {
				// At least one wave/vchannel skipped appending via IgnoreOperation
				// because the keys were already absent or deleted. Allocate a fresh
				// global TSO after AppendMessages returns so sessionTS strictly covers
				// any earlier WAL delete that caused the ignore (both all-ignored and
				// partially-ignored deletes) without falling back to pre-append dt.ts.
				ts, err := dt.tsoAllocator.AllocOne(ctx)
				if err != nil {
					mlog.Warn(ctx, "allocate fresh TSO for ignored delete failed", mlog.Err(err))
					if triggersAutomaticClientReplay(err) {
						// Even when every vchannel returned IgnoreOperation (maxTS == 0),
						// an ignored response can come from a ResumableProducer retry after
						// an earlier attempt persisted and lost its response. Project
						// retryable TSO errors to ErrServiceWriteOutcomeUnknown so SDK
						// interceptors do not silently replay the Delete over reinserted keys.
						return merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "allocate post-delete TSO failed after delete waves completed")
					}
					return err
				}
				maxTS = max(maxTS, ts)
			}
			dt.sessionTS = max(dt.sessionTS, maxTS)
			dt.count += committedRows
			return nil
		}
		info, err := routeRetry.refreshRefused(ctx, dt.GetMetaCache(), dt.collectionID, dt.vChannels, dt.writeRoute, waveRefusalErrs)
		if err != nil {
			if committedAny && triggersAutomaticClientReplay(err) {
				mlog.Warn(ctx, "delete split route refresh failed after earlier shards committed",
					mlog.FieldCollectionID(dt.collectionID), mlog.Err(err))
				return merr.Wrap(merr.ErrServiceWriteOutcomeUnknown, "delete split route refresh failed after earlier shards committed")
			}
			return err
		}
		dt.writeRoute = info.WriteRoute
		dt.routeUpdateTS = info.UpdateTimestamp
		dt.vChannels = dt.writeRoute.ChannelNames(info.VChannels)
	}
}

func splitDeleteItemsIntoWaves(items []deleteWaveItem) [][]deleteWaveItem {
	if len(items) == 0 {
		return nil
	}
	vchannelWave := make(map[string]int, len(items))
	var waves [][]deleteWaveItem
	for _, item := range items {
		vc := item.msg.VChannel()
		waveIdx := vchannelWave[vc]
		vchannelWave[vc] = waveIdx + 1
		if waveIdx == len(waves) {
			waves = append(waves, nil)
		}
		waves[waveIdx] = append(waves[waveIdx], item)
	}
	return waves
}

// splitMessagesIntoWaves partitions msgs into sequential waves where each wave
// contains at most one message per vchannel, preserving per-vchannel order.
// Appending one wave at a time keeps every Delete message an independent
// autocommit write instead of grouping same-vchannel messages into a WAL txn.
func splitMessagesIntoWaves(msgs []message.MutableMessage) [][]message.MutableMessage {
	if len(msgs) == 0 {
		return nil
	}
	vchannelWave := make(map[string]int, len(msgs))
	var waves [][]message.MutableMessage
	for _, msg := range msgs {
		vc := msg.VChannel()
		waveIdx := vchannelWave[vc]
		vchannelWave[vc] = waveIdx + 1
		if waveIdx == len(waves) {
			waves = append(waves, nil)
		}
		waves[waveIdx] = append(waves[waveIdx], msg)
	}
	return waves
}

// unwrapStreamingDeleteError ignores IgnoreOperation responses (returned when
// primary key index verification finds zero matching PKs) while preserving
// index-aligned error mapping for real failures.
// It also reports whether any response in resp was IgnoreOperation.
func unwrapStreamingDeleteError(resp streaming.AppendResponses, msgs []message.MutableMessage) (bool, error) {
	filtered := streaming.AppendResponses{
		Responses: make([]streaming.AppendResponse, len(resp.Responses)),
	}
	hasIgnored := false
	for i, r := range resp.Responses {
		if r.Error != nil && status.AsStreamingError(r.Error).IsIgnoredOperation() {
			hasIgnored = true
			continue
		}
		filtered.Responses[i] = r
	}
	return hasIgnored, unwrapStreamingMutationError(filtered, msgs)
}
