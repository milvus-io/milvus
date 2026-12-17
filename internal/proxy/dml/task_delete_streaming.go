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

// Execute is a function to delete task by streaming service
// we only overwrite the Execute function
func (dt *DeleteTask) Execute(ctx context.Context) (err error) {
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "Proxy-Delete-Execute")
	defer sp.End()

	if len(dt.req.GetExpr()) == 0 {
		return merr.WrapErrParameterInvalid("valid expr", "empty expr", "invalid expression")
	}

	dt.tr = timerecord.NewTimeRecorder(fmt.Sprintf("proxy execute delete %d", dt.ID()))

	result, numRows, err := repackDeleteMessages(
		ctx, dt.primaryKeys,
		dt.vChannels, dt.idAllocator,
		dt.ts, dt.collectionID,
		dt.req.GetCollectionName(),
		dt.partitionID, dt.req.GetPartitionName(),
		dt.req.GetDbName(),
	)
	if err != nil {
		return err
	}

	var ez *message.CipherConfig
	if hookutil.IsClusterEncryptionEnabled() {
		ez = hookutil.GetEzByCollProperties(dt.schema.CollectionSchema.GetProperties(), dt.collectionID).AsMessageConfig()
	}

	var msgs []message.MutableMessage
	for _, deleteMsg := range result {
		msg, err := message.NewDeleteMessageBuilderV1().
			WithHeader(&message.DeleteMessageHeader{
				CollectionId: dt.collectionID,
				Rows:         uint64(deleteMsg.NumRows),
			}).
			WithBody(deleteMsg.DeleteRequest).
			WithVChannel(deleteMsg.GetShardName()).
			WithCipher(ez).
			BuildMutable()
		if err != nil {
			return err
		}
		msgs = append(msgs, msg)
	}

	mlog.Debug(ctx, "send delete request to virtual channels",
		mlog.String("collectionName", dt.req.GetCollectionName()),
		mlog.Int64("collectionID", dt.collectionID),
		mlog.Strings("virtual_channels", dt.vChannels),
		mlog.Int64("taskID", dt.ID()),
		mlog.Duration("prepare duration", dt.tr.RecordSpan()))

	var maxTS uint64
	for i, wave := range splitMessagesIntoWaves(msgs) {
		resp := streaming.WAL().AppendMessages(ctx, wave...)
		if err := unwrapStreamingDeleteError(resp, wave); err != nil {
			mlog.Warn(ctx, "append messages to wal failed", mlog.Int("wave", i), mlog.Err(err))
			if maxTS > 0 && merr.IsRetryableErr(err) {
				// Earlier waves are already persisted; project retryable errors to
				// non-retriable ErrServiceWriteOutcomeUnknown so SDK interceptors do
				// not silently replay the entire Delete request.
				return merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "delete wave=%d failed after earlier waves committed", i)
			}
			return err
		}
		maxTS = max(maxTS, resp.MaxTimeTick())
	}
	dt.sessionTS = maxTS
	if len(msgs) > 0 && dt.sessionTS == 0 {
		// All waves/vchannels returned IgnoreOperation (0 matching PKs in target
		// partition). Fall back to the scheduler-assigned DeleteTask timestamp
		// so session consistency never regresses to 0.
		dt.sessionTS = dt.ts
	}
	dt.count += numRows
	return nil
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
// primary key index verification finds zero matching PKs in the target
// partition) while preserving index-aligned error mapping for real failures.
func unwrapStreamingDeleteError(resp streaming.AppendResponses, msgs []message.MutableMessage) error {
	filtered := streaming.AppendResponses{
		Responses: make([]streaming.AppendResponse, len(resp.Responses)),
	}
	for i, r := range resp.Responses {
		if r.Error != nil && status.AsStreamingError(r.Error).IsIgnoredOperation() {
			continue
		}
		filtered.Responses[i] = r
	}
	return unwrapStreamingMutationError(filtered, msgs)
}
