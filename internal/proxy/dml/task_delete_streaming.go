package dml

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/hookutil"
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

	rows := &splitWriteRows{}
	var routeRetry splitRouteRetry
	for {
		result, numRows, err := packDeleteMessages(
			ctx, dt.primaryKeys,
			dt.vChannels, dt.idAllocator,
			dt.ts, dt.collectionID,
			dt.req.GetCollectionName(),
			dt.partitionID, dt.req.GetPartitionName(),
			dt.req.GetDbName(),
			dt.writeRoute, rows,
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
			target := dt.writeRoute.Target(deleteMsg.GetShardName())
			header := &message.DeleteMessageHeader{
				CollectionId: dt.collectionID,
				Rows:         uint64(deleteMsg.NumRows),
			}
			var splitTarget *message.SplitTargetHeader
			if target.Preparing() {
				splitTarget = &message.SplitTargetHeader{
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
			msgs = append(msgs, msg)
		}

		mlog.Debug(ctx, "send delete request to virtual channels",
			mlog.String("collectionName", dt.req.GetCollectionName()),
			mlog.Int64("collectionID", dt.collectionID),
			mlog.Strings("virtual_channels", dt.vChannels),
			mlog.Int64("taskID", dt.ID()),
			mlog.Duration("prepare duration", dt.tr.RecordSpan()))

		resp := streaming.WAL().AppendMessages(ctx, msgs...)
		refused, err := splitRejections(msgs, resp)
		if err != nil {
			mlog.Warn(ctx, "append messages to wal failed", mlog.Err(err))
			return err
		}
		dt.sessionTS = max(dt.sessionTS, resp.MaxTimeTick())
		if len(refused) == 0 {
			dt.count += numRows
			return nil
		}
		for ch, offsets := range rows.sent {
			if !refused[ch] {
				dt.count += int64(len(offsets))
			}
		}
		rows.retry(refused)
		info, err := routeRetry.refresh(ctx, dt.GetMetaCache(), dt.collectionID)
		if err != nil {
			return err
		}
		dt.writeRoute = info.WriteRoute
		dt.vChannels = dt.writeRoute.ChannelNames(info.VChannels)
	}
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
