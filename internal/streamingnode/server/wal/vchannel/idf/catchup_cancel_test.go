package idf

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walview"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type blockingRowsReader struct {
	started chan struct{}
}

func (b *blockingRowsReader) ReadRows(ctx context.Context, _ *schemapb.CollectionSchema, _ []int64) (*msgpb.InsertRequest, error) {
	close(b.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestIDFCatchupCancellationDoesNotPublishGrowingStats(t *testing.T) {
	r, _ := newTestOracle(t)
	source := bm25Insert(t, 20, 2)
	msg := message.NewInsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1, Partitions: message.MustAsImmutableInsertMessageV1(source).Header().Partitions}).WithBody(&message.InsertMessageBody{}).MustBuildMutable().WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(source.MessageID())
	// Exercise a resident body as well: cancellation must not become a panic.
	message.MustAsImmutableInsertMessageV2(msg).MustBody()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, r.ApplyLiveEvent(ctx, walview.VChannelResourceEvent{Message: msg}), context.Canceled)
	require.Empty(t, r.growingStore.segments)
}

func TestIDFOracleCollectInsertStatsRespectsCallerCancellation(t *testing.T) {
	r, _ := newTestOracle(t)
	ctx, cancel := context.WithCancel(t.Context())
	reader := &blockingRowsReader{started: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := r.collectInsertStatsForWriteSchema(ctx, r.schema, walview.SegmentInsertMessage{RowsReader: reader})
		done <- err
	}()
	<-reader.started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestIDFOracleSkipsOutOfScopePartitionWithoutDecodingPayload(t *testing.T) {
	r, _ := newTestOracle(t)
	r.partitionIDs = []int64{10}

	makeCorruptV2 := func(partitionID int64) message.ImmutableMessage {
		version := int32(1)
		valid := message.NewInsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&message.InsertMessageHeaderV2{
				CollectionId:  1,
				SchemaVersion: &version,
				Partitions: []*message.PartitionSegmentAssignment{
					{PartitionId: partitionID, Rows: 1, SegmentAssignment: &message.SegmentAssignment{SegmentId: 20}},
				},
			}).
			WithBody(&message.InsertMessageBody{}).
			MustBuildMutable().
			WithTimeTick(10).
			WithLastConfirmedUseMessageID()
		wire := valid.IntoMessageProto()
		payload := append([]byte{0xff, 0xff, 0xff}, wire.GetPayload()[len(valid.Payload()):]...)
		return message.NewImmutableMesasge(
			bm25Insert(t, 20, 2).MessageID(),
			payload,
			wire.GetProperties(),
		)
	}

	// Out-of-scope partition must be skipped from header alone without decoding payload.
	require.NoError(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: makeCorruptV2(999)}))
	require.Empty(t, r.growingStore.segments)

	// In-scope partition still attempts decode and surfaces the corrupt payload error.
	require.Error(t, r.ApplyLiveEvent(t.Context(), walview.VChannelResourceEvent{Message: makeCorruptV2(10)}))
}
