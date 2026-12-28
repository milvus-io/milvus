package segment

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestInsertBatchMetadataDoesNotDecodePayload(t *testing.T) {
	raw := persistenceUpsert(t)
	txn := persistenceTxn(t, raw)
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).Return((*message.InsertOrUpsertProjection)(nil), merr.ErrIoPermissionDenied).Build()
	defer patch.UnPatch()
	for _, msg := range []message.ImmutableMessage{raw, txn} {
		batches, err := BuildInsertBatches(msg)
		require.NoError(t, err)
		require.EqualValues(t, 1, batches[3].rows)
		require.Equal(t, msg.TimeTick(), batches[3].timeTick)
		require.NoError(t, forEachSegmentInsertMessage(t.Context(), msg, 99, func(segmentInsertMessage) error { t.Fatal("untracked segment"); return nil }))
	}
	require.Zero(t, patch.Times())
}

func TestInsertRowSelectionUsesCallerCancellation(t *testing.T) {
	raw := persistenceUpsert(t)
	ctx, cancel := context.WithCancel(t.Context())
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(got context.Context, _ message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
		require.Same(t, ctx, got)
		cancel()
		<-got.Done()
		return nil, got.Err()
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, forEachSegmentInsertMessage(ctx, raw, 3, func(segmentInsertMessage) error { t.Fatal("canceled projection must not apply"); return nil }), context.Canceled)
}
