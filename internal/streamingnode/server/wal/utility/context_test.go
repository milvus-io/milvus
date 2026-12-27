package utility

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestWithNotPersisted(t *testing.T) {
	ctx := context.Background()
	hint := &NotPersistedHint{MessageID: walimplstest.NewTestMessageID(1)}
	ctx = WithNotPersisted(ctx, hint)

	retrievedHint := GetNotPersisted(ctx)
	assert.NotNil(t, retrievedHint)
	assert.True(t, retrievedHint.MessageID.EQ(hint.MessageID))
}

func TestWithExtraAppendResult(t *testing.T) {
	ctx := context.Background()
	extra := &anypb.Any{}
	txnCtx := &message.TxnContext{
		TxnID: 1,
	}
	result := &ExtraAppendResult{TimeTick: 123, TxnCtx: txnCtx, Extra: extra}
	ctx = WithExtraAppendResult(ctx, result)

	retrievedResult := ctx.Value(extraAppendResultValue).(*ExtraAppendResult)
	assert.NotNil(t, retrievedResult)
	assert.Equal(t, uint64(123), retrievedResult.TimeTick)
	assert.Equal(t, txnCtx.TxnID, retrievedResult.TxnCtx.TxnID)
	assert.Equal(t, extra, retrievedResult.Extra)
}

func TestModifyAppendResultExtra(t *testing.T) {
	ctx := context.Background()
	extra := &anypb.Any{}
	result := &ExtraAppendResult{Extra: extra}
	ctx = WithExtraAppendResult(ctx, result)

	modifier := func(old *anypb.Any) *anypb.Any {
		return &anypb.Any{TypeUrl: "modified"}
	}
	ModifyAppendResultExtra(ctx, modifier)

	retrievedResult := ctx.Value(extraAppendResultValue).(*ExtraAppendResult)
	assert.Equal(t, retrievedResult.Extra.(*anypb.Any).TypeUrl, "modified")

	ModifyAppendResultExtra(ctx, func(old *anypb.Any) *anypb.Any {
		return nil
	})

	retrievedResult = ctx.Value(extraAppendResultValue).(*ExtraAppendResult)
	assert.Nil(t, retrievedResult.Extra)
}

func TestReplaceAppendResultTimeTick(t *testing.T) {
	ctx := context.Background()
	result := &ExtraAppendResult{TimeTick: 1}
	ctx = WithExtraAppendResult(ctx, result)

	ReplaceAppendResultTimeTick(ctx, 2)

	retrievedResult := ctx.Value(extraAppendResultValue).(*ExtraAppendResult)
	assert.Equal(t, retrievedResult.TimeTick, uint64(2))
}

func TestReplaceAppendResultTxnContext(t *testing.T) {
	ctx := context.Background()
	txnCtx := &message.TxnContext{}
	result := &ExtraAppendResult{TxnCtx: txnCtx}
	ctx = WithExtraAppendResult(ctx, result)

	newTxnCtx := &message.TxnContext{TxnID: 2}
	ReplaceAppendResultTxnContext(ctx, newTxnCtx)

	retrievedResult := ctx.Value(extraAppendResultValue).(*ExtraAppendResult)
	assert.Equal(t, retrievedResult.TxnCtx.TxnID, newTxnCtx.TxnID)
}

func TestReplaceAppendResultLastConfirmedMessageID(t *testing.T) {
	ctx := context.Background()
	result := &ExtraAppendResult{LastConfirmedMessageID: walimplstest.NewTestMessageID(1)}
	ctx = WithExtraAppendResult(ctx, result)

	newLastConfirmedMessageID := walimplstest.NewTestMessageID(2)
	ReplaceAppendResultLastConfirmedMessageID(ctx, newLastConfirmedMessageID)

	retrievedResult := ctx.Value(extraAppendResultValue).(*ExtraAppendResult)
	assert.True(t, retrievedResult.LastConfirmedMessageID.EQ(newLastConfirmedMessageID))
}

func TestSetAndTakeAppendResultMessage(t *testing.T) {
	// Missing ExtraAppendResult is a safe no-op.
	emptyCtx := context.Background()
	msg := message.NewMutableMessageBeforeAppend([]byte("payload"), map[string]string{"k": "v"})
	SetAppendResultMessage(emptyCtx, msg)
	assert.Nil(t, TakeAppendResultMessage(emptyCtx))

	result := &ExtraAppendResult{}
	ctx := WithExtraAppendResult(context.Background(), result)
	assert.Nil(t, TakeAppendResultMessage(ctx))

	SetAppendResultMessage(ctx, msg)
	assert.Same(t, msg, result.Message)
	assert.Same(t, msg, TakeAppendResultMessage(ctx))
	assert.Nil(t, result.Message)
	assert.Nil(t, TakeAppendResultMessage(ctx))
}

func TestSetAndTakeAppendResultPlaintextPayload(t *testing.T) {
	emptyCtx := context.Background()
	payload := []byte("plaintext-body")
	SetAppendResultPlaintextPayload(emptyCtx, payload)
	assert.Nil(t, TakeAppendResultPlaintextPayload(emptyCtx))

	result := &ExtraAppendResult{}
	ctx := WithExtraAppendResult(context.Background(), result)
	assert.Nil(t, TakeAppendResultPlaintextPayload(ctx))

	SetAppendResultPlaintextPayload(ctx, payload)
	assert.Equal(t, payload, result.PlaintextPayload)
	assert.Equal(t, payload, TakeAppendResultPlaintextPayload(ctx))
	assert.Nil(t, result.PlaintextPayload)
	assert.Nil(t, TakeAppendResultPlaintextPayload(ctx))
}

func TestGetAppendMetrics(t *testing.T) {
	assert.Nil(t, GetAppendMetrics(context.Background()))
}

func TestWithFlushFromOldArch(t *testing.T) {
	ctx := context.Background()
	assert.False(t, GetFlushFromOldArch(ctx))
	ctx = WithFlushFromOldArch(ctx)
	assert.True(t, GetFlushFromOldArch(ctx))
}

func TestWithWALCipherTarget(t *testing.T) {
	ctx := context.Background()
	target, ok := GetWALCipherTarget(ctx)
	assert.False(t, ok)
	assert.Equal(t, WALCipherTarget{}, target)

	// Non-positive ezID is rejected.
	target, ok = GetWALCipherTarget(WithWALCipherTarget(ctx, 0, 123))
	assert.False(t, ok)
	assert.Equal(t, WALCipherTarget{EzID: 0, CollectionID: 123}, target)

	target, ok = GetWALCipherTarget(WithWALCipherTarget(ctx, -5, 123))
	assert.False(t, ok)
	assert.Equal(t, WALCipherTarget{EzID: -5, CollectionID: 123}, target)

	// Valid positive ezID preserves both EzID and CollectionID.
	target, ok = GetWALCipherTarget(WithWALCipherTarget(ctx, 42, 9001))
	assert.True(t, ok)
	assert.Equal(t, WALCipherTarget{EzID: 42, CollectionID: 9001}, target)
}

func TestPrePersistenceError(t *testing.T) {
	assert.Nil(t, MarkPrePersistenceError(nil))
	assert.False(t, IsPrePersistenceError(nil))
	assert.False(t, IsPrePersistenceError(errors.New("plain")))

	// Unrecoverable KMS invalid error preserves streaming, KMS, and non-retriable classifications.
	kmsErr := MarkPrePersistenceError(status.NewUnrecoverableError("kms key invalid when encrypting message at WAL boundary: revoked"))
	assert.True(t, IsPrePersistenceError(kmsErr))
	assert.True(t, status.AsStreamingError(kmsErr).IsUnrecoverable())
	assert.True(t, message.IsKmsKeyInvalidError(kmsErr))
	assert.False(t, merr.IsRetryableErr(kmsErr))
	assert.False(t, merr.Status(kmsErr).GetRetriable())

	// Context cancellation remains discoverable via errors.Is.
	cancelErr := MarkPrePersistenceError(context.Canceled)
	assert.True(t, IsPrePersistenceError(cancelErr))
	assert.ErrorIs(t, cancelErr, context.Canceled)
}
