package utility

import (
	"context"
	"reflect"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// walCtxKey is the key type of extra append result.
type walCtxKey int

var (
	extraAppendResultValue walCtxKey = 1
	notPersistedValue      walCtxKey = 2
	metricsValue           walCtxKey = 3
	flushFromOldArchValue  walCtxKey = 4
	walCipherTargetValue   walCtxKey = 5
)

// ExtraAppendResult is the extra append result.
type ExtraAppendResult struct {
	TimeTick               uint64
	TxnCtx                 *message.TxnContext
	Extra                  protoreflect.ProtoMessage
	LastConfirmedMessageID message.MessageID
	// Message carries a derived MutableMessage back from a downstream
	// interceptor (such as shard) or wal_adaptor to timetick without mutating
	// the caller's original message in place. Consumed and cleared by
	// TakeAppendResultMessage.
	Message message.MutableMessage
	// PlaintextPayload carries the unencrypted body bytes when wal_adaptor
	// encrypts a message at the storage boundary, so timetick can seed
	// globalBodyCache on the encrypted WAB immutable message for zero-decrypt
	// local hot reads. Consumed and cleared by TakeAppendResultPlaintextPayload.
	PlaintextPayload []byte
}

// NotPersistedHint is the hint of not persisted message.
type NotPersistedHint struct {
	MessageID message.MessageID // The reused MessageID.
}

// WithNotPersisted set not persisted message to context
func WithNotPersisted(ctx context.Context, hint *NotPersistedHint) context.Context {
	return context.WithValue(ctx, notPersistedValue, hint)
}

// GetNotPersisted get not persisted message from context
func GetNotPersisted(ctx context.Context) *NotPersistedHint {
	val := ctx.Value(notPersistedValue)
	if val == nil {
		return nil
	}
	return val.(*NotPersistedHint)
}

// WithExtraAppendResult set extra to context
func WithExtraAppendResult(ctx context.Context, r *ExtraAppendResult) context.Context {
	return context.WithValue(ctx, extraAppendResultValue, r)
}

// GetExtraAppendResult gets the extra append result from context.
func GetExtraAppendResult(ctx context.Context) *ExtraAppendResult {
	result := ctx.Value(extraAppendResultValue)
	if result == nil {
		return nil
	}
	return result.(*ExtraAppendResult)
}

// ModifyAppendResultExtra modify extra in context
func ModifyAppendResultExtra[M protoreflect.ProtoMessage](ctx context.Context, modifier func(old M) (new M)) {
	result := ctx.Value(extraAppendResultValue)
	var old M
	if result.(*ExtraAppendResult).Extra != nil {
		old = result.(*ExtraAppendResult).Extra.(M)
	}
	new := modifier(old)
	if reflect.ValueOf(new).IsNil() {
		result.(*ExtraAppendResult).Extra = nil
		return
	}
	result.(*ExtraAppendResult).Extra = new
}

// ReplaceAppendResultLastConfirmedMessageID set last confirmed message id to context
func ReplaceAppendResultLastConfirmedMessageID(ctx context.Context, lastConfirmedMessageID message.MessageID) {
	result := ctx.Value(extraAppendResultValue)
	result.(*ExtraAppendResult).LastConfirmedMessageID = lastConfirmedMessageID
}

// ReplaceAppendResultTimeTick set time tick to context
func ReplaceAppendResultTimeTick(ctx context.Context, timeTick uint64) {
	result := ctx.Value(extraAppendResultValue)
	result.(*ExtraAppendResult).TimeTick = timeTick
}

// ReplaceAppendResultTxnContext set txn context to context
func ReplaceAppendResultTxnContext(ctx context.Context, txnCtx *message.TxnContext) {
	result := ctx.Value(extraAppendResultValue)
	result.(*ExtraAppendResult).TxnCtx = txnCtx
}

// SetAppendResultMessage records a derived message in ExtraAppendResult when present.
func SetAppendResultMessage(ctx context.Context, msg message.MutableMessage) {
	if r := GetExtraAppendResult(ctx); r != nil {
		r.Message = msg
	}
}

// TakeAppendResultMessage returns and clears any derived message in ExtraAppendResult.
func TakeAppendResultMessage(ctx context.Context) message.MutableMessage {
	r := GetExtraAppendResult(ctx)
	if r == nil {
		return nil
	}
	msg := r.Message
	r.Message = nil
	return msg
}

// SetAppendResultPlaintextPayload records the plaintext body bytes of an
// encrypted append in ExtraAppendResult when present.
func SetAppendResultPlaintextPayload(ctx context.Context, payload []byte) {
	if r := GetExtraAppendResult(ctx); r != nil {
		r.PlaintextPayload = payload
	}
}

// TakeAppendResultPlaintextPayload returns and clears any recorded plaintext
// body bytes in ExtraAppendResult.
func TakeAppendResultPlaintextPayload(ctx context.Context) []byte {
	r := GetExtraAppendResult(ctx)
	if r == nil {
		return nil
	}
	payload := r.PlaintextPayload
	r.PlaintextPayload = nil
	return payload
}

// WithAppendMetricsContext create a context with metrics recording.
func WithAppendMetricsContext(ctx context.Context, m *metricsutil.AppendMetrics) context.Context {
	return context.WithValue(ctx, metricsValue, m)
}

// MustGetAppendMetrics get append metrics from context
func MustGetAppendMetrics(ctx context.Context) *metricsutil.AppendMetrics {
	return ctx.Value(metricsValue).(*metricsutil.AppendMetrics)
}

// GetAppendMetrics returns append metrics from context, or nil if absent.
func GetAppendMetrics(ctx context.Context) *metricsutil.AppendMetrics {
	val := ctx.Value(metricsValue)
	if val == nil {
		return nil
	}
	return val.(*metricsutil.AppendMetrics)
}

// WithFlushFromOldArch set flush from old arch to context
func WithFlushFromOldArch(ctx context.Context) context.Context {
	return context.WithValue(ctx, flushFromOldArchValue, struct{}{})
}

// GetFlushFromOldArch get flush from old arch from context
func GetFlushFromOldArch(ctx context.Context) bool {
	result := ctx.Value(flushFromOldArchValue)
	return result != nil
}

// WALCipherTarget identifies the encryption zone and collection for
// WAL-boundary encryption. Only metadata is passed through context —
// never an encryptor or key material.
type WALCipherTarget struct {
	EzID         int64
	CollectionID int64
}

// WithWALCipherTarget attaches the resolved encryption zone and collection ID
// to ctx so wal_adaptor can acquire a one-time encryptor at the WAL storage boundary.
func WithWALCipherTarget(ctx context.Context, ezID, collectionID int64) context.Context {
	return context.WithValue(ctx, walCipherTargetValue, WALCipherTarget{
		EzID:         ezID,
		CollectionID: collectionID,
	})
}

// GetWALCipherTarget retrieves the resolved WAL cipher target from ctx.
func GetWALCipherTarget(ctx context.Context) (WALCipherTarget, bool) {
	val := ctx.Value(walCipherTargetValue)
	if val == nil {
		return WALCipherTarget{}, false
	}
	target, ok := val.(WALCipherTarget)
	return target, ok && target.EzID > 0
}
