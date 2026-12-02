package interceptors

import (
	"context"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type recordPropertiesCheckKey struct{}

// RecordPropertiesCheck keeps admission and physical chunking on the same budget.
type RecordPropertiesCheck struct {
	Budget int
	Check  func(message.MutableMessage) error
}

// WithRecordPropertiesCheck supplies a factory evaluated under the WAL lock.
// Each redo attempt starts from this parent context and captures a fresh budget.
func WithRecordPropertiesCheck(ctx context.Context, prepare func() RecordPropertiesCheck) context.Context {
	return context.WithValue(ctx, recordPropertiesCheckKey{}, prepare)
}

// PrepareRecordPropertiesCheck captures the active backend/config after locking,
// before any state changes. Volatile appends have no physical admission factory.
func PrepareRecordPropertiesCheck(ctx context.Context) context.Context {
	if prepare, ok := ctx.Value(recordPropertiesCheckKey{}).(func() RecordPropertiesCheck); ok {
		return context.WithValue(ctx, recordPropertiesCheckKey{}, prepare())
	}
	return ctx
}

// RecordBudget returns the snapshot prepared by the lock interceptor.
func RecordBudget(ctx context.Context) int {
	return ctx.Value(recordPropertiesCheckKey{}).(RecordPropertiesCheck).Budget
}

func CheckRecordProperties(ctx context.Context, msg message.MutableMessage) error {
	if check, ok := ctx.Value(recordPropertiesCheckKey{}).(RecordPropertiesCheck); ok {
		return check.Check(msg)
	}
	return nil
}

// RecordPayloadBudget subtracts the properties repeated in Pulsar batch metadata.
// A zero budget denotes an unbounded backend. The caller supplies a stable
// backend/config snapshot; this calculation does not access the adaptor cache.
func RecordPayloadBudget(msg message.MutableMessage, budget int) (int, error) {
	if budget <= 0 {
		return 0, nil
	}
	for key, value := range msg.IntoMessageProto().GetProperties() {
		kv := protowire.SizeTag(1) + protowire.SizeBytes(len(key)) + protowire.SizeTag(2) + protowire.SizeBytes(len(value))
		budget -= 2 * (protowire.SizeTag(4) + protowire.SizeBytes(kv))
	}
	if budget <= 0 {
		return 0, status.NewUnrecoverableError("WAL message properties exceed the configured physical record budget")
	}
	return budget, nil
}
