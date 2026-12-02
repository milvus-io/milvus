package interceptors

import (
	"context"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type recordPropertiesCheckKey struct{}

// WithRecordPropertiesCheck supplies the active backend's admission check.
// Lock runs it before write-state mutations, after any concurrent AlterWAL.
func WithRecordPropertiesCheck(ctx context.Context, check func(message.MutableMessage) error) context.Context {
	return context.WithValue(ctx, recordPropertiesCheckKey{}, check)
}

func CheckRecordProperties(ctx context.Context, msg message.MutableMessage) error {
	if check, ok := ctx.Value(recordPropertiesCheckKey{}).(func(message.MutableMessage) error); ok {
		return check(msg)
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
