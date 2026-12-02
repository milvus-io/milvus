package interceptors

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type recordPropertiesCheckKey struct{}

// WithRecordPropertiesCheck supplies the active backend's admission check.
// Lock runs it again after waiting for any concurrent AlterWAL to finish.
func WithRecordPropertiesCheck(ctx context.Context, check func(message.MutableMessage) error) context.Context {
	return context.WithValue(ctx, recordPropertiesCheckKey{}, check)
}

func CheckRecordProperties(ctx context.Context, msg message.MutableMessage) error {
	if check, ok := ctx.Value(recordPropertiesCheckKey{}).(func(message.MutableMessage) error); ok {
		return check(msg)
	}
	return nil
}
