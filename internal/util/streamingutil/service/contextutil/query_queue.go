package contextutil

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc/metadata"
)

const queryQueueTimeoutKey = "milvus-query-queue-timeout-ns"

type queryQueueDeadlineKey struct{}

// WithQueryQueueDeadline preserves the foreground budget for local and remote
// workers without imposing an execution deadline on background warmup.
func WithQueryQueueDeadline(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, queryQueueDeadlineKey{}, deadline)
}

// SetQueryQueueTimeout encodes the local hint on each successful transport
// pick, after request preparation, connection waits and any retry backoff.
func SetQueryQueueTimeout(ctx context.Context, md metadata.MD) {
	if deadline, ok := ctx.Value(queryQueueDeadlineKey{}).(time.Time); ok {
		remaining := max(time.Until(deadline), 0)
		md.Set(queryQueueTimeoutKey, strconv.FormatInt(int64(remaining), 10))
	}
}

// QueryQueueDeadline snapshots the budget before View acquisition. A hint may
// shorten the initial queue wait but can never extend a real RPC deadline.
func QueryQueueDeadline(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	hint, local := ctx.Value(queryQueueDeadlineKey{}).(time.Time)
	if !local {
		values := metadata.ValueFromIncomingContext(ctx, queryQueueTimeoutKey)
		if len(values) != 1 {
			return deadline
		}
		ns, err := strconv.ParseInt(values[0], 10, 64)
		if err != nil || ns < 0 {
			return deadline
		}
		hint = time.Now().Add(time.Duration(ns))
	}
	if deadline.IsZero() || hint.Before(deadline) {
		return hint
	}
	return deadline
}
