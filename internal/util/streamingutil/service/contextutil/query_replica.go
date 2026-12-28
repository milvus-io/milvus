package contextutil

import (
	"context"
	"sync/atomic"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type failFastQueryPlanKey struct{}

// WithFailFastQueryPlan limits a replan to one pass over the WAL routes.
func WithFailFastQueryPlan(ctx context.Context) context.Context {
	return context.WithValue(ctx, failFastQueryPlanKey{}, true)
}

func FailFastQueryPlan(ctx context.Context) bool {
	enabled, _ := ctx.Value(failFastQueryPlanKey{}).(bool)
	return enabled
}

type queryReplicaKey struct{}

// WithQueryWALReplica identifies the authoritative MVCC source for execution fallback.
func WithQueryWALReplica(ctx context.Context, replica *types.PChannelInfoAssigned) context.Context {
	return context.WithValue(ctx, queryReplicaKey{}, replica)
}

func QueryWALReplica(ctx context.Context) *types.PChannelInfoAssigned {
	replica, _ := ctx.Value(queryReplicaKey{}).(*types.PChannelInfoAssigned)
	return replica
}

type queryReplicaSinkKey struct{}

// WithQueryWALReplicaSink lets a synchronous GetQueryPlan call report its MVCC source.
func WithQueryWALReplicaSink(ctx context.Context, out **types.PChannelInfoAssigned) context.Context {
	return context.WithValue(ctx, queryReplicaSinkKey{}, out)
}

// RecordQueryWALReplica records the successful route when the caller requested it.
func RecordQueryWALReplica(ctx context.Context, route *types.PChannelInfoAssigned) {
	if out, _ := ctx.Value(queryReplicaSinkKey{}).(**types.PChannelInfoAssigned); out != nil {
		*out = route
	}
}

type queryReplicaAttemptKey struct{}

// WithQueryWALReplicaAttemptSink lets a hedge observe the current planning RPC.
func WithQueryWALReplicaAttemptSink(ctx context.Context, out *atomic.Pointer[types.PChannelInfoAssigned]) context.Context {
	return context.WithValue(ctx, queryReplicaAttemptKey{}, out)
}

// RecordQueryWALReplicaAttempt publishes an immutable route before dispatch.
// Transport failover may publish another route during the same GetQueryPlan.
func RecordQueryWALReplicaAttempt(ctx context.Context, route *types.PChannelInfoAssigned) {
	if out, _ := ctx.Value(queryReplicaAttemptKey{}).(*atomic.Pointer[types.PChannelInfoAssigned]); out != nil {
		out.Store(route)
	}
}

type excludedQueryReplicaKey struct{}

// WithExcludedQueryWALReplica forbids reuse of one physical WAL instance.
func WithExcludedQueryWALReplica(ctx context.Context, replica *types.PChannelInfoAssigned) context.Context {
	if replica == nil {
		return ctx
	}
	return context.WithValue(ctx, excludedQueryReplicaKey{}, replica)
}

func ExcludedQueryWALReplica(ctx context.Context) *types.PChannelInfoAssigned {
	replica, _ := ctx.Value(excludedQueryReplicaKey{}).(*types.PChannelInfoAssigned)
	return replica
}

type previousQueryReplicaKey struct{}

// WithPreviousQueryWALReplica lets a retry or hedge prefer another WAL when possible.
func WithPreviousQueryWALReplica(ctx context.Context, replica *types.PChannelInfoAssigned) context.Context {
	if replica == nil {
		return ctx
	}
	return context.WithValue(ctx, previousQueryReplicaKey{}, replica)
}

func PreviousQueryWALReplica(ctx context.Context) *types.PChannelInfoAssigned {
	replica, _ := ctx.Value(previousQueryReplicaKey{}).(*types.PChannelInfoAssigned)
	return replica
}

type walGroupOverload struct{ error }

func (e *walGroupOverload) Unwrap() error { return e.error }

// MarkWALGroupOverload preserves the worker status while identifying backpressure
// shared by every QueryView replica on the same PChannel.
func MarkWALGroupOverload(err error) error {
	return &walGroupOverload{err}
}

func IsWALGroupOverload(err error) bool {
	var overload *walGroupOverload
	return errors.As(err, &overload)
}

type writerFirstKey struct{}

// WithWriterFirstQueryPlan bounds a locally rejected RO replan to one pass.
func WithWriterFirstQueryPlan(ctx context.Context, source *types.PChannelInfoAssigned) context.Context {
	return context.WithValue(WithFailFastQueryPlan(WithPreviousQueryWALReplica(ctx, source)), writerFirstKey{}, true)
}
func WriterFirstQueryPlan(ctx context.Context) bool { return ctx.Value(writerFirstKey{}) == true }

// QueryPlanHedgeSlot limits speculative planning across retries of one shard.
type QueryPlanHedgeSlot interface {
	Available() bool
	TryClaim() bool
}

type planHedgeSlotKey struct{}

func WithQueryPlanHedgeSlot(ctx context.Context, slot QueryPlanHedgeSlot) context.Context {
	return context.WithValue(ctx, planHedgeSlotKey{}, slot)
}

func QueryPlanHedgeSlotFromContext(ctx context.Context) QueryPlanHedgeSlot {
	slot, _ := ctx.Value(planHedgeSlotKey{}).(QueryPlanHedgeSlot)
	return slot
}
