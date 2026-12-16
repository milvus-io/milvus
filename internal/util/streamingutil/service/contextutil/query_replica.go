package contextutil

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type queryReplicaKey struct{}

// WithQueryWALReplica routes the growing part of a shard plan to its MVCC source.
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
