package contextutil

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func TestQueryWALReplicaAttempt(t *testing.T) {
	var attempt atomic.Pointer[types.PChannelInfoAssigned]
	var source *types.PChannelInfoAssigned
	ctx := WithQueryWALReplicaSink(t.Context(), &source)
	first := &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: 1}}
	second := &types.PChannelInfoAssigned{Node: types.StreamingNodeInfo{ServerID: 2}}
	RecordQueryWALReplicaAttempt(ctx, first)
	require.Nil(t, attempt.Load())
	ctx = WithQueryWALReplicaAttemptSink(ctx, &attempt)
	RecordQueryWALReplicaAttempt(ctx, first)
	require.Same(t, first, attempt.Load())
	require.Nil(t, source)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			RecordQueryWALReplicaAttempt(ctx, first)
			RecordQueryWALReplicaAttempt(ctx, second)
		}
		RecordQueryWALReplica(ctx, second)
	}()
	for range 100 {
		route := attempt.Load()
		require.True(t, route == first || route == second)
	}
	<-done
	require.Same(t, second, attempt.Load())
	require.Same(t, second, source)
}

func TestExcludedQueryWALReplica(t *testing.T) {
	previous, excluded := &types.PChannelInfoAssigned{}, &types.PChannelInfoAssigned{}
	ctx := WithPreviousQueryWALReplica(t.Context(), previous)
	require.Nil(t, ExcludedQueryWALReplica(WithExcludedQueryWALReplica(ctx, nil)))
	hedge := WithExcludedQueryWALReplica(ctx, excluded)
	require.Same(t, excluded, ExcludedQueryWALReplica(hedge))
	require.Same(t, previous, PreviousQueryWALReplica(hedge))
	require.Nil(t, ExcludedQueryWALReplica(ctx))
	require.Nil(t, QueryWALReplica(hedge))
}

func TestFailFastQueryPlan(t *testing.T) {
	ctx := WithPreviousQueryWALReplica(t.Context(), &types.PChannelInfoAssigned{})
	plan := WithFailFastQueryPlan(ctx)
	require.True(t, FailFastQueryPlan(plan))
	require.Nil(t, ExcludedQueryWALReplica(plan))
	require.False(t, FailFastQueryPlan(ctx))
}
