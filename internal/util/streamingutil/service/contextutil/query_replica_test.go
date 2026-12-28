package contextutil

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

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
