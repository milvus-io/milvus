package status

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

func TestShardSplitErrorsReachCaller(t *testing.T) {
	for _, err := range []*StreamingError{NewRoutingStale("stale source"), NewShardFenced("fenced source")} {
		wire := NewGRPCStatusFromStreamingError(err)
		require.Equal(t, codes.FailedPrecondition, wire.Code())
		got := AsStreamingError(ConvertStreamingError("Produce", wire.Err()))
		require.Equal(t, err.Code, got.Code)
		require.Equal(t, err.Cause, got.Cause)
		require.True(t, got.IsUnrecoverable())
		require.NotEqual(t, got.IsRoutingStale(), got.IsShardFenced())
		require.False(t, got.IsFenced())
		require.False(t, got.IsWrongStreamingNode())
		require.False(t, got.IsTxnExpired())
	}
	require.True(t, NewRoutingStale("stale").IsRoutingStale())
	require.True(t, NewShardFenced("fenced").IsShardFenced())
}

func TestSplitAdoptionPendingSurvivesGRPC(t *testing.T) {
	err := NewSplitAdoptionPending("waiting for local split %d", 12)
	wire := NewGRPCStatusFromStreamingError(err)
	require.Equal(t, codes.FailedPrecondition, wire.Code())
	result := AsStreamingError(ConvertStreamingError("Produce", wire.Err()))
	require.Equal(t, err.Cause, result.Cause)
	require.True(t, result.IsSplitAdoptionPending())
	require.False(t, result.IsUnrecoverable())
	require.False(t, result.IsShardFenced())
	require.False(t, result.IsResourceAcquired())
	require.False(t, NewInner("other").IsSplitAdoptionPending())
}
