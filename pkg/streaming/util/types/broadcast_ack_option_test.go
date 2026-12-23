package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBroadcastAckOptions(t *testing.T) {
	require.False(t, ApplyBroadcastAckOptions().ObserveOnly)
	require.False(t, ApplyBroadcastAckOptions(nil).ObserveOnly)
	require.True(t, ApplyBroadcastAckOptions(nil, OptBroadcastAckObserveOnly(), nil).ObserveOnly)
}
