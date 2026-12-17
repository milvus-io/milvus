package querycoordv2

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestReleaseSplitShardBoundsWaitTimeoutAndSucceedsWhenDrained(t *testing.T) {
	origTimeout := splitReleaseWaitTimeout
	splitReleaseWaitTimeout = 50 * time.Millisecond
	t.Cleanup(func() { splitReleaseWaitTimeout = origTimeout })

	const channel = "by-dev-rootcoord-dml_0_100v0"
	view := &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 100,
			ReplicaId:    1000,
			Vchannel:     channel,
			State:        viewpb.QueryViewState_QueryViewStateUp,
			Version:      &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}},
		},
	}
	s, _, _ := newReadinessTestServer(t, view)

	// Without worker release acks, ReleaseSplitShard bounds the wait and returns
	// retriable ErrServiceNotReady instead of hanging DataCoord's cleaning loop.
	err := s.ReleaseSplitShard(t.Context(), 100, channel)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	// Releasing a channel with no active views returns promptly.
	require.NoError(t, s.ReleaseSplitShard(t.Context(), 100, "by-dev-rootcoord-dml_1_100v1"))
}
