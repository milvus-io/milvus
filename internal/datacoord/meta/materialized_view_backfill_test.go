package meta

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestMaterializedViewBackfillHolds(t *testing.T) {
	var b MaterializedViewBackfills
	require.False(t, b.Pending(1))
	b.Begin(1, map[string]uint64{"p": 12})
	b.Begin(2, map[string]uint64{"q": 16})
	require.ElementsMatch(t, []int64{1, 2}, b.PendingTargets())
	require.EqualValues(t, 12, b.Bounds(1)["p"])
	b.Hold(1, 8)
	b.Hold(1, 8)
	b.Hold(2, 8)
	b.Hold(2, 9)
	b.Release(1)
	require.False(t, b.Pending(1))
	require.True(t, b.RetainsFile(8))
	b.Release(2)
	require.False(t, b.RetainsFile(8))
	require.False(t, b.RetainsFile(9))
	require.Empty(t, b.PendingTargets())
}

func TestMaterializedViewBackfillRetirement(t *testing.T) {
	for _, tc := range []struct {
		level            datapb.SegmentLevel
		already, covered bool
	}{
		{datapb.SegmentLevel_L0, false, false},
		{datapb.SegmentLevel_L1, false, true},
		{datapb.SegmentLevel_L1, true, false},
	} {
		segment := NewSegmentInfo(&datapb.SegmentInfo{Level: tc.level, Compacted: tc.already})
		markCompacted(segment)
		markCompacted(segment)
		require.True(t, segment.Compacted)
		require.Equal(t, tc.covered, segment.RetainedL0OnCompaction)
	}
}
