package meta

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

func TestMaterializedViewSortRetirementProof(t *testing.T) {
	ctx := t.Context()
	flag := &Params.DataCoordCfg.SegmentChangeEnabled
	old := flag.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(flag.Key, old)) })
	for _, enabled := range []string{"true", "false"} {
		t.Run("segment change "+enabled, func(t *testing.T) {
			require.NoError(t, Params.Save(flag.Key, enabled))
			m, err := NewMemoryMeta(t)
			require.NoError(t, err)
			schema := NewTestSchema()
			m.AddCollection(&CollectionInfo{ID: 100, Schema: schema})
			task := &datapb.CompactionTask{
				PlanID: 88, Type: datapb.CompactionType_SortCompaction, CollectionID: 100,
				PartitionID: 10, Schema: schema, InputSegments: []int64{1},
			}
			child := &datapb.CompactionSegment{SegmentID: 2, NumOfRows: 1, IsSorted: true, InsertLogs: flushedTestSegment(2, 10).Binlogs}
			result := &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{child}}
			_, err = m.CompleteSortCompactionMutation(task, result)
			require.ErrorIs(t, err, merr.ErrSegmentNotFound)
			parent := flushedTestSegment(1, 10)
			parent.TransformStartAfterTimetick = 70
			require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(parent)))
			_, err = m.CompleteCompactionMutation(ctx, task, result)
			require.NoError(t, err)
			if enabled == "true" {
				require.False(t, m.GetSegment(ctx, 1).GetRetainedL0OnCompaction())
				g := m.GetSegmentChangeGroup(ctx, 100, 88)
				require.NotNil(t, g)
				g.State = model.SegmentChangeStateReady
				require.NoError(t, m.UpdateSegmentChangeGroup(ctx, g))
				require.NoError(t, m.commitSegmentChangeGroup(ctx, g, 80, nil))
			}
			retired := m.GetSegment(ctx, 1)
			require.Equal(t, commonpb.SegmentState_Dropped, retired.GetState())
			require.True(t, retired.GetRetainedL0OnCompaction())
			require.EqualValues(t, 70, m.GetSegment(ctx, 2).GetTransformStartAfterTimetick())
			segments, err := metastore.ListSegments(ctx, m.Catalog, 100, "")
			require.NoError(t, err)
			var persisted bool
			for _, seg := range segments {
				if seg.ID == 1 {
					persisted = seg.GetRetainedL0OnCompaction()
				}
			}
			require.True(t, persisted)

			// A pre-upgrade retirement lacks this proof. A late result
			// replay cannot establish it retroactively.
			legacy := retired.Clone()
			legacy.RetainedL0OnCompaction = false
			m.Segments.SetSegment(1, legacy)
			_, err = m.CompleteSortCompactionMutation(task, result)
			require.NoError(t, err)
			require.False(t, m.GetSegment(ctx, 1).GetRetainedL0OnCompaction())
			child.SegmentID = 3
			_, err = m.CompleteSortCompactionMutation(task, result)
			require.Error(t, err)
			require.False(t, m.GetSegment(ctx, 1).GetRetainedL0OnCompaction())
		})
	}
}
