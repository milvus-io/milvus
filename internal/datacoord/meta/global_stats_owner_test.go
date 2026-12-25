// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestGlobalStatsOwnerGroupsAndSelection(t *testing.T) {
	ctx := t.Context()
	store := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, store)
	seedGlobalStatsSegment(t, m, 1)
	seedGlobalStatsSegment(t, m, 2)
	_, _, err := flushGlobalStats(ctx, m, 2)
	require.NoError(t, err)
	g := m.globalStats
	pending := globalStatsFlush(1)
	infos, actions, err := g.prepare(pending)
	require.NoError(t, err)
	g.publish(infos, actions)
	update := globalStatsFlush(1)
	update.Kind, update.OperationID = model.GlobalStatsCompaction, 9
	update.InputSegmentIDs, update.OutputSegmentIDs = []int64{2}, []int64{3}
	update.Deltas[0].FileIDs = []int64{90, 91}
	infos, actions, err = g.prepare(update)
	require.NoError(t, err)
	g.publish(infos, actions)
	update.Deltas[0].FileIDs = []int64{92}
	replay, _, err := g.prepare(update)
	require.NoError(t, err)
	require.Empty(t, replay, "an existing owner is sufficient to deduplicate the contribution")
	head := infos[0]
	require.Len(t, head.Partitions[0].Diffs[model.GlobalStatsSegment], 2)
	require.Len(t, head.Partitions[0].Diffs[model.GlobalStatsCompaction], 1)
	require.Equal(t, []int64{90, 91}, head.Partitions[0].Diffs[model.GlobalStatsCompaction][9].FileIDs)
	owner := &datapb.CompactionTask{
		PlanID: 9, CollectionID: 10, PartitionID: 20, Channel: globalStatsTestKey.VChannel,
		Type: datapb.CompactionType_MixCompaction, State: datapb.CompactionTaskState_completed, TerminalState: datapb.CompactionTaskState_completed, InputSegments: []int64{2},
	}
	getTask := func(id int64) *datapb.CompactionTask {
		if id == owner.GetPlanID() {
			return owner
		}
		return nil
	}
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(head, 3, 0, getTask), "two eligible owners with three files count as two diffs")
	selected := m.SelectGlobalStatsCompactionInputs(head, 2, 0, getTask)
	require.NotNil(t, selected)
	require.Equal(t, []int64{20, 90, 91}, selected.Partitions[0].DiffFiles(), "terminal owner bypasses the unfinished flush without rechecking its inputs")
	require.Equal(t, []int64{10, 20, 90, 91}, head.Partitions[0].DiffFiles(), "selection cannot mutate served info")
	compact := &model.GlobalStatsCompactionUpdate{Key: globalStatsTestKey, OperationID: 99, OutputMain: 990, Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{20, 90}}}, OutputMain: 991}}}
	_, _, err = prepareGlobalStatsCompaction(head, compact)
	require.Error(t, err, "cannot split a multi-file owner")
	compact.Partitions[0].InputDiffs = []model.GlobalStatsDiff{{FileIDs: []int64{20, 90, 91}}}
	next, _, err := prepareGlobalStatsCompaction(head, compact)
	require.NoError(t, err)
	require.Equal(t, []int64{10}, next.Partitions[0].DiffFiles(), "unfinished flush stays outside Main")
	g.put(next)
	replay, _, err = g.prepare(pending)
	require.NoError(t, err)
	require.Empty(t, replay, "retained owner still deduplicates retries after consolidation")
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(next, 1, 0, getTask))
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(1, commonpb.SegmentState_Flushed)))
	selected = m.SelectGlobalStatsCompactionInputs(next, 1, 0, getTask)
	require.Equal(t, []int64{10}, selected.Partitions[0].DiffFiles(), "remaining owner becomes eligible when flush finishes")
}

func TestGlobalStatsCompactionOwnerEligibility(t *testing.T) {
	m := newGlobalStatsTestMeta(t, t.Context(), newGlobalStatsTestKV())
	info := &model.GlobalStatsInfo{Key: globalStatsTestKey, Partitions: []model.GlobalStatsPartition{{
		PartitionID: 20,
		Diffs:       model.GlobalStatsDiffs{model.GlobalStatsCompaction: {9: {FileIDs: []int64{90, 91}}}},
	}}}
	for _, tc := range []struct {
		state    datapb.CompactionTaskState
		eligible bool
	}{
		{datapb.CompactionTaskState_completed, true},
		{datapb.CompactionTaskState_failed, true},
		{datapb.CompactionTaskState_cleaned, true},
		{datapb.CompactionTaskState_unknown, false},
		{datapb.CompactionTaskState_pipelining, false},
		{datapb.CompactionTaskState_executing, false},
		{datapb.CompactionTaskState_timeout, false},
		{datapb.CompactionTaskState_meta_saved, false},
		{datapb.CompactionTaskState_analyzing, false},
		{datapb.CompactionTaskState_indexing, false},
		{datapb.CompactionTaskState_statistic, false},
	} {
		t.Run(tc.state.String(), func(t *testing.T) {
			for _, outcome := range []datapb.CompactionTaskState{
				datapb.CompactionTaskState_unknown, datapb.CompactionTaskState_completed,
				datapb.CompactionTaskState_failed, datapb.CompactionTaskState_timeout,
			} {
				selected := m.SelectGlobalStatsCompactionInputs(info, 1, 0, func(id int64) *datapb.CompactionTask {
					require.EqualValues(t, 9, id)
					return &datapb.CompactionTask{
						PlanID: id, CollectionID: info.Key.CollectionID,
						PartitionID: 20, Channel: info.Key.VChannel, State: tc.state, TerminalState: outcome,
					}
				})
				if tc.eligible {
					require.Equal(t, []int64{90, 91}, selected.Partitions[0].DiffFiles())
				} else {
					require.Nil(t, selected, "historical outcome must not override current retry state")
				}
			}
		})
	}
	t.Run("owner removed", func(t *testing.T) {
		selected := m.SelectGlobalStatsCompactionInputs(info, 1, 0, func(int64) *datapb.CompactionTask { return nil })
		require.Equal(t, []int64{90, 91}, selected.Partitions[0].DiffFiles())
	})
	for _, field := range []string{"collection", "channel", "partition"} {
		t.Run("wrong "+field, func(t *testing.T) {
			owner := &datapb.CompactionTask{
				PlanID: 9, CollectionID: info.Key.CollectionID,
				PartitionID: 20, Channel: info.Key.VChannel, State: datapb.CompactionTaskState_completed,
			}
			switch field {
			case "collection":
				owner.CollectionID++
			case "channel":
				owner.Channel += "other"
			case "partition":
				owner.PartitionID++
			}
			require.Nil(t, m.SelectGlobalStatsCompactionInputs(info, 1, 0, func(int64) *datapb.CompactionTask { return owner }))
		})
	}
}

func TestGlobalStatsFlushRecoversPartialFields(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, store, 200)
	seedGlobalStatsSegment(t, m, 1)
	update := twoFieldGlobalStatsFlush(1)
	store.limit = 1
	store.afterWrite = func(values map[string]string) error {
		for key := range values {
			// Stop after the first owner, before its coverage marker.
			if strings.Contains(key, "/global-stats/") && strings.HasSuffix(key, "/segment:1") {
				cancel()
				return ctx.Err()
			}
		}
		return nil
	}
	_, _, err := m.updateSegmentsInfoWithStats(ctx, update, nil, UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
	require.ErrorIs(t, err, context.Canceled)
	store.afterWrite = nil
	recovered := newGlobalStatsTestMeta(t, t.Context(), store, 200)
	heads := recovered.globalStatsSnapshotLocked(update.CollectionID, func() []*SegmentInfo { return nil }, nil, nil)
	require.Len(t, heads, 2)
	versions := make(map[int64]int64)
	for _, head := range heads {
		versions[head.Ref.Field.FieldId] = head.Ref.Field.Version
	}
	require.Equal(t, map[int64]int64{globalStatsTestKey.FieldID: 1, 200: 0}, versions)
	require.Equal(t, commonpb.SegmentState_Growing, recovered.Segments.GetSegment(1).GetState())
	first := recovered.globalStats.get(globalStatsTestKey)
	require.Equal(t, []int64{10}, first.Partitions[0].DiffFiles())
	require.False(t, recovered.globalStats.isMerged(first, 1))
	require.Nil(t, recovered.SelectGlobalStatsCompactionInputs(first, 1, 0, nil),
		"a partial flush retains its owner until the segment commit")
	_, applied, err := recovered.updateSegmentsInfoWithStats(t.Context(), update, nil, UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	require.True(t, applied)
	require.Len(t, recovered.globalStats.fields(update.CollectionID), 2)
	for info := range recovered.globalStats.all() {
		expected := versions[info.Key.FieldID] + 1
		require.Equal(t, expected, info.Version)
		require.True(t, recovered.globalStats.isMerged(info, 1))
		require.Len(t, info.Partitions[0].Diffs[model.GlobalStatsSegment], 1)
		require.NotNil(t, recovered.SelectGlobalStatsCompactionInputs(info, 1, 0, nil))
	}
}

func TestGlobalStatsFlushOwnerFollowsSegment(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	seedGlobalStatsSegment(t, m, 1)
	infos, _, err := m.globalStats.prepare(globalStatsFlush(1))
	require.NoError(t, err)
	for _, state := range []commonpb.SegmentState{commonpb.SegmentState_Sealed, commonpb.SegmentState_Flushing} {
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(1, state)))
		require.Nil(t, m.SelectGlobalStatsCompactionInputs(infos[0], 1, 0, nil), state.String())
	}
	for _, state := range []commonpb.SegmentState{commonpb.SegmentState_Flushed, commonpb.SegmentState_Dropped} {
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(1, state)))
		require.NotNil(t, m.SelectGlobalStatsCompactionInputs(infos[0], 1, 0, nil), state.String())
	}
	require.NoError(t, m.DropSegment(ctx, 1))
	require.NotNil(t, m.SelectGlobalStatsCompactionInputs(infos[0], 1, 0, nil))
}

func TestFirstImportCanRecoverBeforeAllOwnersAreWritten(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	key := globalStatsTestKey
	// Simulate an import with more owners than fit in the first transaction.
	const segments = 65
	var commit []UpdateOperator
	for id := int64(1); id <= segments; id++ {
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: key.CollectionID, InsertChannel: key.VChannel, PartitionID: 20,
			Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Importing, IsImporting: true,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateImportedRows(id, 1),
			UpdateStatusOperator(id, commonpb.SegmentState_Flushed), UpdateImportStatsOperator(id, []*datapb.GlobalStatsDelta{
				{FieldId: key.FieldID, Format: model.GlobalStatsFormatMap, FileIds: []int64{10 * id}},
			})))
		commit = append(commit, UpdateCommitTimestamp(id, 123), UpdateIsImporting(id, false))
	}
	require.Equal(t, segments, m.globalStats.imports.Len())
	kv.limit = 64
	kv.afterWrite = func(map[string]string) error { return context.Canceled }
	require.ErrorIs(t, m.UpdateSegmentsInfo(ctx, commit...), context.Canceled)
	kv.afterWrite = nil

	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	head := recovered.globalStats.get(key)
	require.EqualValues(t, 1, head.Version)
	require.Len(t, head.Partitions, 1)
	owners := head.Partitions[0].Diffs[model.GlobalStatsSegment]
	require.NotEmpty(t, owners)
	require.Less(t, len(owners), segments)
	require.NoError(t, recovered.UpdateSegmentsInfo(ctx, commit...))
	reloaded := newGlobalStatsTestMeta(t, ctx, kv)
	require.Len(t, reloaded.globalStats.get(key).Partitions[0].Diffs[model.GlobalStatsSegment], segments)
	require.Len(t, reloaded.globalStats.coverage(key), segments)
	require.Zero(t, reloaded.globalStats.imports.Len())
}
