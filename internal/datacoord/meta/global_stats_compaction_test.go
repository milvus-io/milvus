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
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGlobalStatsCompactionRetainsTailAcrossRetries(t *testing.T) {
	ctx := context.Background()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	for _, id := range []int64{1, 2} {
		seedGlobalStatsSegment(t, m, id)
		_, _, err := flushGlobalStats(ctx, m, id)
		require.NoError(t, err)
	}
	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20}})
	before := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.Positive(t, before.LastCompactionTime)
	// Make elapsed time deterministic without sleeping or patching the global clock.
	adjusted := m.globalStats.get(globalStatsTestKey).Clone()
	adjusted.LastCompactionTime = 1
	m.globalStats.put(adjusted)
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(adjusted)...))
	update := &model.GlobalStatsCompactionUpdate{OperationID: 50, Key: globalStatsTestKey, Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: slices.Collect(before.Partitions[0].Diffs.Resources()), OutputMain: int64(497690048)}}, OutputMain: int64(1325736609)}
	seedGlobalStatsSegment(t, m, 3)
	_, _, err := flushGlobalStats(ctx, m, 3)
	require.NoError(t, err)
	require.True(t, m.IsCurrentGlobalStatsMain(before), "new diffs do not invalidate the captured main")
	require.EqualValues(t, 1, m.globalStatsSnapshotForTest(globalStatsTestKey).LastCompactionTime, "appending diffs must not postpone consolidation")
	restarted := newGlobalStatsTestMeta(t, ctx, kv)
	require.EqualValues(t, 1, restarted.globalStatsSnapshotForTest(globalStatsTestKey).LastCompactionTime)
	m = restarted
	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20}})
	kv.failAfter = 1
	started := time.Now().Unix()
	_, applied, err := m.ApplyGlobalStatsCompaction(ctx, update)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.False(t, applied)
	require.EqualValues(t, 3, m.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	m = newGlobalStatsTestMeta(t, ctx, kv)
	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20}})
	ref, applied, err := m.ApplyGlobalStatsCompaction(ctx, update)
	require.NoError(t, err)
	require.False(t, applied, "the recovered baseline identifies an already applied plan")
	require.False(t, m.IsCurrentGlobalStatsMain(before), "a trigger with the old main must skip dispatch")
	require.EqualValues(t, 4, ref.Version)
	current := m.globalStatsSnapshotForTest(globalStatsTestKey)
	require.GreaterOrEqual(t, current.LastCompactionTime, started)
	require.Equal(t, int64(1325736609), current.Main)
	require.Equal(t, int64(497690048), current.Partitions[0].Main)
	require.Equal(t, []int64{int64(30)}, current.Partitions[0].DiffFiles())
	attempts := len(kv.attempts)
	_, applied, err = m.ApplyGlobalStatsCompaction(ctx, update)
	require.NoError(t, err)
	require.False(t, applied)
	require.Len(t, kv.attempts, attempts, "an applied plan must not write another version")
	later := &model.GlobalStatsCompactionUpdate{OperationID: 51, Key: globalStatsTestKey, InputMain: current.Main, Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputMain: current.Partitions[0].Main, InputDiffs: slices.Collect(current.Partitions[0].Diffs.Resources()), OutputMain: int64(1789998678)}}, OutputMain: int64(939930423)}
	_, _, err = m.ApplyGlobalStatsCompaction(ctx, later)
	require.NoError(t, err)
	lastTime := m.globalStatsSnapshotForTest(globalStatsTestKey).LastCompactionTime
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	require.Equal(t, lastTime, recovered.globalStatsSnapshotForTest(globalStatsTestKey).LastCompactionTime)
	replay, applied, err := recovered.ApplyGlobalStatsCompaction(ctx, update)
	require.NoError(t, err)
	require.False(t, applied)
	require.EqualValues(t, 5, replay.Version)
	require.Equal(t, ref.Key, replay.Key)
	changed := *update
	changed.OutputMain = int64(2088083961)
	_, _, err = recovered.ApplyGlobalStatsCompaction(ctx, &changed)
	require.NoError(t, err, "a superseded plan cannot replace the current baseline")
	require.EqualValues(t, 5, recovered.globalStatsSnapshotForTest(globalStatsTestKey).Version)
	require.Equal(t, lastTime, recovered.globalStatsSnapshotForTest(globalStatsTestKey).LastCompactionTime)
}

func TestGlobalStatsCompactionResumesChunkedCleanup(t *testing.T) {
	// One batch installs the mains. Three more batches retire seven owners.
	for _, stopAfter := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("after_batch_%d", stopAfter), func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			var diffs model.GlobalStatsDiffs
			for id := int64(1); id <= 6; id++ {
				diffs.Add(model.GlobalStatsSegment, id, model.GlobalStatsDiff{FileIDs: []int64{id}, DmlTs: 120})
			}
			var dropped model.GlobalStatsDiffs
			dropped.Add(model.GlobalStatsSegment, 7, model.GlobalStatsDiff{FileIDs: []int64{7}, DmlTs: 140})
			key := globalStatsTestKey
			plan := &datapb.GlobalStatsCompactionPlan{
				CollectionId: key.CollectionID, FieldId: key.FieldID, GlobalId: key.GlobalID,
				InputMain: 10, MainDmlTs: 100, InputDroppedPartitions: []int64{40},
				PreAllocatedFileIds: &datapb.IDRange{Begin: 1000, End: 1010},
				Partitions: []*datapb.GlobalStatsCompactionPartition{
					{PartitionId: 20, InputMain: 11, InputDiffs: diffs.IntoProto()},
					{PartitionId: 40, InputMain: 12, InputDiffs: dropped.IntoProto()},
					{PartitionId: 50, InputMain: 13},
				},
			}
			task := &datapb.CompactionTask{PlanID: 99, CollectionID: key.CollectionID, Channel: key.VChannel, GlobalStatsCompaction: plan}
			// The extra diff and the drop of partition 50 arrived after dispatch.
			diffs.Add(model.GlobalStatsSegment, 8, model.GlobalStatsDiff{FileIDs: []int64{8}, DmlTs: 130})
			before := &model.GlobalStatsInfo{
				Key: key, Format: model.GlobalStatsFormatMap, Version: 10, Main: 10, MainDmlTs: 100, DroppedPartitions: []int64{40, 50},
				Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Main: 11, Diffs: diffs}, {PartitionID: 40, Main: 12, Diffs: dropped}, {PartitionID: 50, Main: 13}},
			}
			require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(before)...))
			m = newGlobalStatsTestMeta(t, ctx, kv)
			require.Nil(t, m.PublishedGlobalStatsCompaction(task))
			result := &datapb.CompactionPlanResult{PlanID: 99, GlobalStatsCompaction: &datapb.GlobalStatsCompactionResult{
				Main: 1003, PartitionMains: map[int64]int64{20: 1005, 50: 13},
			}}
			update, err := model.GlobalStatsCompactionResultFromProto(99, key.VChannel, plan, result)
			require.NoError(t, err)
			kv.limit = 3
			batches := 0
			kv.afterWrite = func(map[string]string) error {
				batches++
				if batches == stopAfter {
					return context.DeadlineExceeded
				}
				return nil
			}
			_, _, err = m.ApplyGlobalStatsCompaction(ctx, update)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			kv.afterWrite = nil

			m = newGlobalStatsTestMeta(t, ctx, kv)
			recovered := m.PublishedGlobalStatsCompaction(task)
			require.True(t, proto.Equal(result.GlobalStatsCompaction, recovered.GetGlobalStatsCompaction()))
			update, err = model.GlobalStatsCompactionResultFromProto(99, key.VChannel, plan, recovered)
			require.NoError(t, err)
			_, changed, err := m.ApplyGlobalStatsCompaction(ctx, update)
			require.NoError(t, err)
			require.Equal(t, stopAfter != 4, changed)
			after := m.globalStats.get(key)
			require.EqualValues(t, 1003, after.Main)
			require.EqualValues(t, 120, after.MainDmlTs)
			require.Equal(t, []int64{50}, after.DroppedPartitions)
			require.Len(t, after.Partitions, 2)
			require.EqualValues(t, 1005, after.Partitions[0].Main)
			require.Equal(t, []int64{8}, after.Partitions[0].DiffFiles())
			require.EqualValues(t, 13, after.Partitions[1].Main)
			m = newGlobalStatsTestMeta(t, ctx, kv)
			require.Equal(t, after, m.globalStats.get(key))
			ref, changed, err := m.ApplyGlobalStatsCompaction(ctx, update)
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, after.Version, ref.Version)
		})
	}
}

func TestGlobalStatsCompactionSelectsOwnerGroups(t *testing.T) {
	current := &model.GlobalStatsInfo{Key: globalStatsTestKey, Format: "map", Version: 7, Main: int64(482572604), Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Main: int64(3075784281), Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {int64(295191302): {FileIDs: []int64{int64(295191302)}}, int64(2292282492): {FileIDs: []int64{int64(2292282492)}}, int64(4288308202): {FileIDs: []int64{int64(4288308202)}}}}}, {PartitionID: 21, Main: int64(3646536640)}}}
	u := &model.GlobalStatsCompactionUpdate{OperationID: 9, Key: globalStatsTestKey, InputMain: int64(482572604), Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputMain: int64(3075784281), InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{int64(295191302), int64(2292282492)}}}, OutputMain: int64(3226832335)}}, OutputMain: int64(1808287914)}
	next, _, err := prepareGlobalStatsCompaction(current, u)
	require.NoError(t, err)
	require.EqualValues(t, 8, next.Version)
	require.Equal(t, []int64{int64(4288308202)}, next.Partitions[0].DiffFiles())
	require.Equal(t, int64(3646536640), next.Partitions[1].Main)
	require.Equal(t, int64(3075784281), current.Partitions[0].Main)
	u.Partitions[0].InputDiffs = []model.GlobalStatsDiff{{FileIDs: []int64{2292282492}}}
	next, _, err = prepareGlobalStatsCompaction(current, u)
	require.NoError(t, err)
	require.Equal(t, []int64{295191302, 4288308202}, next.Partitions[0].DiffFiles())
	u.Partitions[0].InputDiffs = []model.GlobalStatsDiff{{FileIDs: []int64{9999}}}
	_, _, err = prepareGlobalStatsCompaction(current, u)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestGlobalStatsCompactionConsumesOnlyCapturedPartitionDrops(t *testing.T) {
	current := &model.GlobalStatsInfo{Key: globalStatsTestKey, Format: "map", Version: 7, Main: int64(482572604), DroppedPartitions: []int64{20, 30}, Partitions: []model.GlobalStatsPartition{
		{PartitionID: 20, Main: int64(3684416968), Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {int64(3604334574): {FileIDs: []int64{int64(3604334574)}}}}},
		{PartitionID: 30, Main: int64(132876528), Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {int64(1211640125): {FileIDs: []int64{int64(1211640125)}}, int64(2084125437): {FileIDs: []int64{int64(2084125437)}}}}},
		{PartitionID: 40, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {int64(1587267278): {FileIDs: []int64{int64(1587267278)}}}}},
	}}
	task := &model.GlobalStatsCompactionUpdate{OperationID: 9, Key: globalStatsTestKey, InputMain: int64(482572604), InputDroppedPartitions: []int64{20}, OutputMain: int64(1808287914), Partitions: []model.GlobalStatsCompactionPartition{
		{PartitionID: 20, InputMain: int64(3684416968), InputDiffs: []model.GlobalStatsDiff{{FileIDs: current.Partitions[0].Diffs[model.GlobalStatsSegment][3604334574].FileIDs}}},
		{PartitionID: 30, InputMain: int64(132876528), InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{int64(1211640125)}}}, OutputMain: int64(2615307804)},
	}}
	next, _, err := prepareGlobalStatsCompaction(current, task)
	require.NoError(t, err)
	require.Equal(t, []int64{30}, next.DroppedPartitions)
	require.Equal(t, []model.GlobalStatsPartition{{PartitionID: 30, Main: int64(2615307804), Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {int64(2084125437): {FileIDs: []int64{int64(2084125437)}}}}}, {PartitionID: 40, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {int64(1587267278): {FileIDs: []int64{int64(1587267278)}}}}}}, next.Partitions)
	require.Equal(t, []int64{20, 30}, current.DroppedPartitions)
	require.Len(t, current.Partitions, 3)
}

func TestGlobalStatsCompactionCandidates(t *testing.T) {
	m := NewMetaWithCollections(&CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20, 21}})
	info := &model.GlobalStatsInfo{Key: globalStatsTestKey, Version: 1, LastCompactionTime: 200, Main: 100, Partitions: []model.GlobalStatsPartition{
		{PartitionID: 20, Main: 101, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {1: {FileIDs: []int64{1}}}}},
		{PartitionID: 21, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {2: {FileIDs: []int64{2}}}}},
	}}
	m.globalStats = newGlobalStatsMeta()
	m.globalStats.put(&model.GlobalStatsInfo{Key: globalStatsTestKey, Format: model.GlobalStatsFormatMap})
	require.Empty(t, m.GlobalStatsCompactionCandidates(), "an idle registered field has no compaction work")
	m.globalStats.put(&model.GlobalStatsInfo{
		Key: globalStatsTestKey, Format: model.GlobalStatsFormatMap, Version: 3, Main: 100,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Main: 101}},
	})
	require.Empty(t, m.GlobalStatsCompactionCandidates(), "a consolidated field has no pending work")
	m.globalStats.put(info)
	// A pending broadcast can precede the collection property and its callback.
	func() {
		defer mockey.Mock(HasPendingTruncate).IncludeCurrentGoRoutine().Return(true).Build().UnPatch()
		require.Empty(t, m.GlobalStatsCompactionCandidates())
	}()
	candidates := m.GlobalStatsCompactionCandidates()
	require.Len(t, candidates, 1)
	require.Same(t, info, candidates[0])
	getTask := func(int64) *datapb.CompactionTask { return nil }
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(info, 3, 100, getTask))
	require.NotNil(t, m.SelectGlobalStatsCompactionInputs(info, 2, 100, getTask))
	require.NotNil(t, m.SelectGlobalStatsCompactionInputs(info, 3, 200, getTask))
	next := info.Clone()
	next.DroppedPartitions = []int64{20, 21}
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(next, 1, 100, getTask))
	require.NotNil(t, m.SelectGlobalStatsCompactionInputs(next, 3, 200, getTask), "valid drop main is negative work")
	next.TruncateTT = 10
	selected := m.SelectGlobalStatsCompactionInputs(next, 3, 200, getTask)
	require.NotNil(t, selected, "pending partition drops still need cleanup after truncate")
	require.Equal(t, next.DroppedPartitions, selected.DroppedPartitions)
	m.DropCollection(10)
	require.Empty(t, m.GlobalStatsCompactionCandidates())
}

func TestGlobalStatsZeroDiffRetiresInputBeforeRemovingCoverage(t *testing.T) {
	ctx, kv := t.Context(), newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 1)
	_, _, err := flushGlobalStats(ctx, m, 1)
	require.NoError(t, err)
	input := m.Segments.GetSegment(1).Clone()
	output := input.Clone()
	input.State = commonpb.SegmentState_Dropped
	output.ID = 2
	update := globalStatsFlush(2)
	update.Kind, update.OperationID = model.GlobalStatsCompaction, 900
	update.InputSegmentIDs = []int64{1}
	update.Deltas[0].FileIDs = nil
	update.Deltas[0].MergedSegments = update.OutputSegmentIDs
	update.Deltas[0].RetiredSegments = update.InputSegmentIDs

	// Lose the reply to the delete batch. A retry must never see a live,
	// uncovered parent and add its rows again.
	kv.limit = 1
	kv.afterWrite = func(saves map[string]string) error {
		if len(saves) == 0 {
			return context.DeadlineExceeded
		}
		return nil
	}
	actions := metastore.AddSegment(output.SegmentInfo)
	err = m.commitWithGlobalStatsLocked(ctx, update, actions, []metastore.UpdateAction{metastore.UpdateSegment(input.SegmentInfo)})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	kv.afterWrite = nil
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	require.Equal(t, commonpb.SegmentState_Dropped, recovered.Segments.GetSegment(1).GetState())
	require.Equal(t, []int64{2}, recovered.globalStats.coverage(globalStatsTestKey).Collect())
}

func TestCompactionUsesOneOrderedKVList(t *testing.T) {
	for _, withGlobal := range []bool{false, true} {
		for _, limit := range []int{1, 3, 64} {
			t.Run(fmt.Sprintf("global_%t/limit_%d", withGlobal, limit), func(t *testing.T) {
				store := newGlobalStatsTestKV()
				m := newGlobalStatsTestMeta(t, t.Context(), store)
				var update *model.GlobalStatsUpdate
				if withGlobal {
					update = globalStatsFlush(1)
					update.Kind = model.GlobalStatsCompaction
					update.OperationID = 900
					update.InputSegmentIDs = []int64{3, 1, 4, 2}
					update.OutputSegmentIDs = []int64{101, 100}
				}
				// A zero-row output is Dropped too, but must still precede Global.
				actions := slices.Concat(metastore.AddSegment(&datapb.SegmentInfo{
					ID: 101, CollectionID: 10, PartitionID: 20, State: commonpb.SegmentState_Dropped,
				}), metastore.AddSegment(&datapb.SegmentInfo{
					ID: 100, CollectionID: 10, PartitionID: 20, State: commonpb.SegmentState_Flushed,
				}))
				var retirements []metastore.UpdateAction
				for _, id := range []int64{3, 1, 4, 2} {
					retirements = append(retirements, metastore.UpdateSegment(&datapb.SegmentInfo{
						ID: id, CollectionID: 10, PartitionID: 20, State: commonpb.SegmentState_Dropped,
					}))
				}
				var batches [][]int64
				store.limit = limit
				store.afterWrite = func(values map[string]string) error {
					var ids []int64
					for key, value := range values {
						if strings.Contains(key, "/global-stats/") {
							ids = append(ids, 0)
						} else {
							segment := &datapb.SegmentInfo{}
							require.NoError(t, proto.Unmarshal([]byte(value), segment))
							ids = append(ids, segment.ID)
						}
					}
					slices.Sort(ids)
					batches = append(batches, ids)
					return nil
				}
				if withGlobal {
					require.NoError(t, m.commitWithGlobalStatsLocked(m.Ctx, update, actions, retirements))
				} else {
					require.NoError(t, m.commitCompactionStatsLocked(&datapb.CompactionTask{}, &datapb.CompactionPlanResult{}, actions, retirements))
				}
				want := []int64{101, 100}
				if withGlobal {
					want = append(want, 0, 0) // version, diff
				}
				want = append(want, 3, 1, 4, 2)
				var expectedBatches [][]int64
				for batch := range slices.Chunk(want, limit) {
					slices.Sort(batch) // The puts within a single transaction have no order.
					expectedBatches = append(expectedBatches, batch)
				}
				require.Equal(t, expectedBatches, batches)
			})
		}
	}
}

func TestGlobalStatsCompactionUsesOrdinaryReplay(t *testing.T) {
	ctx := t.Context()
	store := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, store)
	for _, id := range []int64{1, 2} {
		seedGlobalStatsSegment(t, m, id)
		_, _, err := flushGlobalStats(ctx, m, id)
		require.NoError(t, err)
	}
	task := &datapb.CompactionTask{
		PlanID: 900, CollectionID: 10, PartitionID: 20, Channel: globalStatsTestKey.VChannel,
		Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{1, 2}, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 100, End: 200},
		Schema: GlobalStatsTestSchema(100),
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 900, Segments: []*datapb.CompactionSegment{{SegmentID: 100, NumOfRows: 20}},
		GlobalStats: []*datapb.GlobalStatsDelta{{FieldId: 100, TargetGlobalIds: []int64{1}, Format: "map", FileIds: []int64{9000}}},
	}
	_, err := m.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	before := m.globalStatsSnapshotForTest(globalStatsTestKey).Clone()
	require.EqualValues(t, 3, before.Version)
	recovered := newGlobalStatsTestMeta(t, ctx, store)
	require.NoError(t, recovered.ValidateSegmentStateBeforeCompleteCompactionMutation(task))
	outputs, err := recovered.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	require.Len(t, outputs, 1)
	require.EqualValues(t, 100, outputs[0].GetID())
	require.Equal(t, before, recovered.globalStatsSnapshotForTest(globalStatsTestKey))

	// The business result survived even if task bookkeeping later failed.
	task.State = datapb.CompactionTaskState_failed
	task.TerminalState = datapb.CompactionTaskState_failed
	selected := recovered.SelectGlobalStatsCompactionInputs(before, 1, 0, func(int64) *datapb.CompactionTask { return task })
	require.NotNil(t, selected)
	require.Equal(t, []int64{10, 20, 9000}, selected.Partitions[0].DiffFiles())
	_, applied, err := recovered.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{
		Key: globalStatsTestKey, OperationID: 901, OutputMain: 9100,
		Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: slices.Collect(selected.Partitions[0].Diffs.Resources()), OutputMain: 9101}},
	})
	require.NoError(t, err)
	require.True(t, applied)
	consolidated := recovered.globalStatsSnapshotForTest(globalStatsTestKey).Clone()
	require.Empty(t, consolidated.Partitions[0].Diffs)
	// A late replay must not append the diff again after its owner was consolidated.
	outputs, err = recovered.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	require.Len(t, outputs, 1)
	require.Equal(t, consolidated, recovered.globalStatsSnapshotForTest(globalStatsTestKey))
}

func TestCompactionGlobalStatsDoesNotChangeRetryPolicy(t *testing.T) {
	for _, withGlobal := range []bool{false, true} {
		t.Run(fmt.Sprint(withGlobal), func(t *testing.T) {
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, t.Context(), kv)
			var update *model.GlobalStatsUpdate
			if withGlobal {
				update = globalStatsFlush(1)
				update.Kind = model.GlobalStatsCompaction
				update.OperationID = 900
				update.InputSegmentIDs = []int64{1}
				update.OutputSegmentIDs = []int64{100}
			}
			actions := metastore.AddSegment(&datapb.SegmentInfo{
				ID: 100, CollectionID: 10, PartitionID: 20, State: commonpb.SegmentState_Flushed,
			})
			commit := func() error {
				if withGlobal {
					return m.commitWithGlobalStatsLocked(m.Ctx, update, actions, nil)
				}
				return m.commitCompactionStatsLocked(&datapb.CompactionTask{}, &datapb.CompactionPlanResult{}, actions, nil)
			}
			kv.failBefore = 1
			err := commit()
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.Len(t, kv.attempts, 1)
			require.Zero(t, m.globalStats.get(globalStatsTestKey).Version)
			require.NoError(t, commit())
			require.Len(t, kv.attempts, 2)
		})
	}
}

func TestGlobalStatsConsolidationLostAckReplaysMemory(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 1)
	_, _, err := flushGlobalStats(ctx, m, 1)
	require.NoError(t, err)
	update := &model.GlobalStatsCompactionUpdate{
		Key: globalStatsTestKey, OperationID: 10, OutputMain: 100,
		Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{10}}}, OutputMain: 101}},
	}
	kv.failAfter = 1
	_, _, err = m.ApplyGlobalStatsCompaction(ctx, update)
	require.Error(t, err)
	require.Zero(t, m.globalStats.get(globalStatsTestKey).Main)
	seedGlobalStatsSegment(t, m, 2)
	_, _, err = flushGlobalStats(ctx, m, 2)
	require.NoError(t, err)
	_, applied, err := m.ApplyGlobalStatsCompaction(ctx, update)
	require.NoError(t, err)
	require.True(t, applied)
	current := m.globalStats.get(globalStatsTestKey)
	require.EqualValues(t, 100, current.Main)
	require.Equal(t, []int64{20}, current.Partitions[0].DiffFiles())
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	require.Equal(t, current, recovered.globalStats.get(globalStatsTestKey))
}
