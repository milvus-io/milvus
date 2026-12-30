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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func truncateTestDiff(owner int64, tt uint64) model.GlobalStatsDiff {
	return model.GlobalStatsDiff{FileIDs: []int64{owner}, DmlTs: tt}
}

type truncatePublicationStore struct {
	metacache.MetaStore
	beforeApply func()
}

func (s *truncatePublicationStore) ApplySegments(puts []*datapb.SegmentInfo, removes []int64, hook func()) {
	s.beforeApply()
	s.MetaStore.ApplySegments(puts, removes, hook)
}

func TestGlobalStatsTruncatePublishesWithSegments(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	seedGlobalStatsSegment(t, m, 11)
	_, _, err := flushGlobalStats(ctx, m, 11)
	require.NoError(t, err)
	checked := false
	m.Segments.store = &truncatePublicationStore{m.Segments.store, func() {
		checked = true
		require.False(t, m.globalStats.publication.TryRLock(10), "a projection must not see a new cutoff with old segments")
		require.EqualValues(t, 100, m.globalStats.get(globalStatsTestKey).TruncateTT)
		require.Equal(t, commonpb.SegmentState_Flushed, m.Segments.GetSegment(11).GetState())
	}}
	require.NoError(t, m.TruncateChannelByTime(ctx, 10, globalStatsTestKey.VChannel, 100))
	require.True(t, checked)
	require.Equal(t, commonpb.SegmentState_Dropped, m.Segments.GetSegment(11).GetState())
	require.EqualValues(t, 100, m.globalStatsSnapshotForTest(globalStatsTestKey).TruncateTT)
}

func TestGlobalStatsTruncateCommitAndRecovery(t *testing.T) {
	for _, lostAck := range []bool{false, true} {
		t.Run(map[bool]string{false: "before commit", true: "lost ack"}[lostAck], func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			old := &model.GlobalStatsInfo{
				Key: globalStatsTestKey, Format: "map", Version: 1, Main: 100,
				Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Main: 101, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {1: truncateTestDiff(1, 0), 2: truncateTestDiff(2, 102), 3: truncateTestDiff(3, 200)}}}},
			}
			require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(old)...))
			m.globalStats.put(old)
			seedGlobalStatsSegment(t, m, 1)
			before, err := metastore.ListGlobalStats(ctx, m.Catalog)
			require.NoError(t, err)
			var baseline string
			for key, value := range truncateKVSnapshot(t, kv) {
				if strings.HasSuffix(key, "/info") {
					baseline = value
				}
			}
			if lostAck {
				kv.failAfter = 1
			} else {
				kv.failBefore = 1
			}
			require.Error(t, m.TruncateChannelByTime(ctx, 10, old.Key.VChannel, 100))
			require.Same(t, old, m.globalStats.get(old.Key), "failed writes never publish memory")
			require.NoError(t, m.TruncateChannelByTime(ctx, 10, old.Key.VChannel, 100))
			next := m.globalStats.get(old.Key)
			require.EqualValues(t, 100, next.TruncateTT)
			require.Zero(t, next.MainDmlTs)
			require.EqualValues(t, 2, next.Version)
			require.Equal(t, old.Partitions, next.Partitions, "truncate must not rewrite info or owner files")
			require.False(t, m.IsCurrentGlobalStatsMain(old), "the old cutoff would mix contributions across the truncate")
			require.True(t, m.IsCurrentGlobalStatsMain(next))
			for key, value := range truncateKVSnapshot(t, kv) {
				if strings.HasSuffix(key, "/info") {
					require.Equal(t, baseline, value)
				}
			}
			recovered, err := metastore.ListGlobalStats(ctx, m.Catalog)
			require.NoError(t, err)
			require.Equal(t, next, recovered[0])
			require.Zero(t, before[0].TruncateTT, "old snapshot stays immutable")
			require.NoError(t, m.TruncateChannelByTime(ctx, 10, old.Key.VChannel, 100))
			require.Same(t, next, m.globalStats.get(old.Key), "duplicate callback does not advance Version")
			require.NoError(t, m.TruncateChannelByTime(ctx, 10, old.Key.VChannel, 200))
			require.EqualValues(t, 200, m.globalStats.get(old.Key).TruncateTT)
			require.EqualValues(t, 3, m.globalStats.get(old.Key).Version)
			require.NoError(t, m.TruncateChannelByTime(ctx, 10, old.Key.VChannel, 100))
			require.EqualValues(t, 200, m.globalStats.get(old.Key).TruncateTT)
		})
	}
}

func TestGlobalStatsTruncatePublishesRegisteredFields(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	coll := &CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20}, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 99, Name: "text", DataType: schemapb.DataType_VarChar}, {FieldID: 100, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector},
	}}}
	before := truncateKVSnapshot(t, kv)
	heads, err := m.EnsureGlobalStats(11, []string{"plain-channel"}, coll.Schema)
	require.NoError(t, err)
	require.Empty(t, heads)
	require.NoError(t, m.TruncateChannelByTime(ctx, 11, "plain-channel", 100))
	require.Equal(t, before, truncateKVSnapshot(t, kv), "non-BM25 collection creates no Global metadata")
	coll.Schema.Functions = []*schemapb.FunctionSchema{{Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{99}, OutputFieldIds: []int64{100}}}
	require.NoError(t, m.TruncateChannelByTime(ctx, 10, globalStatsTestKey.VChannel, 100))
	info := m.globalStats.get(globalStatsTestKey)
	require.NotNil(t, info)
	require.EqualValues(t, 100, info.TruncateTT)
	require.Zero(t, info.Main)
	require.Empty(t, info.Partitions)
	seedGlobalStatsSegment(t, m, 1)
	update := globalStatsFlush(1)

	_, _, err = m.updateSegmentsInfoWithStats(ctx, update, nil, UpdateDmlPosition(1, &msgpb.MsgPosition{Timestamp: 101, MsgID: []byte{1}}), UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
	require.NoError(t, err)
	info = m.globalStats.get(globalStatsTestKey)
	require.EqualValues(t, 100, info.TruncateTT)
	require.EqualValues(t, 101, info.Partitions[0].Diffs[model.GlobalStatsSegment][1].DmlTs)

	peerKey := info.Key
	peerKey.GlobalID = 5
	peer := &model.GlobalStatsInfo{Key: peerKey, Format: info.Format, Version: 3, Main: 456}
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(peer)...))
	m = newGlobalStatsTestMeta(t, ctx, kv)
	m.MetaStore.PutCollection(coll)
	_, err = m.EnsureGlobalStats(10, []string{"new-channel"}, coll.Schema)
	require.NoError(t, err)
	require.NoError(t, m.TruncateChannelByTime(ctx, 10, "new-channel", 200))
	localKey := info.Key
	localKey.VChannel = "new-channel"
	local := m.globalStats.get(localKey)
	require.NotNil(t, local)
	require.Equal(t, info.Format, local.Format)
	require.EqualValues(t, 1, local.Version)
	require.EqualValues(t, 200, local.TruncateTT)
	require.Zero(t, local.Main)
	require.Empty(t, local.Partitions)
	require.Len(t, m.globalStats.fieldInstances(localKey.CollectionID, localKey.VChannel, localKey.FieldID), 1)
	require.Equal(t, peer, m.globalStats.get(peerKey))
	require.Equal(t, info, m.globalStats.get(info.Key))
}

func TestGlobalStatsCompactionFiltersBeforeTrigger(t *testing.T) {
	m := newGlobalStatsTestMeta(t, t.Context(), newGlobalStatsTestKV())
	info := &model.GlobalStatsInfo{
		Key: globalStatsTestKey, TruncateTT: 100, LastCompactionTime: 200,
		Partitions: []model.GlobalStatsPartition{
			{PartitionID: 20, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {1: truncateTestDiff(1, 0), 2: truncateTestDiff(2, 102), 3: truncateTestDiff(3, 100), 4: truncateTestDiff(4, 105)}}},
			{PartitionID: 21, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {5: truncateTestDiff(5, 103)}}},
		},
	}
	getTask := func(id int64) *datapb.CompactionTask {
		if id == 2 {
			return &datapb.CompactionTask{CollectionID: 10, Channel: globalStatsTestKey.VChannel, PartitionID: 20, State: datapb.CompactionTaskState_executing}
		}
		return nil
	}
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(info, 3, 199, getTask), "five raw diffs must not satisfy a threshold of three")
	selected := m.SelectGlobalStatsCompactionInputs(info, 2, 199, getTask)
	require.NotNil(t, selected)
	require.Equal(t, []int64{1, 3, 4}, selected.Partitions[0].DiffFiles())
	require.Equal(t, []int64{5}, selected.Partitions[1].DiffFiles())
	require.Equal(t, selected, m.SelectGlobalStatsCompactionInputs(info, 3, 200, getTask), "both triggers select the same inputs")
	delete(info.Partitions[0].Diffs[model.GlobalStatsCompaction], 4)
	info.Partitions = info.Partitions[:1]
	require.Nil(t, m.SelectGlobalStatsCompactionInputs(info, 1, 200, getTask), "expired/unfinished files are not work, even after interval")
}

func TestGlobalStatsCompactionResetsBaselineAndPreservesUnselectedDiffs(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	before := &model.GlobalStatsInfo{
		Key: globalStatsTestKey, Format: "map", Version: 2, Main: 100, TruncateTT: 10,
		Partitions: []model.GlobalStatsPartition{
			{PartitionID: 20, Main: 101, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {1: truncateTestDiff(1, 0), 2: truncateTestDiff(2, 11), 3: truncateTestDiff(3, 20), 4: truncateTestDiff(4, 10)}}},
			{PartitionID: 21, Main: 102, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {5: truncateTestDiff(5, 0)}}},
		},
	}
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(before)...))
	m.globalStats.put(before)
	update := &model.GlobalStatsCompactionUpdate{
		Key: before.Key, OperationID: 99, InputMain: 100, OutputMain: 200, TruncateTT: 10,
		Partitions: []model.GlobalStatsCompactionPartition{
			{PartitionID: 20, InputMain: 101, InputDiffs: []model.GlobalStatsDiff{truncateTestDiff(1, 0), truncateTestDiff(2, 11)}, OutputMain: 201},
			{PartitionID: 21, InputMain: 102, InputDiffs: []model.GlobalStatsDiff{truncateTestDiff(5, 0)}},
		},
	}
	// Truncate pauses new plans, but a plan with a fixed input snapshot can still finish.
	coll := m.GetCollection(before.Key.CollectionID)
	truncating := *coll
	truncating.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionOnTruncatingKey, Value: "1"}}
	m.MetaStore.PutCollection(&truncating)
	require.Empty(t, m.GlobalStatsCompactionCandidates())
	_, applied, err := m.ApplyGlobalStatsCompaction(ctx, update)
	require.NoError(t, err)
	require.True(t, applied)
	next := m.globalStats.get(before.Key)
	require.EqualValues(t, 11, next.MainDmlTs)
	require.EqualValues(t, 200, next.Main)
	require.Len(t, next.Partitions, 1)
	require.Equal(t, []int64{3, 4}, next.Partitions[0].DiffFiles())
	recovered, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Equal(t, next, recovered[0])
	require.Len(t, before.Partitions, 2)
	require.Len(t, before.Partitions[0].Diffs[model.GlobalStatsCompaction], 4)
	require.NoError(t, m.TruncateChannelByTime(ctx, 10, before.Key.VChannel, 20))
	head := m.globalStats.get(before.Key)
	require.Empty(t, m.GlobalStatsCompactionCandidates())
	m.MetaStore.PutCollection(coll)
	require.Equal(t, []*model.GlobalStatsInfo{head}, m.GlobalStatsCompactionCandidates())
	_, applied, err = m.ApplyGlobalStatsCompaction(ctx, update)
	require.NoError(t, err)
	require.False(t, applied)
	require.Same(t, head, m.globalStats.get(before.Key), "already applied compaction must not publish twice")
}

func truncateKVSnapshot(t *testing.T, kv *globalStatsFaultKV) map[string]string {
	t.Helper()
	keys, values, err := kv.LoadWithPrefix(t.Context(), "")
	require.NoError(t, err)
	result := make(map[string]string, len(keys))
	for i, key := range keys {
		result[key] = values[i]
	}
	return result
}

func TestGlobalStatsSegmentCompactionUsesInputDmlTs(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 1)
	require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateDmlPosition(1, &msgpb.MsgPosition{Timestamp: 150, MsgID: []byte{1}})))
	before := &model.GlobalStatsInfo{Key: globalStatsTestKey, Format: "map", Version: 1, TruncateTT: 100, LastCompactionTime: 1}
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(before)...))
	m.globalStats.put(before)
	second := before.Clone()
	second.Key.GlobalID++
	second.Version = 4
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(second)...))
	m.globalStats.put(second)
	task := &datapb.CompactionTask{PlanID: 9, CollectionID: 10, PartitionID: 20, Channel: globalStatsTestKey.VChannel, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{1}, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 10, End: 20}, Schema: GlobalStatsTestSchema(100)}
	result := &datapb.CompactionPlanResult{PlanID: 9, Segments: []*datapb.CompactionSegment{{SegmentID: 10, NumOfRows: 1}}, GlobalStats: []*datapb.GlobalStatsDelta{{
		FieldId: 100, TargetGlobalIds: []int64{1, 2}, MergedInputSegmentIds: []int64{1}, Format: "map", FileIds: []int64{200},
	}}}
	_, err := m.CompleteCompactionMutation(ctx, task, result)
	require.NoError(t, err)
	recovered, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Len(t, recovered, 2)
	for _, old := range []*model.GlobalStatsInfo{before, second} {
		next := m.globalStats.get(old.Key)
		diff, ok := next.Partitions[0].Diffs[model.GlobalStatsCompaction][9]
		require.True(t, ok)
		require.EqualValues(t, 150, diff.DmlTs, "the input segment supplies the timestamp for all matching instances")
		require.Equal(t, []int64{200}, diff.FileIDs)
		require.Equal(t, old.Version+1, next.Version)
		want := *next
		want.MergedSegments = typeutil.NewUniqueSet(10)
		require.Contains(t, recovered, &want)
	}
}

func TestGlobalStatsCompactionPublishesAcrossTruncate(t *testing.T) {
	for _, failure := range []string{"none", "before_write", "lost_ack"} {
		t.Run(failure, func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			before := &model.GlobalStatsInfo{
				Key: globalStatsTestKey, Format: "map", Version: 1,
				Main: 100, MainDmlTs: 101, TruncateTT: 100, Partitions: []model.GlobalStatsPartition{
					{PartitionID: 20, Main: 101, Diffs: model.GlobalStatsDiffs{model.GlobalStatsCompaction: {1: truncateTestDiff(1, 0), 2: truncateTestDiff(2, 102)}}},
					{PartitionID: 21, Main: 102},
				},
			}
			require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(before)...))
			m.globalStats.put(before)
			plan := &datapb.GlobalStatsCompactionPlan{
				CollectionId: before.Key.CollectionID, FieldId: before.Key.FieldID, GlobalId: before.Key.GlobalID,
				InputMain: 100, MainDmlTs: 101, TruncateTt: 100, PreAllocatedFileIds: &datapb.IDRange{Begin: 200, End: 210},
				Partitions: []*datapb.GlobalStatsCompactionPartition{
					{PartitionId: 20, InputMain: 101, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{1}}, {FileIds: []int64{2}, DmlTs: 102}}},
					{PartitionId: 21, InputMain: 102},
				},
			}
			result := &datapb.CompactionPlanResult{
				PlanID: 99, State: datapb.CompactionTaskState_completed,
				GlobalStatsCompaction: &datapb.GlobalStatsCompactionResult{Main: 200, PartitionMains: map[int64]int64{20: 201, 21: 102}, TruncateTt: 100},
			}
			// Truncate, a new drop and late diffs arrive after the plan was frozen.
			require.NoError(t, m.TruncateChannelByTime(ctx, 10, before.Key.VChannel, 200))
			require.NoError(t, m.CommitPartitionDrop(ctx, &model.Partition{CollectionID: 10, PartitionID: 21, State: etcdpb.PartitionState_PartitionDropping}, nil))
			head := m.globalStats.get(before.Key).Clone()
			head.Version++
			head.Partitions[0].Diffs.Add(model.GlobalStatsCompaction, 3, truncateTestDiff(3, 0))
			head.Partitions[0].Diffs.Add(model.GlobalStatsCompaction, 4, truncateTestDiff(4, 100))
			head.Partitions[0].Diffs.Add(model.GlobalStatsCompaction, 5, truncateTestDiff(5, 200))
			require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(head)...))
			m.globalStats.put(head)
			update, err := model.GlobalStatsCompactionResultFromProto(99, before.Key.VChannel, plan, result)
			require.NoError(t, err, "worker result belongs to its task generation, not the latest Global cutoff")
			if failure != "none" {
				if failure == "before_write" {
					kv.failBefore = 1
				} else {
					kv.failAfter = 1
				}
				_, _, err := m.ApplyGlobalStatsCompaction(ctx, update)
				require.Error(t, err)
				require.Same(t, head, m.globalStats.get(before.Key))
			}
			_, applied, err := m.ApplyGlobalStatsCompaction(ctx, update)
			require.NoError(t, err)
			require.True(t, applied)
			next := m.globalStats.get(before.Key)
			require.EqualValues(t, 200, next.TruncateTT)
			require.EqualValues(t, 102, next.MainDmlTs)
			require.EqualValues(t, 200, next.Main)
			require.EqualValues(t, 201, next.Partitions[0].Main)
			require.EqualValues(t, 102, next.Partitions[1].Main, "concurrent truncate does not reset an unprocessed baseline")
			require.Equal(t, []int64{21}, next.DroppedPartitions)
			require.Equal(t, []int64{3, 4, 5}, next.Partitions[0].DiffFiles(), "only planned files are retired, including for expired diffs")
			require.Equal(t, head.Version+1, next.Version)
			require.Len(t, head.Partitions[0].Diffs[model.GlobalStatsCompaction], 5, "previous snapshot stays immutable")
			recovered := newGlobalStatsTestMeta(t, ctx, kv)
			require.Equal(t, next, recovered.globalStats.get(before.Key))
			_, applied, err = recovered.ApplyGlobalStatsCompaction(ctx, update)
			require.NoError(t, err)
			require.False(t, applied, "recovered task replay does not publish again")
			require.Equal(t, next, recovered.globalStats.get(before.Key))
		})
	}
}

func TestSortAndFlushShareTruncateBoundary(t *testing.T) {
	for _, rows := range []int64{1, 0} {
		t.Run(map[int64]string{1: "delete last row", 0: "delete all rows"}[rows], func(t *testing.T) {
			ctx := t.Context()
			m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
			seedGlobalStatsSegment(t, m, 1)
			_, _, err := m.updateSegmentsInfoWithStats(ctx, globalStatsFlush(1), nil,
				UpdateDmlPosition(1, &msgpb.MsgPosition{Timestamp: 150, MsgID: []byte{1}}),
				UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
			require.NoError(t, err)
			task := &datapb.CompactionTask{
				Type: datapb.CompactionType_SortCompaction, PlanID: 9, CollectionID: 10, PartitionID: 20,
				Channel: globalStatsTestKey.VChannel, InputSegments: []int64{1}, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2, End: 3}, Schema: GlobalStatsTestSchema(100),
			}
			update, err := m.compactionStatsUpdate(task, []*datapb.GlobalStatsDelta{{FieldId: 100, TargetGlobalIds: []int64{1}, Format: "map", FileIds: []int64{99}}},
				[]*datapb.CompactionSegment{{SegmentID: 2, NumOfRows: rows}}, nil)
			require.NoError(t, err)
			require.NotNil(t, update)
			diff := m.globalStats.get(globalStatsTestKey).Partitions[0].Diffs[model.GlobalStatsSegment][1]
			require.EqualValues(t, 150, diff.DmlTs)
			require.Equal(t, diff.DmlTs, update.DmlTs)
			require.True(t, model.GlobalStatsAfterTruncate(update.DmlTs, 149))
			require.False(t, model.GlobalStatsAfterTruncate(update.DmlTs, 150))
		})
	}
}
