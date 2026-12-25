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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGlobalStatsMergedMarker(t *testing.T) {
	column := metastore.SaveGlobalStatsMerged(globalStatsTestKey, 7).Entry
	parts := metastore.GlobalStatsType.Coordinate(column)
	require.Equal(t, "merged:7", parts[len(parts)-1])
	value, err := metastore.GlobalStatsType.Marshal(column)
	require.NoError(t, err)
	require.Equal(t, "true", string(value))
	_, err = metastore.GlobalStatsType.Unmarshal(parts, []byte("false"))
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "uncovered segments have no marker")
}

func TestGlobalStatsProducerPublishesMemoryOnlyAfterCommit(t *testing.T) {
	for _, lostAck := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost_ack_%t", lostAck), func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			seedGlobalStatsSegment(t, m, 1)
			_, _, err := flushGlobalStats(ctx, m, 1)
			require.NoError(t, err)
			seedGlobalStatsSegment(t, m, 2)
			before := m.globalStats.get(globalStatsTestKey).Clone()
			before.Partitions = append(before.Partitions, model.GlobalStatsPartition{
				PartitionID: 30,
				Diffs:       model.GlobalStatsDiffs{model.GlobalStatsSegment: {3: {FileIDs: []int64{30}}}},
			})
			m.globalStats.put(before)
			require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(before)...))
			snapshot := before.Clone()
			checkMemory := func() {
				require.Same(t, before, m.globalStats.get(globalStatsTestKey))
				require.Equal(t, snapshot, before)
				require.Equal(t, commonpb.SegmentState_Growing, m.Segments.GetSegment(2).GetState())
			}
			kv.beforeWrite = checkMemory
			kv.afterWrite = func(map[string]string) error { checkMemory(); return nil }
			if lostAck {
				kv.failAfter = 1
			} else {
				kv.failBefore = 1
			}
			publish := func() error {
				return m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(2, commonpb.SegmentState_Flushed), mustFlushGlobalOp(t, globalStatsFlush(2)))
			}
			require.ErrorIs(t, publish(), merr.ErrServiceUnavailable)
			checkMemory()
			require.NoError(t, publish())
			next := m.globalStats.get(globalStatsTestKey)
			require.NotSame(t, before, next)
			require.Equal(t, before.Version+1, next.Version)
			require.Equal(t, snapshot, before)
			require.Equal(t, []int64{10, 20}, next.Partitions[0].DiffFiles())
			require.Same(t, &before.Partitions[1].Diffs[model.GlobalStatsSegment][3].FileIDs[0], &next.Partitions[1].Diffs[model.GlobalStatsSegment][3].FileIDs[0], "untouched partition shares its immutable diffs")
			require.Same(t, &before.Partitions[0].Diffs[model.GlobalStatsSegment][1].FileIDs[0], &next.Partitions[0].Diffs[model.GlobalStatsSegment][1].FileIDs[0], "old file IDs are not deep copied")
			require.NotContains(t, before.Partitions[0].Diffs[model.GlobalStatsSegment], int64(2))
			globalKeys := 0
			for key := range kv.attempts[len(kv.attempts)-1] {
				if strings.Contains(key, "/global-stats/") {
					globalKeys++
					require.True(t, strings.HasSuffix(key, "/segment:2") || strings.HasSuffix(key, "/merged:2") || strings.HasSuffix(key, "/version"), key)
				}
			}
			require.Equal(t, 3, globalKeys, "producer writes only its owner, coverage marker and version")
			recovered := newGlobalStatsTestMeta(t, ctx, kv)
			require.Equal(t, next, recovered.globalStats.get(globalStatsTestKey))
			require.True(t, recovered.globalStats.isMerged(next, 1))
			require.True(t, recovered.globalStats.isMerged(next, 2))
		})
	}
}

func TestGlobalStatsCompactionMutatesOnlySelectedOwnerKVs(t *testing.T) {
	for _, drop := range []bool{false, true} {
		for _, lostAck := range []bool{false, true} {
			t.Run(fmt.Sprintf("drop_%t_lost_ack_%t", drop, lostAck), func(t *testing.T) {
				ctx := t.Context()
				kv := newGlobalStatsTestKV()
				m := newGlobalStatsTestMeta(t, ctx, kv)
				before := &model.GlobalStatsInfo{
					Key: globalStatsTestKey, Format: "map", Version: 1, Main: 100,
					Partitions: []model.GlobalStatsPartition{
						{PartitionID: 20, Main: 101, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {2: {FileIDs: []int64{20}}}, model.GlobalStatsCompaction: {1: {FileIDs: []int64{10}}}}},
						{PartitionID: 30, Main: 102, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {3: {FileIDs: []int64{30}}}, model.GlobalStatsCompaction: {1: {FileIDs: []int64{11}}}}},
					},
				}
				update := &model.GlobalStatsCompactionUpdate{
					Key: globalStatsTestKey, OperationID: 10, InputMain: 100, OutputMain: 200,
					Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputMain: 101, InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{10}}}, OutputMain: 201}},
				}
				if drop {
					before.DroppedPartitions = []int64{20}
					update.InputDroppedPartitions = []int64{20}
					update.Partitions[0].InputDiffs = []model.GlobalStatsDiff{{FileIDs: []int64{10, 20}}}
					update.Partitions[0].OutputMain = 0
				}
				m.globalStats.put(before)
				require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(before)...))
				snapshot := before.Clone()
				checkMemory := func() {
					require.Same(t, before, m.globalStats.get(globalStatsTestKey))
					require.Equal(t, snapshot, before)
				}
				kv.beforeWrite = checkMemory
				kv.afterWrite = func(map[string]string) error { checkMemory(); return nil }
				if lostAck {
					kv.failAfter = 1
				} else {
					kv.failBefore = 1
				}
				_, _, err := m.ApplyGlobalStatsCompaction(ctx, update)
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				checkMemory()
				_, _, err = m.ApplyGlobalStatsCompaction(ctx, update)
				require.NoError(t, err)
				kv.afterWrite = nil
				next := m.globalStats.get(globalStatsTestKey)
				require.Equal(t, snapshot, before)
				retained := next.Partitions[len(next.Partitions)-1]
				require.Same(t, &before.Partitions[1].Diffs[model.GlobalStatsSegment][3].FileIDs[0], &retained.Diffs[model.GlobalStatsSegment][3].FileIDs[0])
				keys, values, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
				require.NoError(t, err)
				for i, key := range keys {
					if strings.HasSuffix(key, "/compaction:1") {
						require.JSONEq(t, `{"dmlTs":0,"partitions":{"30":[11]}}`, values[i], "retain the selected owner's other partition")
					}
				}
				persisted, err := metastore.ListGlobalStats(ctx, m.Catalog)
				require.NoError(t, err)
				require.Equal(t, next, persisted[0])
				final := &model.GlobalStatsCompactionUpdate{
					Key: globalStatsTestKey, OperationID: 11, InputMain: 200, OutputMain: 300,
					Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 30, InputMain: 102, InputDiffs: []model.GlobalStatsDiff{{FileIDs: []int64{11}}}, OutputMain: 302}},
				}
				_, _, err = m.ApplyGlobalStatsCompaction(ctx, final)
				require.NoError(t, err)
				keys, _, err = kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
				require.NoError(t, err)
				require.False(t, slices.ContainsFunc(keys, func(key string) bool { return strings.HasSuffix(key, "/compaction:1") }))
				require.True(t, slices.ContainsFunc(keys, func(key string) bool { return strings.HasSuffix(key, "/segment:3") }), "unselected owner survives both rounds")
				require.Equal(t, !drop, slices.ContainsFunc(keys, func(key string) bool { return strings.HasSuffix(key, "/segment:2") }), "only dropping the partition discards its unmerged diff")
			})
		}
	}
}

func TestGlobalStatsCatalogResourceActions(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	info := &model.GlobalStatsInfo{
		Key: globalStatsTestKey, Format: "map", Version: 1,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 20, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{10}}}}}},
	}
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(info)...))
	keys, values, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
	require.NoError(t, err)
	var baseKey, baseValue string
	for i, key := range keys {
		if strings.HasSuffix(key, "/info") {
			baseKey, baseValue = key, values[i]
		}
	}
	owner1 := metastore.GlobalStatsOwner{Key: info.Key, Type: model.GlobalStatsSegment, OwnerID: 1}
	owner2 := metastore.GlobalStatsOwner{Key: info.Key, Type: model.GlobalStatsCompaction, OwnerID: 2}
	ref := model.GlobalStatsRef{Key: info.Key, Version: 2}
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveGlobalStatsDiff(owner2, map[int64][]int64{20: {20}}, 0), metastore.SaveGlobalStatsVersion(ref)))
	require.Len(t, kv.attempts[len(kv.attempts)-1], 2, "diff publication writes only owner and version")
	storedBase, err := kv.Load(ctx, baseKey)
	require.NoError(t, err)
	require.Equal(t, baseValue, storedBase)

	ref.Version++
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveGlobalStatsDroppedPartitions(info.Key, []int64{20}), metastore.SaveGlobalStatsVersion(ref)))
	require.Len(t, kv.attempts[len(kv.attempts)-1], 2, "drop writes only the dropped partitions and version")
	loaded, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Equal(t, []int64{20}, loaded[0].DroppedPartitions)
	require.Equal(t, []int64{10, 20}, loaded[0].Partitions[0].DiffFiles())

	info.Main, info.Partitions = 100, nil
	ref.Version++
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveGlobalStatsInfo(info), metastore.SaveGlobalStatsDroppedPartitions(info.Key, []int64{}),
		metastore.DropGlobalStatsDiff(owner1), metastore.DropGlobalStatsDiff(owner2), metastore.SaveGlobalStatsVersion(ref)))
	require.Len(t, kv.attempts[len(kv.attempts)-1], 3, "consolidation overwrites base, dropped partitions and version")
	keys, _, err = kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
	require.NoError(t, err)
	require.Len(t, keys, 3, "explicit Delete actions removed both owner keys")
	loaded, err = metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.EqualValues(t, 100, loaded[0].Main)
	require.Equal(t, ref.Version, loaded[0].Version)
	require.Empty(t, loaded[0].DroppedPartitions, "an empty list clears the dropped partitions")
	require.Empty(t, loaded[0].Partitions)
}

func TestGlobalStatsCompactionAcceptsOnlyChangedFields(t *testing.T) {
	for _, scenario := range []string{"unchanged", "computed_zero", "one_field", "unknown_field", "already_covered"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv, 101)
			seedGlobalStatsSegment(t, m, 1)
			flush := globalStatsFlush(1)
			second := flush.Deltas[0]
			second.FieldID = 101
			flush.Deltas = append(flush.Deltas, second)
			require.NoError(t, m.UpdateSegmentsInfo(ctx, UpdateStatusOperator(1, commonpb.SegmentState_Flushed), mustFlushGlobalOp(t, flush)))
			key := globalStatsTestKey
			key.FieldID = 101
			before := m.globalStats.get(key)
			unchanged := m.globalStats.get(globalStatsTestKey)
			task := &datapb.CompactionTask{
				Type: datapb.CompactionType_SortCompaction, PlanID: 9, CollectionID: 10, PartitionID: 20,
				Channel: key.VChannel, InputSegments: []int64{1}, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2, End: 3},
				Schema: GlobalStatsTestSchema(100, 101),
			}
			result := &datapb.CompactionPlanResult{PlanID: 9, Segments: []*datapb.CompactionSegment{{SegmentID: 2, NumOfRows: 1}}}
			if scenario != "unchanged" {
				field := int64(101)
				if scenario == "unknown_field" {
					field = 102
				}
				delta := &datapb.GlobalStatsDelta{FieldId: field, TargetGlobalIds: []int64{1}, Format: "map"}
				if scenario == "already_covered" {
					delta.MergedInputSegmentIds = []int64{1}
				}
				if scenario != "computed_zero" {
					delta.FileIds = []int64{99}
				}
				result.GlobalStats = []*datapb.GlobalStatsDelta{delta}
			}
			// Workers report each targeted field even when its net diff is empty.
			for _, id := range []int64{100, 101} {
				if !slices.ContainsFunc(result.GlobalStats, func(d *datapb.GlobalStatsDelta) bool { return d.FieldId == id }) {
					result.GlobalStats = append(result.GlobalStats, &datapb.GlobalStatsDelta{FieldId: id, Format: "map", TargetGlobalIds: []int64{1}})
				}
			}
			kv.attempts = nil
			_, err := m.CompleteCompactionMutation(ctx, task, result)
			if scenario == "already_covered" {
				require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
				require.Empty(t, kv.attempts)
				require.Same(t, before, m.globalStats.get(key))
				return
			}
			if scenario == "unknown_field" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Empty(t, kv.attempts)
				return
			}
			require.NoError(t, err)
			require.Len(t, kv.attempts, 1, "input, output and their coverage commit together, including a typed zero")
			require.Equal(t, unchanged.Partitions, m.globalStats.get(globalStatsTestKey).Partitions)
			require.Equal(t, before.Version+1, m.globalStats.get(key).Version)
			if scenario == "one_field" {
				require.Equal(t, []int64{10, 99}, m.globalStats.get(key).Partitions[0].DiffFiles())
			} else {
				require.Equal(t, before.Partitions, m.globalStats.get(key).Partitions)
			}
			recovered := newGlobalStatsTestMeta(t, ctx, kv, 101)
			require.Equal(t, commonpb.SegmentState_Dropped, recovered.Segments.GetSegment(1).GetState())
			require.Equal(t, commonpb.SegmentState_Flushed, recovered.Segments.GetSegment(2).GetState())
			require.Equal(t, m.globalStats.get(key), recovered.globalStats.get(key))
			require.Equal(t, m.globalStats.get(globalStatsTestKey), recovered.globalStats.get(globalStatsTestKey))
			for _, field := range []model.GlobalStatsKey{key, globalStatsTestKey} {
				require.Equal(t, typeutil.NewUniqueSet(2), recovered.globalStats.coverage(field))
			}
		})
	}
}

func TestGlobalStatsDiffOwnerNamespacesAndReplay(t *testing.T) {
	ctx := t.Context()
	m := newGlobalStatsTestMeta(t, ctx, newGlobalStatsTestKV())
	flush := globalStatsFlush(7)
	infos, actions, err := m.globalStats.prepare(flush)
	require.NoError(t, err)
	require.NoError(t, m.Catalog.Update(ctx, actions...))
	first := infos[0]
	m.globalStats.publish(infos, actions)

	compaction := &model.GlobalStatsUpdate{
		Kind: model.GlobalStatsCompaction, OperationID: 7,
		CollectionID: flush.CollectionID, VChannel: flush.VChannel, InputSegmentIDs: []int64{31},
		Deltas: []model.GlobalStatsDelta{{FieldID: globalStatsTestKey.FieldID, Format: "map", PartitionID: 20, FileIDs: []int64{80, 81}}},
	}
	infos, actions, err = m.globalStats.prepare(compaction)
	require.NoError(t, err)
	require.NoError(t, m.Catalog.Update(ctx, actions...))
	second := infos[0]
	m.globalStats.publish(infos, actions)
	require.NotContains(t, first.Partitions[0].Diffs, model.GlobalStatsCompaction)
	require.Equal(t, []int64{70}, second.Partitions[0].Diffs[model.GlobalStatsSegment][7].FileIDs)
	require.Equal(t, []int64{80, 81}, second.Partitions[0].Diffs[model.GlobalStatsCompaction][7].FileIDs)

	compaction.Deltas[0].FileIDs = []int64{999}
	infos, actions, err = m.globalStats.prepare(compaction)
	require.NoError(t, err)
	require.Empty(t, infos)
	require.Empty(t, actions)
	recovered, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Equal(t, typeutil.NewUniqueSet(7), recovered[0].MergedSegments)
	want := second.Clone()
	want.MergedSegments = m.globalStats.coverage(second.Key)
	require.Equal(t, want, recovered[0])
	require.Equal(t, second.IntoProto(), recovered[0].IntoProto())

	// The same owner KV keeps its original partition if another partition is adopted.
	current := second.Clone()
	current.TruncateTT = 20
	compaction.Deltas[0].PartitionID = 30
	next, action, err := appendGlobalStatsDiffs(current, compaction, compaction.Deltas)
	require.NoError(t, err)
	encoded, err := metastore.GlobalStatsType.Marshal(action.Entry)
	require.NoError(t, err)
	require.JSONEq(t, `{"dmlTs":0,"partitions":{"20":[80,81],"30":[999]}}`, string(encoded))
	require.Zero(t, next.Partitions[1].Diffs[model.GlobalStatsCompaction][7].DmlTs)
}

func TestGlobalStatsCatalogInstancePrefix(t *testing.T) {
	ctx := t.Context()
	catalog := datacoord.NewCatalog(NewMetaMemoryKV(), "")
	a := &model.GlobalStatsInfo{Key: globalStatsTestKey, Format: "map", Version: 1, Partitions: []model.GlobalStatsPartition{
		{PartitionID: 20, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {42: {DmlTs: 101, FileIDs: []int64{10}}}}},
	}}
	b := a.Clone()
	b.Key.GlobalID = 10
	for _, info := range []*model.GlobalStatsInfo{a, b} {
		require.NoError(t, catalog.Update(ctx, GlobalStatsSnapshotActions(info)...))
	}
	coordinate := metastore.GlobalStatsType.Coordinate(metastore.SaveGlobalStatsInfo(a).Entry)
	prefix := coordinate[:len(coordinate)-1]
	columns, err := catalog.List(ctx, metastore.GlobalStatsType, prefix, metastore.ListOptions{})
	require.NoError(t, err)
	require.Len(t, columns.Values, 4)
	require.NoError(t, catalog.Update(ctx, metastore.UpdateAction{Type: metastore.ActionDelete, Entry: metastore.Subtree{Type: metastore.GlobalStatsType, Coordinate: prefix}}))
	remaining, err := metastore.ListGlobalStats(ctx, catalog)
	require.NoError(t, err)
	require.Equal(t, []*model.GlobalStatsInfo{b}, remaining)
}
