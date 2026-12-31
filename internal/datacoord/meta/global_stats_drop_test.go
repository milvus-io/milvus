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
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore"
	rootcatalog "github.com/milvus-io/milvus/internal/metastore/kv/rootcoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
)

func TestGlobalStatsDropDuringConsolidation(t *testing.T) {
	for _, dropFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "drop-first", false: "publish-first"}[dropFirst], func(t *testing.T) {
			ctx := context.Background()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv)
			m.MetaStore.PutCollection(&CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20}})
			seedGlobalStatsSegment(t, m, 1)
			_, _, err := flushGlobalStats(ctx, m, 1)
			require.NoError(t, err)
			// Keep the actual borrowed descriptors across append, drop and consolidation.
			var checkSnapshots []func()
			capture := func() {
				candidates := m.GlobalStatsCompactionCandidates()
				require.Len(t, candidates, 1)
				borrowed := candidates[0]
				wire := borrowed.IntoProto()
				expected := borrowed.Clone()
				checkSnapshots = append(checkSnapshots, func() {
					require.Equal(t, expected, borrowed)
					require.Equal(t, expected.IntoProto(), wire)
				})
			}
			capture()
			before := m.globalStatsSnapshotForTest(globalStatsTestKey)
			task := &model.GlobalStatsCompactionUpdate{OperationID: 99, Key: globalStatsTestKey, OutputMain: int64(2691720277), Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: slices.Collect(before.Partitions[0].Diffs.Resources()), OutputMain: int64(3374375163)}}}
			// Appended after task capture: it must survive publication, but not query aggregation after drop.
			seedGlobalStatsSegment(t, m, 2)
			_, _, err = flushGlobalStats(ctx, m, 2)
			require.NoError(t, err)
			seedGlobalStatsSegment(t, m, 3)
			drop := func() {
				beforeDrop := m.globalStats.get(globalStatsTestKey)
				if len(beforeDrop.Partitions) > 0 {
					capture()
				}
				require.NoError(t, m.DropPartitionSegmentsInChannel(ctx, globalStatsTestKey.VChannel, []int64{20}))
				require.NoError(t, m.CommitPartitionDrop(ctx, &model.Partition{CollectionID: 10, PartitionID: 20, State: etcdpb.PartitionState_PartitionDropping}, nil))
				if len(beforeDrop.Partitions) > 0 {
					afterDrop := m.globalStats.get(globalStatsTestKey)
					require.Same(t, &beforeDrop.Partitions[0], &afterDrop.Partitions[0], "drop shares immutable partition resources")
				}
				m.MetaStore.PutCollection(&CollectionInfo{ID: 10, Partitions: []int64{21}})
			}
			if dropFirst {
				drop()
			}
			_, applied, err := m.ApplyGlobalStatsCompaction(ctx, task)
			require.NoError(t, err)
			require.True(t, applied)
			if !dropFirst {
				drop()
			}
			capture()
			current := m.globalStatsSnapshotForTest(globalStatsTestKey)
			require.Equal(t, int64(2691720277), current.Main)
			require.Equal(t, []int64{20}, current.DroppedPartitions)
			require.Equal(t, int64(3374375163), current.Partitions[0].Main)
			require.Equal(t, []int64{int64(20)}, current.Partitions[0].DiffFiles())
			require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(ctx, 1).State)
			drop()
			require.Equal(t, current, m.globalStatsSnapshotForTest(globalStatsTestKey))
			// RootCoord can remove the partition before the stats queue drains.
			m.MetaStore.PutCollection(&CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated})
			_, _, err = m.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{OperationID: 100, Key: globalStatsTestKey, InputMain: current.Main, InputDroppedPartitions: []int64{20}, OutputMain: int64(2855595176), Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputMain: int64(3374375163), InputDiffs: slices.Collect(current.Partitions[0].Diffs.Resources())}}})
			require.NoError(t, err)
			after := m.globalStatsSnapshotForTest(globalStatsTestKey)
			require.Empty(t, after.Partitions)
			require.Empty(t, after.DroppedPartitions)
			require.EqualValues(t, 5, after.Version)
			// Empty partition resources are omitted from the persisted base.
			after.Partitions = nil
			m = newGlobalStatsTestMeta(t, ctx, kv)
			drop()
			require.Equal(t, after, m.globalStatsSnapshotForTest(globalStatsTestKey))
			_, applied, err = m.ApplyGlobalStatsCompaction(ctx, task)
			require.NoError(t, err)
			require.False(t, applied)
			// A frozen compaction also cannot recreate it after the queue was drained.
			late := globalStatsFlush(1)
			late.Kind, late.OperationID = model.GlobalStatsCompaction, 901
			late.InputSegmentIDs, late.OutputSegmentIDs = []int64{1}, nil
			require.NoError(t, m.commitWithGlobalStatsLocked(m.Ctx, late, nil, nil))
			require.Equal(t, after, m.globalStatsSnapshotForTest(globalStatsTestKey))
			for _, check := range checkSnapshots {
				check()
			}
		})
	}
}

func TestGlobalStatsDropAtomicRecovery(t *testing.T) {
	for _, phase := range []string{"before-commit", "lost-ack", "complete"} {
		t.Run(phase, func(t *testing.T) {
			ctx := t.Context()
			kv := newGlobalStatsTestKV()
			m := newGlobalStatsTestMeta(t, ctx, kv, 200)
			seedGlobalStatsSegment(t, m, 1)
			_, _, err := m.updateSegmentsInfoWithStats(ctx, twoFieldGlobalStatsFlush(1), nil, UpdateStatusOperator(1, commonpb.SegmentState_Flushed))
			require.NoError(t, err)
			// Another channel is included by the root partition commit, too.
			other := m.globalStatsSnapshotForTest(globalStatsTestKey)
			other.Key.VChannel = "other-channel"
			require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(other)...))
			m.globalStats.put(other)
			require.NoError(t, m.DropPartitionSegmentsInChannel(ctx, globalStatsTestKey.VChannel, []int64{20}))
			kv.attempts = nil
			if phase == "before-commit" {
				kv.failBefore = 1
			}
			if phase == "lost-ack" {
				kv.failAfter = 1
			}
			partition := &model.Partition{CollectionID: 10, PartitionID: 20, State: etcdpb.PartitionState_PartitionDropping}
			err = m.CommitPartitionDrop(ctx, partition, nil)
			if phase == "complete" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Len(t, kv.attempts, 1)
			require.Len(t, kv.attempts[0], 7, "three dropped-partition lists with their versions and the root partition marker")
			persisted, err := metastore.ListGlobalStats(ctx, m.Catalog)
			require.NoError(t, err)
			value, markerErr := kv.Load(ctx, rootcatalog.BuildPartitionKey(10, 20))
			for _, info := range persisted {
				if phase == "before-commit" {
					require.Empty(t, info.DroppedPartitions)
					require.Error(t, markerErr)
				} else {
					require.Equal(t, []int64{20}, info.DroppedPartitions)
					require.NoError(t, markerErr)
					var marker etcdpb.PartitionInfo
					require.NoError(t, proto.Unmarshal([]byte(value), &marker))
					require.Equal(t, partition.State, marker.State)
				}
			}
			// Same-process retry must finish memory publication after a lost ACK.
			require.NoError(t, m.CommitPartitionDrop(ctx, partition, nil))
			m.MetaStore.PutCollection(&CollectionInfo{ID: 10, Partitions: []int64{21}})
			for info := range m.globalStats.all() {
				require.Equal(t, []int64{20}, info.DroppedPartitions)
			}
			recovered := newGlobalStatsTestMeta(t, ctx, kv, 200)
			for info := range m.globalStats.all() {
				key := info.Key
				require.Equal(t, info, recovered.globalStats.get(key))
			}
		})
	}
}

func TestGlobalStatsRecoveryCalibratesDroppedPartitionsFromMainAndDiffs(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	info := &model.GlobalStatsInfo{
		Key: globalStatsTestKey, Format: "map", Version: 1, Main: 100,
		DroppedPartitions: []int64{20}, Partitions: []model.GlobalStatsPartition{
			{PartitionID: 20, Main: 101},
			{PartitionID: 21, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{102}}}}},
		},
	}
	require.NoError(t, m.Catalog.Update(ctx, GlobalStatsSnapshotActions(info)...))
	m.globalStats.put(info)
	m.MetaStore.PutCollection(&CollectionInfo{ID: 10, Partitions: []int64{20}})
	require.NoError(t, m.reconcileGlobalStatsDroppedPartitions(ctx))
	current := m.globalStats.get(info.Key)
	require.Equal(t, []int64{21}, current.DroppedPartitions)
	require.EqualValues(t, 2, current.Version)
	require.Equal(t, info.Partitions, current.Partitions, "calibration queues dropped partitions without removing their resources")
	require.Same(t, &info.Partitions[0], &current.Partitions[0], "calibration shares immutable partition resources")
	require.Equal(t, []int64{20}, info.DroppedPartitions, "previous snapshots stay immutable")
	before := len(kv.attempts)
	require.NoError(t, m.reconcileGlobalStatsDroppedPartitions(ctx))
	require.Len(t, kv.attempts, before)
	persisted, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Equal(t, current, persisted[0])
}

func TestGlobalStatsDropPartitionWithOnlyDiffs(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	seedGlobalStatsSegment(t, m, 1)
	_, _, err := flushGlobalStats(ctx, m, 1)
	require.NoError(t, err)
	partition := &model.Partition{CollectionID: 10, PartitionID: 20, State: etcdpb.PartitionState_PartitionDropping}
	require.NoError(t, m.CommitPartitionDrop(ctx, partition, func() {
		m.MetaStore.PutCollection(&CollectionInfo{ID: 10, Partitions: []int64{21}, DroppingPartitions: []int64{20}})
	}))
	m = newGlobalStatsTestMeta(t, ctx, kv)
	info := m.globalStats.get(globalStatsTestKey)
	require.Equal(t, []int64{20}, info.DroppedPartitions)
	require.Zero(t, info.Partitions[0].Main)
	_, _, err = m.ApplyGlobalStatsCompaction(ctx, &model.GlobalStatsCompactionUpdate{
		Key: globalStatsTestKey, OperationID: 100, OutputMain: 101, InputDroppedPartitions: []int64{20},
		Partitions: []model.GlobalStatsCompactionPartition{{PartitionID: 20, InputDiffs: slices.Collect(info.Partitions[0].Diffs.Resources())}},
	})
	require.NoError(t, err)
	m = newGlobalStatsTestMeta(t, ctx, kv)
	require.Empty(t, m.globalStats.get(globalStatsTestKey).Partitions)
	require.Empty(t, m.globalStats.get(globalStatsTestKey).DroppedPartitions)
	require.EqualValues(t, 3, m.globalStats.get(globalStatsTestKey).Version)
	// A pending flush cannot recreate this partition after its queue entry drains.
	seedGlobalStatsSegment(t, m, 2)
	_, _, err = flushGlobalStats(ctx, m, 2)
	require.NoError(t, err)
	require.Empty(t, m.globalStats.get(globalStatsTestKey).Partitions)
}

func TestGlobalStatsRecoveryRemovesStaleDropAfterConsolidation(t *testing.T) {
	ctx := t.Context()
	kv := newGlobalStatsTestKV()
	m := newGlobalStatsTestMeta(t, ctx, kv)
	info := &model.GlobalStatsInfo{
		Key: globalStatsTestKey, Format: "map", Version: 3, Main: 100,
		Partitions: []model.GlobalStatsPartition{{PartitionID: 21, Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {2: {FileIDs: []int64{20}}}}}},
	}
	require.NoError(t, m.Catalog.Update(ctx, append(GlobalStatsSnapshotActions(info),
		metastore.SavePartition(&model.Partition{CollectionID: 10, PartitionID: 21, State: etcdpb.PartitionState_PartitionDropping}))...))
	keys, _, err := kv.LoadWithPrefix(ctx, "datacoord-meta/global-stats/instances/")
	require.NoError(t, err)
	idx := slices.IndexFunc(keys, func(key string) bool { return strings.HasSuffix(key, "/dropped_partitions") })
	require.NotEqual(t, -1, idx, "missing dropped_partitions column")
	// An older list of dropped partitions reintroduced the already drained 20.
	require.NoError(t, kv.Save(ctx, keys[idx], "[20,21]"))
	recovered := newGlobalStatsTestMeta(t, ctx, kv)
	current := recovered.globalStats.get(globalStatsTestKey)
	require.Equal(t, []int64{21}, current.DroppedPartitions)
	require.EqualValues(t, 4, current.Version)
	require.NoError(t, current.Validate())
	persisted, err := metastore.ListGlobalStats(ctx, m.Catalog)
	require.NoError(t, err)
	require.Equal(t, current, persisted[0])
}
