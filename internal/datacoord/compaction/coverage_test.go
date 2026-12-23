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

package compaction

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/compaction/coverage"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestFreezeCoverage(t *testing.T) {
	paramtable.Init()
	job := &datapb.CompactionTask{Type: datapb.CompactionType_MixCompaction, PartitionID: 1, InputSegments: []int64{1, 2}}
	require.False(t, needsCoverage(job, nil))
	snap := coverageSnapshot{
		materialized: 200, bases: map[int64]map[int64]uint64{1: {1: 100, 2: 210}},
		files: []coverage.File{{ID: 5, Partition: common.AllPartitionsID, First: 150, Last: 250}, {ID: 4, Partition: 1, First: 200, Last: 200}, {ID: 6, Partition: 2, First: 120, Last: 140}},
	}
	require.NoError(t, snap.freeze(job))
	require.Equal(t, []int64{4, 5}, job.Coverage.L0Ids)
	require.NotEmpty(t, job.Coverage.Token)
	require.Equal(t, []int64{1, 2}, job.InputSegments)
	job.InputSegments = []int64{3}
	require.Error(t, snap.freeze(job))
	job.Type = datapb.CompactionType_Level0DeleteCompaction
	job.PartitionID = common.AllPartitionsID
	require.NoError(t, snap.freeze(job))
	require.EqualValues(t, 1, job.PartitionID)
	require.Equal(t, []int64{4, 5}, job.InputSegments)
	require.Equal(t, map[int64]uint64{1: 100}, job.Coverage.Starts)
	snap.files[0].First = 0
	require.Error(t, snap.freeze(job))
}

func TestCoverageReservationAndRetirement(t *testing.T) {
	ctx := t.Context()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	tasks, err := ctask.NewCompactionTaskMeta(ctx, m.Catalog)
	require.NoError(t, err)
	c := &Inspector{meta: m, compactionTaskMeta: tasks}
	const ch = "p1_100v0"
	snap := coverageSnapshot{
		materialized: 200, frontier: 150, bases: map[int64]map[int64]uint64{2: {10: 150}},
		files: []coverage.File{{ID: 1, Partition: 1, First: 110, Last: 150}, {ID: 2, Partition: 1, First: 120, Last: 151}, {ID: 3, Partition: 1, First: 180, Last: 201}},
	}
	for _, f := range snap.files {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: f.ID, CollectionID: 100, PartitionID: 1, InsertChannel: ch, Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, StartPosition: &msgpb.MsgPosition{Timestamp: f.First}, DmlPosition: &msgpb.MsgPosition{Timestamp: f.Last}})))
	}
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 10, CollectionID: 100, PartitionID: 2, InsertChannel: ch, Level: datapb.SegmentLevel_L1, State: commonpb.SegmentState_Flushed, TransformStartAfterTimetick: 150})))
	m.DataViewManager, err = dataview.RecoverManager(ctx, m.Catalog, func(context.Context, int64) (bool, error) { return true, nil }, nil, nil, nil, dataview.WithRewriteProjector(tasks.RewriteBounds))
	require.NoError(t, err)
	_, err = m.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 100, VChannels: []string{ch}, TransformStarts: map[string]uint64{ch: 150}})
	require.NoError(t, err)
	job := &datapb.CompactionTask{PlanID: 30, TriggerID: 20, CollectionID: 100, Channel: ch, Type: datapb.CompactionType_MixCompaction, InputSegments: []int64{10}, Coverage: &datapb.CompactionCoverage{Starts: map[int64]uint64{10: 100}}}
	require.Error(t, c.saveWithReservation(ctx, job))
	require.False(t, tasks.HasReservations(ch))
	job.Coverage.Starts[10] = 150
	require.NoError(t, c.saveWithReservation(ctx, job))
	require.True(t, tasks.HasReservations(ch))
	reader := &datapb.CompactionTask{PlanID: 31, TriggerID: 21, CollectionID: 100, Channel: ch, Type: datapb.CompactionType_Level0DeleteCompaction, Coverage: &datapb.CompactionCoverage{L0Ids: []int64{1}}}
	require.NoError(t, c.saveWithReservation(ctx, reader))
	recovered, err := ctask.NewCompactionTaskMeta(ctx, m.Catalog)
	require.NoError(t, err)
	require.True(t, recovered.PinsL0(1))
	apply := func() { t.Helper(); require.NoError(t, c.applyCoverage(ctx, m, 100, ch, &snap)) }
	apply()
	require.EqualValues(t, 200, m.GetSegment(ctx, 10).GetTransformStartAfterTimetick())
	require.NotNil(t, m.GetHealthySegment(ctx, 1))
	require.NoError(t, tasks.DropCompactionTask(ctx, reader))
	m.SetSegmentsCompacting(ctx, []int64{1}, true)
	apply()
	require.NotNil(t, m.GetHealthySegment(ctx, 1))
	m.SetSegmentsCompacting(ctx, []int64{1}, false)
	apply()
	require.Nil(t, m.GetHealthySegment(ctx, 1))
	require.NotNil(t, m.GetHealthySegment(ctx, 2))
	snap.frontier = 250
	apply()
	require.Nil(t, m.GetHealthySegment(ctx, 2))
	require.NotNil(t, m.GetHealthySegment(ctx, 3))
}
