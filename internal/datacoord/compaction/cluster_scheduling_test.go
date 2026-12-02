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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestRequiredSortSweepFillsCapacityAfterLostNotifications(t *testing.T) {
	s := &CompactionTriggerManagerSuite{}
	s.SetT(t)
	s.SetupTest()
	previous := Params.DataCoordCfg.EnableAutoCompaction.SwapTempValue("false")
	defer Params.DataCoordCfg.EnableAutoCompaction.SwapTempValue(previous)
	previous = Params.DataCoordCfg.EnableSortCompaction.SwapTempValue("true")
	defer Params.DataCoordCfg.EnableSortCompaction.SwapTempValue(previous)
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ids := []int64{900, 901, 902, 903, 904}
	for _, id := range ids {
		segment := policy.GenTestSegmentInfo(s.testLabel, id, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed)
		segment.IsInvisible, segment.NumOfRows = true, 10
		require.NoError(t, m.AddSegment(t.Context(), segment))
	}
	group := meta.NewTestGroup()
	group.CollectionID, group.NewSegmentIDs, group.SupersededSegmentIDs = s.testLabel.CollectionID, ids, nil
	require.NoError(t, m.AddSegmentChangeGroup(t.Context(), group))
	s.handler.(*meta.NMockHandler).EXPECT().GetCollection(mock.Anything, s.testLabel.CollectionID).Return(&meta.CollectionInfo{ID: s.testLabel.CollectionID, Schema: &schemapb.CollectionSchema{}}, nil)
	mngr := NewCompactionTriggerManager(meta.NewMockAllocator(t), s.handler, s.inspector, m, nil, nil, nil, nil, s.versionManager)
	s.triggerManager = mngr
	s.setIndexMeta(&index.IndexMeta{Indexes: make(map[UniqueID]map[UniqueID]*model.Index)})
	active := map[int64]ctask.CompactionTask{}
	attempts := []int64{}
	free := 2
	s.inspector.EXPECT().isFull().RunAndReturn(func() bool { return len(active) >= free })
	s.inspector.EXPECT().getCompactionTasksNum(mock.Anything).RunAndReturn(func(filters ...compactionTaskFilter) int {
		n := 0
		for _, job := range active {
			if filters[0](job) {
				n++
			}
		}
		return n
	})
	s.inspector.EXPECT().EnqueueCompaction(mock.Anything).RunAndReturn(func(p *datapb.CompactionTask) error {
		id := p.GetInputSegments()[0]
		attempts = append(attempts, id)
		if len(attempts) == 1 {
			return errors.New("injected admission failure")
		}
		require.NotContains(t, active, id)
		job := &ctask.MixCompactionTask{}
		job.SetTask(p)
		active[id] = job
		return nil
	})
	// Only the periodic sweep is delivered. It fills both available slots
	// even when the first submission fails and normal automatic work is off.
	mngr.handleTicker(t.Context(), SingleTicker)
	require.Equal(t, []int64{900, 901, 902}, attempts)
	mngr.handleTicker(t.Context(), SingleTicker)
	require.Len(t, attempts, 3)
	free = 4
	mngr.handleTicker(t.Context(), SingleTicker)
	require.Equal(t, []int64{900, 901, 902, 900, 903}, attempts)
	// After a restart, an empty inspector can drain one dependency even when
	// unrelated tasks have exhausted all ordinary slots.
	active = map[int64]ctask.CompactionTask{}
	free = 0
	mngr.handleTicker(t.Context(), SingleTicker)
	require.Len(t, active, 1)
	mngr.handleTicker(t.Context(), SingleTicker)
	require.Len(t, attempts, 6)
}

func TestHeavyDeletesGetTurnBetweenExclusiveProducers(t *testing.T) {
	s := &CompactionPlanHandlerSuite{}
	s.SetT(t)
	s.SetupTest()
	ins := s.handler
	mt := ctask.NewMockCompactionMeta(t)
	mt.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(nil)
	owner := &publishedClusterOwners{mt, []meta.ClusterCompactionOwner{{PlanID: 500, PartitionID: 1, Channel: "ch"}}}
	ins.meta = owner
	ins.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything)
	old := time.Now().Add(-2 * time.Minute).Truncate(time.Millisecond)
	enqueue := func(id, part int64, kind datapb.CompactionType, born time.Time) {
		p := queuedClusterPlan(id, part)
		clearClusterMode(p, kind)
		p.CreateTs = tsoutil.ComposeTSByTime(born)
		job, err := ins.newCompactionTask(p)
		require.NoError(t, err)
		require.NoError(t, ins.queueTasks.enqueue(job, true))
	}
	// Earlier deletes arrive during the first exclusive generation. Each
	// scheduler tick also receives a new producer and more delete work.
	for i := int64(0); i < 12; i++ {
		enqueue(1000+i, 1, datapb.CompactionType_Level0DeleteCompaction, old.Add(time.Duration(i)*time.Millisecond))
		enqueue(10+i, 20+i, datapb.CompactionType_ClusteringCompaction, old.Add(time.Second+time.Duration(i)*time.Millisecond))
		require.Empty(t, ins.schedule())
	}
	owner.owners = nil
	selected := ins.schedule()
	require.Len(t, selected, 12)
	for _, job := range selected {
		require.Equal(t, datapb.CompactionType_Level0DeleteCompaction, job.GetTaskProto().GetType())
		delete(ins.executingTasks, job.GetTaskID())
	}
	// Continued heavy deletes after the turn also respect older producers.
	enqueue(5, 1, datapb.CompactionType_Level0DeleteCompaction, time.Now())
	selected = ins.schedule()
	require.Len(t, selected, 12)
	for _, job := range selected {
		require.True(t, clusterProducer(job.GetTaskProto()))
	}
}
