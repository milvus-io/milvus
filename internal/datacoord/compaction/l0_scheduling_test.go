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
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (s *CompactionTriggerManagerSuite) TestManualTriggerL0PartialResult() {
	handler := meta.NewNMockHandler(s.T())
	s.triggerManager.handler = handler
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{ID: 1}, nil)
	var views []view.CompactionView
	for i, tt := range []uint64{100, 200, 300} {
		views = append(views, &view.LevelZeroCompactionView{
			TriggerID:       77,
			Label:           s.testLabel,
			DispatchThrough: tt,
			L0Segments:      []*view.SegmentView{{ID: int64(i + 21)}},
		})
	}
	patch := mockey.Mock((*policy.L0CompactionPolicy).TriggerOneCollection).Return(views, int64(77), nil).Build()
	defer patch.UnPatch()
	req := &milvuspb.ManualCompactionRequest{CollectionID: 1, L0Compaction: true}
	for _, ok := range []bool{true, false} {
		if ok {
			s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(31), nil).Once()
			s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Once()
		}
		s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(32), nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(merr.ErrCompactionPlanConflict).Once()
		id, count, err := s.triggerManager.ManualTrigger(s.T().Context(), req)
		if ok {
			s.Require().NoError(err)
			s.EqualValues(77, id)
			s.Equal(1, count)
		} else {
			s.ErrorIs(err, merr.ErrCompactionPlanConflict)
			s.Zero(count)
		}
	}
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerL0ScopeFailure() {
	handler := meta.NewNMockHandler(s.T())
	s.triggerManager.handler = handler
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{ID: 1}, nil)
	var views []view.CompactionView
	add := func(ch string, part int64, tt uint64) {
		views = append(views, &view.LevelZeroCompactionView{
			TriggerID:       77,
			Label:           &view.CompactionGroupLabel{CollectionID: 1, Channel: ch, PartitionID: part},
			DispatchThrough: tt,
			L0Segments:      []*view.SegmentView{{ID: int64(len(views) + 101)}},
		})
	}
	add("a", 1, 100)
	add("a", 1, 200)
	add("a", 2, 100)
	add("a", 1, 300)
	add("b", -1, 100)
	add("b", -1, 200)
	add("c", 1, 100)
	patch := mockey.Mock((*policy.L0CompactionPolicy).TriggerOneCollection).Return(views, int64(77), nil).Build()
	defer patch.UnPatch()
	for _, i := range []int64{101, 102, 103, 105, 107} {
		var fail error
		if i == 102 || i == 105 {
			fail = merr.ErrCompactionPlanConflict
		}
		s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1000+i, nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.MatchedBy(func(p *datapb.CompactionTask) bool { return p.GetInputSegments()[0] == i })).Return(fail).Once()
	}
	id, count, err := s.triggerManager.ManualTrigger(s.T().Context(), &milvuspb.ManualCompactionRequest{CollectionID: 1, L0Compaction: true})
	s.Require().NoError(err)
	s.EqualValues(77, id)
	s.Equal(3, count)
}

func (s *CompactionPlanHandlerSuite) TestManualL0ResponseAfterFailedRollback() {
	s.handler.queueTasks = NewCompactionQueue(1, DefaultPrioritizer)
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Twice()
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true).Twice()
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{22}, false).Once()
	s.mockCatalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.CompactionTaskType)).Return(merr.ErrServiceUnavailable).Once()
	var views []view.CompactionView
	for _, id := range []int64{21, 22, 23} {
		views = append(views, &view.LevelZeroCompactionView{
			TriggerID:       77,
			Label:           &view.CompactionGroupLabel{CollectionID: 1, Channel: "a", PartitionID: 1},
			DispatchThrough: uint64(id * 10),
			L0Segments:      []*view.SegmentView{{ID: id}},
		})
	}
	a := s.mockAlloc.(*allocator.MockAllocator)
	a.EXPECT().AllocID(mock.Anything).Return(int64(31), nil).Once()
	a.EXPECT().AllocID(mock.Anything).Return(int64(32), nil).Once()
	patch := mockey.Mock((*policy.L0CompactionPolicy).TriggerOneCollection).Return(views, int64(77), nil).Build()
	defer patch.UnPatch()
	mgr := &CompactionTriggerManager{handler: s.mockHandler, inspector: s.handler, allocator: a, l0Policy: &policy.L0CompactionPolicy{}}
	id, count, err := mgr.ManualTrigger(s.T().Context(), &milvuspb.ManualCompactionRequest{CollectionID: 1, L0Compaction: true})
	s.Require().NoError(err)
	s.EqualValues(77, id)
	s.Len(s.compactionTaskMeta.GetCompactionTasksByTriggerID(id), 2)
	s.Equal(1, s.handler.queueTasks.Len())
	s.Equal(1, count)
}

func TestL0RecoveryQueueFull(t *testing.T) {
	p := paramtable.Get()
	k := p.ProxyCfg.PKUpdateEnabled.Key
	defer p.Reset(k)
	for _, prefix := range []bool{true, false} {
		require.NoError(t, p.Save(k, fmt.Sprint(prefix)))
		for _, overlap := range []bool{false, true} {
			t.Run(fmt.Sprintf("prefix=%t/overlap=%t", prefix, overlap), func(t *testing.T) {
				mt := ctask.NewMockCompactionMeta(t)
				catalog := mocks.NewGenericCatalog(t)
				tm := ctask.NewCompactionTaskMetaOverCatalog(catalog)
				reserved := map[int64]bool{}
				for i := int64(1); i <= 2; i++ {
					id := i
					if overlap {
						id = 1
					}
					plan := &datapb.CompactionTask{
						PlanID:        i,
						PartitionID:   1,
						Type:          datapb.CompactionType_Level0DeleteCompaction,
						State:         datapb.CompactionTaskState_pipelining,
						InputSegments: []int64{id},
					}
					if prefix {
						plan.L0DispatchThrough = 200
					} else {
						plan.Pos = &msgpb.MsgPosition{Timestamp: 200}
					}
					tm.SaveCompactionTaskMemory(plan)
				}
				mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Twice()
				mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Twice()
				mt.EXPECT().ReserveGroupSort(mock.Anything).Return(false).Twice()
				mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, ids []int64) (bool, bool) {
					if reserved[ids[0]] {
						return true, false
					}
					reserved[ids[0]] = true
					return true, true
				}).Twice()
				if !overlap {
					mt.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, false).Run(func(_ context.Context, ids []int64, _ bool) { delete(reserved, ids[0]) }).Once()
				}
				dropped := make(chan int64, 1)
				catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.CompactionTaskType)).Run(mocks.RunSaved(func(_ context.Context, task *datapb.CompactionTask) { dropped <- task.PlanID })).Return(nil).Once()
				c := &Inspector{meta: mt, compactionTaskMeta: tm, stopCh: make(chan struct{}), queueTasks: NewCompactionQueue(1, DefaultPrioritizer)}
				defer c.Stop()
				require.NoError(t, c.LoadMeta())
				require.Equal(t, 1, c.queueTasks.Len())
				q, err := dequeueForTest(c.queueTasks)
				require.NoError(t, err)
				select {
				case id := <-dropped:
					require.NotEqual(t, q.GetTaskProto().PlanID, id)
				case <-time.After(3 * time.Second):
					t.Fatal("missing catalog delete")
				}
				require.Equal(t, map[int64]bool{q.GetTaskProto().InputSegments[0]: true}, reserved)
			})
		}
	}
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerL0QueueFull() {
	handler := meta.NewNMockHandler(s.T())
	s.triggerManager.handler = handler
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{ID: 1}, nil)
	var views []view.CompactionView
	for i, tt := range []uint64{100, 200, 300} {
		views = append(views, &view.LevelZeroCompactionView{
			TriggerID:       77,
			Label:           s.testLabel,
			DispatchThrough: tt,
			L0Segments:      []*view.SegmentView{{ID: int64(i + 21)}},
		})
	}
	patch := mockey.Mock((*policy.L0CompactionPolicy).TriggerOneCollection).Return(views, int64(77), nil).Build()
	defer patch.UnPatch()
	req := &milvuspb.ManualCompactionRequest{CollectionID: 1, L0Compaction: true}
	for _, ok := range []bool{true, false} {
		if ok {
			s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(31), nil).Once()
			s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Once()
		}
		s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(32), nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(fmt.Errorf("enqueue: %w", errFull)).Once()
		id, count, err := s.triggerManager.ManualTrigger(s.T().Context(), req)
		if ok {
			s.Require().NoError(err)
			s.EqualValues(77, id)
			s.Equal(1, count)
		} else {
			s.ErrorIs(err, merr.ErrServiceTooManyRequests)
			s.True(merr.Status(err).GetRetriable())
			s.Zero(count)
		}
	}
}

func TestL0ModeMismatch(t *testing.T) {
	p := paramtable.Get()
	k := p.ProxyCfg.PKUpdateEnabled.Key
	defer p.Reset(k)
	for _, enabled := range []bool{true, false} {
		require.NoError(t, p.Save(k, fmt.Sprint(enabled)))
		for _, through := range []uint64{0, 200} {
			for _, mode := range []string{"pending", "assigned", "executing", "meta_saved", "restore"} {
				t.Run(fmt.Sprintf("%v_%d_%s", enabled, through, mode), func(t *testing.T) {
					mt := ctask.NewMockCompactionMeta(t)
					plan := &datapb.CompactionTask{
						PlanID:            10,
						PartitionID:       1,
						Type:              datapb.CompactionType_Level0DeleteCompaction,
						State:             datapb.CompactionTaskState_pipelining,
						InputSegments:     []int64{1},
						L0DispatchThrough: through,
						NodeID:            meta.NullNodeID,
					}
					if through == 0 && mode != "restore" {
						plan.Pos = &msgpb.MsgPosition{Timestamp: 200}
					}
					switch mode {
					case "executing":
						plan.State = datapb.CompactionTaskState_executing
						plan.NodeID = 7
					case "assigned":
						plan.NodeID = 7
					case "meta_saved":
						plan.State = datapb.CompactionTaskState_meta_saved
					case "restore":
						plan.Type = datapb.CompactionType_RestoreLevel0DeleteCompaction
					}
					mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Once()
					if mode == "pending" && enabled != (through != 0) {
						catalog := mocks.NewGenericCatalog(t)
						taskMeta := ctask.NewCompactionTaskMetaOverCatalog(catalog)
						taskMeta.SaveCompactionTaskMemory(plan)
						dropped := make(chan struct{})
						catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.CompactionTaskType)).Run(mocks.RunSaved(func(context.Context, *datapb.CompactionTask) { close(dropped) })).Return(nil).Once()
						c := &Inspector{meta: mt, compactionTaskMeta: taskMeta, stopCh: make(chan struct{}), queueTasks: NewCompactionQueue(4, DefaultPrioritizer)}
						defer c.Stop()
						require.NoError(t, c.LoadMeta())
						require.Zero(t, c.queueTasks.Len())
						select {
						case <-dropped:
						case <-time.After(2 * time.Second):
							t.Fatal("no drop")
						}
						return
					}
					mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(plan).Return(nil).Once()
					mt.EXPECT().ReserveGroupSort(plan).Return(false).Once()
					mt.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, []int64{1}).Return(true, true).Once()
					c := &Inspector{meta: mt}
					task, err := c.recoverCompactionTask(plan)
					require.NoError(t, err)
					require.Equal(t, plan.GetNodeID(), task.GetTaskProto().GetNodeID())
				})
			}
		}
	}
}

func (s *CompactionTriggerManagerSuite) TestManualTriggerL0FullAcrossScopes() {
	handler := meta.NewNMockHandler(s.T())
	s.triggerManager.handler = handler
	handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{ID: 1}, nil)
	var views []view.CompactionView
	for i, tt := range []uint64{100, 200, 300} {
		views = append(views, &view.LevelZeroCompactionView{
			TriggerID:       77,
			Label:           &view.CompactionGroupLabel{CollectionID: 1, Channel: fmt.Sprint(i), PartitionID: int64(i + 1)},
			DispatchThrough: tt,
			L0Segments:      []*view.SegmentView{{ID: int64(i + 21)}},
		})
	}
	patch := mockey.Mock((*policy.L0CompactionPolicy).TriggerOneCollection).Return(views, int64(77), nil).Build()
	defer patch.UnPatch()
	req := &milvuspb.ManualCompactionRequest{CollectionID: 1, L0Compaction: true}
	for _, ok := range []bool{true, false} {
		if ok {
			s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(31), nil).Once()
			s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(nil).Once()
		}
		s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(int64(32), nil).Once()
		s.inspector.EXPECT().EnqueueCompaction(mock.Anything).Return(fmt.Errorf("enqueue: %w", errFull)).Once()
		id, count, err := s.triggerManager.ManualTrigger(s.T().Context(), req)
		if ok {
			s.Require().NoError(err)
			s.EqualValues(77, id)
			s.Equal(1, count)
		} else {
			s.ErrorIs(err, merr.ErrServiceTooManyRequests)
			s.True(merr.Status(err).GetRetriable())
			s.Zero(count)
		}
	}
}

func (s *CompactionPlanHandlerSuite) TestScheduleL0EarliestScope() {
	params := paramtable.Get()
	k := params.ProxyCfg.PKUpdateEnabled.Key
	s.Require().NoError(params.Save(k, "true"))
	defer params.Reset(k)
	s.handler.scheduler.(*globaltask.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return().Times(2)
	for _, tc := range [][3]int64{{1, 1, 200}, {2, 1, 100}, {3, 2, 150}} {
		plan := &datapb.CompactionTask{
			PlanID:            tc[0],
			CollectionID:      303,
			Channel:           "ch_303v0",
			PartitionID:       tc[1],
			L0DispatchThrough: uint64(tc[2]),
			Type:              datapb.CompactionType_Level0DeleteCompaction,
			State:             datapb.CompactionTaskState_pipelining,
		}
		s.Require().NoError(s.handler.submitTask(ctask.NewL0CompactionTask(plan, nil, s.mockMeta, s.compactionTaskMeta)))
	}
	selected := s.handler.schedule()
	ids := []int64{}
	for _, task := range selected {
		ids = append(ids, task.GetTaskID())
	}
	s.ElementsMatch([]int64{2, 3}, ids)
	s.Equal(1, s.handler.queueTasks.Len())
}

func TestL0DeferredHeapItem(t *testing.T) {
	q := NewCompactionQueue(1, DefaultPrioritizer)
	task := &ctask.L0CompactionTask{}
	task.SetTask(&datapb.CompactionTask{PlanID: 11, Type: datapb.CompactionType_Level0DeleteCompaction})
	require.NoError(t, q.Enqueue(task))
	first := q.pq[0]
	for i := 0; i < 100; i++ {
		it, err := q.dequeueAndReserve()
		require.NoError(t, err)
		require.ErrorIs(t, q.Enqueue(task), errFull)
		q.UpdatePrioritizer(func(ctask.CompactionTask) int { return i + 12 })
		q.releaseSlot(it)
		require.Same(t, first, q.pq[0])
		require.Equal(t, i+12, q.pq[0].priority)
		require.Zero(t, q.reservedSlots)
	}
	got, err := dequeueForTest(q)
	require.NoError(t, err)
	require.Same(t, task, got)
	require.NoError(t, q.Enqueue(task))
}

func TestL0RejectTruncatedBeforeClaim(t *testing.T) {
	p := paramtable.Get()
	k := p.ProxyCfg.PKUpdateEnabled.Key
	require.NoError(t, p.Save(k, "true"))
	defer p.Reset(k)
	mt := ctask.NewMockCompactionMeta(t)
	plan := &datapb.CompactionTask{
		PlanID:            10,
		PartitionID:       1,
		Type:              datapb.CompactionType_Level0DeleteCompaction,
		State:             datapb.CompactionTaskState_pipelining,
		InputSegments:     []int64{1},
		L0DispatchThrough: 100,
		Pos:               &msgpb.MsgPosition{Timestamp: 80},
		NodeID:            meta.NullNodeID,
	}
	mt.EXPECT().GetCompactionChangeGroup(plan).Return(nil, nil).Once()
	c := &Inspector{meta: mt}
	task, err := c.recoverCompactionTask(plan)
	require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
	require.Nil(t, task)
	require.ErrorIs(t, c.claimCompactionInputs(plan), merr.ErrIllegalCompactionPlan)
}
