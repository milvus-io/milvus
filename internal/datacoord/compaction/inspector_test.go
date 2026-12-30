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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/magiconair/properties/assert"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/targets"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	taskcommon "github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCompactionPlanHandlerSuite(t *testing.T) {
	suite.Run(t, new(CompactionPlanHandlerSuite))
}

func TestSummaryCompactionState(t *testing.T) {
	testCases := []struct {
		name            string
		taskState       datapb.CompactionTaskState
		terminalState   datapb.CompactionTaskState
		publicState     commonpb.CompactionState
		executingCnt    int
		completedCnt    int
		failedCnt       int
		timeoutCnt      int
		unclassifiedCnt int
	}{
		{name: "unknown", taskState: datapb.CompactionTaskState_unknown, publicState: commonpb.CompactionState_UndefiedState, unclassifiedCnt: 1},
		{name: "executing", taskState: datapb.CompactionTaskState_executing, publicState: commonpb.CompactionState_Executing, executingCnt: 1},
		{name: "pipelining", taskState: datapb.CompactionTaskState_pipelining, publicState: commonpb.CompactionState_Executing, executingCnt: 1},
		{name: "completed", taskState: datapb.CompactionTaskState_completed, publicState: commonpb.CompactionState_Completed, completedCnt: 1},
		{name: "failed", taskState: datapb.CompactionTaskState_failed, publicState: commonpb.CompactionState_Completed, failedCnt: 1},
		{name: "timeout", taskState: datapb.CompactionTaskState_timeout, publicState: commonpb.CompactionState_Completed, timeoutCnt: 1},
		{name: "analyzing", taskState: datapb.CompactionTaskState_analyzing, publicState: commonpb.CompactionState_Executing, executingCnt: 1},
		{name: "indexing", taskState: datapb.CompactionTaskState_indexing, publicState: commonpb.CompactionState_Executing, executingCnt: 1},
		{name: "cleaned legacy", taskState: datapb.CompactionTaskState_cleaned, publicState: commonpb.CompactionState_Completed, completedCnt: 1},
		{name: "cleaned after success", taskState: datapb.CompactionTaskState_cleaned, terminalState: datapb.CompactionTaskState_completed, publicState: commonpb.CompactionState_Completed, completedCnt: 1},
		{name: "cleaned after failure", taskState: datapb.CompactionTaskState_cleaned, terminalState: datapb.CompactionTaskState_failed, publicState: commonpb.CompactionState_Completed, failedCnt: 1},
		{name: "cleaned after timeout", taskState: datapb.CompactionTaskState_cleaned, terminalState: datapb.CompactionTaskState_timeout, publicState: commonpb.CompactionState_Completed, timeoutCnt: 1},
		{name: "cleaned with nonterminal outcome", taskState: datapb.CompactionTaskState_cleaned, terminalState: datapb.CompactionTaskState_executing, publicState: commonpb.CompactionState_UndefiedState, unclassifiedCnt: 1},
		{name: "meta_saved", taskState: datapb.CompactionTaskState_meta_saved, publicState: commonpb.CompactionState_Executing, executingCnt: 1},
		{name: "statistic", taskState: datapb.CompactionTaskState_statistic, publicState: commonpb.CompactionState_Executing, executingCnt: 1},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			info := policy.SummaryCompactionState(100, []*datapb.CompactionTask{{
				TriggerID:     100,
				PlanID:        1,
				State:         testCase.taskState,
				TerminalState: testCase.terminalState,
			}})

			assert.Equal(t, testCase.publicState, info.State)
			assert.Equal(t, testCase.executingCnt, info.ExecutingCnt)
			assert.Equal(t, testCase.completedCnt, info.CompletedCnt)
			assert.Equal(t, testCase.failedCnt, info.FailedCnt)
			assert.Equal(t, testCase.timeoutCnt, info.TimeoutCnt)
			assert.Equal(t, testCase.unclassifiedCnt, info.UnclassifiedCnt)
			assert.Equal(t, 1, len(info.MergeInfos))
		})
	}

	t.Run("mixed states remain undefined when any task is unclassified", func(t *testing.T) {
		tasks := make([]*datapb.CompactionTask, 0, len(testCases)+1)
		for idx, testCase := range testCases {
			tasks = append(tasks, &datapb.CompactionTask{
				TriggerID:     100,
				PlanID:        int64(idx + 1),
				State:         testCase.taskState,
				TerminalState: testCase.terminalState,
			})
		}
		tasks = append(tasks, nil)

		info := policy.SummaryCompactionState(100, tasks)

		assert.Equal(t, commonpb.CompactionState_UndefiedState, info.State)
		assert.Equal(t, 6, info.ExecutingCnt)
		assert.Equal(t, 3, info.CompletedCnt)
		assert.Equal(t, 2, info.FailedCnt)
		assert.Equal(t, 2, info.TimeoutCnt)
		assert.Equal(t, 2, info.UnclassifiedCnt)
		assert.Equal(t, len(testCases), len(info.MergeInfos))
	})

	t.Run("completed task cannot mask an unknown task", func(t *testing.T) {
		info := policy.SummaryCompactionState(100, []*datapb.CompactionTask{
			{PlanID: 1, State: datapb.CompactionTaskState_completed},
			{PlanID: 2, State: datapb.CompactionTaskState_unknown},
		})

		assert.Equal(t, commonpb.CompactionState_UndefiedState, info.State)
		assert.Equal(t, 1, info.CompletedCnt)
		assert.Equal(t, 1, info.UnclassifiedCnt)
	})

	t.Run("no-op id completes without tasks", func(t *testing.T) {
		info := policy.SummaryCompactionState(-1, nil)

		assert.Equal(t, commonpb.CompactionState_Completed, info.State)
		assert.Equal(t, 0, info.ExecutingCnt)
		assert.Equal(t, 0, info.CompletedCnt)
		assert.Equal(t, 0, len(info.MergeInfos))
	})

	t.Run("unknown id stays undefined without tasks", func(t *testing.T) {
		info := policy.SummaryCompactionState(999999, nil)

		assert.Equal(t, commonpb.CompactionState_UndefiedState, info.State)
		assert.Equal(t, 0, info.ExecutingCnt)
		assert.Equal(t, 0, info.CompletedCnt)
		assert.Equal(t, 0, len(info.MergeInfos))
	})
}

func TestGetCompactionInfoUsesTargetRuntimeState(t *testing.T) {
	ctx := context.Background()
	targetMeta := targets.NewLoadedCompactionTargetMeta(t, ctx,
		&datapb.CompactionTarget{
			TargetID:     100,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_ACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     200,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_INACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     300,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_ACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     400,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			Properties: map[string]string{
				targets.CompactionTargetPropertySegmentIDs: "not-json",
			},
			State: datapb.TargetState_TARGET_STATE_ACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     500,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_INACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     600,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_ACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     700,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_ACTIVE,
		},
		&datapb.CompactionTarget{
			TargetID:     800,
			CollectionID: 1,
			Intent:       datapb.TargetIntent_INTENT_REWRITE,
			State:        datapb.TargetState_TARGET_STATE_INACTIVE,
		},
	)
	compactionTaskMeta := ctask.NewCompactionTaskMetaOverCatalog(nil)
	for _, task := range []*datapb.CompactionTask{
		{
			TriggerID: 300,
			PlanID:    1,
			State:     datapb.CompactionTaskState_completed,
		},
		{
			TriggerID: 500,
			PlanID:    2,
			State:     datapb.CompactionTaskState_unknown,
		},
		{
			TriggerID: 600,
			PlanID:    3,
			State:     datapb.CompactionTaskState_unknown,
		},
		{
			TriggerID:     700,
			PlanID:        4,
			State:         datapb.CompactionTaskState_cleaned,
			TerminalState: datapb.CompactionTaskState_executing,
		},
		{
			TriggerID: 800,
			PlanID:    5,
			State:     datapb.CompactionTaskState_executing,
		},
	} {
		if compactionTaskMeta.CompactionTasks[task.GetTriggerID()] == nil {
			compactionTaskMeta.CompactionTasks[task.GetTriggerID()] = make(map[int64]*datapb.CompactionTask)
		}
		compactionTaskMeta.CompactionTasks[task.GetTriggerID()][task.GetPlanID()] = task
	}
	inspector := &Inspector{
		compactionTaskMeta:   compactionTaskMeta,
		compactionTargetMeta: targetMeta,
	}

	active := inspector.GetCompactionInfo(ctx, 100)
	inactive := inspector.GetCompactionInfo(ctx, 200)
	materialized := inspector.GetCompactionInfo(ctx, 300)
	inert := inspector.GetCompactionInfo(ctx, 400)
	inactiveWithUnknownTask := inspector.GetCompactionInfo(ctx, 500)
	activeWithUnknownTask := inspector.GetCompactionInfo(ctx, 600)
	activeWithInvalidCleanedTask := inspector.GetCompactionInfo(ctx, 700)
	inactiveWithExecutingTask := inspector.GetCompactionInfo(ctx, 800)
	unknown := inspector.GetCompactionInfo(ctx, 999)

	assert.Equal(t, commonpb.CompactionState_Executing, active.State)
	assert.Equal(t, 0, active.ExecutingCnt)
	assert.Equal(t, commonpb.CompactionState_Completed, inactive.State)
	assert.Equal(t, 0, inactive.CompletedCnt)
	assert.Equal(t, commonpb.CompactionState_Executing, materialized.State)
	assert.Equal(t, 1, materialized.CompletedCnt)
	assert.Equal(t, commonpb.CompactionState_UndefiedState, inert.State)
	assert.Equal(t, commonpb.CompactionState_UndefiedState, inactiveWithUnknownTask.State)
	assert.Equal(t, commonpb.CompactionState_UndefiedState, activeWithUnknownTask.State)
	assert.Equal(t, commonpb.CompactionState_UndefiedState, activeWithInvalidCleanedTask.State)
	assert.Equal(t, commonpb.CompactionState_Executing, inactiveWithExecutingTask.State)
	assert.Equal(t, 1, inactiveWithExecutingTask.ExecutingCnt)
	assert.Equal(t, commonpb.CompactionState_UndefiedState, unknown.State)
}

func TestSetCompactionTaskStatePreservesTerminalOutcome(t *testing.T) {
	for _, terminalState := range []datapb.CompactionTaskState{
		datapb.CompactionTaskState_completed,
		datapb.CompactionTaskState_failed,
		datapb.CompactionTaskState_timeout,
	} {
		t.Run(terminalState.String(), func(t *testing.T) {
			task := &datapb.CompactionTask{State: datapb.CompactionTaskState_executing}
			ctask.SetState(terminalState)(task)

			assert.Equal(t, terminalState, task.GetState())
			assert.Equal(t, terminalState, task.GetTerminalState())

			ctask.SetState(datapb.CompactionTaskState_cleaned)(task)

			assert.Equal(t, datapb.CompactionTaskState_cleaned, task.GetState())
			assert.Equal(t, terminalState, task.GetTerminalState())
		})
	}

	t.Run("capture terminal state from task created before upgrade", func(t *testing.T) {
		task := &datapb.CompactionTask{State: datapb.CompactionTaskState_failed}
		ctask.SetState(datapb.CompactionTaskState_cleaned)(task)

		assert.Equal(t, datapb.CompactionTaskState_failed, task.GetTerminalState())
	})

	t.Run("terminal outcome is immutable", func(t *testing.T) {
		task := &datapb.CompactionTask{State: datapb.CompactionTaskState_executing}
		ctask.SetState(datapb.CompactionTaskState_failed)(task)
		ctask.SetState(datapb.CompactionTaskState_completed)(task)

		assert.Equal(t, datapb.CompactionTaskState_failed, task.GetTerminalState())
	})
}

type CompactionPlanHandlerSuite struct {
	suite.Suite

	mockMeta           *ctask.MockCompactionMeta
	mockCleaner        *partitionstats.MockPartitionStatsCleaner
	mockCatalog        *mocks.GenericCatalog
	compactionTaskMeta *ctask.CompactionTaskMeta
	mockAlloc          allocator.Allocator
	handler            *Inspector
	mockHandler        *meta.NMockHandler
}

func (s *CompactionPlanHandlerSuite) SetupTest() {
	s.mockMeta = ctask.NewDefaultMockCompactionMeta(s.T())
	s.mockCleaner = partitionstats.NewMockPartitionStatsCleaner(s.T())
	s.mockCatalog = mocks.NewGenericCatalog(s.T())
	s.compactionTaskMeta = ctask.NewCompactionTaskMetaOverCatalog(s.mockCatalog)
	s.mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	mockAlloc := allocator.NewMockAllocator(s.T())
	mockAlloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(1000), nil).Maybe()
	s.mockAlloc = mockAlloc
	mockScheduler := task.NewMockGlobalScheduler(s.T())
	s.handler = NewCompactionInspector(s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, s.mockCleaner, s.mockAlloc, nil, mockScheduler, mockScheduler, index.NewTestVersionManager())
	s.mockHandler = meta.NewNMockHandler(s.T())
	s.mockHandler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{}, nil).Maybe()
}

func (s *CompactionPlanHandlerSuite) TestScheduleEmpty() {
	s.SetupTest()

	s.handler.schedule()
	s.Empty(s.handler.executingTasks)
}

func (s *CompactionPlanHandlerSuite) generateInitTasksForSchedule() {
	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return()
	task1 := &ctask.MixCompactionTask{
		Meta: s.mockMeta,
	}
	task1.SetTask(&datapb.CompactionTask{
		PlanID:  1,
		Type:    datapb.CompactionType_MixCompaction,
		State:   datapb.CompactionTaskState_pipelining,
		Channel: "ch-1",
		NodeID:  100,
	})

	task2 := &ctask.MixCompactionTask{
		Meta: s.mockMeta,
	}
	task2.SetTask(&datapb.CompactionTask{
		PlanID:  2,
		Type:    datapb.CompactionType_MixCompaction,
		State:   datapb.CompactionTaskState_pipelining,
		Channel: "ch-1",
		NodeID:  100,
	})

	task3 := &ctask.MixCompactionTask{
		Meta: s.mockMeta,
	}
	task3.SetTask(&datapb.CompactionTask{
		PlanID:  3,
		Type:    datapb.CompactionType_MixCompaction,
		State:   datapb.CompactionTaskState_pipelining,
		Channel: "ch-2",
		NodeID:  101,
	})

	task4 := &ctask.MixCompactionTask{
		Meta: s.mockMeta,
	}
	task4.SetTask(&datapb.CompactionTask{
		PlanID:  4,
		Type:    datapb.CompactionType_Level0DeleteCompaction,
		State:   datapb.CompactionTaskState_pipelining,
		Channel: "ch-3",
		NodeID:  102,
	})

	ret := []ctask.CompactionTask{task1, task2, task3, task4}
	for _, t := range ret {
		s.handler.restoreTask(t)
	}
}

func (s *CompactionPlanHandlerSuite) TestScheduleNodeWith1ParallelTask() {
	tests := []struct {
		description string
		tasks       []ctask.CompactionTask
		plans       []*datapb.CompactionPlan
		expectedOut []UniqueID // planID
	}{
		{
			"with L0 tasks diff channel",
			[]ctask.CompactionTask{
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  10,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-10",
					NodeID:  101,
				}, nil, s.mockMeta, s.compactionTaskMeta),
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  11,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  101,
				}, nil, s.mockMeta, s.compactionTaskMeta),
			},
			[]*datapb.CompactionPlan{
				{PlanID: 10, Channel: "ch-10", Type: datapb.CompactionType_Level0DeleteCompaction},
				{PlanID: 11, Channel: "ch-11", Type: datapb.CompactionType_MixCompaction},
			},
			[]UniqueID{10, 11},
		},
		{
			"with L0 tasks same channel",
			[]ctask.CompactionTask{
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  11,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  101,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  10,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  101,
				}, nil, s.mockMeta, s.compactionTaskMeta),
			},
			[]*datapb.CompactionPlan{
				{PlanID: 11, Channel: "ch-11", Type: datapb.CompactionType_MixCompaction},
				{PlanID: 10, Channel: "ch-11", Type: datapb.CompactionType_Level0DeleteCompaction},
			},
			[]UniqueID{10},
		},
		{
			"without L0 tasks",
			[]ctask.CompactionTask{
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  14,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-2",
					NodeID:  101,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  13,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  101,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
			},
			[]*datapb.CompactionPlan{
				{PlanID: 14, Channel: "ch-2", Type: datapb.CompactionType_MixCompaction},
				{PlanID: 13, Channel: "ch-11", Type: datapb.CompactionType_MixCompaction},
			},
			[]UniqueID{14, 13},
		},
		{
			"empty tasks",
			[]ctask.CompactionTask{},
			[]*datapb.CompactionPlan{},
			[]UniqueID{},
		},
	}

	for _, test := range tests {
		s.Run(test.description, func() {
			s.SetupTest()
			if len(test.tasks) > 0 {
				s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return()
			}
			s.generateInitTasksForSchedule()
			// submit the testing tasks
			for _, t := range test.tasks {
				// t.SetPlan(test.plans[i])
				s.handler.submitTask(t)
			}

			gotTasks := s.handler.schedule()
			s.Equal(test.expectedOut, lo.Map(gotTasks, func(t ctask.CompactionTask, _ int) int64 {
				return t.GetTaskProto().GetPlanID()
			}))
		})
	}
}

func (s *CompactionPlanHandlerSuite) TestScheduleNodeWithL0Executing() {
	tests := []struct {
		description string
		tasks       []ctask.CompactionTask
		plans       []*datapb.CompactionPlan
		expectedOut []UniqueID // planID
	}{
		{
			"with L0 tasks diff channel",
			[]ctask.CompactionTask{
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  10,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-10",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta),
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  11,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
			},
			[]*datapb.CompactionPlan{{}, {}},
			[]UniqueID{10, 11},
		},
		{
			"with L0 tasks same channel",
			[]ctask.CompactionTask{
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  10,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta),
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  11,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  13,
					Type:    datapb.CompactionType_MixCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-3",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
			},
			[]*datapb.CompactionPlan{
				{PlanID: 10, Channel: "ch-3", Type: datapb.CompactionType_Level0DeleteCompaction},
				{PlanID: 11, Channel: "ch-11", Type: datapb.CompactionType_MixCompaction},
				{PlanID: 13, Channel: "ch-3", Type: datapb.CompactionType_MixCompaction},
			},
			[]UniqueID{10, 13},
		},
		{
			"with multiple L0 tasks same channel",
			[]ctask.CompactionTask{
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  10,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta),
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  11,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta),
				ctask.NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:  12,
					Type:    datapb.CompactionType_Level0DeleteCompaction,
					State:   datapb.CompactionTaskState_pipelining,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta),
			},
			[]*datapb.CompactionPlan{
				{PlanID: 10, Channel: "ch-3", Type: datapb.CompactionType_Level0DeleteCompaction},
				{PlanID: 11, Channel: "ch-3", Type: datapb.CompactionType_Level0DeleteCompaction},
				{PlanID: 12, Channel: "ch-3", Type: datapb.CompactionType_Level0DeleteCompaction},
			},
			[]UniqueID{10, 11, 12},
		},
		{
			"without L0 tasks",
			[]ctask.CompactionTask{
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  14,
					Type:    datapb.CompactionType_MixCompaction,
					Channel: "ch-3",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
				ctask.NewMixCompactionTask(&datapb.CompactionTask{
					PlanID:  13,
					Type:    datapb.CompactionType_MixCompaction,
					Channel: "ch-11",
					NodeID:  102,
				}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
			},
			[]*datapb.CompactionPlan{
				{PlanID: 14, Channel: "ch-3", Type: datapb.CompactionType_MixCompaction},
				{},
			},
			[]UniqueID{13, 14},
		},
		{"empty tasks", []ctask.CompactionTask{}, []*datapb.CompactionPlan{}, []UniqueID{}},
	}

	for _, test := range tests {
		s.Run(test.description, func() {
			s.SetupTest()
			if len(test.tasks) > 0 {
				s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return()
			}

			// submit the testing tasks
			for _, t := range test.tasks {
				s.handler.submitTask(t)
			}
			gotTasks := s.handler.schedule()
			gotPlanIDs := lo.Map(gotTasks, func(t ctask.CompactionTask, _ int) int64 {
				return t.GetTaskProto().GetPlanID()
			})
			s.ElementsMatch(test.expectedOut, gotPlanIDs)
		})
	}
}

func (s *CompactionPlanHandlerSuite) TestSchedule_BumpSchemaVersionConflictsWithExecutingL0SameChannel() {
	s.SetupTest()
	s.handler.executingTasks[1] = ctask.NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:      1,
		Type:        datapb.CompactionType_Level0DeleteCompaction,
		State:       datapb.CompactionTaskState_pipelining,
		Channel:     "ch-1",
		PartitionID: 10,
		NodeID:      102,
	}, nil, s.mockMeta, s.compactionTaskMeta)
	s.NoError(s.handler.submitTask(ctask.NewBumpSchemaVersionTask(&datapb.CompactionTask{
		PlanID:      2,
		Type:        datapb.CompactionType_BumpSchemaVersionCompaction,
		State:       datapb.CompactionTaskState_pipelining,
		Channel:     "ch-1",
		PartitionID: 10,
		NodeID:      102,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())))

	gotTasks := s.handler.schedule()
	s.Empty(gotTasks)
	s.Equal(1, s.handler.queueTasks.Len())
}

func (s *CompactionPlanHandlerSuite) TestSchedule_BumpSchemaVersionBlocksQueuedL0SameChannel() {
	s.SetupTest()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.CompactionTaskPrioritizer.Key, "mix")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.CompactionTaskPrioritizer.Key)
	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return().Once()

	s.NoError(s.handler.submitTask(ctask.NewBumpSchemaVersionTask(&datapb.CompactionTask{
		PlanID:      2,
		Type:        datapb.CompactionType_BumpSchemaVersionCompaction,
		State:       datapb.CompactionTaskState_pipelining,
		Channel:     "ch-1",
		PartitionID: 10,
		NodeID:      102,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())))
	s.NoError(s.handler.submitTask(ctask.NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:      1,
		Type:        datapb.CompactionType_Level0DeleteCompaction,
		State:       datapb.CompactionTaskState_pipelining,
		Channel:     "ch-1",
		PartitionID: 10,
		NodeID:      102,
	}, nil, s.mockMeta, s.compactionTaskMeta)))

	gotTasks := s.handler.schedule()
	s.Equal([]UniqueID{2}, lo.Map(gotTasks, func(t ctask.CompactionTask, _ int) int64 {
		return t.GetTaskProto().GetPlanID()
	}))
	s.Equal(1, s.handler.queueTasks.Len())
}

func (s *CompactionPlanHandlerSuite) TestSchedule_BumpSchemaVersionBlocksClusteringSameLabel() {
	s.SetupTest()
	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return().Once()

	s.NoError(s.handler.submitTask(ctask.NewBumpSchemaVersionTask(&datapb.CompactionTask{
		PlanID:      1,
		Type:        datapb.CompactionType_BumpSchemaVersionCompaction,
		State:       datapb.CompactionTaskState_pipelining,
		Channel:     "ch-1",
		PartitionID: 10,
		NodeID:      102,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())))
	s.NoError(s.handler.submitTask(ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:      2,
		Type:        datapb.CompactionType_ClusteringCompaction,
		State:       datapb.CompactionTaskState_pipelining,
		Channel:     "ch-1",
		PartitionID: 10,
		NodeID:      102,
	}, nil, s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, s.mockHandler, nil, index.NewTestVersionManager())))

	gotTasks := s.handler.schedule()
	s.Equal([]UniqueID{1}, lo.Map(gotTasks, func(t ctask.CompactionTask, _ int) int64 {
		return t.GetTaskProto().GetPlanID()
	}))
	s.Equal(1, s.handler.queueTasks.Len())
}

func (s *CompactionPlanHandlerSuite) TestRemoveTasksByChannel() {
	s.SetupTest()
	ch := "ch1"

	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return()

	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:  19530,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: ch,
		NodeID:  1,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:  19531,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: ch,
		NodeID:  1,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	s.handler.submitTask(t1)
	s.handler.restoreTask(t2)
	s.handler.RemoveTasksByChannel(ch)
}

func (s *CompactionPlanHandlerSuite) TestGetCompactionTask() {
	s.SetupTest()

	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Return()

	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    1,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-01",
		State:     datapb.CompactionTaskState_executing,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    2,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-01",
		State:     datapb.CompactionTaskState_completed,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t3 := ctask.NewL0CompactionTask(&datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    3,
		Type:      datapb.CompactionType_Level0DeleteCompaction,
		Channel:   "ch-02",
		State:     datapb.CompactionTaskState_failed,
	}, nil, s.mockMeta, s.compactionTaskMeta)

	inTasks := map[int64]ctask.CompactionTask{
		1: t1,
		2: t2,
		3: t3,
	}
	for _, t := range inTasks {
		s.handler.submitTask(t)
	}

	s.handler.schedule()

	for _, t := range inTasks {
		s.handler.compactionTaskMeta.SaveCompactionTaskMemory(t.ShadowClone())
	}

	info := s.handler.GetCompactionInfo(context.TODO(), 1)
	s.Equal(1, info.CompletedCnt)
	s.Equal(1, info.ExecutingCnt)
	s.Equal(1, info.FailedCnt)
}

func (s *CompactionPlanHandlerSuite) TestCompactionQueueFull() {
	s.SetupTest()
	paramtable.Get().Save("dataCoord.compaction.taskQueueCapacity", "1")
	defer paramtable.Get().Reset("dataCoord.compaction.taskQueueCapacity")

	mockScheduler := task.NewMockGlobalScheduler(s.T())
	mockScheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		if t.GetTaskState() == taskcommon.Init {
			cluster := session.NewMockCluster(s.T())
			t.QueryTaskOnWorker(cluster)
		}
	}).Maybe()
	s.handler = NewCompactionInspector(s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, nil, s.mockAlloc, nil, mockScheduler, mockScheduler, index.NewTestVersionManager())

	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    1,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-01",
		State:     datapb.CompactionTaskState_executing,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	s.NoError(s.handler.submitTask(t1))

	t2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    2,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-01",
		State:     datapb.CompactionTaskState_completed,
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	s.Error(s.handler.submitTask(t2))
}

func (s *CompactionPlanHandlerSuite) TestIsFullAtMaxTaskNum() {
	for _, tc := range []struct {
		name             string
		maxTaskNum       string
		pending, running int
		full             bool
	}{
		{"0 is unlimited", "0", 2, 2, false},
		{"-1 is unlimited", "-1", 2, 2, false},
		{"below the limit", "5", 2, 2, false},
		{"pending and running tasks reach the limit", "4", 2, 2, true},
	} {
		s.Run(tc.name, func() {
			paramtable.Get().Save(Params.DataCoordCfg.CompactionMaxTaskNum.Key, tc.maxTaskNum)
			defer paramtable.Get().Reset(Params.DataCoordCfg.CompactionMaxTaskNum.Key)
			inspector := NewCompactionInspector(s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
			for i := 0; i < tc.pending; i++ {
				s.Require().NoError(inspector.submitTask(ctask.NewMixCompactionTask(&datapb.CompactionTask{PlanID: int64(1 + i)}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())))
			}
			for i := 0; i < tc.running; i++ {
				inspector.executingTasks[int64(100+i)] = ctask.NewMixCompactionTask(&datapb.CompactionTask{PlanID: int64(100 + i)}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())
			}
			s.Equal(tc.full, inspector.isFull())
		})
	}
}

func (s *CompactionPlanHandlerSuite) TestExecCompactionPlan() {
	s.SetupTest()
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true).Maybe()
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Twice()

	mockScheduler := task.NewMockGlobalScheduler(s.T())
	mockScheduler.EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		if t.GetTaskState() == taskcommon.Init {
			cluster := session.NewMockCluster(s.T())
			t.QueryTaskOnWorker(cluster)
		}
	}).Maybe()
	handler := NewCompactionInspector(s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, nil, s.mockAlloc, nil, mockScheduler, mockScheduler, index.NewTestVersionManager())

	task := &datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    1,
		Channel:   "ch-1",
		Type:      datapb.CompactionType_MixCompaction,
	}
	err := handler.EnqueueCompaction(task)
	s.NoError(err)
	t := handler.getCompactionTask(1)
	s.NotNil(t)
	s.Equal(uint64(1000), t.GetTaskProto().GetCreateTs())
	s.Equal(t.GetTaskProto().GetStartTime(), tsoutil.PhysicalTime(t.GetTaskProto().GetCreateTs()).Unix())
	task.PlanID = 2
	err = s.handler.EnqueueCompaction(task)
	s.NoError(err)
}

func (s *CompactionPlanHandlerSuite) TestCheckCompaction() {
	s.SetupTest()

	cluster := session.NewMockCluster(s.T())
	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		if t.GetTaskState() == taskcommon.InProgress {
			t.QueryTaskOnWorker(cluster)
		}
		if t.(ctask.CompactionTask).GetTaskProto().GetState() == datapb.CompactionTaskState_completed {
			t.DropTaskOnWorker(cluster)
		}
	})

	cluster.EXPECT().QueryCompaction(UniqueID(111), &datapb.CompactionStateRequest{PlanID: 1}).Return(
		&datapb.CompactionPlanResult{PlanID: 1, State: datapb.CompactionTaskState_executing}, nil).Once()

	cluster.EXPECT().QueryCompaction(UniqueID(111), &datapb.CompactionStateRequest{PlanID: 2}).Return(
		&datapb.CompactionPlanResult{
			PlanID:   2,
			State:    datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{{PlanID: 2}},
		}, nil).Once()

	cluster.EXPECT().QueryCompaction(UniqueID(111), &datapb.CompactionStateRequest{PlanID: 6}).Return(
		&datapb.CompactionPlanResult{
			PlanID:   6,
			Channel:  "ch-2",
			State:    datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{{PlanID: 6}},
		}, nil).Once()

	cluster.EXPECT().DropCompaction(mock.Anything, mock.Anything).Return(nil)
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return()

	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:    1,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-1",
		State:     datapb.CompactionTaskState_executing,
		NodeID:    111,
		StartTime: time.Now().Unix(),
	}, s.mockAlloc, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t2 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:    2,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-1",
		State:     datapb.CompactionTaskState_executing,
		NodeID:    111,
		StartTime: time.Now().Unix(),
	}, s.mockAlloc, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t3 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:    3,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-1",
		State:     datapb.CompactionTaskState_timeout,
		NodeID:    111,
		StartTime: time.Now().Unix(),
	}, s.mockAlloc, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t4 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:    4,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-1",
		State:     datapb.CompactionTaskState_timeout,
		NodeID:    111,
		StartTime: time.Now().Unix(),
	}, s.mockAlloc, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	t6 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:    6,
		Type:      datapb.CompactionType_MixCompaction,
		Channel:   "ch-2",
		State:     datapb.CompactionTaskState_executing,
		NodeID:    111,
		StartTime: time.Now().Unix(),
	}, s.mockAlloc, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	inTasks := map[int64]ctask.CompactionTask{
		1: t1,
		2: t2,
		3: t3,
		4: t4,
		6: t6,
	}

	// s.mockSessMgr.EXPECT().SyncSegments(int64(111), mock.Anything).Return(nil)
	// s.mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, t *datapb.CompactionTask, result *datapb.CompactionPlanResult) ([]*meta.SegmentInfo, error) {
			if t.GetPlanID() == 2 {
				segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 100})
				return []*meta.SegmentInfo{segment}, nil
			} else if t.GetPlanID() == 6 {
				return nil, errors.Errorf("intended error")
			}
			return nil, errors.Errorf("unexpected error")
		}).Twice()

	for _, t := range inTasks {
		s.handler.submitTask(t)
	}

	s.handler.schedule()
	// time.Sleep(2 * time.Second)
	s.handler.checkCompaction()

	t := s.handler.getCompactionTask(1)
	s.NotNil(t)

	t = s.handler.getCompactionTask(2)
	// completed
	s.Nil(t)

	t = s.handler.getCompactionTask(3)
	s.Nil(t)

	t = s.handler.getCompactionTask(4)
	s.Nil(t)

	t = s.handler.getCompactionTask(5)
	// not exist
	s.Nil(t)

	t = s.handler.getCompactionTask(6)
	s.Equal(datapb.CompactionTaskState_executing, t.GetTaskProto().GetState())
}

func (s *CompactionPlanHandlerSuite) TestCompactionGC() {
	s.SetupTest()
	inTasks := []*datapb.CompactionTask{
		{
			PlanID:    1,
			Type:      datapb.CompactionType_MixCompaction,
			State:     datapb.CompactionTaskState_completed,
			StartTime: time.Now().Add(-time.Second * 100000).Unix(),
		},
		{
			PlanID:    2,
			Type:      datapb.CompactionType_MixCompaction,
			State:     datapb.CompactionTaskState_cleaned,
			StartTime: time.Now().Add(-time.Second * 100000).Unix(),
		},
		{
			PlanID:    3,
			Type:      datapb.CompactionType_MixCompaction,
			State:     datapb.CompactionTaskState_cleaned,
			StartTime: time.Now().Unix(),
		},
		{
			PlanID:    4,
			Type:      datapb.CompactionType_MixCompaction,
			State:     datapb.CompactionTaskState_cleaned,
			StartTime: time.Now().Add(-time.Second * 100000).Unix(),
			EndTime:   time.Now().Unix(),
		},
		{
			PlanID:    5,
			Type:      datapb.CompactionType_MixCompaction,
			State:     datapb.CompactionTaskState_cleaned,
			StartTime: time.Now().Add(-time.Second * 100000).Unix(),
			EndTime:   time.Now().Add(-time.Second * 100000).Unix(),
		},
	}

	catalog := &datacoord.Catalog{MetaKv: meta.NewMetaMemoryKV()}
	compactionTaskMeta, err := ctask.NewCompactionTaskMeta(context.TODO(), catalog)
	s.NoError(err)
	s.handler.meta = &meta.Meta{}
	s.handler.compactionTaskMeta = compactionTaskMeta
	for _, t := range inTasks {
		s.handler.compactionTaskMeta.SaveCompactionTask(context.TODO(), t)
	}

	s.handler.cleanCompactionTaskMeta()
	tasks := s.handler.compactionTaskMeta.GetCompactionTasksByTriggerID(0)
	remainingPlanIDs := lo.Map(tasks, func(task *datapb.CompactionTask, _ int) int64 {
		return task.GetPlanID()
	})
	s.ElementsMatch([]int64{1, 3, 4}, remainingPlanIDs)
}

func (s *CompactionPlanHandlerSuite) TestProcessCompleteCompaction() {
	s.SetupTest()

	cluster := session.NewMockCluster(s.T())
	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		if t.GetTaskState() == taskcommon.InProgress {
			t.QueryTaskOnWorker(cluster)
		}
		if t.(ctask.CompactionTask).GetTaskProto().GetState() == datapb.CompactionTaskState_completed {
			t.DropTaskOnWorker(cluster)
		}
	})

	// s.mockSessMgr.EXPECT().SyncSegments(mock.Anything, mock.Anything).Return(nil).Once()
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Twice()
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 100})
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).Return(
		[]*meta.SegmentInfo{segment}, nil).Once()

	dataNodeID := UniqueID(111)

	seg1 := &datapb.SegmentInfo{
		ID:        1,
		Binlogs:   []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 1)},
		Statslogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 2)},
		Deltalogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 3)},
	}

	seg2 := &datapb.SegmentInfo{
		ID:        2,
		Binlogs:   []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 4)},
		Statslogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 5)},
		Deltalogs: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 6)},
	}

	plan := &datapb.CompactionPlan{
		PlanID: 1,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				SegmentID:           seg1.ID,
				FieldBinlogs:        seg1.GetBinlogs(),
				Field2StatslogPaths: seg1.GetStatslogs(),
				Deltalogs:           seg1.GetDeltalogs(),
			},
			{
				SegmentID:           seg2.ID,
				FieldBinlogs:        seg2.GetBinlogs(),
				Field2StatslogPaths: seg2.GetStatslogs(),
				Deltalogs:           seg2.GetDeltalogs(),
			},
		},
		Type: datapb.CompactionType_MixCompaction,
	}

	task := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID:        plan.GetPlanID(),
		TriggerID:     1,
		Type:          plan.GetType(),
		State:         datapb.CompactionTaskState_executing,
		NodeID:        dataNodeID,
		InputSegments: []UniqueID{1, 2},
	}, nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager())

	compactionResult := datapb.CompactionPlanResult{
		PlanID: 1,
		State:  datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{
			{
				SegmentID:           3,
				NumOfRows:           15,
				InsertLogs:          []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 301)},
				Field2StatslogPaths: []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 302)},
				Deltalogs:           []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(101, 303)},
			},
		},
	}

	cluster.EXPECT().QueryCompaction(UniqueID(111), &datapb.CompactionStateRequest{PlanID: 1}).Return(&compactionResult, nil).Once()
	cluster.EXPECT().DropCompaction(mock.Anything, mock.Anything).Return(nil)

	s.handler.submitTask(task)

	s.handler.schedule()
	err := s.handler.checkCompaction()
	s.NoError(err)
}

func (s *CompactionPlanHandlerSuite) TestCleanCompaction() {
	s.SetupTest()

	tests := []struct {
		task ctask.CompactionTask
	}{
		{
			ctask.NewMixCompactionTask(
				&datapb.CompactionTask{
					PlanID:        1,
					TriggerID:     1,
					Type:          datapb.CompactionType_MixCompaction,
					State:         datapb.CompactionTaskState_failed,
					NodeID:        1,
					InputSegments: []UniqueID{1, 2},
				},
				nil, s.mockMeta, s.compactionTaskMeta, index.NewTestVersionManager()),
		},
		{
			ctask.NewL0CompactionTask(&datapb.CompactionTask{
				PlanID:        1,
				TriggerID:     1,
				Type:          datapb.CompactionType_Level0DeleteCompaction,
				State:         datapb.CompactionTaskState_failed,
				NodeID:        1,
				InputSegments: []UniqueID{1, 2},
			},
				nil, s.mockMeta, s.compactionTaskMeta),
		},
	}
	for _, test := range tests {
		task := test.task
		s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Once()
		s.mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil)

		s.handler.executingTasks[1] = task
		s.Equal(1, len(s.handler.executingTasks))

		err := s.handler.checkCompaction()
		s.NoError(err)
		s.Equal(0, len(s.handler.executingTasks))
		s.Equal(1, len(s.handler.cleaningTasks))
		s.handler.cleanFailedTasks()
		s.Equal(0, len(s.handler.cleaningTasks))
	}
}

func (s *CompactionPlanHandlerSuite) TestCleanClusteringCompaction() {
	s.SetupTest()

	task := ctask.NewClusteringCompactionTask(
		&datapb.CompactionTask{
			PlanID:        1,
			TriggerID:     1,
			CollectionID:  1001,
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_failed,
			NodeID:        1,
			InputSegments: []UniqueID{1, 2},
		},
		nil, s.mockMeta, s.compactionTaskMeta, nil, nil, nil, s.mockCleaner, s.mockHandler, nil, index.NewTestVersionManager())
	s.mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil)
	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Once()
	s.mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.mockCleaner.EXPECT().CleanPartitionStatsInfo(mock.Anything, mock.Anything).Return(nil)
	s.mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil)

	s.handler.executingTasks[1] = task
	s.Equal(1, len(s.handler.executingTasks))
	s.handler.checkCompaction()
	s.Equal(0, len(s.handler.executingTasks))
	s.Equal(1, len(s.handler.cleaningTasks))
	s.handler.cleanFailedTasks()
	s.Equal(0, len(s.handler.cleaningTasks))
}

func (s *CompactionPlanHandlerSuite) TestCleanClusteringCompactionCommitFail() {
	s.SetupTest()

	cluster := session.NewMockCluster(s.T())
	s.handler.scheduler.(*task.MockGlobalScheduler).EXPECT().Enqueue(mock.Anything).Run(func(t task.Task) {
		if t.GetTaskState() == taskcommon.InProgress {
			t.QueryTaskOnWorker(cluster)
		}
		if t.(ctask.CompactionTask).GetTaskProto().GetState() == datapb.CompactionTaskState_completed {
			t.DropTaskOnWorker(cluster)
		}
	})

	task := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:        1,
		TriggerID:     1,
		CollectionID:  1001,
		Channel:       "ch-1",
		Type:          datapb.CompactionType_ClusteringCompaction,
		State:         datapb.CompactionTaskState_executing,
		NodeID:        1,
		InputSegments: []UniqueID{1, 2},
		ClusteringKeyField: &schemapb.FieldSchema{
			FieldID:         100,
			Name:            ctask.Int64Field,
			IsPrimaryKey:    true,
			DataType:        schemapb.DataType_Int64,
			AutoID:          true,
			IsClusteringKey: true,
		},
	},
		nil, s.mockMeta, s.compactionTaskMeta, nil, nil, nil, s.mockCleaner, s.mockHandler, nil, index.NewTestVersionManager())

	s.mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil)
	s.mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil)
	cluster.EXPECT().QueryCompaction(UniqueID(1), &datapb.CompactionStateRequest{PlanID: 1}).Return(
		&datapb.CompactionPlanResult{
			PlanID: 1,
			State:  datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{
				{
					PlanID:    1,
					SegmentID: 101,
				},
			},
		}, nil).Once()
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil)
	s.mockMeta.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))

	s.handler.submitTask(task)
	s.handler.schedule()
	s.handler.checkCompaction()
	s.Equal(0, len(task.GetTaskProto().GetResultSegments()))

	s.Equal(datapb.CompactionTaskState_failed, task.GetTaskProto().GetState())
	s.Equal(0, len(s.handler.executingTasks))
	s.Equal(1, len(s.handler.cleaningTasks))

	s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return().Once()
	s.mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	s.mockCleaner.EXPECT().CleanPartitionStatsInfo(mock.Anything, mock.Anything).Return(nil)
	s.handler.cleanFailedTasks()
	s.Equal(0, len(s.handler.cleaningTasks))
}

// test inspector should keep clean the failed task until it become cleaned
func (s *CompactionPlanHandlerSuite) TestKeepClean() {
	s.SetupTest()

	tests := []struct {
		task ctask.CompactionTask
	}{
		{
			ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
				PlanID:        1,
				TriggerID:     1,
				Type:          datapb.CompactionType_ClusteringCompaction,
				State:         datapb.CompactionTaskState_failed,
				NodeID:        1,
				InputSegments: []UniqueID{1, 2},
			},
				nil, s.mockMeta, s.compactionTaskMeta, nil, nil, nil, s.mockCleaner, s.mockHandler, nil, index.NewTestVersionManager()),
		},
	}
	for _, test := range tests {
		task := test.task
		s.mockMeta.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(nil)
		s.mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, mock.Anything, mock.Anything).Return()
		s.mockMeta.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		s.mockCleaner.EXPECT().CleanPartitionStatsInfo(mock.Anything, mock.Anything).Return(errors.New("mock error")).Once()
		s.mockCatalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil)

		s.handler.executingTasks[1] = task

		s.Equal(1, len(s.handler.executingTasks))
		s.handler.checkCompaction()
		s.Equal(0, len(s.handler.executingTasks))
		s.Equal(1, len(s.handler.cleaningTasks))
		s.handler.cleanFailedTasks()
		s.Equal(1, len(s.handler.cleaningTasks))
		s.mockCleaner.EXPECT().CleanPartitionStatsInfo(mock.Anything, mock.Anything).Return(nil).Once()
		s.handler.cleanFailedTasks()
		s.Equal(0, len(s.handler.cleaningTasks))
	}
}

func getInsertLogPath(rootPath string, segmentID typeutil.UniqueID) string {
	return metautil.BuildInsertLogPath(rootPath, 10, 100, segmentID, 1000, 10000)
}

func getStatsLogPath(rootPath string, segmentID typeutil.UniqueID) string {
	return metautil.BuildStatsLogPath(rootPath, 10, 100, segmentID, 1000, 10000)
}

func getDeltaLogPath(rootPath string, segmentID typeutil.UniqueID) string {
	return metautil.BuildDeltaLogPath(rootPath, 10, 100, segmentID, 10000)
}

func TestCheckDelay(t *testing.T) {
	handler := &Inspector{}
	t1 := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		StartTime: time.Now().Add(-100 * time.Minute).Unix(),
	}, nil, nil, nil, index.NewTestVersionManager())
	handler.checkDelay(t1)
	t2 := ctask.NewL0CompactionTask(&datapb.CompactionTask{
		StartTime: time.Now().Add(-100 * time.Minute).Unix(),
	}, nil, nil, nil)
	handler.checkDelay(t2)
	t3 := ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
		StartTime: time.Now().Add(-100 * time.Minute).Unix(),
	}, nil, nil, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
	handler.checkDelay(t3)
	t4 := ctask.NewBumpSchemaVersionTask(&datapb.CompactionTask{
		StartTime: time.Now().Add(-100 * time.Minute).Unix(),
	}, nil, nil, nil, index.NewTestVersionManager())
	handler.checkDelay(t4)
}

func TestGetCompactionTasksNum(t *testing.T) {
	queueTasks := NewCompactionQueue(10, DefaultPrioritizer)
	queueTasks.Enqueue(
		ctask.NewMixCompactionTask(&datapb.CompactionTask{
			StartTime:    time.Now().Add(-100 * time.Minute).Unix(),
			CollectionID: 1,
			Type:         datapb.CompactionType_MixCompaction,
		}, nil, nil, nil, index.NewTestVersionManager()),
	)
	queueTasks.Enqueue(
		ctask.NewL0CompactionTask(&datapb.CompactionTask{
			StartTime:    time.Now().Add(-100 * time.Minute).Unix(),
			CollectionID: 1,
			Type:         datapb.CompactionType_Level0DeleteCompaction,
		}, nil, nil, nil),
	)
	queueTasks.Enqueue(
		ctask.NewClusteringCompactionTask(&datapb.CompactionTask{
			StartTime:    time.Now().Add(-100 * time.Minute).Unix(),
			CollectionID: 10,
			Type:         datapb.CompactionType_ClusteringCompaction,
		}, nil, nil, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager()),
	)
	executingTasks := make(map[int64]ctask.CompactionTask, 0)
	executingTasks[1] = ctask.NewMixCompactionTask(&datapb.CompactionTask{
		StartTime:    time.Now().Add(-100 * time.Minute).Unix(),
		CollectionID: 1,
		Type:         datapb.CompactionType_MixCompaction,
	}, nil, nil, nil, index.NewTestVersionManager())
	executingTasks[2] = ctask.NewL0CompactionTask(&datapb.CompactionTask{
		StartTime:    time.Now().Add(-100 * time.Minute).Unix(),
		CollectionID: 10,
		Type:         datapb.CompactionType_Level0DeleteCompaction,
	}, nil, nil, nil)

	handler := &Inspector{
		queueTasks:     queueTasks,
		executingTasks: executingTasks,
	}
	t.Run("no filter", func(t *testing.T) {
		i := handler.getCompactionTasksNum()
		assert.Equal(t, 5, i)
	})
	t.Run("collection id filter", func(t *testing.T) {
		i := handler.getCompactionTasksNum(CollectionIDCompactionTaskFilter(1))
		assert.Equal(t, 3, i)
	})
	t.Run("l0 compaction filter", func(t *testing.T) {
		i := handler.getCompactionTasksNum(L0CompactionCompactionTaskFilter())
		assert.Equal(t, 2, i)
	})
	t.Run("collection id and l0 compaction filter", func(t *testing.T) {
		i := handler.getCompactionTasksNum(CollectionIDCompactionTaskFilter(1), L0CompactionCompactionTaskFilter())
		assert.Equal(t, 1, i)
	})
}

func (s *CompactionPlanHandlerSuite) TestAdmitCompactionTask_BumpSchemaVersionCompaction() {
	s.SetupTest()
	s.mockMeta.EXPECT().CheckAndSetSegmentsCompacting(mock.Anything, mock.Anything).Return(true, true).Maybe()
	s.mockMeta.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()

	mockScheduler := task.NewMockGlobalScheduler(s.T())
	mockScheduler.EXPECT().Enqueue(mock.Anything).Maybe()
	handler := NewCompactionInspector(s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, nil, s.mockAlloc, nil, mockScheduler, mockScheduler, index.NewTestVersionManager())

	t := &datapb.CompactionTask{
		TriggerID: 1,
		PlanID:    10,
		Channel:   "ch-1",
		Type:      datapb.CompactionType_BumpSchemaVersionCompaction,
	}

	compactTask, err := handler.admitCompactionTask(t)
	s.NoError(err)
	s.NotNil(compactTask)
	s.Equal(datapb.CompactionType_BumpSchemaVersionCompaction, compactTask.GetTaskProto().GetType())
}

func (s *CompactionPlanHandlerSuite) TestAdmitCompactionTaskRejectsSnapshotProtectedInputs() {
	tests := []struct {
		name  string
		block func(*snapshot.SnapshotMeta)
	}{
		{
			name: "collection snapshot block",
			block: func(snapshotMeta *snapshot.SnapshotMeta) {
				snapshotMeta.SetSnapshotPending(100)
			},
		},
		{
			name: "segment snapshot protection",
			block: func(snapshotMeta *snapshot.SnapshotMeta) {
				snapshotMeta.SegmentProtectionUntil[1] = uint64(time.Now().Add(time.Hour).Unix())
			},
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			snapshotMeta := snapshot.CreateTestSnapshotMetaLoaded(s.T())
			test.block(snapshotMeta)
			store := metacache.NewMetaStore(nil)
			mt := &meta.Meta{
				Segments:  meta.NewSegmentsInfo(store),
				MetaStore: store,
			}
			mt.CompactionProtection = snapshotMeta
			mt.Segments.SetSegment(1, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: 100,
				State:        commonpb.SegmentState_Flushed,
				Level:        datapb.SegmentLevel_L1,
			}})
			inspector := NewCompactionInspector(mt, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())

			compactTask, err := inspector.admitCompactionTask(&datapb.CompactionTask{
				PlanID:        10,
				CollectionID:  100,
				Type:          datapb.CompactionType_MixCompaction,
				InputSegments: []int64{1},
			})

			s.Nil(compactTask)
			s.ErrorIs(err, merr.ErrCompactionBlocked)
			s.False(mt.IsSegmentCompacting(1))
		})
	}
}

func (s *CompactionPlanHandlerSuite) TestAdmitCompactionTask_UnknownType() {
	s.SetupTest()

	mockScheduler := task.NewMockGlobalScheduler(s.T())
	handler := NewCompactionInspector(s.mockMeta, s.compactionTaskMeta, nil, nil, nil, nil, nil, s.mockAlloc, nil, mockScheduler, mockScheduler, index.NewTestVersionManager())

	t := &datapb.CompactionTask{
		TriggerID: 2,
		PlanID:    20,
		Channel:   "ch-1",
		Type:      datapb.CompactionType(9999),
	}

	compactTask, err := handler.admitCompactionTask(t)
	s.Nil(compactTask)
	s.Error(err)
	s.True(errors.Is(err, merr.ErrIllegalCompactionPlan))
}

func assertExecutingIndexConsistent(t *testing.T, inspector *Inspector) {
	t.Helper()
	inspector.executingGuard.RLock()
	defer inspector.executingGuard.RUnlock()

	indexed := 0
	for ch, byPlan := range inspector.executingTasksByChannel {
		require.NotEmpty(t, byPlan, "channel %s must not keep an empty executing bucket", ch)
		indexed += len(byPlan)
		for planID, tk := range byPlan {
			cur, ok := inspector.executingTasks[planID]
			require.True(t, ok, "executingTasksByChannel[%s][%d] missing from executingTasks", ch, planID)
			require.Equal(t, cur, tk)
			require.Equal(t, ch, tk.GetTaskProto().GetChannel())
		}
	}
	require.Equal(t, len(inspector.executingTasks), indexed)
}

func TestInspector_RemoveTasksByChannel_SecondaryIndexAndConcurrency(t *testing.T) {
	t.Run("removes only target channel, updates gauges, and never calls scheduler.RemoveTask", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		// MockGlobalScheduler only permits Enqueue (any unexpected RemoveTask call fails the test).
		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).Return().Times(2)

		inspector := NewCompactionInspector(mt, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())

		makeMix := func(planID, nodeID int64, ch string) ctask.CompactionTask {
			return ctask.NewMixCompactionTask(&datapb.CompactionTask{
				PlanID:  planID,
				Type:    datapb.CompactionType_MixCompaction,
				Channel: ch,
				NodeID:  nodeID,
				State:   datapb.CompactionTaskState_pipelining,
			}, nil, mt, plans, index.NewTestVersionManager())
		}

		pendingBefore := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_MixCompaction.String(), metrics.Pending))
		execNode7Before := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			"7", datapb.CompactionType_MixCompaction.String(), metrics.Executing))
		execNode8Before := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			"8", datapb.CompactionType_MixCompaction.String(), metrics.Executing))

		require.NoError(t, inspector.submitTask(makeMix(101, meta.NullNodeID, "ch-drop")))
		require.NoError(t, inspector.submitTask(makeMix(102, meta.NullNodeID, "ch-keep")))
		inspector.restoreTask(makeMix(201, 7, "ch-drop"))
		inspector.restoreTask(makeMix(202, 8, "ch-keep"))
		assertExecutingIndexConsistent(t, inspector)

		// Zero-hit fast path must leave everything untouched.
		inspector.RemoveTasksByChannel("ch-nonexistent")
		require.Equal(t, 2, inspector.queueTasks.Len())
		require.Len(t, inspector.executingTasks, 2)
		assertExecutingIndexConsistent(t, inspector)

		// Target channel removal drops queued + executing tasks on ch-drop only.
		inspector.RemoveTasksByChannel("ch-drop")
		require.Equal(t, 1, inspector.queueTasks.Len())
		require.Nil(t, inspector.getCompactionTask(101))
		require.Nil(t, inspector.getCompactionTask(201))
		require.NotNil(t, inspector.getCompactionTask(102))
		require.NotNil(t, inspector.getCompactionTask(202))
		assertExecutingIndexConsistent(t, inspector)

		require.Equal(t, pendingBefore+1, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_MixCompaction.String(), metrics.Pending)))
		require.Equal(t, execNode7Before, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			"7", datapb.CompactionType_MixCompaction.String(), metrics.Executing)))
		require.Equal(t, execNode8Before+1, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			"8", datapb.CompactionType_MixCompaction.String(), metrics.Executing)))
	})

	t.Run("executingTasksByChannel stays consistent across schedule checkCompaction and AbortRestoreCompactions", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).Return().Maybe()
		mockSched.EXPECT().AbortAndRemoveTask(int64(302)).Return().Once()

		inspector := NewCompactionInspector(mt, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())

		// 1. schedule() moves queued task into executingTasks and executingTasksByChannel.
		mixProto := &datapb.CompactionTask{
			PlanID:  301,
			Type:    datapb.CompactionType_MixCompaction,
			Channel: "ch-a",
			State:   datapb.CompactionTaskState_completed,
			NodeID:  1,
		}
		require.NoError(t, plans.SaveCompactionTask(ctx, mixProto))
		require.NoError(t, inspector.submitTask(ctask.NewMixCompactionTask(mixProto, nil, mt, plans, index.NewTestVersionManager())))
		require.Len(t, inspector.schedule(), 1)
		assertExecutingIndexConsistent(t, inspector)

		// 2. checkCompaction() detaches completed task from both maps.
		require.NoError(t, inspector.checkCompaction())
		require.Empty(t, inspector.executingTasks)
		assertExecutingIndexConsistent(t, inspector)

		// 3. AbortRestoreCompactions() detaches restore task from both maps.
		restoreProto := &datapb.CompactionTask{
			TriggerID:     77,
			PlanID:        302,
			Type:          datapb.CompactionType_RestoreLevel0DeleteCompaction,
			Channel:       "ch-restore",
			State:         datapb.CompactionTaskState_executing,
			NodeID:        1,
			InputSegments: []int64{9001},
		}
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 9001, CollectionID: 100, State: commonpb.SegmentState_Flushed, InsertChannel: "ch-restore",
		})))
		mt.SetSegmentsCompacting(ctx, []int64{9001}, true)
		require.NoError(t, plans.SaveCompactionTask(ctx, restoreProto))
		inspector.restoreTask(ctask.NewL0CompactionTask(restoreProto, nil, mt, plans))
		assertExecutingIndexConsistent(t, inspector)

		require.NoError(t, inspector.AbortRestoreCompactions(ctx, 77))
		require.Empty(t, inspector.executingTasks)
		assertExecutingIndexConsistent(t, inspector)
		require.False(t, mt.GetSegment(ctx, 9001).IsCompacting)
	})

	t.Run("concurrent RemoveTasksByChannel schedule and AbortRestoreCompactions under race", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).Return().Maybe()
		mockSched.EXPECT().AbortAndRemoveTask(mock.Anything).Return().Maybe()

		inspector := NewCompactionInspector(mt, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(0, LevelPrioritizer)

		for i := 0; i < 40; i++ {
			plan := &datapb.CompactionTask{
				TriggerID: 88,
				PlanID:    int64(400 + i),
				Type:      datapb.CompactionType_RestoreLevel0DeleteCompaction,
				Channel:   fmt.Sprintf("ch-race-%d", i%4),
				State:     datapb.CompactionTaskState_pipelining,
				NodeID:    meta.NullNodeID,
			}
			require.NoError(t, plans.SaveCompactionTask(ctx, plan))
			require.NoError(t, inspector.submitTask(ctask.NewL0CompactionTask(plan, nil, mt, plans)))
		}

		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				inspector.schedule()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				inspector.RemoveTasksByChannel(fmt.Sprintf("ch-race-%d", i%4))
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				_ = inspector.AbortRestoreCompactions(ctx, 88)
			}
		}()
		wg.Wait()
		assertExecutingIndexConsistent(t, inspector)
		assertQueueInvariants(t, inspector.queueTasks)
	})
}

func TestSchedule_DeferredL0AndVisibilityInvariants(t *testing.T) {
	newL0 := func(triggerID, planID int64, ch string, mt meta.CompactionMeta, plans *ctask.CompactionTaskMeta) ctask.CompactionTask {
		return ctask.NewL0CompactionTask(&datapb.CompactionTask{
			TriggerID: triggerID,
			PlanID:    planID,
			Type:      datapb.CompactionType_Level0DeleteCompaction,
			Channel:   ch,
			State:     datapb.CompactionTaskState_pipelining,
			NodeID:    meta.NullNodeID,
		}, nil, mt, plans)
	}

	t.Run("manual trigger query visibility stays intact during blocked deferred L0 save and batch handoff", func(t *testing.T) {
		ctx := t.Context()
		const triggerID = int64(9001)

		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet("ch-defer")).Maybe()

		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).Return().Times(2)

		inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(10, DefaultPrioritizer)

		require.NoError(t, inspector.submitTask(newL0(triggerID, 1, "ch-defer", mockMeta, plans)))
		require.NoError(t, inspector.submitTask(newL0(triggerID, 2, "ch-ok-1", mockMeta, plans)))
		require.NoError(t, inspector.submitTask(newL0(triggerID, 3, "ch-ok-2", mockMeta, plans)))

		saveEntered := make(chan struct{})
		saveRelease := make(chan struct{})
		var origSave func(*ctask.CompactionTaskMeta, context.Context, *datapb.CompactionTask) error
		savePatch := mockey.Mock((*ctask.CompactionTaskMeta).SaveCompactionTask).To(
			func(m *ctask.CompactionTaskMeta, c context.Context, tk *datapb.CompactionTask) error {
				if tk.GetPlanID() == 1 {
					close(saveEntered)
					<-saveRelease
				}
				return origSave(m, c, tk)
			}).Origin(&origSave).Build()
		defer savePatch.UnPatch()

		handoffEntered := make(chan struct{})
		handoffRelease := make(chan struct{})
		var handoffOnce atomic.Bool
		var origSelect func(*CompactionQueue, func(ctask.CompactionTask) bool, func([]ctask.CompactionTask)) []ctask.CompactionTask
		selectPatch := mockey.Mock((*CompactionQueue).selectForSchedule).To(
			func(q *CompactionQueue, shouldSelect func(ctask.CompactionTask) bool, onSelected func([]ctask.CompactionTask)) []ctask.CompactionTask {
				res := origSelect(q, shouldSelect, onSelected)
				if len(res) == 2 && handoffOnce.CompareAndSwap(false, true) {
					close(handoffEntered)
					<-handoffRelease
				}
				return res
			}).Origin(&origSelect).Build()
		defer selectPatch.UnPatch()

		schedDone := make(chan []ctask.CompactionTask, 1)
		go func() {
			schedDone <- inspector.schedule()
		}()

		// Barrier 1: Save(A) is blocked; schedulable tasks (and A) remain visible in queueTasks.
		<-saveEntered
		require.Equal(t, 3, inspector.GetCompactionTasksNumBySignalID(triggerID))
		require.Equal(t, 3, inspector.getCompactionTasksNum(L0CompactionCompactionTaskFilter()))
		require.True(t, inspector.HasCompactionTask(2))
		require.True(t, inspector.HasCompactionTask(3))

		// Release Save(A); freeze right after selectForSchedule popped [2, 3] before executingTasks commit.
		close(saveRelease)
		<-handoffEntered
		require.Equal(t, 0, inspector.queueTasks.Len())
		require.Equal(t, 2, inspector.GetCompactionTasksNumBySignalID(triggerID), "in-flight handoff tasks must stay visible with zero gap")
		require.Equal(t, 2, inspector.getCompactionTasksNum(L0CompactionCompactionTaskFilter()))
		require.True(t, inspector.HasCompactionTask(2))
		require.True(t, inspector.HasCompactionTask(3))
		maxTaskKey := Params.DataCoordCfg.CompactionMaxTaskNum.Key
		require.NoError(t, paramtable.Get().Save(maxTaskKey, "2"))
		require.True(t, inspector.isFull(), "isFull must include in-flight schedule handoff tasks")
		paramtable.Get().Reset(maxTaskKey)

		// Release handoff; tasks commit to executingTasks with no double-counting.
		close(handoffRelease)
		selected := <-schedDone
		require.Len(t, selected, 2)
		require.Equal(t, 2, inspector.GetCompactionTasksNumBySignalID(triggerID))
		require.Equal(t, 2, inspector.getCompactionTasksNum(L0CompactionCompactionTaskFilter()))
		assertExecutingIndexConsistent(t, inspector)
	})

	t.Run("deferred L0 dropped during blocked Save is never resurrected and Pending gauge is not double-decremented", func(t *testing.T) {
		// Sub-case A: second deferred L0 is dropped while first deferred L0 Save is blocked.
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		var deferChannels atomic.Value
		deferChannels.Store(typeutil.NewSet("ch-a", "ch-b"))
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).RunAndReturn(func([]int64) typeutil.Set[string] {
			return deferChannels.Load().(typeutil.Set[string])
		}).Maybe()

		mockSched := task.NewMockGlobalScheduler(t)
		inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(10, DefaultPrioritizer)

		pendingBefore := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending))

		require.NoError(t, inspector.submitTask(newL0(1, 11, "ch-a", mockMeta, plans)))
		require.NoError(t, inspector.submitTask(newL0(1, 12, "ch-b", mockMeta, plans)))

		firstEntered := make(chan string, 1)
		firstRelease := make(chan struct{})
		var firstPicked atomic.Bool
		var saveCalls atomic.Int32
		var origSave func(*ctask.CompactionTaskMeta, context.Context, *datapb.CompactionTask) error
		savePatch := mockey.Mock((*ctask.CompactionTaskMeta).SaveCompactionTask).To(
			func(m *ctask.CompactionTaskMeta, c context.Context, tk *datapb.CompactionTask) error {
				saveCalls.Add(1)
				if firstPicked.CompareAndSwap(false, true) {
					firstEntered <- tk.GetChannel()
					<-firstRelease
					return origSave(m, c, tk)
				}
				return merr.ErrServiceUnavailable
			}).Origin(&origSave).Build()

		schedDone := make(chan []ctask.CompactionTask, 1)
		go func() {
			schedDone <- inspector.schedule()
		}()

		firstCh := <-firstEntered
		otherCh := "ch-b"
		if firstCh == "ch-b" {
			otherCh = "ch-a"
		}
		inspector.RemoveTasksByChannel(otherCh)
		close(firstRelease)
		require.Empty(t, <-schedDone)
		savePatch.UnPatch()

		require.Equal(t, int32(1), saveCalls.Load(), "already-dropped deferred L0 must be skipped before Save")
		require.Zero(t, inspector.queueTasks.Len(), "dropped deferred L0 must not resurrect into queueTasks")
		assertQueueInvariants(t, inspector.queueTasks)

		// Sub-case B: deferred L0 is dropped while its own Save is in-flight and Save fails.
		deferChannels.Store(typeutil.NewSet("ch-c"))
		require.NoError(t, inspector.submitTask(newL0(1, 13, "ch-c", mockMeta, plans)))

		saveCEntered := make(chan struct{})
		saveCRelease := make(chan struct{})
		saveCPatch := mockey.Mock((*ctask.CompactionTaskMeta).SaveCompactionTask).To(
			func(m *ctask.CompactionTaskMeta, c context.Context, tk *datapb.CompactionTask) error {
				close(saveCEntered)
				<-saveCRelease
				return merr.ErrServiceUnavailable
			}).Build()

		schedCDone := make(chan []ctask.CompactionTask, 1)
		go func() {
			schedCDone <- inspector.schedule()
		}()

		<-saveCEntered
		inspector.RemoveTasksByChannel("ch-c")
		close(saveCRelease)
		require.Empty(t, <-schedCDone)
		saveCPatch.UnPatch()

		require.Zero(t, inspector.queueTasks.Len(), "failed Save on dropped deferred L0 must not re-enqueue it")
		assertQueueInvariants(t, inspector.queueTasks)

		// Lifting deferral must NOT schedule any dropped task (mockSched expects 0 Enqueue calls).
		deferChannels.Store(typeutil.NewSet[string]())
		require.Empty(t, inspector.schedule())
		require.Zero(t, inspector.queueTasks.Len())
		require.Empty(t, inspector.executingTasks)
		require.Equal(t, pendingBefore, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending)),
			"Pending gauge must return exactly to baseline without double-decrement")
	})

	t.Run("deferred L0 preserves full-queue capacity during blocked Save and never loses task on Save failure", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet("ch-cap-a", "ch-cap-b")).Maybe()

		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).Return().Once()

		inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(2, DefaultPrioritizer)

		pendingBefore := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending))

		require.NoError(t, inspector.submitTask(newL0(1, 21, "ch-cap-a", mockMeta, plans)))
		require.NoError(t, inspector.submitTask(newL0(1, 22, "ch-cap-b", mockMeta, plans)))

		saveFirstEntered := make(chan struct{})
		saveFirstRelease := make(chan struct{})
		var firstPlan atomic.Int64
		var failSecond atomic.Bool
		failSecond.Store(true)
		var origSave func(*ctask.CompactionTaskMeta, context.Context, *datapb.CompactionTask) error
		savePatch := mockey.Mock((*ctask.CompactionTaskMeta).SaveCompactionTask).To(
			func(m *ctask.CompactionTaskMeta, c context.Context, tk *datapb.CompactionTask) error {
				if firstPlan.CompareAndSwap(0, tk.GetPlanID()) {
					close(saveFirstEntered)
					<-saveFirstRelease
					return origSave(m, c, tk)
				}
				if failSecond.Load() {
					return merr.ErrServiceUnavailable
				}
				return origSave(m, c, tk)
			}).Origin(&origSave).Build()
		defer savePatch.UnPatch()

		schedDone := make(chan []ctask.CompactionTask, 1)
		go func() {
			schedDone <- inspector.schedule()
		}()

		// While the first deferred Save is blocked, capacity=2 must stay full so new enqueues fail with errFull.
		<-saveFirstEntered
		require.ErrorIs(t, inspector.submitTask(newL0(2, 23, "ch-other", mockMeta, plans)), errFull)
		require.ErrorIs(t, inspector.submitTask(newL0(2, 24, "ch-other-2", mockMeta, plans)), errFull)
		require.Equal(t, 2, inspector.queueTasks.Len())

		// Let first Save succeed and second Save fail: second deferred L0 must stay queued without losing its slot.
		close(saveFirstRelease)
		require.Empty(t, <-schedDone)
		require.Equal(t, 1, inspector.queueTasks.Len())
		secondPlan := int64(21)
		if firstPlan.Load() == 21 {
			secondPlan = 22
		}
		require.True(t, inspector.HasCompactionTask(secondPlan), "failed-save deferred L0 must remain in queueTasks")
		assertQueueInvariants(t, inspector.queueTasks)

		// Even when a new schedulable task fills the freed slot, retrying schedule saves the remaining deferred L0
		// cleanly and dispatches the new task without leaking Pending gauge.
		require.NoError(t, inspector.submitTask(newL0(2, 23, "ch-other", mockMeta, plans)))
		require.Equal(t, 2, inspector.queueTasks.Len())
		failSecond.Store(false)
		selected := inspector.schedule()
		require.Len(t, selected, 1)
		require.Equal(t, int64(23), selected[0].GetTaskProto().GetPlanID())
		require.Zero(t, inspector.queueTasks.Len())
		require.Equal(t, pendingBefore, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending)))
	})

	t.Run("deferred L0 Save succeeding after concurrent RemoveTasksByChannel still enters cleaningTasks and decrements Pending once", func(t *testing.T) {
		ctx := t.Context()
		const triggerID, planID, segID = int64(9002), int64(31), int64(3101)
		const ch = "ch-defer-save-succeed-after-drop"

		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: segID, CollectionID: 100, State: commonpb.SegmentState_Flushed, InsertChannel: ch,
		})))
		mt.SetSegmentsCompacting(ctx, []int64{segID}, true)

		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet(ch)).Maybe()
		var unlocked atomic.Int32
		mockMeta.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{segID}, false).RunAndReturn(func(ctx context.Context, segs []int64, compacting bool) {
			unlocked.Add(1)
			mt.SetSegmentsCompacting(ctx, segs, compacting)
		}).Once()

		mockSched := task.NewMockGlobalScheduler(t)
		inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(10, DefaultPrioritizer)

		pendingBefore := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending))

		plan := &datapb.CompactionTask{
			TriggerID:     triggerID,
			PlanID:        planID,
			Type:          datapb.CompactionType_Level0DeleteCompaction,
			Channel:       ch,
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{segID},
		}
		require.NoError(t, plans.SaveCompactionTask(ctx, plan))
		require.NoError(t, inspector.submitTask(ctask.NewL0CompactionTask(plan, nil, mockMeta, plans)))

		saveEntered := make(chan struct{})
		saveRelease := make(chan struct{})
		var blockedOnce atomic.Bool
		var origSave func(*ctask.CompactionTaskMeta, context.Context, *datapb.CompactionTask) error
		savePatch := mockey.Mock((*ctask.CompactionTaskMeta).SaveCompactionTask).To(
			func(m *ctask.CompactionTaskMeta, c context.Context, tk *datapb.CompactionTask) error {
				if tk.GetPlanID() == planID && tk.GetState() == datapb.CompactionTaskState_failed && blockedOnce.CompareAndSwap(false, true) {
					close(saveEntered)
					<-saveRelease
				}
				return origSave(m, c, tk)
			}).Origin(&origSave).Build()
		defer savePatch.UnPatch()

		schedDone := make(chan []ctask.CompactionTask, 1)
		go func() {
			schedDone <- inspector.schedule()
		}()

		<-saveEntered
		// Concurrent channel drop removes item from queueTasks and decrements Pending once.
		inspector.RemoveTasksByChannel(ch)
		require.Zero(t, inspector.queueTasks.Len())
		require.Equal(t, pendingBefore, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending)))

		// Release Save() so it succeeds and persists State=failed.
		close(saveRelease)
		require.Empty(t, <-schedDone)

		// Persisted failed task MUST still enter cleaningTasks, while Pending is NOT double-decremented.
		require.Equal(t, pendingBefore, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending)),
			"Pending gauge must not be double-decremented")
		inspector.cleaningGuard.RLock()
		_, inCleaning := inspector.cleaningTasks[planID]
		inspector.cleaningGuard.RUnlock()
		require.True(t, inCleaning, "persisted failed deferred L0 must enter cleaningTasks even when RemoveTasksByChannel won dequeue")

		// cleanFailedTasks drives the persisted failed record to cleaned and unlocks segment once.
		inspector.cleanFailedTasks()
		require.Equal(t, int32(1), unlocked.Load())
		require.False(t, mt.GetSegment(ctx, segID).IsCompacting)
		persisted := plans.GetCompactionTasksByTriggerID(triggerID)
		require.Len(t, persisted, 1)
		require.Equal(t, datapb.CompactionTaskState_cleaned, persisted[0].GetState())
		require.Equal(t, datapb.CompactionTaskState_failed, persisted[0].GetTerminalState())
	})

	t.Run("channel dropped during Enqueue of earlier batch task prevents Enqueue of later batch task", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet[string]()).Maybe()

		enqueueAEntered := make(chan struct{})
		enqueueARelease := make(chan struct{})
		var enqueuedIDs []int64
		var enqueuedMu sync.Mutex

		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).RunAndReturn(func(tk task.Task) {
			id := tk.GetTaskID()
			enqueuedMu.Lock()
			enqueuedIDs = append(enqueuedIDs, id)
			enqueuedMu.Unlock()
			if id == 41 {
				close(enqueueAEntered)
				<-enqueueARelease
			}
		}).Once()

		inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
		inspector.queueTasks = NewCompactionQueue(10, DefaultPrioritizer)

		pendingBefore := testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending))

		// Plan 41 (chA) has higher priority than Plan 42 (chB) under DefaultPrioritizer.
		require.NoError(t, inspector.submitTask(newL0(1, 41, "ch-batch-a", mockMeta, plans)))
		require.NoError(t, inspector.submitTask(newL0(1, 42, "ch-batch-b", mockMeta, plans)))

		schedDone := make(chan []ctask.CompactionTask, 1)
		go func() {
			schedDone <- inspector.schedule()
		}()

		<-enqueueAEntered

		// Run RemoveTasksByChannel(chB) concurrently while schedule() is blocked in Enqueue(41).
		// Wait until chB is recorded in pass.dropped (WITHOUT waiting for RemoveTasksByChannel to finish).
		removeDone := make(chan struct{})
		go func() {
			defer close(removeDone)
			inspector.RemoveTasksByChannel("ch-batch-b")
		}()

		require.Eventually(t, func() bool {
			inspector.schedulePassMu.Lock()
			defer inspector.schedulePassMu.Unlock()
			for pass := range inspector.activeSchedulePasses {
				if _, ok := pass.dropped["ch-batch-b"]; ok {
					return true
				}
			}
			return false
		}, 5*time.Second, time.Millisecond, "ch-batch-b must be marked dropped in active schedulePass while Enqueue(A) is blocked")

		close(enqueueARelease)
		selected := <-schedDone
		<-removeDone

		require.Len(t, selected, 1)
		require.Equal(t, int64(41), selected[0].GetTaskProto().GetPlanID())
		enqueuedMu.Lock()
		require.Equal(t, []int64{41}, enqueuedIDs, "dropped channel task B must never be enqueued")
		enqueuedMu.Unlock()
		require.False(t, inspector.HasCompactionTask(42))
		require.True(t, inspector.HasCompactionTask(41))
		assertExecutingIndexConsistent(t, inspector)
		require.Equal(t, pendingBefore, testutil.ToFloat64(metrics.DataCoordCompactionTaskNum.WithLabelValues(
			fmt.Sprintf("%d", meta.NullNodeID), datapb.CompactionType_Level0DeleteCompaction.String(), metrics.Pending)),
			"Pending gauge for A and dropped B must each be decremented strictly once")
	})

	t.Run("isFull deduplicates tasks moving from queueTasks into activeSchedulePasses", func(t *testing.T) {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)

		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet[string]()).Maybe()

		mockSched := task.NewMockGlobalScheduler(t)
		mockSched.EXPECT().Enqueue(mock.Anything).Return().Times(4)

		maxTaskKey := Params.DataCoordCfg.CompactionMaxTaskNum.Key
		require.NoError(t, paramtable.Get().Save(maxTaskKey, "3"))
		defer paramtable.Get().Reset(maxTaskKey)

		// Sub-case (a): Pause right after fast-path queueTasks.Len() read while
		// schedule() registers a pass and pops both tasks into activeSchedulePasses.
		// seq1 != seq2 must bypass the fast path and fall back to deduplication -> false (2 < 3).
		{
			inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
			inspector.queueTasks = NewCompactionQueue(10, DefaultPrioritizer)
			require.NoError(t, inspector.submitTask(newL0(1, 51, "ch-full-fast-1", mockMeta, plans)))
			require.NoError(t, inspector.submitTask(newL0(1, 52, "ch-full-fast-2", mockMeta, plans)))

			afterQLen := make(chan struct{})
			resumeFast := make(chan struct{})
			var pausedLen atomic.Bool
			var origLen func(*CompactionQueue) int
			lenPatch := mockey.Mock((*CompactionQueue).Len).To(func(q *CompactionQueue) int {
				n := origLen(q)
				if q == inspector.queueTasks && pausedLen.CompareAndSwap(false, true) {
					close(afterQLen)
					<-resumeFast
				}
				return n
			}).Origin(&origLen).Build()

			inHandoff := make(chan struct{})
			releaseSchedule := make(chan struct{})
			var pausedSelect atomic.Bool
			var origSelect func(*CompactionQueue, func(ctask.CompactionTask) bool, func([]ctask.CompactionTask)) []ctask.CompactionTask
			selectPatch := mockey.Mock((*CompactionQueue).selectForSchedule).To(
				func(q *CompactionQueue, shouldSelect func(ctask.CompactionTask) bool, onSelected func([]ctask.CompactionTask)) []ctask.CompactionTask {
					res := origSelect(q, shouldSelect, onSelected)
					if len(res) == 2 && pausedSelect.CompareAndSwap(false, true) {
						close(inHandoff)
						<-releaseSchedule
					}
					return res
				}).Origin(&origSelect).Build()

			isFullRes := make(chan bool, 1)
			go func() {
				isFullRes <- inspector.isFull()
			}()
			<-afterQLen

			schedDone := make(chan []ctask.CompactionTask, 1)
			go func() {
				schedDone <- inspector.schedule()
			}()
			<-inHandoff

			close(resumeFast)
			require.False(t, <-isFullRes, "fast-path seq mismatch must fall back to deduplication and return false for 2 < 3")

			close(releaseSchedule)
			require.Len(t, <-schedDone, 2)
			lenPatch.UnPatch()
			selectPatch.UnPatch()
		}

		// Sub-case (b): Pause inside slow-path right after queueTasks scan while
		// schedule() pops both tasks into activeSchedulePasses -> seen deduplication returns false (2 < 3).
		{
			inspector := NewCompactionInspector(mockMeta, plans, nil, nil, nil, nil, nil, nil, nil, mockSched, nil, index.NewTestVersionManager())
			inspector.queueTasks = NewCompactionQueue(10, DefaultPrioritizer)
			require.NoError(t, inspector.submitTask(newL0(1, 53, "ch-full-slow-1", mockMeta, plans)))
			require.NoError(t, inspector.submitTask(newL0(1, 54, "ch-full-slow-2", mockMeta, plans)))

			// Hold a dummy pass in activeSchedulePasses so isFull() takes the slow path directly.
			dummyPass := &schedulePass{}
			inspector.schedulePassMu.Lock()
			inspector.activeSchedulePasses[dummyPass] = struct{}{}
			inspector.schedulePassMu.Unlock()

			afterQueueScan := make(chan struct{})
			resumeIsFull := make(chan struct{})
			var pausedCollect atomic.Bool
			var origCollect func(*Inspector) []ctask.CompactionTask
			collectPatch := mockey.Mock((*Inspector).collectInFlightScheduleTasks).To(
				func(ins *Inspector) []ctask.CompactionTask {
					if pausedCollect.CompareAndSwap(false, true) {
						close(afterQueueScan)
						<-resumeIsFull
					}
					return origCollect(ins)
				}).Origin(&origCollect).Build()

			inHandoff := make(chan struct{})
			releaseSchedule := make(chan struct{})
			var pausedSelect atomic.Bool
			var origSelect func(*CompactionQueue, func(ctask.CompactionTask) bool, func([]ctask.CompactionTask)) []ctask.CompactionTask
			selectPatch := mockey.Mock((*CompactionQueue).selectForSchedule).To(
				func(q *CompactionQueue, shouldSelect func(ctask.CompactionTask) bool, onSelected func([]ctask.CompactionTask)) []ctask.CompactionTask {
					res := origSelect(q, shouldSelect, onSelected)
					if len(res) == 2 && pausedSelect.CompareAndSwap(false, true) {
						close(inHandoff)
						<-releaseSchedule
					}
					return res
				}).Origin(&origSelect).Build()

			isFullRes := make(chan bool, 1)
			go func() {
				isFullRes <- inspector.isFull()
			}()
			<-afterQueueScan

			schedDone := make(chan []ctask.CompactionTask, 1)
			go func() {
				schedDone <- inspector.schedule()
			}()
			<-inHandoff

			close(resumeIsFull)
			require.False(t, <-isFullRes, "slow-path must not double-count tasks moving from queueTasks into activeSchedulePasses")

			close(releaseSchedule)
			require.Len(t, <-schedDone, 2)
			collectPatch.UnPatch()
			selectPatch.UnPatch()

			inspector.schedulePassMu.Lock()
			delete(inspector.activeSchedulePasses, dummyPass)
			inspector.schedulePassMu.Unlock()

			// Control case 1: 3 distinct tasks across executing (2) + queue (1) with maxTaskNum=3 -> true.
			require.NoError(t, inspector.submitTask(newL0(1, 55, "ch-full-slow-3", mockMeta, plans)))
			require.True(t, inspector.isFull(), "isFull must return true when distinct tasks across stages reach maxTaskNum")

			// Control case 2: maxTaskNum <= 0 (unlimited) -> false while queue is below capacity.
			require.NoError(t, paramtable.Get().Save(maxTaskKey, "0"))
			require.False(t, inspector.isFull(), "isFull must return false when maxTaskNum <= 0 and queue is below capacity")
		}
	})
}

func BenchmarkInspector_RemoveTasksByChannel(b *testing.B) {
	b.Run("ZeroHit_10kQueued_1kExecuting", func(b *testing.B) {
		inspector := NewCompactionInspector(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		inspector.queueTasks = NewCompactionQueue(0, LevelPrioritizer)
		for i := 0; i < 10000; i++ {
			_ = inspector.queueTasks.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-q-%d", i%1000)))
		}
		for i := 0; i < 1000; i++ {
			inspector.addExecutingTaskLocked(newTestQueueMixTask(int64(20000+i), fmt.Sprintf("ch-e-%d", i%500)))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			inspector.RemoveTasksByChannel("ch-missing")
		}
		b.StopTimer()
		if got := inspector.queueTasks.Len(); got != 10000 {
			b.Fatalf("expected 10000 queued tasks remaining, got %d", got)
		}
		if got := len(inspector.executingTasks); got != 1000 {
			b.Fatalf("expected 1000 executing tasks remaining, got %d", got)
		}
	})

	b.Run("Sparse_10kQueued_1kExecuting", func(b *testing.B) {
		inspector := NewCompactionInspector(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		inspector.queueTasks = NewCompactionQueue(0, LevelPrioritizer)
		for i := 0; i < 10000; i++ {
			_ = inspector.queueTasks.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-q-%d", i%1000)))
		}
		for i := 0; i < 1000; i++ {
			inspector.addExecutingTaskLocked(newTestQueueMixTask(int64(20000+i), fmt.Sprintf("ch-e-%d", i%500)))
		}
		qReinsert := []ctask.CompactionTask{
			newTestQueueMixTask(90001, "ch-target"),
			newTestQueueMixTask(90002, "ch-target"),
		}
		eReinsert := []ctask.CompactionTask{
			newTestQueueMixTask(90003, "ch-target"),
			newTestQueueMixTask(90004, "ch-target"),
		}
		for _, tk := range qReinsert {
			_ = inspector.queueTasks.Enqueue(tk)
		}
		for _, tk := range eReinsert {
			inspector.addExecutingTaskLocked(tk)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			inspector.RemoveTasksByChannel("ch-target")
			b.StopTimer()
			if got := inspector.queueTasks.Len(); got != 10000 {
				b.Fatalf("expected 2 queued tasks removed (10000 left), got %d", got)
			}
			if got := len(inspector.executingTasks); got != 1000 {
				b.Fatalf("expected 2 executing tasks removed (1000 left), got %d", got)
			}
			for _, tk := range qReinsert {
				_ = inspector.queueTasks.Enqueue(tk)
			}
			for _, tk := range eReinsert {
				inspector.addExecutingTaskLocked(tk)
			}
			b.StartTimer()
		}
	})

	b.Run("ConcurrentSchedule_ZeroHit_10kBacklog", func(b *testing.B) {
		mockMeta := ctask.NewMockCompactionMeta(b)
		mockMeta.EXPECT().SegmentChangeL0Channels(mock.Anything).Return(typeutil.NewSet[string]()).Maybe()

		inspector := NewCompactionInspector(mockMeta, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		inspector.queueTasks = NewCompactionQueue(0, LevelPrioritizer)
		// 500 executing L0 tasks exclude all 10k queued Mix tasks on every schedule() tick,
		// reproducing heavy schedule contention on a large backlog.
		for i := 0; i < 500; i++ {
			l0 := &ctask.L0CompactionTask{}
			l0.SetTask(&datapb.CompactionTask{
				PlanID:  int64(20000 + i),
				Type:    datapb.CompactionType_Level0DeleteCompaction,
				Channel: fmt.Sprintf("ch-%d", i),
				NodeID:  1,
			})
			inspector.addExecutingTaskLocked(l0)
		}
		for i := 0; i < 10000; i++ {
			_ = inspector.queueTasks.Enqueue(newTestQueueMixTask(int64(i+1), fmt.Sprintf("ch-%d", i%500)))
		}

		stopCh := make(chan struct{})
		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			for {
				select {
				case <-stopCh:
					return
				default:
					inspector.schedule()
				}
			}
		}()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			inspector.RemoveTasksByChannel("ch-missing")
		}
		b.StopTimer()
		close(stopCh)
		<-doneCh
		if got := inspector.queueTasks.Len(); got != 10000 {
			b.Fatalf("expected 10000 queued tasks remaining, got %d", got)
		}
	})
}

func BenchmarkInspector_IsFullBurstAdmission(b *testing.B) {
	runBurst := func(b *testing.B, n int, maxTaskNum int) {
		maxTaskKey := Params.DataCoordCfg.CompactionMaxTaskNum.Key
		if err := paramtable.Get().Save(maxTaskKey, fmt.Sprintf("%d", maxTaskNum)); err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { paramtable.Get().Reset(maxTaskKey) })

		tasks := make([]ctask.CompactionTask, n)
		for i := range tasks {
			tk := &ctask.MixCompactionTask{}
			tk.SetTask(&datapb.CompactionTask{
				PlanID:  int64(i + 1),
				Type:    datapb.CompactionType_SortCompaction,
				Channel: "ch-burst",
				NodeID:  meta.NullNodeID,
			})
			tasks[i] = tk
		}

		inspector := NewCompactionInspector(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		inspector.queueTasks = NewCompactionQueue(n*2, LevelPrioritizer)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := 0; j < n; j++ {
				if inspector.isFull() {
					b.Fatalf("unexpected isFull=true at j=%d (n=%d, maxTaskNum=%d)", j, n, maxTaskNum)
				}
				if err := inspector.queueTasks.Enqueue(tasks[j]); err != nil {
					b.Fatal(err)
				}
			}
			gotFull := inspector.isFull()
			wantFull := maxTaskNum > 0 && n >= maxTaskNum
			if gotFull != wantFull {
				b.Fatalf("final isFull=%v, want %v (n=%d, maxTaskNum=%d)", gotFull, wantFull, n, maxTaskNum)
			}
			b.StopTimer()
			inspector.queueTasks = NewCompactionQueue(n*2, LevelPrioritizer)
			b.StartTimer()
		}
	}

	b.Run("MaxTaskNum_1000", func(b *testing.B) {
		runBurst(b, 1000, 1000)
	})
	b.Run("MaxTaskNum_2000", func(b *testing.B) {
		runBurst(b, 2000, 2000)
	})
	b.Run("Unlimited_2000", func(b *testing.B) {
		runBurst(b, 2000, 0)
	})
}

type mockInspectorCluster struct{ session.Cluster }

type mockInspectorScheduler struct{ task.GlobalScheduler }

func TestInspector_LongLivedSnapshotTTLUnblocksSameChannelL0(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	sm := snapshot.CreateTestSnapshotMetaLoaded(t)
	mt.CompactionProtection = sm

	require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            101,
			CollectionID:  100,
			PartitionID:   1,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L1,
			State:         commonpb.SegmentState_Flushed,
		},
	}))
	require.NoError(t, mt.AddSegment(ctx, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            102,
			CollectionID:  100,
			PartitionID:   1,
			InsertChannel: "ch-1",
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
		},
	}))

	taskMeta := ctask.NewCompactionTaskMetaOverCatalog(mt.Catalog)
	sched := &mockInspectorScheduler{}
	enqPatch := mockey.Mock((*mockInspectorScheduler).Enqueue).Return().Build()
	defer enqPatch.UnPatch()
	inspector := NewCompactionInspector(mt, taskMeta, nil, nil, nil, nil, nil, nil, nil, sched, sched, index.NewTestVersionManager())

	mixProto := &datapb.CompactionTask{
		PlanID:        910,
		TriggerID:     1,
		CollectionID:  100,
		PartitionID:   1,
		Channel:       "ch-1",
		Type:          datapb.CompactionType_MixCompaction,
		State:         datapb.CompactionTaskState_executing,
		NodeID:        11,
		InputSegments: []int64{101},
	}
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, mixProto))

	// Recovery with allowSnapshotBlocked=true keeps task during transient materialization barrier.
	sm.SetSnapshotPending(100)
	require.NoError(t, inspector.claimCompactionInputs(mixProto, true))
	mt.SetSegmentsCompacting(ctx, []int64{101}, false)

	// Once committed with long-lived segment TTL, recovery rejects the obsolete task immediately.
	sm.ClearSnapshotPending(100)
	sm.SegmentProtectionUntil[101] = uint64(time.Now().Add(time.Hour).Unix())
	err = inspector.claimCompactionInputs(mixProto, true)
	require.ErrorIs(t, err, merr.ErrCompactionBlocked)
	require.True(t, meta.IsSnapshotSegmentProtected(err))
	require.False(t, meta.IsTransientSnapshotCompactionBlock(err))

	// Running Mix task encountering long-lived TTL must fail out of executingTasks
	// so queued same-channel L0 compaction can schedule immediately.
	mixTask := ctask.NewMixCompactionTask(mixProto, nil, mt, taskMeta, index.NewTestVersionManager())
	l0Task := ctask.NewL0CompactionTask(&datapb.CompactionTask{
		PlanID:        911,
		TriggerID:     2,
		CollectionID:  100,
		PartitionID:   1,
		Channel:       "ch-1",
		Type:          datapb.CompactionType_Level0DeleteCompaction,
		State:         datapb.CompactionTaskState_pipelining,
		InputSegments: []int64{102},
	}, nil, mt, taskMeta)
	inspector.executingTasks[mixTask.GetTaskID()] = mixTask
	inspector.queueTasks.Enqueue(l0Task)

	// While Mix is still executing, L0 on ch-1 is excluded.
	require.Empty(t, inspector.schedule())

	cluster := &mockInspectorCluster{}
	queryPatch := mockey.Mock((*mockInspectorCluster).QueryCompaction).Return(
		&datapb.CompactionPlanResult{
			PlanID:   910,
			State:    datapb.CompactionTaskState_completed,
			Segments: []*datapb.CompactionSegment{{SegmentID: 201}},
		}, nil).Build()
	defer queryPatch.UnPatch()

	mixTask.QueryTaskOnWorker(cluster)
	require.Equal(t, datapb.CompactionTaskState_failed, mixTask.GetTaskProto().GetState())
	require.True(t, mixTask.Process())
	delete(inspector.executingTasks, mixTask.GetTaskID())

	// Same-channel L0 now schedules immediately even while segment 101's snapshot TTL is active.
	scheduled := inspector.schedule()
	require.Len(t, scheduled, 1)
	require.Equal(t, int64(911), scheduled[0].GetTaskID())
}
