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

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type abortRestoreScheduler struct{ task.GlobalScheduler }

func TestAbortRestoreCompactions(t *testing.T) {
	mockey.PatchConvey("abort only matching restore plans, persisting the terminal state before releasing segments", t, func() {
		ctx := t.Context()
		mt, err := meta.NewMemoryMeta(t)
		require.NoError(t, err)
		plans, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		scheduler := &abortRestoreScheduler{}
		inspector := NewCompactionInspector(mt, plans, nil, nil, nil, nil, nil, nil, nil, scheduler, nil, nil)
		makeTask := func(job, id int64, kind datapb.CompactionType) ctask.CompactionTask {
			plan := &datapb.CompactionTask{TriggerID: job, PlanID: id, Type: kind, State: datapb.CompactionTaskState_executing, CollectionID: 100, InputSegments: []int64{id}, Channel: "p_100v0"}
			require.NoError(t, plans.SaveCompactionTask(ctx, plan))
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: 100, State: commonpb.SegmentState_Flushed, InsertChannel: "p_100v0"})))
			mt.SetSegmentsCompacting(ctx, []int64{id}, true)
			return ctask.NewL0CompactionTask(plan, nil, mt, plans)
		}
		const restore = datapb.CompactionType_RestoreLevel0DeleteCompaction
		inspector.executingTasks[10] = makeTask(42, 10, restore)
		inspector.cleaningTasks[11] = makeTask(42, 11, restore)
		require.NoError(t, inspector.queueTasks.Enqueue(makeTask(42, 12, restore)))
		require.NoError(t, inspector.queueTasks.Enqueue(makeTask(43, 13, restore)))
		inspector.executingTasks[14] = makeTask(42, 14, datapb.CompactionType_Level0DeleteCompaction)
		stopped := map[int64]bool{}
		mockey.Mock((*abortRestoreScheduler).AbortAndRemoveTask).To(func(_ *abortRestoreScheduler, id int64) { stopped[id] = true }).Build()
		fail := mockey.Mock((*ctask.CompactionTaskMeta).SaveCompactionTask).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, inspector.AbortRestoreCompactions(ctx, 42), merr.ErrServiceUnavailable)
		require.True(t, mt.GetSegment(ctx, 10).IsCompacting)
		fail.UnPatch()
		require.NoError(t, inspector.AbortRestoreCompactions(ctx, 42))
		require.NoError(t, inspector.AbortRestoreCompactions(ctx, 42))
		require.Equal(t, map[int64]bool{10: true, 11: true, 12: true}, stopped)
		require.Len(t, inspector.executingTasks, 1)
		require.Empty(t, inspector.cleaningTasks)
		require.Equal(t, 1, inspector.queueTasks.Len())
		recovered, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
		require.NoError(t, err)
		saved := recovered.GetCompactionTasksByTriggerID(42)
		require.Len(t, saved, 4)
		for _, plan := range saved {
			if plan.GetType() != restore {
				require.True(t, mt.GetSegment(ctx, 14).IsCompacting)
				continue
			}
			require.Equal(t, datapb.CompactionTaskState_cleaned, plan.GetState())
			require.Equal(t, datapb.CompactionTaskState_failed, plan.GetTerminalState())
			require.False(t, mt.GetSegment(ctx, plan.GetPlanID()).IsCompacting)
		}
		inspector.executingTasks = map[int64]ctask.CompactionTask{}
		inspector.LookupRestoreJob = func(_ context.Context, _ int64) *datapb.CopySegmentJob {
			return &datapb.CopySegmentJob{State: datapb.CopySegmentJobState_CopySegmentJobFailed}
		}
		inspector.schedule()
		require.Empty(t, inspector.executingTasks, "dequeued tasks must recheck failure before scheduling")
		require.Zero(t, inspector.queueTasks.Len())
	})
}
