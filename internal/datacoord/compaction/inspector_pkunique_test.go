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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestInspector_PKUniqueJobBlockAndDrain(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	const collID int64 = 42

	t.Run("admitCompactionTask rejects L0 and Mix compaction when PKUniqueJobFence blocks", func(t *testing.T) {
		mockMeta := ctask.NewMockCompactionMeta(t)
		mockMeta.EXPECT().IsPKUniqueJobCompactionBlocked(collID).Return(true).Twice()

		inspector := &Inspector{
			meta: mockMeta,
		}
		_, err := inspector.admitCompactionTask(&datapb.CompactionTask{
			PlanID:       1001,
			CollectionID: collID,
			Type:         datapb.CompactionType_Level0DeleteCompaction,
		})
		assert.ErrorIs(t, err, merr.ErrCompactionPlanConflict)

		_, err = inspector.admitCompactionTask(&datapb.CompactionTask{
			PlanID:       1002,
			CollectionID: collID,
			Type:         datapb.CompactionType_MixCompaction,
		})
		assert.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
	})

	t.Run("AbortCollectionCompactions drains queued and executing tasks and clears IsCompacting", func(t *testing.T) {
		catalog := catalogmocks.NewGenericCatalog(t)
		catalog.EXPECT().List(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(catalogmocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Maybe()

		metaStore := metacache.NewMetaStore(catalog)
		mt := &meta.Meta{
			MetaStore: metaStore,
			Segments:  meta.NewSegmentsInfo(metaStore),
		}
		mt.Segments.SetSegment(1, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 1, CollectionID: collID, State: commonpb.SegmentState_Flushed,
		}})
		mt.Segments.SetSegment(2, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID: 2, CollectionID: collID, State: commonpb.SegmentState_Flushed,
		}})
		mt.SetSegmentsCompacting(ctx, []int64{1, 2}, true)
		assert.True(t, mt.GetSegment(ctx, 1).IsCompacting)
		assert.True(t, mt.GetSegment(ctx, 2).IsCompacting)

		taskMeta, err := ctask.NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		execPlan := &datapb.CompactionTask{
			PlanID:        2001,
			TriggerID:     900,
			CollectionID:  collID,
			Channel:       "ch0",
			Type:          datapb.CompactionType_MixCompaction,
			State:         datapb.CompactionTaskState_executing,
			InputSegments: []int64{1},
			NodeID:        7,
		}
		require.NoError(t, taskMeta.SaveCompactionTask(ctx, execPlan))

		queuedPlan := &datapb.CompactionTask{
			PlanID:        2002,
			TriggerID:     901,
			CollectionID:  collID,
			Channel:       "ch0",
			Type:          datapb.CompactionType_Level0DeleteCompaction,
			State:         datapb.CompactionTaskState_pipelining,
			InputSegments: []int64{2},
		}

		sched := task.NewMockGlobalScheduler(t)
		sched.EXPECT().AbortAndRemoveTask(int64(2001)).Return().Once()

		inspector := &Inspector{
			queueTasks:              NewCompactionQueue(16, getPrioritizer()),
			executingTasks:          make(map[int64]ctask.CompactionTask),
			executingTasksByChannel: make(map[string]map[int64]ctask.CompactionTask),
			cleaningTasks:           make(map[int64]ctask.CompactionTask),
			meta:                    mt,
			compactionTaskMeta:      taskMeta,
			scheduler:               sched,
		}
		execTask := ctask.NewMixCompactionTask(execPlan, nil, mt, taskMeta, nil)
		inspector.addExecutingTaskLocked(execTask)
		require.NoError(t, inspector.queueTasks.Enqueue(ctask.NewL0CompactionTask(queuedPlan, nil, mt, taskMeta)))

		drained, err := inspector.AbortCollectionCompactions(ctx, collID)
		require.NoError(t, err)
		assert.True(t, drained)
		assert.Equal(t, 0, inspector.queueTasks.Len())
		assert.Empty(t, inspector.executingTasks)
		assert.False(t, mt.GetSegment(ctx, 1).IsCompacting)
		assert.False(t, mt.GetSegment(ctx, 2).IsCompacting)
		assert.Equal(t, datapb.CompactionTaskState_cleaned, taskMeta.GetCompactionTasksByTriggerID(900)[0].GetState())
	})
}
