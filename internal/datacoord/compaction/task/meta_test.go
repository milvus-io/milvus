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

package task

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
)

func TestCompactionTaskMetaSuite(t *testing.T) {
	suite.Run(t, new(CompactionTaskMetaSuite))
}

type CompactionTaskMetaSuite struct {
	suite.Suite
	catalog *mocks.GenericCatalog
	meta    *CompactionTaskMeta
}

func (suite *CompactionTaskMetaSuite) SetupTest() {
	catalog := mocks.NewGenericCatalog(suite.T())
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Maybe()
	suite.catalog = catalog
	meta, err := NewCompactionTaskMeta(context.TODO(), catalog)
	suite.NoError(err)
	suite.meta = meta
}

func (suite *CompactionTaskMetaSuite) TestGetCompactionTasksByCollection() {
	suite.meta.SaveCompactionTask(context.TODO(), &datapb.CompactionTask{
		TriggerID:    1,
		PlanID:       10,
		CollectionID: 100,
	})
	res := suite.meta.GetCompactionTasksByCollection(100)
	suite.Equal(1, len(res))
}

func (suite *CompactionTaskMetaSuite) TestGetCompactionTasksByCollectionAbnormal() {
	suite.meta.SaveCompactionTask(context.TODO(), &datapb.CompactionTask{
		TriggerID:    1,
		PlanID:       10,
		CollectionID: 100,
	})
	suite.meta.SaveCompactionTask(context.TODO(), &datapb.CompactionTask{
		TriggerID:    2,
		PlanID:       11,
		CollectionID: 101,
	})
	res := suite.meta.GetCompactionTasksByCollection(101)
	suite.Equal(1, len(res))
}

func (suite *CompactionTaskMetaSuite) TestSharedTriggerCollections() {
	for id := int64(1); id <= 8; id++ {
		suite.NoError(suite.meta.SaveCompactionTask(context.Background(), &datapb.CompactionTask{
			TriggerID: 1, PlanID: id, CollectionID: id % 2,
			State: datapb.CompactionTaskState_executing,
		}))
	}
	// Neither collection can see all of its tasks if iteration stops on a foreign task.
	for collectionID := int64(0); collectionID < 2; collectionID++ {
		tasks := suite.meta.GetCompactionTasksByCollection(collectionID)[1]
		suite.Len(tasks, 4)
		for _, task := range tasks {
			suite.Equal(collectionID, task.GetCollectionID())
			suite.Equal(datapb.CompactionTaskState_executing, task.GetState())
			task.State = datapb.CompactionTaskState_failed
		}
		for _, task := range suite.meta.GetCompactionTasksByCollection(collectionID)[1] {
			suite.Equal(datapb.CompactionTaskState_executing, task.GetState(), "returned tasks must be clones")
		}
	}
}

func (suite *CompactionTaskMetaSuite) TestTaskStatsJSON() {
	task1 := &datapb.CompactionTask{
		PlanID:         1,
		CollectionID:   100,
		Type:           datapb.CompactionType_MergeCompaction,
		State:          datapb.CompactionTaskState_completed,
		FailReason:     "",
		StartTime:      time.Now().Unix(),
		EndTime:        time.Now().Add(time.Hour).Unix(),
		TotalRows:      1000,
		InputSegments:  []int64{1, 2},
		ResultSegments: []int64{3},
	}
	task2 := &datapb.CompactionTask{
		PlanID:         2,
		CollectionID:   101,
		Type:           datapb.CompactionType_MergeCompaction,
		State:          datapb.CompactionTaskState_completed,
		FailReason:     "",
		StartTime:      time.Now().Unix(),
		EndTime:        time.Now().Add(time.Hour).Unix(),
		TotalRows:      2000,
		InputSegments:  []int64{4, 5},
		ResultSegments: []int64{6},
	}

	// testing return empty string
	actualJSON := suite.meta.TaskStatsJSON()
	suite.Equal("[]", actualJSON)

	err := suite.meta.SaveCompactionTask(context.TODO(), task1)
	suite.NoError(err)
	err = suite.meta.SaveCompactionTask(context.TODO(), task2)
	suite.NoError(err)

	expectedTasks := []*metricsinfo.CompactionTask{
		newCompactionTaskStats(task1),
		newCompactionTaskStats(task2),
	}
	expectedJSON, err := json.Marshal(expectedTasks)
	suite.NoError(err)

	actualJSON = suite.meta.TaskStatsJSON()
	suite.JSONEq(string(expectedJSON), actualJSON)
}

// TestReloadFromKV_PreAllocatedSegmentIDsCompatibility verifies that compatibility
// logic in reloadFromKV does NOT mark Level0DeleteCompaction tasks as failed when
// PreAllocatedSegmentIDs is nil, while still failing other unfinished tasks that
// require pre-allocated segment IDs.
func (suite *CompactionTaskMetaSuite) TestReloadFromKV_PreAllocatedSegmentIDsCompatibility() {
	// L0 delete compaction task does not use PreAllocatedSegmentIDs.
	l0Task := &datapb.CompactionTask{
		PlanID:    1,
		TriggerID: 1,
		Type:      datapb.CompactionType_Level0DeleteCompaction,
		State:     datapb.CompactionTaskState_executing,
	}

	// Clustering compaction task should require PreAllocatedSegmentIDs and be
	// marked as failed when the field is nil.
	clusteringTask := &datapb.CompactionTask{
		PlanID:    2,
		TriggerID: 2,
		Type:      datapb.CompactionType_ClusteringCompaction,
		State:     datapb.CompactionTaskState_executing,
	}

	catalog := mocks.NewGenericCatalog(suite.T())
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.CompactionTask{l0Task, clusteringTask}), nil).Once()

	meta, err := NewCompactionTaskMeta(context.TODO(), catalog)
	suite.NoError(err)

	l0Tasks := meta.GetCompactionTasksByTriggerID(1)
	suite.Equal(1, len(l0Tasks))
	suite.Equal(datapb.CompactionTaskState_executing, l0Tasks[0].State)

	clusteringTasks := meta.GetCompactionTasksByTriggerID(2)
	suite.Equal(1, len(clusteringTasks))
	suite.Equal(datapb.CompactionTaskState_failed, clusteringTasks[0].State)
}

// TestReloadFromKV_BumpSchemaVersionTaskSurvives verifies that an in-progress schema bump compaction
func (suite *CompactionTaskMetaSuite) TestReloadFromKV_BumpSchemaVersionTaskSurvives() {
	bumpSchemaVersionTask := &datapb.CompactionTask{
		PlanID:                 10,
		TriggerID:              10,
		Type:                   datapb.CompactionType_BumpSchemaVersionCompaction,
		State:                  datapb.CompactionTaskState_executing,
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 100, End: 101},
	}

	catalog := mocks.NewGenericCatalog(suite.T())
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.CompactionTask{bumpSchemaVersionTask}), nil).Once()

	meta, err := NewCompactionTaskMeta(context.TODO(), catalog)
	suite.NoError(err)

	tasks := meta.GetCompactionTasksByTriggerID(10)
	suite.Equal(1, len(tasks))
	suite.Equal(datapb.CompactionTaskState_executing, tasks[0].State,
		"schema bump task must survive reload even with nil PreAllocatedSegmentIDs")
}

func TestCompactionTaskMetaPlanLookup(t *testing.T) {
	ctx := t.Context()
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.CompactionTask{
		{PlanID: 11, TriggerID: 1, CollectionID: 100, State: datapb.CompactionTaskState_completed, InputSegments: []int64{21}},
		{PlanID: 12, TriggerID: 1, CollectionID: 101, State: datapb.CompactionTaskState_completed},
		{PlanID: 13, TriggerID: 2, CollectionID: 100, State: datapb.CompactionTaskState_completed},
	}), nil).Once()
	meta, err := NewCompactionTaskMeta(ctx, catalog)
	require.NoError(t, err)
	require.Nil(t, meta.GetCompactionTask(99))
	require.Len(t, meta.GetCompactionTasksByTriggerID(1), 2)
	require.Len(t, meta.GetCompactionTasks(), 2)
	require.Len(t, meta.GetCompactionTasksByCollection(100), 2)

	owner := meta.GetCompactionTask(11)
	require.EqualValues(t, 1, owner.GetTriggerID())
	require.Empty(t, owner.GetInputSegments())
	owner.State = datapb.CompactionTaskState_cleaned
	require.Equal(t, datapb.CompactionTaskState_completed, meta.GetCompactionTask(11).GetState())

	// Only the full snapshot includes segment lists.
	task := meta.GetCompactionTasksByCollection(100)[1][0]
	require.Equal(t, []int64{21}, task.GetInputSegments())
	task.InputSegments[0] = 99
	task.State = datapb.CompactionTaskState_cleaned
	require.Equal(t, []int64{21}, meta.GetCompactionTasksByCollection(100)[1][0].GetInputSegments())

	failure := merr.WrapErrServiceUnavailableMsg("injected catalog failure")
	catalog.EXPECT().Update(ctx, metastore.SaveCompactionTask(task)).Return(failure).Once()
	require.ErrorIs(t, meta.SaveCompactionTask(ctx, task), failure)
	require.Equal(t, datapb.CompactionTaskState_completed, meta.GetCompactionTask(11).GetState())
	catalog.EXPECT().Update(ctx, metastore.SaveCompactionTask(task)).Return(nil).Once()
	require.NoError(t, meta.SaveCompactionTask(ctx, task))
	require.Equal(t, datapb.CompactionTaskState_cleaned, meta.GetCompactionTask(11).GetState())
	require.Len(t, meta.GetCompactionTasksByTriggerID(1), 2, "updating a task must not duplicate the trigger entry")
	for _, snapshot := range meta.GetCompactionTasksByTriggerID(1) {
		if snapshot.GetPlanID() == 11 {
			require.Equal(t, task.GetState(), snapshot.GetState())
		}
	}

	catalog.EXPECT().Update(ctx, metastore.DropCompactionTask(task)).Return(failure).Once()
	require.ErrorIs(t, meta.DropCompactionTask(ctx, task), failure)
	require.NotNil(t, meta.GetCompactionTask(11))
	require.Len(t, meta.GetCompactionTasksByTriggerID(1), 2)
	catalog.EXPECT().Update(ctx, metastore.DropCompactionTask(task)).Return(nil).Once()
	require.NoError(t, meta.DropCompactionTask(ctx, task))
	require.Nil(t, meta.GetCompactionTask(11))
	require.Len(t, meta.GetCompactionTasksByTriggerID(1), 1)
	require.NotNil(t, meta.GetCompactionTask(12))
	last := meta.GetCompactionTask(12)
	catalog.EXPECT().Update(ctx, metastore.DropCompactionTask(last)).Return(nil).Once()
	require.NoError(t, meta.DropCompactionTask(ctx, last))
	require.NotContains(t, meta.planIDsByTriggerID, int64(1))
	require.Len(t, meta.GetCompactionTasks(), 1)
	require.NotNil(t, meta.GetCompactionTask(13))
}
