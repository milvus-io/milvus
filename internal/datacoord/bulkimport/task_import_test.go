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

package bulkimport

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

func TestImportTask_TaskTime(t *testing.T) {
	task := &Task{
		times: taskcommon.NewTimes(),
	}
	startTime := time.Now()
	endTime := time.Now()
	queueTime := time.Now()
	task.SetTaskTime(taskcommon.TimeStart, startTime)
	task.SetTaskTime(taskcommon.TimeEnd, endTime)
	task.SetTaskTime(taskcommon.TimeQueue, queueTime)

	assert.Equal(t, task.GetTaskTime(taskcommon.TimeStart), startTime)
	assert.Equal(t, task.GetTaskTime(taskcommon.TimeEnd), endTime)
	assert.Equal(t, task.GetTaskTime(taskcommon.TimeQueue), queueTime)
}

func TestImportTask_GetTaskType(t *testing.T) {
	task := &Task{}
	assert.Equal(t, task.GetTaskType(), taskcommon.Import)
}

func TestImportTask_GetNodeID(t *testing.T) {
	taskProto := &datapb.ImportTaskV2{
		NodeID: 1,
	}
	task := &Task{}
	task.Task.Store(taskProto)
	assert.Equal(t, task.GetNodeID(), int64(1))
}

func TestImportTask_CreateTaskOnWorker(t *testing.T) {
	t.Run("AssembleImportRequest failed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(1000, errors.New("mock err"))

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			State:        datapb.ImportTaskStateV2_Pending,
		}
		task := &Task{
			alloc:      alloc,
			meta:       meta.NewEmptyTestMeta(),
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		assert.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
	})

	t.Run("ErrIDRangeTooSmall fails the job terminally", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(1000, nil).Maybe()
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(1000), int64(2000), nil).Maybe()

		// 101 local rows, only 100 ids reserved: the cursor cannot cover the file, and
		// no retry changes either number, so the job must fail now with the reason.
		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			State:        datapb.ImportTaskStateV2_Pending,
			FileStats: []*datapb.ImportFileStats{
				{
					ImportFile: &internalpb.ImportFile{
						Id:      1,
						Paths:   []string{"f1"},
						IdRange: &commonpb.IDRange{Begin: 5000, End: 5100},
					},
					TotalRows: 101,
				},
			},
		}
		task := &Task{
			alloc:      alloc,
			meta:       meta.NewEmptyTestMeta(),
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		// No CreateImport expectation: the mock fails the test if the RPC is attempted.
		cluster := session.NewMockCluster(t)
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		got := im.GetJob(context.TODO(), 1)
		assert.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
		assert.Contains(t, got.GetReason(), "does not match the exactly reserved ID range")
		assert.Contains(t, got.GetReason(), "101 rows, 100 ids reserved")
		assert.Equal(t, int64(0), task.GetTaskVersion(),
			"a terminal assemble failure must not consume a retry budget")
	})

	t.Run("CreateImport rpc failed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(1000, nil)
		alloc.EXPECT().AllocN(mock.Anything).Return(10000, 20000, nil)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			State:        datapb.ImportTaskStateV2_Pending,
		}
		task := &Task{
			alloc:      alloc,
			meta:       meta.NewEmptyTestMeta(),
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreateImport(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mock err"))
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		assert.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
	})

	t.Run("UpdateTask failed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(1000, nil)
		alloc.EXPECT().AllocN(mock.Anything).Return(10000, 20000, nil)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			State:        datapb.ImportTaskStateV2_Pending,
		}
		task := &Task{
			alloc:      alloc,
			meta:       meta.NewEmptyTestMeta(),
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreateImport(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

		catalog = mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(errors.New("mock err"))
		im.(*Meta).Catalog = catalog

		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
		assert.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
	})

	t.Run("normal", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocTimestamp(mock.Anything).Return(1000, nil)
		alloc.EXPECT().AllocN(mock.Anything).Return(10000, 20000, nil)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			State:        datapb.ImportTaskStateV2_Pending,
		}
		task := &Task{
			alloc:      alloc,
			meta:       meta.NewEmptyTestMeta(),
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		charged := taskcommon.Resource{CPU: 3, Memory: 123 << 20}
		var placed taskcommon.Resource
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreateImport(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, _ *datapb.ImportRequest, _ int64, resource taskcommon.Resource) error {
				placed = resource
				return nil
			})
		task.CreateTaskOnWorker(1, cluster, charged)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
		// The dispatch ships exactly what the scheduler placed the task on.
		assert.Equal(t, charged, placed)
	})
}

func TestImportTask_QueryTaskOnWorker(t *testing.T) {
	t.Run("QueryImport rpc failed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		task := &Task{
			alloc:      nil,
			meta:       meta.NewEmptyTestMeta(),
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))
		catalog = mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(errors.New("mock err"))
		im.(*Meta).Catalog = catalog
		task.QueryTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
	})

	t.Run("QueryImport rpc failed resets NumOfRows", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		segCatalog := mocks.NewDataCoordCatalog(t)
		segCatalog.EXPECT().AlterSegments(mock.Anything, mock.Anything).Return(nil)
		ms := metacache.NewMetaStore(segCatalog)
		task := &Task{
			alloc: nil,
			meta: &meta.Meta{
				Catalog:   segCatalog,
				MetaStore: ms,
				Segments:  meta.NewSegmentsInfo(ms),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		task.meta.Segments.SetSegment(5, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        5,
				State:     commonpb.SegmentState_Importing,
				NumOfRows: 100,
				MaxRowNum: 100,
			},
		})
		task.meta.Segments.SetSegment(6, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        6,
				State:     commonpb.SegmentState_Importing,
				NumOfRows: 50,
				MaxRowNum: 50,
			},
		})

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))
		task.QueryTaskOnWorker(cluster)

		assert.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
		assert.EqualValues(t, 0, task.meta.Segments.GetSegment(5).GetNumOfRows())
		assert.EqualValues(t, 0, task.meta.Segments.GetSegment(6).GetNumOfRows())
	})

	t.Run("import failed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
				State: internalpb.ImportJobState_Importing,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		importStore := metacache.NewMetaStore(nil)
		task := &Task{
			alloc: nil,
			meta: &meta.Meta{
				MetaStore: importStore,
				Segments:  meta.NewSegmentsInfo(importStore),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_Failed,
		}, nil)
		task.QueryTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
		job = im.GetJob(context.TODO(), 1)
		assert.Equal(t, internalpb.ImportJobState_Failed, job.GetState())
	})

	t.Run("normal, task in-progress", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		importStore := metacache.NewMetaStore(nil)
		task := &Task{
			alloc: nil,
			meta: &meta.Meta{
				MetaStore: importStore,
				Segments:  meta.NewSegmentsInfo(importStore),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		task.meta.Segments.SetSegment(5, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        5,
				NumOfRows: 100,
			},
		})
		task.meta.Segments.SetSegment(6, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        6,
				NumOfRows: 100,
			},
		})

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_InProgress,
			ImportSegmentsInfo: []*datapb.ImportSegmentInfo{
				{
					SegmentID:    5,
					ImportedRows: 100, // imported rows not changed, no need to update
				},
				{
					SegmentID:    6,
					ImportedRows: 200,
				},
			},
		}, nil)

		catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		task.meta.Catalog = catalog

		task.QueryTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
		assert.Equal(t, int64(100), task.meta.Segments.GetSegment(5).GetNumOfRows())
		assert.Equal(t, int64(200), task.meta.Segments.GetSegment(6).GetNumOfRows())
	})

	t.Run("normal, task completed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		importStore := metacache.NewMetaStore(nil)
		task := &Task{
			alloc: nil,
			meta: &meta.Meta{
				MetaStore: importStore,
				Segments:  meta.NewSegmentsInfo(importStore),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		task.meta.Segments.SetSegment(5, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        5,
				State:     commonpb.SegmentState_Importing,
				NumOfRows: 100,
			},
		})
		task.meta.Segments.SetSegment(6, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        6,
				State:     commonpb.SegmentState_Importing,
				NumOfRows: 100,
			},
		})

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_Completed,
			ImportSegmentsInfo: []*datapb.ImportSegmentInfo{
				{
					SegmentID:    5,
					ImportedRows: 100, // imported rows not changed, no need to update
				},
				{
					SegmentID:    6,
					ImportedRows: 200,
					Stats:        &datapb.Statistics{InsertBinlogSize: 7777, StatsBinlogSize: 333},
				},
			},
		}, nil)

		catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		task.meta.Catalog = catalog

		task.QueryTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_Completed, task.GetState())
		assert.Equal(t, int64(100), task.meta.Segments.GetSegment(5).GetNumOfRows())
		assert.Equal(t, int64(200), task.meta.Segments.GetSegment(6).GetNumOfRows())
		seg6Stats := task.meta.Segments.GetSegment(6).GetStats()
		assert.EqualValues(t, 7777, seg6Stats.GetInsertBinlogSize())
		assert.EqualValues(t, 333, seg6Stats.GetStatsBinlogSize())
	})

	// DropCollection marks the preallocated import segments Dropped while the
	// task is still running on the DataNode. The late result must fail the
	// job instead of writing the segments back to Flushed.
	t.Run("completed result for dropped segments fails the job", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
		catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		require.NoError(t, err)
		require.NoError(t, im.AddJob(context.TODO(), &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 1,
				State: internalpb.ImportJobState_Importing,
			},
		}))

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		importStore := metacache.NewMetaStore(catalog)
		task := &Task{
			meta: &meta.Meta{
				Catalog:   catalog,
				MetaStore: importStore,
				Segments:  meta.NewSegmentsInfo(importStore),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		require.NoError(t, im.AddTask(context.TODO(), task))

		task.meta.Segments.SetSegment(5, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           5,
				CollectionID: 3,
				State:        commonpb.SegmentState_Dropped,
				IsImporting:  true,
			},
		})

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_Completed,
			ImportSegmentsInfo: []*datapb.ImportSegmentInfo{
				{SegmentID: 5, ImportedRows: 100},
			},
		}, nil)

		task.QueryTaskOnWorker(cluster)

		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
		assert.Equal(t, internalpb.ImportJobState_Failed, im.GetJob(context.TODO(), 1).GetState())
		assert.Equal(t, commonpb.SegmentState_Dropped, task.meta.Segments.GetSegment(5).GetState())
	})

	// Replaces the removed TestExtractTimestampFromBinlogs coverage. The
	// helper extractTimestampFromBinlogs was inlined into the Completed
	// branch and now reuses storage.BuildStatsFromFieldBinlogs. Verify
	// end-to-end that:
	//   non-L0 import → StartPosition/DmlPosition derived from Binlogs
	//   L0 import     → StartPosition/DmlPosition derived from Deltalogs
	t.Run("completed non-L0 plumbs binlog timestamps into positions", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 100,
				// No L0Import option → non-L0 path.
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        100,
			TaskID:       101,
			CollectionID: 3,
			SegmentIDs:   []int64{42},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		ms := metacache.NewMetaStore(nil)
		task := &Task{
			alloc: nil,
			meta: &meta.Meta{
				MetaStore: ms,
				Segments:  meta.NewSegmentsInfo(ms),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		task.meta.Segments.SetSegment(42, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        42,
				State:     commonpb.SegmentState_Importing,
				NumOfRows: 0,
			},
		})

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_Completed,
			ImportSegmentsInfo: []*datapb.ImportSegmentInfo{
				{
					SegmentID:    42,
					ImportedRows: 10,
					Binlogs: []*datapb.FieldBinlog{
						{
							FieldID: 100,
							Binlogs: []*datapb.Binlog{
								{LogID: 1, TimestampFrom: 1000, TimestampTo: 2000},
								{LogID: 2, TimestampFrom: 500, TimestampTo: 3000},
							},
						},
					},
				},
			},
		}, nil)

		catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		task.meta.Catalog = catalog

		task.QueryTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_Completed, task.GetState())

		seg := task.meta.Segments.GetSegment(42)
		require.NotNil(t, seg)
		// min(TimestampFrom) across binlogs → StartPosition.Timestamp.
		assert.EqualValues(t, 500, seg.GetStartPosition().GetTimestamp())
		// max(TimestampTo) across binlogs → DmlPosition.Timestamp.
		assert.EqualValues(t, 3000, seg.GetDmlPosition().GetTimestamp())
	})

	t.Run("completed L0 plumbs deltalog timestamps into positions", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID: 200,
				Options: []*commonpb.KeyValuePair{
					{Key: importutilv2.L0Import, Value: "true"},
				},
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        200,
			TaskID:       201,
			CollectionID: 3,
			SegmentIDs:   []int64{43},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_InProgress,
		}
		ms := metacache.NewMetaStore(nil)
		task := &Task{
			alloc: nil,
			meta: &meta.Meta{
				MetaStore: ms,
				Segments:  meta.NewSegmentsInfo(ms),
			},
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		task.meta.Segments.SetSegment(43, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:        43,
				State:     commonpb.SegmentState_Importing,
				NumOfRows: 0,
				Level:     datapb.SegmentLevel_L0,
			},
		})

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryImport(mock.Anything, mock.Anything).Return(&datapb.QueryImportResponse{
			State: datapb.ImportTaskStateV2_Completed,
			ImportSegmentsInfo: []*datapb.ImportSegmentInfo{
				{
					SegmentID:    43,
					ImportedRows: 10,
					// Binlogs intentionally carry an outlier range that
					// should be ignored because IsL0Import == true.
					Binlogs: []*datapb.FieldBinlog{
						{
							FieldID: 100,
							Binlogs: []*datapb.Binlog{
								{LogID: 10, TimestampFrom: 99999, TimestampTo: 99999},
							},
						},
					},
					Deltalogs: []*datapb.FieldBinlog{
						{
							Binlogs: []*datapb.Binlog{
								{LogID: 1, EntriesNum: 5, TimestampFrom: 7000, TimestampTo: 8000},
								{LogID: 2, EntriesNum: 3, TimestampFrom: 5500, TimestampTo: 9500},
							},
						},
					},
				},
			},
		}, nil)

		catalog.EXPECT().AlterSegments(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		task.meta.Catalog = catalog

		task.QueryTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_Completed, task.GetState())

		seg := task.meta.Segments.GetSegment(43)
		require.NotNil(t, seg)
		// L0: positions derived from deltalogs, NOT binlogs.
		assert.EqualValues(t, 5500, seg.GetStartPosition().GetTimestamp())
		assert.EqualValues(t, 9500, seg.GetDmlPosition().GetTimestamp())
	})
}

func TestImportTask_DropTaskOnWorker(t *testing.T) {
	t.Run("DropImport rpc failed", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_Completed,
		}
		task := &Task{
			alloc:      nil,
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().DropImport(mock.Anything, mock.Anything).Return(errors.New("mock err"))
		task.DropTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_Completed, task.GetState())
		assert.Equal(t, int64(7), task.GetNodeID())
	})

	t.Run("normal", func(t *testing.T) {
		catalog := mocks.NewDataCoordCatalog(t)
		catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
		catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
		catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)

		im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
		assert.NoError(t, err)

		taskProto := &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_Completed,
		}
		task := &Task{
			alloc:      nil,
			ImportMeta: im,
			Tr:         timerecord.NewTimeRecorder(""),
		}
		task.Task.Store(taskProto)
		err = im.AddTask(context.TODO(), task)
		assert.NoError(t, err)

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().DropImport(mock.Anything, mock.Anything).Return(nil)
		task.DropTaskOnWorker(cluster)
		assert.Equal(t, datapb.ImportTaskStateV2_Completed, task.GetState())
		assert.Equal(t, int64(meta.NullNodeID), task.GetNodeID())
	})
}
