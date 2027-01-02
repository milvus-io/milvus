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

package externalrefresh

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ==================== Stub Implementations ====================

// stubAllocator is a simple stub implementation of Allocator for testing
type stubAllocator struct {
	allocator.Allocator
	nextID int64
}

func (s *stubAllocator) AllocID(ctx context.Context) (typeutil.UniqueID, error) {
	s.nextID++
	return s.nextID, nil
}

func (s *stubAllocator) AllocTimestamp(ctx context.Context) (typeutil.Timestamp, error) {
	return uint64(time.Now().UnixNano()), nil
}

func (s *stubAllocator) AllocN(n int64) (typeutil.UniqueID, typeutil.UniqueID, error) {
	start := s.nextID + 1
	s.nextID += n
	return start, s.nextID + 1, nil
}

// stubCluster is a simple stub implementation of Cluster for testing
type stubCluster struct {
	session.Cluster
	refreshReq      *datapb.RefreshExternalCollectionTaskRequest
	refreshResource taskcommon.Resource
	droppedNodeID   int64
	droppedTaskID   int64
}

func (s *stubCluster) CreateRefreshExternalCollectionTask(nodeID int64, req *datapb.RefreshExternalCollectionTaskRequest, resource taskcommon.Resource) error {
	s.refreshReq = req
	s.refreshResource = resource
	return nil
}

func (s *stubCluster) QueryRefreshExternalCollectionTask(nodeID int64, taskID int64) (*datapb.RefreshExternalCollectionTaskResponse, error) {
	return &datapb.RefreshExternalCollectionTaskResponse{
		State: indexpb.JobState_JobStateInProgress,
	}, nil
}

func (s *stubCluster) DropRefreshExternalCollectionTask(nodeID int64, taskID int64) error {
	s.droppedNodeID = nodeID
	s.droppedTaskID = taskID
	return nil
}

// ==================== Helper Functions ====================

// newTestCollections creates a MetaStore with a single external collection
// that has one VChannel and one partition, as required by segment apply.
func newTestCollections(collectionID int64) metacache.MetaStore {
	store := metacache.NewMetaStore(nil)
	store.PutCollection(&meta.CollectionInfo{
		ID:            collectionID,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	return store
}

func newTestExternalRefreshSegment(segmentID, collectionID, numRows int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		NumOfRows:      numRows,
		StorageVersion: 3,
		ManifestPath:   `{"base_path":"new","ver":1}`,
		SchemaVersion:  1,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*datapb.Binlog{{
				LogID:      segmentID,
				EntriesNum: numRows,
				MemorySize: numRows,
				LogSize:    numRows,
			}},
		}},
	}
}

func addOwnershipTestRefreshTask(
	t *testing.T,
	refreshMeta *ExternalCollectionRefreshMeta,
	task *datapb.ExternalCollectionRefreshTask,
) {
	task.OwnershipPlanVersion = externalRefreshOwnershipPlanVersion
	assert.NoError(t, refreshMeta.AddTask(task))
}

func createTestRefreshTaskWithStubs(t *testing.T, taskID, jobID, collectionID int64) (*refreshExternalCollectionTask, *ExternalCollectionRefreshMeta) {
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         taskID,
		JobId:          jobID,
		CollectionId:   collectionID,
		State:          indexpb.JobState_JobStateInit,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}

	alloc := &stubAllocator{nextID: 99999}
	task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)
	return task, refreshMeta
}

// ==================== Basic Interface Tests ====================

func TestRefreshExternalCollectionTask_NewTask(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
	assert.NotNil(t, task)
	assert.Equal(t, int64(1001), task.GetTaskId())
	assert.Equal(t, int64(1), task.GetJobId())
	assert.Equal(t, int64(100), task.GetCollectionId())
}

func TestRefreshExternalCollectionTask_GetTaskID(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
	assert.Equal(t, int64(1001), task.GetTaskID())
}

func TestRefreshExternalCollectionTask_GetTaskType(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
	assert.Equal(t, taskcommon.RefreshExternalCollection, task.GetTaskType())
}

func TestRefreshExternalCollectionTask_GetTaskState(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
	assert.Equal(t, indexpb.JobState_JobStateInit, task.GetTaskState())
}

func TestRefreshExternalCollectionTask_GetTaskSlot(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
	assert.Equal(t, int64(1), task.GetTaskSlot())
}

func TestRefreshExternalCollectionTask_GetTaskVersion(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
	assert.Equal(t, int64(0), task.GetTaskVersion())
}

func TestRefreshExternalCollectionTask_SetTaskTime(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)

	now := time.Now()
	task.SetTaskTime(taskcommon.TimeQueue, now)

	gotTime := task.GetTaskTime(taskcommon.TimeQueue)
	assert.Equal(t, now.Unix(), gotTime.Unix())
}

func TestRefreshExternalCollectionTask_SetState(t *testing.T) {
	task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)

	task.SetState(indexpb.JobState_JobStateInProgress, "")
	assert.Equal(t, indexpb.JobState_JobStateInProgress, task.GetState())

	task.SetState(indexpb.JobState_JobStateFailed, "some error")
	assert.Equal(t, indexpb.JobState_JobStateFailed, task.GetState())
	assert.Equal(t, "some error", task.GetFailReason())
}

// ==================== ValidateSource Tests ====================

func TestRefreshExternalCollectionTask_ValidateSource(t *testing.T) {
	t.Run("skip_when_mt_is_nil", func(t *testing.T) {
		task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		// task.mt is nil by default
		err := task.validateSource()
		assert.NoError(t, err)
	})

	t.Run("job_not_found", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 999, 100)
		// Create a meta but don't add the job
		ms := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: ms}
		task.mt = mt

		// Job with ID 999 doesn't exist
		err := task.validateSource()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "job 999 not found")

		// Now add a different job
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		// Still should fail because task's jobID is 999
		err = task.validateSource()
		assert.Error(t, err)
	})

	t.Run("source_matches", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		ms := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: ms}
		task.mt = mt

		// Add job with matching source
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err := refreshMeta.AddJob(job)
		assert.NoError(t, err)

		err = task.validateSource()
		assert.NoError(t, err)
	})

	t.Run("source_mismatch", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		ms := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: ms}
		task.mt = mt

		// Add job with different source
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			ExternalSource: "s3://different/path",
			ExternalSpec:   "delta",
		}
		err := refreshMeta.AddJob(job)
		assert.NoError(t, err)

		err = task.validateSource()
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "task source mismatch")
	})
}

// ==================== UpdateStateWithMeta Tests ====================

func TestRefreshExternalCollectionTask_UpdateStateWithMeta(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 1, 100)

		// Add task to meta first
		err := refreshMeta.AddTask(task.ExternalCollectionRefreshTask)
		assert.NoError(t, err)

		err = task.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, "")
		assert.NoError(t, err)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, task.GetState())

		// Verify meta was updated
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
	})

	t.Run("task_not_found", func(t *testing.T) {
		task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		// Don't add task to meta

		err := task.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, "")
		assert.Error(t, err)
	})

	// When the task transitions to a terminal state, processFinishedJob must
	// fire with the correct jobID, so the checker processes the job without
	// waiting for its periodic tick. The callback itself must not block; see
	// TestRefreshTaskTerminalStateDoesNotWaitForJobProcessing.
	t.Run("terminal_finished_fires_process_finished_job", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 42, 100)
		err := refreshMeta.AddTask(task.ExternalCollectionRefreshTask)
		assert.NoError(t, err)

		var callbackJobID int64
		callbackCount := 0
		task.processFinishedJob = func(jobID int64) {
			callbackJobID = jobID
			callbackCount++
		}

		err = task.UpdateStateWithMeta(indexpb.JobState_JobStateFinished, "")
		assert.NoError(t, err)

		// Callback fired exactly once, with correct jobID.
		assert.Equal(t, 1, callbackCount, "processFinishedJob must fire exactly once")
		assert.Equal(t, int64(42), callbackJobID, "processFinishedJob must receive the task's jobID")
	})

	t.Run("terminal_failed_fires_process_finished_job", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 7, 100)
		err := refreshMeta.AddTask(task.ExternalCollectionRefreshTask)
		assert.NoError(t, err)

		called := false
		task.processFinishedJob = func(jobID int64) { called = true }

		err = task.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "worker crashed")
		assert.NoError(t, err)
		assert.True(t, called, "processFinishedJob must also fire on Failed transitions")
	})

	t.Run("non_terminal_does_not_fire_process_finished_job", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		err := refreshMeta.AddTask(task.ExternalCollectionRefreshTask)
		assert.NoError(t, err)

		called := false
		task.processFinishedJob = func(jobID int64) { called = true }

		err = task.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, "")
		assert.NoError(t, err)
		assert.False(t, called, "processFinishedJob must NOT fire on non-terminal transitions")
	})

	t.Run("nil_process_finished_job_no_panic", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		err := refreshMeta.AddTask(task.ExternalCollectionRefreshTask)
		assert.NoError(t, err)

		// processFinishedJob unset (nil) — test-fixture case.
		task.processFinishedJob = nil
		assert.NotPanics(t, func() {
			_ = task.UpdateStateWithMeta(indexpb.JobState_JobStateFinished, "")
		})
	})
}

// ==================== UpdateProgressWithMeta Tests ====================

func TestRefreshExternalCollectionTask_UpdateProgressWithMeta(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		task, refreshMeta := createTestRefreshTaskWithStubs(t, 1001, 1, 100)

		// Add task to meta first
		err := refreshMeta.AddTask(task.ExternalCollectionRefreshTask)
		assert.NoError(t, err)

		err = task.UpdateProgressWithMeta(50)
		assert.NoError(t, err)
		assert.Equal(t, int64(50), task.GetProgress())

		// Verify meta was updated
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, int64(50), metaTask.GetProgress())
	})

	t.Run("task_not_found", func(t *testing.T) {
		task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		// Don't add task to meta

		err := task.UpdateProgressWithMeta(50)
		assert.Error(t, err)
	})
}

// ==================== CreateTaskOnWorker Tests ====================

func TestRefreshExternalCollectionTask_CreateTaskOnWorker(t *testing.T) {
	newOwnershipTask := func(
		t *testing.T,
		planVersion int32,
		ownedSegmentIDs []int64,
	) (*refreshExternalCollectionTask, *ExternalCollectionRefreshMeta, *stubCluster) {
		t.Helper()
		refreshMeta := createTestRefreshMeta(t)
		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:               1001,
			JobId:                1,
			CollectionId:         100,
			State:                indexpb.JobState_JobStateInit,
			ExternalSource:       "s3://bucket/path",
			ExternalSpec:         `{"format":"iceberg-table"}`,
			OwnershipPlanVersion: planVersion,
			OwnedSegmentIds:      ownedSegmentIDs,
		}
		assert.NoError(t, refreshMeta.AddTask(protoTask))

		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID:         100,
			Schema:     &schemapb.CollectionSchema{Name: "test_coll", ExternalSpec: protoTask.ExternalSpec},
			Partitions: []int64{10},
		})
		segments := meta.NewSegmentsInfo(ms)
		for _, segmentID := range []int64{1, 2} {
			segments.SetSegment(segmentID, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
				ID:           segmentID,
				CollectionID: 100,
				State:        commonpb.SegmentState_Flushed,
			}})
		}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, &meta.Meta{
			Segments:  segments,
			MetaStore: ms,
		}, &stubAllocator{nextID: 99999})
		return task, refreshMeta, &stubCluster{}
	}

	t.Run("meta_is_nil", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInit,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		addOwnershipTestRefreshTask(t, refreshMeta, protoTask)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc) // mt is nil

		cluster := &stubCluster{}
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "meta is nil")
	})

	t.Run("update_version_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		ms := metacache.NewMetaStore(nil)
		segments := meta.NewSegmentsInfo(ms)
		mt := &meta.Meta{
			Segments:  segments,
			MetaStore: ms,
		}

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInit,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		addOwnershipTestRefreshTask(t, refreshMeta, protoTask)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

		// Mock SaveExternalCollectionRefreshTask to return error
		mockSave := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).Return(errors.New("save failed")).Build()
		defer mockSave.UnPatch()

		cluster := &stubCluster{}
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		// Task state should remain Init since version update failed
	})

	t.Run("alloc_segment_ids_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInit,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		addOwnershipTestRefreshTask(t, refreshMeta, protoTask)

		ms := metacache.NewMetaStore(nil)
		segments := meta.NewSegmentsInfo(ms)
		mt := &meta.Meta{
			Segments:  segments,
			MetaStore: ms,
		}

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

		// Mock AllocN to return error
		mockAllocN := mockey.Mock((*stubAllocator).AllocN).Return(int64(0), int64(0), errors.New("alloc batch failed")).Build()
		defer mockAllocN.UnPatch()

		cluster := &stubCluster{}
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "alloc batch failed")
	})

	t.Run("collection_not_found", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInit,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		addOwnershipTestRefreshTask(t, refreshMeta, protoTask)

		ms := metacache.NewMetaStore(nil)
		segments := meta.NewSegmentsInfo(ms)
		mt := &meta.Meta{
			Segments:  segments,
			MetaStore: ms,
		}

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

		cluster := &stubCluster{}
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		// Task should be marked as failed since collection is not in meta
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "collection 100 not found")
	})

	t.Run("create_task_on_worker_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInit,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		addOwnershipTestRefreshTask(t, refreshMeta, protoTask)

		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID:         100,
			Schema:     &schemapb.CollectionSchema{Name: "test_coll"},
			Partitions: []int64{10},
		})
		segments := meta.NewSegmentsInfo(ms)
		mt := &meta.Meta{
			Segments:  segments,
			MetaStore: ms,
		}

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

		cluster := &stubCluster{}

		// Mock CreateRefreshExternalCollectionTask to return error
		mockCreate := mockey.Mock((*stubCluster).CreateRefreshExternalCollectionTask).Return(errors.New("create task failed")).Build()
		defer mockCreate.UnPatch()

		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "create task failed")
	})

	t.Run("success", func(t *testing.T) {
		const targetRowsPerSegmentKey = "dataNode.externalCollection.targetRowsPerSegment"
		paramtable.Get().Save(targetRowsPerSegmentKey, "12345")
		defer paramtable.Get().Reset(targetRowsPerSegmentKey)

		task, refreshMeta, cluster := newOwnershipTask(
			t,
			externalRefreshOwnershipPlanVersion,
			[]int64{1},
		)
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
		assert.NotNil(t, cluster.refreshReq)
		assert.Equal(t, paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), cluster.refreshReq.GetClusterID())
		assert.Equal(t, int64(10), cluster.refreshReq.GetPartitionID())
		assert.Equal(t, int64(12345), cluster.refreshReq.GetTargetRowsPerSegment())
		// The request carries the task's price so the worker books it.
		assert.Equal(t, taskresource.ExternalRefresh(), cluster.refreshResource)
	})

	for _, tc := range []struct {
		name, from, to, source string
		reuse                  bool
	}{
		{"snapshot only", "lance-table", "lance-table", "s3://bucket/path", true},
		{"change source", "deltalake-table", "deltalake-table", "s3://bucket/other", false},
		{"change table format", "lance-table", "deltalake-table", "s3://bucket/path", false},
		{"leave table", "lance-table", "parquet", "s3://bucket/path", false},
		{"enter table", "parquet", "lance-table", "s3://bucket/path", false},
		{"paimon to parquet", "paimon-table", "parquet", "s3://bucket/path", false},
		{"iceberg to paimon", "iceberg-table", "paimon-table", "s3://bucket/other", false},
		{"iceberg source only", "iceberg-table", "iceberg-table", "s3://bucket/other", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, refreshMeta, cluster := newOwnershipTask(t, externalRefreshOwnershipPlanVersion, []int64{1})
			task.ExternalSpec = `{"format":"` + tc.to + `"}`
			schema := task.mt.GetCollection(100).Schema
			schema.ExternalSource = tc.source
			schema.ExternalSpec = `{"format":"` + tc.from + `"}`
			if tc.name == "snapshot only" {
				task.ExternalSpec = `{"format":"lance-table","snapshot_id":2}`
			}
			task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
			require.NotNil(t, cluster.refreshReq)
			require.Equal(t, tc.reuse, len(cluster.refreshReq.GetCurrentSegments()) > 0)
			require.Equal(t, []int64{1}, refreshMeta.GetTask(1001).GetOwnedSegmentIds())
		})
	}

	t.Run("persists_owned_segment_base_manifests", func(t *testing.T) {
		task, refreshMeta, cluster := newOwnershipTask(
			t,
			externalRefreshOwnershipPlanVersion,
			[]int64{1, 2},
		)
		seg1 := task.mt.Segments.GetSegment(1).Clone()
		seg1.ManifestPath = `{"base_path":"seg1","ver":3}`
		task.mt.Segments.SetSegment(1, seg1)
		seg2 := task.mt.Segments.GetSegment(2).Clone()
		seg2.ManifestPath = `{"base_path":"seg2","ver":5}`
		task.mt.Segments.SetSegment(2, seg2)

		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		metaTask := refreshMeta.GetTask(1001)
		require.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
		require.Equal(t, map[int64]string{
			1: `{"base_path":"seg1","ver":3}`,
			2: `{"base_path":"seg2","ver":5}`,
		}, metaTask.GetOwnedSegmentBaseManifests())
		require.Equal(t, metaTask.GetOwnedSegmentBaseManifests(), task.GetOwnedSegmentBaseManifests())
	})

	t.Run("legacy_task", func(t *testing.T) {
		task, refreshMeta, cluster := newOwnershipTask(t, 0, nil)
		task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "unsupported ownership plan version 0")
		assert.Nil(t, cluster.refreshReq)
	})

	for _, test := range []struct {
		name            string
		ownedSegmentIDs []int64
		prepare         func(*refreshExternalCollectionTask)
		wantSegmentIDs  []int64
		wantError       string
	}{
		{name: "owned_segments_only", ownedSegmentIDs: []int64{1}, wantSegmentIDs: []int64{1}},
		{name: "empty_ownership", wantSegmentIDs: []int64{}},
		{name: "missing_owned_segment", ownedSegmentIDs: []int64{3}, wantError: "owned segment 3 not found"},
		{
			name:            "dropped_owned_segment",
			ownedSegmentIDs: []int64{1},
			prepare: func(task *refreshExternalCollectionTask) {
				task.mt.Segments.GetSegment(1).State = commonpb.SegmentState_Dropped
			},
			wantError: "owned segment 1 is not active",
		},
		{
			name:            "foreign_owned_segment",
			ownedSegmentIDs: []int64{1},
			prepare: func(task *refreshExternalCollectionTask) {
				task.mt.Segments.GetSegment(1).CollectionID = 200
			},
			wantError: "belongs to collection 200",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			task, refreshMeta, cluster := newOwnershipTask(
				t,
				externalRefreshOwnershipPlanVersion,
				test.ownedSegmentIDs,
			)
			if test.prepare != nil {
				test.prepare(task)
			}
			task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

			metaTask := refreshMeta.GetTask(1001)
			if test.wantError != "" {
				assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
				assert.Contains(t, metaTask.GetFailReason(), test.wantError)
				assert.Nil(t, cluster.refreshReq)
				return
			}
			assert.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
			if assert.NotNil(t, cluster.refreshReq) {
				assert.Equal(t, int64(10), cluster.refreshReq.GetPartitionID())
				gotSegmentIDs := make([]int64, 0, len(cluster.refreshReq.GetCurrentSegments()))
				for _, segment := range cluster.refreshReq.GetCurrentSegments() {
					gotSegmentIDs = append(gotSegmentIDs, segment.GetID())
				}
				assert.Equal(t, test.wantSegmentIDs, gotSegmentIDs)
			}
		})
	}
}

// ==================== QueryTaskOnWorker Tests ====================

func TestRefreshExternalCollectionTask_QueryTaskOnWorker(t *testing.T) {
	t.Run("job_not_found", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		task.QueryTaskOnWorker(cluster)

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "job canceled")
	})

	t.Run("job_already_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Add a failed job
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateFailed,
			FailReason:   "timeout",
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		task.QueryTaskOnWorker(cluster)

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "job canceled")
		assert.Equal(t, int64(1), cluster.droppedNodeID)
		assert.Equal(t, int64(1001), cluster.droppedTaskID)
	})

	t.Run("query_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Add active job
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		// Mock QueryRefreshExternalCollectionTask to return error
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(nil, errors.New("query failed")).Build()
		defer mockQuery.UnPatch()

		task.QueryTaskOnWorker(cluster)

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "query task failed")
	})

	t.Run("task_in_progress", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Add active job
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		// stubCluster.QueryRefreshExternalCollectionTask returns InProgress by default

		task.QueryTaskOnWorker(cluster)

		// Task should remain in progress
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
	})

	t.Run("task_failed_on_worker", func(t *testing.T) {
		paramtable.Init()
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Add active job
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
			TaskIds:        []int64{1001, 1002},
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)
		// A failed task must terminate the job without waiting for siblings.
		sibling := proto.Clone(protoTask).(*datapb.ExternalCollectionRefreshTask)
		sibling.TaskId = 1002
		assert.NoError(t, refreshMeta.AddTask(sibling))

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)
		var failedJobs []int64
		checker := NewRefreshChecker(t.Context(), nil, nil, refreshMeta, make(chan struct{}), nil, nil,
			func(jobID int64) { failedJobs = append(failedJobs, jobID) }, nil, nil)
		task.processFinishedJob = checker.processJobByID

		cluster := &stubCluster{}

		// Missing explore manifests surface as a worker failure, even when
		// the native reader classifies the underlying error as transient.
		failReason := "failed to read explore manifest: File not found: loon FFI transient error"
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
			State:      indexpb.JobState_JobStateFailed,
			FailReason: failReason,
		}, nil).Build()
		defer mockQuery.UnPatch()

		task.QueryTaskOnWorker(cluster)

		// Task should be marked as failed
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Equal(t, failReason, metaTask.GetFailReason())
		assert.Equal(t, indexpb.JobState_JobStateFailed, refreshMeta.GetJob(1).GetState())
		assert.Equal(t, failReason, refreshMeta.GetJob(1).GetFailReason())
		assert.Equal(t, []int64{1}, failedJobs)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, refreshMeta.GetTask(1002).GetState())
	})

	t.Run("task_finished_success", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Add active job with matching source
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		// Create segments and meta
		store := newTestCollections(100)
		segments := meta.NewSegmentsInfo(store)
		segments.SetSegment(1, &meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID:           1,
				CollectionID: 100,
				State:        commonpb.SegmentState_Flushed,
				NumOfRows:    500,
			},
		})

		mt := &meta.Meta{
			Catalog:   catalog,
			Segments:  segments,
			MetaStore: store,
		}

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

		cluster := &stubCluster{}

		// Mock QueryRefreshExternalCollectionTask to return Finished with response
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
			State:        indexpb.JobState_JobStateFinished,
			KeptSegments: []int64{1},
			UpdatedSegments: []*datapb.SegmentInfo{
				newTestExternalRefreshSegment(10, 100, 1000),
			},
		}, nil).Build()
		defer mockQuery.UnPatch()

		// Mock UpdateSegmentsInfo to succeed
		mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Return(nil).Build()
		defer mockUpdate.UnPatch()

		task.QueryTaskOnWorker(cluster)

		// Task should be marked as finished
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFinished, metaTask.GetState())
	})

	t.Run("task_finished_validate_source_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		// Add job with DIFFERENT source (to trigger validateSource failure)
		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://different/path",
			ExternalSpec:   "delta",
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   "iceberg",
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		ms := metacache.NewMetaStore(nil)
		mt := &meta.Meta{
			Segments:  meta.NewSegmentsInfo(ms),
			MetaStore: ms,
		}

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

		cluster := &stubCluster{}

		// Mock QueryRefreshExternalCollectionTask to return Finished
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
			State: indexpb.JobState_JobStateFinished,
		}, nil).Build()
		defer mockQuery.UnPatch()

		task.QueryTaskOnWorker(cluster)

		// Task should be marked as failed due to source mismatch
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "task source mismatch")
	})

	// Part 8 cross-bucket relaxed JobStateNone/JobStateInit to mean "not yet
	// picked up by the worker scheduler" (benign no-op) instead of "task not
	// found" (failure). JobStateRetry is the only state still treated as
	// unexpected and forces Failed.
	t.Run("task_state_none_no_op", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		// Worker reports JobStateNone — task hasn't been picked up yet.
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
			State: indexpb.JobState_JobStateNone,
		}, nil).Build()
		defer mockQuery.UnPatch()

		task.QueryTaskOnWorker(cluster)

		// Task state should remain InProgress (no-op), not Failed.
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
		assert.Empty(t, metaTask.GetFailReason())
	})

	// JobStateInit shares the no-op branch with JobStateNone/JobStateInProgress:
	// worker has the task but hasn't started execution yet. Task must stay
	// InProgress from DataCoord's view, not be marked Failed.
	t.Run("task_state_init_no_op", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		// Worker reports JobStateInit — task accepted but not yet running.
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
			State: indexpb.JobState_JobStateInit,
		}, nil).Build()
		defer mockQuery.UnPatch()

		task.QueryTaskOnWorker(cluster)

		// Task state must remain InProgress (no-op), not Failed.
		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, metaTask.GetState())
		assert.Empty(t, metaTask.GetFailReason())
	})

	t.Run("task_state_retry_marks_failed", func(t *testing.T) {
		catalog := &StubCatalog{}
		refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
		assert.NoError(t, err)

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          1,
			CollectionId:   100,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		}
		err = refreshMeta.AddJob(job)
		assert.NoError(t, err)

		protoTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:         1001,
			JobId:          1,
			CollectionId:   100,
			NodeId:         1,
			State:          indexpb.JobState_JobStateInProgress,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		}
		err = refreshMeta.AddTask(protoTask)
		assert.NoError(t, err)

		alloc := &stubAllocator{nextID: 99999}
		task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

		cluster := &stubCluster{}

		// JobStateRetry is the only state still considered unexpected.
		mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
			State: indexpb.JobState_JobStateRetry,
		}, nil).Build()
		defer mockQuery.UnPatch()

		task.QueryTaskOnWorker(cluster)

		metaTask := refreshMeta.GetTask(1001)
		assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
		assert.Contains(t, metaTask.GetFailReason(), "unexpected state")
	})
}

// ==================== QueryTaskOnWorker Additional Tests ====================

func TestRefreshExternalCollectionTask_QueryTaskOnWorker_FinishedSuccess(t *testing.T) {
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	// Add active job with matching source
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	err = refreshMeta.AddJob(job)
	assert.NoError(t, err)

	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		NodeId:         1,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	err = refreshMeta.AddTask(protoTask)
	assert.NoError(t, err)

	store := newTestCollections(100)
	segments := meta.NewSegmentsInfo(store)
	mt := &meta.Meta{
		Segments:  segments,
		MetaStore: store,
	}

	alloc := &stubAllocator{nextID: 99999}
	task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

	cluster := &stubCluster{}

	// Mock QueryRefreshExternalCollectionTask to return Finished with response
	mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
		State:        indexpb.JobState_JobStateFinished,
		KeptSegments: []int64{},
		UpdatedSegments: []*datapb.SegmentInfo{
			newTestExternalRefreshSegment(1, 100, 1000),
		},
	}, nil).Build()
	defer mockQuery.UnPatch()

	// Mock UpdateSegmentsInfo to succeed
	mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Return(nil).Build()
	defer mockUpdate.UnPatch()

	task.QueryTaskOnWorker(cluster)

	// Task should be marked as Finished
	metaTask := refreshMeta.GetTask(1001)
	assert.Equal(t, indexpb.JobState_JobStateFinished, metaTask.GetState())
}

func TestRefreshExternalCollectionTask_QueryTaskOnWorker_DelaysSegmentUpdateUntilJobFinished(t *testing.T) {
	ctx := context.Background()
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateInit,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	assert.NoError(t, refreshMeta.AddJob(job))

	task1 := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		NodeId:         1,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	task2 := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1002,
		JobId:          1,
		CollectionId:   100,
		NodeId:         1,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	assert.NoError(t, refreshMeta.AddTasksToJob(1, []*datapb.ExternalCollectionRefreshTask{task1, task2}))

	store := newTestCollections(100)
	mt := &meta.Meta{
		Catalog:   catalog,
		Segments:  meta.NewSegmentsInfo(store),
		MetaStore: store,
	}

	cluster := &stubCluster{}
	mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
		State:        indexpb.JobState_JobStateFinished,
		KeptSegments: []int64{},
		UpdatedSegments: []*datapb.SegmentInfo{
			newTestExternalRefreshSegment(10, 100, 7),
		},
	}, nil).Build()
	defer mockQuery.UnPatch()

	updateCalls := 0
	mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(func(_ *meta.Meta, _ context.Context, _ ...meta.UpdateOperator) error {
		updateCalls++
		return nil
	}).Build()
	defer mockUpdate.UnPatch()

	task := newRefreshExternalCollectionTask(task1, refreshMeta, mt, &stubAllocator{nextID: 99999})
	task.QueryTaskOnWorker(cluster)

	metaTask := refreshMeta.GetTask(1001)
	assert.Equal(t, indexpb.JobState_JobStateFinished, metaTask.GetState())
	assert.Equal(t, 0, updateCalls)
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_UpsertExistingSegment(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	partitionID := int64(1)
	segmentID := int64(10)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	oldSeg := &datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    partitionID,
		InsertChannel:  "by-dev-rootcoord-dml_0_v1",
		NumOfRows:      100,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: 3,
		Level:          datapb.SegmentLevel_L1,
		IsSorted:       true,
		ManifestPath:   `{"base_path":"old","ver":1}`,
		SchemaVersion:  3,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID:     0,
			ChildFields: []int64{100, 101, 102},
			Binlogs: []*datapb.Binlog{{
				LogID:      10,
				EntriesNum: 100,
				MemorySize: 1000,
				LogSize:    1000,
			}},
		}},
	}
	oldSeg.Stats = &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{Version: 1, RowCount: 100, Fields: map[int64]*datapb.FieldLogicalSize{101: {PayloadBytes: 52}}}}
	oldSeg.FieldLogicalSizesManifest = oldSeg.ManifestPath
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(oldSeg))

	patched := proto.Clone(oldSeg).(*datapb.SegmentInfo)
	patched.ManifestPath = `{"base_path":"old","ver":2}`
	patched.SchemaVersion = 4
	patched.Level = datapb.SegmentLevel_L0
	patched.IsSorted = false
	patched.Binlogs = []*datapb.FieldBinlog{{
		FieldID:     0,
		ChildFields: []int64{100, 101, 102, 103},
		Binlogs: []*datapb.Binlog{{
			LogID:      10,
			EntriesNum: 100,
			MemorySize: 1400,
			LogSize:    1400,
		}},
	}}

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		[]int64{segmentID},
		nil,
		[]*datapb.SegmentInfo{patched},
	)
	assert.NoError(t, err)

	got := mt.Segments.GetSegment(segmentID)
	assert.NotNil(t, got)
	assert.Equal(t, commonpb.SegmentState_Flushed, got.GetState())
	assert.Equal(t, int64(100), got.GetNumOfRows())
	assert.Equal(t, datapb.SegmentLevel_L1, got.GetLevel())
	assert.True(t, got.GetIsSorted())
	assert.Equal(t, `{"base_path":"old","ver":2}`, got.GetManifestPath())
	assert.Equal(t, int32(4), got.GetSchemaVersion())
	assert.Nil(t, got.GetStats().GetFieldLogicalSizes())
	assert.Empty(t, got.GetFieldLogicalSizesManifest())
	assert.ElementsMatch(t, []int64{100, 101, 102, 103}, got.GetBinlogs()[0].GetChildFields())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_ReplayNewSegment(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	manifestBasePath := "files/insert_log/100/1/10"
	catalog := &StubCatalog{}
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   catalog,
	}
	incoming := newTestExternalRefreshSegment(segmentID, collectionID, 100)
	incoming.ManifestPath = packed.MarshalManifestPath(manifestBasePath, 1)
	incoming.FieldLogicalSizesManifest = incoming.ManifestPath
	incoming.Stats = &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{Version: 1, RowCount: 100, Fields: map[int64]*datapb.FieldLogicalSize{101: {}}}}

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{incoming},
	)
	assert.NoError(t, err)
	assert.Nil(t, mt.Segments.GetSegment(segmentID).GetStats().GetFieldLogicalSizes())
	assert.Empty(t, mt.Segments.GetSegment(segmentID).GetFieldLogicalSizesManifest())

	// Match the V3 catalog representation after a DataCoord restart: the
	// manifest and aggregate stats survive, while fake binlogs do not. Also
	// advance the manifest to model a later stats/index update.
	persisted := mt.Segments.GetSegment(segmentID).Clone()
	persisted.Binlogs = nil
	persisted.ManifestPath = packed.MarshalManifestPath(manifestBasePath, 2)
	persisted.TextStatsLogs = map[int64]*datapb.TextIndexStats{1: {FieldID: 1}}
	persisted.JsonKeyStats = map[int64]*datapb.JsonKeyStats{2: {FieldID: 2}}
	mt.Segments.SetSegment(segmentID, persisted)
	catalog.alteredSegments = nil

	err = applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{incoming},
	)
	assert.NoError(t, err)
	assert.Nil(t, catalog.alteredSegments)
	assert.Equal(t, packed.MarshalManifestPath(manifestBasePath, 2), mt.Segments.GetSegment(segmentID).GetManifestPath())
	assert.Empty(t, mt.Segments.GetSegment(segmentID).GetBinlogs())
	assert.Contains(t, mt.Segments.GetSegment(segmentID).GetTextStatsLogs(), int64(1))
	assert.Contains(t, mt.Segments.GetSegment(segmentID).GetJsonKeyStats(), int64(2))

	differentBaseReplay := proto.Clone(incoming).(*datapb.SegmentInfo)
	differentBaseReplay.ManifestPath = packed.MarshalManifestPath("files/insert_log/100/1/999", 1)
	err = applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{differentBaseReplay},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collides with existing metadata")

	newerReplay := proto.Clone(incoming).(*datapb.SegmentInfo)
	newerReplay.ManifestPath = packed.MarshalManifestPath(manifestBasePath, 3)
	err = applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{newerReplay},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collides with existing metadata")
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_ReplayPatchedBaselineSegment(t *testing.T) {
	// A replayed patch is not harmless: replacing placeholders from the same
	// incoming result discards text or JSON stats built between the two applies
	// and orphans their files. New segments have always had this short-circuit;
	// patches need it for the same reason.
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	base := "files/insert_log/100/1/10"
	catalog := &StubCatalog{}
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   catalog,
	}

	baseline := newTestExternalRefreshSegment(segmentID, collectionID, 100)
	baseline.ManifestPath = packed.MarshalManifestPath(base, 1)
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(baseline))

	patch := proto.Clone(baseline).(*datapb.SegmentInfo)
	patch.ManifestPath = packed.MarshalManifestPath(base, 2)
	patch.SchemaVersion = 2

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx, mt, collectionID, []int64{segmentID}, nil, []*datapb.SegmentInfo{patch})
	assert.NoError(t, err)
	assert.Equal(t, packed.MarshalManifestPath(base, 2), mt.Segments.GetSegment(segmentID).GetManifestPath())

	// Model what the index wait exists to let happen: indexes built on the
	// freshly patched segment.
	indexed := mt.Segments.GetSegment(segmentID).Clone()
	indexed.TextStatsLogs = map[int64]*datapb.TextIndexStats{1: {FieldID: 1}}
	indexed.JsonKeyStats = map[int64]*datapb.JsonKeyStats{2: {FieldID: 2}}
	mt.Segments.SetSegment(segmentID, indexed)
	catalog.alteredSegments = nil

	err = applyExternalCollectionSegmentUpdateForBaseline(
		ctx, mt, collectionID, []int64{segmentID}, nil, []*datapb.SegmentInfo{patch})
	assert.NoError(t, err)
	assert.Nil(t, catalog.alteredSegments, "a replayed patch must not write at all")
	assert.Contains(t, mt.Segments.GetSegment(segmentID).GetTextStatsLogs(), int64(1),
		"a replayed patch must not discard a text index built since the first apply")
	assert.Contains(t, mt.Segments.GetSegment(segmentID).GetJsonKeyStats(), int64(2))

	// The short-circuit keys on the manifest, not on "seen before": a later
	// refresh installs a strictly newer manifest and must still apply.
	newer := proto.Clone(patch).(*datapb.SegmentInfo)
	newer.ManifestPath = packed.MarshalManifestPath(base, 3)
	err = applyExternalCollectionSegmentUpdateForBaseline(
		ctx, mt, collectionID, []int64{segmentID}, nil, []*datapb.SegmentInfo{newer})
	assert.NoError(t, err)
	assert.Equal(t, packed.MarshalManifestPath(base, 3), mt.Segments.GetSegment(segmentID).GetManifestPath())
	assert.Empty(t, mt.Segments.GetSegment(segmentID).GetTextStatsLogs(),
		"a genuine patch still invalidates the stats it supersedes")
}

func TestApplyExternalRefreshPatchUsesIncomingStatsPlaceholders(t *testing.T) {
	oldManifest := packed.MarshalManifestPath("files/insert_log/100/200/300", 1)
	newManifest := packed.MarshalManifestPath("files/insert_log/100/200/300", 2)

	oldSeg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             300,
			CollectionID:   100,
			PartitionID:    200,
			NumOfRows:      1000,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			ManifestPath:   oldManifest,
			StorageVersion: storage.StorageV3,
			SchemaVersion:  1,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				500: {
					FieldID: 500,
					Version: 1,
					BuildID: 10,
					Files:   []string{"files/insert_log/100/200/300/_stats/text_index.500/tokenizer.json"},
				},
			},
			JsonKeyStats: map[int64]*datapb.JsonKeyStats{
				500: {
					FieldID:                500,
					Version:                1,
					BuildID:                10,
					Files:                  []string{"shared_key_index/.managed.json_0"},
					JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
				},
			},
		},
	}
	incoming := &datapb.SegmentInfo{
		ID:             300,
		CollectionID:   100,
		PartitionID:    200,
		NumOfRows:      1000,
		ManifestPath:   newManifest,
		StorageVersion: storage.StorageV3,
		SchemaVersion:  2,
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			500: {
				FieldID: 500,
				Version: 1,
				BuildID: 10,
				Files:   []string{"files/insert_log/100/200/300/_stats/text_index.500/tokenizer.json"},
			},
		},
		JsonKeyStats: map[int64]*datapb.JsonKeyStats{
			500: {
				FieldID:                500,
				Version:                1,
				BuildID:                10,
				Files:                  []string{"shared_key_index/.managed.json_0"},
				JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
			},
		},
		Binlogs: []*datapb.FieldBinlog{{
			FieldID:     0,
			ChildFields: []int64{100, 500},
			Binlogs: []*datapb.Binlog{{
				LogID:      300,
				EntriesNum: 1000,
				MemorySize: 4096,
				LogSize:    4096,
			}},
		}},
	}

	patched := applyExternalRefreshPatch(oldSeg, incoming)
	assert.Equal(t, newManifest, patched.GetManifestPath())
	assert.Equal(t, incoming.GetTextStatsLogs(), patched.GetTextStatsLogs())
	assert.Equal(t, incoming.GetJsonKeyStats(), patched.GetJsonKeyStats())
	assert.False(t, meta.NeedDoTextIndex(patched, []UniqueID{500}, true))
	assert.False(t, meta.NeedDoJSONKeyIndex(patched, []UniqueID{500}, true))

	incomingWithoutStats := proto.Clone(incoming).(*datapb.SegmentInfo)
	incomingWithoutStats.TextStatsLogs = nil
	incomingWithoutStats.JsonKeyStats = nil
	patchedWithoutStats := applyExternalRefreshPatch(oldSeg, incomingWithoutStats)
	assert.True(t, meta.NeedDoTextIndex(patchedWithoutStats, []UniqueID{500}, true))
	assert.True(t, meta.NeedDoJSONKeyIndex(patchedWithoutStats, []UniqueID{500}, true))
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectPatchRowCountChange(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	oldSeg := &datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    1,
		InsertChannel:  "by-dev-rootcoord-dml_0_v1",
		NumOfRows:      100,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: 3,
		ManifestPath:   `{"base_path":"old","ver":1}`,
		SchemaVersion:  3,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*datapb.Binlog{{
				LogID:      10,
				EntriesNum: 100,
				MemorySize: 1000,
				LogSize:    1000,
			}},
		}},
	}
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(oldSeg))

	patched := proto.Clone(oldSeg).(*datapb.SegmentInfo)
	patched.NumOfRows = 101
	patched.ManifestPath = `{"base_path":"old","ver":2}`

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		[]int64{segmentID},
		nil,
		[]*datapb.SegmentInfo{patched},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "row count changed")
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectNewSegmentIDCollidingWithDroppedSegment(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	oldSeg := &datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    1,
		InsertChannel:  "by-dev-rootcoord-dml_0_v1",
		NumOfRows:      100,
		State:          commonpb.SegmentState_Dropped,
		StorageVersion: 3,
		ManifestPath:   `{"base_path":"old","ver":1}`,
		SchemaVersion:  3,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID:     0,
			ChildFields: []int64{100, 101, 102},
			Binlogs: []*datapb.Binlog{{
				LogID:      10,
				EntriesNum: 100,
				MemorySize: 1000,
				LogSize:    1000,
			}},
		}},
	}
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(oldSeg))

	patched := proto.Clone(oldSeg).(*datapb.SegmentInfo)
	patched.ManifestPath = `{"base_path":"old","ver":2}`
	patched.SchemaVersion = 4

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{patched},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collides with existing metadata")
	assert.Equal(t, commonpb.SegmentState_Dropped, mt.Segments.GetSegment(segmentID).GetState())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectNewSegmentCollectionMismatch(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{{
			ID:             10,
			CollectionID:   collectionID + 1,
			NumOfRows:      100,
			StorageVersion: 3,
			ManifestPath:   `{"base_path":"new","ver":1}`,
			SchemaVersion:  1,
			Binlogs: []*datapb.FieldBinlog{{
				FieldID: 0,
				Binlogs: []*datapb.Binlog{{
					LogID:      10,
					EntriesNum: 100,
					MemorySize: 1000,
					LogSize:    1000,
				}},
			}},
		}},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collection mismatch")
	assert.Nil(t, mt.Segments.GetSegment(10))
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectNewSegmentEmptyManifest(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	seg := newTestExternalRefreshSegment(10, collectionID, 100)
	seg.ManifestPath = ""

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{seg},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "empty manifest path")
	assert.Nil(t, mt.Segments.GetSegment(10))
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectNewSegmentIDCollidingWithOtherCollection(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID + 1,
		PartitionID:    1,
		InsertChannel:  "by-dev-rootcoord-dml_1_v1",
		NumOfRows:      100,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: 3,
		ManifestPath:   `{"base_path":"other","ver":1}`,
		SchemaVersion:  3,
		Binlogs: []*datapb.FieldBinlog{{
			FieldID: 0,
			Binlogs: []*datapb.Binlog{{
				LogID:      10,
				EntriesNum: 100,
				MemorySize: 1000,
				LogSize:    1000,
			}},
		}},
	}))
	incoming := newTestExternalRefreshSegment(segmentID, collectionID, 100)

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{incoming},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "collides with existing metadata")
	got := mt.Segments.GetSegment(segmentID)
	assert.NotNil(t, got)
	assert.Equal(t, collectionID+1, got.GetCollectionID())
	assert.Equal(t, `{"base_path":"other","ver":1}`, got.GetManifestPath())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectKeptSegmentOutsideBaseline(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	mt.Segments.SetSegment(1, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           1,
		CollectionID: collectionID,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    100,
	}))

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		[]int64{1},
		[]int64{999},
		nil,
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "kept segment 999 is outside the refresh baseline")
	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(1).GetState())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectForeignKeptSegmentOutsideBaseline(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	mt.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           10,
		CollectionID: collectionID + 1,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    100,
	}))

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		[]int64{10},
		nil,
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "kept segment 10 is outside the refresh baseline")
	assert.Equal(t, collectionID+1, mt.Segments.GetSegment(10).GetCollectionID())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectDroppedKeptSegmentOutsideBaseline(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	mt.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           10,
		CollectionID: collectionID,
		State:        commonpb.SegmentState_Dropped,
		NumOfRows:    100,
	}))

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		[]int64{10},
		nil,
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "kept segment 10 is outside the refresh baseline")
	assert.Equal(t, commonpb.SegmentState_Dropped, mt.Segments.GetSegment(10).GetState())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_NormalizeNewSegmentCollection(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	seg := newTestExternalRefreshSegment(10, 0, 100)

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{seg},
	)
	assert.NoError(t, err)
	assert.Equal(t, int64(0), seg.GetCollectionID())
	assert.Equal(t, int64(0), seg.GetPartitionID())
	assert.Empty(t, seg.GetInsertChannel())

	got := mt.Segments.GetSegment(10)
	assert.NotNil(t, got)
	assert.Equal(t, collectionID, got.GetCollectionID())
	assert.Equal(t, int64(1), got.GetPartitionID())
	assert.Equal(t, "by-dev-rootcoord-dml_0_v1", got.GetInsertChannel())
	assert.Equal(t, commonpb.SegmentState_Flushed, got.GetState())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectPatchBinlogRowCountMismatch(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	oldSeg := newTestExternalRefreshSegment(segmentID, collectionID, 100)
	oldSeg.State = commonpb.SegmentState_Flushed
	oldSeg.PartitionID = 1
	oldSeg.InsertChannel = "by-dev-rootcoord-dml_0_v1"
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(oldSeg))

	patched := proto.Clone(oldSeg).(*datapb.SegmentInfo)
	patched.ManifestPath = `{"base_path":"old","ver":2}`
	patched.Binlogs[0].Binlogs[0].EntriesNum = 99

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		[]int64{segmentID},
		nil,
		[]*datapb.SegmentInfo{patched},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "binlog row count mismatch")
	assert.Equal(t, `{"base_path":"new","ver":1}`, mt.Segments.GetSegment(segmentID).GetManifestPath())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectNewBinlogRowCountMismatch(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	seg := newTestExternalRefreshSegment(10, collectionID, 100)
	seg.Binlogs[0].Binlogs[0].EntriesNum = 99

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{seg},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "binlog row count mismatch")
	assert.Nil(t, mt.Segments.GetSegment(10))
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectPatchEmptyNestedBinlogs(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	segmentID := int64(10)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	oldSeg := newTestExternalRefreshSegment(segmentID, collectionID, 100)
	oldSeg.State = commonpb.SegmentState_Flushed
	oldSeg.PartitionID = 1
	oldSeg.InsertChannel = "by-dev-rootcoord-dml_0_v1"
	mt.Segments.SetSegment(segmentID, meta.NewSegmentInfo(oldSeg))

	patched := proto.Clone(oldSeg).(*datapb.SegmentInfo)
	patched.ManifestPath = `{"base_path":"old","ver":2}`
	patched.Binlogs = []*datapb.FieldBinlog{{FieldID: 0}}

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		[]int64{segmentID},
		nil,
		[]*datapb.SegmentInfo{patched},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "binlog row count mismatch")
	assert.Equal(t, `{"base_path":"new","ver":1}`, mt.Segments.GetSegment(segmentID).GetManifestPath())
}

func TestApplyExternalCollectionSegmentUpdateForBaseline_RejectNewEmptyNestedBinlogs(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	store := newTestCollections(collectionID)
	mt := &meta.Meta{
		MetaStore: store,
		Segments:  meta.NewSegmentsInfo(store),
		Catalog:   &StubCatalog{},
	}
	seg := newTestExternalRefreshSegment(10, collectionID, 100)
	seg.Binlogs = []*datapb.FieldBinlog{{FieldID: 0}}

	err := applyExternalCollectionSegmentUpdateForBaseline(
		ctx,
		mt,
		collectionID,
		nil,
		nil,
		[]*datapb.SegmentInfo{seg},
	)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "binlog row count mismatch")
	assert.Nil(t, mt.Segments.GetSegment(10))
}

func TestRefreshExternalCollectionTask_QueryTaskOnWorker_FinishedValidateSourceFailed(t *testing.T) {
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	// Add job with DIFFERENT source than task
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://different/path",
		ExternalSpec:   "delta",
	}
	err = refreshMeta.AddJob(job)
	assert.NoError(t, err)

	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		NodeId:         1,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	err = refreshMeta.AddTask(protoTask)
	assert.NoError(t, err)

	ms := metacache.NewMetaStore(nil)
	segments := meta.NewSegmentsInfo(ms)
	mt := &meta.Meta{
		Segments:  segments,
		MetaStore: ms,
	}

	alloc := &stubAllocator{nextID: 99999}
	task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

	cluster := &stubCluster{}

	// Mock query to return Finished
	mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
		State: indexpb.JobState_JobStateFinished,
	}, nil).Build()
	defer mockQuery.UnPatch()

	task.QueryTaskOnWorker(cluster)

	// Task should be marked as failed due to source mismatch
	metaTask := refreshMeta.GetTask(1001)
	assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
	assert.Contains(t, metaTask.GetFailReason(), "task source mismatch")
}

func TestRefreshExternalCollectionTask_QueryTaskOnWorker_FinishedPersistsResultWithoutSegmentMeta(t *testing.T) {
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	// Add job with matching source
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	err = refreshMeta.AddJob(job)
	assert.NoError(t, err)

	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		NodeId:         1,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	err = refreshMeta.AddTask(protoTask)
	assert.NoError(t, err)

	// Task has nil mt. Finished task handling must still succeed because
	// segment metadata is applied later at job level, not by this task.
	alloc := &stubAllocator{nextID: 99999}
	task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc) // mt is nil

	cluster := &stubCluster{}

	// Mock query to return Finished
	mockQuery := mockey.Mock((*stubCluster).QueryRefreshExternalCollectionTask).Return(&datapb.RefreshExternalCollectionTaskResponse{
		State:        indexpb.JobState_JobStateFinished,
		KeptSegments: []int64{10},
		UpdatedSegments: []*datapb.SegmentInfo{
			newTestExternalRefreshSegment(20, 100, 7),
		},
	}, nil).Build()
	defer mockQuery.UnPatch()

	task.QueryTaskOnWorker(cluster)

	metaTask := refreshMeta.GetTask(1001)
	assert.Equal(t, indexpb.JobState_JobStateFinished, metaTask.GetState())
	assert.Empty(t, metaTask.GetFailReason())
	assert.Equal(t, []int64{10}, metaTask.GetKeptSegments())
	assert.Len(t, metaTask.GetUpdatedSegments(), 1)
	assert.Equal(t, int64(20), metaTask.GetUpdatedSegments()[0].GetID())
}

func TestRefreshExternalCollectionTask_QueryTaskOnWorker_JobNotFoundNodeIdZero(t *testing.T) {
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		NodeId:         0, // Not assigned to any node
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	err = refreshMeta.AddTask(protoTask)
	assert.NoError(t, err)

	alloc := &stubAllocator{nextID: 99999}
	task := newRefreshExternalCollectionTask(protoTask, refreshMeta, nil, alloc)

	cluster := &stubCluster{}

	// Job doesn't exist, nodeId is 0 so DropRefreshExternalCollectionTask should NOT be called
	task.QueryTaskOnWorker(cluster)

	metaTask := refreshMeta.GetTask(1001)
	assert.Equal(t, indexpb.JobState_JobStateFailed, metaTask.GetState())
	assert.Contains(t, metaTask.GetFailReason(), "job canceled")
}

// ==================== CreateTaskOnWorker Additional Tests ====================

func TestRefreshExternalCollectionTask_CreateTaskOnWorker_TaskNotFoundAfterVersionUpdate(t *testing.T) {
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)

	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateInit,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	addOwnershipTestRefreshTask(t, refreshMeta, protoTask)

	ms := metacache.NewMetaStore(nil)
	segments := meta.NewSegmentsInfo(ms)
	mt := &meta.Meta{
		Segments:  segments,
		MetaStore: ms,
	}

	alloc := &stubAllocator{nextID: 99999}
	task := newRefreshExternalCollectionTask(protoTask, refreshMeta, mt, alloc)

	cluster := &stubCluster{}

	// Mock GetTask to return nil (task disappears after version update)
	mockGetTask := mockey.Mock((*ExternalCollectionRefreshMeta).GetTask).Return(nil).Build()
	defer mockGetTask.UnPatch()

	task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())

	// Task should be marked as failed
	// Note: since GetTask is mocked to return nil, we check the in-memory state
	assert.Equal(t, indexpb.JobState_JobStateFailed, task.GetState())
	assert.Contains(t, task.GetFailReason(), "not found after version update")
}

// ==================== DropTaskOnWorker Tests ====================

func TestRefreshExternalCollectionTask_DropTaskOnWorker(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		task.NodeId = 1

		cluster := &stubCluster{}

		task.DropTaskOnWorker(cluster)
		// No error expected
	})

	t.Run("drop_failed", func(t *testing.T) {
		task, _ := createTestRefreshTaskWithStubs(t, 1001, 1, 100)
		task.NodeId = 1

		cluster := &stubCluster{}

		// Mock DropRefreshExternalCollectionTask to return error
		mockDrop := mockey.Mock((*stubCluster).DropRefreshExternalCollectionTask).Return(errors.New("drop failed")).Build()
		defer mockDrop.UnPatch()

		task.DropTaskOnWorker(cluster)
		// Error is logged but not returned
	})
}

func TestApplyExternalRefreshConcurrentIndex(t *testing.T) {
	indexUpdates := &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{{
		ColumnName: "source", IndexName: "idx", IndexType: "HNSW", Path: "_index/500/1", FieldID: 101, IndexID: 10, BuildID: 500,
		IndexFileKeys: []string{"0"}, IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}}}
	bindings := map[string]string{"101": "source[a]", "102": "source[b]"}

	newFixture := func(t *testing.T, schemaVersion int32) (*meta.Meta, *datapb.SegmentInfo, string, *indexpb.StorageConfig) {
		cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
		base := filepath.Join(cfg.RootPath, "segment")
		seg := newTestExternalRefreshSegment(10, 100, 100)
		seg.SchemaVersion = schemaVersion
		initial, err := packed.CreateManifestForSegment(base, []string{"source"}, "parquet",
			[]packed.Fragment{{FilePath: filepath.Join(cfg.RootPath, "input"), EndRow: 100, RowCount: 100}}, cfg)
		require.NoError(t, err)
		seg.ManifestPath = initial
		store := newTestCollections(seg.CollectionID)
		mt := &meta.Meta{MetaStore: store, Segments: meta.NewSegmentsInfo(store), Catalog: &StubCatalog{}}
		mt.Segments.SetSegment(seg.ID, meta.NewSegmentInfo(seg))
		return mt, seg, initial, cfg
	}

	t.Run("unpublished_orphan_index_does_not_block_refresh", func(t *testing.T) {
		ctx := t.Context()
		mt, seg, initial, cfg := newFixture(t, 1)
		// Index writes r2 to storage, but catalog publication fails (catalog stays on r1).
		_, err := packed.CommitManifestUpdates(initial, cfg, indexUpdates)
		require.NoError(t, err)

		incoming := proto.Clone(seg).(*datapb.SegmentInfo)
		incoming.SchemaVersion = 2
		incoming.ManifestPath, err = packed.PatchExternalSegmentManifest(ctx, initial, "parquet", nil, nil, bindings, cfg)
		require.NoError(t, err)

		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: initial}, nil,
		)
		require.NoError(t, err)
		live := mt.Segments.GetSegment(seg.ID)
		require.Equal(t, incoming.ManifestPath, live.GetManifestPath())
		require.EqualValues(t, 2, live.GetSchemaVersion())
		stats, err := packed.GetManifestStats(live.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Equal(t, bindings, stats[packed.ExternalStructBindingsStatKey].Metadata)
	})

	t.Run("published_index_before_patch_rejected_by_exact_base_cas", func(t *testing.T) {
		ctx := t.Context()
		mt, seg, initial, cfg := newFixture(t, 1)
		// Index commits r2 and publishes it to catalog before DataNode writes r3 from stale r1.
		indexed, err := packed.CommitManifestUpdates(initial, cfg, indexUpdates)
		require.NoError(t, err)
		segIndexed := proto.Clone(seg).(*datapb.SegmentInfo)
		segIndexed.ManifestPath = indexed
		segIndexed.ManifestHasIndex = true
		mt.Segments.SetSegment(seg.ID, meta.NewSegmentInfo(segIndexed))

		incoming := proto.Clone(seg).(*datapb.SegmentInfo)
		incoming.SchemaVersion = 2
		incoming.ManifestPath, err = packed.PatchExternalSegmentManifest(ctx, initial, "parquet", nil, nil, bindings, cfg)
		require.NoError(t, err)

		// Even though incoming (r3) > existing (r2), exact-base CAS (r2 != r1) rejects it so r2's index is preserved.
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: initial}, nil,
		)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.ErrorContains(t, err, "rerunning refresh is safe, retry refresh")
		require.NotContains(t, err.Error(), "base_path")
		live := mt.Segments.GetSegment(seg.ID)
		require.Equal(t, indexed, live.GetManifestPath())
		require.True(t, live.GetManifestHasIndex())

		// Re-running from the fresh catalog base r2 preserves the index and installs bindings.
		incoming.ManifestPath, err = packed.PatchExternalSegmentManifest(ctx, live.GetManifestPath(), "parquet", nil, nil, bindings, cfg)
		require.NoError(t, err)
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: live.GetManifestPath()}, nil,
		)
		require.NoError(t, err)
		live = mt.Segments.GetSegment(seg.ID)
		require.EqualValues(t, 2, live.GetSchemaVersion())
		require.True(t, live.GetManifestHasIndex())
		indexes, err := packed.GetManifestIndexInfos(live.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Len(t, indexes, 1)
		require.EqualValues(t, 500, indexes[0].BuildID)
		stats, err := packed.GetManifestStats(live.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Equal(t, bindings, stats[packed.ExternalStructBindingsStatKey].Metadata)

		// Exact idempotent replay of the installed manifest succeeds cleanly.
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: indexed}, nil,
		)
		require.NoError(t, err)

		rollback := proto.Clone(incoming).(*datapb.SegmentInfo)
		rollback.ManifestPath = initial
		t.Run("rollback_below_matched_expected_base_is_internal_error", func(t *testing.T) {
			err := applyExternalCollectionSegmentUpdateWithBaseAtFence(
				ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{rollback},
				map[int64]string{seg.ID: live.GetManifestPath()}, nil,
			)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.ErrorContains(t, err, "manifest version rollback")
			require.Equal(t, live.GetManifestPath(), mt.Segments.GetSegment(seg.ID).GetManifestPath())
		})

		t.Run("legacy_without_expected_base_treats_older_manifest_as_concurrent_advance", func(t *testing.T) {
			err := applyExternalCollectionSegmentUpdateWithBaseAtFence(
				ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{rollback},
				nil, nil,
			)
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.ErrorContains(t, err, "rerunning refresh is safe, retry refresh")
			require.NotContains(t, err.Error(), "base_path")
		})
	})

	t.Run("same_schema_version_healing_not_skipped_when_index_advances_manifest", func(t *testing.T) {
		ctx := t.Context()
		// Mixed-version healing: catalog is at SchemaVersion=2, r1 without bindings.
		mt, seg, initial, cfg := newFixture(t, 2)
		incoming := proto.Clone(seg).(*datapb.SegmentInfo)
		var err error
		incoming.ManifestPath, err = packed.PatchExternalSegmentManifest(ctx, initial, "parquet", nil, nil, bindings, cfg)
		require.NoError(t, err)

		// Concurrent index built from r1 writes r3 (still SchemaVersion=2, no bindings) and publishes first.
		indexed, err := packed.CommitManifestUpdates(initial, cfg, indexUpdates)
		require.NoError(t, err)
		segIndexed := proto.Clone(seg).(*datapb.SegmentInfo)
		segIndexed.ManifestPath = indexed
		segIndexed.ManifestHasIndex = true
		mt.Segments.SetSegment(seg.ID, meta.NewSegmentInfo(segIndexed))

		// Exact replay check (r3 != r2) must NOT treat r3 as already applied even though SchemaVersion matches.
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: initial}, nil,
		)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Equal(t, indexed, mt.Segments.GetSegment(seg.ID).GetManifestPath())
	})

	t.Run("crash_replay_after_subsequent_index_advances_manifest_succeeds", func(t *testing.T) {
		ctx := t.Context()
		mt, seg, initial, cfg := newFixture(t, 1)
		const refreshJobID = int64(77)

		incoming := proto.Clone(seg).(*datapb.SegmentInfo)
		incoming.SchemaVersion = 2
		// Worker-supplied LastExternalRefreshJobId must never be trusted.
		incoming.LastExternalRefreshJobId = 999
		var err error
		incoming.ManifestPath, err = packed.PatchExternalSegmentManifest(ctx, initial, "parquet", nil, nil, bindings, cfg)
		require.NoError(t, err)

		// First apply commits r2 and atomically stamps LastExternalRefreshJobId=77.
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, refreshJobID, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: initial}, nil,
		)
		require.NoError(t, err)
		applied := mt.Segments.GetSegment(seg.ID)
		require.Equal(t, refreshJobID, applied.GetLastExternalRefreshJobId())

		// Before SaveExternalCollectionRefreshJob persists Finished, an index/stats
		// build on r2 commits r3 to catalog (preserving LastExternalRefreshJobId=77).
		indexedOnR2, err := packed.CommitManifestUpdates(applied.GetManifestPath(), cfg, indexUpdates)
		require.NoError(t, err)
		segIndexed := applied.Clone()
		segIndexed.ManifestPath = indexedOnR2
		segIndexed.ManifestHasIndex = true
		segIndexed.TextStatsLogs = map[int64]*datapb.TextIndexStats{101: {FieldID: 101}}
		mt.Segments.SetSegment(seg.ID, segIndexed)

		// Crash recovery replays job 77 with expectedBase=r1 and incoming=r2:
		// must recognize job 77 already applied and preserve r3 + its index/stats.
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, refreshJobID, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: initial}, nil,
		)
		require.NoError(t, err)
		live := mt.Segments.GetSegment(seg.ID)
		require.Equal(t, indexedOnR2, live.GetManifestPath())
		require.True(t, live.GetManifestHasIndex())
		require.Contains(t, live.GetTextStatsLogs(), int64(101))

		// A different refresh job (78) racing from stale base r1 is still rejected.
		err = applyExternalCollectionSegmentUpdateWithBaseAtFence(
			ctx, mt, seg.CollectionID, refreshJobID+1, []int64{seg.ID}, nil, []*datapb.SegmentInfo{incoming},
			map[int64]string{seg.ID: initial}, nil,
		)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	})
}

func TestRefreshRevisionFence(t *testing.T) {
	seg := newTestExternalRefreshSegment(10, 100, 10)
	store := newTestCollections(seg.CollectionID)
	mt := &meta.Meta{MetaStore: store, Segments: meta.NewSegmentsInfo(store), Catalog: &StubCatalog{}}
	mt.Segments.SetSegment(seg.ID, meta.NewSegmentInfo(seg))
	bases := map[int64]string{seg.ID: seg.ManifestPath}
	apply := func(version int64) error {
		patch := proto.Clone(seg).(*datapb.SegmentInfo)
		patch.ManifestPath = packed.MarshalManifestPath("new", version)
		return applyExternalCollectionSegmentUpdateWithBaseAtFence(t.Context(), mt, seg.CollectionID, 0, []int64{seg.ID}, nil, []*datapb.SegmentInfo{patch}, bases, nil)
	}
	done := make(chan error, 2)
	for _, v := range []int64{2, 3} {
		go func() { done <- apply(v) }()
	}
	first, second := <-done, <-done
	require.NotEqual(t, first == nil, second == nil)
	winner := mt.Segments.GetSegment(seg.ID).GetManifestPath()
	_, version, err := packed.UnmarshalManifestPath(winner)
	require.NoError(t, err)
	require.NoError(t, apply(version))
	require.NoError(t, applyExternalCollectionSegmentUpdateWithBaseAtFence(t.Context(), mt, seg.CollectionID, 0, []int64{seg.ID}, []int64{seg.ID}, nil, bases, nil))
	require.Equal(t, winner, mt.Segments.GetSegment(seg.ID).GetManifestPath())
}
