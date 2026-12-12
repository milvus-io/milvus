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
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func createTestRefreshMeta(t *testing.T) *ExternalCollectionRefreshMeta {
	catalog := &StubCatalog{}
	mt, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)
	return mt
}

func createTestRefreshMetaWithJobs(t *testing.T, jobs []*datapb.ExternalCollectionRefreshJob, tasks []*datapb.ExternalCollectionRefreshTask) *ExternalCollectionRefreshMeta {
	jobsByID := make(map[int64]*datapb.ExternalCollectionRefreshJob, len(jobs))
	for _, job := range jobs {
		jobsByID[job.GetJobId()] = job
	}
	for _, task := range tasks {
		if job := jobsByID[task.GetJobId()]; job != nil {
			job.TaskIds = append(job.TaskIds, task.GetTaskId())
		}
	}
	catalog := &StubCatalog{
		jobs:  jobs,
		tasks: tasks,
	}
	mt, err := NewExternalCollectionRefreshMeta(context.Background(), catalog)
	assert.NoError(t, err)
	return mt
}

func publishManagerTestTasks(
	t *testing.T,
	refreshMeta *ExternalCollectionRefreshMeta,
	jobID int64,
	collectionID int64,
	taskIDs ...int64,
) {
	assert.NoError(t, refreshMeta.AddJob(&datapb.ExternalCollectionRefreshJob{
		JobId:        jobID,
		CollectionId: collectionID,
		TaskIds:      taskIDs,
	}))
}

func addManagerOwnershipTask(
	t *testing.T,
	refreshMeta *ExternalCollectionRefreshMeta,
	task *datapb.ExternalCollectionRefreshTask,
	ownedSegmentIDs ...int64,
) {
	t.Helper()
	task = proto.Clone(task).(*datapb.ExternalCollectionRefreshTask)
	state := task.GetState()
	failReason := task.GetFailReason()
	resultReady := task.GetResultReady()
	keptSegments := append([]int64(nil), task.GetKeptSegments()...)
	updatedSegments := cloneProtoSegments(task.GetUpdatedSegments())

	task.OwnershipPlanVersion = externalRefreshOwnershipPlanVersion
	task.OwnedSegmentIds = append([]int64(nil), ownedSegmentIDs...)
	task.KeptSegments = nil
	task.UpdatedSegments = nil
	task.ResultReady = false
	task.ResultStorageVersion = 0
	task.ResultPath = ""
	task.ResultChecksum = nil
	if resultReady {
		if refreshMeta.resultStore == nil {
			resultStore, _ := createMetaTestRefreshResultStore(t)
			refreshMeta.resultStore = resultStore
		}
		task.State = indexpb.JobState_JobStateInProgress
		task.FailReason = ""
		task.Progress = 0
	}

	require.NoError(t, refreshMeta.AddTask(task))
	if resultReady {
		require.NoError(t, refreshMeta.UpdateTaskResult(
			task.GetTaskId(),
			state,
			failReason,
			keptSegments,
			updatedSegments,
		))
	}
}

func testCollectionGetter(mt *meta.Meta) func(ctx context.Context, collectionID int64) (*meta.CollectionInfo, error) {
	return func(_ context.Context, collectionID int64) (*meta.CollectionInfo, error) {
		coll := mt.GetCollection(collectionID)
		if coll == nil {
			return nil, errors.New("collection not found")
		}
		return coll, nil
	}
}

func testMilvusTableRefreshSchema(externalSource bool) *schemapb.CollectionSchema {
	field := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "pk",
		IsPrimaryKey: true,
		DataType:     schemapb.DataType_Int64,
	}
	if externalSource {
		field.ExternalField = "pk"
	}
	return &schemapb.CollectionSchema{
		Name:   "test_collection",
		Fields: []*schemapb.FieldSchema{field},
	}
}

func testMilvusTableTargetRefreshSchema() *schemapb.CollectionSchema {
	schema := testMilvusTableRefreshSchema(true)
	schema.ExternalSource = "s3://bucket/snapshots/1/metadata/10.json"
	schema.ExternalSpec = `{"format":"milvus-table","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`
	return schema
}

// mockRefreshSnapshotReads exercises real parsing while isolating packed I/O.
// The packed package separately tests both snapshot metadata consumers.
func mockRefreshSnapshotReads(t *testing.T, read func() ([]byte, error)) {
	t.Helper()
	parse := func() (*datapb.SnapshotMetadata, error) {
		data, err := read()
		if err != nil {
			return nil, err
		}
		return snapshotio.ParseSnapshotMetadata(data)
	}
	metadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).To(func(string, string, *indexpb.StorageConfig, packed.ExternalSpecContext) (*datapb.SnapshotMetadata, error) {
		return parse()
	}).Build()
	t.Cleanup(func() { metadata.UnPatch() })
	explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).To(func([]string, string, string, string, *indexpb.StorageConfig, packed.ExternalSpecContext) ([]packed.FileInfo, string, error) {
		_, err := parse()
		return nil, "", err
	}).Build()
	t.Cleanup(func() { explore.UnPatch() })
}

func TestRefreshMilvusTableInvalidMetadataFailsJob(t *testing.T) {
	for _, tc := range []struct {
		name           string
		data           string
		validFirst     bool
		failStateWrite bool
		reason         string
	}{
		{"truncated_json", `{"corrupt manifest`, false, false, "failed to parse metadata JSON"},
		{"empty_metadata", "", false, false, "failed to parse metadata JSON"},
		{"corrupted_between_validation_and_explore", `{"corrupt manifest`, true, false, "failed to parse metadata JSON"},
		{"failed_state_persistence_retried", `{"corrupt manifest`, false, true, "failed to parse metadata JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			refreshMeta := createTestRefreshMeta(t)
			scheduler := newStubScheduler()
			schema := testMilvusTableTargetRefreshSchema()
			previousSchema := proto.Clone(schema)
			mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](), Segments: meta.NewSegmentsInfo()}
			mt.Collections.Insert(100, &meta.CollectionInfo{ID: 100, Schema: schema})
			segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 32, State: commonpb.SegmentState_Flushed})
			previousSegment := proto.Clone(segment.SegmentInfo)
			mt.Segments.SetSegment(10, segment)
			validMetadata, err := protojson.Marshal(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{Schema: testMilvusTableRefreshSchema(false)},
			})
			require.NoError(t, err)
			var reads atomic.Int32
			mockRefreshSnapshotReads(t, func() ([]byte, error) {
				if reads.Add(1) == 1 && tc.validFirst {
					return validMetadata, nil
				}
				return []byte(tc.data), nil
			})
			var persisted *datapb.ExternalCollectionRefreshJob
			failStateWrite := tc.failStateWrite
			save := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).To(func(_ *StubCatalog, _ context.Context, job *datapb.ExternalCollectionRefreshJob) error {
				if job.GetState() == indexpb.JobState_JobStateFailed && failStateWrite {
					failStateWrite = false
					return merr.WrapErrServiceUnavailable("metadata store unavailable")
				}
				persisted = proto.Clone(job).(*datapb.ExternalCollectionRefreshJob)
				return nil
			}).Build()
			defer save.UnPatch()
			var schemaUpdates atomic.Int32
			manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, &stubAllocator{nextID: 1000},
				refreshMeta, nil, testCollectionGetter(mt), func(context.Context, int64, string, string) error {
					schemaUpdates.Add(1)
					return nil
				}, nil).(*Manager)
			defer manager.Stop()

			jobID, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, schema.GetName(),
				"s3://bucket/snapshots/2/metadata/20.json", schema.GetExternalSpec())
			require.NoError(t, err)
			manager.wg.Wait()
			if tc.failStateWrite {
				job := refreshMeta.GetJob(jobID)
				require.Equal(t, indexpb.JobState_JobStateInit, job.GetState())
				require.Equal(t, indexpb.JobState_JobStateInit, persisted.GetState())
				manager.checker.processJob(job)
				manager.wg.Wait()
			}
			job, err := manager.GetJobProgress(ctx, jobID)
			require.NoError(t, err)
			require.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
			require.True(t, proto.Equal(job, persisted), "failure reason and terminal state must be persisted together")
			assert.Contains(t, job.GetFailReason(), tc.reason)
			assert.Contains(t, job.GetFailReason(), "external collection 100")
			assert.Contains(t, job.GetFailReason(), "/snapshots/2/metadata/20.json")
			assert.NotZero(t, job.GetEndTime())
			assert.Empty(t, job.GetTaskIds())
			assert.Empty(t, refreshMeta.GetTasksByJobID(jobID))
			assert.Zero(t, scheduler.GetEnqueueCount())
			assert.Nil(t, refreshMeta.GetActiveJobByCollectionID(100))
			assert.True(t, proto.Equal(previousSchema, mt.GetCollection(100).Schema))
			assert.True(t, proto.Equal(previousSegment, mt.Segments.GetSegment(10).SegmentInfo))
			assert.Zero(t, schemaUpdates.Load())

			// Terminal jobs must not re-read the invalid object on later ticks.
			readCount := reads.Load()
			manager.checker.processJob(job)
			manager.wg.Wait()
			assert.Equal(t, readCount, reads.Load())
			if tc.validFirst || tc.failStateWrite {
				assert.EqualValues(t, 2, readCount)
			} else {
				assert.EqualValues(t, 1, readCount)
			}
		})
	}
}

func TestExploreExternalFilesErrorPropagation(t *testing.T) {
	for _, scenario := range []string{"invalid_source", "invalid_spec", "missing_collection", "read_timeout", "service_unavailable", "allocate_attempt", "success"} {
		t.Run(scenario, func(t *testing.T) {
			job := &datapb.ExternalCollectionRefreshJob{
				CollectionId:   100,
				ExternalSource: "s3://bucket/data",
				ExternalSpec:   `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`,
			}
			mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()}
			mt.Collections.Insert(100, &meta.CollectionInfo{ID: 100, Schema: testMilvusTableTargetRefreshSchema()})
			var exploreErr error
			switch scenario {
			case "invalid_source":
				job.ExternalSource = "file:///tmp/data"
			case "invalid_spec":
				job.ExternalSource, job.ExternalSpec = "", "{"
			case "missing_collection":
				job.CollectionId = 999
			case "read_timeout":
				exploreErr = context.DeadlineExceeded
			case "service_unavailable":
				exploreErr = merr.WrapErrServiceUnavailable("storage unavailable")
			case "allocate_attempt":
				exploreErr = merr.WrapErrServiceUnavailable("allocator unavailable")
				allocate := mockey.Mock((*stubAllocator).AllocID).Return(int64(0), exploreErr).Build()
				defer allocate.UnPatch()
			}
			explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).
				Return([]packed.FileInfo{{FilePath: "a.parquet", NumRows: 10}}, "manifest.json", exploreErr).Build()
			defer explore.UnPatch()
			manager := &Manager{mt: mt, allocator: &stubAllocator{nextID: 1000}}

			files, manifest, err := manager.exploreExternalFiles(context.Background(), job)
			if scenario == "success" {
				require.NoError(t, err)
				require.Len(t, files, 1)
				assert.Equal(t, "a.parquet", files[0].GetFilePath())
				assert.EqualValues(t, 10, files[0].GetNumRows())
				assert.Equal(t, "manifest.json", manifest)
				return
			}
			require.Error(t, err)
			assert.Empty(t, files)
			assert.Empty(t, manifest)
			if exploreErr != nil {
				assert.ErrorIs(t, err, exploreErr)
				assert.Equal(t, merr.Code(exploreErr), merr.Code(err))
				// Neither timeout nor a retriable service failure may terminate the job.
				_, err = manager.createTasksForJob(context.Background(), job)
				var terminal *nonRetriableJobError
				assert.False(t, errors.As(err, &terminal))
			} else {
				assert.Zero(t, explore.Times(), "reject invalid jobs before accessing storage")
				if scenario == "missing_collection" {
					assert.ErrorIs(t, err, merr.ErrCollectionNotFound)
				}
			}
		})
	}
}

func TestCreateTasksForJobSnapshotErrorCodes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    string
		wantErr error
	}{
		{"corrupt_metadata", `{`, merr.ErrDataIntegrity},
	} {
		for _, failDuringExplore := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/explore=%t", tc.name, failDuringExplore), func(t *testing.T) {
				schema := testMilvusTableTargetRefreshSchema()
				mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()}
				mt.Collections.Insert(100, &meta.CollectionInfo{ID: 100, Schema: schema})
				validMetadata, err := protojson.Marshal(&datapb.SnapshotMetadata{
					Collection: &datapb.CollectionDescription{Schema: testMilvusTableRefreshSchema(false)},
				})
				require.NoError(t, err)
				reads := 0
				mockRefreshSnapshotReads(t, func() ([]byte, error) {
					reads++
					if failDuringExplore && reads == 1 {
						return validMetadata, nil
					}
					return []byte(tc.data), nil
				})
				manager := &Manager{mt: mt, allocator: &stubAllocator{nextID: 1000}}
				job := &datapb.ExternalCollectionRefreshJob{
					CollectionId: 100, ExternalSource: schema.GetExternalSource(), ExternalSpec: schema.GetExternalSpec(),
				}
				_, _, exploreErr := manager.exploreExternalFiles(context.Background(), job)
				require.ErrorIs(t, exploreErr, tc.wantErr)
				assert.Equal(t, merr.Code(tc.wantErr), merr.Code(exploreErr))
				reads = 0

				tasks, err := manager.createTasksForJob(context.Background(), job)
				var terminal *nonRetriableJobError
				require.ErrorAs(t, err, &terminal)
				assert.Contains(t, err.Error(), exploreErr.Error())
				assert.Empty(t, tasks)
				if failDuringExplore {
					assert.Equal(t, 2, reads)
				} else {
					assert.Equal(t, 1, reads)
				}
			})
		}
	}
}

func TestRefreshMilvusTableMetadataReadTimeoutRetries(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)
	schema := testMilvusTableTargetRefreshSchema()
	mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()}
	mt.Collections.Insert(100, &meta.CollectionInfo{ID: 100, Schema: schema})
	var reads atomic.Int32
	mockRefreshSnapshotReads(t, func() ([]byte, error) {
		if reads.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return []byte(`{"corrupt manifest`), nil
	})
	manager := NewExternalCollectionRefreshManager(ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 1000},
		refreshMeta, nil, testCollectionGetter(mt), nil, nil).(*Manager)
	defer manager.Stop()
	_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, schema.GetName(), "", "")
	require.NoError(t, err)
	manager.wg.Wait()
	job := refreshMeta.GetJob(1)
	require.Equal(t, indexpb.JobState_JobStateInit, job.GetState())
	assert.Empty(t, job.GetFailReason())

	manager.checker.processJob(job)
	manager.wg.Wait()
	assert.EqualValues(t, 2, reads.Load())
	assert.Equal(t, indexpb.JobState_JobStateFailed, refreshMeta.GetJob(1).GetState())
}

func TestCreateTasksForJobInvalidMetadataRedactsSource(t *testing.T) {
	_, metadataErr := snapshotio.ParseSnapshotMetadata([]byte(`{"corrupt manifest`))
	require.ErrorIs(t, metadataErr, merr.ErrDataIntegrity)
	// Source validation rejects userinfo before reading. Inject only the
	// dependency's real parse error here to test diagnostic redaction in isolation.
	explore := mockey.Mock((*Manager).exploreExternalFiles).
		Return(nil, "", metadataErr).Build()
	defer explore.UnPatch()
	for _, source := range []string{
		"s3://user:secret@bucket/snapshots/2/metadata/20.json?token=secret#secret",
		"s3://bucket/%zz?token=secret",
	} {
		t.Run(source, func(t *testing.T) {
			manager := &Manager{}
			_, err := manager.createTasksForJob(context.Background(), &datapb.ExternalCollectionRefreshJob{
				CollectionId: 100, ExternalSource: source,
			})
			require.Error(t, err)
			var perm *nonRetriableJobError
			require.ErrorAs(t, merr.Wrap(err, "outer context"), &perm)
			assert.Contains(t, err.Error(), metadataErr.Error())
			assert.NotContains(t, err.Error(), "secret")
			assert.NotContains(t, err.Error(), "user")
		})
	}
}

func TestEnsureTasksForInitJobRechecksState(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fresh *datapb.ExternalCollectionRefreshJob
	}{
		{"removed", nil},
		{"failed", &datapb.ExternalCollectionRefreshJob{JobId: 1, State: indexpb.JobState_JobStateFailed}},
		{"tasks_created", &datapb.ExternalCollectionRefreshJob{JobId: 1, State: indexpb.JobState_JobStateInit, TaskIds: []int64{10}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			getJob := mockey.Mock((*ExternalCollectionRefreshMeta).GetJob).To(func(_ *ExternalCollectionRefreshMeta, _ int64) *datapb.ExternalCollectionRefreshJob {
				if reads.Add(1) == 1 {
					return &datapb.ExternalCollectionRefreshJob{JobId: 1, State: indexpb.JobState_JobStateInit}
				}
				return tc.fresh
			}).Build()
			defer getJob.UnPatch()
			scheduler := newStubScheduler()
			manager := NewExternalCollectionRefreshManager(context.Background(), nil, nil, scheduler, nil,
				createTestRefreshMeta(t), nil, nil, nil, nil).(*Manager)
			defer manager.Stop()
			manager.ensureTasksForInitJob(1)
			manager.wg.Wait()
			assert.EqualValues(t, 2, reads.Load())
			assert.Zero(t, scheduler.GetEnqueueCount())
			assert.Empty(t, manager.initJobsInFlight)
		})
	}
}

func TestEnsureTasksForInitJobDeduplicatesExplore(t *testing.T) {
	refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{
		{JobId: 1, State: indexpb.JobState_JobStateInit},
	}, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var explores atomic.Int32
	explore := mockey.Mock((*Manager).exploreExternalFiles).To(
		func(_ *Manager, _ context.Context, _ *datapb.ExternalCollectionRefreshJob) ([]*datapb.ExternalFileInfo, string, error) {
			explores.Add(1)
			close(entered)
			<-release
			return nil, "", context.DeadlineExceeded
		}).Build()
	defer explore.UnPatch()
	manager := NewExternalCollectionRefreshManager(context.Background(), nil, nil, newStubScheduler(), nil,
		refreshMeta, nil, nil, nil, nil).(*Manager)
	defer func() {
		close(release)
		manager.Stop()
	}()
	manager.ensureTasksForInitJob(1)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("explore did not start")
	}
	manager.ensureTasksForInitJob(1)
	assert.EqualValues(t, 1, explores.Load())
}

func TestCreateTasksForJobPlanningFailures(t *testing.T) {
	for _, failure := range []string{"empty_source", "plan_tasks", "allocate_id", "publish_tasks"} {
		t.Run(failure, func(t *testing.T) {
			refreshMeta := createTestRefreshMeta(t)
			files := []*datapb.ExternalFileInfo{{FilePath: "a.parquet"}}
			if failure == "empty_source" {
				files = nil
			}
			explore := mockey.Mock((*Manager).exploreExternalFiles).Return(files, "manifest", nil).Build()
			defer explore.UnPatch()
			cause := merr.WrapErrServiceUnavailable("metadata unavailable")
			switch failure {
			case "plan_tasks":
				patch := mockey.Mock(planExternalRefreshOwnership).Return(nil, externalRefreshOwnershipSummary{}, cause).Build()
				defer patch.UnPatch()
			case "allocate_id":
				patch := mockey.Mock((*stubAllocator).AllocID).Return(int64(0), cause).Build()
				defer patch.UnPatch()
			case "publish_tasks":
				patch := mockey.Mock((*ExternalCollectionRefreshMeta).AddTasksToJob).Return(cause).Build()
				defer patch.UnPatch()
			}
			manager := &Manager{
				mt: &meta.Meta{Segments: meta.NewSegmentsInfo()}, refreshMeta: refreshMeta, allocator: &stubAllocator{nextID: 10},
			}
			_, err := manager.createTasksForJob(context.Background(), &datapb.ExternalCollectionRefreshJob{JobId: 1})
			require.Error(t, err)
			if failure == "empty_source" {
				var terminal *nonRetriableJobError
				assert.ErrorAs(t, err, &terminal)
			} else {
				assert.ErrorIs(t, err, cause)
			}
			assert.NotErrorIs(t, err, merr.ErrDataIntegrity)
			assert.NotErrorIs(t, err, merr.ErrOperationNotSupported)
		})
	}
}

func TestCreateTasksForJobFileRanges(t *testing.T) {
	param := &paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask
	original := param.GetValue()
	defer paramtable.Get().Save(param.Key, original)
	for _, size := range []string{"2", "10"} {
		t.Run(size, func(t *testing.T) {
			require.NoError(t, paramtable.Get().Save(param.Key, size))
			job := &datapb.ExternalCollectionRefreshJob{JobId: 1, State: indexpb.JobState_JobStateInit}
			refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{job}, nil)
			files := make([]*datapb.ExternalFileInfo, 5)
			for i := range files {
				files[i] = &datapb.ExternalFileInfo{FilePath: fmt.Sprintf("file-%d.parquet", i)}
			}
			explore := mockey.Mock((*Manager).exploreExternalFiles).Return(files, "manifest", nil).Build()
			defer explore.UnPatch()
			manager := NewExternalCollectionRefreshManager(context.Background(), &meta.Meta{Segments: meta.NewSegmentsInfo()}, nil, newStubScheduler(), &stubAllocator{},
				refreshMeta, nil, nil, nil, nil).(*Manager)
			defer manager.Stop()
			tasks, err := manager.createTasksForJob(context.Background(), job)
			require.NoError(t, err)
			if size == "2" {
				require.Len(t, tasks, 3)
			} else {
				require.Len(t, tasks, 1)
			}
			var next int64
			for _, id := range refreshMeta.GetJob(1).GetTaskIds() {
				planned := refreshMeta.GetTask(id)
				assert.Equal(t, next, planned.GetFileIndexBegin())
				next = planned.GetFileIndexEnd()
			}
			assert.EqualValues(t, len(files), next)
		})
	}
}

func TestSubmitRefreshJobWithIDStoresJobMetadata(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	schema := &schemapb.CollectionSchema{
		Name:           "ext",
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		Version:        7,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", ExternalField: "id"},
		},
	}
	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
		Segments:    meta.NewSegmentsInfo(),
	}
	mt.Collections.Insert(collectionID, &meta.CollectionInfo{
		ID:            collectionID,
		Schema:        schema,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
		refreshMeta, nil, testCollectionGetter(mt), nil, nil)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]*datapb.ExternalFileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()

	jobID, err := mgr.SubmitRefreshJobWithID(
		ctx, 1001, collectionID, "ext", "", "")
	assert.NoError(t, err)
	assert.Equal(t, int64(1001), jobID)

	job := refreshMeta.GetJob(1001)
	assert.NotNil(t, job)
	assert.Equal(t, collectionID, job.GetCollectionId())
	assert.Equal(t, "ext", job.GetCollectionName())
	assert.Equal(t, "s3://bucket/path", job.GetExternalSource())
	assert.Equal(t, `{"format":"parquet"}`, job.GetExternalSpec())

	mgr.Stop()
}

func TestCreateTasksForJob_PersistedOwnershipDrivesWorkerRequest(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.Key, "2")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.Key)

	collectionID := int64(100)
	schema := &schemapb.CollectionSchema{
		Name:           "ext",
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		Version:        9,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", ExternalField: "id"},
		},
	}
	segments := meta.NewSegmentsInfo()
	segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           10,
		CollectionID: collectionID,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: "manifest-10",
	}))
	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
		Segments:    segments,
	}
	mt.Collections.Insert(collectionID, &meta.CollectionInfo{
		ID:            collectionID,
		Schema:        schema,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
		refreshMeta, nil, testCollectionGetter(mt), nil, nil).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]*datapb.ExternalFileInfo{
			{FilePath: "f0.parquet", NumRows: 10},
			{FilePath: "f1.parquet", NumRows: 10},
			{FilePath: "f2.parquet", NumRows: 10},
			{FilePath: "f3.parquet", NumRows: 10},
		}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()
	mockReadFragments := mockey.Mock(packed.ReadFragmentsFromManifest).
		To(func(manifestPath string, _ *indexpb.StorageConfig, _ []string) ([]packed.Fragment, error) {
			switch manifestPath {
			case "manifest-10":
				return []packed.Fragment{{FilePath: "f1.parquet"}, {FilePath: "f2.parquet"}}, nil
			default:
				return nil, errors.New("unexpected manifest path")
			}
		}).Build()
	defer mockReadFragments.UnPatch()

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1001,
		CollectionId:   collectionID,
		CollectionName: "ext",
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
		State:          indexpb.JobState_JobStateInit,
	}
	assert.NoError(t, refreshMeta.AddJob(job))

	tasks, err := mgr.createTasksForJob(ctx, job)
	assert.NoError(t, err)
	require.Len(t, tasks, 1)

	committedTasks, err := refreshMeta.GetCommittedTasksByJobID(job.GetJobId())
	assert.NoError(t, err)
	require.Len(t, committedTasks, 1)
	persistedTask := committedTasks[0]
	assert.Equal(t, int64(0), persistedTask.GetFileIndexBegin())
	assert.Equal(t, int64(4), persistedTask.GetFileIndexEnd())
	assert.Equal(t, []int64{10}, persistedTask.GetOwnedSegmentIds())

	cluster := &stubCluster{}
	mgr.wrapTask(persistedTask).CreateTaskOnWorker(1, cluster, taskresource.ExternalRefresh())
	require.NotNil(t, cluster.refreshReq)
	assert.Equal(t, "manifest-path", cluster.refreshReq.GetExploreManifestPath())
	assert.Equal(t, int64(0), cluster.refreshReq.GetFileIndexBegin())
	assert.Equal(t, int64(4), cluster.refreshReq.GetFileIndexEnd())
	require.Len(t, cluster.refreshReq.GetCurrentSegments(), 1)
	assert.Equal(t, int64(10), cluster.refreshReq.GetCurrentSegments()[0].GetID())
}

func TestExploreExternalFiles_UsesUniqueAttemptDirectories(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(collectionID, &meta.CollectionInfo{
		ID: collectionID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			FieldID:       100,
			Name:          "id",
			ExternalField: "id",
		}}},
	})
	mgr := &Manager{
		mt:        &meta.Meta{Collections: collections},
		allocator: &stubAllocator{nextID: 300},
	}

	baseDirs := make([]string, 0, 2)
	mockExplore := mockey.Mock(packed.ExploreFilesReturnManifestPath).
		To(func(_ []string, _ string, baseDir, _ string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext) ([]packed.FileInfo, string, error) {
			baseDirs = append(baseDirs, baseDir)
			return []packed.FileInfo{{FilePath: "f.parquet", NumRows: 1}}, baseDir + "/manifest", nil
		}).Build()
	defer mockExplore.UnPatch()

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          42,
		CollectionId:   collectionID,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`,
	}
	for range 2 {
		_, _, err := mgr.exploreExternalFiles(ctx, job)
		assert.NoError(t, err)
	}
	assert.Equal(t, []string{
		"__explore_temp__/coord_42/attempt_301",
		"__explore_temp__/coord_42/attempt_302",
	}, baseDirs)
}

func TestCreateTasksForJob_UnreadableBaselineManifest(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	jobID := int64(1001)

	segments := meta.NewSegmentsInfo()
	segments.SetSegment(10, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           10,
		CollectionID: collectionID,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: "baseline-manifest",
	}})
	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
		Segments:    segments,
	}
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	alloc := &stubAllocator{nextID: 2000}
	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), alloc,
		refreshMeta, nil, testCollectionGetter(mt), nil, nil).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]*datapb.ExternalFileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()
	mockRead := mockey.Mock(packed.ReadFragmentsFromManifest).
		Return(nil, errors.New("manifest read failed")).
		Build()
	defer mockRead.UnPatch()

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:        jobID,
		CollectionId: collectionID,
		State:        indexpb.JobState_JobStateInit,
	}
	assert.NoError(t, refreshMeta.AddJob(job))

	tasks, err := mgr.createTasksForJob(ctx, job)
	assert.ErrorContains(t, err, "read external refresh baseline manifests")
	assert.Empty(t, tasks)
	assert.Equal(t, int64(2000), alloc.nextID)
	assert.Empty(t, refreshMeta.GetTasksByJobID(jobID))
	assert.Empty(t, refreshMeta.GetJob(jobID).GetTaskIds())
}

func TestCreateTasksForJob_PartialPersistenceIsUnpublished(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.Key, "1")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.Key)

	const (
		jobID        = int64(1001)
		collectionID = int64(100)
	)
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:        jobID,
		CollectionId: collectionID,
		State:        indexpb.JobState_JobStateInit,
	}
	assert.NoError(t, refreshMeta.AddJob(job))

	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
		Segments:    meta.NewSegmentsInfo(),
	}
	cm := &recordingChunkManager{}
	mgr := NewExternalCollectionRefreshManager(
		ctx,
		mt,
		nil, newStubScheduler(),
		&stubAllocator{nextID: 2000},
		refreshMeta,
		nil,
		testCollectionGetter(mt),
		nil,
		cm,
	).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]*datapb.ExternalFileInfo{
			{FilePath: "s3://bucket/path/a.parquet", NumRows: 10},
			{FilePath: "s3://bucket/path/b.parquet", NumRows: 10},
		}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()
	saveCalls := 0
	mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
		To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshTask) error {
			saveCalls++
			if saveCalls == 2 {
				return errors.New("save second task failed")
			}
			return nil
		}).Build()
	defer mockSaveTask.UnPatch()

	tasks, err := mgr.createTasksForJob(ctx, job)
	assert.ErrorContains(t, err, "save second task failed")
	assert.Empty(t, tasks)
	assert.Equal(t, 2, saveCalls)
	assert.Empty(t, refreshMeta.GetTasksByJobID(jobID))
	assert.Empty(t, refreshMeta.GetJob(jobID).GetTaskIds())
	prefixes, removes := cm.snapshot()
	assert.Empty(t, prefixes)
	assert.Empty(t, removes)
}

func TestCreateTasksForJob_TerminalJobRejectsLatePlanAndCleansExplore(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()

	const (
		jobID        = int64(1001)
		collectionID = int64(100)
	)
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)
	staleJob := &datapb.ExternalCollectionRefreshJob{
		JobId:        jobID,
		CollectionId: collectionID,
		State:        indexpb.JobState_JobStateInit,
	}
	assert.NoError(t, refreshMeta.AddJob(staleJob))
	applied, err := refreshMeta.UpdateJobState(jobID, indexpb.JobState_JobStateFailed, "timeout")
	assert.NoError(t, err)
	assert.True(t, applied)

	mt := &meta.Meta{
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
		Segments:    meta.NewSegmentsInfo(),
	}
	cm := &recordingChunkManager{}
	mgr := NewExternalCollectionRefreshManager(
		ctx,
		mt,
		nil,
		newStubScheduler(),
		&stubAllocator{nextID: 2000},
		refreshMeta,
		nil,
		testCollectionGetter(mt),
		nil,
		cm,
	).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]*datapb.ExternalFileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()
	saveCalls := 0
	mockSaveTask := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshTask).
		To(func(_ context.Context, _ *datapb.ExternalCollectionRefreshTask) error {
			saveCalls++
			return nil
		}).Build()
	defer mockSaveTask.UnPatch()

	tasks, err := mgr.createTasksForJob(ctx, staleJob)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
	assert.Empty(t, tasks)
	assert.Zero(t, saveCalls)
	assert.Empty(t, refreshMeta.GetTasksByJobID(jobID))
	assert.Empty(t, refreshMeta.GetJob(jobID).GetTaskIds())
	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_1001/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_1001"}, removes)
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsMergesTaskResults(t *testing.T) {
	ctx := context.Background()
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)

	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1001,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		KeptSegments:    []int64{1},
		UpdatedSegments: []*datapb.SegmentInfo{newTestExternalRefreshSegment(10, 100, 7)},
	}, 1)
	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1002,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		UpdatedSegments: []*datapb.SegmentInfo{newTestExternalRefreshSegment(20, 100, 7)},
	}, 2)
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001, 1002)

	segments := meta.NewSegmentsInfo()
	segments.SetSegment(1, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           1,
		CollectionID: 100,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    5,
	}})
	segments.SetSegment(2, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           2,
		CollectionID: 100,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    6,
	}})
	segments.SetSegment(3, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           3,
		CollectionID: 100,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    9,
	}})
	mt := &meta.Meta{
		Catalog:     catalog,
		Segments:    segments,
		Collections: newTestCollections(100),
	}
	mgr := &Manager{
		mt:          mt,
		refreshMeta: refreshMeta,
	}

	err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.NoError(t, err)

	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(1).GetState())
	assert.Equal(t, commonpb.SegmentState_Dropped, mt.Segments.GetSegment(2).GetState())
	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(3).GetState())
	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(10).GetState())
	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(20).GetState())
	assert.Equal(t, int64(7), mt.Segments.GetSegment(10).GetNumOfRows())
	assert.Equal(t, int64(7), mt.Segments.GetSegment(20).GetNumOfRows())
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsRejectsCrossTaskResult(t *testing.T) {
	for _, test := range []struct {
		name            string
		keptSegments    []int64
		updatedSegments []*datapb.SegmentInfo
	}{
		{name: "kept", keptSegments: []int64{2}},
		{name: "updated", updatedSegments: []*datapb.SegmentInfo{{ID: 2, CollectionID: 100}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			refreshMeta := createTestRefreshMeta(t)
			addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
				TaskId:          1001,
				JobId:           1,
				CollectionId:    100,
				State:           indexpb.JobState_JobStateFinished,
				ResultReady:     true,
				KeptSegments:    test.keptSegments,
				UpdatedSegments: test.updatedSegments,
			}, 1)
			addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
				TaskId:       1002,
				JobId:        1,
				CollectionId: 100,
				State:        indexpb.JobState_JobStateFinished,
				ResultReady:  true,
			}, 2)
			publishManagerTestTasks(t, refreshMeta, 1, 100, 1001, 1002)

			mgr := &Manager{refreshMeta: refreshMeta}
			err := mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
				JobId:        1,
				CollectionId: 100,
			})
			assert.ErrorContains(t, err, "owned by task 1002")
		})
	}
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsRejectsLegacyTask(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)
	assert.NoError(t, refreshMeta.AddTask(&datapb.ExternalCollectionRefreshTask{
		TaskId:       1001,
		JobId:        1,
		CollectionId: 100,
		State:        indexpb.JobState_JobStateFinished,
		ResultReady:  true,
	}))
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001)

	mgr := &Manager{refreshMeta: refreshMeta}
	err := mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.ErrorContains(t, err, "unsupported ownership plan version 0")
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsWithoutBaseline(t *testing.T) {
	ctx := context.Background()
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)
	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1001,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		UpdatedSegments: []*datapb.SegmentInfo{newTestExternalRefreshSegment(10, 100, 7)},
	})
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001)

	mt := &meta.Meta{
		Catalog:     catalog,
		Segments:    meta.NewSegmentsInfo(),
		Collections: newTestCollections(100),
	}
	mgr := &Manager{mt: mt, refreshMeta: refreshMeta}
	err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.NoError(t, err)
	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(10).GetState())
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsRejectsNonFinishedTask(t *testing.T) {
	ctx := context.Background()
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)

	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1001,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		UpdatedSegments: []*datapb.SegmentInfo{{ID: 10, CollectionID: 100, NumOfRows: 7}},
	})
	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:       1002,
		JobId:        1,
		CollectionId: 100,
		State:        indexpb.JobState_JobStateInProgress,
	})
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001, 1002)

	mt := &meta.Meta{
		Catalog:     catalog,
		Segments:    meta.NewSegmentsInfo(),
		Collections: newTestCollections(100),
	}
	updateCalls := 0
	mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(func(_ *meta.Meta, _ context.Context, _ ...meta.UpdateOperator) error {
		updateCalls++
		return nil
	}).Build()
	defer mockUpdate.UnPatch()

	mgr := &Manager{
		mt:          mt,
		refreshMeta: refreshMeta,
	}

	err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "non-finished task")
	assert.Equal(t, 0, updateCalls)
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsRejectsDuplicateUpdatedSegment(t *testing.T) {
	ctx := context.Background()
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)

	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1001,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		UpdatedSegments: []*datapb.SegmentInfo{{ID: 10, CollectionID: 100, NumOfRows: 7}},
	})
	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1002,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		UpdatedSegments: []*datapb.SegmentInfo{{ID: 10, CollectionID: 100, NumOfRows: 8}},
	})
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001, 1002)

	mt := &meta.Meta{
		Catalog:     catalog,
		Segments:    meta.NewSegmentsInfo(),
		Collections: newTestCollections(100),
	}
	updateCalls := 0
	mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(func(_ *meta.Meta, _ context.Context, _ ...meta.UpdateOperator) error {
		updateCalls++
		return nil
	}).Build()
	defer mockUpdate.UnPatch()

	mgr := &Manager{
		mt:          mt,
		refreshMeta: refreshMeta,
	}

	err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate updated segment")
	assert.Equal(t, 0, updateCalls)
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsRejectsMissingTaskResult(t *testing.T) {
	ctx := context.Background()
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)

	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:       1001,
		JobId:        1,
		CollectionId: 100,
		State:        indexpb.JobState_JobStateFinished,
	})
	addManagerOwnershipTask(t, refreshMeta, &datapb.ExternalCollectionRefreshTask{
		TaskId:          1002,
		JobId:           1,
		CollectionId:    100,
		State:           indexpb.JobState_JobStateFinished,
		ResultReady:     true,
		KeptSegments:    []int64{1},
		UpdatedSegments: []*datapb.SegmentInfo{{ID: 20, CollectionID: 100, NumOfRows: 7}},
	}, 1)
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001, 1002)

	mt := &meta.Meta{
		Catalog:     catalog,
		Segments:    meta.NewSegmentsInfo(),
		Collections: newTestCollections(100),
	}
	updateCalls := 0
	mockUpdate := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(func(_ *meta.Meta, _ context.Context, _ ...meta.UpdateOperator) error {
		updateCalls++
		return nil
	}).Build()
	defer mockUpdate.UnPatch()

	mgr := &Manager{
		mt:          mt,
		refreshMeta: refreshMeta,
	}

	err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "without persisted refresh result")
	assert.Equal(t, 0, updateCalls)
}

func TestRefreshMilvusTableStructMismatchPreservesSegments(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)
	scheduler := newStubScheduler()
	schema := testMilvusTableTargetRefreshSchema()
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "items", FieldID: 110, Fields: []*schemapb.FieldSchema{{Name: "items[renamed]", ExternalField: "items[value]", FieldID: 111, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}}}}
	source := testMilvusTableRefreshSchema(false)
	source.StructArrayFields = []*schemapb.StructArrayFieldSchema{proto.Clone(schema.StructArrayFields[0]).(*schemapb.StructArrayFieldSchema)}
	schema.StructArrayFields[0].ExternalField = "items"
	source.StructArrayFields[0].Fields[0].Name = "items[value]"
	source.StructArrayFields[0].Fields[0].ExternalField = ""
	data, err := protojson.Marshal(&datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}})
	require.NoError(t, err)
	mockRefreshSnapshotReads(t, func() ([]byte, error) { return data, nil })
	previousSchema := proto.Clone(schema)
	mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](), Segments: meta.NewSegmentsInfo()}
	mt.Collections.Insert(100, &meta.CollectionInfo{ID: 100, Schema: schema})
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 32, State: commonpb.SegmentState_Flushed})
	previousSegment := proto.Clone(segment.SegmentInfo)
	mt.Segments.SetSegment(10, segment)
	var schemaUpdates atomic.Int32
	manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, &stubAllocator{nextID: 1000}, refreshMeta, nil, testCollectionGetter(mt), func(context.Context, int64, string, string) error { schemaUpdates.Add(1); return nil }, nil).(*Manager)
	defer manager.Stop()
	jobID, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, schema.GetName(), "s3://bucket/snapshots/2/metadata/20.json", schema.GetExternalSpec())
	require.NoError(t, err)
	manager.wg.Wait()
	job, err := manager.GetJobProgress(ctx, jobID)
	require.NoError(t, err)
	require.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
	require.Contains(t, job.GetFailReason(), `struct child "items[renamed]" must map to "items[renamed]"; external_field="items[value]"`)
	require.Empty(t, job.GetTaskIds())
	require.Empty(t, refreshMeta.GetTasksByJobID(jobID))
	require.Zero(t, scheduler.GetEnqueueCount())
	require.True(t, proto.Equal(previousSchema, mt.GetCollection(100).Schema))
	require.True(t, proto.Equal(previousSegment, mt.Segments.GetSegment(10).SegmentInfo))
	require.Zero(t, schemaUpdates.Load())
}

func TestValidateMilvusTableRefreshStructIdentity(t *testing.T) {
	for _, change := range []string{"none", "rename", "type", "missing", "added", "parent_added", "parent_added_to_scalar_projection", "parent_missing", "mapping_missing", "unselected_changed", "unselected_removed", "nullable", "field_id"} {
		t.Run(change, func(t *testing.T) {
			source := testMilvusTableRefreshSchema(false)
			source.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "items", FieldID: 110, Fields: []*schemapb.FieldSchema{{Name: "items[value]", FieldID: 111, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}}}}
			target := testMilvusTableTargetRefreshSchema()
			target.StructArrayFields = []*schemapb.StructArrayFieldSchema{proto.Clone(source.StructArrayFields[0]).(*schemapb.StructArrayFieldSchema)}
			target.StructArrayFields[0].ExternalField = "items"
			target.StructArrayFields[0].Fields[0].ExternalField = "items[value]"
			source.StructArrayFields[0].Fields = append(source.StructArrayFields[0].Fields, &schemapb.FieldSchema{Name: "items[ignored]", FieldID: 113, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64})
			// Snapshot metadata retains provenance that the public target schema omits.
			source.StructArrayFields[0].Fields[0].TypeParams = []*commonpb.KeyValuePair{{Key: common.StructSubFieldAddedKey, Value: "true"}}
			switch change {
			case "rename":
				target.StructArrayFields[0].Fields[0].Name = "items[renamed]"
			case "type":
				source.StructArrayFields[0].Fields[0].ElementType = schemapb.DataType_Double
			case "missing":
				source.StructArrayFields[0].Fields = nil
			case "added":
				source.StructArrayFields[0].Fields = append(source.StructArrayFields[0].Fields, &schemapb.FieldSchema{Name: "items[extra]", FieldID: 112, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64})
			case "parent_added", "parent_added_to_scalar_projection":
				source.StructArrayFields = append(source.StructArrayFields, &schemapb.StructArrayFieldSchema{
					Name:    "refresh_meta",
					FieldID: 114,
					Fields: []*schemapb.FieldSchema{
						{Name: "refresh_meta[note]", FieldID: 115, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar},
					},
				})
				if change == "parent_added_to_scalar_projection" {
					target.StructArrayFields = nil
				}
			case "mapping_missing":
				target.StructArrayFields[0].ExternalField = ""
			case "parent_missing":
				source.StructArrayFields = nil
			case "unselected_changed":
				source.StructArrayFields[0].Fields[1].ElementType = schemapb.DataType_Double
			case "unselected_removed":
				source.StructArrayFields[0].Fields = source.StructArrayFields[0].Fields[:1]
			case "nullable":
				source.StructArrayFields[0].Nullable = true
			case "field_id":
				source.StructArrayFields[0].Fields[0].FieldID++
			}
			read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(&datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil).Build()
			defer read.UnPatch()
			err := validateMilvusTableRefreshSchema(&datapb.ExternalCollectionRefreshJob{ExternalSource: "s3://bucket/snapshot.json", ExternalSpec: target.ExternalSpec}, target)
			switch change {
			case "none", "added", "parent_added", "parent_added_to_scalar_projection", "unselected_changed", "unselected_removed", "field_id":
				require.NoError(t, err)
			case "mapping_missing":
				require.ErrorIs(t, err, errMilvusTableRefreshSchemaInvalid)
				require.ErrorContains(t, err, `target struct "items" must set external_field mapping`)
			case "parent_missing":
				require.ErrorIs(t, err, errMilvusTableRefreshSchemaInvalid)
				require.ErrorContains(t, err, `target struct "items" (external_field="items") is missing from the source snapshot`)
			default:
				require.ErrorIs(t, err, errMilvusTableRefreshSchemaInvalid)
			}
		})
	}
}

// Physical column checks belong to the DataNode manifest readers, not planning.
func TestExploreMilvusTableDoesNotScanSourceColumns(t *testing.T) {
	paramtable.Init()
	source := testMilvusTableRefreshSchema(false)
	source.Fields = append(source.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "extra", DataType: schemapb.DataType_Int64, Nullable: true})
	target := testMilvusTableTargetRefreshSchema()
	target.Fields = append(target.Fields, &schemapb.FieldSchema{FieldID: 101, Name: "mapped_extra", ExternalField: "extra", DataType: schemapb.DataType_Int64, Nullable: true})
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(100, &meta.CollectionInfo{ID: 100, Schema: target})
	manager := &Manager{mt: &meta.Meta{Collections: collections}, allocator: &stubAllocator{nextID: 1000}}
	read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(&datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil).Build()
	defer read.UnPatch()
	expected := []packed.FileInfo{{FilePath: "source-manifest", SourceSegmentID: 20, NumRows: 3}}
	explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).Return(expected, "explore", nil).Build()
	defer explore.UnPatch()
	// A source manifest read would fail here. Planning must still return its files.
	columns := mockey.Mock(packed.GetManifestHandleWithExtfs).Return(nil, merr.WrapErrServiceUnavailableMsg("must not read source manifests in DataCoord")).Build()
	defer columns.UnPatch()
	files, manifest, err := manager.exploreExternalFiles(context.Background(), &datapb.ExternalCollectionRefreshJob{JobId: 1, CollectionId: 100, ExternalSource: target.ExternalSource, ExternalSpec: target.ExternalSpec})
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, "source-manifest", files[0].GetFilePath())
	require.Equal(t, int64(3), files[0].GetNumRows())
	require.Equal(t, "explore", manifest)
	require.Zero(t, columns.Times())
}

func TestValidateMilvusTableRefreshSchemaErrorClass(t *testing.T) {
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		ExternalSource: "s3://bucket/snapshots/1/metadata/10.json",
		ExternalSpec:   testMilvusTableTargetRefreshSchema().GetExternalSpec(),
	}

	t.Run("metadata_read_error_is_retryable", func(t *testing.T) {
		readErr := errors.New("temporary metadata read failure")
		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(nil, readErr).Build()
		defer mockRead.UnPatch()

		err := validateMilvusTableRefreshSchema(job, testMilvusTableTargetRefreshSchema())
		assert.Error(t, err)
		assert.False(t, errors.Is(err, errMilvusTableRefreshSchemaInvalid))
		assert.ErrorIs(t, err, readErr)
	})

	t.Run("missing_source_schema_is_non_retriable", func(t *testing.T) {
		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{},
			}, nil).Build()
		defer mockRead.UnPatch()

		err := validateMilvusTableRefreshSchema(job, testMilvusTableTargetRefreshSchema())
		assert.Error(t, err)
		assert.ErrorIs(t, err, errMilvusTableRefreshSchemaInvalid)
		assert.Contains(t, err.Error(), "missing collection schema")
	})

	t.Run("external_source_schema_is_non_retriable", func(t *testing.T) {
		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{
					Schema: testMilvusTableRefreshSchema(true),
				},
			}, nil).Build()
		defer mockRead.UnPatch()

		err := validateMilvusTableRefreshSchema(job, testMilvusTableTargetRefreshSchema())
		assert.Error(t, err)
		assert.ErrorIs(t, err, errMilvusTableRefreshSchemaInvalid)
		assert.Contains(t, err.Error(), "source snapshot is an external collection")
	})

	t.Run("schema_mismatch_is_non_retriable", func(t *testing.T) {
		sourceSchema := testMilvusTableRefreshSchema(false)
		sourceSchema.Fields[0].DataType = schemapb.DataType_VarChar
		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{
					Schema: sourceSchema,
				},
			}, nil).Build()
		defer mockRead.UnPatch()

		err := validateMilvusTableRefreshSchema(job, testMilvusTableTargetRefreshSchema())
		assert.Error(t, err)
		assert.ErrorIs(t, err, errMilvusTableRefreshSchemaInvalid)
		assert.Contains(t, err.Error(), "source schema does not match target collection schema")
	})

	t.Run("matching_schema_passes", func(t *testing.T) {
		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{
					Schema: testMilvusTableRefreshSchema(false),
				},
			}, nil).Build()
		defer mockRead.UnPatch()

		err := validateMilvusTableRefreshSchema(job, testMilvusTableTargetRefreshSchema())
		assert.NoError(t, err)
	})
}

func TestExternalCollectionRefreshManager_NewManager(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)

	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)
	assert.NotNil(t, manager)
}

func TestExternalCollectionRefreshManager_StartStop(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)

	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

	// Mock inspector and checker run methods to avoid actual execution
	mockInspectorRun := mockey.Mock((*externalCollectionRefreshInspector).run).Return().Build()
	defer mockInspectorRun.UnPatch()

	mockCheckerRun := mockey.Mock((*externalCollectionRefreshChecker).run).Return().Build()
	defer mockCheckerRun.UnPatch()

	// Start should not panic
	manager.Start()

	// Stop should not panic and should be idempotent
	manager.Stop()
	manager.Stop() // Call again to verify idempotency
}

func TestExternalCollectionRefreshManager_SubmitRefreshJobWithID(t *testing.T) {
	ctx := context.Background()

	t.Run("success", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{nextID: 1000}
		scheduler := newStubScheduler()

		// Create a mock meta with external collection. ExternalSpec must be
		// valid JSON now that createTasksForJob → exploreExternalFiles parses
		// it via externalspec.ParseExternalSpec (added in Part 8 cross-bucket).
		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{
			Collections: collections,
			Segments:    meta.NewSegmentsInfo(),
		}

		// Mock IsExternalCollection to return true
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		// Mock exploreExternalFiles so the test does not need real S3 + parquet.
		// Returns one file so createTasksForJob produces a single task chunk.
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]*datapb.ExternalFileInfo{{FilePath: "s3://bucket/path/file.parquet", NumRows: 100}}, "s3://bucket/path/manifest", nil).Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		jobID, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)
		assert.Equal(t, int64(1), jobID)

		// Verify job was created
		job := refreshMeta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, int64(1), job.GetJobId())
		assert.Equal(t, int64(100), job.GetCollectionId())
		manager.Stop()
	})

	t.Run("idempotent_job_exists", func(t *testing.T) {
		now := time.Now().UnixMilli()
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInProgress,
			StartTime:    now,
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, nil)

		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		// Should return without error if job already exists
		jobID, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)
		assert.Equal(t, int64(1), jobID)
	})

	t.Run("collection_not_found", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		// Empty meta, no collections
		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		mt := &meta.Meta{Collections: collections}

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 999, "test_collection", "", "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})

	t.Run("not_external_collection", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		// Create a mock meta with non-external collection
		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "", // Not external
			},
		})
		mt := &meta.Meta{Collections: collections}

		// Mock typeutil.IsExternalCollection to return false
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(false).Build()
		defer mockIsExternal.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not an external collection")
	})

	t.Run("async_task_creation_failure_leaves_job_in_init", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{}

		// Mock AllocID to return error — triggers createTasksForJob failure
		// in the async Phase B goroutine.
		mockAllocID := mockey.Mock((*stubAllocator).AllocID).Return(int64(0), errors.New("alloc failed")).Build()
		defer mockAllocID.UnPatch()

		scheduler := newStubScheduler()

		// Create a mock meta with external collection
		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{
			Collections: collections,
			Segments:    meta.NewSegmentsInfo(),
		}

		// Mock IsExternalCollection to return true
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]*datapb.ExternalFileInfo{{FilePath: "s3://bucket/path/file.parquet", NumRows: 100}}, "manifest", nil).
			Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		// Phase A persists the Init job and returns success. Phase B runs
		// in the background; its failure (AllocID error here) is logged
		// but does NOT unwind the job — that's the whole point of the
		// two-phase split. The job lingers in Init until the checker tick
		// retries or tryTimeoutJob marks it Failed. Stop() waits for the
		// background goroutine to complete so the assertion is stable.
		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)

		manager.Stop()

		job := refreshMeta.GetJob(1)
		assert.NotNil(t, job, "job should remain in Init state for retry")
		assert.Equal(t, indexpb.JobState_JobStateInit, job.GetState())
		assert.Empty(t, job.GetTaskIds(), "no tasks should be persisted after async failure")
	})

	t.Run("ffi_explore_error_marks_job_failed_non_retriable", func(t *testing.T) {
		// Regression for #49233: any FFI failure during explore (NoSuchBucket,
		// AccessDenied, DNS NXDOMAIN, malformed URI, ...) is wrapped by the
		// loon FFI layer as ErrLoonTransient. Without classification this
		// looped forever as RefreshPending. Treat all FFI explore failures
		// as terminal so the job transitions to RefreshFailed and the user
		// gets a clear signal.
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{nextID: 1000}
		scheduler := newStubScheduler()

		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket-does-not-exist/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{Collections: collections}

		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		ffiErr := errors.Wrap(packed.ErrLoonTransient, "FFI operation failed: AWS Error NO_SUCH_BUCKET during ListObjectsV2")
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return(nil, "", ffiErr).Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)

		manager.Stop()

		job := refreshMeta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState(),
			"FFI explore failure must transition job to Failed, not loop in Init")
		assert.Contains(t, job.GetFailReason(), "explore external files failed")
		assert.Contains(t, job.GetFailReason(), "NO_SUCH_BUCKET",
			"underlying error must be surfaced to operators")
	})

	t.Run("empty_explore_result_marks_job_failed_without_eager_cleanup", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{nextID: 1000}
		scheduler := newStubScheduler()
		chunkManager := &recordingChunkManager{}

		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{Collections: collections}

		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]*datapb.ExternalFileInfo{}, "__explore_temp__/coord_1/attempt_1001/manifest", nil).
			Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(
			ctx,
			mt,
			nil,
			scheduler,
			alloc,
			refreshMeta,
			nil,
			testCollectionGetter(mt),
			nil,
			chunkManager,
		)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)
		manager.Stop()

		job := refreshMeta.GetJob(1)
		require.NotNil(t, job)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
		assert.Contains(t, job.GetFailReason(), "no files found")
		prefixes, removes := chunkManager.snapshot()
		assert.Empty(t, prefixes)
		assert.Empty(t, removes)
	})

	t.Run("input_error_marks_job_failed_non_retriable", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{nextID: 1000}
		scheduler := newStubScheduler()

		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"milvus-table"}`,
			},
		})
		mt := &meta.Meta{Collections: collections}

		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		inputErr := merr.WrapErrParameterInvalidMsg("milvus-table requires external_source to be a snapshot metadata JSON path")
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return(nil, "", inputErr).Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)

		manager.Stop()

		job := refreshMeta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState(),
			"input errors must transition the job to Failed, not loop in Init")
		assert.Contains(t, job.GetFailReason(), "snapshot metadata JSON path")
	})

	t.Run("milvus_table_schema_error_marks_job_failed_non_retriable", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{nextID: 1000}
		scheduler := newStubScheduler()

		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID:     100,
			Schema: testMilvusTableTargetRefreshSchema(),
		})
		mt := &meta.Meta{Collections: collections}

		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{},
			}, nil).Build()
		defer mockRead.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.NoError(t, err)

		manager.Stop()

		job := refreshMeta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState(),
			"schema validation failure must transition job to Failed, not loop in Init")
		assert.Contains(t, job.GetFailReason(), "explore external files failed")
		assert.Contains(t, job.GetFailReason(), "milvus-table refresh schema invalid")
	})

	t.Run("reject_when_active_job_exists", func(t *testing.T) {
		now := time.Now().UnixMilli()
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInProgress,
			StartTime:    now,
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, nil)

		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		// Create a mock meta with external collection
		collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
		collections.Insert(100, &meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   "iceberg",
			},
		})
		mt := &meta.Meta{Collections: collections}

		// Mock IsExternalCollection to return true
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil)

		// Submit a new job with different ID should fail
		_, err := manager.SubmitRefreshJobWithID(ctx, 2, 100, "test_collection", "", "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "already in progress")

		// Verify old job was NOT changed
		oldJob := refreshMeta.GetJob(1)
		assert.NotNil(t, oldJob)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, oldJob.GetState())
	})
}

func TestExternalCollectionRefreshManager_GetJobProgress(t *testing.T) {
	ctx := context.Background()

	t.Run("job_exists", func(t *testing.T) {
		now := time.Now().UnixMilli()
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInit,
			StartTime:    now,
		}
		existingTask := &datapb.ExternalCollectionRefreshTask{
			TaskId:   1001,
			JobId:    1,
			State:    indexpb.JobState_JobStateInProgress,
			Progress: 50,
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, []*datapb.ExternalCollectionRefreshTask{existingTask})

		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.NoError(t, err)
		assert.NotNil(t, job)
		assert.Equal(t, int64(1), job.GetJobId())
		// State should be aggregated from tasks
		assert.Equal(t, indexpb.JobState_JobStateInProgress, job.GetState())
		assert.Equal(t, int64(50), job.GetProgress())
	})

	t.Run("job_exists_no_tasks_keeps_persisted_state", func(t *testing.T) {
		now := time.Now().UnixMilli()
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInit,
			StartTime:    now,
		}
		// No tasks for this job
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, nil)

		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.NoError(t, err)
		assert.NotNil(t, job)
		// When no tasks exist, should keep the persisted state (Init), not overwrite to None
		assert.Equal(t, indexpb.JobState_JobStateInit, job.GetState())
	})

	t.Run("index_wait_progress_reaches_the_client", func(t *testing.T) {
		// During the wait every task is Finished, so the task aggregate is a
		// flat 100 and says nothing about it. The job's persisted progress is
		// the indexed fraction - the only signal there is - so a client polling
		// DescribeRefresh must see that, not a constant 99.
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:                1,
			CollectionId:         100,
			State:                indexpb.JobState_JobStateInProgress,
			Progress:             94,
			IndexWaitStartedTime: time.Now().UnixMilli(),
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, tasks)
		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.NoError(t, err)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, job.GetState())
		assert.Equal(t, int64(94), job.GetProgress(),
			"the index-wait progress must reach the client, not a flat 99")
	})

	t.Run("a_job_outside_the_index_wait_still_reads_as_good_as_done", func(t *testing.T) {
		// Same shape, no wait marker: the persisted number is just the last
		// ingest progress and must not be mistaken for an indexed fraction.
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId: 1, CollectionId: 100,
			State: indexpb.JobState_JobStateInProgress, Progress: 94,
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, tasks)
		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.NoError(t, err)
		assert.Equal(t, int64(99), job.GetProgress())
	})

	t.Run("finished_tasks_do_not_expose_finished_before_job_persisted", func(t *testing.T) {
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateInProgress,
			Progress:     80,
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
			{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, tasks)

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.NoError(t, err)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, job.GetState())
		assert.Equal(t, int64(99), job.GetProgress())
	})

	t.Run("persisted_failed_job_not_overwritten_by_finished_tasks", func(t *testing.T) {
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateFailed,
			Progress:     80,
			FailReason:   "apply failed",
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
			{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{existingJob}, tasks)

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.NoError(t, err)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
		assert.Equal(t, int64(80), job.GetProgress())
		assert.Equal(t, "apply failed", job.GetFailReason())
	})

	t.Run("terminal_job_with_missing_committed_task_returns_error", func(t *testing.T) {
		existingJob := &datapb.ExternalCollectionRefreshJob{
			JobId:        1,
			CollectionId: 100,
			State:        indexpb.JobState_JobStateFailed,
			Progress:     40,
			FailReason:   "committed task missing",
			TaskIds:      []int64{1001},
		}
		refreshMeta := createTestRefreshMetaWithJobs(
			t,
			[]*datapb.ExternalCollectionRefreshJob{existingJob},
			nil,
		)
		manager := NewExternalCollectionRefreshManager(
			ctx,
			nil,
			nil,
			newStubScheduler(),
			&stubAllocator{},
			refreshMeta,
			nil,
			nil,
			nil,
			nil,
		)

		job, err := manager.GetJobProgress(ctx, 1)
		assert.Nil(t, job)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "job 1 references missing task 1001")
	})

	t.Run("job_not_found", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		_, err := manager.GetJobProgress(ctx, 999)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})
}

func TestExternalCollectionRefreshManager_FailurePublication(t *testing.T) {
	ctx := context.Background()
	for _, initialState := range []indexpb.JobState{
		indexpb.JobState_JobStateInit,
		indexpb.JobState_JobStateRetry,
		indexpb.JobState_JobStateInProgress,
	} {
		t.Run(initialState.String(), func(t *testing.T) {
			job := &datapb.ExternalCollectionRefreshJob{
				JobId: 1, CollectionId: 100, State: initialState, Progress: 20,
			}
			refreshMeta := createTestRefreshMetaWithJobs(t,
				[]*datapb.ExternalCollectionRefreshJob{job},
				[]*datapb.ExternalCollectionRefreshTask{
					{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFailed, Progress: 40, FailReason: "invalid sparse vector encoding"},
					{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
				})
			manager := &Manager{refreshMeta: refreshMeta}
			checker := NewRefreshChecker(ctx, nil, nil, refreshMeta, make(chan struct{}), nil, nil, nil, nil, nil)
			persisted := proto.Clone(job).(*datapb.ExternalCollectionRefreshJob)
			failStateWrite := true
			failureWrites := 0
			save := mockey.Mock((*StubCatalog).SaveExternalCollectionRefreshJob).To(
				func(_ *StubCatalog, _ context.Context, updated *datapb.ExternalCollectionRefreshJob) error {
					if updated.GetState() == indexpb.JobState_JobStateFailed {
						failureWrites++
						if failStateWrite {
							return merr.WrapErrServiceUnavailable("metadata store unavailable")
						}
					}
					persisted = proto.Clone(updated).(*datapb.ExternalCollectionRefreshJob)
					return nil
				}).Build()
			defer save.UnPatch()

			assertPublishedSnapshot := func() {
				t.Helper()
				got, err := manager.GetJobProgress(ctx, job.GetJobId())
				require.NoError(t, err)
				assert.True(t, proto.Equal(persisted, got), "GetJobProgress: want %v, got %v", persisted, got)
				for _, collectionID := range []int64{job.GetCollectionId(), 0} {
					jobs, err := manager.ListJobs(ctx, collectionID)
					require.NoError(t, err)
					require.Len(t, jobs, 1)
					assert.True(t, proto.Equal(persisted, jobs[0]), "ListJobs(%d): want %v, got %v", collectionID, persisted, jobs[0])
				}
				assert.True(t, proto.Equal(persisted, refreshMeta.GetJob(job.GetJobId())), "reads must not mutate metadata")
			}

			// A failed task must not publish a terminal job before the checker.
			assertPublishedSnapshot()
			assert.Zero(t, failureWrites)

			// The progress write succeeds, but the terminal-state write fails.
			// Both read APIs must keep the latest nonterminal job snapshot.
			checker.AggregateJobState(refreshMeta.GetJob(job.GetJobId()))
			require.Equal(t, 1, failureWrites)
			require.Equal(t, initialState, persisted.GetState())
			require.EqualValues(t, 70, persisted.GetProgress())
			require.Empty(t, persisted.GetFailReason())
			require.Zero(t, persisted.GetEndTime())
			assertPublishedSnapshot()

			// Retry publishes the failure state, reason and end time together.
			failStateWrite = false
			checker.AggregateJobState(refreshMeta.GetJob(job.GetJobId()))
			require.Equal(t, 2, failureWrites)
			require.Equal(t, indexpb.JobState_JobStateFailed, persisted.GetState())
			require.Equal(t, "invalid sparse vector encoding", persisted.GetFailReason())
			require.NotZero(t, persisted.GetEndTime())
			assertPublishedSnapshot()

			// A stale checker snapshot must not overwrite the committed failure.
			checker.AggregateJobState(job)
			require.Equal(t, 2, failureWrites)
			assertPublishedSnapshot()
		})
	}
}

func TestExternalCollectionRefreshManager_ListJobs(t *testing.T) {
	ctx := context.Background()

	t.Run("has_jobs", func(t *testing.T) {
		now := time.Now().UnixMilli()
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit, StartTime: now - 2000},
			{JobId: 2, CollectionId: 100, State: indexpb.JobState_JobStateInProgress, StartTime: now - 1000},
			{JobId: 3, CollectionId: 100, State: indexpb.JobState_JobStateFinished, StartTime: now},
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
			{TaskId: 2001, JobId: 2, State: indexpb.JobState_JobStateInProgress, Progress: 50},
			{TaskId: 3001, JobId: 3, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, jobs, tasks)

		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		result, err := manager.ListJobs(ctx, 100)
		assert.NoError(t, err)
		assert.Len(t, result, 3)
		// Should be sorted by StartTime descending
		assert.Equal(t, int64(3), result[0].GetJobId())
		assert.Equal(t, int64(2), result[1].GetJobId())
		assert.Equal(t, int64(1), result[2].GetJobId())
	})

	t.Run("jobs_without_tasks_keep_persisted_state", func(t *testing.T) {
		now := time.Now().UnixMilli()
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInit, StartTime: now},
		}
		// No tasks
		refreshMeta := createTestRefreshMetaWithJobs(t, jobs, nil)

		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		result, err := manager.ListJobs(ctx, 100)
		assert.NoError(t, err)
		assert.Len(t, result, 1)
		// When no tasks exist, should keep the persisted state (Init), not overwrite to None
		assert.Equal(t, indexpb.JobState_JobStateInit, result[0].GetState())
	})

	t.Run("finished_tasks_do_not_expose_finished_before_job_persisted", func(t *testing.T) {
		now := time.Now().UnixMilli()
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{JobId: 1, CollectionId: 100, State: indexpb.JobState_JobStateInProgress, Progress: 80, StartTime: now},
		}
		tasks := []*datapb.ExternalCollectionRefreshTask{
			{TaskId: 1001, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
			{TaskId: 1002, JobId: 1, State: indexpb.JobState_JobStateFinished, Progress: 100},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, jobs, tasks)

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil)

		result, err := manager.ListJobs(ctx, 100)
		assert.NoError(t, err)
		assert.Len(t, result, 1)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, result[0].GetState())
		assert.Equal(t, int64(99), result[0].GetProgress())
	})

	t.Run("broken_job_returns_error", func(t *testing.T) {
		now := time.Now().UnixMilli()
		jobs := []*datapb.ExternalCollectionRefreshJob{
			{
				JobId:        1,
				CollectionId: 100,
				State:        indexpb.JobState_JobStateFailed,
				Progress:     20,
				FailReason:   "terminal task missing",
				TaskIds:      []int64{1001},
				StartTime:    now - 2000,
			},
			{
				JobId:        2,
				CollectionId: 100,
				State:        indexpb.JobState_JobStateInProgress,
				Progress:     30,
				StartTime:    now - 1000,
			},
			{
				JobId:        3,
				CollectionId: 100,
				State:        indexpb.JobState_JobStateFinished,
				Progress:     100,
				StartTime:    now,
			},
		}
		refreshMeta := createTestRefreshMetaWithJobs(t, jobs, nil)
		manager := NewExternalCollectionRefreshManager(
			ctx,
			nil,
			nil,
			newStubScheduler(),
			&stubAllocator{},
			refreshMeta,
			nil,
			nil,
			nil,
			nil,
		)

		result, err := manager.ListJobs(ctx, 100)
		assert.Nil(t, result)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "job 1 references missing task 1001")
	})

	t.Run("empty_list", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)

		result, err := manager.ListJobs(ctx, 100)
		assert.NoError(t, err)
		assert.Len(t, result, 0)
	})
}

func TestHandleJobFinished_SchemaChanged(t *testing.T) {
	ctx := context.Background()

	// Setup: collection with source="s3://old", job with source="s3://new"
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(100, &meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://old-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{Collections: collections}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	// Track schemaUpdater calls
	updaterCalled := false
	var updatedCollID int64
	var updatedSource, updatedSpec string
	schemaUpdater := func(_ context.Context, collectionID int64, source, spec string) error {
		updaterCalled = true
		updatedCollID = collectionID
		updatedSource = source
		updatedSpec = spec
		return nil
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil)
	concreteManager := mgr.(*Manager)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		ExternalSource: "s3://new-bucket/path",
		ExternalSpec:   `{"format":"parquet","version":2}`,
	}
	concreteManager.handleJobFinished(ctx, job)

	assert.True(t, updaterCalled, "schemaUpdater should be called when source/spec changed")
	assert.Equal(t, int64(100), updatedCollID)
	assert.Equal(t, "s3://new-bucket/path", updatedSource)
	assert.Equal(t, `{"format":"parquet","version":2}`, updatedSpec)
}

func TestHandleJobFinished_SchemaUnchanged(t *testing.T) {
	ctx := context.Background()

	// Setup: collection with same source/spec as job
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(100, &meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://same-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{Collections: collections}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	updaterCalled := false
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		updaterCalled = true
		return nil
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil)
	concreteManager := mgr.(*Manager)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		ExternalSource: "s3://same-bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
	}
	concreteManager.handleJobFinished(ctx, job)

	assert.False(t, updaterCalled, "schemaUpdater should NOT be called when source/spec unchanged")
}

func TestHandleJobFinished_NilSchemaUpdater(t *testing.T) {
	ctx := context.Background()

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	// Create manager with nil schemaUpdater
	mgr := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil)
	concreteManager := mgr.(*Manager)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		ExternalSource: "s3://new-bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
	}

	// Should not panic with nil schemaUpdater
	assert.NotPanics(t, func() {
		concreteManager.handleJobFinished(ctx, job)
	})
}

func TestHandleJobFinished_CollectionNotFound(t *testing.T) {
	ctx := context.Background()

	// Empty collections - collection not found
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	mt := &meta.Meta{Collections: collections}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	updaterCalled := false
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		updaterCalled = true
		return nil
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil)
	concreteManager := mgr.(*Manager)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   999, // Does not exist
		ExternalSource: "s3://new-bucket/path",
	}

	// Should not panic, should return silently
	assert.NotPanics(t, func() {
		concreteManager.handleJobFinished(ctx, job)
	})
	assert.False(t, updaterCalled, "schemaUpdater should NOT be called when collection not found")
}

func TestHandleJobFinished_SchemaUpdaterError(t *testing.T) {
	ctx := context.Background()

	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(100, &meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://old-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{Collections: collections}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	// schemaUpdater returns error
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		return errors.New("WAL broadcast failed")
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil)
	concreteManager := mgr.(*Manager)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		ExternalSource: "s3://new-bucket/path",
		ExternalSpec:   `{"format":"parquet"}`,
	}

	// Should not panic even if schemaUpdater returns error
	assert.NotPanics(t, func() {
		concreteManager.handleJobFinished(ctx, job)
	})
}

func TestHandleJobFinished_SourceChangedOnly(t *testing.T) {
	ctx := context.Background()

	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(100, &meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://old-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{Collections: collections}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	updaterCalled := false
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		updaterCalled = true
		return nil
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil)
	concreteManager := mgr.(*Manager)

	// Only source changed, spec unchanged
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		ExternalSource: "s3://new-bucket/path",
		ExternalSpec:   `{"format":"parquet"}`, // Same as collection
	}
	concreteManager.handleJobFinished(ctx, job)

	assert.True(t, updaterCalled, "schemaUpdater should be called when only source changed")
}

// recordingChunkManager captures the prefixes passed to RemoveWithPrefix /
// Remove, and lets each call optionally return a configured error. Used by
// the cleanup-path unit tests without pulling in mockey for interface mocks
// (the manager holds a plain storage.ChunkManager field which this satisfies
// directly via method embedding).
type recordingChunkManager struct {
	storage.ChunkManager
	mu               sync.Mutex
	rootPath         string
	objects          map[string][]byte
	prefixCalls      []string
	removeCalls      []string
	prefixErr        error
	removeErr        error
	prefixBlockUntil <-chan struct{}
}

func (r *recordingChunkManager) RootPath() string { return r.rootPath }

func (r *recordingChunkManager) Write(_ context.Context, key string, value []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.objects == nil {
		r.objects = make(map[string][]byte)
	}
	r.objects[key] = append([]byte(nil), value...)
	return nil
}

func (r *recordingChunkManager) RemoveWithPrefix(ctx context.Context, prefix string) error {
	if r.prefixBlockUntil != nil {
		select {
		case <-r.prefixBlockUntil:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	r.mu.Lock()
	r.prefixCalls = append(r.prefixCalls, prefix)
	if r.prefixErr == nil {
		for key := range r.objects {
			if strings.HasPrefix(key, prefix) {
				delete(r.objects, key)
			}
		}
	}
	r.mu.Unlock()
	return r.prefixErr
}

func (r *recordingChunkManager) Remove(ctx context.Context, key string) error {
	r.mu.Lock()
	r.removeCalls = append(r.removeCalls, key)
	if r.removeErr == nil {
		delete(r.objects, key)
	}
	r.mu.Unlock()
	return r.removeErr
}

func (r *recordingChunkManager) snapshot() (prefixes, removes []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.prefixCalls...), append([]string(nil), r.removeCalls...)
}

func newManagerWithChunkManager(t *testing.T, cm storage.ChunkManager) *Manager {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()
	mgr := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, cm)
	return mgr.(*Manager)
}

func TestCleanupExploreTempForJob_Success(t *testing.T) {
	cm := &recordingChunkManager{}
	mgr := newManagerWithChunkManager(t, cm)

	mgr.cleanupExploreTempForJob(42)

	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_42/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_42"}, removes)
}

func TestCleanupExploreTempForJob_PreservesRemoteProducerNamespace(t *testing.T) {
	ctx := context.Background()
	cm := &recordingChunkManager{rootPath: "files"}
	mgr := newManagerWithChunkManager(t, cm)
	// ExploreFilesReturnManifestPath writes baseDir directly through loon's
	// bucket-root filesystem. Use that producer's path builder, with a nonempty
	// configured root, to verify cleanup deletes the objects actually written.
	manifestKey := path.Join(exploreTempDirForAttempt(42, 1), "_metadata/manifest-1.avro")
	otherJobKey := path.Join(exploreTempDirForAttempt(420, 1), "_metadata/manifest-1.avro")
	prefixedKey := path.Join(cm.RootPath(), manifestKey)
	for _, key := range []string{manifestKey, otherJobKey, prefixedKey} {
		require.NoError(t, cm.Write(ctx, key, []byte("manifest")))
	}

	mgr.cleanupExploreTempForJob(42)

	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_42/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_42"}, removes)
	assert.NotContains(t, cm.objects, manifestKey)
	assert.Contains(t, cm.objects, otherJobKey)
	assert.Contains(t, cm.objects, prefixedKey)
}

func TestCleanupExploreTempForJob_LocalProducerNamespace(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mgr := newManagerWithChunkManager(t, cm)
	manifestPath := path.Join(root, exploreTempDirForAttempt(42, 1), "_metadata/manifest-1.avro")
	sentinelPath := path.Join(root, exploreTempDirForAttempt(420, 1), "_metadata/manifest-1.avro")
	require.NoError(t, cm.Write(ctx, manifestPath, []byte("manifest")))
	require.NoError(t, cm.Write(ctx, sentinelPath, []byte("keep")))

	mgr.cleanupExploreTempForJob(42)

	exists, err := cm.Exist(ctx, manifestPath)
	require.NoError(t, err)
	assert.False(t, exists)
	sentinel, err := cm.Read(ctx, sentinelPath)
	require.NoError(t, err)
	assert.Equal(t, []byte("keep"), sentinel)
}

func TestCleanupExploreTempForJob_NilChunkManager(t *testing.T) {
	mgr := newManagerWithChunkManager(t, nil)

	// Nil chunkManager path must be safe and a no-op.
	assert.NotPanics(t, func() {
		mgr.cleanupExploreTempForJob(99)
	})
}

func TestCleanupExploreTempForJob_RemoveWithPrefixError(t *testing.T) {
	cm := &recordingChunkManager{prefixErr: errors.New("prefix walk failed")}
	mgr := newManagerWithChunkManager(t, cm)

	// Errors must be logged and swallowed; Remove should still be called as
	// the second pass (local-FS cleanup of the dir marker).
	assert.NotPanics(t, func() {
		mgr.cleanupExploreTempForJob(7)
	})
	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_7/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_7"}, removes)
}

func TestCleanupExploreTempForJob_RemoveError(t *testing.T) {
	cm := &recordingChunkManager{removeErr: errors.New("delete failed")}
	mgr := newManagerWithChunkManager(t, cm)

	assert.NotPanics(t, func() {
		mgr.cleanupExploreTempForJob(8)
	})
	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_8/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_8"}, removes)
}

func TestCleanupExploreTempForJob_RespectsManagerCtxCancel(t *testing.T) {
	// Build a chunkManager that blocks inside RemoveWithPrefix until the
	// manager ctx is canceled. If the cleanup derives its ctx from m.ctx
	// (as intended by P2-7), cancellation must abort the call within the
	// deadline instead of hanging for the 30s fallback timeout.
	unblock := make(chan struct{})
	cm := &recordingChunkManager{prefixBlockUntil: unblock}

	ctx, cancel := context.WithCancel(context.Background())
	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()
	mgr := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, cm).(*Manager)

	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.cleanupExploreTempForJob(123)
	}()

	// Cancel the manager ctx; RemoveWithPrefix should unblock via ctx.Done().
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		close(unblock)
		t.Fatal("cleanupExploreTempForJob did not honor manager ctx cancellation")
	}
	close(unblock)
}

func TestHandleJobFinished_TriggersExploreTempCleanup(t *testing.T) {
	ctx := context.Background()

	// Build a collection whose schema will change, so schemaUpdater is
	// invoked and we exercise the full defer path.
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	collections.Insert(200, &meta.CollectionInfo{
		ID: 200,
		Schema: &schemapb.CollectionSchema{
			Name:           "coll",
			ExternalSource: "s3://old",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{Collections: collections}

	cm := &recordingChunkManager{}
	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error { return nil }

	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, scheduler, alloc, refreshMeta, nil,
		testCollectionGetter(mt), schemaUpdater, cm,
	).(*Manager)

	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          555,
		CollectionId:   200,
		ExternalSource: "s3://new",
		ExternalSpec:   `{"format":"parquet","v":2}`,
	}
	mgr.handleJobFinished(ctx, job)

	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_555/"}, prefixes, "Finished path must clean up the job-specific prefix")
	assert.Equal(t, []string{"__explore_temp__/coord_555"}, removes)

	mgr.notifiedMu.Lock()
	_, notified := mgr.notifiedJobs[555]
	_, cleaned := mgr.cleanedJobs[555]
	mgr.notifiedMu.Unlock()
	assert.True(t, notified, "handleJobFinished should mark jobID in notifiedJobs")
	assert.True(t, cleaned, "handleJobFinished should mark jobID as cleaned so forgetJob skips it")
}

// newManagerForPublish builds a manager whose collection carries `source` and
// whose schemaUpdater is the supplied stub, so a test can drive the publish
// path and observe the dedup key.
func newManagerForPublish(t *testing.T, source string, updater func(context.Context, int64, string, string) error) *Manager {
	t.Helper()
	ctx := context.Background()
	collections := typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo]()
	if source != "" {
		collections.Insert(200, &meta.CollectionInfo{ID: 200, Schema: &schemapb.CollectionSchema{
			Name:           "coll",
			ExternalSource: source,
			ExternalSpec:   `{"format":"parquet"}`,
		}})
	}
	mt := &meta.Meta{Collections: collections}
	return NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), &stubAllocator{}, createTestRefreshMeta(t), nil,
		testCollectionGetter(mt), updater, &recordingChunkManager{},
	).(*Manager)
}

func publishJob() *datapb.ExternalCollectionRefreshJob {
	return &datapb.ExternalCollectionRefreshJob{
		JobId:          900,
		CollectionId:   200,
		ExternalSource: "s3://new",
		ExternalSpec:   `{"format":"parquet","v":2}`,
	}
}

// A transient RootCoord / WAL failure must not read as "published" for the rest
// of this DataCoord lifetime. The dedup key is an in-flight lock first and a
// delivered marker second: with the index wait on, nudgeIndexBuilds holds the
// build acceleration until the refreshed source/spec are visible in meta, so a
// publish that failed once and never retried would suppress the nudge for the
// whole wait and leave the refresh to run out its timeout.
func TestHandleJobFinished_RetriesAfterTransientSchemaUpdaterFailure(t *testing.T) {
	ctx := context.Background()

	calls := 0
	mgr := newManagerForPublish(t, "s3://old", func(context.Context, int64, string, string) error {
		calls++
		if calls == 1 {
			return errors.New("rootcoord unavailable")
		}
		return nil
	})

	mgr.handleJobFinished(ctx, publishJob())
	require.Equal(t, 1, calls)
	mgr.notifiedMu.Lock()
	_, heldAfterFailure := mgr.notifiedJobs[900]
	mgr.notifiedMu.Unlock()
	require.False(t, heldAfterFailure,
		"a failed publish must release the key so a later checker tick retries")

	mgr.handleJobFinished(ctx, publishJob())
	require.Equal(t, 2, calls, "the next tick retries")
	mgr.notifiedMu.Lock()
	_, heldAfterSuccess := mgr.notifiedJobs[900]
	mgr.notifiedMu.Unlock()
	assert.True(t, heldAfterSuccess, "a delivered publish keeps the key")

	mgr.handleJobFinished(ctx, publishJob())
	assert.Equal(t, 2, calls, "and is never broadcast twice")
}

func TestHandleJobFinished_RetriesAfterCollectionGetterFailure(t *testing.T) {
	ctx := context.Background()

	calls := 0
	// No collection in meta - the getter fails before schemaUpdater is reached.
	mgr := newManagerForPublish(t, "", func(context.Context, int64, string, string) error {
		calls++
		return nil
	})

	mgr.handleJobFinished(ctx, publishJob())
	assert.Zero(t, calls)
	mgr.notifiedMu.Lock()
	_, held := mgr.notifiedJobs[900]
	mgr.notifiedMu.Unlock()
	assert.False(t, held, "a publish that never got as far as the updater must retry too")
}

func TestHandleJobFinished_KeepsKeyWhenNothingToPublish(t *testing.T) {
	ctx := context.Background()

	calls := 0
	// The collection already describes this refresh: nothing to deliver, which
	// is a delivered publish - not a failure to retry forever.
	mgr := newManagerForPublish(t, "s3://new", func(context.Context, int64, string, string) error {
		calls++
		return nil
	})
	job := publishJob()
	job.ExternalSpec = `{"format":"parquet"}`

	mgr.handleJobFinished(ctx, job)

	assert.Zero(t, calls)
	mgr.notifiedMu.Lock()
	_, held := mgr.notifiedJobs[900]
	mgr.notifiedMu.Unlock()
	assert.True(t, held, "an equal schema is already published; the key must stand")
}

func TestHandleJobFailed_TriggersCleanupAndDedups(t *testing.T) {
	cm := &recordingChunkManager{}
	mgr := newManagerWithChunkManager(t, cm)

	mgr.handleJobFailed(777)
	mgr.handleJobFailed(777) // second call must no-op via the cleanup dedup

	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_777/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_777"}, removes)

	mgr.notifiedMu.Lock()
	_, cleaned := mgr.cleanedJobs[777]
	_, notified := mgr.notifiedJobs[777]
	mgr.notifiedMu.Unlock()
	assert.True(t, cleaned, "handleJobFailed should mark jobID as cleaned")
	// The load-bearing half: a job applied by the index wait and then failed
	// still owes its schema publish, and handleJobFinished is what delivers it.
	// Claiming the publish key here would suppress that publish permanently.
	assert.False(t, notified, "handleJobFailed must not claim the schema-publish dedup key")
}

func TestForgetJob_SkipsCleanupWhenAlreadyHandled(t *testing.T) {
	cm := &recordingChunkManager{}
	mgr := newManagerWithChunkManager(t, cm)

	// Simulate a terminal path having already cleaned the job.
	mgr.notifiedMu.Lock()
	mgr.notifiedJobs[321] = true
	mgr.cleanedJobs[321] = struct{}{}
	mgr.notifiedMu.Unlock()

	mgr.forgetJob(321)

	prefixes, removes := cm.snapshot()
	assert.Empty(t, prefixes, "forgetJob must skip cleanup when the job was already cleaned")
	assert.Empty(t, removes, "forgetJob must skip root removal when the job was already cleaned")

	mgr.notifiedMu.Lock()
	_, stillNotified := mgr.notifiedJobs[321]
	_, stillCleaned := mgr.cleanedJobs[321]
	mgr.notifiedMu.Unlock()
	assert.False(t, stillNotified, "forgetJob must still delete the publish dedup entry")
	assert.False(t, stillCleaned, "forgetJob must still delete the cleanup dedup entry")
}

func TestForgetJob_CleansUpWhenNeverHandled(t *testing.T) {
	cm := &recordingChunkManager{}
	mgr := newManagerWithChunkManager(t, cm)

	// Job never entered a terminal-state handler — forgetJob is the fallback
	// path (e.g. crash between Failed transition and callback firing).
	mgr.forgetJob(654)

	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_654/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_654"}, removes)
}

func TestForgetJob_NilChunkManagerSafe(t *testing.T) {
	mgr := newManagerWithChunkManager(t, nil)

	assert.NotPanics(t, func() {
		mgr.forgetJob(1)
	})
}

func TestCleanup_DoubleHandleJobFailedDoesNotDouble(t *testing.T) {
	cm := &recordingChunkManager{}
	mgr := newManagerWithChunkManager(t, cm)

	mgr.handleJobFailed(111)
	mgr.forgetJob(111) // checker GC path — must skip because handleJobFailed marked it

	prefixes, _ := cm.snapshot()
	if len(prefixes) != 1 {
		t.Fatalf("expected exactly 1 prefix cleanup for Failed+GC flow, got %d: %v", len(prefixes), prefixes)
	}
	assert.Equal(t, fmt.Sprintf("__explore_temp__/coord_%d/", 111), prefixes[0])
}

func TestHandleJobFinished_DroppedCollection(t *testing.T) {
	for _, tc := range []struct {
		name      string
		finished  bool
		lookupErr error
		wantCalls int
	}{
		{"finished_missing", true, merr.WrapErrCollectionNotFound(200), 1},
		{"active_missing", false, merr.WrapErrCollectionNotFound(200), 2},
		{"finished_unavailable", true, merr.WrapErrServiceUnavailable("rootcoord unavailable"), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newManagerForPublish(t, "", func(context.Context, int64, string, string) error {
				t.Fatal("must not publish without a collection")
				return nil
			})
			calls := 0
			mgr.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) {
				calls++
				return nil, merr.Wrap(tc.lookupErr, "collection lookup")
			}
			job := publishJob()
			if tc.finished {
				job.State = indexpb.JobState_JobStateFinished
			}
			mgr.handleJobFinished(context.Background(), job)
			mgr.handleJobFinished(context.Background(), job)
			assert.Equal(t, tc.wantCalls, calls)
			_, notified := mgr.notifiedJobs[job.GetJobId()]
			assert.Equal(t, tc.wantCalls == 1, notified)
			assert.Equal(t, tc.finished, job.GetState() == indexpb.JobState_JobStateFinished)
		})
	}
}

func TestExploreExternalFiles_PropagatesNoRawDataMode(t *testing.T) {
	paramtable.Init()
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("no_raw_data_mode=%v", enabled), func(t *testing.T) {
			mt := &meta.Meta{Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo]()}
			const validSource = "s3://bucket/data"
			const validSpec = `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}}`
			schema := &schemapb.CollectionSchema{
				Name:           "test_coll",
				ExternalSource: validSource,
				ExternalSpec:   validSpec,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
				},
			}
			if enabled {
				schema.Properties = []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
				}
			}
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
			var captured packed.ExternalSpecContext
			explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).
				To(func(_ []string, _ string, _ string, _ string, _ *indexpb.StorageConfig, extfs packed.ExternalSpecContext) ([]packed.FileInfo, string, error) {
					captured = extfs
					return []packed.FileInfo{{FilePath: "s3://bucket/data/raw%20%23%3F.parquet"}}, "explore/manifest", nil
				}).Build()
			defer explore.UnPatch()

			mgr := NewExternalCollectionRefreshManager(
				t.Context(), mt, nil, newStubScheduler(), &stubAllocator{nextID: 10},
				createTestRefreshMeta(t), nil, testCollectionGetter(mt), nil, &recordingChunkManager{},
			).(*Manager)

			job := &datapb.ExternalCollectionRefreshJob{
				JobId:          1,
				CollectionId:   100,
				ExternalSource: validSource,
				ExternalSpec:   validSpec,
			}
			files, manifestPath, err := mgr.exploreExternalFiles(t.Context(), job)
			require.NoError(t, err)
			require.Len(t, files, 1)
			require.Equal(t, "explore/manifest", manifestPath)
			require.Equal(t, enabled, captured.NoRawDataMode)
		})
	}
}

func TestHandleJobFinished_UpdatesFrozenCollectionSchema(t *testing.T) {
	calls := 0
	var gotSource, gotSpec string
	mgr := newManagerForPublish(t, "", func(_ context.Context, _ int64, source, spec string) error {
		calls++
		gotSource, gotSpec = source, spec
		return nil
	})
	mgr.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) {
		return &meta.CollectionInfo{
			ID: 200,
			Schema: &schemapb.CollectionSchema{
				Name:           "frozen_coll",
				ExternalSource: "s3://old",
				ExternalSpec:   `{"format":"parquet","v":1}`,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
					{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
				},
			},
		}, nil
	}
	job := publishJob()
	job.State = indexpb.JobState_JobStateInProgress
	job.IndexWaitStartedTime = 1
	mgr.handleJobFinished(context.Background(), job)
	mgr.handleJobFinished(context.Background(), job)
	assert.Equal(t, 1, calls, "frozen collection refresh must publish updated schema once")
	assert.Equal(t, job.GetExternalSource(), gotSource)
	assert.Equal(t, job.GetExternalSpec(), gotSpec)
	assert.True(t, mgr.notifiedJobs[job.GetJobId()])
}

func TestChecker_FrozenRefreshWaitFlow(t *testing.T) {
	paramtable.Init()
	const (
		collID = int64(200)
		jobID  = int64(2001)
		taskID = int64(2002)
	)
	frozenSchema := &schemapb.CollectionSchema{
		Name:           "frozen_coll",
		ExternalSource: "s3://bucket/new/",
		ExternalSpec:   `{"format":"parquet"}`,
		Properties: []*commonpb.KeyValuePair{
			{Key: common.ExternalCollectionNoRawDataModeKey, Value: "true"},
			{Key: common.ExternalCollectionNoRawDataFrozenKey, Value: "true"},
		},
	}

	newEnv := func(schemaSource string) (*externalCollectionRefreshChecker, *ExternalCollectionRefreshMeta, *meta.Meta, *int, *int) {
		refreshMeta := createTestRefreshMeta(t)

		schema := proto.Clone(frozenSchema).(*schemapb.CollectionSchema)
		schema.ExternalSource = schemaSource
		mt := &meta.Meta{Segments: meta.NewSegmentsInfo(), Collections: typeutil.NewConcurrentMap[int64, *meta.CollectionInfo]()}
		mt.AddCollection(&meta.CollectionInfo{ID: collID, Schema: schema})

		require.NoError(t, refreshMeta.AddJob(&datapb.ExternalCollectionRefreshJob{
			JobId:          jobID,
			CollectionId:   collID,
			CollectionName: "frozen_coll",
			ExternalSource: frozenSchema.GetExternalSource(),
			ExternalSpec:   frozenSchema.GetExternalSpec(),
			State:          indexpb.JobState_JobStateInProgress,
			TaskIds:        []int64{taskID},
			StartTime:      time.Now().UnixMilli(),
		}))
		require.NoError(t, refreshMeta.AddTask(&datapb.ExternalCollectionRefreshTask{
			TaskId:       taskID,
			JobId:        jobID,
			CollectionId: collID,
			State:        indexpb.JobState_JobStateFinished,
		}))

		applyCalls, failCalls := 0, 0
		checker := NewRefreshChecker(
			context.Background(),
			mt,
			nil,
			refreshMeta,
			make(chan struct{}),
			nil,
			func(context.Context, *datapb.ExternalCollectionRefreshJob) error {
				applyCalls++
				return nil
			},
			func(int64) { failCalls++ },
			nil,
			nil,
		)
		return checker, refreshMeta, mt, &applyCalls, &failCalls
	}

	t.Run("waits_until_freeze_ready_before_publishing_schema", func(t *testing.T) {
		checker, refreshMeta, mt, applyCalls, failCalls := newEnv("s3://bucket/old/")
		validateCalls := 0
		schemaPublishes := 0
		mt.ValidateNoRawDataRefreshReady = func(context.Context, int64, int64) error {
			validateCalls++
			if validateCalls == 1 {
				return merr.WrapErrServiceNotReadyMsg("index still building")
			}
			return nil
		}
		checker.publishSchema = func(_ context.Context, _ *datapb.ExternalCollectionRefreshJob) error {
			schemaPublishes++
			mt.AddCollection(&meta.CollectionInfo{ID: collID, Schema: proto.Clone(frozenSchema).(*schemapb.CollectionSchema)})
			return nil
		}

		// First tick prepares candidates, enters Waiting, and checks readiness while schema stays on old source.
		checker.AggregateJobState(refreshMeta.GetJob(jobID))
		assert.Equal(t, 1, *applyCalls)
		assert.Equal(t, 1, validateCalls)
		assert.Zero(t, schemaPublishes)
		assert.Equal(t, "s3://bucket/old/", mt.GetCollection(collID).Schema.GetExternalSource())
		assert.Equal(t, indexpb.JobState_JobStateInProgress, refreshMeta.GetJob(jobID).GetState())
		assert.NotZero(t, refreshMeta.GetJob(jobID).GetIndexWaitStartedTime())

		// Next validation succeeds; Committing publishes v2 schema and finishes without re-applying.
		checker.AggregateJobState(refreshMeta.GetJob(jobID))
		assert.Equal(t, 1, *applyCalls)
		assert.Equal(t, 2, validateCalls)
		assert.Equal(t, 1, schemaPublishes)
		assert.Equal(t, frozenSchema.GetExternalSource(), mt.GetCollection(collID).Schema.GetExternalSource())
		assert.Zero(t, *failCalls)
		assert.Equal(t, indexpb.JobState_JobStateFinished, refreshMeta.GetJob(jobID).GetState())
	})

	t.Run("fails_fast_on_terminal_build_error", func(t *testing.T) {
		checker, refreshMeta, mt, _, failCalls := newEnv(frozenSchema.GetExternalSource())
		mt.ValidateNoRawDataRefreshReady = func(context.Context, int64, int64) error {
			return merr.WrapErrIndexBuildFailedMsg("corrupt parquet")
		}

		checker.AggregateJobState(refreshMeta.GetJob(jobID))
		job := refreshMeta.GetJob(jobID)
		assert.Equal(t, indexpb.JobState_JobStateFailed, job.GetState())
		assert.Contains(t, job.GetFailReason(), "corrupt parquet")
		assert.Equal(t, 1, *failCalls)
	})

	t.Run("cold_cache_defers_instead_of_bypassing_freeze_gate", func(t *testing.T) {
		checker, refreshMeta, mt, applyCalls, _ := newEnv(frozenSchema.GetExternalSource())
		mt.Collections = typeutil.NewConcurrentMap[int64, *meta.CollectionInfo]()
		checker.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) {
			return nil, merr.WrapErrServiceUnavailableMsg("rootcoord unavailable")
		}

		checker.AggregateJobState(refreshMeta.GetJob(jobID))
		assert.Zero(t, *applyCalls)
		assert.Equal(t, indexpb.JobState_JobStateInProgress, refreshMeta.GetJob(jobID).GetState())
	})
}

func TestHandleJobFinished_RestartPublishesOnlyLatestAppliedJob(t *testing.T) {
	older := publishJob()
	older.State = indexpb.JobState_JobStateFinished
	older.StartTime = 100
	newer := proto.Clone(older).(*datapb.ExternalCollectionRefreshJob)
	newer.JobId++
	// Job IDs order applied refreshes even if their start timestamps disagree.
	newer.StartTime = older.StartTime - 1
	newer.State = indexpb.JobState_JobStateInProgress
	newer.IndexWaitStartedTime = older.StartTime + 1
	newer.ExternalSource = "s3://newer"
	newer.ExternalSpec = `{"format":"parquet","v":3}`

	collection := &meta.CollectionInfo{ID: newer.GetCollectionId(), Schema: &schemapb.CollectionSchema{
		ExternalSource: older.GetExternalSource(), ExternalSpec: older.GetExternalSpec(),
	}}
	var mgr *Manager
	calls := 0
	mgr = newManagerForPublish(t, "", func(_ context.Context, id int64, source, spec string) error {
		calls++
		require.Equal(t, newer.GetExternalSource(), source)
		require.Equal(t, newer.GetExternalSpec(), spec)
		jobID, pending := mgr.HasPendingSchemaPublish(id, collection.Schema.ExternalSource, collection.Schema.ExternalSpec)
		require.True(t, pending)
		require.Equal(t, newer.GetJobId(), jobID)
		collection.Schema.ExternalSource, collection.Schema.ExternalSpec = source, spec
		return nil
	})
	mgr.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) { return collection, nil }
	// After restart only persisted job metadata survives.
	mgr.refreshMeta = createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{older, newer}, nil)
	require.Empty(t, mgr.notifiedJobs)
	jobID, pending := mgr.HasPendingSchemaPublish(collection.ID, collection.Schema.ExternalSource, collection.Schema.ExternalSpec)
	require.True(t, pending)
	require.Equal(t, newer.GetJobId(), jobID)

	mgr.handleJobFinished(t.Context(), newer)
	mgr.handleJobFinished(t.Context(), older)
	require.Equal(t, 1, calls)
	require.Equal(t, newer.GetExternalSource(), collection.Schema.ExternalSource)
	require.Equal(t, newer.GetExternalSpec(), collection.Schema.ExternalSpec)
	require.Contains(t, mgr.notifiedJobs, older.GetJobId())
	_, pending = mgr.HasPendingSchemaPublish(collection.ID, collection.Schema.ExternalSource, collection.Schema.ExternalSpec)
	require.False(t, pending)
}

func TestHasPendingSchemaPublish_RespectsDeliveredAndTieBreaksJobID(t *testing.T) {
	refreshMeta := createTestRefreshMeta(t)
	mgr := &Manager{
		refreshMeta:  refreshMeta,
		notifiedJobs: make(map[int64]bool),
	}

	// Two finished jobs in the exact same millisecond: higher JobId must win.
	require.NoError(t, refreshMeta.AddJob(&datapb.ExternalCollectionRefreshJob{
		JobId:          10,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateFinished,
		StartTime:      5000,
		ExternalSource: "s3://bucket/v1",
		ExternalSpec:   `{"format":"parquet","v":1}`,
	}))
	require.NoError(t, refreshMeta.AddJob(&datapb.ExternalCollectionRefreshJob{
		JobId:          11,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateFinished,
		StartTime:      5000,
		ExternalSource: "s3://bucket/v2",
		ExternalSpec:   `{"format":"parquet","v":2}`,
	}))

	// An in-flight publish still blocks Freeze until the schema update is delivered.
	mgr.notifiedJobs[11] = false
	jobID, pending := mgr.HasPendingSchemaPublish(100, "s3://bucket/v1", `{"format":"parquet","v":1}`)
	require.True(t, pending)
	require.Equal(t, int64(11), jobID)

	// Once collection schema already matches job 11 -> not pending.
	_, pending = mgr.HasPendingSchemaPublish(100, "s3://bucket/v2", `{"format":"parquet","v":2}`)
	require.False(t, pending)

	// After handleJobFinished delivers job 11, a subsequent pre-freeze AlterCollection
	// rotating external.spec must NOT falsely appear pending.
	mgr.notifiedJobs[11] = true
	_, pending = mgr.HasPendingSchemaPublish(100, "s3://bucket/v2", `{"format":"parquet","v":3}`)
	require.False(t, pending)
}

func TestGCProtectsPendingAppliedRefreshAfterFailure(t *testing.T) {
	fail := true
	calls := 0
	mgr := newManagerForPublish(t, "s3://old", func(context.Context, int64, string, string) error {
		calls++
		if fail {
			return merr.ErrServiceUnavailable
		}
		return nil
	})
	job := publishJob()
	job.State = indexpb.JobState_JobStateFailed
	job.IndexWaitStartedTime = 1
	job.EndTime = 1
	require.NoError(t, mgr.refreshMeta.AddJob(job))
	mgr.checker.processJob(job)
	require.Equal(t, 1, calls)
	require.NotNil(t, mgr.refreshMeta.GetJob(job.JobId))
	id, pending := mgr.HasPendingSchemaPublish(job.CollectionId, "s3://old", "")
	require.True(t, pending)
	require.Equal(t, job.JobId, id)
	fail = false
	mgr.checker.processJob(job)
	require.Equal(t, 2, calls)
	require.Nil(t, mgr.refreshMeta.GetJob(job.JobId))
}

func TestAppliedJobGCCannotResurrectSupersededSchema(t *testing.T) {
	mgr := newManagerForPublish(t, "s3://current", func(context.Context, int64, string, string) error {
		t.Fatal("superseded refresh must never publish")
		return nil
	})
	older := publishJob()
	older.State = indexpb.JobState_JobStateFailed
	older.IndexWaitStartedTime = 1
	older.EndTime = 1
	newer := proto.Clone(older).(*datapb.ExternalCollectionRefreshJob)
	newer.JobId++
	newer.State = indexpb.JobState_JobStateFinished
	coll := mgr.mt.GetCollection(older.CollectionId)
	newer.ExternalSource, newer.ExternalSpec = coll.Schema.GetExternalSource(), coll.Schema.GetExternalSpec()
	require.NoError(t, mgr.refreshMeta.AddJob(older))
	require.NoError(t, mgr.refreshMeta.AddJob(newer))
	mgr.checker.processJob(newer)
	require.NotNil(t, mgr.refreshMeta.GetJob(newer.JobId))
	mgr.checker.processJob(older)
	require.Nil(t, mgr.refreshMeta.GetJob(older.JobId))
	mgr.checker.processJob(newer)
	require.Nil(t, mgr.refreshMeta.GetLatestAppliedJob(older.CollectionId))
}

func TestAppliedRefreshGCRequiresCollectionLookup(t *testing.T) {
	mgr := newManagerForPublish(t, "s3://old", nil)
	job := publishJob()
	job.State, job.EndTime = indexpb.JobState_JobStateFinished, 1
	require.NoError(t, mgr.refreshMeta.AddJob(job))
	for _, tc := range []struct {
		lookupErr error
		wantGC    bool
	}{
		{merr.ErrServiceUnavailable, false},
		{merr.ErrCollectionNotFound, true},
	} {
		mgr.collectionGetter = func(context.Context, int64) (*meta.CollectionInfo, error) { return nil, tc.lookupErr }
		require.Equal(t, tc.wantGC, mgr.canGCJob(job))
	}
}
