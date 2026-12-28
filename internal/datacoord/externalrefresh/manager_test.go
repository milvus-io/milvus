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
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ==================== Helper Functions for Manager Tests ====================

// A refresh task reports its terminal state from the global task scheduler,
// while the job processing publishes the schema through DDL. That DDL can wait
// for a broadcast lock held by an ack callback which is itself waiting for a
// compaction that only the scheduler can finish, so the task path must return
// while the publish is still blocked.
func TestRefreshTaskTerminalStateDoesNotWaitForJobProcessing(t *testing.T) {
	paramtable.Init()
	protoTask := &datapb.ExternalCollectionRefreshTask{
		TaskId:         1001,
		JobId:          1,
		CollectionId:   100,
		NodeId:         1,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:          1,
		CollectionId:   100,
		State:          indexpb.JobState_JobStateInProgress,
		ExternalSource: "s3://bucket/path",
		ExternalSpec:   "iceberg",
	}
	refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{job}, []*datapb.ExternalCollectionRefreshTask{protoTask})
	mgr := NewExternalCollectionRefreshManager(t.Context(), nil, nil, newStubScheduler(), &stubAllocator{nextID: 1000},
		refreshMeta, nil, nil, nil, nil, nil).(*Manager)

	publishing := make(chan struct{})
	release := make(chan struct{})
	var publishOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	mgr.checker.applyJobInfo = nil
	mgr.checker.onJobFinished = func(context.Context, *datapb.ExternalCollectionRefreshJob) {
		publishOnce.Do(func() { close(publishing) })
		<-release
	}

	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		mgr.checker.run()
	}()
	defer func() {
		unblock()
		mgr.Stop()
		<-checkerDone
	}()

	returned := make(chan error, 1)
	go func() {
		returned <- mgr.wrapTask(protoTask).UpdateStateWithMeta(indexpb.JobState_JobStateFinished, "")
	}()

	select {
	case err := <-returned:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("task path is blocked by the schema publish; the global task scheduler would stop")
	}
	select {
	case <-publishing:
	case <-time.After(10 * time.Second):
		t.Fatal("checker did not process the job after the task reached a terminal state")
	}
	assert.Equal(t, indexpb.JobState_JobStateFinished, refreshMeta.GetJob(1).GetState())
}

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
			ms := metacache.NewMetaStore(nil)
			mt := &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)}
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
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
				}, nil, nil).(*Manager)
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
			mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: testMilvusTableTargetRefreshSchema()})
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
				assert.Equal(t, "a.parquet", files[0].FilePath)
				assert.EqualValues(t, 10, files[0].NumRows)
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
				mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
				mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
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
	mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
	mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
	var reads atomic.Int32
	mockRefreshSnapshotReads(t, func() ([]byte, error) {
		if reads.Add(1) == 1 {
			return nil, context.DeadlineExceeded
		}
		return []byte(`{"corrupt manifest`), nil
	})
	manager := NewExternalCollectionRefreshManager(ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 1000},
		refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil).(*Manager)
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
				createTestRefreshMeta(t), nil, nil, nil, nil, nil).(*Manager)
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
		func(_ *Manager, _ context.Context, _ *datapb.ExternalCollectionRefreshJob) ([]packed.FileInfo, string, error) {
			explores.Add(1)
			close(entered)
			<-release
			return nil, "", context.DeadlineExceeded
		}).Build()
	defer explore.UnPatch()
	manager := NewExternalCollectionRefreshManager(context.Background(), nil, nil, newStubScheduler(), nil,
		refreshMeta, nil, nil, nil, nil, nil).(*Manager)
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
			files := []packed.FileInfo{{FilePath: "a.parquet"}}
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
				mt: meta.NewEmptyTestMeta(), refreshMeta: refreshMeta, allocator: &stubAllocator{nextID: 10},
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
			files := make([]packed.FileInfo, 5)
			for i := range files {
				files[i] = packed.FileInfo{FilePath: fmt.Sprintf("file-%d.parquet", i)}
			}
			explore := mockey.Mock((*Manager).exploreExternalFiles).Return(files, "manifest", nil).Build()
			defer explore.UnPatch()
			manager := NewExternalCollectionRefreshManager(context.Background(), meta.NewEmptyTestMeta(), nil, newStubScheduler(), &stubAllocator{},
				refreshMeta, nil, nil, nil, nil, nil).(*Manager)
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
	ms := metacache.NewMetaStore(nil)
	mt := &meta.Meta{
		MetaStore: ms,
		Segments:  meta.NewSegmentsInfo(ms),
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            collectionID,
		Schema:        schema,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
		refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]packed.FileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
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
	ms := metacache.NewMetaStore(nil)
	segments := meta.NewSegmentsInfo(ms)
	segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:           10,
		CollectionID: collectionID,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: "manifest-10",
	}))
	mt := &meta.Meta{
		MetaStore: ms,
		Segments:  segments,
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            collectionID,
		Schema:        schema,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
		refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]packed.FileInfo{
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

func TestCreateTasksForJobPaimonDataSplits(t *testing.T) {
	ctx := context.Background()
	param := &paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask
	original := param.GetValue()
	require.NoError(t, paramtable.Get().Save(param.Key, "1"))
	defer paramtable.Get().Save(param.Key, original)
	files := []packed.FileInfo{
		externalRefreshPlannerDataSplit(1, "split-a"),
		externalRefreshPlannerDataSplit(1, "split-b"),
		externalRefreshPlannerDataSplit(1, "split-c"),
	}
	dir := t.TempDir()
	config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	fragments := make([]packed.Fragment, len(files))
	for i, file := range files {
		fragments[i] = packed.Fragment{FilePath: file.FilePath, EndRow: file.NumRows, RowCount: file.NumRows, Properties: file.Properties}
	}
	manifest, err := packed.CreateManifestForSegment(dir, []string{"id"}, "paimon-table", fragments, config)
	require.NoError(t, err)
	manifestPath, err := packed.ManifestFilePath(manifest)
	require.NoError(t, err)
	exploredFiles, err := packed.ReadFileInfosFromManifestPath(manifestPath, config)
	require.NoError(t, err)
	exploredFiles, _ = packed.NormalizeFileInfos(exploredFiles, "paimon-table")
	require.Equal(t, files, exploredFiles)
	job := &datapb.ExternalCollectionRefreshJob{
		JobId: 1001, CollectionId: 100, State: indexpb.JobState_JobStateInit,
		ExternalSource: "s3://bucket/table",
		ExternalSpec:   `{"format":"paimon-table","extfs":{"cloud_provider":"aws","endpoint_url":"http://endpoint","region":"us-east-1","anonymous":"true"}}`,
	}
	mt := meta.NewEmptyTestMeta()
	schema := testMilvusTableTargetRefreshSchema()
	schema.ExternalSpec = job.GetExternalSpec()
	mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
	mt.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, State: commonpb.SegmentState_Flushed, ManifestPath: "old-manifest",
	}))
	refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{job}, nil)
	manager := NewExternalCollectionRefreshManager(ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
		refreshMeta, nil, nil, nil, nil, nil).(*Manager)
	defer manager.Stop()
	// Mock the Storage boundary, not exploreExternalFiles: its properties must
	// survive all the way through planning and the persisted task ranges.
	explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).Return(exploredFiles, manifestPath, nil).Build()
	defer explore.UnPatch()
	readFragments := mockey.Mock(packed.ReadFragmentsFromManifest).Return([]packed.Fragment{{
		FilePath: files[1].FilePath, EndRow: 10, RowCount: 10, Properties: files[1].Properties,
	}}, nil).Build()
	defer readFragments.UnPatch()
	tasks, err := manager.createTasksForJob(ctx, job)
	require.NoError(t, err)
	require.Len(t, tasks, 3)
	for i, id := range refreshMeta.GetJob(job.GetJobId()).GetTaskIds() {
		task := refreshMeta.GetTask(id)
		require.EqualValues(t, i, task.GetFileIndexBegin())
		require.EqualValues(t, i+1, task.GetFileIndexEnd())
		if i == 1 {
			require.Equal(t, []int64{10}, task.GetOwnedSegmentIds())
		} else {
			require.Empty(t, task.GetOwnedSegmentIds())
		}
		fragments, err := packed.FetchFragmentsFromExternalSourceWithRange(
			ctx, "paimon-table", []string{"id"}, job.GetExternalSource(), config,
			task.GetFileIndexBegin(), task.GetFileIndexEnd(), task.GetExploreManifestPath(),
			packed.ExternalFetchOptions{RowLimit: 4},
		)
		require.NoError(t, err)
		require.Len(t, fragments, 1)
		require.Equal(t, files[i].FilePath, fragments[0].FilePath)
		require.Equal(t, files[i].Properties, fragments[0].Properties)
		require.EqualValues(t, 0, fragments[0].StartRow)
		require.EqualValues(t, 10, fragments[0].EndRow)
	}
}

func TestCreateTasksForJobPaimonFunctionOutputs(t *testing.T) {
	for _, test := range []struct {
		readPath string
		empty    bool
	}{
		{"direct-file", false},
		{"data-split", false},
		{"direct-file", true},
		{"data-split", true},
	} {
		t.Run(fmt.Sprintf("%s/empty=%t", test.readPath, test.empty), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			config := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			file := externalRefreshPlannerDataSplit(1, "split-a")
			if test.readPath == "direct-file" {
				file.FilePath += "/data.parquet"
				file.Properties = map[string]string{"metadata": `{"version":1,"read_path":"direct-file","record_count":10}`}
			}
			manifest, err := packed.CreateManifestForSegment(path.Join(dir, "segment"),
				[]string{"source_pk", "source_text"}, "paimon-table", []packed.Fragment{{
					FilePath: file.FilePath, EndRow: 10, RowCount: 10, Properties: file.Properties,
				}}, config)
			require.NoError(t, err)
			manifest, err = packed.AppendSegmentManifestColumns(ctx, manifest, "parquet", []string{"102"},
				[]packed.Fragment{{FilePath: path.Join(dir, "bm25.parquet"), EndRow: 10, RowCount: 10}}, config)
			require.NoError(t, err)
			all, err := packed.ReadFragmentsFromManifest(manifest, config, nil)
			require.NoError(t, err)
			require.Len(t, all, 2)
			job := &datapb.ExternalCollectionRefreshJob{
				JobId: 1001, CollectionId: 100, State: indexpb.JobState_JobStateInit,
				ExternalSource: "s3://bucket/table", ExternalSpec: `{"format":"paimon-table"}`,
			}
			mt := meta.NewEmptyTestMeta()
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: &schemapb.CollectionSchema{
				ExternalSource: job.ExternalSource, ExternalSpec: job.ExternalSpec,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, ExternalField: "source_pk"},
					{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "source_text"},
					{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
				},
			}})
			mt.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 10, CollectionID: 100, State: commonpb.SegmentState_Flushed, ManifestPath: manifest,
			}))
			refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{job}, nil)
			manager := NewExternalCollectionRefreshManager(ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
				refreshMeta, nil, nil, nil, nil, nil).(*Manager)
			defer manager.Stop()
			files := []packed.FileInfo{file}
			if test.empty {
				files = nil
			}
			explore := mockey.Mock((*Manager).exploreExternalFiles).
				Return(files, "explore-manifest", nil).Build()
			defer explore.UnPatch()
			storageConfig := mockey.Mock(meta.CreateStorageConfig).Return(config).Build()
			defer storageConfig.UnPatch()
			tasks, err := manager.createTasksForJob(ctx, job)
			if test.empty {
				var terminal *nonRetriableJobError
				require.ErrorAs(t, err, &terminal)
				require.Nil(t, tasks)
				require.Empty(t, refreshMeta.GetJob(job.GetJobId()).GetTaskIds())
				require.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(10).GetState())
				require.Equal(t, manifest, mt.Segments.GetSegment(10).GetManifestPath())
				return
			}
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			require.Equal(t, []int64{10}, tasks[0].GetOwnedSegmentIds())
			require.Zero(t, tasks[0].GetFileIndexBegin())
			require.Equal(t, int64(len(files)), tasks[0].GetFileIndexEnd())
		})
	}
}

func TestCreateTasksForJobCrossFormatToPaimon(t *testing.T) {
	ctx := context.Background()
	param := &paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask
	original := param.GetValue()
	require.NoError(t, paramtable.Get().Save(param.Key, "1"))
	defer paramtable.Get().Save(param.Key, original)
	files := []packed.FileInfo{
		{
			FilePath: "s3://endpoint/bucket/table/data.parquet", NumRows: 10,
			Properties: map[string]string{"metadata": `{"version":1,"read_path":"direct-file","record_count":10}`},
		},
		externalRefreshPlannerDataSplit(1, "split-a"),
	}
	explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).Return(files, "manifest", nil).Build()
	defer explore.UnPatch()
	read := mockey.Mock(packed.ReadFragmentsFromManifest).Return([]packed.Fragment{{
		FilePath: "s3://endpoint/bucket/old/data.parquet", EndRow: 10, RowCount: 10,
	}}, nil).Build()
	defer read.UnPatch()
	for _, format := range []string{"parquet", "iceberg-table"} {
		t.Run(format, func(t *testing.T) {
			job := &datapb.ExternalCollectionRefreshJob{
				JobId: 1001, CollectionId: 100, State: indexpb.JobState_JobStateInit,
				ExternalSource: "s3://bucket/table",
				ExternalSpec:   `{"format":"paimon-table","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`,
			}
			schema := testMilvusTableTargetRefreshSchema()
			schema.ExternalSpec = fmt.Sprintf(`{"format":%q}`, format)
			mt := meta.NewEmptyTestMeta()
			mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
			mt.Segments.SetSegment(10, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 10, CollectionID: 100, State: commonpb.SegmentState_Flushed, ManifestPath: "old-manifest",
			}))
			refreshMeta := createTestRefreshMetaWithJobs(t, []*datapb.ExternalCollectionRefreshJob{job}, nil)
			manager := NewExternalCollectionRefreshManager(ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
				refreshMeta, nil, nil, nil, nil, nil).(*Manager)
			defer manager.Stop()
			tasks, err := manager.createTasksForJob(ctx, job)
			require.NoError(t, err)
			require.Len(t, tasks, 2)
			ids := refreshMeta.GetJob(job.GetJobId()).GetTaskIds()
			require.Equal(t, []int64{10}, refreshMeta.GetTask(ids[0]).GetOwnedSegmentIds())
			require.Empty(t, refreshMeta.GetTask(ids[1]).GetOwnedSegmentIds())
		})
	}
}

func TestExploreExternalFiles_UsesUniqueAttemptDirectories(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: collectionID,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			FieldID:       100,
			Name:          "id",
			ExternalField: "id",
		}}},
	})
	mgr := &Manager{
		mt:        &meta.Meta{MetaStore: ms},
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

// Refresh revalidates the job's source and spec before exploring. A spec that
// sets one key twice fails with an error naming the keys; a lone other
// spelling of a key is still accepted.
func TestExploreExternalFiles_RejectsCollidingSpecKeys(t *testing.T) {
	paramtable.Init()
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{
			FieldID:       100,
			Name:          "id",
			ExternalField: "id",
		}}},
	})
	mgr := &Manager{
		mt:        &meta.Meta{MetaStore: ms},
		allocator: &stubAllocator{nextID: 300},
	}
	explored := 0
	mockExplore := mockey.Mock(packed.ExploreFilesReturnManifestPath).
		To(func(_ []string, _ string, _, _ string, _ *indexpb.StorageConfig, _ packed.ExternalSpecContext) ([]packed.FileInfo, string, error) {
			explored++
			return []packed.FileInfo{{FilePath: "f.parquet", NumRows: 1}}, "manifest", nil
		}).Build()
	defer mockExplore.UnPatch()

	newJob := func(spec string) *datapb.ExternalCollectionRefreshJob {
		return &datapb.ExternalCollectionRefreshJob{
			JobId:          42,
			CollectionId:   100,
			ExternalSource: "s3://bucket/path",
			ExternalSpec:   spec,
		}
	}
	const extfs = `{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk"}`
	for _, tc := range []struct{ spec, wantErr string }{
		{`{"format":"parquet","extfs":` + extfs + `,"Extfs":{"role_arn":"arn:aws:iam::123456789012:role/other"}}`, `external spec keys "extfs" and "Extfs" differ only in case`},
		{`{"format":"parquet","Format":"vortex","extfs":` + extfs + `}`, `external spec keys "format" and "Format" differ only in case`},
		{`{"format":"parquet","extfs":` + extfs + `,"extfs":` + extfs + `}`, `external spec key "extfs" appears more than once`},
		{`{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-west-2","access_key_id":"ak","access_key_value":"sk","Region":"eu-west-1"}}`, `extfs keys "region" and "Region" differ only in case`},
	} {
		_, _, err := mgr.exploreExternalFiles(context.Background(), newJob(tc.spec))
		require.ErrorIs(t, err, merr.ErrParameterInvalid, tc.spec)
		require.ErrorContains(t, err, "external source/spec failed revalidation", tc.spec)
		require.ErrorContains(t, err, tc.wantErr, tc.spec)
	}
	require.Zero(t, explored)

	for _, spec := range []string{
		`{"format":"parquet","extfs":` + extfs + `}`,
		`{"Format":"parquet","EXTFS":` + extfs + `}`,
	} {
		_, _, err := mgr.exploreExternalFiles(context.Background(), newJob(spec))
		require.NoError(t, err, spec)
	}
	require.Equal(t, 2, explored)
}

// When the collection already has segments, refresh parses the collection's
// persisted spec to read the baseline manifests. That parse is strict, so a
// persisted spec that sets one key twice fails every refresh.
func TestCreateTasksForJob_CollidingBaselineSpecKeys(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	jobID := int64(1001)

	for _, tc := range []struct{ baselineSpec, wantErr string }{
		{`{"format":"parquet","extfs":{"region":"us-west-2"},"Extfs":{"use_ssl":"true"}}`, `external spec keys "extfs" and "Extfs" differ only in case`},
		// A lone other spelling parses, so planning gets as far as reading
		// the baseline manifests.
		{`{"Format":"parquet","EXTFS":{"region":"us-west-2"}}`, "read external refresh baseline manifests"},
	} {
		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{ID: collectionID, Schema: &schemapb.CollectionSchema{ExternalSpec: tc.baselineSpec}})
		segments := meta.NewSegmentsInfo(ms)
		segments.SetSegment(10, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
			ID:           10,
			CollectionID: collectionID,
			State:        commonpb.SegmentState_Flushed,
			ManifestPath: "baseline-manifest",
		}})
		mt := &meta.Meta{MetaStore: ms, Segments: segments}
		refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
		mgr := NewExternalCollectionRefreshManager(
			ctx, mt, nil, newStubScheduler(), &stubAllocator{nextID: 2000},
			refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil).(*Manager)

		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]packed.FileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
			Build()
		mockRead := mockey.Mock(packed.ReadFragmentsFromManifest).
			Return(nil, errors.New("manifest read failed")).
			Build()

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:        jobID,
			CollectionId: collectionID,
			State:        indexpb.JobState_JobStateInit,
			ExternalSpec: `{"format":"parquet"}`,
		}
		require.NoError(t, refreshMeta.AddJob(job))
		tasks, err := mgr.createTasksForJob(ctx, job)
		mockRead.UnPatch()
		mockExplore.UnPatch()
		require.ErrorContains(t, err, tc.wantErr, tc.baselineSpec)
		require.Empty(t, tasks)
		if strings.Contains(tc.wantErr, "differ only in case") {
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "parse external refresh baseline spec")
		}
	}
}

func TestCreateTasksForJob_UnreadableBaselineManifest(t *testing.T) {
	ctx := context.Background()
	collectionID := int64(100)
	jobID := int64(1001)

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{ID: collectionID, Schema: &schemapb.CollectionSchema{}})
	segments := meta.NewSegmentsInfo(ms)
	segments.SetSegment(10, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           10,
		CollectionID: collectionID,
		State:        commonpb.SegmentState_Flushed,
		ManifestPath: "baseline-manifest",
	}})
	mt := &meta.Meta{
		MetaStore: ms,
		Segments:  segments,
	}
	refreshMeta := createTestRefreshMetaWithJobs(t, nil, nil)
	alloc := &stubAllocator{nextID: 2000}
	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), alloc,
		refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]packed.FileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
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

func TestCreateTasksForJob_CompositePersistenceFailureIsUnpublished(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.Key, "1")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ExternalCollectionFilesPerTask.Key)

	const (
		jobID        = int64(1001)
		collectionID = int64(100)
	)
	catalog := &StubCatalog{}
	refreshMeta, err := NewExternalCollectionRefreshMeta(ctx, catalog)
	assert.NoError(t, err)
	job := &datapb.ExternalCollectionRefreshJob{
		JobId:        jobID,
		CollectionId: collectionID,
		State:        indexpb.JobState_JobStateInit,
	}
	assert.NoError(t, refreshMeta.AddJob(job))

	ms := metacache.NewMetaStore(nil)
	mt := &meta.Meta{
		MetaStore: ms,
		Segments:  meta.NewSegmentsInfo(ms),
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
		nil,
	).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]packed.FileInfo{
			{FilePath: "s3://bucket/path/a.parquet", NumRows: 10},
			{FilePath: "s3://bucket/path/b.parquet", NumRows: 10},
		}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()
	catalog.updateErr = errors.New("save task plan failed")

	tasks, err := mgr.createTasksForJob(ctx, job)
	assert.ErrorContains(t, err, "save task plan failed")
	assert.Empty(t, tasks)
	assert.Empty(t, refreshMeta.GetTasksByJobID(jobID))
	assert.Empty(t, refreshMeta.GetJob(jobID).GetTaskIds())
	assert.Len(t, catalog.updateActions, 1)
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

	ms := metacache.NewMetaStore(nil)
	mt := &meta.Meta{
		MetaStore: ms,
		Segments:  meta.NewSegmentsInfo(ms),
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
		nil,
	).(*Manager)

	mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
		Return([]packed.FileInfo{{FilePath: "s3://bucket/path/a.parquet", NumRows: 10}}, "manifest-path", nil).
		Build()
	defer mockExplore.UnPatch()

	tasks, err := mgr.createTasksForJob(ctx, staleJob)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errExternalRefreshTaskPlanNotPublishable))
	assert.Empty(t, tasks)
	assert.Empty(t, catalog.updateActions)
	assert.Empty(t, refreshMeta.GetTasksByJobID(jobID))
	assert.Empty(t, refreshMeta.GetJob(jobID).GetTaskIds())
	prefixes, removes := cm.snapshot()
	assert.Equal(t, []string{"__explore_temp__/coord_1001/"}, prefixes)
	assert.Equal(t, []string{"__explore_temp__/coord_1001"}, removes)
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsMergesTaskResults(t *testing.T) {
	for _, test := range []struct {
		name         string
		source       string
		staging      string
		wantNotified []UniqueID
	}{
		// Refreshed segments are ready for stats only once the collection
		// carries the job's source; until then its publish notifies them.
		{name: "source published legacy", source: "s3://refreshed", staging: "false", wantNotified: []UniqueID{10, 20}},
		{name: "source not yet published legacy", source: "s3://previous", staging: "false"},
		{name: "source published staged", source: "s3://refreshed", staging: "true", wantNotified: []UniqueID{10, 20}},
		{name: "source not yet published staged", source: "s3://previous", staging: "true"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			previous := Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(test.staging)
			t.Cleanup(func() { Params.DataCoordCfg.SegmentChangeEnabled.SwapTempValue(previous) })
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

			ms := metacache.NewMetaStore(nil)
			ms.PutCollection(&meta.CollectionInfo{
				ID:            100,
				VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
				Partitions:    []int64{1},
				Schema: &schemapb.CollectionSchema{
					ExternalSource: test.source,
					Fields:         []*schemapb.FieldSchema{{FieldID: 1, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"}},
				},
			})
			segments := meta.NewSegmentsInfo(ms)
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
				Ctx:       ctx,
				Catalog:   catalog,
				Segments:  segments,
				MetaStore: ms,
			}
			meta.DrainStatsBuildChForTest()
			defer meta.DrainStatsBuildChForTest()
			mgr := &Manager{
				mt:          mt,
				refreshMeta: refreshMeta,
			}

			err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
				JobId:          1,
				CollectionId:   100,
				ExternalSource: "s3://refreshed",
			})
			require.NoError(t, err)
			if test.staging == "true" {
				group := mt.ProducerChangeGroup(model.SegmentChangeSourceExternalRefresh, 1, "")
				require.NotNil(t, group)
				require.Equal(t, model.SegmentChangeStateStaged, group.State)
				require.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(2).GetState())
				require.True(t, mt.Segments.GetSegment(10).GetIsInvisible())
				require.True(t, mt.Segments.GetSegment(20).GetIsInvisible())
				group.State = model.SegmentChangeStateReady
				require.NoError(t, mt.UpdateSegmentChangeGroup(ctx, group))
				require.NoError(t, mt.PublishGroup(ctx, group, meta.NewMockAllocator(t)))
				require.Equal(t, model.SegmentChangeStateCommitted, mt.GetSegmentChangeGroup(ctx, 100, 1).State)
			} else {
				require.Nil(t, mt.ProducerChangeGroup(model.SegmentChangeSourceExternalRefresh, 1, ""))
			}

			assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(1).GetState())
			assert.Equal(t, commonpb.SegmentState_Dropped, mt.Segments.GetSegment(2).GetState())
			assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(3).GetState())
			assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(10).GetState())
			assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(20).GetState())
			assert.Equal(t, int64(7), mt.Segments.GetSegment(10).GetNumOfRows())
			assert.Equal(t, int64(7), mt.Segments.GetSegment(20).GetNumOfRows())
			assert.ElementsMatch(t, test.wantNotified, meta.DrainStatsBuildChForTest())
		})
	}
}

func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsEmptyPaimonSnapshot(t *testing.T) {
	for _, test := range []struct {
		name          string
		format        string
		scanMode      string
		begin         int64
		end           int64
		missingPath   bool
		multipleTasks bool
		files         []packed.FileInfo
		readErr       error
	}{
		{name: "direct-file", scanMode: "direct-file"},
		{name: "data-split", scanMode: "data-split"},
		{name: "nonempty manifest", files: []packed.FileInfo{{FilePath: "data.parquet", NumRows: 3}}},
		{name: "unreadable manifest", readErr: merr.ErrIoKeyNotFound},
		{name: "missing manifest path", missingPath: true},
		{name: "nonempty plan", end: 1},
		{name: "invalid empty range", begin: 1, end: 1},
		{name: "multiple tasks", multipleTasks: true},
		{name: "parquet", format: "parquet"},
		{name: "iceberg", format: "iceberg-table"},
		{name: "lance", format: "lance-table"},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			format := test.format
			if format == "" {
				format = "paimon-table"
			}
			job := &datapb.ExternalCollectionRefreshJob{
				JobId: 1, CollectionId: 100, TaskIds: []int64{1001},
				ExternalSpec: fmt.Sprintf(`{"format":%q}`, format),
			}
			if test.scanMode != "" {
				job.ExternalSpec = fmt.Sprintf(`{"format":%q,"scan_mode":%q,"snapshot_id":2}`, format, test.scanMode)
			}
			refreshMeta := createTestRefreshMeta(t)
			task := &datapb.ExternalCollectionRefreshTask{
				TaskId: 1001, JobId: 1, CollectionId: 100,
				State: indexpb.JobState_JobStateFinished, ResultReady: true,
				ExternalSpec: job.ExternalSpec, ExploreManifestPath: "pinned-explore-manifest",
				FileIndexBegin: test.begin, FileIndexEnd: test.end,
			}
			if test.missingPath {
				task.ExploreManifestPath = ""
			}
			addManagerOwnershipTask(t, refreshMeta, task, 1)
			if test.multipleTasks {
				other := proto.Clone(task).(*datapb.ExternalCollectionRefreshTask)
				other.TaskId = 1002
				addManagerOwnershipTask(t, refreshMeta, other)
				job.TaskIds = append(job.TaskIds, other.TaskId)
			}
			require.NoError(t, refreshMeta.AddJob(job))
			store := newTestCollections(100)
			mt := &meta.Meta{MetaStore: store, Segments: meta.NewSegmentsInfo(store), Catalog: &StubCatalog{}}
			for _, id := range []int64{1, 2} {
				segment := newTestExternalRefreshSegment(id, 100, 3)
				segment.State = commonpb.SegmentState_Flushed
				mt.Segments.SetSegment(id, meta.NewSegmentInfo(segment))
			}
			mgr := &Manager{mt: mt, refreshMeta: refreshMeta}
			readCalls := 0
			read := mockey.Mock(packed.ReadFileInfosFromManifestPath).To(func(manifest string, _ *indexpb.StorageConfig, _ ...bool) ([]packed.FileInfo, error) {
				readCalls++
				require.Equal(t, task.ExploreManifestPath, manifest)
				return test.files, test.readErr
			}).Build()
			defer read.UnPatch()
			err := mgr.applyFinishedJobSegments(ctx, job)
			require.Zero(t, readCalls)
			require.ErrorContains(t, err, "refusing to drop all")
			require.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(1).GetState())
			// Segments outside this job's baseline must never be removed.
			require.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(2).GetState())
		})
	}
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

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID:            100,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	mt := &meta.Meta{
		Ctx:       ctx,
		Catalog:   catalog,
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
	}
	mgr := &Manager{mt: mt, refreshMeta: refreshMeta}
	err = mgr.applyFinishedJobSegments(ctx, &datapb.ExternalCollectionRefreshJob{
		JobId:        1,
		CollectionId: 100,
	})
	assert.NoError(t, err)
	assert.Equal(t, commonpb.SegmentState_Flushed, mt.Segments.GetSegment(10).GetState())
	assert.Equal(t, Params.DataCoordCfg.SegmentChangeEnabled.GetAsBool(), mt.Segments.GetSegment(10).GetIsInvisible())
}

// Applying a refresh must not enqueue index builds by itself: a refresh that
// rebinds the collection publishes its new source/spec only afterwards, and a
// build dispatched before that reads the previous source and fails terminally.
func TestExternalCollectionRefreshManager_ApplyFinishedJobSegmentsDoesNotNotifyIndexBuild(t *testing.T) {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()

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
	publishManagerTestTasks(t, refreshMeta, 1, 100, 1001)

	ms := newTestCollections(100)
	segments := meta.NewSegmentsInfo(ms)
	segments.SetSegment(1, &meta.SegmentInfo{SegmentInfo: &datapb.SegmentInfo{
		ID:           1,
		CollectionID: 100,
		State:        commonpb.SegmentState_Flushed,
		NumOfRows:    5,
	}})
	mt := &meta.Meta{
		Ctx:       ctx,
		Catalog:   catalog,
		Segments:  segments,
		MetaStore: ms,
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

	meta.AssertNoBuildIndexEvent(t)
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

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID:            100,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	mt := &meta.Meta{
		Catalog:   catalog,
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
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

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID:            100,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	mt := &meta.Meta{
		Catalog:   catalog,
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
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

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID:            100,
		VChannelNames: []string{"by-dev-rootcoord-dml_0_v1"},
		Partitions:    []int64{1},
	})
	mt := &meta.Meta{
		Catalog:   catalog,
		Segments:  meta.NewSegmentsInfo(ms),
		MetaStore: ms,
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
	ms := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: ms, Segments: meta.NewSegmentsInfo(ms)}
	mt.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
	segment := meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 10, CollectionID: 100, NumOfRows: 32, State: commonpb.SegmentState_Flushed})
	previousSegment := proto.Clone(segment.SegmentInfo)
	mt.Segments.SetSegment(10, segment)
	var schemaUpdates atomic.Int32
	manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, &stubAllocator{nextID: 1000}, refreshMeta, nil, testCollectionGetter(mt), func(context.Context, int64, string, string) error { schemaUpdates.Add(1); return nil }, nil, nil).(*Manager)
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
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{ID: 100, Schema: target})
	manager := &Manager{mt: &meta.Meta{MetaStore: ms}, allocator: &stubAllocator{nextID: 1000}}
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
	require.Equal(t, expected, files)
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

// ==================== Test Functions ====================

func TestExternalCollectionRefreshManager_NewManager(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)

	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)
	assert.NotNil(t, manager)
}

func TestExternalCollectionRefreshManager_StartStop(t *testing.T) {
	ctx := context.Background()
	refreshMeta := createTestRefreshMeta(t)

	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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
		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{
			MetaStore: ms,
			Segments:  meta.NewSegmentsInfo(ms),
		}

		// Mock IsExternalCollection to return true
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		// Mock exploreExternalFiles so the test does not need real S3 + parquet.
		// Returns one file so createTasksForJob produces a single task chunk.
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]packed.FileInfo{{FilePath: "s3://bucket/path/file.parquet", NumRows: 100}}, "s3://bucket/path/manifest", nil).Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

		jobID, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "", map[string]uint64{"p_1_v100": 123})
		assert.NoError(t, err)
		assert.Equal(t, int64(1), jobID)

		// Verify job was created
		job := refreshMeta.GetJob(1)
		assert.NotNil(t, job)
		assert.Equal(t, int64(1), job.GetJobId())
		assert.Equal(t, int64(100), job.GetCollectionId())
		assert.Equal(t, map[string]uint64{"p_1_v100": 123}, job.GetTransformStartAfterTimeticks())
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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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
		ms := metacache.NewMetaStore(nil)
		mt := &meta.Meta{MetaStore: ms}

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 999, "test_collection", "", "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not found")
	})

	t.Run("collection_dropping", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID:    100,
			State: etcdpb.CollectionState_CollectionDropping,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{MetaStore: ms}

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

		_, err := manager.SubmitRefreshJobWithID(ctx, 1, 100, "test_collection", "", "")
		assert.ErrorIs(t, err, merr.ErrCollectionNotFound)
		assert.Nil(t, refreshMeta.GetJob(1))
	})

	t.Run("not_external_collection", func(t *testing.T) {
		refreshMeta := createTestRefreshMeta(t)
		alloc := &stubAllocator{}
		scheduler := newStubScheduler()

		// Create a mock meta with non-external collection
		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "", // Not external
			},
		})
		mt := &meta.Meta{MetaStore: ms}

		// Mock typeutil.IsExternalCollection to return false
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(false).Build()
		defer mockIsExternal.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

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
		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{
			MetaStore: ms,
			Segments:  meta.NewSegmentsInfo(ms),
		}

		// Mock IsExternalCollection to return true
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]packed.FileInfo{{FilePath: "s3://bucket/path/file.parquet", NumRows: 100}}, "manifest", nil).
			Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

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

		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket-does-not-exist/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{MetaStore: ms}

		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		ffiErr := errors.Wrap(packed.ErrLoonTransient, "FFI operation failed: AWS Error NO_SUCH_BUCKET during ListObjectsV2")
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return(nil, "", ffiErr).Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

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

		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"parquet"}`,
			},
		})
		mt := &meta.Meta{MetaStore: ms}

		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return([]packed.FileInfo{}, "__explore_temp__/coord_1/attempt_1001/manifest", nil).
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
			nil,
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

		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   `{"format":"milvus-table"}`,
			},
		})
		mt := &meta.Meta{MetaStore: ms}

		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		inputErr := merr.WrapErrParameterInvalidMsg("milvus-table requires external_source to be a snapshot metadata JSON path")
		mockExplore := mockey.Mock((*Manager).exploreExternalFiles).
			Return(nil, "", inputErr).Build()
		defer mockExplore.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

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

		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID:     100,
			Schema: testMilvusTableTargetRefreshSchema(),
		})
		mt := &meta.Meta{MetaStore: ms}

		mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{},
			}, nil).Build()
		defer mockRead.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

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
		ms := metacache.NewMetaStore(nil)
		ms.PutCollection(&meta.CollectionInfo{
			ID: 100,
			Schema: &schemapb.CollectionSchema{
				Name:           "test_collection",
				ExternalSource: "s3://bucket/path",
				ExternalSpec:   "iceberg",
			},
		})
		mt := &meta.Meta{MetaStore: ms}

		// Mock IsExternalCollection to return true
		mockIsExternal := mockey.Mock(typeutil.IsExternalCollection).Return(true).Build()
		defer mockIsExternal.UnPatch()

		manager := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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
		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil, nil)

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
		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, newStubScheduler(), &stubAllocator{}, refreshMeta, nil, nil, nil, nil, nil)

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

		manager := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)

		result, err := manager.ListJobs(ctx, 100)
		assert.NoError(t, err)
		assert.Len(t, result, 0)
	})
}

func TestHandleJobFinished_SchemaChanged(t *testing.T) {
	ctx := context.Background()

	// Setup: collection with source="s3://old", job with source="s3://new"
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://old-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{MetaStore: ms}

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

	notifyIndexChan := make(chan UniqueID, 1)
	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil, notifyIndexChan)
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
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://same-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{MetaStore: ms}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	updaterCalled := false
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		updaterCalled = true
		return nil
	}

	notifyIndexChan := make(chan UniqueID, 1)
	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil, notifyIndexChan)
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

func TestExternalSourceChanged(t *testing.T) {
	spec := `{"format":"parquet"}`
	external := ExternalRefreshIndexSchema("s3://bucket/a", spec)

	assert.False(t, ExternalSourceChanged(nil, nil))
	assert.False(t, ExternalSourceChanged(nil, &schemapb.CollectionSchema{ExternalSource: "s3://bucket/a"}),
		"a collection without external fields is not external")
	assert.True(t, ExternalSourceChanged(nil, external))
	assert.False(t, ExternalSourceChanged(ExternalRefreshIndexSchema("s3://bucket/a", spec), external))
	assert.True(t, ExternalSourceChanged(ExternalRefreshIndexSchema("s3://bucket/b", spec), external))
	assert.True(t, ExternalSourceChanged(ExternalRefreshIndexSchema("s3://bucket/a", `{"format":"orc"}`), external))
}

func TestHandleJobFinished_NilSchemaUpdater(t *testing.T) {
	ctx := context.Background()

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	// Create manager with nil schemaUpdater
	mgr := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, nil, nil)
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
	ms := metacache.NewMetaStore(nil)
	mt := &meta.Meta{MetaStore: ms}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	updaterCalled := false
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		updaterCalled = true
		return nil
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil, nil)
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

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://old-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{MetaStore: ms}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	// schemaUpdater returns error
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		return errors.New("WAL broadcast failed")
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil, nil)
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

	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: 100,
		Schema: &schemapb.CollectionSchema{
			Name:           "test_collection",
			ExternalSource: "s3://old-bucket/path",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{MetaStore: ms}

	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()

	updaterCalled := false
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error {
		updaterCalled = true
		return nil
	}

	mgr := NewExternalCollectionRefreshManager(ctx, mt, nil, scheduler, alloc, refreshMeta, nil, testCollectionGetter(mt), schemaUpdater, nil, nil)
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

// ==================== cleanupExploreTempForJob Tests ====================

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
	mgr := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, cm, nil)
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
	mgr := NewExternalCollectionRefreshManager(ctx, nil, nil, scheduler, alloc, refreshMeta, nil, nil, nil, cm, nil).(*Manager)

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

// ==================== handleJobFinished cleanup hook ====================

func TestHandleJobFinished_TriggersExploreTempCleanup(t *testing.T) {
	ctx := context.Background()

	// Build a collection whose schema will change, so schemaUpdater is
	// invoked and we exercise the full defer path.
	ms := metacache.NewMetaStore(nil)
	ms.PutCollection(&meta.CollectionInfo{
		ID: 200,
		Schema: &schemapb.CollectionSchema{
			Name:           "coll",
			ExternalSource: "s3://old",
			ExternalSpec:   `{"format":"parquet"}`,
		},
	})
	mt := &meta.Meta{MetaStore: ms}

	cm := &recordingChunkManager{}
	refreshMeta := createTestRefreshMeta(t)
	alloc := &stubAllocator{}
	scheduler := newStubScheduler()
	schemaUpdater := func(_ context.Context, _ int64, _, _ string) error { return nil }

	mgr := NewExternalCollectionRefreshManager(
		ctx, mt, nil, scheduler, alloc, refreshMeta, nil,
		testCollectionGetter(mt), schemaUpdater, cm,
		nil,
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

// ==================== handleJobFinished retry Tests ====================

// newManagerForPublish builds a manager whose collection carries `source` and
// whose schemaUpdater is the supplied stub, so a test can drive the publish
// path and observe the dedup key.
func newManagerForPublish(t *testing.T, source string, updater func(context.Context, int64, string, string) error) *Manager {
	t.Helper()
	ctx := context.Background()
	ms := metacache.NewMetaStore(nil)
	if source != "" {
		ms.PutCollection(&meta.CollectionInfo{ID: 200, Schema: &schemapb.CollectionSchema{
			Name:           "coll",
			ExternalSource: source,
			ExternalSpec:   `{"format":"parquet"}`,
		}})
	}
	mt := &meta.Meta{MetaStore: ms}
	return NewExternalCollectionRefreshManager(
		ctx, mt, nil, newStubScheduler(), &stubAllocator{}, createTestRefreshMeta(t), nil,
		testCollectionGetter(mt), updater, &recordingChunkManager{},
		nil,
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

// ==================== handleJobFailed Tests ====================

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

// ==================== forgetJob Tests ====================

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

// ==================== dedup path exhaustiveness ====================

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

func TestExternalCollectionRefreshManager_RejectsEmptyPaimonExplore(t *testing.T) {
	for _, mode := range []string{"auto", "direct-file", "data-split"} {
		t.Run(mode, func(t *testing.T) {
			explore := mockey.Mock((*Manager).exploreExternalFiles).
				Return([]packed.FileInfo{}, "pinned-explore-manifest", nil).Build()
			defer explore.UnPatch()
			job := &datapb.ExternalCollectionRefreshJob{
				JobId: 1, CollectionId: 100, ExternalSource: "s3://bucket/table",
				ExternalSpec: fmt.Sprintf(`{"format":"paimon-table","scan_mode":%q,"snapshot_id":2}`, mode),
			}
			tasks, err := (&Manager{}).createTasksForJob(context.Background(), job)
			var terminal *nonRetriableJobError
			require.ErrorAs(t, err, &terminal)
			require.ErrorContains(t, err, "no files found")
			require.Nil(t, tasks)
		})
	}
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
			ms := metacache.NewMetaStore(nil)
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
			ms.PutCollection(&meta.CollectionInfo{ID: 100, Schema: schema})
			mt := &meta.Meta{MetaStore: ms}
			var captured packed.ExternalSpecContext
			explore := mockey.Mock(packed.ExploreFilesReturnManifestPath).
				To(func(_ []string, _ string, _ string, _ string, _ *indexpb.StorageConfig, extfs packed.ExternalSpecContext) ([]packed.FileInfo, string, error) {
					captured = extfs
					return []packed.FileInfo{{FilePath: "s3://bucket/data/raw%20%23%3F.parquet"}}, "explore/manifest", nil
				}).Build()
			defer explore.UnPatch()

			mgr := NewExternalCollectionRefreshManager(
				t.Context(), mt, nil, newStubScheduler(), &stubAllocator{nextID: 10},
				createTestRefreshMeta(t), nil, testCollectionGetter(mt), nil, &recordingChunkManager{}, nil,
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
	job.SegmentsApplied = true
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

	newEnv := func(schemaSource string, withTimeticks bool) (*externalCollectionRefreshChecker, *ExternalCollectionRefreshMeta, *meta.Meta, *int, *int, *int) {
		refreshMeta := createTestRefreshMeta(t)

		schema := proto.Clone(frozenSchema).(*schemapb.CollectionSchema)
		schema.ExternalSource = schemaSource
		mt := &meta.Meta{MetaStore: metacache.NewMetaStore(nil)}
		mt.Segments = meta.NewSegmentsInfo(mt.MetaStore)
		mt.RecomputeFrozenDataView = func(context.Context, int64) error { return nil }
		mt.AddCollection(&meta.CollectionInfo{ID: collID, Schema: schema})

		job := &datapb.ExternalCollectionRefreshJob{
			JobId:          jobID,
			CollectionId:   collID,
			CollectionName: "frozen_coll",
			ExternalSource: frozenSchema.GetExternalSource(),
			ExternalSpec:   frozenSchema.GetExternalSpec(),
			State:          indexpb.JobState_JobStateInProgress,
			TaskIds:        []int64{taskID},
			StartTime:      time.Now().UnixMilli(),
		}
		if withTimeticks {
			job.TransformStartAfterTimeticks = map[string]uint64{"ch-0": 100}
		}
		require.NoError(t, refreshMeta.AddJob(job))
		require.NoError(t, refreshMeta.AddTask(&datapb.ExternalCollectionRefreshTask{
			TaskId:       taskID,
			JobId:        jobID,
			CollectionId: collID,
			State:        indexpb.JobState_JobStateFinished,
		}))

		applyCalls, publishCalls, failCalls := 0, 0, 0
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
		checker.publishJobInfo = func(context.Context, *datapb.ExternalCollectionRefreshJob) error {
			publishCalls++
			return nil
		}
		return checker, refreshMeta, mt, &applyCalls, &publishCalls, &failCalls
	}

	t.Run("waits_until_freeze_ready_before_publishing_schema", func(t *testing.T) {
		for _, withTimeticks := range []bool{false, true} {
			checker, refreshMeta, mt, applyCalls, publishCalls, failCalls := newEnv("s3://bucket/old/", withTimeticks)
			validateCalls := 0
			statsNudges := 0
			schemaPublishes := 0
			mt.NotifyFrozenStatsBuild = func(int64) { statsNudges++ }
			mt.ValidateNoRawDataRefreshReady = func(context.Context, int64, int64) error {
				validateCalls++
				if validateCalls == 1 {
					return merr.WrapErrServiceNotReadyMsg("index still building")
				}
				return nil
			}
			checker.publishSchema = func(_ context.Context, job *datapb.ExternalCollectionRefreshJob) error {
				schemaPublishes++
				mt.AddCollection(&meta.CollectionInfo{ID: collID, Schema: proto.Clone(frozenSchema).(*schemapb.CollectionSchema)})
				return nil
			}

			// First tick prepares candidates, enters Waiting, checks readiness while schema stays on old source, and nudges stats.
			checker.AggregateJobState(refreshMeta.GetJob(jobID))
			assert.Equal(t, 1, *applyCalls)
			assert.Equal(t, 1, validateCalls)
			assert.Equal(t, 1, statsNudges)
			assert.Zero(t, schemaPublishes)
			assert.Zero(t, *publishCalls)
			assert.Equal(t, "s3://bucket/old/", mt.GetCollection(collID).Schema.GetExternalSource())
			assert.Equal(t, indexpb.JobState_JobStateInProgress, refreshMeta.GetJob(jobID).GetState())
			assert.NotZero(t, refreshMeta.GetJob(jobID).GetIndexWaitStartedTime())

			// Next validation succeeds; Committing publishes v2 schema and finishes without re-applying.
			checker.AggregateJobState(refreshMeta.GetJob(jobID))
			assert.Equal(t, 1, *applyCalls)
			assert.Equal(t, 2, validateCalls)
			assert.Equal(t, 1, schemaPublishes)
			assert.Equal(t, frozenSchema.GetExternalSource(), mt.GetCollection(collID).Schema.GetExternalSource())
			if withTimeticks {
				assert.Equal(t, 1, *publishCalls)
			}
			assert.Zero(t, *failCalls)
			assert.Equal(t, indexpb.JobState_JobStateFinished, refreshMeta.GetJob(jobID).GetState())
		}
	})

	t.Run("fails_fast_on_terminal_build_error", func(t *testing.T) {
		checker, refreshMeta, mt, _, _, failCalls := newEnv(frozenSchema.GetExternalSource(), true)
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
		checker, refreshMeta, mt, applyCalls, _, _ := newEnv(frozenSchema.GetExternalSource(), false)
		mt.MetaStore = metacache.NewMetaStore(nil)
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

	// Latest job (11) has not been delivered yet and differs from v1 -> pending.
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
	job.SegmentsApplied = true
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
	older.SegmentsApplied = true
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
