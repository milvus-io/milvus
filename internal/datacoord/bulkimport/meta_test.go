// Licensed to the LF AI & Data foundation under one
// or more contributor license agreementassert. See the NOTICE file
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
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
)

func TestImportMeta_Restore(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportJob{{JobID: 0}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.PreImportTask{{TaskID: 1}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportTaskV2{{TaskID: 2}}), nil)
	ctx := context.TODO()

	im, err := NewImportMeta(ctx, catalog, nil, nil)
	assert.NoError(t, err)

	jobs := im.GetJobBy(ctx)
	assert.Equal(t, 1, len(jobs))
	assert.Equal(t, int64(0), jobs[0].GetJobID())
	assert.Equal(t, internalpb.ImportVersion_ImportVersionV2, jobs[0].GetVersion())
	tasks := im.GetTaskBy(ctx)
	assert.Equal(t, 2, len(tasks))
	tasks = im.GetTaskBy(ctx, WithType(PreImportTaskType))
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, int64(1), tasks[0].GetTaskID())
	tasks = im.GetTaskBy(ctx, WithType(ImportTaskType))
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, int64(2), tasks[0].GetTaskID())
	tasks = im.GetTaskByJob(ctx, 0)
	assert.Equal(t, 2, len(tasks))

	// new meta failed
	mockErr := errors.New("mock error")
	catalog = mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.PreImportTask{{TaskID: 1}}), mockErr)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	_, err = NewImportMeta(ctx, catalog, nil, nil)
	assert.Error(t, err)

	catalog = mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportTaskV2{{TaskID: 2}}), mockErr)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.PreImportTask{{TaskID: 1}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	_, err = NewImportMeta(ctx, catalog, nil, nil)
	assert.Error(t, err)

	catalog = mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportJob{{JobID: 0}}), mockErr)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.PreImportTask{{TaskID: 1}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportTaskV2{{TaskID: 2}}), nil)
	_, err = NewImportMeta(ctx, catalog, nil, nil)
	assert.Error(t, err)
}

func TestImportMeta_RestoreLegacyJobAutoCommit(t *testing.T) {
	manualCommit := []*commonpb.KeyValuePair{{Key: importutilv2.AutoCommitKey, Value: "false"}}
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportJob{
		// Written by a release without auto_commit (e.g. 2.6): the field decodes as false.
		{JobID: 1, State: internalpb.ImportJobState_Importing},
		{JobID: 2, State: internalpb.ImportJobState_IndexBuilding},
		{JobID: 3, State: internalpb.ImportJobState_Uncommitted, Version: internalpb.ImportVersion_ImportVersionV2},
		// Explicit manual-commit jobs keep waiting for CommitImport.
		{JobID: 4, State: internalpb.ImportJobState_Uncommitted, Options: manualCommit},
		// Terminal jobs are left untouched.
		{JobID: 5, State: internalpb.ImportJobState_Failed},
		{JobID: 6, State: internalpb.ImportJobState_Completed},
		{JobID: 7, State: internalpb.ImportJobState_Uncommitted, AutoCommit: true},
	}), nil)

	ctx := context.TODO()
	im, err := NewImportMeta(ctx, catalog, nil, nil)
	assert.NoError(t, err)

	expected := map[int64]bool{1: true, 2: true, 3: true, 4: false, 5: false, 6: false, 7: true}
	for jobID, autoCommit := range expected {
		job := im.GetJob(ctx, jobID)
		assert.NotNil(t, job)
		assert.Equal(t, autoCommit, job.GetAutoCommit(), "jobID=%d", jobID)
	}
}

func TestImportMetaRejectsUnsupportedJobVersion(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportJob{{
		JobID:   1,
		Version: internalpb.ImportVersion(4),
	}}), nil)

	_, err := NewImportMeta(context.Background(), catalog, nil, nil)
	assert.Error(t, err)
}

func TestImportMetaRejectsUnsupportedJobVersionBeforeSave(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)

	meta, err := NewImportMeta(context.Background(), catalog, nil, nil)
	assert.NoError(t, err)
	err = meta.AddJob(context.Background(), &Job{ImportJob: &datapb.ImportJob{
		JobID:   1,
		Version: internalpb.ImportVersion(4),
	}})
	assert.Error(t, err)
}

func TestImportMeta_RestoreV3Tasks(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ReshardTask{{JobId: 1, TaskId: 10, CollectionId: 2}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportTaskV3{{JobId: 1, TaskId: 20, CollectionId: 2, SegmentId: 100}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf([]*datapb.ImportJob{{JobID: 1}}), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	ctx := context.TODO()

	im, err := NewImportMeta(ctx, catalog, nil, nil)
	assert.NoError(t, err)
	assert.Len(t, im.GetTaskBy(ctx, WithType(ReshardTaskType)), 1)
	assert.Len(t, im.GetTaskBy(ctx, WithType(ImportTaskV3Type)), 1)
	assert.Equal(t, int64(100), im.GetTaskBy(ctx, WithType(ImportTaskV3Type))[0].(*importTaskV3).task.Load().GetSegmentId())
}

func TestImportMeta_Job(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)
	catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.ImportJobType)).Return(nil)

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	jobIDs := []int64{1000, 2000, 3000}

	for i, jobID := range jobIDs {
		channel := fmt.Sprintf("ch-%d", rand.Int63())
		var job ImportJob = &Job{
			ImportJob: &datapb.ImportJob{
				JobID:          jobID,
				CollectionID:   rand.Int63(),
				PartitionIDs:   []int64{rand.Int63()},
				Vchannels:      []string{channel},
				ReadyVchannels: []string{channel},
				State:          internalpb.ImportJobState_Pending,
			},
		}
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)
		ret := im.GetJob(context.TODO(), jobID)
		assert.Equal(t, job, ret)
		jobs := im.GetJobBy(context.TODO())
		assert.Equal(t, i+1, len(jobs))

		// Add again, test idempotency
		err = im.AddJob(context.TODO(), job)
		assert.NoError(t, err)
		ret = im.GetJob(context.TODO(), jobID)
		assert.EqualValues(t, job, ret)
		jobs = im.GetJobBy(context.TODO())
		assert.Equal(t, i+1, len(jobs))
	}

	jobs := im.GetJobBy(context.TODO())
	assert.Equal(t, 3, len(jobs))

	err = im.UpdateJob(context.TODO(), jobIDs[0], UpdateJobState(internalpb.ImportJobState_Completed))
	assert.NoError(t, err)
	job0 := im.GetJob(context.TODO(), jobIDs[0])
	assert.NotNil(t, job0)
	assert.Equal(t, internalpb.ImportJobState_Completed, job0.GetState())

	err = im.UpdateJob(context.TODO(), jobIDs[1], UpdateJobState(internalpb.ImportJobState_Importing))
	assert.NoError(t, err)
	job1 := im.GetJob(context.TODO(), jobIDs[1])
	assert.NotNil(t, job1)
	assert.Equal(t, internalpb.ImportJobState_Importing, job1.GetState())

	jobs = im.GetJobBy(context.TODO(), WithJobStates(internalpb.ImportJobState_Pending))
	assert.Equal(t, 1, len(jobs))
	jobs = im.GetJobBy(context.TODO(), WithoutJobStates(internalpb.ImportJobState_Pending))
	assert.Equal(t, 2, len(jobs))
	count := im.CountJobBy(context.TODO())
	assert.Equal(t, 3, count)
	count = im.CountJobBy(context.TODO(), WithJobStates(internalpb.ImportJobState_Pending))
	assert.Equal(t, 1, count)
	count = im.CountJobBy(context.TODO(), WithoutJobStates(internalpb.ImportJobState_Pending))
	assert.Equal(t, 2, count)

	err = im.RemoveJob(context.TODO(), jobIDs[0])
	assert.NoError(t, err)
	jobs = im.GetJobBy(context.TODO())
	assert.Equal(t, 2, len(jobs))
	count = im.CountJobBy(context.TODO())
	assert.Equal(t, 2, count)
}

// TestImportMeta_JobVersionFilter pins the ownership boundary both checkers
// rely on: WithJobVersions selects exactly one version, and an unspecified
// version normalizes to V2 so a legacy job is never orphaned from the V2
// checker.
func TestImportMeta_JobVersionFilter(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	for _, job := range []*Job{
		{ImportJob: &datapb.ImportJob{JobID: 1, Version: internalpb.ImportVersion_ImportVersionV2}},
		{ImportJob: &datapb.ImportJob{JobID: 2, Version: internalpb.ImportVersion_ImportVersionV3}},
		{ImportJob: &datapb.ImportJob{JobID: 3}}, // unspecified normalizes to V2
	} {
		assert.NoError(t, im.AddJob(context.TODO(), job))
	}

	v2Jobs := im.GetJobBy(context.TODO(), WithJobVersions(internalpb.ImportVersion_ImportVersionV2))
	assert.Len(t, v2Jobs, 2)
	assert.ElementsMatch(t, []int64{1, 3}, lo.Map(v2Jobs, func(job ImportJob, _ int) int64 { return job.GetJobID() }))

	v3Jobs := im.GetJobBy(context.TODO(), WithJobVersions(internalpb.ImportVersion_ImportVersionV3))
	assert.Len(t, v3Jobs, 1)
	assert.Equal(t, int64(2), v3Jobs[0].GetJobID())
}

func TestImportMetaUpdateJobCannotRegressCommittingToFailed(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	var saved []*datapb.ImportJob
	// One save for AddJob, one for the reason-only update below: Committing is
	// the 2PC point of no return, so UpdateJobState refuses the regression
	// (UnfailableJobStates) and the persisted job must stay Committing.
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Run(mocks.RunSaved(func(_ context.Context, job *datapb.ImportJob) {
		saved = append(saved, job)
	})).Return(nil).Times(2)

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, State: internalpb.ImportJobState_Committing}}
	assert.NoError(t, im.AddJob(context.TODO(), job))

	assert.NoError(t, im.UpdateJob(context.TODO(), 1,
		UpdateJobState(internalpb.ImportJobState_Failed),
		UpdateJobReason("late worker failure")))
	assert.Equal(t, internalpb.ImportJobState_Committing, im.GetJob(context.TODO(), 1).GetState())
	assert.Len(t, saved, 2)
	assert.Equal(t, internalpb.ImportJobState_Committing, saved[1].GetState())
	assert.Equal(t, "late worker failure", saved[1].GetReason())
}

func TestImportMetaAddJob(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil)

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	var job ImportJob = &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          10000,
			CollectionID:   rand.Int63(),
			PartitionIDs:   []int64{rand.Int63()},
			Vchannels:      []string{"ch-1", "ch-2"},
			ReadyVchannels: []string{"ch-1"},
			State:          internalpb.ImportJobState_Pending,
		},
	}
	err = im.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	job = &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          10000,
			CollectionID:   rand.Int63(),
			PartitionIDs:   []int64{rand.Int63()},
			Vchannels:      []string{"ch-1", "ch-2"},
			ReadyVchannels: []string{"ch-2"},
			State:          internalpb.ImportJobState_Pending,
		},
	}
	err = im.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	job = im.GetJob(context.TODO(), 10000)
	assert.NotNil(t, job)
	assert.Equal(t, []string{"ch-1", "ch-2"}, job.GetVchannels())
	assert.Equal(t, []string{"ch-1", "ch-2"}, job.GetReadyVchannels())
}

func TestImportMeta_ImportTask(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil)
	catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.ImportTaskType)).Return(nil)

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	taskProto := &datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		SegmentIDs:   []int64{5, 6},
		NodeID:       7,
		State:        datapb.ImportTaskStateV2_Pending,
	}
	task1 := &Task{}
	task1.Task.Store(taskProto)
	err = im.AddTask(context.TODO(), task1)
	assert.NoError(t, err)
	err = im.AddTask(context.TODO(), task1)
	assert.NoError(t, err)
	res := im.GetTask(context.TODO(), task1.GetTaskID())
	assert.Equal(t, task1, res)

	task2 := task1.Clone()
	task2.(*Task).Task.Load().TaskID = 8
	task2.(*Task).Task.Load().State = datapb.ImportTaskStateV2_Completed
	err = im.AddTask(context.TODO(), task2)
	assert.NoError(t, err)

	tasks := im.GetTaskByJob(context.TODO(), task1.GetJobID())
	assert.Equal(t, 2, len(tasks))
	tasks = im.GetTaskByJob(context.TODO(), task1.GetJobID(), WithStates(datapb.ImportTaskStateV2_Completed))
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, task2.GetTaskID(), tasks[0].GetTaskID())
	assert.Empty(t, im.GetTaskByJob(context.TODO(), 100))
	tasks = im.GetTaskBy(context.TODO(), WithType(ImportTaskType), WithStates(datapb.ImportTaskStateV2_Completed))
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, task2.GetTaskID(), tasks[0].GetTaskID())

	err = im.UpdateTask(context.TODO(), task1.GetTaskID(), UpdateNodeID(9),
		UpdateState(datapb.ImportTaskStateV2_InProgress),
		UpdateFileStats([]*datapb.ImportFileStats{1: {
			FileSize: 100,
		}}))
	assert.NoError(t, err)
	task := im.GetTask(context.TODO(), task1.GetTaskID())
	assert.Equal(t, int64(9), task.GetNodeID())
	assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
	assert.Equal(t, int64(9), task1.GetNodeID())
	assert.Equal(t, datapb.ImportTaskStateV2_InProgress, task1.GetState())

	err = im.UpdateTask(context.TODO(), task1.GetTaskID(), UpdateNodeID(10),
		UpdateState(datapb.ImportTaskStateV2_Completed))
	assert.NoError(t, err)
	assert.Equal(t, int64(10), task1.GetNodeID())
	assert.Equal(t, datapb.ImportTaskStateV2_Completed, task1.GetState())

	err = im.RemoveTask(context.TODO(), task1.GetTaskID())
	assert.NoError(t, err)
	tasks = im.GetTaskBy(context.TODO())
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, 1, len(im.GetTaskByJob(context.TODO(), task1.GetJobID())))
	err = im.RemoveTask(context.TODO(), 10)
	assert.NoError(t, err)
	tasks = im.GetTaskBy(context.TODO())
	assert.Equal(t, 1, len(tasks))
}

func TestImportTasksByJobIndex(t *testing.T) {
	tasks := newImportTasks()
	newTask := func(jobID, taskID int64) ImportTask {
		task := &Task{}
		task.Task.Store(&datapb.ImportTaskV2{JobID: jobID, TaskID: taskID})
		return task
	}

	tasks.add(newTask(10, 1))
	tasks.add(newTask(10, 2))
	tasks.add(newTask(20, 3))
	assert.ElementsMatch(t, []int64{1, 2}, lo.Map(tasks.listTasksByJob(10), func(task ImportTask, _ int) int64 {
		return task.GetTaskID()
	}))
	assert.ElementsMatch(t, []int64{3}, lo.Map(tasks.listTasksByJob(20), func(task ImportTask, _ int) int64 {
		return task.GetTaskID()
	}))

	// Re-adding an existing task ID under a different job keeps both indexes consistent.
	tasks.add(newTask(20, 1))
	assert.ElementsMatch(t, []int64{2}, lo.Map(tasks.listTasksByJob(10), func(task ImportTask, _ int) int64 {
		return task.GetTaskID()
	}))
	assert.ElementsMatch(t, []int64{1, 3}, lo.Map(tasks.listTasksByJob(20), func(task ImportTask, _ int) int64 {
		return task.GetTaskID()
	}))

	tasks.remove(1)
	assert.ElementsMatch(t, []int64{3}, lo.Map(tasks.listTasksByJob(20), func(task ImportTask, _ int) int64 {
		return task.GetTaskID()
	}))
	tasks.remove(3)
	assert.Empty(t, tasks.listTasksByJob(20))
	assert.NotContains(t, tasks.taskIDsByJobID, int64(20))

	// Moving the only task of a job removes the old empty index bucket.
	tasks.add(newTask(30, 4))
	tasks.add(newTask(40, 4))
	assert.Empty(t, tasks.listTasksByJob(30))
	assert.NotContains(t, tasks.taskIDsByJobID, int64(30))
	assert.ElementsMatch(t, []int64{4}, lo.Map(tasks.listTasksByJob(40), func(task ImportTask, _ int) int64 {
		return task.GetTaskID()
	}))
}

func BenchmarkImportTaskLookupByJob(b *testing.B) {
	for _, jobCount := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("jobs_%d", jobCount), func(b *testing.B) {
			tasks := newImportTasks()
			for jobID := range jobCount {
				for taskOffset := range 2 {
					task := &Task{}
					task.Task.Store(&datapb.ImportTaskV2{
						JobID:  int64(jobID),
						TaskID: int64(jobID*2 + taskOffset),
					})
					tasks.add(task)
				}
			}
			targetJobID := int64(jobCount - 1)

			b.Run("full_scan", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					result := filterImportTasks(tasks.listTasks(), func(task ImportTask) bool {
						return task.GetJobID() == targetJobID
					})
					if len(result) != 2 {
						b.Fatalf("expected 2 tasks, got %d", len(result))
					}
				}
			})
			b.Run("job_index", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					result := filterImportTasks(tasks.listTasksByJob(targetJobID))
					if len(result) != 2 {
						b.Fatalf("expected 2 tasks, got %d", len(result))
					}
				}
			})
		})
	}
}

func TestImportMeta_Task_Failed(t *testing.T) {
	mockErr := errors.New("mock err")
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(mockErr)
	catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.ImportTaskType)).Return(mockErr)

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)
	im.(*Meta).Catalog = catalog

	taskProto := &datapb.ImportTaskV2{
		JobID:        1,
		TaskID:       2,
		CollectionID: 3,
		SegmentIDs:   []int64{5, 6},
		NodeID:       7,
		State:        datapb.ImportTaskStateV2_Pending,
	}
	task := &Task{}
	task.Task.Store(taskProto)

	err = im.AddTask(context.TODO(), task)
	assert.Error(t, err)
	im.(*Meta).tasks.add(task)
	err = im.UpdateTask(context.TODO(), task.GetTaskID(), UpdateNodeID(9))
	assert.Error(t, err)
	err = im.RemoveTask(context.TODO(), task.GetTaskID())
	assert.Error(t, err)
}

func TestTaskStatsJSON(t *testing.T) {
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

	statsJSON := im.TaskStatsJSON(context.TODO())
	assert.Equal(t, "[]", statsJSON)

	taskProto := &datapb.ImportTaskV2{
		TaskID: 1,
	}
	task1 := &Task{}
	task1.Task.Store(taskProto)
	err = im.AddTask(context.TODO(), task1)
	assert.NoError(t, err)

	taskProto.TaskID = 2
	task2 := &Task{}
	task2.Task.Store(taskProto)
	err = im.AddTask(context.TODO(), task2)
	assert.NoError(t, err)

	err = im.UpdateTask(context.TODO(), 1, UpdateState(datapb.ImportTaskStateV2_Completed))
	assert.NoError(t, err)

	statsJSON = im.TaskStatsJSON(context.TODO())
	var tasks []*metricsinfo.ImportTask
	err = json.Unmarshal([]byte(statsJSON), &tasks)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(tasks))

	taskMeta := im.(*Meta).tasks
	taskMeta.remove(1)
	assert.Nil(t, taskMeta.get(1))
	assert.NotNil(t, taskMeta.get(2))
	assert.Equal(t, 2, len(taskMeta.listTaskStats()))
}

func TestHandleCommitVchannel(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	jobID := int64(100)
	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:     jobID,
			State:     internalpb.ImportJobState_Committing,
			Vchannels: []string{"ch1", "ch2"},
		},
	}
	err = im.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	callCount := 0
	cb := func() error { callCount++; return nil }

	// First commit of ch1 — should succeed and persist
	err = im.HandleCommitVchannel(context.TODO(), jobID, "ch1", cb)
	assert.NoError(t, err)
	assert.Equal(t, 1, callCount)
	assert.Contains(t, im.GetJob(context.TODO(), jobID).GetCommittedVchannels(), "ch1")

	// Idempotent second commit of ch1 — callback should NOT fire again
	err = im.HandleCommitVchannel(context.TODO(), jobID, "ch1", cb)
	assert.NoError(t, err)
	assert.Equal(t, 1, callCount) // still 1, not 2

	// Unknown job returns error
	err = im.HandleCommitVchannel(context.TODO(), int64(9999), "ch1", cb)
	assert.Error(t, err)
	assert.Equal(t, 1, callCount) // callback not called for missing job
}

func TestHandleCommitVchannel_BeforeUncommitted_RetryWithoutMutation(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	const jobID int64 = 102
	err = im.AddJob(context.TODO(), &Job{
		ImportJob: &datapb.ImportJob{
			JobID:     jobID,
			State:     internalpb.ImportJobState_Importing,
			Vchannels: []string{"ch1"},
		},
	})
	assert.NoError(t, err)

	callCount := 0
	err = im.HandleCommitVchannel(context.TODO(), jobID, "ch1", func() error {
		callCount++
		return nil
	})

	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrImportSysFailed))
	assert.Equal(t, 0, callCount)
	updated := im.GetJob(context.TODO(), jobID)
	assert.Equal(t, internalpb.ImportJobState_Importing, updated.GetState())
	assert.NotContains(t, updated.GetCommittedVchannels(), "ch1")
}

func TestHandleCommitVchannel_RetryAfterUncommitted(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	const jobID int64 = 103
	err = im.AddJob(context.TODO(), &Job{
		ImportJob: &datapb.ImportJob{
			JobID:     jobID,
			State:     internalpb.ImportJobState_Importing,
			Vchannels: []string{"ch1"},
		},
	})
	assert.NoError(t, err)

	callCount := 0
	err = im.HandleCommitVchannel(context.TODO(), jobID, "ch1", func() error {
		callCount++
		return nil
	})
	assert.Error(t, err)
	assert.Equal(t, 0, callCount)

	err = im.UpdateJob(context.TODO(), jobID, UpdateJobState(internalpb.ImportJobState_Uncommitted))
	assert.NoError(t, err)

	err = im.HandleCommitVchannel(context.TODO(), jobID, "ch1", func() error {
		callCount++
		return nil
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, callCount)
	updated := im.GetJob(context.TODO(), jobID)
	assert.Equal(t, internalpb.ImportJobState_Committing, updated.GetState())
	assert.Contains(t, updated.GetCommittedVchannels(), "ch1")
}

func TestHandleCommitVchannelTransitionsUncommittedToCommittingBeforeCallback(t *testing.T) {
	jobID := int64(101)
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)

	type savedJob struct {
		state          internalpb.ImportJobState
		committed      []string
		callbackCalled bool
	}
	var (
		recordSaves    bool
		callbackCalled bool
		saves          []savedJob
	)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Run(mocks.RunSaved(func(ctx context.Context, job *datapb.ImportJob) {
		if recordSaves && job.GetJobID() == jobID {
			saves = append(saves, savedJob{
				state:          job.GetState(),
				committed:      append([]string(nil), job.GetCommittedVchannels()...),
				callbackCalled: callbackCalled,
			})
		}
	})).Return(nil).Maybe()

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	job := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:     jobID,
			State:     internalpb.ImportJobState_Uncommitted,
			Vchannels: []string{"ch1"},
		},
	}
	err = im.AddJob(context.TODO(), job)
	assert.NoError(t, err)

	recordSaves = true
	err = im.HandleCommitVchannel(context.TODO(), jobID, "ch1", func() error {
		callbackCalled = true
		return nil
	})
	assert.NoError(t, err)
	if assert.Len(t, saves, 2) {
		assert.Equal(t, internalpb.ImportJobState_Committing, saves[0].state)
		assert.Empty(t, saves[0].committed)
		assert.False(t, saves[0].callbackCalled)
		assert.Equal(t, internalpb.ImportJobState_Committing, saves[1].state)
		assert.Contains(t, saves[1].committed, "ch1")
		assert.True(t, saves[1].callbackCalled)
	}
	updated := im.GetJob(context.TODO(), jobID)
	assert.Equal(t, internalpb.ImportJobState_Committing, updated.GetState())
	assert.Contains(t, updated.GetCommittedVchannels(), "ch1")
}

func TestImportMetaTaskByJobIndex(t *testing.T) {
	catalog := mocks.NewDataCoordCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ReshardTaskType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskV3Type)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.ReshardTaskType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.DropOf(metastore.ImportTaskV3Type)).Return(nil).Maybe()

	im, err := NewImportMeta(context.TODO(), catalog, nil, nil)
	assert.NoError(t, err)

	mkReshard := func(jobID, taskID int64) ImportTask {
		return newReshardTask(&datapb.ReshardTask{JobId: jobID, TaskId: taskID}, im.(*Meta), nil, nil)
	}
	mkV3 := func(jobID, taskID int64) ImportTask {
		return NewImportTaskV3(&datapb.ImportTaskV3{JobId: jobID, TaskId: taskID}, im.(*Meta), nil, nil)
	}
	for _, task := range []ImportTask{mkReshard(1, 10), mkV3(1, 11), mkReshard(2, 20)} {
		assert.NoError(t, im.AddTask(context.TODO(), task))
	}

	byJob := func(jobID int64) []int64 {
		var ids []int64
		for _, task := range im.GetTaskByJob(context.TODO(), jobID) {
			ids = append(ids, task.GetTaskID())
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		return ids
	}
	assert.Equal(t, []int64{10, 11}, byJob(1))
	assert.Equal(t, []int64{20}, byJob(2))
	// Combined job + type filter stays correct on the indexed path.
	assert.Equal(t, int64(11), im.GetTaskByJob(context.TODO(), 1, WithType(ImportTaskV3Type))[0].GetTaskID())
	// No job filter still returns everything.
	assert.Len(t, im.GetTaskBy(context.TODO()), 3)

	// Removal keeps the per-job index consistent.
	assert.NoError(t, im.RemoveTask(context.TODO(), 11))
	assert.Equal(t, []int64{10}, byJob(1))
	assert.NoError(t, im.RemoveTask(context.TODO(), 20))
	assert.Equal(t, []int64(nil), byJob(2))
	assert.Len(t, im.GetTaskBy(context.TODO()), 1)
}

func TestImportMetaExternalCredentialsLifecycle(t *testing.T) {
	for _, terminal := range []internalpb.ImportJobState{internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed} {
		t.Run(terminal.String(), func(t *testing.T) {
			ctx := context.Background()
			assertOptionsEqual := func(want, got []*commonpb.KeyValuePair) {
				t.Helper()
				require.Len(t, got, len(want))
				for i := range want {
					require.True(t, proto.Equal(want[i], got[i]), "option %d differs", i)
				}
			}
			catalog := mocks.NewDataCoordCatalog(t)
			catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
			catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
			catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
			catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
			catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
			catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
			var saved *datapb.ImportJob
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).RunAndReturn(mocks.OnSaved(func(_ context.Context, job *datapb.ImportJob) error {
				saved = proto.Clone(job).(*datapb.ImportJob)
				return nil
			}))
			meta, err := NewImportMeta(ctx, catalog, nil, nil)
			require.NoError(t, err)
			options := []*commonpb.KeyValuePair{
				{Key: importutilv2.StorageEndpoint, Value: "source.example.com"},
				{Key: importutilv2.StorageBucket, Value: "source-bucket"},
				{Key: importutilv2.StorageAccessKeyID, Value: "SOURCE_ACCESS_SENTINEL"},
				{Key: importutilv2.StorageSecretAccessKey, Value: "SOURCE_SECRET_SENTINEL"},
				{Key: "STORAGE.futurePassword", Value: "FUTURE_SECRET_SENTINEL"},
				{Key: "timeout", Value: "1h"},
			}
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 100, State: internalpb.ImportJobState_Pending, Options: options}}
			require.NoError(t, meta.AddJob(ctx, job))
			require.NoError(t, meta.UpdateJob(ctx, 100, UpdateJobState(internalpb.ImportJobState_Importing)))
			// Active jobs need credentials for recovery. Compare protobuf values,
			// not the lazy internal message metadata populated by proto.Clone.
			assertOptionsEqual(options, saved.GetOptions())
			active := meta.GetJob(ctx, 100)
			require.NoError(t, meta.UpdateJob(ctx, 100, UpdateJobState(terminal)))
			assertOptionsEqual([]*commonpb.KeyValuePair{
				{Key: importutilv2.StorageEndpoint, Value: "source.example.com"},
				{Key: importutilv2.StorageBucket, Value: "source-bucket"},
				{Key: "timeout", Value: "1h"},
			}, saved.GetOptions())
			assertOptionsEqual(saved.GetOptions(), meta.GetJob(ctx, 100).GetOptions())
			require.NotContains(t, saved.String(), "SENTINEL")
			require.True(t, importutilv2.HasSourceStorageOptions(saved.GetOptions()))
			_, parseErr := importutilv2.GetSourceStorageConfig(saved.GetOptions())
			require.ErrorIs(t, parseErr, merr.ErrParameterInvalid)
			// Do not mutate the options still held by an in-flight task.
			assertOptionsEqual(options, active.GetOptions())
		})
	}
}
