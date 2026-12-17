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
	"encoding/base64"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

type writerContextCipher struct {
	hook.Cipher
	key []byte
}

func (c *writerContextCipher) GetUnsafeKey(int64, int64) []byte { return c.key }

type backupContextCipher struct {
	writerContextCipher
	artifacts []string
	targets   [][2]int64
	sourceErr error
}

func (c *backupContextCipher) GetUnsafeKey(ezID, collectionID int64) []byte {
	c.targets = append(c.targets, [2]int64{ezID, collectionID})
	return c.key
}

func (c *backupContextCipher) Init(map[string]string) error { return errors.New("legacy import init") }

func (c *backupContextCipher) ResolveImportEZ(artifact string) (int64, []byte, error) {
	c.artifacts = append(c.artifacts, artifact)
	return 17, []byte("historical"), c.sourceErr
}

const backupArtifact = "eyJlel9pZCI6MTd9" // base64 of {"ez_id":17}

func setTestCipher(t *testing.T, c hook.Cipher) {
	t.Helper()
	paramtable.Init()
	t.Cleanup(hookutil.SetTestCipher(c))
}

func backupContextOptions() []*commonpb.KeyValuePair {
	return []*commonpb.KeyValuePair{
		{Key: importutilv2.BackupFlag, Value: "true"},
		{Key: importutilv2.StorageVersion, Value: "2"},
		{Key: importutilv2.EZK, Value: backupArtifact},
	}
}

func newWriterContextImportMeta(t *testing.T, job *datapb.ImportJob) ImportMeta {
	t.Helper()
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()
	im, err := NewImportMeta(context.Background(), catalog, allocator.NewMockAllocator(t), nil)
	require.NoError(t, err)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskV3Type)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ReshardTaskType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskV3Type)).Return(nil).Maybe()
	require.NoError(t, im.AddJob(context.Background(), &Job{
		ImportJob: job,
		Tr:        timerecord.NewTimeRecorder("import key test"),
	}))
	return im
}

func newPreImportWriterContextTask(t *testing.T, job *datapb.ImportJob) (ImportTask, ImportMeta) {
	t.Helper()
	im := newWriterContextImportMeta(t, job)
	var task ImportTask
	if job.GetVersion() == internalpb.ImportVersion_ImportVersionV3 {
		task = newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: job.GetJobID(), TaskId: 31, CollectionId: job.GetCollectionID(),
			NodeId: meta.NullNodeID, State: datapb.ImportTaskStateV2_Pending,
			FileStats: []*datapb.ImportV3FileStats{{FileId: job.GetFiles()[0].GetId()}},
		}, im)
	} else {
		p := &PreImportTask{ImportMeta: im, Tr: timerecord.NewTimeRecorder("preimport key test"), times: taskcommon.NewTimes()}
		p.Task.Store(&datapb.PreImportTask{
			JobID: job.GetJobID(), TaskID: 31, CollectionID: job.GetCollectionID(),
			NodeID: meta.NullNodeID, State: datapb.ImportTaskStateV2_Pending,
			FileStats: []*datapb.ImportFileStats{{ImportFile: job.GetFiles()[0]}},
		})
		task = p
	}
	require.NoError(t, im.AddTask(context.Background(), task))
	return task, im
}

func newImportWriterContextTask(t *testing.T, job *datapb.ImportJob) (ImportTask, ImportMeta) {
	t.Helper()
	job.State, job.DataTs = internalpb.ImportJobState_Importing, 1000
	im := newWriterContextImportMeta(t, job)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).Return(1000, 2000, nil).Maybe()
	task := &Task{ImportMeta: im, alloc: alloc, Tr: timerecord.NewTimeRecorder("import key test"), times: taskcommon.NewTimes()}
	task.Task.Store(&datapb.ImportTaskV2{
		JobID: job.GetJobID(), TaskID: 32, CollectionID: job.GetCollectionID(),
		NodeID: meta.NullNodeID, State: datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{{ImportFile: job.GetFiles()[0], TotalRows: 1}},
	})
	require.NoError(t, im.AddTask(context.Background(), task))
	return task, im
}

func newV3StageTask(t *testing.T, job *datapb.ImportJob, isImport bool) (ImportTask, ImportMeta, *meta.Meta) {
	t.Helper()
	job.Schema.Fields, job.DataTs, job.Vchannels = retryTestSchema.GetFields(), 1000, []string{"ch0"}
	job.State = internalpb.ImportJobState_Resharding
	if isImport {
		job.State = internalpb.ImportJobState_Importing
	}
	im := newWriterContextImportMeta(t, job)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	var task ImportTask
	if isImport {
		_, err = addImportSegment(context.Background(), mt, 99, job.JobID, 4, job.CollectionID, 1, routing.RouteTarget{LogicalVChannel: "ch0", PhysicalWriteVChannel: "ch0"}, datapb.SegmentLevel_L1, storage.StorageV3, 0)
		require.NoError(t, err)
		task = NewImportTaskV3(&datapb.ImportTaskV3{
			JobId: job.JobID, TaskId: 4, CollectionId: job.CollectionID, PartitionId: 1, Vchannel: "ch0",
			State: datapb.ImportTaskStateV2_Pending, RunId: 1, SegmentId: 100, OldSegmentIds: []int64{99}, Rows: 1,
			LogRange:  &datapb.IDRange{Begin: 1, End: 100},
			Fragments: []*importv3pb.FragmentRef{{Path: "frag-0.parquet", Rows: 1}},
		}, im, mt, nil)
	} else {
		task = newReshardTask(&datapb.ReshardTask{
			JobId: job.JobID, TaskId: 4, CollectionId: job.CollectionID,
			State: datapb.ImportTaskStateV2_Pending, RunId: 1, FileIds: []int64{41},
		}, im, mt, nil)
	}
	require.NoError(t, im.AddTask(context.Background(), task))
	return task, im, mt
}

func preImportWriterContextJob(version internalpb.ImportVersion) *datapb.ImportJob {
	return &datapb.ImportJob{
		JobID: 11, CollectionID: 23, Version: version, State: internalpb.ImportJobState_PreImporting,
		Schema: &schemapb.CollectionSchema{Properties: []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: "17"},
		}},
		Files: []*internalpb.ImportFile{{Id: 41, Paths: []string{"input.parquet"}}},
	}
}

func requireImportKeysets(t *testing.T, want, got []*commonpb.KeyValuePair) {
	t.Helper()
	require.Len(t, got, len(want))
	for i, entry := range want {
		require.Equal(t, entry.GetKey(), got[i].GetKey())
		require.Equal(t, entry.GetValue(), got[i].GetValue())
	}
}

func requireStageFailed(t *testing.T, version internalpb.ImportVersion, task ImportTask, im ImportMeta, jobID int64, substr string) {
	t.Helper()
	if version == internalpb.ImportVersion_ImportVersionV3 {
		require.Equal(t, datapb.ImportTaskStateV2_Failed, task.GetState())
		require.Contains(t, task.GetReason(), substr)
		return
	}
	got := im.GetJob(context.Background(), jobID)
	require.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
	require.Contains(t, got.GetReason(), substr)
}

func TestPreImportWriterContext(t *testing.T) {
	key := []byte("\x00\xff0123456789abcdef0123456789abcd")
	for _, version := range []internalpb.ImportVersion{internalpb.ImportVersion_ImportVersionV2, internalpb.ImportVersion_ImportVersionV3} {
		t.Run(version.String(), func(t *testing.T) {
			rpc := "CreatePreImport"
			if version == internalpb.ImportVersion_ImportVersionV3 {
				rpc = "CreatePreImportV3"
			}
			for _, tc := range []struct {
				name        string
				cipher      hook.Cipher
				expectRetry bool
			}{
				{name: "empty key retries", cipher: &writerContextCipher{}, expectRetry: true},
				{name: "missing plugin retries", expectRetry: true},
				{name: "available key", cipher: &writerContextCipher{key: key}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					setTestCipher(t, tc.cipher)
					job := preImportWriterContextJob(version)
					task, im := newPreImportWriterContextTask(t, job)
					cluster := session.NewMockCluster(t)
					if tc.expectRetry {
						for attempt := int64(1); attempt <= 3; attempt++ {
							task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
							require.Equal(t, internalpb.ImportJobState_PreImporting, im.GetJob(context.Background(), job.GetJobID()).GetState())
							require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
							require.Equal(t, int64(meta.NullNodeID), task.GetNodeID())
							require.Equal(t, attempt, task.GetTaskVersion())
						}
						cluster.AssertNotCalled(t, rpc, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
						return
					}
					cluster.On(rpc, int64(42), mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
						req := args.Get(1).(*datapb.PreImportRequest)
						require.Equal(t, task.GetTaskID(), req.GetTaskID())
						require.Equal(t, job.GetFiles(), req.GetImportFiles())
						requireImportKeysets(t, []*commonpb.KeyValuePair{
							{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:" + base64.StdEncoding.EncodeToString(key)},
						}, req.GetPluginContext())
					}).Return(nil).Once()
					task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
					require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
					require.Equal(t, int64(42), task.GetNodeID())
				})
			}
		})
	}
}

func TestImportPluginContextDispatch(t *testing.T) {
	stages := []struct {
		name, rpc                          string
		version                            internalpb.ImportVersion
		jobState                           internalpb.ImportJobState
		tracksRetryVersion, resolvesSource bool
		newTask                            func(*testing.T, *datapb.ImportJob) (ImportTask, ImportMeta, *meta.Meta)
	}{
		{"PreImport", "CreatePreImport", internalpb.ImportVersion_ImportVersionV2, internalpb.ImportJobState_PreImporting, true, true, func(t *testing.T, j *datapb.ImportJob) (ImportTask, ImportMeta, *meta.Meta) {
			task, im := newPreImportWriterContextTask(t, j)
			return task, im, nil
		}},
		{"Import", "CreateImport", internalpb.ImportVersion_ImportVersionV2, internalpb.ImportJobState_Importing, true, true, func(t *testing.T, j *datapb.ImportJob) (ImportTask, ImportMeta, *meta.Meta) {
			task, im := newImportWriterContextTask(t, j)
			return task, im, nil
		}},
		{"PreImportV3", "CreatePreImportV3", internalpb.ImportVersion_ImportVersionV3, internalpb.ImportJobState_PreImporting, true, true, func(t *testing.T, j *datapb.ImportJob) (ImportTask, ImportMeta, *meta.Meta) {
			task, im := newPreImportWriterContextTask(t, j)
			return task, im, nil
		}},
		{"Reshard", "CreateReshard", internalpb.ImportVersion_ImportVersionV3, internalpb.ImportJobState_Resharding, false, true, func(t *testing.T, j *datapb.ImportJob) (ImportTask, ImportMeta, *meta.Meta) {
			return newV3StageTask(t, j, false)
		}},
		{"ImportV3", "CreateImportV3", internalpb.ImportVersion_ImportVersionV3, internalpb.ImportJobState_Importing, false, false, func(t *testing.T, j *datapb.ImportJob) (ImportTask, ImportMeta, *meta.Meta) {
			return newV3StageTask(t, j, true)
		}},
	}

	for _, stage := range stages {
		t.Run(stage.name, func(t *testing.T) {
			t.Run("retryable", func(t *testing.T) {
				job := preImportWriterContextJob(stage.version)
				job.Options = backupContextOptions()
				cipher := &backupContextCipher{sourceErr: errors.New("must not resolve source")}
				if stage.resolvesSource {
					cipher.key, cipher.sourceErr = []byte("ordinary"), merr.ErrServiceUnavailable
				}
				setTestCipher(t, cipher)
				task, im, _ := stage.newTask(t, job)
				initVersion := task.GetTaskVersion()
				cluster := session.NewMockCluster(t)
				for attempt := int64(1); attempt <= 2; attempt++ {
					task.CreateTaskOnWorker(41, cluster, task.GetTaskResource())
					require.Equal(t, stage.jobState, im.GetJob(context.Background(), job.GetJobID()).GetState())
					require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
					wantVersion := initVersion
					if stage.tracksRetryVersion {
						wantVersion += attempt
					}
					require.Equal(t, wantVersion, task.GetTaskVersion())
				}
				cluster.AssertNotCalled(t, stage.rpc, int64(41), mock.Anything, mock.Anything, mock.Anything)
				cipher.sourceErr, cipher.key = nil, []byte("ordinary")
				cluster.On(stage.rpc, int64(42), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
				task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
				require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
			})

			t.Run("non-retryable", func(t *testing.T) {
				job := preImportWriterContextJob(stage.version)
				job.Options = backupContextOptions()
				job.Schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "bad"}}
				cipher := &backupContextCipher{writerContextCipher: writerContextCipher{key: []byte("ordinary")}}
				if !stage.resolvesSource {
					cipher.sourceErr = errors.New("must not resolve source")
				}
				setTestCipher(t, cipher)
				task, im, mt := stage.newTask(t, job)
				initVersion := task.GetTaskVersion()
				cluster := session.NewMockCluster(t)
				task.CreateTaskOnWorker(41, cluster, task.GetTaskResource())
				requireStageFailed(t, stage.version, task, im, job.GetJobID(), "invalid target")
				require.Equal(t, initVersion, task.GetTaskVersion())
				if !stage.resolvesSource && mt != nil {
					require.Nil(t, mt.GetSegment(context.Background(), 100))
					require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(context.Background(), 99).GetState())
				}
				cluster.AssertNotCalled(t, stage.rpc, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			})

			if stage.resolvesSource && stage.tracksRetryVersion {
				t.Run("resolves_source_on_each_dispatch", func(t *testing.T) {
					job := preImportWriterContextJob(stage.version)
					job.Options = backupContextOptions()
					cipher := &backupContextCipher{writerContextCipher: writerContextCipher{key: []byte("ordinary")}}
					setTestCipher(t, cipher)
					task, im, _ := stage.newTask(t, job)
					cluster := session.NewMockCluster(t)
					cluster.On(stage.rpc, int64(41), mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
						req := args.Get(1).(interface {
							GetPluginContext() []*commonpb.KeyValuePair
						})
						requireImportKeysets(t, []*commonpb.KeyValuePair{
							{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:aGlzdG9yaWNhbA=="},
							{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:b3JkaW5hcnk="},
						}, req.GetPluginContext())
					}).Return(merr.ErrServiceUnavailable).Once()
					task.CreateTaskOnWorker(41, cluster, task.GetTaskResource())
					require.Equal(t, int64(1), task.GetTaskVersion())
					cipher.sourceErr = errors.New("source KMS denied Decrypt")
					task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
					requireStageFailed(t, stage.version, task, im, job.GetJobID(), "source KMS denied Decrypt")
					require.Equal(t, int64(1), task.GetTaskVersion())
					require.Len(t, cipher.artifacts, 2)
					cluster.AssertNotCalled(t, stage.rpc, int64(42), mock.Anything, mock.Anything, mock.Anything)
				})
			}
		})
	}
}

func TestV3PluginContextErrorsLeaveMetaUntouched(t *testing.T) {
	for _, tc := range []struct {
		name          string
		isImport      bool
		rpc           string
		jobState      internalpb.ImportJobState
		sourceErr     error
		wantArtifacts int
		wantTargets   [][2]int64
	}{
		{"reshard", false, "CreateReshard", internalpb.ImportJobState_Resharding, merr.ErrServiceUnavailable, 1, nil},
		{"import_v3_target_only_before_segment_mutation", true, "CreateImportV3", internalpb.ImportJobState_Importing, errors.New("must not resolve source"), 0, [][2]int64{{17, 23}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := preImportWriterContextJob(internalpb.ImportVersion_ImportVersionV3)
			job.Options = backupContextOptions()
			task, im, mt := newV3StageTask(t, job, tc.isImport)
			cipher := &backupContextCipher{sourceErr: tc.sourceErr}
			setTestCipher(t, cipher)
			cluster := session.NewMockCluster(t)
			task.CreateTaskOnWorker(1, cluster, task.GetTaskResource())
			require.Equal(t, tc.jobState, im.GetJob(context.Background(), job.JobID).GetState())
			require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
			require.Len(t, cipher.artifacts, tc.wantArtifacts)
			require.Equal(t, tc.wantTargets, cipher.targets)
			if tc.isImport {
				require.Nil(t, mt.GetSegment(context.Background(), 100))
				require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(context.Background(), 99).GetState())
			}
			cluster.AssertNotCalled(t, tc.rpc, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestAssembleImportRequestSkipsAllocOnPluginContextError(t *testing.T) {
	job := preImportWriterContextJob(internalpb.ImportVersion_ImportVersionV2)
	job.State, job.DataTs = internalpb.ImportJobState_Importing, 0
	im := newWriterContextImportMeta(t, job)
	alloc := allocator.NewMockAllocator(t)
	task := &Task{ImportMeta: im, alloc: alloc, Tr: timerecord.NewTimeRecorder("import key test"), times: taskcommon.NewTimes()}
	task.Task.Store(&datapb.ImportTaskV2{
		JobID: job.GetJobID(), TaskID: 32, CollectionID: job.GetCollectionID(),
		NodeID: meta.NullNodeID, State: datapb.ImportTaskStateV2_Pending,
		FileStats: []*datapb.ImportFileStats{{ImportFile: job.GetFiles()[0], TotalRows: 1}},
	})
	setTestCipher(t, &writerContextCipher{})
	req, err := AssembleImportRequest(task, im.GetJob(context.Background(), job.GetJobID()), nil, alloc)
	require.Nil(t, req)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	alloc.AssertNotCalled(t, "AllocTimestamp", mock.Anything)
	alloc.AssertNotCalled(t, "AllocN", mock.Anything)
}

func TestImportAllocErrorsFailFast(t *testing.T) {
	for _, operation := range []string{"AllocTimestamp", "AllocN"} {
		t.Run(operation, func(t *testing.T) {
			for _, allocErr := range []error{
				merr.WrapErrServiceInternalMsg("allocator invariant failed"),
				merr.WrapErrParameterInvalidMsg("invalid allocation count"),
				merr.Wrap(merr.ErrImportSysFailed, "allocation failed"),
			} {
				t.Run(allocErr.Error(), func(t *testing.T) {
					setTestCipher(t, &writerContextCipher{key: []byte("ordinary")})
					job := preImportWriterContextJob(internalpb.ImportVersion_ImportVersionV2)
					job.State, job.DataTs = internalpb.ImportJobState_Importing, 1000
					if operation == "AllocTimestamp" {
						job.DataTs = 0
					}
					im := newWriterContextImportMeta(t, job)
					alloc := allocator.NewMockAllocator(t)
					if operation == "AllocTimestamp" {
						alloc.EXPECT().AllocTimestamp(mock.Anything).Return(uint64(0), allocErr).Once()
					} else {
						alloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), allocErr).Once()
					}
					task := &Task{ImportMeta: im, alloc: alloc, Tr: timerecord.NewTimeRecorder("import allocation test"), times: taskcommon.NewTimes()}
					task.Task.Store(&datapb.ImportTaskV2{
						JobID: job.GetJobID(), TaskID: 32, CollectionID: job.GetCollectionID(),
						NodeID: meta.NullNodeID, State: datapb.ImportTaskStateV2_Pending,
						FileStats: []*datapb.ImportFileStats{{ImportFile: job.GetFiles()[0], TotalRows: 1}},
					})
					require.NoError(t, im.AddTask(context.Background(), task))
					cluster := session.NewMockCluster(t)
					task.CreateTaskOnWorker(41, cluster, task.GetTaskResource())
					requireStageFailed(t, job.GetVersion(), task, im, job.GetJobID(), allocErr.Error())
					require.Equal(t, int64(0), task.GetTaskVersion())

					// A later scheduler tick must not allocate again or dispatch the failed job.
					task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
					require.Equal(t, int64(0), task.GetTaskVersion())
					require.Equal(t, int64(meta.NullNodeID), task.GetNodeID())
					cluster.AssertNotCalled(t, "CreateImport", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
				})
			}
		})
	}
}

func TestBackupImportPluginContexts(t *testing.T) {
	source := &commonpb.KeyValuePair{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:aGlzdG9yaWNhbA=="}
	target := &commonpb.KeyValuePair{Key: hookutil.CipherConfigUnsafeEZK, Value: "17:b3JkaW5hcnk="}
	for _, stage := range []struct {
		rpc     string
		newTask func(*testing.T, *datapb.ImportJob) (ImportTask, ImportMeta)
	}{
		{"CreatePreImport", newPreImportWriterContextTask},
		{"CreateImport", newImportWriterContextTask},
	} {
		t.Run(stage.rpc, func(t *testing.T) {
			for _, tc := range []struct {
				name           string
				source, target bool
				want           []*commonpb.KeyValuePair
			}{
				{"plaintext", false, false, nil},
				{"source only", true, false, []*commonpb.KeyValuePair{source}},
				{"target only", false, true, []*commonpb.KeyValuePair{target}},
				{"same EZ different keysets", true, true, []*commonpb.KeyValuePair{source, target}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					job := preImportWriterContextJob(internalpb.ImportVersion_ImportVersionV2)
					job.Options = []*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}, {Key: importutilv2.StorageVersion, Value: "2"}}
					if tc.source {
						job.Options = append(job.Options, &commonpb.KeyValuePair{Key: importutilv2.EZK, Value: backupArtifact})
					}
					if !tc.target {
						job.Schema.Properties = nil
					}
					cipher := &backupContextCipher{writerContextCipher: writerContextCipher{key: []byte("ordinary")}}
					setTestCipher(t, cipher)
					task, _ := stage.newTask(t, job)
					cluster := session.NewMockCluster(t)
					cluster.On(stage.rpc, int64(42), mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
						requireImportKeysets(t, tc.want, args.Get(1).(interface {
							GetPluginContext() []*commonpb.KeyValuePair
						}).GetPluginContext())
					}).Return(nil).Once()
					task.CreateTaskOnWorker(42, cluster, task.GetTaskResource())
					require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
					require.Equal(t, tc.source, len(cipher.artifacts) == 1)
					require.Equal(t, tc.target, len(cipher.targets) == 1)
				})
			}
		})
	}
}
