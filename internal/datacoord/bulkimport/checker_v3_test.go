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
	"fmt"
	"math"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	task2 "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/metastore/model"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/importutilv2/importid"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestImportCheckerV3FailedJobAbortsStagedChange(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, Level: datapb.SegmentLevel_L1,
		IsInvisible: true, IsImporting: true, NumOfRows: 10,
	})))
	require.NoError(t, mt.AddSegmentChangeGroup(ctx, &model.SegmentChangeGroup{
		GroupID: 1001, Source: model.SegmentChangeSourceImportJob, SourceJobID: 8000,
		CollectionID: 10, VChannel: "ch-1", State: model.SegmentChangeStateStaged,
		NewSegmentIDs: []int64{1001}, AwaitCommitFence: true,
	}))
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 8000, Version: internalpb.ImportVersion_ImportVersionV3,
		State: internalpb.ImportJobState_Failed, AutoCommit: true,
		CleanupTs: tsoutil.ComposeTSByTime(time.Now().Add(time.Hour)),
	}}
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: importMeta, cluster: cluster}
	importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(8000), mock.Anything).Return(nil).Once()
	checker.checkJob(job)
	require.Equal(t, model.SegmentChangeStateStaged, mt.GetSegmentChangeGroup(ctx, 10, 1001).State,
		"the state machine must not reclaim a segment before GC has stopped its worker")
	task := newReshardTask(&datapb.ReshardTask{
		JobId: 8000, TaskId: 9000, State: datapb.ImportTaskStateV2_InProgress, NodeId: 5,
	}, importMeta, nil, nil)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(8000)).Return([]ImportTask{task}).Twice()
	cluster.EXPECT().DropReshard(int64(5), mock.Anything).Return(nil).Once()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(9000), mock.Anything).Return(nil).Once()
	checker.CheckGC(job)
	require.Equal(t, model.SegmentChangeStateStaged, mt.GetSegmentChangeGroup(ctx, 10, 1001).State,
		"a bound worker keeps the group alive")
	task.task.Load().NodeId = meta.NullNodeID
	checker.CheckGC(job)
	require.Equal(t, model.SegmentChangeStateAborted, mt.GetSegmentChangeGroup(ctx, 10, 1001).State)
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 1001).GetState())
}

func TestImportCheckerV3FailedJobRetainsCommittedFence(t *testing.T) {
	ctx := t.Context()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, Level: datapb.SegmentLevel_L1,
		IsInvisible: true, IsImporting: true, NumOfRows: 10,
	})))
	require.NoError(t, mt.AddSegmentChangeGroup(ctx, &model.SegmentChangeGroup{
		GroupID: 1001, Source: model.SegmentChangeSourceImportJob, SourceJobID: 8000,
		CollectionID: 10, VChannel: "ch-1", State: model.SegmentChangeStateStaged,
		NewSegmentIDs: []int64{1001}, AwaitCommitFence: true, CommitTS: 100,
	}))
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 8000, Version: internalpb.ImportVersion_ImportVersionV3,
		State: internalpb.ImportJobState_Failed, AutoCommit: true,
	}}
	checker := &importCheckerV3{ctx: ctx, meta: mt, importMeta: NewMockImportMeta(t)}
	checker.CheckGC(job)
	require.Equal(t, model.SegmentChangeStateStaged, mt.GetSegmentChangeGroup(ctx, 10, 1001).State)
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 1001).GetState())
}

func TestImportCheckerV3TimeoutRespectsCommitBroadcastMarker(t *testing.T) {
	checker := &importCheckerV3{ctx: t.Context(), importMeta: NewMockImportMeta(t)}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 8000, Version: internalpb.ImportVersion_ImportVersionV3,
		State:                  internalpb.ImportJobState_Uncommitted,
		TimeoutTs:              tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
		CommitBroadcastStarted: true,
	}}
	checker.TryTimeoutJob(job)
}

func TestCalculateImportV3TaskSlots(t *testing.T) {
	const mib = int64(1024 * 1024)

	fragments := []*importv3pb.FragmentRef{{Rows: 20, LogicalBytes: 60 * mib}, {Rows: 11, LogicalBytes: 40 * mib}}
	decoded := sumDecodedBytes(fragments, (*importv3pb.FragmentRef).GetLogicalBytes)
	require.Equal(t, 100*mib, decoded)
	require.Zero(t, sumDecodedBytes(append(fragments, nil), (*importv3pb.FragmentRef).GetLogicalBytes))
	require.EqualValues(t, math.MaxInt64, decodedImportBytes([]*datapb.ImportFileStats{{TotalMemorySize: math.MaxInt64}, {TotalMemorySize: 1}}))
	require.Equal(t, int64(1), taskresource.MemorySlots(taskresource.ImportV3(decoded, 0).Memory))
	require.Equal(t, int64(1), taskresource.MemorySlots(taskresource.ImportV3(100*mib, 50*mib).Memory))
}

func TestEffectiveImportV3FanIn(t *testing.T) {
	require.Equal(t, 16, getImportV3FanIn(16, 0))
	require.Equal(t, 16, getImportV3FanIn(16, 100))
	require.Equal(t, 5, getImportV3FanIn(16, 5))
	require.Equal(t, 2, getImportV3FanIn(16, 1))
	require.Equal(t, 2, getImportV3FanIn(2, 1))
}

// TestCreateImportV3TaskWritesPendingWithoutSegment pins the new Planning
// contract: the task is persisted directly as Pending (not None), carrying the
// reserved segment id but no segment record. The segment is only created later,
// at dispatch, so a task never owns a segment it does not use.
func TestCreateImportV3TaskWritesPendingWithoutSegment(t *testing.T) {
	ctx := context.Background()
	mt, metaDomains, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(int64(1)).Return(int64(200), int64(201), nil).Once()
	checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: metaDomains.IndexMeta, importMeta: importMeta, alloc: alloc}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2, DataTs: 1, Schema: &schemapb.CollectionSchema{Version: 3}}}

	var task *importTaskV3
	// A single AddTask write; the strict mock fails the test if Planning issues
	// any follow-up UpdateTask (the Pending state is written up front).
	importMeta.EXPECT().AddTask(mock.Anything, mock.Anything).Run(func(_ context.Context, added ImportTask) {
		task = added.(*importTaskV3)
	}).Return(nil).Once()

	err = createImportTaskV3(
		newImportV3JobContext(checker, job),
		&importv3pb.WriterSpec{StorageVersion: 1},
		10, 100,
		importTaskV3Spec{
			channel: "v0", partitionID: 4, segmentTargetBytes: 128 << 20,
			fragments: []*importv3pb.FragmentRef{{Path: "f0", Rows: 1, LogicalBytes: 1024}}, rows: 5,
		},
	)
	require.NoError(t, err)
	require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState())
	p := task.task.Load()
	require.Equal(t, int64(100), p.GetSegmentId())
	require.Equal(t, "v0", p.GetVchannel())
	require.Equal(t, int64(4), p.GetPartitionId())
	require.Len(t, p.GetFragments(), 1)
	require.Equal(t, "f0", p.GetFragments()[0].GetPath())
	require.Equal(t, int64(128<<20), p.GetSegmentTargetBytes())
	require.Equal(t, int64(1), task.GetTaskSlot())
	// Planning creates no segment record.
	require.Nil(t, mt.GetSegment(ctx, 100))
}

func TestCreateReshardTasksKeepsExistingAndAddsMissingSources(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(int64(1)).Return(int64(20), int64(21), nil).Once()
	mt, metaDomains, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	// Sizing must come from the PreImportV3 stats, not the object store: the
	// chunk manager is a strict mock with no expectations, so any Size or
	// WalkWithPrefix call would fail the test.
	mt.ChunkManager = mocks2.NewChunkManager(t)
	checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: metaDomains.IndexMeta, importMeta: importMeta, alloc: alloc}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		State: internalpb.ImportJobState_Pending,
		Files: []*internalpb.ImportFile{{Id: 1, Paths: []string{"existing.json"}}, {Id: 2, Paths: []string{"missing.json"}}},
	}}
	existing := newReshardTask(&datapb.ReshardTask{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress, FileIds: []int64{1},
	}, importMeta, checker.meta, alloc)
	// The preimport stats supply every file's packing size.
	sized := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 1, TaskId: 11, CollectionId: 2, State: datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportV3FileStats{
			{FileId: 1, TotalMemorySize: 4096},
			{FileId: 2, FileSize: 4096},
		},
	}, importMeta)
	// CreateTasks queries the reshard set (for covered sources) and the
	// preimport set (for the packing-size input); probe the filter instead of
	// relying on call order.
	reshardProbe := newReshardTask(&datapb.ReshardTask{}, importMeta, nil, nil)
	preimportProbe := newPreImportTaskV3(&datapb.PreImportTaskV3{}, importMeta)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ int64, filters ...ImportTaskFilter) []ImportTask {
			if len(filters) != 1 {
				return nil
			}
			switch {
			case filters[0](reshardProbe):
				return []ImportTask{existing}
			case filters[0](preimportProbe):
				return []ImportTask{sized}
			}
			return nil
		}).Times(2)
	importMeta.EXPECT().AddTask(mock.Anything, mock.Anything).Run(func(_ context.Context, added ImportTask) {
		p := added.(*reshardTask).task.Load()
		require.Zero(t, p.GetDecodedBytes(), "physical bytes are only a packing hint")
		require.Positive(t, p.GetSegmentTargetBytes())
		require.Equal(t, []int64{2}, p.GetFileIds())
	}).Return(nil).Once()
	importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything).Return(nil).Once()

	require.NoError(t, createReshardTasks(newImportV3JobContext(checker, job)))
}

// TestGroupSourcesSizesFromPreImportV3Stats pins that the BFD packing unit comes
// from the job's PreImportV3 task stats — the decoded total_memory_size when the
// worker measured one, else the physical file_size — and never from an
// object-store stat. The chunk manager is a strict mock with no expectations, so
// any Size/WalkWithPrefix call would fail the test.
func TestGroupSourcesSizesFromPreImportV3Stats(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: ctx, meta: &meta.Meta{ChunkManager: mocks2.NewChunkManager(t)}, importMeta: importMeta}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		Files: []*internalpb.ImportFile{
			{Id: 1, Paths: []string{"a"}},
			{Id: 2, Paths: []string{"b"}},
			{Id: 3, Paths: []string{"c"}},
		},
	}}
	sized := newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Completed,
		FileStats: []*datapb.ImportV3FileStats{
			{FileId: 1, FileSize: 7, TotalMemorySize: 200, DecodedBytes: 200},
			{FileId: 2, FileSize: 50, TotalMemorySize: 0}, // physical fallback
			{FileId: 3, FileSize: 0, TotalMemorySize: 0},  // empty
		},
	}, importMeta)
	preimportProbe := newPreImportTaskV3(&datapb.PreImportTaskV3{}, importMeta)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1), mock.Anything).
		RunAndReturn(func(_ context.Context, _ int64, filters ...ImportTaskFilter) []ImportTask {
			if len(filters) == 1 && filters[0](preimportProbe) {
				return []ImportTask{sized}
			}
			return nil
		}).Once()

	groups, err := groupSources(newImportV3JobContext(checker, job), job.GetFiles())
	require.NoError(t, err)
	// All three fit the default target, so one bin, sorted by the stats' sizes.
	require.Len(t, groups, 1)
	require.Len(t, groups[0], 3)
	require.Equal(t, []int64{200, 0, 0}, []int64{groups[0][0].decoded, groups[0][1].decoded, groups[0][2].decoded})
	require.Equal(t, []int64{200, 50, 0}, []int64{groups[0][0].size, groups[0][1].size, groups[0][2].size})
	require.Equal(t, []int64{1, 2, 3}, []int64{
		groups[0][0].file.GetId(), groups[0][1].file.GetId(), groups[0][2].file.GetId(),
	})
}

// TestPendingHandlerBackupCreatesPreImportV3Tasks pins the backup flow: a backup
// job no longer skips preimport and goes straight to Resharding; its Pending
// handler runs the count-only PreImportV3 stage like every other job.
func TestPendingHandlerBackupCreatesPreImportV3Tasks(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	alloc := allocator.NewMockAllocator(t)
	checker := &importCheckerV3{ctx: ctx, importMeta: importMeta, alloc: alloc}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
	}}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		State:   internalpb.ImportJobState_Pending,
		Options: []*commonpb.KeyValuePair{{Key: importutilv2.BackupFlag, Value: "true"}},
		Files: []*internalpb.ImportFile{
			{Id: 1, Paths: []string{"insert", "delta"}},
			{Id: 2, Paths: []string{"insert2"}},
		},
	}}
	require.False(t, importV3NeedsIDRanges(job), "a backup job needs no ID ranges")

	importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1), mock.Anything).Return(nil).Once()
	alloc.EXPECT().AllocN(int64(1)).Return(int64(20), int64(21), nil).Once()
	var added ImportTask
	importMeta.EXPECT().AddTask(mock.Anything, mock.Anything).Run(func(_ context.Context, t ImportTask) {
		added = t
	}).Return(nil).Once()
	importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything).RunAndReturn(
		func(_ context.Context, _ int64, actions ...UpdateJobAction) error {
			for _, a := range actions {
				a(job)
			}
			return nil
		}).Once()

	require.NoError(t, pendingHandler{}.Handle(newImportV3JobContext(checker, job)))
	require.NotNil(t, added, "the Pending handler must create a PreImportV3 task")
	preimport, ok := added.(*preImportV3Task)
	require.True(t, ok, "expected a preImportV3Task, got %T", added)
	require.Equal(t, PreImportTaskV3Type, preimport.GetType())
	stats := preimport.GetV3FileStats()
	require.Len(t, stats, 2)
	require.Equal(t, []int64{1, 2}, []int64{stats[0].GetFileId(), stats[1].GetFileId()})
	require.Equal(t, internalpb.ImportJobState_PreImporting, job.GetState())
}

func TestBuildReshardTaskPlanDerivesExecutionInput(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		Files: []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.json"}}, {Id: 2, Paths: []string{"b.json"}}},
	}}
	task := &datapb.ReshardTask{JobId: 1, TaskId: 10, CollectionId: 2, FileIds: []int64{2}}
	plan, err := reshardPlan(job, task, getImportV3Config())
	require.NoError(t, err)
	require.Equal(t, int64(2), plan.GetCollectionId())
	require.Len(t, plan.GetFiles(), 1)
	require.Equal(t, int64(2), plan.GetFiles()[0].GetId())
	require.Equal(t, []string{"v0"}, plan.GetVchannels())
	require.Equal(t, []int64{3}, plan.GetPartitionIds())
	require.NotNil(t, plan.GetCollectionSchema())
	require.Greater(t, plan.GetFragmentSize(), int64(0))

	task.FileIds = []int64{9}
	_, err = reshardPlan(job, task, getImportV3Config())
	require.Error(t, err)
}

// fragmentSizeInMB is refreshable but validated only at startup; a hot refresh
// to an invalid value must fail both the plan derivation and task creation with
// a terminal error, so the checker fails the job loudly instead of reaching the
// DataNode as a zero fragment target (which would flush every non-empty bucket
// after every batch) or reserving a bogus slot.
func TestCreateReshardTaskRejectsInvalidFragmentSize(t *testing.T) {
	liveKey := paramtable.Get().DataCoordCfg.ImportFragmentSizeInMB.Key
	defer paramtable.Get().Reset(liveKey)

	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		Files: []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.json"}}},
	}}
	task := &datapb.ReshardTask{JobId: 1, TaskId: 10, CollectionId: 2, FileIds: []int64{1}}
	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: context.Background(), importMeta: importMeta}

	for _, invalid := range []string{"0", "", "not-a-number", "-4"} {
		paramtable.Get().Save(liveKey, invalid)
		_, err := reshardPlan(job, task, getImportV3Config())
		require.Error(t, err, "value=%q", invalid)
		require.Contains(t, err.Error(), "fragmentSizeInMB")

		err = createTask(newImportV3JobContext(checker, job), 10, []reshardSource{{file: &internalpb.ImportFile{Id: 1}, size: 1}})
		require.Error(t, err, "value=%q", invalid)
		require.Contains(t, err.Error(), "fragmentSizeInMB")
		require.True(t, errors.Is(err, merr.ErrImportSysFailed), "value=%q", invalid)
	}
}

func TestCreateImportV3TaskRejectsMissingDataTs(t *testing.T) {
	checker := &importCheckerV3{ctx: context.Background()}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2}}
	err := createImportTaskV3(
		newImportV3JobContext(checker, job),
		&importv3pb.WriterSpec{},
		10, 100,
		importTaskV3Spec{channel: "v0", partitionID: 4},
	)
	require.Error(t, err)
}

func TestReshardTasksAllCompletedStates(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: ctx, importMeta: importMeta}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1}}

	newTask := func(state datapb.ImportTaskStateV2, taskID int64) *reshardTask {
		return newReshardTask(&datapb.ReshardTask{
			JobId: 1, TaskId: taskID, State: state,
		}, importMeta, nil, nil)
	}

	t.Run("failed task terminates the job", func(t *testing.T) {
		importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).
			Return([]ImportTask{newTask(datapb.ImportTaskStateV2_Failed, 10)}).Once()
		completed, err := reshardTasksAllCompleted(newImportV3JobContext(checker, job))
		require.False(t, completed)
		require.Error(t, err)
	})

	t.Run("incomplete task waits without reading manifests", func(t *testing.T) {
		// The status-only check must not touch object storage: no chunkManager
		// is wired into the checker, so any manifest read would nil-panic.
		importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).
			Return([]ImportTask{
				newTask(datapb.ImportTaskStateV2_Completed, 10),
				newTask(datapb.ImportTaskStateV2_InProgress, 11),
			}).Once()
		completed, err := reshardTasksAllCompleted(newImportV3JobContext(checker, job))
		require.False(t, completed)
		require.NoError(t, err)
	})

	t.Run("all completed", func(t *testing.T) {
		importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).
			Return([]ImportTask{
				newTask(datapb.ImportTaskStateV2_Completed, 10),
				newTask(datapb.ImportTaskStateV2_Completed, 11),
			}).Once()
		completed, err := reshardTasksAllCompleted(newImportV3JobContext(checker, job))
		require.True(t, completed)
		require.NoError(t, err)
	})
}

// TestBuildImportV3SegmentPlansPacksDefaultFragmentTarget pins the documented
// premise that one segment plan holds about 8 default-sized fragments: eight
// 128MiB fragments fit a 1GiB target in one plan, and the ninth fragment
// opens a second plan. A single oversized fragment still owns a plan alone.
func TestBuildImportV3SegmentPlansPacksDefaultFragmentTarget(t *testing.T) {
	const mib = int64(1024 * 1024)
	newFragments := func(n int) []importV3PlanningFragment {
		fragments := make([]importV3PlanningFragment, 0, n)
		for i := 0; i < n; i++ {
			fragments = append(fragments, importV3PlanningFragment{
				sourceID: 1, channelIndex: 0, partitionID: 10,
				seq: int64(i), path: fmt.Sprintf("f%d", i), rows: 100, bytes: 128 * mib,
			})
		}
		return fragments
	}
	plans := buildImportV3SegmentPlans(newFragments(8), []string{"v0"}, 1024*mib, 0)
	require.Len(t, plans, 1)
	require.Len(t, plans[0].fragments, 8)

	plans = buildImportV3SegmentPlans(newFragments(9), []string{"v0"}, 1024*mib, 0)
	require.Len(t, plans, 2)
	require.Len(t, plans[0].fragments, 8)
	require.Len(t, plans[1].fragments, 1)

	oversized := []importV3PlanningFragment{
		{sourceID: 1, channelIndex: 0, partitionID: 10, seq: 0, path: "big", rows: 1, bytes: 2 * 1024 * mib},
		{sourceID: 1, channelIndex: 0, partitionID: 10, seq: 1, path: "small", rows: 1, bytes: 128 * mib},
	}
	plans = buildImportV3SegmentPlans(oversized, []string{"v0"}, 1024*mib, 0)
	require.Len(t, plans, 2)
	require.Equal(t, "big", plans[0].fragments[0].GetPath())
	require.Equal(t, 2*1024*mib, plans[0].fragments[0].GetLogicalBytes())
	require.Equal(t, "small", plans[1].fragments[0].GetPath())
}

func TestMissingImportTaskV3Specs(t *testing.T) {
	fragments := []importV3PlanningFragment{
		{sourceID: 1, channelIndex: 0, partitionID: 10, seq: 1, path: "f1", rows: 1, bytes: 4},
		{sourceID: 1, channelIndex: 0, partitionID: 10, seq: 2, path: "f2", rows: 100, bytes: 4},
		{sourceID: 1, channelIndex: 0, partitionID: 10, seq: 3, path: "f3", rows: 100, bytes: 4},
	}
	existing := []*importv3pb.FragmentRef{{Path: "f1", Rows: 1}}
	missing, err := missingImportTaskV3Specs(fragments, existing, []string{"v0"}, 10, 0)
	require.NoError(t, err)
	require.Len(t, missing, 1)
	require.Equal(t, []string{"f2", "f3"}, []string{missing[0].fragments[0].GetPath(), missing[0].fragments[1].GetPath()})
	require.Equal(t, int64(200), missing[0].rows)

	// A ready ref counts even if the row count differs: the match is by path,
	// so the mismatch is reported (as an integrity error naming both counts)
	// rather than silently covering the fragment.
	_, err = missingImportTaskV3Specs(fragments, []*importv3pb.FragmentRef{{Path: "f1", Rows: 999}}, []string{"v0"}, 10, 0)
	require.ErrorContains(t, err, "row count 999 does not match the manifest row count 1")

	// A ref whose path is no longer in the planning input, and two refs for one
	// path, are integrity errors.
	_, err = missingImportTaskV3Specs(fragments, []*importv3pb.FragmentRef{{Path: "gone", Rows: 1}}, []string{"v0"}, 10, 0)
	require.ErrorContains(t, err, "outside current planning input")
	_, err = missingImportTaskV3Specs(fragments, []*importv3pb.FragmentRef{{Path: "f1", Rows: 1}, {Path: "f1", Rows: 1}}, []string{"v0"}, 10, 0)
	require.ErrorContains(t, err, "duplicate fragment")
}

func TestLoadExistingImportV3Fragments(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: ctx, importMeta: importMeta}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Pending,
		SegmentId: 100, Vchannel: "v0", PartitionId: 4,
		Fragments: []*importv3pb.FragmentRef{{Path: "f0", Rows: 5}},
	}, importMeta, nil, nil)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).Return([]ImportTask{task}).Once()

	fragments, err := loadExistingFragments(newImportV3JobContext(checker, job))
	require.NoError(t, err)
	require.Len(t, fragments, 1)
	require.Equal(t, "f0", fragments[0].GetPath())
}

func TestLoadExistingImportV3FragmentsRejectsIncompleteTask(t *testing.T) {
	ctx := context.Background()
	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: ctx, importMeta: importMeta}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Pending, SegmentId: 100,
	}, importMeta, nil, nil)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).Return([]ImportTask{task}).Once()

	_, err := loadExistingFragments(newImportV3JobContext(checker, job))
	require.Error(t, err)
}

func TestValidateImportV3StorageVersion(t *testing.T) {
	textSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, DataType: schemapb.DataType_Text},
	}}
	plainSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	paramtable.Get().Save("common.storage.useLoonFFI", "false")
	defer paramtable.Get().Reset("common.storage.useLoonFFI")
	require.Error(t, validateImportV3StorageVersion(textSchema, importStorageVersion(false)))
	require.NoError(t, validateImportV3StorageVersion(plainSchema, importStorageVersion(false)))
	paramtable.Get().Save("common.storage.useLoonFFI", "true")
	require.NoError(t, validateImportV3StorageVersion(textSchema, importStorageVersion(false)))
}

func TestBuildImportV3TaskPlanDerivesExecutionInput(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2, Schema: schema, DataTs: 7}}
	task := &datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, Vchannel: "v0", PartitionId: 4, Rows: 5,
		Fragments: []*importv3pb.FragmentRef{{Path: "f0", Rows: 5}},
	}
	plan, err := importPlan(job, task, getImportV3Config())
	require.NoError(t, err)
	require.Equal(t, int64(4), plan.GetPartitionId())
	require.Equal(t, int64(5), plan.GetRows())
	require.Equal(t, uint64(7), plan.GetDataTs())
	require.Equal(t, int64(2), plan.GetCollectionId())
	require.NotNil(t, plan.GetCollectionSchema())
	require.False(t, plan.GetBackup())

	task.Rows = 0
	_, err = importPlan(job, task, getImportV3Config())
	require.Error(t, err)
}

// TestImportCheckerV3PlanningQuotaFailsJob pins the disk-quota
// exhaustion during Planning, driving the production checkPlanningJob ->
// planImportV3Job -> CheckImportV3DiskQuota path end to end: the job fails immediately
// with the quota reason instead of retrying silently every 2s tick with a
// fixed 40% progress and an empty reason. A transient planning error (here, a
// missing reshard manifest surfacing a raw object-store read error) must
// instead leave the job in Planning for the next tick.
func TestImportCheckerV3PlanningQuotaFailsJob(t *testing.T) {
	ctx := context.Background()
	mt, metaDomains, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}}
	mt.AddCollection(&meta.CollectionInfo{ID: 2, Schema: schema})
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	cm := mt.ChunkManager

	// LogicalBytes feeds CheckImportV3DiskQuota's requestSize; the DiskQuota
	// param is MB-scaled by its formatter, so size the fragment above the
	// configured quota.
	manifest := &importv3pb.ReshardManifest{Fragments: []*importv3pb.FragmentDescriptor{{
		Path: "frag-0-0-0.parquet", Rows: 5, LogicalBytes: 200 << 20, VchannelIndex: 0, PartitionId: 3,
	}}}
	payload, err := proto.Marshal(manifest)
	require.NoError(t, err)
	manifestPath := path.Join(cm.RootPath(), metautil.BuildImportReshardResultPath(1, 10, 2))
	require.NoError(t, cm.Write(ctx, manifestPath, payload))

	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: metaDomains.IndexMeta, importMeta: importMeta}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Planning,
		Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
	}}
	reshard := newReshardTask(&datapb.ReshardTask{
		JobId: 1, TaskId: 10, CollectionId: 2, RunId: 2, State: datapb.ImportTaskStateV2_Completed,
	}, importMeta, mt, nil)
	// loadExistingFragments queries the ImportTaskV3 set (empty here);
	// planImportV3Job then queries the reshard set. Probe the filter instead of
	// relying on call order.
	importTaskV3Probe := NewImportTaskV3(&datapb.ImportTaskV3{}, importMeta, nil, nil)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ int64, filters ...ImportTaskFilter) []ImportTask {
			if len(filters) == 1 && filters[0](importTaskV3Probe) {
				return nil
			}
			return []ImportTask{reshard}
		}).Times(2)
	importMeta.EXPECT().GetJobBy(mock.Anything, mock.Anything).Return(nil).Once()

	paramtable.Get().Save(paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key, "true")
	paramtable.Get().Save(paramtable.Get().QuotaConfig.DiskQuota.Key, "100")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.DiskQuota.Key)
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key)

	importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything, mock.Anything).
		Run(func(_ context.Context, _ int64, actions ...UpdateJobAction) {
			applied := &Job{ImportJob: &datapb.ImportJob{}}
			for _, action := range actions {
				action(applied)
			}
			require.Equal(t, internalpb.ImportJobState_Failed, applied.GetState())
			require.Contains(t, applied.GetReason(), "disk quota exceeded")
		}).Return(nil).Once()

	checker.checkJob(job)

	// Transient half: an unwarmed collection cache makes validateImportV3Schema
	// return ErrServiceNotReady (retriable by design -- datacoord repopulates
	// the cache after a restart). No UpdateJob expectation is registered on
	// this mock, so any fail-the-job call fails the test; the job stays in
	// Planning for the next tick. (A missing manifest object is deliberately
	// NOT used here: it surfaces key-not-found, a permanent error the shared
	// denylist fails fast on.)
	freshMeta, freshMetaDomains, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	freshMeta.ChunkManager = cm
	transientMeta := NewMockImportMeta(t)
	transientChecker := &importCheckerV3{ctx: ctx, meta: freshMeta, indexMeta: freshMetaDomains.IndexMeta, importMeta: transientMeta}
	transientChecker.checkJob(job)
	require.Equal(t, internalpb.ImportJobState_Planning, job.GetState())
}

// newImportV3PlanningTestMeta builds a memory meta with a PK-only collection and
// a local chunk manager, the minimum planImportV3 needs.
func newImportV3PlanningTestMeta(t *testing.T) (*meta.Meta, *index.IndexMeta, storage.ChunkManager, *schemapb.CollectionSchema) {
	t.Helper()
	m, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	m.AddCollection(&meta.CollectionInfo{ID: 2, Schema: schema})
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	m.ChunkManager = cm
	return m, dm.IndexMeta, cm, schema
}

// newPlanImportV3ProbeImportMeta registers the two task-set probes planImportV3
// makes (the ImportTaskV3 set for recovery, the ReshardTask set for manifests).
func newPlanImportV3ProbeImportMeta(t *testing.T, importMeta *MockImportMeta, reshard []ImportTask) {
	t.Helper()
	importTaskProbe := NewImportTaskV3(&datapb.ImportTaskV3{}, importMeta, nil, nil)
	importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1), mock.Anything).
		RunAndReturn(func(_ context.Context, _ int64, filters ...ImportTaskFilter) []ImportTask {
			if len(filters) == 1 && filters[0](importTaskProbe) {
				return nil
			}
			return reshard
		}).Times(2)
}

// TestPlanImportV3CanonicalFragmentOrder drives planImportV3 end to end and pins
// the canonical fragment sort: channel ordinal, then partition, then source,
// then seq — regardless of manifest order.
func TestPlanImportV3CanonicalFragmentOrder(t *testing.T) {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key)

	mt, im, cm, schema := newImportV3PlanningTestMeta(t)
	// Each manifest lists its fragments out of canonical order.
	writeReshardManifest(t, cm, 1, 20, 1, &importv3pb.ReshardManifest{Fragments: []*importv3pb.FragmentDescriptor{
		{Path: "a2", Rows: 1, LogicalBytes: 10, VchannelIndex: 0, PartitionId: 3, Seq: 2},
		{Path: "a1", Rows: 1, LogicalBytes: 10, VchannelIndex: 0, PartitionId: 3, Seq: 1},
	}})
	writeReshardManifest(t, cm, 1, 30, 1, &importv3pb.ReshardManifest{Fragments: []*importv3pb.FragmentDescriptor{
		{Path: "b2", Rows: 1, LogicalBytes: 10, VchannelIndex: 1, PartitionId: 3, Seq: 2},
		{Path: "b1", Rows: 1, LogicalBytes: 10, VchannelIndex: 1, PartitionId: 3, Seq: 1},
	}})

	importMeta := NewMockImportMeta(t)
	checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: im, importMeta: importMeta, alloc: meta.NewMockAllocator(t)}
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Planning, DataTs: 1,
		Schema: schema, Vchannels: []string{"v0", "v1"}, PartitionIDs: []int64{3},
	}}
	// The reshard set is returned out of task order too, so the sort — not the
	// query order — must decide the layout.
	reshard30 := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 30, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
	reshard20 := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 20, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
	newPlanImportV3ProbeImportMeta(t, importMeta, []ImportTask{reshard30, reshard20})

	var paths []string
	importMeta.EXPECT().AddTask(mock.Anything, mock.Anything).Run(func(_ context.Context, added ImportTask) {
		for _, f := range added.(*importTaskV3).task.Load().GetFragments() {
			paths = append(paths, f.GetPath())
		}
	}).Return(nil).Times(2)
	importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything, mock.Anything).
		Run(func(_ context.Context, _ int64, actions ...UpdateJobAction) {
			require.Equal(t, internalpb.ImportJobState_Importing, applyJobActions(actions...).GetState())
		}).Return(nil).Once()

	require.NoError(t, planImportV3(newImportV3JobContext(checker, job)))
	require.Equal(t, []string{"a1", "a2", "b1", "b2"}, paths)
}

// TestPlanImportV3EmptyReshardManifests verifies that reshard tasks with zero
// fragments (e.g. a backup segment whose rows were all deleted) succeed both
// when all tasks are empty (completing the job directly) and when mixed with
// non-empty tasks (planning only the non-empty fragments).
func TestPlanImportV3EmptyReshardManifests(t *testing.T) {
	ctx := context.Background()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key, "false")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.DiskProtectionEnabled.Key)

	t.Run("all reshard manifests empty finishes job", func(t *testing.T) {
		mt, im, cm, schema := newImportV3PlanningTestMeta(t)
		// Mix a new non-empty-payload empty manifest (run_id set) and a legacy 0-byte manifest.
		writeReshardManifest(t, cm, 1, 20, 1, &importv3pb.ReshardManifest{RunId: 1})
		require.NoError(t, cm.Write(ctx, path.Join(cm.RootPath(), metautil.BuildImportReshardResultPath(1, 30, 1)), []byte{}))

		importMeta := NewMockImportMeta(t)
		checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: im, importMeta: importMeta, alloc: meta.NewMockAllocator(t)}
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Planning, DataTs: 1, AutoCommit: true,
			Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		}}
		reshard20 := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 20, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
		reshard30 := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 30, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
		newPlanImportV3ProbeImportMeta(t, importMeta, []ImportTask{reshard20, reshard30})

		importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything, mock.Anything).
			Run(func(_ context.Context, _ int64, actions ...UpdateJobAction) {
				require.Equal(t, internalpb.ImportJobState_Completed, applyJobActions(actions...).GetState())
			}).Return(nil).Once()

		require.NoError(t, planImportV3(newImportV3JobContext(checker, job)))
	})

	t.Run("empty reshard manifest mixed with non-empty plans remaining fragments", func(t *testing.T) {
		mt, im, cm, schema := newImportV3PlanningTestMeta(t)
		writeReshardManifest(t, cm, 1, 20, 1, &importv3pb.ReshardManifest{RunId: 1})
		writeReshardManifest(t, cm, 1, 30, 1, &importv3pb.ReshardManifest{
			RunId: 1,
			Fragments: []*importv3pb.FragmentDescriptor{
				{Path: "b1", Rows: 4, LogicalBytes: 40, VchannelIndex: 0, PartitionId: 3, Seq: 0},
			},
		})

		importMeta := NewMockImportMeta(t)
		checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: im, importMeta: importMeta, alloc: meta.NewMockAllocator(t)}
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Planning, DataTs: 1,
			Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
		}}
		reshard20 := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 20, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
		reshard30 := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 30, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
		newPlanImportV3ProbeImportMeta(t, importMeta, []ImportTask{reshard20, reshard30})

		var paths []string
		importMeta.EXPECT().AddTask(mock.Anything, mock.Anything).Run(func(_ context.Context, added ImportTask) {
			for _, f := range added.(*importTaskV3).task.Load().GetFragments() {
				paths = append(paths, f.GetPath())
			}
		}).Return(nil).Once()
		importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything, mock.Anything).
			Run(func(_ context.Context, _ int64, actions ...UpdateJobAction) {
				require.Equal(t, internalpb.ImportJobState_Importing, applyJobActions(actions...).GetState())
			}).Return(nil).Once()

		require.NoError(t, planImportV3(newImportV3JobContext(checker, job)))
		require.Equal(t, []string{"b1"}, paths)
	})
}

// TestPlanImportV3RejectsInvalidFragment pins the two ErrDataIntegrity gates a
// manifest fragment must pass: its channel ordinal must index the job's
// vchannels, and its partition must be one of the job's partitions.
func TestPlanImportV3RejectsInvalidFragment(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		frag *importv3pb.FragmentDescriptor
		want string
	}{
		{
			name: "channel ordinal out of range",
			frag: &importv3pb.FragmentDescriptor{Path: "x", Rows: 1, LogicalBytes: 10, VchannelIndex: 5, PartitionId: 3},
			want: "channel ordinal is out of range",
		},
		{
			name: "partition outside the job",
			frag: &importv3pb.FragmentDescriptor{Path: "x", Rows: 1, LogicalBytes: 10, VchannelIndex: 0, PartitionId: 99},
			want: "outside the job",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mt, im, cm, schema := newImportV3PlanningTestMeta(t)
			writeReshardManifest(t, cm, 1, 20, 1, &importv3pb.ReshardManifest{Fragments: []*importv3pb.FragmentDescriptor{tc.frag}})
			importMeta := NewMockImportMeta(t)
			checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: im, importMeta: importMeta, alloc: meta.NewMockAllocator(t)}
			job := &Job{ImportJob: &datapb.ImportJob{
				JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Planning, DataTs: 1,
				Schema: schema, Vchannels: []string{"v0"}, PartitionIDs: []int64{3},
			}}
			reshard := newReshardTask(&datapb.ReshardTask{JobId: 1, TaskId: 20, CollectionId: 2, RunId: 1, State: datapb.ImportTaskStateV2_Completed}, importMeta, mt, nil)
			newPlanImportV3ProbeImportMeta(t, importMeta, []ImportTask{reshard})

			err := planImportV3(newImportV3JobContext(checker, job))
			require.ErrorContains(t, err, tc.want)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
}

// TestGroupSourcesBFDInvariants pins the one-dimensional BFD invariants beyond
// the trivial all-fit case: an oversized file owns its own bin, equal-size files
// keep their job ordinal (deterministic packing), and a set of files larger than
// the bin target spreads across multiple bins.
func TestGroupSourcesBFDInvariants(t *testing.T) {
	const mib = int64(1024 * 1024)
	// With the default 128MiB fragment target, one vchannel and one partition the
	// BFD bin target is 256MiB.
	build := func(t *testing.T, sizes []int64) [][]reshardSource {
		importMeta := NewMockImportMeta(t)
		files := make([]*internalpb.ImportFile, 0, len(sizes))
		stats := make([]*datapb.ImportV3FileStats, 0, len(sizes))
		for i, size := range sizes {
			id := int64(i + 1)
			files = append(files, &internalpb.ImportFile{Id: id})
			stats = append(stats, &datapb.ImportV3FileStats{FileId: id, TotalMemorySize: size})
		}
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID: 1, CollectionID: 2, Vchannels: []string{"v0"}, PartitionIDs: []int64{3}, Files: files,
		}}
		checker := &importCheckerV3{ctx: context.Background(), meta: &meta.Meta{ChunkManager: mocks2.NewChunkManager(t)}, importMeta: importMeta}
		sized := newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Completed, FileStats: stats,
		}, importMeta)
		preimportProbe := newPreImportTaskV3(&datapb.PreImportTaskV3{}, importMeta)
		importMeta.EXPECT().GetTaskByJob(mock.Anything, int64(1), mock.Anything).
			RunAndReturn(func(_ context.Context, _ int64, filters ...ImportTaskFilter) []ImportTask {
				if len(filters) == 1 && filters[0](preimportProbe) {
					return []ImportTask{sized}
				}
				return nil
			}).Once()

		groups, err := groupSources(newImportV3JobContext(checker, job), job.GetFiles())
		require.NoError(t, err)
		return groups
	}

	t.Run("oversized file owns its own bin", func(t *testing.T) {
		groups := build(t, []int64{300 * mib, 100 * mib})
		require.Len(t, groups, 2)
		require.Equal(t, []int64{300 * mib}, []int64{groups[0][0].size})
		require.Equal(t, []int64{100 * mib}, []int64{groups[1][0].size})
	})

	t.Run("equal sizes keep their job ordinal", func(t *testing.T) {
		// file2 is the largest, so the two equal 100MiB files (1 and 3) pack in
		// job-ordinal order into the second bin.
		groups := build(t, []int64{100 * mib, 200 * mib, 100 * mib})
		require.Len(t, groups, 2)
		require.Equal(t, []int64{2}, []int64{groups[0][0].file.GetId()})
		require.Equal(t, []int64{1, 3}, []int64{groups[1][0].file.GetId(), groups[1][1].file.GetId()})
	})

	t.Run("files spread across multiple bins", func(t *testing.T) {
		groups := build(t, []int64{200 * mib, 200 * mib, 100 * mib})
		require.Len(t, groups, 3)
		require.Equal(t, []int64{200 * mib, 200 * mib, 100 * mib},
			[]int64{groups[0][0].size, groups[1][0].size, groups[2][0].size})
		for _, g := range groups {
			require.Len(t, g, 1)
		}
	})
}

// TestIsTerminalImportV3JobErr pins the shared denylist plus disk-quota
// exhaustion: the terminal codes fail the job immediately, while retriable
// errors (service not ready, a bare timeout) are left for the next tick.
func TestIsTerminalImportV3JobErr(t *testing.T) {
	require.True(t, importcommon.IsTerminalImportV3Err(merr.WrapErrDataIntegrityMsg("bad data")))
	require.True(t, importcommon.IsTerminalImportV3Err(merr.WrapErrImportSysFailedMsg("system failure")))
	require.True(t, importcommon.IsTerminalImportV3Err(merr.WrapErrImportFailedMsg("input defect")))
	require.True(t, importcommon.IsTerminalImportV3Err(merr.WrapErrServiceQuotaExceeded("disk quota exceeded")))
	require.False(t, importcommon.IsTerminalImportV3Err(merr.WrapErrServiceNotReadyMsg("collection cache warming")))
	require.False(t, importcommon.IsTerminalImportV3Err(context.DeadlineExceeded))
	require.False(t, importcommon.IsTerminalImportV3Err(nil))
}

// TestImportCheckerV3CheckJobNonPlanningDispatch pins checkJob's shared error
// policy on a non-Planning state: a terminal handler error fails the job with
// its reason, while a retriable error leaves it in place for the next tick.
func TestImportCheckerV3CheckJobNonPlanningDispatch(t *testing.T) {
	ctx := context.Background()

	t.Run("terminal handler error fails the job", func(t *testing.T) {
		mt, metaDomains, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err)
		// The cached collection schema disagrees with the frozen job schema, so
		// importingHandler's validateImportV3Schema returns a terminal error.
		mt.AddCollection(&meta.CollectionInfo{ID: 2, Schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{{FieldID: 1, DataType: schemapb.DataType_Int64}},
		}})
		importMeta := NewMockImportMeta(t)
		checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: metaDomains.IndexMeta, importMeta: importMeta}
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing,
			Schema: newPreimportV3TestSchema(),
		}}
		importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything, mock.Anything).
			Run(func(_ context.Context, _ int64, actions ...UpdateJobAction) {
				applied := applyJobActions(actions...)
				require.Equal(t, internalpb.ImportJobState_Failed, applied.GetState())
				require.Contains(t, applied.GetReason(), "schema projection mismatch")
			}).Return(nil).Once()

		checker.checkJob(job)
	})

	t.Run("transient handler error keeps the job retriable", func(t *testing.T) {
		mt, metaDomains, err := index.NewMemoryMetaWithIndex(t)
		require.NoError(t, err) // no collection cached yet
		importMeta := NewMockImportMeta(t)
		checker := &importCheckerV3{ctx: ctx, meta: mt, indexMeta: metaDomains.IndexMeta, importMeta: importMeta}
		job := &Job{ImportJob: &datapb.ImportJob{
			JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing,
			Schema: newPreimportV3TestSchema(),
		}}
		// No UpdateJob expectation: an unwarmed cache is retriable, not terminal.

		checker.checkJob(job)
		require.Equal(t, internalpb.ImportJobState_Importing, job.GetState())
	})
}

// TestImportV3LogRangeWidth pins the reserved log-ID width per imported segment:
// one manifest plus one log per BM25 output field, and for StorageV2 one packed
// binlog per column group.
func TestImportV3LogRangeWidth(t *testing.T) {
	groups := []*importv3pb.ColumnGroupSpec{{Id: 0}, {Id: 1}}

	v3 := &importv3pb.WriterSpec{StorageVersion: storage.StorageV3, Groups: groups}
	width, err := importV3LogRangeWidth(v3, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), width, "V3 reserves the manifest only")
	width, err = importV3LogRangeWidth(v3, 2)
	require.NoError(t, err)
	require.Equal(t, int64(5), width, "V3 adds the segment stats and Global diff per BM25 field")

	v2 := &importv3pb.WriterSpec{StorageVersion: storage.StorageV2, Groups: groups}
	width, err = importV3LogRangeWidth(v2, 2)
	require.NoError(t, err)
	require.Equal(t, int64(7), width, "V2 adds one packed binlog per column group")
}

// TestBM25OutputFieldCount pins the BM25 output-column count: only BM25
// functions contribute, and each contributes all of its output field ids.
func TestBM25OutputFieldCount(t *testing.T) {
	schema := &schemapb.CollectionSchema{Functions: []*schemapb.FunctionSchema{
		{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{101, 102}},
		{Type: schemapb.FunctionType_MinHash, OutputFieldIds: []int64{200}},
		{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{103}},
	}}
	require.Equal(t, 3, importid.BM25OutputFieldCount(schema))
	require.Equal(t, 0, importid.BM25OutputFieldCount(&schemapb.CollectionSchema{}))
}

func TestImportCheckerV3CheckCollection(t *testing.T) {
	tests := []struct {
		name     string
		coll     *meta.CollectionInfo
		state    internalpb.ImportJobState
		wantFail bool
	}{
		{"created", &meta.CollectionInfo{ID: 2}, internalpb.ImportJobState_Importing, false},
		{"dropping", &meta.CollectionInfo{ID: 2, State: etcdpb.CollectionState_CollectionDropping}, internalpb.ImportJobState_Importing, true},
		{"missing", nil, internalpb.ImportJobState_Importing, true},
		{"missing keeps committing", nil, internalpb.ImportJobState_Committing, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			importMeta := NewMockImportMeta(t)
			m := meta.NewMetaWithCollections()
			if tc.coll != nil {
				m.AddCollection(tc.coll)
			}
			checker := &importCheckerV3{ctx: context.Background(), meta: m, importMeta: importMeta}
			job := &Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 2, State: tc.state}}
			if tc.wantFail {
				importMeta.EXPECT().UpdateJob(mock.Anything, int64(1), mock.Anything, mock.Anything).
					Run(func(_ context.Context, _ int64, actions ...UpdateJobAction) {
						require.Equal(t, internalpb.ImportJobState_Failed, applyJobActions(actions...).GetState())
					}).Return(nil).Once()
			}
			checker.CheckCollection(2, []ImportJob{job})
		})
	}
}

func newTestImportMeta(t *testing.T) ImportMeta {
	t.Helper()
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskV3Type)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ReshardTaskType)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskV3Type)).Return(nil).Maybe()
	im, err := NewImportMeta(context.Background(), catalog, nil, nil)
	require.NoError(t, err)
	return im
}

func newAtomicAllocator(t *testing.T, start int64) *allocator.MockAllocator {
	t.Helper()
	var next atomic.Int64
	next.Store(start)
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		end := next.Add(n)
		return end - n, end, nil
	}).Maybe()
	return alloc
}

func TestImportCheckerV3ParallelExecutionAndNoHeadOfLineBlocking(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)
	alloc := newAtomicAllocator(t, 1000)

	job1Started := make(chan struct{})
	releaseJob1 := make(chan struct{})
	var job1Once sync.Once

	checker := NewImportCheckerV3(ctx, nil, nil, alloc, im, nil, ImportCheckerHooks{
		AssignImportIDRange: func(callCtx context.Context, job ImportJob, fileRows []int64) error {
			if job.GetJobID() == 1 {
				job1Once.Do(func() { close(job1Started) })
				select {
				case <-releaseJob1:
				case <-callCtx.Done():
					return callCtx.Err()
				}
			}
			ranges := make([]*commonpb.IDRange, len(fileRows))
			var cursor int64 = 1
			for i, rows := range fileRows {
				ranges[i] = &commonpb.IDRange{Begin: cursor, End: cursor + rows}
				cursor += rows
			}
			return im.UpdateJob(callCtx, job.GetJobID(), UpdateJobIDRanges(ranges))
		},
	}).(*importCheckerV3)
	checker.workers = 4

	schema := newPreimportV3TestSchema()
	addAssigningJob := func(jobID int64) {
		require.NoError(t, im.AddJob(ctx, &Job{
			ImportJob: &datapb.ImportJob{
				JobID:          jobID,
				CollectionID:   10 + jobID,
				Version:        internalpb.ImportVersion_ImportVersionV3,
				State:          internalpb.ImportJobState_AssigningIDRange,
				Vchannels:      []string{"v0"},
				ReadyVchannels: []string{"v0"},
				PartitionIDs:   []int64{100},
				Schema:         schema,
				Files:          []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.parquet"}}},
			},
		}))
		pt := newPreImportTaskV3(&datapb.PreImportTaskV3{
			JobId:        jobID,
			TaskId:       jobID * 10,
			CollectionId: 10 + jobID,
			State:        datapb.ImportTaskStateV2_Completed,
			FileStats:    []*datapb.ImportV3FileStats{{FileId: 1, TotalRows: 50, TotalMemorySize: 1024}},
		}, im)
		require.NoError(t, im.AddTask(ctx, pt))
	}

	// Add only job 1 before Start so a serial regression cannot pass ~50% of the
	// time by randomly picking job 2 first.
	addAssigningJob(1)

	oldInterval := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldInterval)

	done := make(chan struct{})
	go func() {
		defer close(done)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-done
		checker.wg.Wait()
	}()

	<-job1Started
	addAssigningJob(2)

	// Job 2 must complete AssigningIDRange -> Resharding while job 1 is still
	// parked inside AssignImportIDRange.
	require.Eventually(t, func() bool {
		return im.GetJob(ctx, 2).GetState() == internalpb.ImportJobState_Resharding
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, internalpb.ImportJobState_AssigningIDRange, im.GetJob(ctx, 1).GetState())
	require.Len(t, im.GetTaskByJob(ctx, 2, WithType(ReshardTaskType)), 1)

	close(releaseJob1)
	require.Eventually(t, func() bool {
		return im.GetJob(ctx, 1).GetState() == internalpb.ImportJobState_Resharding
	}, 2*time.Second, 10*time.Millisecond)
}

func TestImportCheckerV3PerJobMutualExclusionAndDirtyCoalescing(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)
	alloc := newAtomicAllocator(t, 2000)

	var activeCount atomic.Int32
	var maxConcurrent atomic.Int32
	var calls atomic.Int32
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once

	checker := NewImportCheckerV3(ctx, nil, nil, alloc, im, nil, ImportCheckerHooks{
		AssignImportIDRange: func(callCtx context.Context, job ImportJob, fileRows []int64) error {
			cur := activeCount.Add(1)
			for {
				prev := maxConcurrent.Load()
				if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer activeCount.Add(-1)

			n := calls.Add(1)
			if n == 1 {
				firstOnce.Do(func() { close(firstEntered) })
				<-releaseFirst
				// Return transient error on first pass so the job stays in AssigningIDRange
				// and the coalesced dirty flag drives a second pass.
				return merr.WrapErrServiceUnavailable("transient")
			}
			ranges := []*commonpb.IDRange{{Begin: 1, End: 1 + fileRows[0]}}
			return im.UpdateJob(callCtx, job.GetJobID(), UpdateJobIDRanges(ranges))
		},
	}).(*importCheckerV3)
	checker.workers = 8

	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1,
			CollectionID:   10,
			Version:        internalpb.ImportVersion_ImportVersionV3,
			State:          internalpb.ImportJobState_AssigningIDRange,
			Vchannels:      []string{"v0"},
			ReadyVchannels: []string{"v0"},
			PartitionIDs:   []int64{100},
			Schema:         newPreimportV3TestSchema(),
			Files:          []*internalpb.ImportFile{{Id: 1, Paths: []string{"a.parquet"}}},
		},
	}))
	require.NoError(t, im.AddTask(ctx, newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId:        1,
		TaskId:       10,
		CollectionId: 10,
		State:        datapb.ImportTaskStateV2_Completed,
		FileStats:    []*datapb.ImportV3FileStats{{FileId: 1, TotalRows: 10, TotalMemorySize: 256}},
	}, im)))

	oldInterval := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldInterval)

	done := make(chan struct{})
	go func() {
		defer close(done)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-done
		checker.wg.Wait()
	}()

	<-firstEntered

	// Burst notifications while job 1 is running: must coalesce into dirty and
	// never execute two workers for job 1 concurrently.
	for range 20 {
		checker.notifyJob(1)
	}
	close(releaseFirst)

	require.Eventually(t, func() bool {
		return im.GetJob(ctx, 1).GetState() == internalpb.ImportJobState_Resharding
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), maxConcurrent.Load(), "same jobID must never run concurrently")
	require.Equal(t, int32(2), calls.Load(), "dirty wakeup must re-run the job once after the first pass")
}

func TestImportCheckerV3EventDrivenEndToEndChaining(t *testing.T) {
	ctx := context.Background()
	mt, indexMeta, cm, schema := newImportV3PlanningTestMeta(t)
	baseMeta := newTestImportMeta(t)
	inspectorMeta := &inspectReadyMeta{
		ImportMeta:  baseMeta,
		initialDone: make(chan struct{}),
	}
	checkerMeta := newSubscribeAwareMeta(baseMeta, 1)
	im := baseMeta
	alloc := newAtomicAllocator(t, 5000)

	// Deduplicate scheduler.Enqueue by taskID just like GlobalScheduler does.
	var seenMu sync.Mutex
	seenTask := make(map[int64]bool)
	enqueuedCh := make(chan ImportTask, 16)
	scheduler := task2.NewMockGlobalScheduler(t)
	scheduler.EXPECT().Enqueue(mock.Anything).Run(func(task task2.Task) {
		it := task.(ImportTask)
		seenMu.Lock()
		first := !seenTask[it.GetTaskID()]
		seenTask[it.GetTaskID()] = true
		seenMu.Unlock()
		if first {
			enqueuedCh <- it
		}
	}).Maybe()

	oldWait := Params.DataCoordCfg.WaitForIndex.SwapTempValue("false")
	defer Params.DataCoordCfg.WaitForIndex.SwapTempValue(oldWait)
	oldCheckInterval := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldCheckInterval)
	oldSchedInterval := Params.DataCoordCfg.ImportScheduleInterval.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportScheduleInterval.SwapTempValue(oldSchedInterval)

	// Run Inspector and importCheckerV3 together with 60s tickers: all progress
	// must be driven by ImportMeta events (Meta -> CheckerV3 -> Meta -> Inspector -> GlobalScheduler).
	inspector := NewImportInspector(ctx, mt, inspectorMeta, scheduler, nil)
	checker := NewImportCheckerV3(ctx, mt, indexMeta, alloc, checkerMeta, nil, ImportCheckerHooks{
		AssignImportIDRange: func(callCtx context.Context, job ImportJob, fileRows []int64) error {
			ranges := make([]*commonpb.IDRange, len(fileRows))
			var cursor int64 = 1
			for i, rows := range fileRows {
				ranges[i] = &commonpb.IDRange{Begin: cursor, End: cursor + rows}
				cursor += rows
			}
			return im.UpdateJob(callCtx, job.GetJobID(), UpdateJobIDRanges(ranges))
		},
		CommitImport: func(callCtx context.Context, job ImportJob) error {
			return im.UpdateJob(callCtx, job.GetJobID(),
				UpdateJobState(internalpb.ImportJobState_Completed),
				UpdateJobCompleteTime(time.Now().Format(time.RFC3339)),
			)
		},
	}).(*importCheckerV3)
	checker.workers = 4

	inspectorDone := make(chan struct{})
	go func() {
		defer close(inspectorDone)
		inspector.Start()
	}()
	defer func() {
		inspector.Close()
		<-inspectorDone
	}()

	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-checkerDone
		checker.wg.Wait()
	}()

	// Wait until Inspector has finished its initial inspect() pass and CheckerV3
	// has subscribed so AddJob cannot race Inspector's startup scan.
	<-inspectorMeta.initialDone
	<-checkerMeta.subscribed

	// 1. AddJob wakes CheckerV3 (Pending -> PreImporting) and Inspector dispatches PreImportTaskV3.
	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1,
			CollectionID:   2,
			Version:        internalpb.ImportVersion_ImportVersionV3,
			State:          internalpb.ImportJobState_Pending,
			Vchannels:      []string{"v0"},
			ReadyVchannels: []string{"v0"},
			PartitionIDs:   []int64{3},
			Schema:         schema,
			DataTs:         100,
			AutoCommit:     true,
			Files:          []*internalpb.ImportFile{{Id: 1, Paths: []string{"f0.parquet"}}},
		},
	}))

	var preImportTask ImportTask
	select {
	case preImportTask = <-enqueuedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PreImportTaskV3 dispatch via Inspector")
	}
	require.Equal(t, PreImportTaskV3Type, preImportTask.GetType())
	require.Equal(t, internalpb.ImportJobState_PreImporting, im.GetJob(ctx, 1).GetState())

	// 2. Completing PreImportTaskV3 wakes CheckerV3 -> chains PreImporting -> AssigningIDRange -> Resharding,
	// and Inspector immediately dispatches ReshardTask.
	require.NoError(t, im.UpdateTask(ctx, preImportTask.GetTaskID(),
		UpdateV3FileStats([]*datapb.ImportV3FileStats{{FileId: 1, TotalRows: 10, TotalMemorySize: 1024}}),
		UpdateState(datapb.ImportTaskStateV2_Completed),
	))
	var reshard ImportTask
	select {
	case reshard = <-enqueuedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ReshardTask dispatch via Inspector")
	}
	require.Equal(t, ReshardTaskType, reshard.GetType())
	require.Equal(t, internalpb.ImportJobState_Resharding, im.GetJob(ctx, 1).GetState())

	// 3. Completing ReshardTask wakes CheckerV3 -> chains Resharding -> Planning -> Importing,
	// and Inspector immediately dispatches ImportTaskV3.
	manifest := &importv3pb.ReshardManifest{Fragments: []*importv3pb.FragmentDescriptor{{
		Path: "frag-0.parquet", Rows: 10, LogicalBytes: 1024, VchannelIndex: 0, PartitionId: 3,
	}}}
	payload, err := proto.Marshal(manifest)
	require.NoError(t, err)
	reshardProto := reshard.(*reshardTask).task.Load()
	manifestPath := path.Join(cm.RootPath(), metautil.BuildImportReshardResultPath(1, reshardProto.GetTaskId(), reshardProto.GetRunId()))
	require.NoError(t, cm.Write(ctx, manifestPath, payload))

	require.NoError(t, im.UpdateTask(ctx, reshard.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Completed)))
	var importTask ImportTask
	select {
	case importTask = <-enqueuedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ImportTaskV3 dispatch via Inspector")
	}
	require.Equal(t, ImportTaskV3Type, importTask.GetType())
	require.Equal(t, internalpb.ImportJobState_Importing, im.GetJob(ctx, 1).GetState())

	// 4. Completing ImportTaskV3 wakes CheckerV3 -> chains Importing -> IndexBuilding -> Uncommitted -> Completed.
	require.NoError(t, im.UpdateTask(ctx, importTask.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Completed)))
	require.Eventually(t, func() bool {
		return im.GetJob(ctx, 1).GetState() == internalpb.ImportJobState_Completed
	}, 2*time.Second, 10*time.Millisecond)
	require.Empty(t, im.GetJobBy(ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)))
	require.Zero(t, im.CountJobBy(ctx, WithoutJobStates(internalpb.ImportJobState_Completed, internalpb.ImportJobState_Failed)))
}

func TestImportCheckerV3ChainingStopsOnNonProgressStatesAndIgnoresV2(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)
	var assignCalls atomic.Int32

	checker := &importCheckerV3{
		ctx:        ctx,
		importMeta: im,
		hooks: ImportCheckerHooks{
			GetReplicationRole: func(context.Context) (replicateutil.Role, bool, error) {
				assignCalls.Add(1)
				return replicateutil.RoleSecondary, true, nil
			},
		},
	}
	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          1,
			CollectionID:   2,
			Version:        internalpb.ImportVersion_ImportVersionV3,
			State:          internalpb.ImportJobState_AssigningIDRange,
			Vchannels:      []string{"v0"},
			ReadyVchannels: []string{"v0"},
			Files:          []*internalpb.ImportFile{{Id: 1}},
		},
	}))

	// Secondary waits for replicated UpdateImport without looping.
	checker.processJob(1)
	require.Equal(t, int32(1), assignCalls.Load())
	require.Equal(t, internalpb.ImportJobState_AssigningIDRange, im.GetJob(ctx, 1).GetState())

	// Manual-commit Uncommitted job stops after one check.
	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          2,
			CollectionID:   2,
			Version:        internalpb.ImportVersion_ImportVersionV3,
			State:          internalpb.ImportJobState_Uncommitted,
			AutoCommit:     false,
			Vchannels:      []string{"v0"},
			ReadyVchannels: []string{"v0"},
		},
	}))
	checker.processJob(2)
	require.Equal(t, internalpb.ImportJobState_Uncommitted, im.GetJob(ctx, 2).GetState())

	// V2 job passed to processJob must be ignored so V3 handlers never mutate V2 state.
	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:          3,
			CollectionID:   2,
			Version:        internalpb.ImportVersion_ImportVersionV2,
			State:          internalpb.ImportJobState_Pending,
			Vchannels:      []string{"v0"},
			ReadyVchannels: []string{"v0"},
			Files:          []*internalpb.ImportFile{{Id: 1}},
		},
	}))
	checker.processJob(3)
	require.Equal(t, internalpb.ImportJobState_Pending, im.GetJob(ctx, 3).GetState())
	require.Empty(t, im.GetTaskByJob(ctx, 3))
}

func TestImportCheckerV3CommitBroadcastTransientErrorDoesNotSpin(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)

	var commitCalls atomic.Int32
	firstCalled := make(chan struct{})
	var firstOnce sync.Once

	checker := NewImportCheckerV3(ctx, nil, nil, nil, im, nil, ImportCheckerHooks{
		CommitImport: func(callCtx context.Context, job ImportJob) error {
			// Mirror Server.broadcastCommitImportMessage when SegmentChangeEnabled=true:
			// persist CommitBroadcastStarted in-place before returning a transient broadcast error.
			if err := im.UpdateJob(callCtx, job.GetJobID(), UpdateJobCommitBroadcastStarted); err != nil {
				return err
			}
			commitCalls.Add(1)
			firstOnce.Do(func() { close(firstCalled) })
			return merr.WrapErrServiceUnavailable("transient broadcast failure")
		},
	}).(*importCheckerV3)
	checker.workers = 2

	// Direct event-filter assertion: flipping CommitBroadcastStarted in-place must not dirty the job.
	before := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, Version: internalpb.ImportVersion_ImportVersionV3,
		State: internalpb.ImportJobState_Uncommitted, AutoCommit: true,
		Vchannels: []string{"v0"}, ReadyVchannels: []string{"v0"},
	}}
	after := before.Clone()
	UpdateJobCommitBroadcastStarted(after)
	checker.onImportEvent(JobChangeEvent{Before: before, After: after})
	checker.workMu.Lock()
	dirtied := checker.dirty.Contain(1)
	checker.workMu.Unlock()
	require.False(t, dirtied, "in-place CommitBroadcastStarted update must not dirty the job")

	require.NoError(t, im.AddJob(ctx, before))

	oldInterval := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldInterval)

	done := make(chan struct{})
	go func() {
		defer close(done)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-done
		checker.wg.Wait()
	}()

	select {
	case <-firstCalled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CommitImport")
	}

	// Wait until the worker releases job 1; dirty must remain empty and CommitImport runs once.
	require.Eventually(t, func() bool {
		checker.workMu.Lock()
		defer checker.workMu.Unlock()
		return checker.running.Len() == 0 && checker.dirty.Len() == 0
	}, time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), commitCalls.Load())
	require.True(t, im.GetJob(ctx, 1).GetCommitBroadcastStarted())
}

func TestImportCheckerV3StartupCleansUpFailedJobWhileGCRollbackBlocked(t *testing.T) {
	ctx := context.Background()
	im := newTestImportMeta(t)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	// Job 1 is an expired Failed manual-commit job whose rollback broadcast parks
	// runGCLoop on a collection lock.
	gcJob := &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Version:      internalpb.ImportVersion_ImportVersionV3,
			State:        internalpb.ImportJobState_Failed,
			AutoCommit:   false,
			CleanupTs:    tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour)),
		},
	}
	gcJob.markObjCleaned()
	require.NoError(t, im.AddJob(ctx, gcJob))

	// Job 2 simulates a Failed V3 job restored on startup whose InProgress
	// ReshardTask was not yet marked Failed before crash. Even while runGCLoop is
	// parked on Job 1's rollback, the startup scan must hand Job 2 to workers.
	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        2,
			CollectionID: 3,
			Version:      internalpb.ImportVersion_ImportVersionV3,
			State:        internalpb.ImportJobState_Failed,
			Reason:       "simulated crash before task cleanup",
			CleanupTs:    tsoutil.ComposeTSByTime(time.Now().Add(24 * time.Hour)),
		},
	}))
	require.NoError(t, im.AddTask(ctx, newReshardTask(&datapb.ReshardTask{
		JobId:  2,
		TaskId: 20,
		State:  datapb.ImportTaskStateV2_InProgress,
		NodeId: 100,
	}, im, nil, nil)))

	gcBlocked := make(chan struct{})
	releaseGC := make(chan struct{})
	var gcOnce sync.Once
	hooks := ImportCheckerHooks{
		GetReplicationRole: func(context.Context) (replicateutil.Role, bool, error) {
			return replicateutil.RolePrimary, true, nil
		},
		RollbackImport: func(_ context.Context, job ImportJob) error {
			if job.GetJobID() == 1 {
				gcOnce.Do(func() { close(gcBlocked) })
				<-releaseGC
			}
			return errors.New("transient rollback error")
		},
	}

	oldLow := Params.DataCoordCfg.ImportCheckIntervalLow.SwapTempValue("0.05")
	defer Params.DataCoordCfg.ImportCheckIntervalLow.SwapTempValue(oldLow)
	oldHigh := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("60")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldHigh)

	checker := NewImportCheckerV3(ctx, mt, nil, nil, im, nil, hooks).(*importCheckerV3)
	checker.workers = 1
	done := make(chan struct{})
	go func() {
		defer close(done)
		checker.Start()
	}()
	defer func() {
		close(releaseGC)
		checker.Close()
		<-done
		checker.wg.Wait()
	}()

	select {
	case <-gcBlocked:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for runGCLoop to park on Job 1 rollback")
	}

	require.Eventually(t, func() bool {
		return im.GetTask(ctx, 20).GetState() == datapb.ImportTaskStateV2_Failed
	}, 2*time.Second, 10*time.Millisecond)
}

func TestImportCheckerV3RetriesFailedJobTaskCleanupOnTransientError(t *testing.T) {
	ctx := context.Background()
	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportJobType)).Return(nil).Maybe()

	var failSaveAttempts atomic.Int32
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.PreImportTaskV3Type)).RunAndReturn(mocks.OnSaved(
		func(_ context.Context, task *datapb.PreImportTaskV3) error {
			if task.GetState() == datapb.ImportTaskStateV2_Failed && failSaveAttempts.Add(1) == 1 {
				return errors.New("transient catalog error")
			}
			return nil
		}))

	im, err := NewImportMeta(ctx, catalog, nil, nil)
	require.NoError(t, err)
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	require.NoError(t, im.AddJob(ctx, &Job{
		ImportJob: &datapb.ImportJob{
			JobID:        1,
			CollectionID: 2,
			Version:      internalpb.ImportVersion_ImportVersionV3,
			State:        internalpb.ImportJobState_Failed,
			Reason:       "failed with transient UpdateTask error",
			CleanupTs:    tsoutil.ComposeTSByTime(time.Now().Add(24 * time.Hour)),
		},
	}))
	require.NoError(t, im.AddTask(ctx, newPreImportTaskV3(&datapb.PreImportTaskV3{
		JobId:  1,
		TaskId: 10,
		State:  datapb.ImportTaskStateV2_Pending,
	}, im)))

	// Disable GC loop by setting a huge low interval; retry must come solely from
	// the state-machine loop's retrying set.
	oldLow := Params.DataCoordCfg.ImportCheckIntervalLow.SwapTempValue("3600")
	defer Params.DataCoordCfg.ImportCheckIntervalLow.SwapTempValue(oldLow)
	oldHigh := Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue("0.05")
	defer Params.DataCoordCfg.ImportCheckIntervalHigh.SwapTempValue(oldHigh)

	checker := NewImportCheckerV3(ctx, mt, nil, nil, im, nil, ImportCheckerHooks{}).(*importCheckerV3)
	checker.workers = 1
	done := make(chan struct{})
	go func() {
		defer close(done)
		checker.Start()
	}()
	defer func() {
		checker.Close()
		<-done
		checker.wg.Wait()
	}()

	require.Eventually(t, func() bool {
		return im.GetTask(ctx, 10).GetState() == datapb.ImportTaskStateV2_Failed
	}, 2*time.Second, 10*time.Millisecond)
	require.GreaterOrEqual(t, failSaveAttempts.Load(), int32(2))
	require.Eventually(t, func() bool {
		checker.workMu.Lock()
		defer checker.workMu.Unlock()
		return checker.retrying.Len() == 0
	}, time.Second, 5*time.Millisecond)
}
