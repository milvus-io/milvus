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

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// TestImportTaskV3PrepareRetryRecordsOldSegmentInOneWrite pins the new retry
// contract: a retry allocates only the new run's identity (a fresh segment id
// and log range) and persists it in ONE task write that also records the
// superseded segment id in old_segment_ids. It creates and drops no segment
// record -- the next dispatch drops the recorded old segment and creates the
// new one.
func TestImportTaskV3PrepareRetryRecordsOldSegmentInOneWrite(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	// The superseded segment exists (created by the previous run's dispatch).
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 100, OldSegmentIds: []int64{77},
		LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, alloc)

	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
	cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(200), nil).Once()
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(5000), int64(6000), nil).Once()

	var updates int
	// Exactly one task write, carrying the new run/segment/log range, the old
	// segment id appended to old_segment_ids, and the reset state/node/reason.
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
		mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
	).RunAndReturn(func(_ context.Context, _ int64, actions ...UpdateAction) error {
		updates++
		clone := task.Clone()
		for _, action := range actions {
			action(clone)
		}
		task.task.Store(clone.(*importTaskV3).task.Load())
		return nil
	}).Once()

	task.prepareRetry(cluster)

	require.Equal(t, 1, updates, "prepareRetry must issue exactly one task write")
	p := task.task.Load()
	require.Equal(t, int64(2), p.GetRunId())
	require.Equal(t, int64(200), p.GetSegmentId())
	require.Equal(t, []int64{77, 100}, p.GetOldSegmentIds())
	require.Equal(t, int64(5000), p.GetLogRange().GetBegin())
	require.Equal(t, int64(6000), p.GetLogRange().GetEnd())
	require.Equal(t, datapb.ImportTaskStateV2_Pending, p.GetState())
	require.Equal(t, int64(meta.NullNodeID), p.GetNodeId())
	// No segment record was created for the new run, and the superseded segment
	// was not dropped here: the next dispatch owns both.
	require.Nil(t, mt.GetSegment(ctx, 200))
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())
}

// TestImportTaskV3PrepareRetrySurvivesTransientAllocN pins that a transient
// AllocN failure (mixCoord RPC timeout) does not fail the task or the job: V2
// parity counts the attempt and retries on the next tick. A retry creates no
// segment record, so there is nothing to roll back and no leak across rounds.
func TestImportTaskV3PrepareRetrySurvivesTransientAllocN(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, alloc)

	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
	cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(200), nil).Once()
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errRetryUpdate).Once()

	// t.fail must never run: no UpdateTask(UpdateState(Failed)) and no
	// UpdateJob(UpdateJobState(Failed)) expectations are registered, so any
	// fail call fails the test with an unexpected mock call.

	task.prepareRetry(cluster)

	// Task untouched (same run/segment, still InProgress). No segment record was
	// created for the new run, so no rollback was needed; the old segment
	// survives for the next tick.
	p := task.task.Load()
	require.Equal(t, int64(1), p.GetRunId())
	require.Equal(t, int64(100), p.GetSegmentId())
	require.Equal(t, datapb.ImportTaskStateV2_InProgress, p.GetState())
	require.Nil(t, mt.GetSegment(ctx, 200))
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())
	require.Equal(t, internalpb.ImportJobState_Importing, job.GetState())
}

// TestImportTaskV3PrepareRetrySurvivesTransientRepoint pins that a failed
// (possibly timed-out-but-committed) repoint write does not fail the job. The
// retry creates no segment record, so there is nothing to roll back; the next
// tick re-enters prepareRetry through the query path.
func TestImportTaskV3PrepareRetrySurvivesTransientRepoint(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: meta.NullNodeID, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, alloc)

	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(200), nil).Once()
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(5000), int64(6000), nil).Once()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
		mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
	).Return(errRetryUpdate).Once()

	task.prepareRetry(cluster)

	p := task.task.Load()
	require.Equal(t, int64(1), p.GetRunId())
	require.Equal(t, int64(100), p.GetSegmentId())
	require.Equal(t, datapb.ImportTaskStateV2_InProgress, p.GetState())
	// No segment record was created for the new run, so the unknown-outcome
	// write leaves nothing to clean up; the old segment still backs the task.
	require.Nil(t, mt.GetSegment(ctx, 200))
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())
	require.Equal(t, internalpb.ImportJobState_Importing, job.GetState())
}

var errRetryUpdate = errors.New("update task failed")

// retryTestSchema gives the retry and dispatch re-derivations a valid target
// schema; production jobs always carry one, but the tests construct minimal jobs.
var retryTestSchema = &schemapb.CollectionSchema{
	Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	},
}

// TestImportTaskV3CreateTaskOnWorkerCreatesSegmentBeforeRunning pins the new
// dispatch order: the reserved segment record is created before the task is
// bound InProgress and before the Create RPC, then reused on a later dispatch.
// The later dispatch also drops the superseded segments recorded in
// old_segment_ids and clears the list in the same task write.
func TestImportTaskV3CreateTaskOnWorkerCreatesSegmentBeforeRunning(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Pending,
		RunId: 1, NodeId: meta.NullNodeID, SegmentId: 100, PartitionId: 3, Vchannel: "v0",
		LogRange:           &datapb.IDRange{Begin: 1000, End: 2000},
		SegmentTargetBytes: 128 << 20,
		Rows:               5, Fragments: []*importv3pb.FragmentRef{{Path: "f0", Rows: 5, LogicalBytes: 1024}},
	}, importMeta, mt, alloc)

	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Maybe()
	// First dispatch: the segment does not exist yet, so it must be created
	// before the InProgress write and the Create RPC.
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
		mock.Anything, mock.Anything, mock.Anything,
	).RunAndReturn(func(_ context.Context, _ int64, actions ...UpdateAction) error {
		require.NotNil(t, mt.GetSegment(ctx, 100), "segment must exist before the InProgress write")
		for _, action := range actions {
			action(task)
		}
		return nil
	}).Once()
	cluster.EXPECT().CreateImportV3(int64(7), mock.MatchedBy(func(req *datapb.ImportTaskV3Request) bool {
		return req.GetReadBasisBytes() == 1024
	}), int64(2), mock.Anything).Return(nil).Once()

	task.CreateTaskOnWorker(7, cluster, task.GetTaskResource())

	seg := mt.GetSegment(ctx, 100)
	require.NotNil(t, seg)
	require.True(t, seg.GetIsImporting())
	require.Equal(t, commonpb.SegmentState_Importing, seg.GetState())
	require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
	require.Equal(t, int64(7), task.GetNodeID())
	require.Empty(t, task.task.Load().GetOldSegmentIds())

	// Second dispatch: the reserved segment already exists (reused, not
	// recreated) and a superseded segment recorded in old_segment_ids is
	// dropped, with the list cleared in the same write.
	_, err = addImportSegment(ctx, mt, 101, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)
	// A marker that a re-create would reset to 0: reuse must preserve it.
	seg.NumOfRows = 7
	p := task.task.Load()
	p.State = datapb.ImportTaskStateV2_Pending
	p.NodeId = meta.NullNodeID
	p.OldSegmentIds = []int64{101}

	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
		mock.Anything, mock.Anything, mock.Anything,
	).RunAndReturn(func(_ context.Context, _ int64, actions ...UpdateAction) error {
		for _, action := range actions {
			action(task)
		}
		return nil
	}).Once()
	cluster.EXPECT().CreateImportV3(int64(8), mock.Anything, int64(2), mock.Anything).Return(nil).Once()

	task.CreateTaskOnWorker(8, cluster, task.GetTaskResource())

	require.Equal(t, int64(7), mt.GetSegment(ctx, 100).GetNumOfRows(), "existing segment must be reused, not recreated")
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 101).GetState())
	require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
	require.Equal(t, int64(8), task.GetNodeID())
	require.Empty(t, task.task.Load().GetOldSegmentIds())
}

// TestImportTaskV3CreateTaskOnWorkerUsesPlanStorageVersion pins that the
// dispatch-created segment takes the storage version of THIS dispatch's plan
// writer spec (the same config read that produced the plan), so a useLoonFFI
// flip between Planning and dispatch cannot make the record disagree with the
// written layout.
func TestImportTaskV3CreateTaskOnWorkerUsesPlanStorageVersion(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	paramtable.Get().Save("common.storage.useLoonFFI", "true")
	defer paramtable.Get().Reset("common.storage.useLoonFFI")

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Pending,
		RunId: 1, NodeId: meta.NullNodeID, SegmentId: 100, PartitionId: 3, Vchannel: "v0",
		LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
		Rows:     5, Fragments: []*importv3pb.FragmentRef{{Path: "f0", Rows: 5}},
	}, importMeta, mt, alloc)

	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Maybe()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	cluster.EXPECT().CreateImportV3(int64(7), mock.Anything, int64(2), mock.Anything).Return(nil).Once()

	task.CreateTaskOnWorker(7, cluster, task.GetTaskResource())

	require.Equal(t, storage.StorageV3, mt.GetSegment(ctx, 100).GetStorageVersion())
}

// TestImportTaskV3AcceptanceNotifiesIndexAndStatsBuild pins the per-segment
// index and stats wakeups: accepting a Completed worker result persists the
// segment as Flushed+IsSorted and must push it to both the indexInspector's and
// the statsInspector's build channels in the same tick. Without the index push,
// a burst of finishing import tasks leaves every accepted segment waiting for
// the next TaskCheckInterval (60s) scan, which makes index building effectively
// start only after the whole merge stage (V2 parity: postFlush and
// mixCompaction push each finished segment). The segment is already sorted, so
// no sort compaction pushes it to stats discovery; without the stats push its
// text and JSON key stats wait for the reconcile scan.
// A zero-row placeholder is dropped at acceptance and must NOT be pushed:
// the buildIndexCh consumer does not re-check the segment state.
func TestImportTaskV3AcceptanceNotifiesIndexAndStatsBuild(t *testing.T) {
	ctx := context.Background()
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()
	meta.DrainStatsBuildChForTest()
	defer meta.DrainStatsBuildChForTest()

	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.AddCollection(&meta.CollectionInfo{ID: 2, Schema: retryTestSchema})
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}

	// Non-empty result: accepted segment is Flushed and pushed.
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 0)
	require.NoError(t, err)
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, nil)

	cluster.EXPECT().QueryImportV3(int64(5), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
		Status: merr.Success(), State: datapb.ImportTaskStateV2_Completed,
		Segments: []*datapb.ImportTaskV3Result{{
			Rows:       10,
			Statistics: &datapb.Statistics{TimestampFrom: 10, TimestampTo: 20},
		}},
	}, nil).Once()
	// One GetJob for the Completed-race guard, one inside acceptResult.
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Twice()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10), mock.Anything).Return(nil).Once()

	task.QueryTaskOnWorker(cluster)

	seg := mt.GetSegment(ctx, 100)
	require.Equal(t, commonpb.SegmentState_Flushed, seg.GetState())
	require.True(t, seg.GetIsSorted())
	require.Equal(t, []int64{100}, meta.DrainBuildIndexChForTest())
	require.Equal(t, []int64{100}, meta.DrainStatsBuildChForTest())

	// Zero-row result: placeholder dropped at acceptance, nothing pushed.
	_, err = addImportSegment(ctx, mt, 101, 1, 11, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, storage.StorageV2, 0)
	require.NoError(t, err)
	task2 := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 11, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 101, LogRange: &datapb.IDRange{Begin: 2000, End: 3000},
	}, importMeta, mt, nil)
	cluster.EXPECT().QueryImportV3(int64(5), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
		Status: merr.Success(), State: datapb.ImportTaskStateV2_Completed,
		Segments: []*datapb.ImportTaskV3Result{{Rows: 0}},
	}, nil).Once()
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Twice()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(11), mock.Anything).Return(nil).Once()

	task2.QueryTaskOnWorker(cluster)

	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 101).GetState())
	require.Empty(t, meta.DrainBuildIndexChForTest())
	require.Empty(t, meta.DrainStatsBuildChForTest())
}

func TestReconcileOrphanImportSegments(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)

	catalog := mocks.NewGenericCatalog(t)
	catalog.EXPECT().List(mock.Anything, metastore.ReshardTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportJobType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().List(mock.Anything, metastore.PreImportTaskV3Type, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil).Maybe()
	catalog.EXPECT().List(mock.Anything, metastore.ImportTaskType, mock.Anything, mock.Anything).Return(mocks.ListResultOf(nil), nil)
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskV3Type)).Return(nil).Maybe()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.ImportTaskType)).Return(nil).Maybe()

	importMeta, err := NewImportMeta(ctx, catalog, nil, mt)
	require.NoError(t, err)

	// Referenced by a V3 task -> kept. V3 creates its segment at dispatch for a
	// task that already carries its id, so it never orphans one, but the pass
	// must still count the referenced id or it would sweep an in-flight segment.
	_, err = addImportSegment(ctx, mt, 100, 1, 10, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)
	// Referenced by a V2 task -> kept.
	_, err = addImportSegment(ctx, mt, 101, 1, 11, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)
	// Orphan Importing segment (no task references it) -> dropped.
	_, err = addImportSegment(ctx, mt, 102, 999, 999, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)
	// A Dropped segment stays Dropped and is never re-touched.
	_, err = addImportSegment(ctx, mt, 103, 998, 998, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)
	require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(103, commonpb.SegmentState_Dropped)))
	droppedAt := mt.GetSegment(ctx, 103).GetDroppedAt()
	require.NotZero(t, droppedAt)
	// A flushed segment can still be importing. Keep both orphan IDs (102 and
	// 104) across visits, but leave the committed segment (105) alone.
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 104, CollectionID: 2, PartitionID: 3, InsertChannel: "v0",
		State: commonpb.SegmentState_Flushed, IsImporting: true,
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 105, CollectionID: 2, PartitionID: 3, InsertChannel: "v0",
		State: commonpb.SegmentState_Flushed,
	})))
	// Only the V2 task's sorted segment list references this segment.
	_, err = addImportSegment(ctx, mt, 106, 1, 11, 2, 3, routing.RouteTarget{LogicalVChannel: "v0", PhysicalWriteVChannel: "v0"}, datapb.SegmentLevel_L1, 1, 4)
	require.NoError(t, err)

	v3task := NewImportTaskV3(&datapb.ImportTaskV3{JobId: 1, TaskId: 10, CollectionId: 2, SegmentId: 100}, importMeta, mt, nil)
	require.NoError(t, importMeta.AddTask(ctx, v3task))
	v2taskProto := &datapb.ImportTaskV2{
		JobID: 1, TaskID: 11, CollectionID: 2, SegmentIDs: []int64{101}, SortedSegmentIDs: []int64{106},
	}
	v2task := &Task{meta: mt, ImportMeta: importMeta}
	v2task.Task.Store(v2taskProto)
	require.NoError(t, importMeta.AddTask(ctx, v2task))

	inspector := &Inspector{ctx: ctx, meta: mt, importMeta: importMeta}
	inspector.reconcileOrphanImportSegments()

	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 100).GetState())
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 101).GetState())
	for _, id := range []int64{102, 104} {
		segment := mt.GetSegment(ctx, id)
		require.Equal(t, commonpb.SegmentState_Dropped, segment.GetState(), "orphan %d", id)
		require.NotZero(t, segment.GetDroppedAt(), "orphan %d", id)
	}
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 103).GetState())
	require.Equal(t, droppedAt, mt.GetSegment(ctx, 103).GetDroppedAt())
	require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(ctx, 105).GetState())
	require.Equal(t, commonpb.SegmentState_Importing, mt.GetSegment(ctx, 106).GetState())
}

// TestImportTaskV3QueryRetryPreparesFreshRun pins the Retry branch of the query
// dispatch: a worker Retry reply re-enters prepareRetry, which allocates a fresh
// run/segment/log range and leaves the task Pending for the next dispatch.
func TestImportTaskV3QueryRetryPreparesFreshRun(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, alloc)

	cluster.EXPECT().QueryImportV3(int64(5), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
		Status: merr.Success(), State: datapb.ImportTaskStateV2_Retry,
	}, nil).Once()
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
	cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(nil).Once()
	alloc.EXPECT().AllocID(mock.Anything).Return(int64(200), nil).Once()
	alloc.EXPECT().AllocN(mock.Anything).Return(int64(5000), int64(6000), nil).Once()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
		mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
	).RunAndReturn(func(_ context.Context, _ int64, actions ...UpdateAction) error {
		clone := task.Clone()
		for _, action := range actions {
			action(clone)
		}
		task.task.Store(clone.(*importTaskV3).task.Load())
		return nil
	}).Once()

	task.QueryTaskOnWorker(cluster)

	p := task.task.Load()
	require.Equal(t, int64(2), p.GetRunId())
	require.Equal(t, datapb.ImportTaskStateV2_Pending, p.GetState())
	require.Equal(t, int64(meta.NullNodeID), p.GetNodeId())
	require.Equal(t, int64(200), p.GetSegmentId())
	require.Equal(t, int64(5000), p.GetLogRange().GetBegin())
}

// TestImportTaskV3QueryFailedMarksTaskFailed pins the Failed branch: the worker's
// reason is persisted onto the task marker so importingHandler can fail the job.
func TestImportTaskV3QueryFailedMarksTaskFailed(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)

	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, nil)

	cluster.EXPECT().QueryImportV3(int64(5), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
		Status: merr.Success(), State: datapb.ImportTaskStateV2_Failed, Reason: "worker died",
	}, nil).Once()
	importMeta.EXPECT().UpdateTask(mock.Anything, int64(10), mock.Anything, mock.Anything).
		Run(func(_ context.Context, _ int64, actions ...UpdateAction) {
			clone := task.Clone().(*importTaskV3)
			for _, action := range actions {
				action(clone)
			}
			p := clone.task.Load()
			require.Equal(t, datapb.ImportTaskStateV2_Failed, p.GetState())
			require.Contains(t, p.GetReason(), "worker died")
		}).Return(nil).Once()

	task.QueryTaskOnWorker(cluster)
	require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState(),
		"the handler must not mutate its snapshot; the mock applied the failed state to a clone")
}

// TestImportTaskV3QueryRPCErrorClassification pins the query RPC-error policy: a
// transient (non-terminal) error goes back through prepareRetry, while a terminal
// error fails the task outright.
func TestImportTaskV3QueryRPCErrorClassification(t *testing.T) {
	// Whatever the Query RPC failure is -- transport, node
	// loss or a typed status -- the outcome is unknown, so DataCoord allocates
	// a fresh run. The worker's Failed/Retry verdict arrives with err == nil
	// and is handled from the response state instead.
	for _, c := range []struct {
		name string
		err  error
	}{
		{"transient error retries", context.DeadlineExceeded},
		{"terminal status also retries", merr.WrapErrDataIntegrityMsg("bad result manifest")},
	} {
		t.Run(c.name, func(t *testing.T) {
			mt, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			importMeta := NewMockImportMeta(t)
			cluster := session.NewMockCluster(t)
			alloc := allocator.NewMockAllocator(t)
			job := &Job{ImportJob: &datapb.ImportJob{
				JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
			}}
			task := NewImportTaskV3(&datapb.ImportTaskV3{
				JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
				RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
			}, importMeta, mt, alloc)

			cluster.EXPECT().QueryImportV3(int64(5), mock.Anything).Return(nil, c.err).Once()
			importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
			cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(nil).Once()
			alloc.EXPECT().AllocID(mock.Anything).Return(int64(200), nil).Once()
			alloc.EXPECT().AllocN(mock.Anything).Return(int64(5000), int64(6000), nil).Once()
			importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
				mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
			).Run(func(_ context.Context, _ int64, actions ...UpdateAction) {
				clone := task.Clone().(*importTaskV3)
				for _, action := range actions {
					action(clone)
				}
				require.Equal(t, datapb.ImportTaskStateV2_Pending, clone.GetState())
				require.Equal(t, int64(2), clone.task.Load().GetRunId())
			}).Return(nil).Once()

			// The UpdateTask mock applies the actions to a clone, so the
			// Pending/run-id assertions live in its Run callback above.
			task.QueryTaskOnWorker(cluster)
		})
	}
}

// TestImportTaskV3QueryCompletedAfterJobLeftImportingIsNoOp pins the Completed
// race guard: once the job no longer Importing, a late Completed reply must not
// accept the result or persist a marker.
func TestImportTaskV3QueryCompletedAfterJobLeftImportingIsNoOp(t *testing.T) {
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_IndexBuilding, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
		RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
	}, importMeta, mt, nil)

	cluster.EXPECT().QueryImportV3(int64(5), mock.Anything).Return(&datapb.QueryImportTaskV3Response{
		Status: merr.Success(), State: datapb.ImportTaskStateV2_Completed,
		Segments: []*datapb.ImportTaskV3Result{{Rows: 10, Statistics: &datapb.Statistics{TimestampFrom: 1, TimestampTo: 100}}},
	}, nil).Once()
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
	// The strict mock has no UpdateTask/GetSegment expectation, so accepting the
	// result would fail the test.

	require.NotPanics(t, func() { task.QueryTaskOnWorker(cluster) })
	require.Equal(t, datapb.ImportTaskStateV2_InProgress, task.GetState())
}

// TestImportTaskV3DropTaskOnWorker pins the drop contract: a missing node is
// ownership loss and still unbinds the task, an unexpected drop error keeps the
// binding, and an already-unbound task just re-clears the node.
func TestImportTaskV3DropTaskOnWorker(t *testing.T) {
	t.Run("node gone unbinds", func(t *testing.T) {
		importMeta := NewMockImportMeta(t)
		cluster := session.NewMockCluster(t)
		task := NewImportTaskV3(&datapb.ImportTaskV3{
			JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress, NodeId: 5,
		}, importMeta, nil, nil)
		cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(merr.ErrNodeNotFound).Once()
		importMeta.EXPECT().UpdateTask(mock.Anything, int64(10), mock.Anything).Return(nil).Once()

		task.DropTaskOnWorker(cluster)
	})

	t.Run("drop error keeps binding", func(t *testing.T) {
		importMeta := NewMockImportMeta(t)
		cluster := session.NewMockCluster(t)
		task := NewImportTaskV3(&datapb.ImportTaskV3{
			JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress, NodeId: 5,
		}, importMeta, nil, nil)
		cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(merr.WrapErrServiceUnavailable("transient")).Once()
		// No UpdateTask expectation: a transient drop error must not unbind.

		task.DropTaskOnWorker(cluster)
	})

	t.Run("unbound re-clears node", func(t *testing.T) {
		importMeta := NewMockImportMeta(t)
		task := NewImportTaskV3(&datapb.ImportTaskV3{
			JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress, NodeId: meta.NullNodeID,
		}, importMeta, nil, nil)
		importMeta.EXPECT().UpdateTask(mock.Anything, int64(10), mock.Anything).Return(nil).Once()

		task.DropTaskOnWorker(session.NewMockCluster(t))
	})
}

// TestImportTaskV3CreateTaskKeepsOldSegmentsOnDropFailure pins the dispatch
// ordering guard: when dropping the superseded segments fails transiently, the
// dispatch returns WITHOUT clearing old_segment_ids (and without failing the
// task), so the next tick retries the whole dispatch.
func TestImportTaskV3CreateTaskKeepsOldSegmentsOnDropFailure(t *testing.T) {
	ctx := context.Background()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	importMeta := NewMockImportMeta(t)
	cluster := session.NewMockCluster(t)
	alloc := allocator.NewMockAllocator(t)

	job := &Job{ImportJob: &datapb.ImportJob{
		JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
	}}
	task := NewImportTaskV3(&datapb.ImportTaskV3{
		JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_Pending,
		RunId: 1, NodeId: meta.NullNodeID, SegmentId: 100, PartitionId: 3, Vchannel: "v0",
		LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
		Rows:     5, Fragments: []*importv3pb.FragmentRef{{Path: "f0", Rows: 5}},
		OldSegmentIds: []int64{101},
	}, importMeta, m, alloc)

	// Only the job lookup is needed; the transient drop failure returns before
	// any segment create or task write, so no other call is registered.
	// (The target is named m, not meta, so `(*meta).UpdateSegmentsInfo` stays a
	// method expression rather than a method value bound to a local.)
	importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Maybe()
	patch := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).Return(context.DeadlineExceeded).Build()
	defer patch.UnPatch()

	task.CreateTaskOnWorker(7, cluster, task.GetTaskResource())

	require.Equal(t, datapb.ImportTaskStateV2_Pending, task.GetState(), "a transient drop failure must not fail the task")
	require.Equal(t, []int64{101}, task.task.Load().GetOldSegmentIds(),
		"old_segment_ids must survive for the retry on the next tick")
	require.Nil(t, m.GetSegment(ctx, 100), "no segment may be created when the dispatch aborted early")
}

// TestImportTaskV3RPCErrorVerdict is the import-task half of the RPC verdict:
// transient/node-not-found failures allocate a fresh run; permanent input
// errors fail the task.
func TestImportTaskV3CreateRPCErrorVerdict(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		retry bool
	}{
		{"transport error retries", errors.New("connection reset"), true},
		{"node not found retries", merr.ErrNodeNotFound, true},
		{"typed io failure fails", merr.WrapErrIoFailed("manifest", errors.New("connection reset")), false},
		{"service unavailable retries", merr.ErrServiceUnavailable, true},
		{"parameter invalid fails", merr.WrapErrParameterInvalidMsg("bad request"), false},
		{"import sys failed fails", merr.WrapErrImportSysFailedMsg("invalid request"), false},
		{"permanent io fails", merr.WrapErrIoKeyNotFound("manifest", "not found"), false},
		{"service internal fails", merr.WrapErrServiceInternalMsg("internal"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mt, err := meta.NewMemoryMeta(t)
			require.NoError(t, err)
			importMeta := NewMockImportMeta(t)
			cluster := session.NewMockCluster(t)
			alloc := allocator.NewMockAllocator(t)
			task := NewImportTaskV3(&datapb.ImportTaskV3{
				JobId: 1, TaskId: 10, CollectionId: 2, State: datapb.ImportTaskStateV2_InProgress,
				RunId: 1, NodeId: 5, SegmentId: 100, LogRange: &datapb.IDRange{Begin: 1000, End: 2000},
			}, importMeta, mt, alloc)

			if c.retry {
				job := &Job{ImportJob: &datapb.ImportJob{
					JobID: 1, CollectionID: 2, State: internalpb.ImportJobState_Importing, DataTs: 1, Schema: retryTestSchema,
				}}
				importMeta.EXPECT().GetJob(mock.Anything, int64(1)).Return(job).Once()
				cluster.EXPECT().DropImportV3(int64(5), mock.Anything).Return(nil).Once()
				alloc.EXPECT().AllocID(mock.Anything).Return(int64(200), nil).Once()
				alloc.EXPECT().AllocN(mock.Anything).Return(int64(5000), int64(6000), nil).Once()
				importMeta.EXPECT().UpdateTask(mock.Anything, int64(10),
					mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything,
				).Run(func(_ context.Context, _ int64, actions ...UpdateAction) {
					clone := task.Clone().(*importTaskV3)
					for _, action := range actions {
						action(clone)
					}
					require.Equal(t, datapb.ImportTaskStateV2_Pending, clone.GetState())
					require.Equal(t, int64(2), clone.task.Load().GetRunId())
				}).Return(nil).Once()
			} else {
				importMeta.EXPECT().UpdateTask(mock.Anything, int64(10), mock.Anything, mock.Anything).
					Run(func(_ context.Context, _ int64, actions ...UpdateAction) {
						clone := task.Clone().(*importTaskV3)
						for _, action := range actions {
							action(clone)
						}
						require.Equal(t, datapb.ImportTaskStateV2_Failed, clone.GetState())
					}).Return(nil).Once()
			}

			if importcommon.IsTerminalImportV3Err(c.err) {
				task.Fail(c.err.Error())
			} else {
				task.prepareRetry(cluster)
			}
		})
	}
}
