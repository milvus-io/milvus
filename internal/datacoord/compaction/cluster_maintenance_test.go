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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type captureGlobalScheduler struct {
	globaltask.GlobalScheduler
	tasks   []globaltask.Task
	aborted []int64
}

func (s *captureGlobalScheduler) Start() {}
func (s *captureGlobalScheduler) Stop()  {}
func (s *captureGlobalScheduler) Finalize(_ int64, f func()) {
	if f != nil {
		f()
	}
}

func (s *captureGlobalScheduler) Enqueue(t globaltask.Task) {
	s.tasks = append(s.tasks, t)
}

func (s *captureGlobalScheduler) AbortAndRemoveTask(taskID int64) {
	s.aborted = append(s.aborted, taskID)
}

func writeMaintenanceScalarSnapshot(
	t *testing.T,
	cm storage.ChunkManager,
	scope *clusteringpb.ClusterScope,
	path string,
	analyzeVer, snapVer int64,
	analyzeTime uint64,
	groups []*clusteringpb.GroupState,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	var activeCount int
	for _, g := range groups {
		if !g.GetIsNullGroup() && g.GetDisableVersion() == 0 {
			activeCount++
		}
	}
	ranges := make([]*clusteringpb.ScalarGroupRange, 0, activeCount)
	activeIdx := 0
	for _, g := range groups {
		if g.GetIsNullGroup() {
			g.ScalarRange = nil
			continue
		}
		rng := &clusteringpb.ScalarGroupRange{GroupId: g.GetGroupId()}
		if g.GetDisableVersion() == 0 {
			if activeIdx > 0 {
				rng.LowerBound = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64(activeIdx * 100)}}
				rng.IncludeLower = true
			}
			if activeIdx+1 < activeCount {
				rng.UpperBound = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: int64((activeIdx + 1) * 100)}}
			}
			ranges = append(ranges, rng)
			activeIdx++
		}
		g.ScalarRange = rng
	}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: analyzeVer,
		AnalyzeTime:    analyzeTime,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(context.Background(), path, raw))
	return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: snapVer, Path: path}
}

func writeMaintenanceVectorSnapshot(
	t *testing.T,
	cm storage.ChunkManager,
	scope *clusteringpb.ClusterScope,
	path string,
	analyzeVer, snapVer int64,
	analyzeTime uint64,
	groups []*clusteringpb.GroupState,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	var totalCentroids int32
	for _, g := range groups {
		if !g.GetIsNullGroup() {
			if g.GetTotalCentroids() == 0 {
				g.TotalCentroids = 1
			}
			totalCentroids += g.GetTotalCentroids()
		}
	}
	if totalCentroids == 0 {
		totalCentroids = 1
	}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: analyzeVer,
		AnalyzeTime:    analyzeTime,
		DataType:       schemapb.DataType_FloatVector,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               4,
				NumCentroids:      totalCentroids,
				CentroidsFile:     "centroids.parquet",
				CentroidsFileSize: 128,
				HeadIndexFiles:    []string{"head/data"},
				HeadIndexVersion:  1,
				HeadIndexParams:   map[string]string{"index_type": "HNSW"},
			},
		},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(context.Background(), path, raw))
	return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: snapVer, Path: path}
}

func setupClusterMaintenanceFixture(t *testing.T) (
	*meta.Meta,
	*analyze.AnalyzeMeta,
	*captureGlobalScheduler,
	*clusterMaintenanceController,
	*atomic.Int64,
) {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "true")
	pt.Save(pt.DataCoordCfg.SegmentMaxSize.Key, "1") // 1 MiB => 10x threshold = 10 MiB
	pt.Save(pt.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.Key, "10")
	pt.Save(pt.DataCoordCfg.ClusterIndexMaxActiveGroups.Key, "384")
	pt.Save(pt.DataCoordCfg.ClusterIndexMaxPendingDeltaFiles.Key, "512")
	pt.Save(pt.DataCoordCfg.ClusterIndexRefreshMinDeltaRows.Key, "10000")
	pt.Save(pt.DataCoordCfg.ClusterIndexRefreshDeltaRatio.Key, "0.15")
	t.Cleanup(func() {
		pt.Reset(pt.DataCoordCfg.EnableCompaction.Key)
		pt.Reset(pt.DataCoordCfg.EnableAutoCompaction.Key)
		pt.Reset(pt.DataCoordCfg.SegmentChangeEnabled.Key)
		pt.Reset(pt.DataCoordCfg.SegmentMaxSize.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexInitDataSizeMultiplierLimit.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexMaxActiveGroups.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexMaxPendingDeltaFiles.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexRefreshMinDeltaRows.Key)
		pt.Reset(pt.DataCoordCfg.ClusterIndexRefreshDeltaRatio.Key)
	})

	ctx := context.Background()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)

	analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	ctm, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)

	var nextID atomic.Int64
	nextID.Store(1000)
	mockAlloc := allocator.NewMockAllocator(t)
	mockAlloc.EXPECT().AllocID(mock.Anything).RunAndReturn(func(context.Context) (int64, error) {
		return nextID.Add(1), nil
	}).Maybe()
	mockAlloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		begin := nextID.Add(n) - n + 1
		return begin, begin + n, nil
	}).Maybe()
	mockAlloc.EXPECT().AllocTimestamp(mock.Anything).RunAndReturn(func(context.Context) (uint64, error) {
		return tsoutil.ComposeTSByTime(time.Now()), nil
	}).Maybe()

	sched := &captureGlobalScheduler{}
	var shuffleCount atomic.Int64
	ctrl := newClusterMaintenanceController(mt, mockAlloc, analyzeMeta, sched, func(context.Context, int64) bool {
		shuffleCount.Add(1)
		return true
	})
	ctrl.setCatalogs(dm.IndexMeta, ctm)
	return mt, analyzeMeta, sched, ctrl, &shuffleCount
}

func TestClusterMaintenanceInitThresholdForBothAutoAndManualAndReconcile(t *testing.T) {
	ctx := context.Background()
	mt, analyzeMeta, sched, ctrl, shuffleCount := setupClusterMaintenanceFixture(t)

	schema := &schemapb.CollectionSchema{
		Name: "maint_init_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	coll := &meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	}
	mt.AddCollection(coll)
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)

	// 1. Add 4 MiB sorted L1 (< 10 MiB threshold): BOTH patrol AND event-driven wake MUST refuse to schedule Init!
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 101, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 1000,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 4 * meta.MB, MemorySize: 4 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	ctrl.runOnce(ctx, maintenancePatrol)
	require.Empty(t, sched.tasks, "auto patrol must not schedule Init below 10x max_segment_size")

	ctrl.notifyCollection(coll.ID)
	ctrl.runOnce(ctx, maintenanceWake)
	require.Empty(t, sched.tasks, "event-driven wake must ALSO enforce 10x max_segment_size threshold")

	// 2. Add another 8 MiB legacy unowned L2 segment (total = 12 MiB >= 10 MiB), pause auto switch, then verify event-driven wake schedules Init immediately!
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 102, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 2000,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 2, LogSize: 8 * meta.MB, MemorySize: 8 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableAutoCompaction.Key, "false")
	ctrl.notifyCollection(coll.ID)
	ctrl.runOnce(ctx, maintenanceWake)
	require.Len(t, sched.tasks, 1, "maintenanceWake must immediately schedule Init for notified dirty collection even when EnableAutoCompaction=false")
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.EnableAutoCompaction.Key, "true")

	allInit := analyzeMeta.GetAllTasks()
	require.Len(t, allInit, 1)
	var storedInit *indexpb.AnalyzeTask
	var taskID int64
	for id, tk := range allInit {
		taskID = id
		storedInit = tk
	}
	require.NotNil(t, storedInit)
	require.NotZero(t, taskID)
	require.ElementsMatch(t, []int64{101, 102}, storedInit.GetSegmentIDs(), "historical Level=L2 && ClusterGroupId=0 segment must be included in Init sampling")
	require.EqualValues(t, 1, storedInit.GetCandidateSnapshot().GetVersion())
	analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(storedInit.GetCandidateSnapshot())
	require.True(t, ok, "Init candidate snapshot must use 7-level <analyze_version> path")
	require.Equal(t, taskID, analyzeVer)

	// 3. Complete Init task and reconcile V=1 into DataView + DeltaLedger + AnalyzeTask.Reconciled in one atomic step.
	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, storedInit.GetCandidateSnapshot().GetPath(),
		taskID, 1, storedInit.GetAnalyzeTime(), []*clusteringpb.GroupState{
			{GroupId: storedInit.GetClusterGroupIdBegin(), GroupTotalRows: 3000},
		})
	require.NoError(t, analyzeMeta.FinishTask(taskID, &workerpb.AnalyzeResult{
		TaskID:            taskID,
		State:             indexpb.JobState_JobStateFinished,
		PublishedSnapshot: storedInit.GetCandidateSnapshot(),
	}))

	ctrl.runOnce(ctx, maintenanceWake)
	require.Nil(t, analyzeMeta.GetTask(taskID), "automatic Init task must be cleaned from AnalyzeMeta once V=1 is reconciled into DataView")
	require.GreaterOrEqual(t, shuffleCount.Load(), int64(1))

	lease, err := mt.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	defer lease.Deref()
	part := dataview.ClusterPartition(lease.DataView(), scope)
	require.NotNil(t, part)
	require.Len(t, part.GetClusterStats(), 1)
	require.EqualValues(t, 1, part.GetClusterStats()[0].GetVersion())
}

func TestClusterRefreshPureDataDrivenLeaseDecouplingAndAtomicCAS(t *testing.T) {
	ctx := context.Background()
	mt, _, sched, ctrl, _ := setupClusterMaintenanceFixture(t)

	schema := &schemapb.CollectionSchema{
		Name: "maint_refresh_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	coll := &meta.CollectionInfo{
		ID:            20,
		Schema:        schema,
		Partitions:    []int64{30},
		VChannelNames: []string{"ch-1"},
	}
	mt.AddCollection(coll)
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 20, VChannels: []string{"ch-1"}})
	require.NoError(t, err)

	baseTS := tsoutil.ComposeTSByTime(time.Now().Add(-10 * time.Minute))
	postTS := tsoutil.ComposeTSByTime(time.Now().Add(-2 * time.Minute))

	// Add L2 segment 2001 (100,000 rows, group 501, snapshot V=1).
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 2001, CollectionID: 20, PartitionID: 30, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 100000,
		ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		StartPosition: &msgpb.MsgPosition{Timestamp: postTS},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: postTS},
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 10, LogSize: 16 * meta.MB, MemorySize: 16 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 20, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 20, PartitionId: 30, Channel: "ch-1", FieldId: 101}
	v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 20, 30, "ch-1", 101, 777, 1, "initatt")
	// Snapshot V=1 has a disabled drained group 502 (0 rows, disable_version=1) alongside active group 501.
	v1Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, v1Path, 777, 1, baseTS, []*clusteringpb.GroupState{
		{GroupId: 501, GroupTotalRows: 100000},
		{GroupId: 502, DisableVersion: 1, CrossGroupRatio: 1.0, CrossClusterRatio: 1.0},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
	initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 1)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()

	// 1. Open batch is empty -> MUST NOT trigger an empty Refresh even though disabled group 502 is drained!
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Empty(t, sched.tasks, "empty open delta batch must never trigger Refresh")

	// 2. Append one open delta (V==1, pre-analyze_time sorted L1 drained, open batch non-empty -> first_calibration!).
	action, ok, applyLedger := mt.DeltaLedger().PrepareCommit(scope, 1, 101, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          9001,
		ChangedRows:         500,
	})
	require.True(t, ok)
	require.NoError(t, mt.Catalog.Update(ctx, action))
	applyLedger()

	ctrl.runOnce(ctx, maintenancePatrol)
	require.Len(t, sched.tasks, 1, "first_calibration must schedule standalone clusterRefreshTask")

	rt, ok := sched.tasks[0].(*clusterRefreshTask)
	require.True(t, ok)
	require.Equal(t, taskcommon.ClusterStatsRefresh, rt.GetTaskType())
	expectedRefs, candRefs := ctrl.activeRefreshSnapshots()
	require.Len(t, expectedRefs, 1)
	require.Len(t, candRefs, 1)

	// 3. Concurrently mark segment 2001 as Dropped in Meta (simulating routine MixCompaction + Segment Drop)
	// BEFORE CreateTaskOnWorker runs! The DataViewRef lease + mt.GetSegment lookup MUST succeed without aborting Refresh!
	require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(2001, commonpb.SegmentState_Dropped)))

	worker := session.NewMockCluster(t)
	var firstCandPath string
	worker.EXPECT().CreateClusterRefresh(int64(51), mock.MatchedBy(func(req *workerpb.ClusterRefreshRequest) bool {
		analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(req.GetCandidateSnapshot())
		grpSegs := req.GetGroupSegments()[501].GetSegments()
		return ok &&
			analyzeVer == 777 &&
			req.GetCandidateSnapshot().GetVersion() == 2 &&
			len(grpSegs) == 1 &&
			grpSegs[0].GetSegmentID() == 2001 &&
			len(req.GetSealedDeltaLogIds()) == 1
	}), int64(20), mock.Anything).Run(func(_ int64, req *workerpb.ClusterRefreshRequest, _ int64, _ taskcommon.Resource) {
		firstCandPath = req.GetCandidateSnapshot().GetPath()
	}).Return(nil).Once()

	rt.CreateTaskOnWorker(51, worker, rt.GetTaskResource())
	require.Equal(t, taskcommon.InProgress, rt.GetTaskState())
	require.NotEmpty(t, firstCandPath)

	// 4. Simulate worker loss -> QueryTaskOnWorker resets to Init, and retry rotates attempt UUID while preserving analyze_version=777!
	worker.EXPECT().QueryClusterRefresh(int64(51), mock.Anything).Return(nil, merr.ErrNodeNotFound).Once()
	worker.EXPECT().DropClusterRefresh(int64(51), rt.GetTaskID()).Return(merr.ErrNodeNotFound).Once()
	rt.QueryTaskOnWorker(worker)
	require.Equal(t, taskcommon.Init, rt.GetTaskState())

	var secondCandRef *clusteringpb.ClusterSnapshotRef
	worker.EXPECT().CreateClusterRefresh(int64(52), mock.MatchedBy(func(req *workerpb.ClusterRefreshRequest) bool {
		analyzeVer, ok := metautil.ParseClusterSnapshotRefAnalyzeVersion(req.GetCandidateSnapshot())
		return ok && analyzeVer == 777 && req.GetVersion() == 2 && req.GetCandidateSnapshot().GetPath() != firstCandPath
	}), int64(20), mock.Anything).Run(func(_ int64, req *workerpb.ClusterRefreshRequest, _ int64, _ taskcommon.Resource) {
		secondCandRef = req.GetCandidateSnapshot()
	}).Return(nil).Once()
	rt.CreateTaskOnWorker(52, worker, rt.GetTaskResource())
	require.Equal(t, taskcommon.InProgress, rt.GetTaskState())
	require.NotNil(t, secondCandRef)

	// 5. While Refresh is in flight, a concurrent Shuffle appends a new open delta (logID=9002) to open_*!
	action2, ok2, applyLedger2 := mt.DeltaLedger().PrepareCommit(scope, 1, 102, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          9002,
		ChangedRows:         1200,
	})
	require.True(t, ok2)
	require.NoError(t, mt.Catalog.Update(ctx, action2))
	applyLedger2()

	// Finish Refresh V=2 -> atomic single-transaction publish clears sealed (9001) while preserving open_* (9002)!
	v2Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, secondCandRef.GetPath(), 777, 2, baseTS, []*clusteringpb.GroupState{
		{GroupId: 501, GroupTotalRows: 100500},
	})
	worker.EXPECT().QueryClusterRefresh(int64(52), mock.Anything).Return(&workerpb.ClusterRefreshResult{
		TaskId:            rt.GetTaskID(),
		Version:           2,
		State:             indexpb.JobState_JobStateFinished,
		PublishedSnapshot: v2Ref,
	}, nil).Once()
	worker.EXPECT().DropClusterRefresh(int64(52), rt.GetTaskID()).Return(nil).Once()
	rt.QueryTaskOnWorker(worker)
	require.Equal(t, taskcommon.Finished, rt.GetTaskState())
	rt.DropTaskOnWorker(worker)

	lease, err := mt.DataViewManager.Latest(ctx, 20)
	require.NoError(t, err)
	defer lease.Deref()
	part := dataview.ClusterPartition(lease.DataView(), scope)
	require.Len(t, part.GetClusterStats(), 1)
	require.EqualValues(t, 2, part.GetClusterStats()[0].GetVersion())
	require.Nil(t, mt.DeltaLedger().GetSealedBatch(scope), "sealed batch must be cleared on Refresh V=2 commit")
	openSnap := mt.DeltaLedger().PeekOpenBatch(scope, 2)
	require.Equal(t, 1, openSnap.OpenFileCount, "concurrent open_* delta 9002 must be preserved across Refresh CAS commit")
	require.EqualValues(t, 1200, openSnap.OpenChangedRows)

	expectedAfter, candAfter := ctrl.activeRefreshSnapshots()
	require.Empty(t, expectedAfter)
	require.Empty(t, candAfter)
}

func TestInitClusterMaintenanceHandlesTypedNilAnalyzeInspector(t *testing.T) {
	mt, analyzeMeta, sched, _, _ := setupClusterMaintenanceFixture(t)
	mgr := &CompactionTriggerManager{meta: mt}
	var typedNilInspector *analyze.AnalyzeInspector
	require.NotPanics(t, func() {
		mgr.InitClusterMaintenance(analyzeMeta, sched, typedNilInspector)
	})
	require.NotNil(t, mgr.clusterMaintenance)
}

type lostAckCatalogWrapper struct {
	*datacoordkv.Catalog
	injectLostAck atomic.Bool
}

func (w *lostAckCatalogWrapper) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	err := w.Catalog.Update(ctx, actions...)
	if err == nil && w.injectLostAck.CompareAndSwap(true, false) {
		return predicates.ErrNotMet
	}
	return err
}

func TestClusterRefreshAndInitCASConflictAbortLeaseDerefAndLostAckConvergence(t *testing.T) {
	ctx := context.Background()

	t.Run("RefreshCASConflictRetiresAndDerefsLease", func(t *testing.T) {
		mt, _, sched, ctrl, _ := setupClusterMaintenanceFixture(t)
		schema := &schemapb.CollectionSchema{
			Name: "cas_conflict_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		}
		mt.AddCollection(&meta.CollectionInfo{
			ID:            30,
			Schema:        schema,
			Partitions:    []int64{40},
			VChannelNames: []string{"ch-1"},
		})
		_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
			CollectionID: 30,
			VChannels:    []string{"ch-1"},
		})
		require.NoError(t, err)

		baseTS := tsoutil.ComposeTSByTime(time.Now().Add(-10 * time.Minute))
		postTS := tsoutil.ComposeTSByTime(time.Now().Add(-2 * time.Minute))
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 3001, CollectionID: 30, PartitionID: 40, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 50000,
			ClusterGroupId: 601, ClusterSnapshotVersion: 1,
			StartPosition: &msgpb.MsgPosition{Timestamp: postTS},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: postTS},
			Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 10, LogSize: 16 * meta.MB, MemorySize: 16 * meta.MB}}}},
		})))
		_, err = mt.DataViewManager.RecomputeNow(ctx, 30, mt.LoadableProjection)
		require.NoError(t, err)

		scope := &clusteringpb.ClusterScope{CollectionId: 30, PartitionId: 40, Channel: "ch-1", FieldId: 101}
		v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 30, 40, "ch-1", 101, 888, 1, "initatt")
		v1Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, v1Path, 888, 1, baseTS, []*clusteringpb.GroupState{
			{GroupId: 601, GroupTotalRows: 50000},
		})
		require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))
		unlock := mt.DeltaLedger().LockScope(scope)
		initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 1)
		require.NoError(t, mt.Catalog.Update(ctx, initAct))
		applyInit()
		act, ok, applyCommit := mt.DeltaLedger().PrepareCommit(scope, 1, 201, &model.ClusterDeltaCommit{
			Scope:               scope,
			BaseSnapshotVersion: 1,
			DeltaLogID:          9101,
			ChangedRows:         1000,
		})
		require.True(t, ok)
		require.NoError(t, mt.Catalog.Update(ctx, act))
		applyCommit()
		unlock()

		ctrl.runOnce(ctx, maintenancePatrol)
		require.Len(t, sched.tasks, 1)
		rt := sched.tasks[0].(*clusterRefreshTask)

		worker := session.NewMockCluster(t)
		var candRef *clusteringpb.ClusterSnapshotRef
		worker.EXPECT().CreateClusterRefresh(int64(61), mock.Anything, int64(30), mock.Anything).
			Run(func(_ int64, req *workerpb.ClusterRefreshRequest, _ int64, _ taskcommon.Resource) {
				candRef = req.GetCandidateSnapshot()
			}).Return(nil).Once()
		rt.CreateTaskOnWorker(61, worker, rt.GetTaskResource())
		require.NotNil(t, candRef)

		// Delete ONLY the durable Etcd ledger key while DataView in memory still holds v1Ref so
		// PrepareClusterStatsSnapshot succeeds, forcing Catalog.Update to fail with predicates.ErrNotMet!
		require.NoError(t, mt.Catalog.Update(ctx, metastore.DeleteCollectionClusterDeltaLedgers(30)))

		v2Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, candRef.GetPath(), 888, 2, baseTS, []*clusteringpb.GroupState{
			{GroupId: 601, GroupTotalRows: 51000},
		})
		worker.EXPECT().QueryClusterRefresh(int64(61), mock.Anything).Return(&workerpb.ClusterRefreshResult{
			TaskId:            rt.GetTaskID(),
			Version:           1,
			State:             indexpb.JobState_JobStateFinished,
			PublishedSnapshot: v2Ref,
		}, nil).Once()
		rt.QueryTaskOnWorker(worker)

		// Must retire terminally (JobStateFinished, NOT stay InProgress retrying forever) and release its DataViewRef lease!
		require.Equal(t, taskcommon.Finished, rt.GetTaskState())
		expRefs, candRefs := ctrl.activeRefreshSnapshots()
		require.Empty(t, expRefs)
		require.Empty(t, candRefs)

		// Clear active DataView snapshot, GC historical unleased DataView versions, and verify zero pinned lease remains on v1Ref.Path!
		require.NoError(t, mt.DataViewManager.ClearCollectionClusterStats(ctx, 30))
		require.NoError(t, mt.DataViewManager.GarbageCollect(ctx, 30, 1))
		refReg := mt.DataViewManager.(interface{ ReferencedClusterSnapshots() map[string]bool })
		require.False(t, refReg.ReferencedClusterSnapshots()[v1Ref.GetPath()],
			"CAS conflict retirement must call lease.Deref() so old snapshot is never leaked")
	})

	t.Run("RefreshAndInitLostAckConvergesIdempotently", func(t *testing.T) {
		mt, analyzeMeta, sched, ctrl, _ := setupClusterMaintenanceFixture(t)
		wrappedCat := &lostAckCatalogWrapper{Catalog: mt.Catalog.(*datacoordkv.Catalog)}
		mt.Catalog = wrappedCat
		mt.DataViewManager = dataview.NewManager(wrappedCat, nil)
		analyzeMeta.Catalog = wrappedCat

		schema := &schemapb.CollectionSchema{
			Name: "lost_ack_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		}
		coll := &meta.CollectionInfo{
			ID:            35,
			Schema:        schema,
			Partitions:    []int64{45},
			VChannelNames: []string{"ch-1"},
		}
		mt.AddCollection(coll)
		_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
			CollectionID: 35,
			VChannels:    []string{"ch-1"},
		})
		require.NoError(t, err)

		postTS := tsoutil.ComposeTSByTime(time.Now())
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 3501, CollectionID: 35, PartitionID: 45, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 3000,
			StartPosition: &msgpb.MsgPosition{Timestamp: postTS},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: postTS},
			Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 11, LogSize: 12 * meta.MB, MemorySize: 12 * meta.MB}}}},
		})))
		_, err = mt.DataViewManager.RecomputeNow(ctx, 35, mt.LoadableProjection)
		require.NoError(t, err)

		// 1. Automatic Init completes, and Catalog.Update commits V=1 to Etcd but returns simulated ErrNotMet (lost ack)!
		ctrl.runOnce(ctx, maintenancePatrol)
		require.Len(t, sched.tasks, 1)
		initTaskID := sched.tasks[0].GetTaskID()
		storedInit := analyzeMeta.GetTask(initTaskID)
		scope := &clusteringpb.ClusterScope{CollectionId: 35, PartitionId: 45, Channel: "ch-1", FieldId: 101}
		v1Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, storedInit.GetCandidateSnapshot().GetPath(),
			initTaskID, 1, storedInit.GetAnalyzeTime(), []*clusteringpb.GroupState{
				{GroupId: storedInit.GetClusterGroupIdBegin(), GroupTotalRows: 3000},
			})
		require.NoError(t, analyzeMeta.FinishTask(initTaskID, &workerpb.AnalyzeResult{
			TaskID:            initTaskID,
			State:             indexpb.JobState_JobStateFinished,
			PublishedSnapshot: v1Ref,
		}))

		wrappedCat.injectLostAck.Store(true)
		ctrl.runOnce(ctx, maintenanceWake)
		// Automatic Init must converge idempotently from persisted DataView + Ledger and retire from AnalyzeMeta!
		require.Nil(t, analyzeMeta.GetTask(initTaskID), "automatic Init must still be retired immediately after reconciliation")
		lease, err := mt.DataViewManager.Latest(ctx, 35)
		require.NoError(t, err)
		part := dataview.ClusterPartition(lease.DataView(), scope)
		require.Len(t, part.GetClusterStats(), 1)
		require.EqualValues(t, 1, part.GetClusterStats()[0].GetVersion())
		lease.Deref()
		require.EqualValues(t, 1, mt.DeltaLedger().PeekOpenBatch(scope, 1).ClusterStatsVersion)
	})
}

func TestClusterMaintenanceAutoCompactionToggleAndMultiPartitionManualInit(t *testing.T) {
	ctx := context.Background()
	mt, analyzeMeta, sched, ctrl, _ := setupClusterMaintenanceFixture(t)

	schema := &schemapb.CollectionSchema{
		Name: "auto_toggle_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	coll := &meta.CollectionInfo{
		ID:            60,
		Schema:        schema,
		Partitions:    []int64{70, 71},
		VChannelNames: []string{"ch-1"},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionAutoCompactionKey, Value: "false"},
		},
	}
	mt.AddCollection(coll)
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 60,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	for idx, pid := range []int64{70, 71} {
		require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: int64(6001 + idx), CollectionID: 60, PartitionID: pid, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 3000,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: int64(60 + idx), LogSize: 12 * meta.MB, MemorySize: 12 * meta.MB}}}},
		})))
	}
	_, err = mt.DataViewManager.RecomputeNow(ctx, 60, mt.LoadableProjection)
	require.NoError(t, err)

	// Collection-level autocompaction=false MUST NOT block ClusterStatsInit; firing Meta.NotifyClusterMaintenance schedules Init for BOTH partitions 70 and 71 on maintenanceWake!
	mt.SetClusterMaintenanceNotifier(ctrl.notifyCollection)
	mt.NotifyClusterMaintenance(coll.ID)
	ctrl.runOnce(ctx, maintenanceWake)
	require.Len(t, sched.tasks, 2)
	allTasks := analyzeMeta.GetAllTasks()
	require.Len(t, allTasks, 2)
}

func TestTruncateBlocksCompactedAncestorAndAbortedInitFromPublishingStaleV1(t *testing.T) {
	ctx := context.Background()
	mt, analyzeMeta, _, ctrl, _ := setupClusterMaintenanceFixture(t)

	schema := &schemapb.CollectionSchema{
		Name: "f4_truncate_fence_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            80,
		Schema:        schema,
		Partitions:    []int64{90},
		VChannelNames: []string{"ch-1"},
	})
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 80,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	// Seg 8001 was compacted into 8002 before truncate, and then truncate dropped 8002 (leaving 8001 Dropped + Compacted=true).
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8001, CollectionID: 80, PartitionID: 90, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Dropped, Compacted: true, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 1000,
		DmlPosition: &msgpb.MsgPosition{Timestamp: 100},
		Binlogs:     []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 80010, EntriesNum: 1000}}}},
	})))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8002, CollectionID: 80, PartitionID: 90, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{8001}, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 1000,
		DmlPosition: &msgpb.MsgPosition{Timestamp: 100},
		Binlogs:     []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 80020, EntriesNum: 1000}}}},
	})))
	mt.Segments.RebuildFromStore()
	_, err = mt.DataViewManager.RecomputeNow(ctx, 80, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 80, PartitionId: 90, Channel: "ch-1", FieldId: 101}
	v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 80, 90, "ch-1", 101, 8501, 1, "att1")
	v1Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, v1Path, 8501, 1, 100, []*clusteringpb.GroupState{
		{GroupId: 8502, GroupTotalRows: 1000},
	})

	initTask := &indexpb.AnalyzeTask{
		TaskID:            8501,
		CollectionID:      80,
		PartitionID:       90,
		FieldID:           101,
		SegmentIDs:        []int64{8001},
		Scope:             scope,
		CandidateSnapshot: v1Ref,
		PublishedSnapshot: v1Ref,
		State:             indexpb.JobState_JobStateFinished,
	}
	require.NoError(t, analyzeMeta.AddAnalyzeTask(initTask))

	// Before truncate: 8001 -> 8002 (healthy) => initInputsNotTruncated is true.
	require.True(t, ctrl.initInputsNotTruncated(ctx, initTask))

	// TruncateChannelByTime drops healthy 8002 while 8001 stays Dropped + Compacted=true!
	require.NoError(t, mt.TruncateChannelByTime(ctx, "ch-1", 200))
	require.False(t, ctrl.initInputsNotTruncated(ctx, initTask),
		"compacted ancestor whose descendants were truncated must NOT be treated as live")

	require.False(t, ctrl.reconcileOneInitTask(ctx, initTask))
	lease, err := mt.DataViewManager.Latest(ctx, 80)
	require.NoError(t, err)
	require.Empty(t, dataview.ClusterPartition(lease.DataView(), scope).GetClusterStats())
	lease.Deref()

	// Even if a healthy segment exists, an aborted/deleted AnalyzeTask MUST NEVER publish V=1!
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 8003, CollectionID: 80, PartitionID: 90, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, CompactionFrom: []int64{8002}, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 1000,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 80030, EntriesNum: 1000}}}},
	})))
	mt.Segments.RebuildFromStore()
	abortedTask := &indexpb.AnalyzeTask{
		TaskID:            8510,
		CollectionID:      80,
		PartitionID:       90,
		FieldID:           101,
		SegmentIDs:        []int64{8001},
		Scope:             scope,
		CandidateSnapshot: v1Ref,
		PublishedSnapshot: v1Ref,
		State:             indexpb.JobState_JobStateFinished,
	}
	require.NoError(t, analyzeMeta.AddAnalyzeTask(abortedTask))
	require.True(t, ctrl.initInputsNotTruncated(ctx, abortedTask), "transitive healthy grandchild 8003 must be detected")

	require.NoError(t, analyzeMeta.AbortClusterTask(ctx, 8510, scope, nil))
	require.False(t, ctrl.reconcileOneInitTask(ctx, abortedTask))
	lease2, err := mt.DataViewManager.Latest(ctx, 80)
	require.NoError(t, err)
	require.Empty(t, dataview.ClusterPartition(lease2.DataView(), scope).GetClusterStats(),
		"aborted/deleted AnalyzeTask must never commit V=1 onto truncated DataView")
	lease2.Deref()
}

func TestClusterRefreshAbortDuringCreateTaskOnWorkerDropsWorkerAndHoldsLeaseUntilDropped(t *testing.T) {
	ctx := context.Background()
	mt, _, _, ctrl, _ := setupClusterMaintenanceFixture(t)

	schema := &schemapb.CollectionSchema{
		Name: "f10_refresh_abort_race_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            91,
		Schema:        schema,
		Partitions:    []int64{92},
		VChannelNames: []string{"ch-1"},
	})
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 91,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 9101, CollectionID: 91, PartitionID: 92, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 1000,
		ClusterGroupId: 501, ClusterSnapshotVersion: 1,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 91010, EntriesNum: 1000}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 91, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 91, PartitionId: 92, Channel: "ch-1", FieldId: 101}
	v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 91, 92, "ch-1", 101, 1, 1, "att1")
	v1Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, v1Path, 1, 1, 100, []*clusteringpb.GroupState{
		{GroupId: 501, GroupTotalRows: 1000},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v1Ref))

	lease, err := mt.DataViewManager.Latest(ctx, 91)
	require.NoError(t, err)
	require.True(t, mt.DataViewManager.ReferencedClusterSnapshots()[v1Path], "active refresh lease must pin v1Path")

	candRef := &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 2,
		Path:    metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 91, 92, "ch-1", 101, 1, 2, "att2"),
	}
	sealed := &clusteringpb.SealedDeltaBatchProto{
		ClusterStatsVersion: 1,
		MinInflightVersion:  1,
		DeltaLogIds:         []int64{7101},
	}
	rt := newClusterRefreshTask(9555, 9600, scope, v1Ref, candRef, sealed, lease, mt, nil)
	ctrl.mu.Lock()
	ctrl.inFlightRefreshes[meta.MakeClusterScopeKey(scope)] = rt
	ctrl.mu.Unlock()

	createEntered := make(chan struct{})
	releaseCreate := make(chan struct{})
	dropEntered := make(chan struct{})
	releaseDrop := make(chan struct{})
	var dropCalled atomic.Bool

	mockCluster := session.NewMockCluster(t)
	mockCluster.EXPECT().CreateClusterRefresh(int64(7), mock.Anything, int64(91), mock.Anything).RunAndReturn(
		func(int64, *workerpb.ClusterRefreshRequest, int64, taskcommon.Resource) error {
			close(createEntered)
			<-releaseCreate
			return nil
		},
	).Once()
	mockCluster.EXPECT().DropClusterRefresh(int64(7), int64(9555)).RunAndReturn(
		func(int64, int64) error {
			dropCalled.Store(true)
			close(dropEntered)
			<-releaseDrop
			return nil
		},
	).Once()

	createDone := make(chan struct{})
	go func() {
		defer close(createDone)
		rt.CreateTaskOnWorker(7, mockCluster, rt.GetTaskResource())
	}()

	<-createEntered
	// Drop collection DataView + abort tasks while CreateClusterRefresh RPC is in flight!
	_, err = mt.DataViewManager.OnDropCollection(ctx, 91)
	require.NoError(t, err)
	ctrl.abortCollectionTasks(ctx, 91)
	require.True(t, mt.DataViewManager.ReferencedClusterSnapshots()[v1Path],
		"DataViewRef lease must remain held while in-flight CreateClusterRefresh has not yet dropped on worker")

	close(releaseCreate)
	<-dropEntered
	require.True(t, dropCalled.Load(), "aborted CreateTaskOnWorker must drop task on DataNode")
	require.True(t, mt.DataViewManager.ReferencedClusterSnapshots()[v1Path],
		"DataViewRef lease must remain held until DropClusterRefresh finishes on worker")

	close(releaseDrop)
	<-createDone
	require.False(t, mt.DataViewManager.ReferencedClusterSnapshots()[v1Path],
		"DataViewRef lease must be released once DropClusterRefresh completes")
}

func TestClusterRefreshL2ConvergenceGateAnd512FileEscapeValve(t *testing.T) {
	ctx := context.Background()
	mt, _, sched, ctrl, _ := setupClusterMaintenanceFixture(t)
	ctm := ctrl.compactionTaskMeta
	require.NotNil(t, ctm)

	schema := &schemapb.CollectionSchema{
		Name: "refresh_l2_gate_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            95,
		Schema:        schema,
		Partitions:    []int64{45},
		VChannelNames: []string{"ch-1"},
	})
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 95,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	baseTS := tsoutil.ComposeTSByTime(time.Now().Add(-10 * time.Minute))
	postTS := tsoutil.ComposeTSByTime(time.Now().Add(-2 * time.Minute))
	// Group 701 is marked for repair in V=2 (CrossGroupRatio=0.25 >= 0.05) and still has a V=1 segment (seg 9501)!
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 9501, CollectionID: 95, PartitionID: 45, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L2, IsSorted: true, NumOfRows: 100000,
		ClusterGroupId: 701, ClusterSnapshotVersion: 1,
		StartPosition: &msgpb.MsgPosition{Timestamp: postTS},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: postTS},
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 10, LogSize: 16 * meta.MB, MemorySize: 16 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 95, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 95, PartitionId: 45, Channel: "ch-1", FieldId: 101}
	v2Path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 95, 45, "ch-1", 101, 888, 2, "v2att")
	v2Ref := writeMaintenanceVectorSnapshot(t, mt.ChunkManager, scope, v2Path, 888, 2, baseTS, []*clusteringpb.GroupState{
		{GroupId: 701, TotalCentroids: 2, GroupTotalRows: 100000, CrossGroupRatio: 0.25, CrossClusterRatio: 0.25},
	})
	require.NoError(t, mt.DataViewManager.UpdateClusterStatsSnapshot(ctx, nil, v2Ref))

	unlock := mt.DeltaLedger().LockScope(scope)
	initAct, applyInit := mt.DeltaLedger().PrepareInitAction(scope, 2)
	require.NoError(t, mt.Catalog.Update(ctx, initAct))
	applyInit()
	// Commit 25,000 changed rows (25% >= 15% and >= 10,000): exceeds delta_threshold!
	act, ok, applyCommit := mt.DeltaLedger().PrepareCommit(scope, 2, 301, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 2,
		DeltaLogID:          9201,
		ChangedRows:         25000,
	})
	require.True(t, ok)
	require.NoError(t, mt.Catalog.Update(ctx, act))
	applyCommit()
	unlock()

	// 1. Ratio trigger MUST be gated while group 701 still has an unconverged V=1 segment!
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Empty(t, sched.tasks, "delta_threshold Refresh must wait for L2 repair group 701 to converge")

	// 2. Upgrade seg 9501 to V=2, BUT keep an active L2 Shuffle plan in CompactionTaskMeta -> STILL gated!
	mt.Segments.GetSegment(9501).ClusterSnapshotVersion = 2
	require.True(t, ctm.AdmitClusterShuffle(scope, 4444, 701))
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Empty(t, sched.tasks, "delta_threshold Refresh must wait while an active L2 Shuffle task is in flight")

	// 3. Escape valve: when maxPendingDeltaFiles is hit (set to 1), Refresh bypasses L2 convergence gate!
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.ClusterIndexMaxPendingDeltaFiles.Key, "1")
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Len(t, sched.tasks, 1, "delta_file_cap escape valve must bypass L2 convergence gate")
}

func TestClusterStatsRefreshTaskResourceReservesCentroidWorkspace(t *testing.T) {
	paramtable.Init()
	resBase := taskresource.ClusterStatsRefresh(1<<30, 0, 0)
	require.GreaterOrEqual(t, resBase.Memory, int64(1<<30))

	// 100,000 centroids * 1,536 dim: FP32 centroids (614 MB) + FP64 accumulator (1.23 GB) + HeadIndex/flat copy (653 MB)
	// plus 1 GiB segment transient working set -> must reserve > 3 GiB.
	resLarge := taskresource.ClusterStatsRefresh(1<<30, 100000, 1536)
	require.Greater(t, resLarge.Memory, int64(3*(1<<30)))
}

func TestClusterInitAndRefreshDecoupledFromCompactionSwitchesAndScalarSegmentChange(t *testing.T) {
	ctx := context.Background()
	mt, am, sched, ctrl, shuffleCalls := setupClusterMaintenanceFixture(t)

	// Turn OFF all three compaction switches AND dataCoord.segmentChange.enabled!
	pt := paramtable.Get()
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "false")
	pt.Save(pt.DataCoordCfg.SegmentChangeEnabled.Key, "false")

	scalarSchema := &schemapb.CollectionSchema{
		Name: "scalar_decoupled_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionAutoCompactionKey, Value: "false"},
		},
	}
	coll := &meta.CollectionInfo{
		ID:            121,
		Schema:        scalarSchema,
		Partitions:    []int64{221},
		VChannelNames: []string{"ch-1"},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.CollectionAutoCompactionKey, Value: "false"},
		},
	}
	mt.AddCollection(coll)
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 121,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)

	segTS := tsoutil.ComposeTSByTime(time.Now().Add(-5 * time.Minute))
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 12101, CollectionID: 121, PartitionID: 221, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 50000,
		StartPosition: &msgpb.MsgPosition{Timestamp: segTS},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: segTS},
		Binlogs:       []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 12 * meta.MB, MemorySize: 12 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 121, mt.LoadableProjection)
	require.NoError(t, err)

	// 1. Scalar ClusterStatsInit MUST schedule even when EnableCompaction=false, EnableAutoCompaction=false,
	// collection.autocompaction.enabled=false, and SegmentChangeEnabled=false!
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Len(t, sched.tasks, 1, "Scalar ClusterStatsInit must schedule independently of compaction switches and SegmentChangeEnabled")
	require.Zero(t, shuffleCalls.Load(), "ClusterShuffleCompaction must NOT dispatch while compaction switches are disabled")

	// Simulate Init finishing and publishing V=1 snapshot while compaction switches remain false.
	var initTask *indexpb.AnalyzeTask
	for _, task := range am.GetAllTasks() {
		initTask = task
	}
	require.NotNil(t, initTask)
	scope := &clusteringpb.ClusterScope{CollectionId: 121, PartitionId: 221, Channel: "ch-1", FieldId: 101}
	v1Ref := writeMaintenanceScalarSnapshot(t, mt.ChunkManager, scope, initTask.GetCandidateSnapshot().GetPath(), initTask.GetTaskID(), 1, segTS, []*clusteringpb.GroupState{
		{GroupId: initTask.GetClusterGroupIdBegin(), GroupTotalRows: 50000},
	})
	require.NoError(t, am.FinishTask(initTask.GetTaskID(), &workerpb.AnalyzeResult{
		TaskID:            initTask.GetTaskID(),
		State:             indexpb.JobState_JobStateFinished,
		PublishedSnapshot: v1Ref,
	}))
	sched.tasks = nil

	// Move segment to L2 so pre-analyze_time L1 gate is satisfied for V=1 -> V=2 first_calibration Refresh,
	// and commit a delta batch to DeltaLedger.
	mt.Segments.GetSegment(12101).Level = datapb.SegmentLevel_L2
	mt.Segments.GetSegment(12101).ClusterGroupId = initTask.GetClusterGroupIdBegin()
	mt.Segments.GetSegment(12101).ClusterSnapshotVersion = 1

	// Reconcile V=1 publish while compaction switches remain false -> Shuffle STILL must not dispatch!
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Zero(t, shuffleCalls.Load(), "post-Init Shuffle must stay deferred while compaction switches are false")

	unlock := mt.DeltaLedger().LockScope(scope)
	act, ok, applyCommit := mt.DeltaLedger().PrepareCommit(scope, 1, 501, &model.ClusterDeltaCommit{
		Scope:               scope,
		BaseSnapshotVersion: 1,
		DeltaLogID:          9901,
		ChangedRows:         500,
	})
	require.True(t, ok)
	require.NoError(t, mt.Catalog.Update(ctx, act))
	applyCommit()
	unlock()

	// 2. ClusterStatsRefresh MUST schedule independently when compaction switches are all false!
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Len(t, sched.tasks, 1, "ClusterStatsRefresh must schedule independently when compaction switches are false")
	require.Zero(t, shuffleCalls.Load(), "Shuffle must still respect compaction switches")

	// 3. Re-enabling global compaction switches allows pending post-Init Shuffle notification to dispatch!
	pt.Save(pt.DataCoordCfg.EnableCompaction.Key, "true")
	pt.Save(pt.DataCoordCfg.EnableAutoCompaction.Key, "true")
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Greater(t, shuffleCalls.Load(), int64(0), "Shuffle must dispatch once compaction switches are enabled")
}

func TestVectorClusterInitRequiresExplicitIndexMetricType(t *testing.T) {
	ctx := context.Background()
	mt, _, sched, ctrl, _ := setupClusterMaintenanceFixture(t)

	vecSchema := &schemapb.CollectionSchema{
		Name: "vec_missing_metric_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
			},
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            131,
		Schema:        vecSchema,
		Partitions:    []int64{231},
		VChannelNames: []string{"ch-1"},
	})
	_, err := mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{
		CollectionID: 131,
		VChannels:    []string{"ch-1"},
	})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 13101, CollectionID: 131, PartitionID: 231, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 50000,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 12 * meta.MB, MemorySize: 12 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 131, mt.LoadableProjection)
	require.NoError(t, err)

	// Seed an index lacking metric_type -> Init MUST NOT fall back to L2 or schedule!
	require.NoError(t, ctrl.indexMeta.CreateIndex(ctx, &model.Index{
		CollectionID: 131,
		FieldID:      101,
		IndexID:      8801,
		IndexName:    "missing_metric_idx",
		IndexParams: []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "HNSW"},
		},
	}))
	ctrl.runOnce(ctx, maintenancePatrol)
	require.Empty(t, sched.tasks, "Vector ClusterStatsInit must not fall back to L2 when index lacks metric_type")
}
