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

package datacoord

import (
	"context"
	"testing"

	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/stretchr/testify/mock"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestClusterSortRetrySurvivesDisableAndRestart(t *testing.T) {
	ctx := t.Context()
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")
	m, trained := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, trained, meta.NewMockAllocator(t)))
	g, l1 := reserveShuffleFromL1(t, m, trained.Cluster.PublishedSnapshot)
	private := proto.Clone(l1).(*datapb.SegmentInfo)
	private.ID, private.Level, private.IsSorted = 1101, datapb.SegmentLevel_L2, false
	staged, err := m.MaterializeClusterAttempt(ctx, g, []*meta.SegmentInfo{meta.NewSegmentInfo(private)})
	require.NoError(t, err)
	require.NoError(t, Params.Save(Params.DataCoordCfg.EnableSortCompaction.Key, "false"))
	_, err = m.FinalizeClusterAttempt(ctx, staged, g.Cluster.CandidateSnapshot)
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "the admitted parent's Sort requirement survives a live disable")
	job := &datapb.CompactionTask{PlanID: 912, CollectionID: 10, PartitionID: 100, Channel: "ch", Type: datapb.CompactionType_SortCompaction,
		Schema: readinessVectorSchema(), PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 1102, End: 1103}, InputSegments: []int64{1101}}
	handler := meta.NewNMockHandler(t)
	handler.EXPECT().GetCollection(mock.Anything, int64(10)).Return(m.GetCollection(10), nil)
	single := policy.NewSingleCompactionPolicy(m, nil, meta.NewMockAllocator(t), handler)
	require.NotNil(t, single.TriggerSegmentSortCompaction(ctx, 1101), "retry planning uses the admitted policy with the live switch off")
	require.True(t, m.ReserveGroupSort(job))
	// Interrupt the catalog retry before the group update commits. The old
	// claim and in-memory ownership must agree until the same cleanup retries.
	originalCatalog, originalCtx := m.Catalog, m.Ctx
	failedCatalog := mocks.NewDataCoordCatalog(t)
	failedCtx, cancel := context.WithCancel(ctx)
	failedCatalog.EXPECT().Update(mock.Anything, mock.Anything).Run(func(_ context.Context, _ ...metastore.UpdateAction) { cancel() }).Return(context.Canceled).Once()
	m.Catalog, m.Ctx = failedCatalog, failedCtx
	require.Error(t, m.ReleaseClusterSortClaim(job))
	require.True(t, m.IsSegmentCompacting(1101))
	require.Contains(t, m.GetSegmentChangeGroup(ctx, 10, g.GroupID).Cluster.PendingSorts, job.PlanID)
	m.Catalog, m.Ctx = originalCatalog, originalCtx
	// Crash after the group retired the claim but before the child checkpoint.
	// The next cleanup must recognize that a replacement owns the input.
	taskCatalog := mocks.NewDataCoordCatalog(t)
	taskCatalog.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).Return(context.DeadlineExceeded).Once()
	job.State = datapb.CompactionTaskState_failed
	failed := ctask.NewMixCompactionTask(job, nil, m, ctask.NewCompactionTaskMetaOverCatalog(taskCatalog), nil)
	require.False(t, failed.Clean())
	reloaded := reloadSegmentChangeMeta(t, m)
	reloaded.AddCollection(m.GetCollection(10))
	reloaded.DataViewManager, reloaded.ChunkManager = m.DataViewManager, m.ChunkManager
	g = reloaded.GetSegmentChangeGroup(ctx, 10, g.GroupID)
	require.Empty(t, g.Cluster.PendingSorts)
	require.Contains(t, g.Cluster.UnusedOutputIDs, int64(1102))
	require.True(t, reloaded.GroupSortCandidates(10)[1101])
	require.False(t, reloaded.ReserveGroupSort(job), "late re-admission is fenced")
	_, err = reloaded.CompleteCompactionMutation(ctx, job, &datapb.CompactionPlanResult{PlanID: 912, Segments: []*datapb.CompactionSegment{{SegmentID: 1102, IsSorted: true}}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	retry := proto.Clone(job).(*datapb.CompactionTask)
	retry.ClusterOwnerPlanId, retry.ClusterAttempt, retry.PlanID, retry.PreAllocatedSegmentIDs = 0, 0, 913, &datapb.IDRange{Begin: 1103, End: 1104}
	require.True(t, reloaded.ReserveGroupSort(retry))
	taskCatalog.EXPECT().SaveCompactionTask(mock.Anything, mock.Anything).Return(nil).Once()
	recoveredChild := ctask.NewMixCompactionTask(job, nil, reloaded, ctask.NewCompactionTaskMetaOverCatalog(taskCatalog), nil)
	require.True(t, recoveredChild.Clean())
	require.True(t, reloaded.IsSegmentCompacting(1101))
	_, err = reloaded.CompleteCompactionMutation(ctx, retry, &datapb.CompactionPlanResult{PlanID: 913, Segments: []*datapb.CompactionSegment{{SegmentID: 1103, IsSorted: true}}})
	require.NoError(t, err)
	final, err := reloaded.FinalizeClusterAttempt(ctx, reloaded.GetSegmentChangeGroup(ctx, 10, g.GroupID), g.Cluster.ExpectedSnapshot)
	require.NoError(t, err)
	require.True(t, final.Cluster.Finalized)
	_, err = reloaded.CompleteCompactionMutation(ctx, job, &datapb.CompactionPlanResult{PlanID: job.PlanID, Segments: []*datapb.CompactionSegment{{SegmentID: 1103, IsSorted: true}}})
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "a retired child's late result cannot impersonate its replacement")
}

func TestL0QueuesDuringExclusivePublication(t *testing.T) {
	ctx := t.Context()
	m, g := seedClusterPublication(t)
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.CompactionTaskQueueCapacity, "1")
	ci := compaction.NewSegmentChangeTestInspector(t, m, meta.NewMockAllocator(t))
	filler := ctask.NewMixCompactionTask(&datapb.CompactionTask{PlanID: 1700, Channel: g.VChannel, PartitionID: g.PartitionID, Type: datapb.CompactionType_MixCompaction}, nil, m, nil, nil)
	require.NoError(t, ci.EnqueueForTest(filler))
	for _, id := range []int64{4200, 4201} {
		require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: id, CollectionID: g.CollectionID, PartitionID: g.PartitionID, InsertChannel: g.VChannel, State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0})))
	}
	p := &datapb.CompactionTask{PlanID: 1731, TriggerID: 1731, CollectionID: g.CollectionID, PartitionID: g.PartitionID, Channel: g.VChannel, Type: datapb.CompactionType_Level0DeleteCompaction, InputSegments: []int64{4200}, State: datapb.CompactionTaskState_pipelining}
	require.NoError(t, ci.EnqueueCompaction(p), "first admitted delete keeps its age even at capacity during an exclusive publication")
	newer := proto.Clone(p).(*datapb.CompactionTask)
	newer.PlanID, newer.TriggerID, newer.InputSegments = 1732, 1732, []int64{4201}
	require.ErrorContains(t, ci.EnqueueCompaction(newer), "queue is full", "only one overflow admission per channel")
	require.False(t, m.IsSegmentCompacting(4201))
	require.Zero(t, ci.GetCompactionTasksNumBySignalID(newer.TriggerID))
	require.Empty(t, ci.ScheduleForTest())
	require.Equal(t, 2, ci.QueueLenForTest())
	// The pending delete is durably distinguishable from the rejected one.
	recovered := compaction.NewSegmentChangeTestInspector(t, reloadSegmentChangeMeta(t, m), meta.NewMockAllocator(t))
	require.NoError(t, recovered.LoadMeta())
	require.Equal(t, 1, recovered.QueueLenForTest())
}

func TestClusterSortAdmissionWithoutSortSurvivesEnable(t *testing.T) {
	ctx := t.Context()
	m, trained := seedClusterPublication(t)
	require.NoError(t, m.PublishGroup(ctx, trained, meta.NewMockAllocator(t)))
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "false")
	g, l1 := reserveShuffleFromL1(t, m, trained.Cluster.PublishedSnapshot)
	private := proto.Clone(l1).(*datapb.SegmentInfo)
	private.ID, private.Level, private.IsSorted = 1101, datapb.SegmentLevel_L2, false
	staged, err := m.MaterializeClusterAttempt(ctx, g, []*meta.SegmentInfo{meta.NewSegmentInfo(private)})
	require.NoError(t, err)
	require.NoError(t, Params.Save(Params.DataCoordCfg.EnableSortCompaction.Key, "true"))
	changed := staged.Clone()
	changed.Cluster.SortRequired = proto.Bool(true)
	require.ErrorIs(t, m.UpdateSegmentChangeGroup(ctx, changed), merr.ErrDataIntegrity)
	require.False(t, m.SegmentRequiresSort(1101, true))
	require.Contains(t, m.UnsortedStatsMembers(10), int64(1101))
	require.False(t, m.PrepareGroupReadiness(m.GetCollection(10), staged).RequireSorted)
	require.NotContains(t, m.GroupSortCandidates(10), int64(1101))
	_, err = m.FinalizeClusterAttempt(ctx, staged, g.Cluster.CandidateSnapshot)
	require.NoError(t, err)
}
