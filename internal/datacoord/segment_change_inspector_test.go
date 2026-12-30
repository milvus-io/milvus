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
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/dataview"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// seedStagedInspectorMeta builds a meta with one STAGED group whose member
// (1001) is Flushed, sorted, invisible and has binlogs — ready under the
// default config (no index on the collection, no text/JSON stats). The member
// can be mutated via opts to force a specific not-ready condition.
func seedStagedInspectorMeta(t *testing.T, memberOpts ...func(*meta.SegmentInfo)) (*meta.Meta, *model.SegmentChangeGroup) {
	return seedStagedInspectorGroup(t, nil, memberOpts...)
}

func seedStagedInspectorGroup(t *testing.T, configure func(*model.SegmentChangeGroup), memberOpts ...func(*meta.SegmentInfo)) (*meta.Meta, *model.SegmentChangeGroup) {
	t.Helper()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()
	m.AddCollection(&meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema()})

	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
		NumOfRows: 42, IsSorted: true,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
	})
	for _, opt := range memberOpts {
		opt(seg)
	}
	require.NoError(t, m.AddSegment(ctx, seg))

	group := &model.SegmentChangeGroup{
		GroupID: 1, Source: model.SegmentChangeSourceMixCompaction, CollectionID: 10, PartitionID: 100,
		State: model.SegmentChangeStateStaged, NewSegmentIDs: []int64{1001}, CreateTS: time.Now().Unix(),
	}
	if configure != nil {
		configure(group)
	}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))
	return m, group
}

func TestSegmentChangeInspector_StagedToReady(t *testing.T) {
	m, group := seedStagedInspectorMeta(t)
	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.evaluateStaged(context.Background(), group)

	got := m.GetSegmentChangeGroup(context.Background(), 10, 1)
	require.NotNil(t, got)
	require.Equal(t, model.SegmentChangeStateReady, got.State)
	require.NotZero(t, got.ReadyTS)
}

func TestSegmentChangeInspector_StagedNotReady(t *testing.T) {
	m, group := seedStagedInspectorMeta(t, func(seg *meta.SegmentInfo) { seg.IsSorted = false })
	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.evaluateStaged(context.Background(), group)

	got := m.GetSegmentChangeGroup(context.Background(), 10, 1)
	require.Equal(t, model.SegmentChangeStateStaged, got.State, "unsorted member stays staged while sort is enabled")
}

func TestSegmentChangeInspector_PKLookupFailure(t *testing.T) {
	for _, tc := range []struct {
		name, mode, enableSort string
		wantReplacement        bool
	}{
		{"sort fallback", "either", "true", true},
		{"sort disabled", "either", "false", false},
		{"strict", "pk_indexed", "true", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentPKReadyPolicy, tc.mode)
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, tc.enableSort)
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
			mt, task, result := seedMixProducer(t)
			result.Segments[0].IsSorted = false
			_, err := mt.CompleteCompactionMutation(t.Context(), task, result)
			require.NoError(t, err)
			row := &model.SegmentIndex{
				CollectionID: 10, SegmentID: 1001, IndexID: -1, BuildID: 42,
				IndexType: "STL_SORT", IndexState: commonpb.IndexState_Failed, FailReason: "missing artifact",
			}
			mt.IndexCatalog = newReadinessIndexMeta(10, nil, map[int64][]*model.SegmentIndex{1001: {row}})
			inspector := newSegmentChangeInspector(t.Context(), mt, meta.NewMockAllocator(t))
			seg := mt.GetSegment(t.Context(), 1001)
			pk := meta.NewPKLookupPolicy(mt.GetCollection(10))
			require.Equal(t, tc.wantReplacement, meta.EnableSortCompaction() && pk.AllowsSort(seg, mt.IndexCatalog))
			inspector.checkGroup(t.Context(), task.PlanID)
			current := mt.GetSegmentChangeGroup(t.Context(), 10, task.PlanID)
			require.ElementsMatch(t, task.InputSegments, segmentChangeViewIDs(t, mt))
			if tc.wantReplacement {
				require.Equal(t, model.SegmentChangeStateStaged, current.State)
				require.True(t, mt.GroupSortCandidates(10)[1001])
				task.Type = datapb.CompactionType_SortCompaction
				task.PlanID = 5001
				task.InputSegments = []int64{1001}
				result.PlanID = task.PlanID
				result.Segments[0].SegmentID = 1101
				result.Segments[0].IsSorted = true
				require.True(t, mt.ReserveGroupSort(task))
				_, err = mt.CompleteCompactionMutation(t.Context(), task, result)
				require.NoError(t, err)
				inspector.checkGroup(t.Context(), current.GroupID)
				require.Equal(t, []int64{1101}, segmentChangeViewIDs(t, mt))
			} else {
				require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(t.Context(), 1001).GetState())
				require.Equal(t, model.SegmentChangeStateFailed, current.State)
				require.Contains(t, current.FailReason, row.FailReason)
			}
		})
	}
}

func TestSegmentChangeInspector_StagedTimeoutAborts(t *testing.T) {
	Params.Save(Params.DataCoordCfg.SegmentChangeStagingTimeout.Key, "1")
	defer Params.Reset(Params.DataCoordCfg.SegmentChangeStagingTimeout.Key)

	m, group := seedStagedInspectorMeta(t, func(seg *meta.SegmentInfo) { seg.IsSorted = false })
	group.CreateTS = time.Now().Unix() - 100
	// Persist the old CreateTS so the transition merge does not zero it.
	require.NoError(t, m.UpdateSegmentChangeGroup(context.Background(), group))

	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.evaluateStaged(context.Background(), group)

	got := m.GetSegmentChangeGroup(context.Background(), 10, 1)
	require.Equal(t, model.SegmentChangeStateAborted, got.State)
	require.Contains(t, got.FailReason, "staging timeout")
}

func TestSegmentChangeInspector_ProducerOwnedWaitDoesNotTimeOut(t *testing.T) {
	for _, source := range []model.SegmentChangeSource{model.SegmentChangeSourceClustering, model.SegmentChangeSourceCopySegment, model.SegmentChangeSourceExternalRefresh} {
		t.Run(source.String(), func(t *testing.T) {
			m, group := seedStagedInspectorMeta(t, func(seg *meta.SegmentInfo) { seg.IsSorted = false })
			group.Source = source
			group.CreateTS = time.Now().Add(-2 * time.Hour).Unix()
			i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
			i.evaluateStaged(context.Background(), group)
			require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(context.Background(), 10, 1).State)
		})
	}
}

func TestSegmentChangeInspector_MemberDroppedFails(t *testing.T) {
	m, group := seedStagedInspectorMeta(t)
	require.NoError(t, m.UpdateSegmentsInfo(context.Background(), meta.UpdateStatusOperator(1001, commonpb.SegmentState_Dropped)))

	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.evaluateStaged(context.Background(), group)

	got := m.GetSegmentChangeGroup(context.Background(), 10, 1)
	require.Equal(t, model.SegmentChangeStateFailed, got.State)
	require.Contains(t, got.FailReason, "externally dropped")
}

func TestSegmentChangeInspector_SchemaFenceFails(t *testing.T) {
	// C23: a schema bump while staged is unconvergeable — fail immediately
	// instead of waiting out the staging timeout.
	m, group := seedStagedInspectorMeta(t, func(seg *meta.SegmentInfo) { seg.SchemaVersion = 1 })
	m.GetCollection(10).Schema.Version = 2

	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.evaluateStaged(context.Background(), group)

	got := m.GetSegmentChangeGroup(context.Background(), 10, 1)
	require.Equal(t, model.SegmentChangeStateFailed, got.State)
	require.Contains(t, got.FailReason, "schema version behind")
}

func TestSegmentChangeInspector_ReadyPublishes(t *testing.T) {
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ready := seedPublishMeta(t, m, model.SegmentChangeSourceMixCompaction)

	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.tryPublish(context.Background(), ready)

	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(context.Background(), 10, 1).State)
	member := m.GetSegment(context.Background(), 1001)
	require.False(t, member.GetIsInvisible())
	parent := m.GetSegment(context.Background(), 2001)
	require.Equal(t, commonpb.SegmentState_Dropped, parent.GetState())
}

func TestSegmentChangeInspector_ReadyMemberDroppedFails(t *testing.T) {
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ready := seedPublishMeta(t, m, model.SegmentChangeSourceMixCompaction)
	require.NoError(t, m.UpdateSegmentsInfo(context.Background(), meta.UpdateStatusOperator(1001, commonpb.SegmentState_Dropped)))

	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.tryPublish(context.Background(), ready)

	got := m.GetSegmentChangeGroup(context.Background(), 10, 1)
	require.Equal(t, model.SegmentChangeStateFailed, got.State)
	require.Contains(t, got.FailReason, "publish failed")
}

func TestSegmentChangeInspector_CollectionDroppedAborts(t *testing.T) {
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()

	dataViewCatalog := m.Catalog
	dv := dataview.NewManager(dataViewCatalog, nil)
	m.DataViewManager = dv
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)

	ready := seedPublishMeta(t, m, model.SegmentChangeSourceMixCompaction)
	_, err = dv.OnDropCollection(ctx, 10)
	require.NoError(t, err)

	i := newSegmentChangeInspector(ctx, m, meta.NewMockAllocator(t))
	i.tryPublish(ctx, ready)

	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.Equal(t, model.SegmentChangeStateAborted, got.State)
}

func TestSegmentChangeInspector_NilMetaNoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	i := newSegmentChangeInspector(ctx, nil, nil)
	require.NotPanics(t, i.Start)
	i.Stop()
	cancel()
}

func TestSegmentChangeInspector_CheckAllGroups(t *testing.T) {
	m, _ := seedStagedInspectorMeta(t)
	i := newSegmentChangeInspector(context.Background(), m, meta.NewMockAllocator(t))
	i.checkAllGroups(context.Background())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(context.Background(), 10, 1).State)
}

func TestSegmentChangeInspector_FailFastSkipsWaitingMembers(t *testing.T) {
	// F4: the unconvergeable scan must run before the wait scan. Member 1001 is
	// merely converging (unsorted, waits on the sort term) while member 1002 is
	// schema-behind; the C23 fail-fast must fire THIS round, not after 1001
	// converges.
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()
	m.AddCollection(&meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema()})

	for _, seg := range []*meta.SegmentInfo{
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
			NumOfRows: 42, IsSorted: false,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 1}}}},
		}),
		meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1002, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsInvisible: true,
			NumOfRows: 42, IsSorted: true,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 2}}}},
		}),
	} {
		require.NoError(t, m.AddSegment(ctx, seg))
	}
	m.GetCollection(10).Schema.Version = 2 // member 1002's SchemaVersion (0) is behind

	group := &model.SegmentChangeGroup{
		GroupID: 1, Source: model.SegmentChangeSourceMixCompaction, CollectionID: 10, PartitionID: 100,
		State: model.SegmentChangeStateStaged, NewSegmentIDs: []int64{1001, 1002}, CreateTS: time.Now().Unix(),
	}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, group))

	i := newSegmentChangeInspector(ctx, m, meta.NewMockAllocator(t))
	i.evaluateStaged(ctx, group)

	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.Equal(t, model.SegmentChangeStateFailed, got.State, "C23 must fail-fast despite an earlier waiting member")
	require.Contains(t, got.FailReason, "schema version behind")
}

func TestSegmentChangeInspector_UnconvergeableNoFootprint(t *testing.T) {
	// F3: a member with no data footprint can never be published — the publish
	// is rejected in Phase 2, and the group must be FAILED (not retried).
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	ctx := context.Background()
	ready := seedPublishMeta(t, m, model.SegmentChangeSourceMixCompaction)

	member := m.GetSegment(ctx, 1001).Clone()
	member.Binlogs = nil
	member.ManifestPath = ""
	m.Segments.SetSegment(1001, member)

	i := newSegmentChangeInspector(ctx, m, meta.NewMockAllocator(t))
	i.tryPublish(ctx, ready)

	got := m.GetSegmentChangeGroup(ctx, 10, 1)
	require.Equal(t, model.SegmentChangeStateFailed, got.State)
	require.Contains(t, got.FailReason, "publish failed")
}

// Both intervals are deliberately long: publication after the fence arrives
// must be driven by the committed metadata notification, not a timer.
func TestSegmentChangeInspector_NotificationPublishesAfterWALFence(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.TaskCheckInterval, "3600")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeCheckInterval, "3600")
	m, _ := seedStagedInspectorGroup(t, func(g *model.SegmentChangeGroup) {
		g.Source = model.SegmentChangeSourceImportJob
		g.SourceJobID = 1000
		g.VChannel = "ch-1"
		g.AwaitCommitFence = true
	})
	m.TakeSegmentChangeNotifications() // recovery must not depend on registration notifications
	i := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	i.Start()
	defer i.Stop()
	require.Eventually(t, func() bool { return m.GetSegmentChangeGroup(t.Context(), 10, 1).State == model.SegmentChangeStateReady }, 5*time.Second, time.Millisecond)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible(), "READY cannot bypass a missing WAL fence")
	g := m.GetSegmentChangeGroup(t.Context(), 10, 1)
	g.CommitTS = 200
	require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), g))
	require.Eventually(t, func() bool {
		return m.GetSegmentChangeGroup(t.Context(), 10, 1).State == model.SegmentChangeStateCommitted
	}, 5*time.Second, time.Millisecond)
	require.False(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
}

func TestSegmentChangeInspector_FailedReadyWriteCannotPublish(t *testing.T) {
	m, _ := seedStagedInspectorMeta(t)
	i := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	failure := mockey.Mock((*kvcatalog.Catalog).Update).Return(context.DeadlineExceeded).Build()
	defer failure.UnPatch()
	i.checkGroup(t.Context(), 1)
	require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(t.Context(), 10, 1).State)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
}

func TestSegmentChangeInspector_RetriesSnapshotProtectionWithoutFullScan(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.TaskCheckInterval, "3600")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeCheckInterval, "1")
	m, _ := seedStagedInspectorMeta(t)
	protection := snapshot.CreateTestSnapshotMetaLoaded(t)
	m.CompactionProtection = protection
	protection.SetSnapshotPending(10)
	i := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	i.Start()
	defer i.Stop()
	require.Eventually(t, func() bool { return m.GetSegmentChangeGroup(t.Context(), 10, 1).State == model.SegmentChangeStateReady }, 5*time.Second, time.Millisecond)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
	protection.ClearSnapshotPending(10)
	require.Eventually(t, func() bool {
		return m.GetSegmentChangeGroup(t.Context(), 10, 1).State == model.SegmentChangeStateCommitted
	}, 5*time.Second, time.Millisecond)
}

func TestSegmentChangeInspector_IndexCompletionWakesGroup(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.MinSegmentNumRowsToEnableIndex, "1")
	m, _ := seedStagedInspectorMeta(t)
	im := newReadinessIndexMeta(10, map[int64]*model.Index{7: {CollectionID: 10, FieldID: 2, IndexID: 7}}, nil)
	m.IndexCatalog = im
	segmentIndex := &model.SegmentIndex{CollectionID: 10, PartitionID: 100, SegmentID: 1001, IndexID: 7, BuildID: 77, IndexState: commonpb.IndexState_InProgress}
	require.NoError(t, im.AddSegmentIndex(t.Context(), segmentIndex))
	i := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	i.checkGroup(t.Context(), 1)
	require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(t.Context(), 10, 1).State)
	m.TakeSegmentChangeNotifications()
	task := index.NewIndexBuildTask(segmentIndex, 1, m, im, nil, nil, nil)
	require.NoError(t, task.UpdateStateWithMeta(indexpb.JobState_JobStateFinished, ""))
	i.checkNotifiedGroups(t.Context())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 1).State)
}

func TestSegmentChangeInspector_PredecessorCommitWakesReadySuccessor(t *testing.T) {
	m, first := seedStagedInspectorGroup(t, func(g *model.SegmentChangeGroup) {
		g.Source = model.SegmentChangeSourceImportJob
		g.SourceJobID = 1000
		g.VChannel = "ch-1"
		g.AwaitCommitFence = true
		g.CommitTS = 200
	})
	member := m.GetSegment(t.Context(), 1001).Clone()
	member.ID = 1002
	require.NoError(t, m.AddSegment(t.Context(), member))
	second := first.Clone()
	second.GroupID = 2
	second.NewSegmentIDs = []int64{1002}
	second.PreviousGroupID = first.GroupID
	second.SubgroupOrdinal = 1
	require.NoError(t, m.AddSegmentChangeGroup(t.Context(), second))
	i := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	i.checkGroup(t.Context(), 2)
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(t.Context(), 10, 2).State)
	require.True(t, m.GetSegment(t.Context(), 1002).GetIsInvisible())
	m.TakeSegmentChangeNotifications()
	i.checkGroup(t.Context(), 1)
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 1).State)
	// No timer or full scan: committing the predecessor must enqueue the child.
	i.checkNotifiedGroups(t.Context())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 2).State)
}

func TestSegmentChangeInspector_BumpSchemaPKLookupFailureFastFails(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentPKReadyPolicy, "either")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")

	// Cluster-owned L2 replacement segment from BumpSchemaVersionCompaction cannot fall back to
	// private SortCompaction; a terminal STL_SORT PK lookup index failure must fast-fail the group
	// immediately rather than waiting out SegmentChangeStagingTimeout.
	m, group := seedStagedInspectorGroup(t,
		func(g *model.SegmentChangeGroup) {
			g.Source = model.SegmentChangeSourceBumpSchema
			g.SourceJobID = 777
			g.VChannel = "ch-1"
		},
		func(seg *meta.SegmentInfo) {
			seg.IsSorted = false
			seg.Level = datapb.SegmentLevel_L2
			seg.ClusterGroupId = 301
			seg.ClusterSnapshotVersion = 1
		},
	)
	row := &model.SegmentIndex{
		CollectionID: 10,
		SegmentID:    1001,
		IndexID:      -1,
		BuildID:      88,
		IndexType:    "STL_SORT",
		IndexState:   commonpb.IndexState_Failed,
		FailReason:   "pk sort index build failed",
	}
	m.IndexCatalog = newReadinessIndexMeta(10, nil, map[int64][]*model.SegmentIndex{1001: {row}})

	i := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	i.checkGroup(t.Context(), group.GroupID)

	current := m.GetSegmentChangeGroup(t.Context(), 10, group.GroupID)
	require.NotNil(t, current)
	require.Equal(t, model.SegmentChangeStateFailed, current.State)
	require.Contains(t, current.FailReason, "pk sort index build failed")
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 1001).GetState())
}
