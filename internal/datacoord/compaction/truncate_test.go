package compaction

import (
	"context"
	"slices"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/clusterstats"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	globaltask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPendingTruncateBlocksCompaction(t *testing.T) {
	const id int64 = 1001
	m, im, collections := buildTestMetaWithCandidateGroups(t, 2, datapb.SegmentLevel_L1)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	inspector := &recordingInspector{}
	tr := NewCompactionTrigger(m, im, inspector, alloc, handler, index.NewTestVersionManager())
	defer tr.cancel()
	active := true
	defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
		return active && collectionID == id && slices.Contains(types, message.MessageTypeTruncateCollection)
	}).Build().UnPatch()

	coll := collections[id]
	coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "true"}}
	require.False(t, policy.IsCollectionAutoCompactionEnabled(coll))
	for _, force := range []bool{false, true} {
		require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(id).WithIsForce(force)))
	}
	require.Empty(t, inspector.snapshot())
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithIsForce(true)))
	require.Len(t, inspector.snapshot(), 1)
	require.EqualValues(t, 1002, inspector.snapshot()[0].CollectionID)

	for _, typ := range []datapb.CompactionType{datapb.CompactionType_MixCompaction, datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_ClusterShuffleCompaction} {
		// Already selected when truncate started.
		require.ErrorIs(t, enqueueCompaction(t.Context(), inspector, &datapb.CompactionTask{CollectionID: id, Type: typ}), merr.ErrCompactionPlanConflict)
	}
	require.Len(t, inspector.snapshot(), 1)
	active = false
	require.True(t, policy.IsCollectionAutoCompactionEnabled(coll))
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(id).WithIsForce(true)))
	require.Len(t, inspector.snapshot(), 2)
	require.EqualValues(t, id, inspector.snapshot()[1].CollectionID)
	coll.Properties = append(coll.Properties, &commonpb.KeyValuePair{Key: common.CollectionOnTruncatingKey, Value: "1"})
	require.False(t, policy.IsCollectionAutoCompactionEnabled(coll))
	require.False(t, policy.IsCollectionAutoCompactionEnabled(nil))
}

func TestPendingTruncateSkipsPolicyViews(t *testing.T) {
	ctx := t.Context()
	const id int64 = 1001
	m, im, _ := buildTestMetaWithCandidateGroups(t, 1, datapb.SegmentLevel_L0)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	l0 := policy.NewL0CompactionPolicy(m, alloc)
	pending := mockey.Mock(broadcast.HasPendingBroadcast).Return(true).Build()
	defer pending.UnPatch()
	events, err := l0.Trigger(ctx)
	require.NoError(t, err)
	require.Empty(t, events)
	views, _, err := l0.TriggerOneCollection(ctx, id)
	require.NoError(t, err)
	require.Empty(t, views)
	views, _, err = policy.NewClusterIndexPolicy(m, im, alloc, handler).TriggerOneCollection(ctx, id, true)
	require.NoError(t, err)
	require.Empty(t, views)
	views, _, err = policy.NewForceMergeCompactionPolicy(m, im, alloc, handler).TriggerOneCollection(ctx, id, 1024)
	require.NoError(t, err)
	require.Empty(t, views)
	views, invisible, visible, _, err := policy.NewSingleCompactionPolicy(m, im, alloc, handler).TriggerOneCollection(ctx, id, false)
	require.NoError(t, err)
	require.Empty(t, views)
	require.Empty(t, invisible)
	require.Empty(t, visible)
	pending.Return(false)
	views, _, err = l0.TriggerOneCollection(ctx, id)
	require.NoError(t, err)
	require.NotEmpty(t, views)
	events, err = l0.Trigger(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, events)
}

func TestCompactionRechecksCollectionAfterTruncate(t *testing.T) {
	ctx := t.Context()
	const id int64 = 1001
	m, im, collections := buildTestMetaWithCandidateGroups(t, 1, datapb.SegmentLevel_L0)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	l0 := policy.NewL0CompactionPolicy(m, alloc)
	single := policy.NewSingleCompactionPolicy(m, im, alloc, handler)
	active := mockey.Mock(broadcast.HasPendingBroadcast).Return(true).Build()
	defer active.UnPatch()
	m.MetaStore.RemoveCollection(id)
	views, _, err := l0.TriggerOneCollection(ctx, id)
	require.NoError(t, err)
	require.Empty(t, views)

	// A skipped collection may have disappeared or changed before the next tick.
	active.Return(false)
	_, _, err = l0.TriggerOneCollection(ctx, id)
	require.Error(t, err)
	views, _, _, _, err = single.TriggerOneCollection(ctx, id, false)
	require.NoError(t, err)
	require.Empty(t, views)

	coll := collections[id]
	m.MetaStore.PutCollection(coll)
	coll.Schema.Fields[0].ExternalField = "external"
	views, _, err = l0.TriggerOneCollection(ctx, id)
	require.NoError(t, err)
	require.Empty(t, views)
	coll.Schema.Fields[0].ExternalField = ""
	coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "false"}}
	views, _, _, _, err = single.TriggerOneCollection(ctx, id, false)
	require.NoError(t, err)
	require.Empty(t, views)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = l0.Trigger(canceled)
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = l0.TriggerOneCollection(canceled, id)
	require.ErrorIs(t, err, context.Canceled)
	_, _, _, _, err = single.TriggerOneCollection(canceled, id, false)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPendingSnapshotDefersCompaction(t *testing.T) {
	ctx := t.Context()
	const id int64 = 1001
	m, im, collections := buildTestMetaWithCandidateGroups(t, 1, datapb.SegmentLevel_L1)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	recorder := &recordingInspector{}
	tr := NewCompactionTrigger(m, im, recorder, alloc, handler, index.NewTestVersionManager())
	defer tr.cancel()

	active := true
	defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
		return active && collectionID == id && slices.Contains(types, message.MessageTypeCreateSnapshot)
	}).Build().UnPatch()
	require.True(t, policy.HasPendingSnapshot(id))
	require.False(t, policy.HasPendingTruncate(id))
	require.False(t, policy.IsCollectionAutoCompactionEnabled(collections[id]))
	for _, force := range []bool{true, false} {
		require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(id).WithIsForce(force)))
	}
	require.Empty(t, recorder.snapshot())
	for _, typ := range []datapb.CompactionType{datapb.CompactionType_MixCompaction, datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_ClusterShuffleCompaction} {
		require.ErrorIs(t, enqueueCompaction(ctx, recorder, &datapb.CompactionTask{CollectionID: id, Type: typ}), merr.ErrCompactionPlanConflict)
	}
	l0 := policy.NewL0CompactionPolicy(m, alloc)
	views, _, err := l0.TriggerOneCollection(ctx, id)
	require.NoError(t, err)
	require.Empty(t, views)
	views, _, err = policy.NewForceMergeCompactionPolicy(m, im, alloc, handler).TriggerOneCollection(ctx, id, 1024)
	require.NoError(t, err)
	require.Empty(t, views)
	views, _, err = policy.NewClusterIndexPolicy(m, im, alloc, handler).TriggerOneCollection(ctx, id, true)
	require.NoError(t, err)
	require.Empty(t, views)
	single := policy.NewSingleCompactionPolicy(m, im, alloc, handler)
	views, _, visible, _, err := single.TriggerOneCollection(ctx, id, false)
	require.NoError(t, err)
	require.Empty(t, views)
	require.Empty(t, visible)
	seg := m.SelectSegments(ctx, meta.WithCollection(id))[0]
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, seg.GetID()))
	_, err = (&Inspector{meta: m}).admitCompactionTask(ctx, &datapb.CompactionTask{
		CollectionID: id, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{seg.GetID()},
	})
	require.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
	active = false
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(id).WithIsForce(true)))
	require.NotEmpty(t, recorder.snapshot())
}

func TestPendingSnapshotAllowsPrivateSort(t *testing.T) {
	ctx := t.Context()
	const id int64 = 1001
	m, im, _ := buildTestMetaWithCandidateGroups(t, 1, datapb.SegmentLevel_L1)
	key := Params.DataCoordCfg.EnableSortCompaction.Key
	require.NoError(t, Params.Save(key, "true"))
	t.Cleanup(func() { Params.Reset(key) })
	_, alloc := newIncrementingRootCoordAllocator(t)
	single := policy.NewSingleCompactionPolicy(m, im, alloc, meta.NewMockHandlerWithMeta(m))
	visible := m.SelectSegments(ctx, meta.WithCollection(id))[0].Clone()
	visible.IsSorted = false
	private := visible.Clone()
	private.ID++
	private.IsInvisible = true
	m.Segments.SetSegment(visible.ID, visible)
	m.Segments.SetSegment(private.ID, private)

	pending := true
	defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
		return pending && collectionID == id && slices.Contains(types, message.MessageTypeCreateSnapshot)
	}).Build().UnPatch()
	_, invisibleSort, visibleSort, _, err := single.TriggerOneCollection(ctx, id, false)
	require.NoError(t, err)
	require.Len(t, invisibleSort, 1)
	require.Empty(t, visibleSort)
	require.NotNil(t, single.TriggerSegmentSortCompaction(ctx, private.ID))
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, visible.ID))
	pending = false
	require.NotNil(t, single.TriggerSegmentSortCompaction(ctx, visible.ID))
}

func TestTruncateBlocksClusterMaintenanceAndShuffleWithRealDataView(t *testing.T) {
	ctx := context.Background()
	mt, dm, err := index.NewMemoryMetaWithIndex(t)
	require.NoError(t, err)
	im := dm.IndexMeta
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	mt.DataViewManager = dataview.NewManager(mt.Catalog, nil)
	am, err := analyze.NewAnalyzeMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(mt)
	sched := globaltask.NewMockGlobalScheduler(t)
	enqueued := 0
	sched.EXPECT().Enqueue(mock.Anything).Run(func(globaltask.Task) {
		enqueued++
	}).Maybe()
	ctrl := clusterstats.NewController(mt, im, alloc, am, sched, nil)

	coll := &meta.CollectionInfo{
		ID: 10,
		Schema: &schemapb.CollectionSchema{
			Name: "trunc_cluster_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			},
		},
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	}
	mt.AddCollection(coll)
	_, err = mt.DataViewManager.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 101, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 20000,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, LogSize: 12 * 1024 * meta.MB, MemorySize: 12 * 1024 * meta.MB}}}},
	})))
	_, err = mt.DataViewManager.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	// 1. Broadcast pending truncate blocks both ClusterStatsInit patrol and ClusterIndexPolicy.
	pending := mockey.Mock(broadcast.HasPendingBroadcast).Return(true).Build()
	defer pending.UnPatch()
	ctrl.RunPatrolOnce(ctx)
	require.Zero(t, enqueued, "pending truncate broadcast must block ClusterStatsInit")
	views, _, err := policy.NewClusterIndexPolicy(mt, im, alloc, handler).TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, views)

	// 2. CollectionOnTruncatingKey property also blocks Init and Shuffle policy scheduling.
	pending.Return(false)
	coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionOnTruncatingKey, Value: "1"}}
	ctrl.RunPatrolOnce(ctx)
	require.Zero(t, enqueued, "CollectionOnTruncatingKey property must block ClusterStatsInit")
	views, _, err = policy.NewClusterIndexPolicy(mt, im, alloc, handler).TriggerOneCollection(ctx, 10, true)
	require.NoError(t, err)
	require.Empty(t, views)

	// 3. Once truncate clears, ClusterStatsInit schedules normally on the mounted DataViewManager.
	coll.Properties = nil
	ctrl.RunPatrolOnce(ctx)
	require.Equal(t, 1, enqueued)
}
