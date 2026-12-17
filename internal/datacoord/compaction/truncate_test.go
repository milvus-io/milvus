package compaction

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPendingTruncateBlocksCompaction(t *testing.T) {
	testPendingBroadcastBlocksCompaction(t, message.MessageTypeTruncateCollection)
}

func TestPendingSnapshotBlocksCompaction(t *testing.T) {
	testPendingBroadcastBlocksCompaction(t, message.MessageTypeCreateSnapshot)
}

func testPendingBroadcastBlocksCompaction(t *testing.T, pendingType message.MessageType) {
	t.Helper()
	const id int64 = 1001
	m, im, collections := buildTestMetaWithCandidateGroups(t, 2, datapb.SegmentLevel_L1)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	inspector := &recordingInspector{}
	tr := NewCompactionTrigger(m, im, inspector, alloc, handler, index.NewTestVersionManager())
	defer tr.cancel()
	active := true
	defer mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
		require.Len(t, types, 1)
		return active && collectionID == id && types[0] == pendingType
	}).Build().UnPatch()

	coll := collections[id]
	coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "true"}}
	coll.Schema.Fields = append(coll.Schema.Fields, &schemapb.FieldSchema{FieldID: 102, DataType: schemapb.DataType_Int64, IsClusteringKey: true})
	clustering := policy.NewClusteringCompactionPolicy(m, nil, nil, alloc, handler)
	defer mockey.Mock((*policy.ClusteringCompactionPolicy).CollectionIsClusteringCompacting).Return(false, int64(0)).Build().UnPatch()
	merge := policy.NewForceMergeCompactionPolicy(m, im, alloc, handler)
	merge.SetTopologyQuerier(view.NewMetricsNodeMemoryQuerier(nil, nil, nil))
	defer mockey.Mock((*view.MetricsNodeMemoryQuerier).GetCollectionTopology).Return(&view.CollectionTopology{CollectionID: id}, nil).Build().UnPatch()
	checkViews := func(want int) {
		t.Helper()
		views, _, err := clustering.TriggerOneCollection(t.Context(), id, true)
		require.NoError(t, err)
		require.Len(t, views, want)
		views, _, err = merge.TriggerOneCollection(t.Context(), id, 2048)
		require.NoError(t, err)
		require.Len(t, views, want)
	}
	checkViews(0)
	require.False(t, policy.IsCollectionAutoCompactionEnabled(coll))
	for _, force := range []bool{false, true} {
		require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(id).WithIsForce(force)))
	}
	require.Empty(t, inspector.snapshot())
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithIsForce(true)))
	require.Len(t, inspector.snapshot(), 1)
	require.EqualValues(t, 1002, inspector.snapshot()[0].CollectionID)

	for _, typ := range []datapb.CompactionType{datapb.CompactionType_MixCompaction, datapb.CompactionType_Level0DeleteCompaction, datapb.CompactionType_ClusteringCompaction} {
		// Already selected when the broadcast started.
		require.ErrorIs(t, enqueueCompaction(t.Context(), inspector, &datapb.CompactionTask{CollectionID: id, Type: typ}), merr.ErrCompactionPlanConflict)
	}
	require.Len(t, inspector.snapshot(), 1)
	require.NoError(t, enqueueCompaction(t.Context(), inspector, &datapb.CompactionTask{CollectionID: id, Type: datapb.CompactionType_BumpSchemaVersionCompaction}))
	active = false
	checkViews(1)
	require.True(t, policy.IsCollectionAutoCompactionEnabled(coll))
	require.NoError(t, tr.handleSignal(NewCompactionSignal().WithCollectionID(id).WithIsForce(true)))
	require.Len(t, inspector.snapshot(), 3)
	require.EqualValues(t, id, inspector.snapshot()[2].CollectionID)
	coll.Properties = append(coll.Properties, &commonpb.KeyValuePair{Key: common.CollectionOnTruncatingKey, Value: "1"})
	require.False(t, policy.IsCollectionAutoCompactionEnabled(coll))
	require.False(t, policy.IsCollectionAutoCompactionEnabled(nil))
}

func TestPendingTruncateSkipsPolicyViews(t *testing.T) {
	for _, typ := range []message.MessageType{message.MessageTypeTruncateCollection, message.MessageTypeCreateSnapshot} {
		t.Run(typ.String(), func(t *testing.T) { testPendingBroadcastSkipsPolicyViews(t, typ) })
	}
}

func testPendingBroadcastSkipsPolicyViews(t *testing.T, typ message.MessageType) {
	t.Helper()
	ctx := t.Context()
	const id int64 = 1001
	m, im, _ := buildTestMetaWithCandidateGroups(t, 1, datapb.SegmentLevel_L0)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	l0 := policy.NewL0CompactionPolicy(m, alloc)
	pending := mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
		return collectionID == id && types[0] == typ
	}).Build()
	defer pending.UnPatch()
	events, err := l0.Trigger(ctx)
	require.NoError(t, err)
	require.Empty(t, events)
	views, _, err := l0.TriggerOneCollection(ctx, id)
	require.NoError(t, err)
	require.Empty(t, views)
	views, invisible, visible, _, err := policy.NewSingleCompactionPolicy(m, im, alloc, handler).TriggerOneCollection(ctx, id, false)
	require.NoError(t, err)
	require.Empty(t, views)
	require.Empty(t, invisible)
	require.Empty(t, visible)
	pending.UnPatch()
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

func TestPendingSnapshotRechecksSort(t *testing.T) {
	const id int64 = 1001
	ctx := t.Context()
	m, im, collections := buildTestMetaWithCandidateGroups(t, 1, datapb.SegmentLevel_L1)
	_, alloc := newIncrementingRootCoordAllocator(t)
	handler := meta.NewMockHandlerWithMeta(m)
	active := mockey.Mock(broadcast.HasPendingBroadcast).To(func(collectionID int64, types ...message.MessageType) bool {
		return collectionID == id && types[0] == message.MessageTypeCreateSnapshot
	}).Build()
	defer active.UnPatch()

	// The direct sort signal bypasses the collection sweep. Recheck a plan
	// selected before the snapshot, without reserving its input on rejection.
	seg := m.GetSegment(ctx, 5001).Clone()
	seg.IsSorted, seg.CommitTimestamp = false, 99
	m.Segments.SetSegment(5001, seg)
	single := policy.NewSingleCompactionPolicy(m, im, alloc, handler)
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	realInspector := &Inspector{meta: m}
	sort := &datapb.CompactionTask{CollectionID: id, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{5001}}
	_, err := realInspector.admitCompactionTask(sort)
	require.ErrorIs(t, err, merr.ErrCompactionPlanConflict)
	require.False(t, m.IsSegmentCompacting(5001))

	// Import preparation must still be able to finish before the ordered AckAll.
	private := seg.Clone()
	private.ID, private.IsImporting, private.CommitTimestamp = 5002, true, 0
	m.Segments.SetSegment(5002, private)
	_, err = realInspector.admitCompactionTask(&datapb.CompactionTask{CollectionID: id, Type: datapb.CompactionType_SortCompaction, InputSegments: []int64{5002}})
	require.NoError(t, err)
	require.True(t, m.IsSegmentCompacting(5002))

	active.Return(false) // durable TOMBSTONE
	// A skipped signal must recheck current metadata and persistent protection.
	coll := collections[id]
	m.MetaStore.RemoveCollection(id)
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	m.MetaStore.PutCollection(coll)
	coll.Schema.Fields[0].ExternalField = "external"
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	coll.Schema.Fields[0].ExternalField = ""
	force := policy.NewForceMergeCompactionPolicy(m, im, alloc, handler)
	t.Run("protected snapshot", func(t *testing.T) {
		defer mockey.Mock((*meta.Meta).IsSegmentCompactionProtected).Return(true).Build().UnPatch()
		defer mockey.Mock((*meta.Meta).IsCollectionCompactionBlocked).Return(true).Build().UnPatch()
		require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
		views, _, err := force.TriggerOneCollection(ctx, id, 1024)
		require.NoError(t, err)
		require.Empty(t, views)
	})
	t.Run("metadata unavailable", func(t *testing.T) {
		defer mockey.Mock((*meta.MockHandler).GetCollection).Return(nil, context.Canceled).Build().UnPatch()
		require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	})
	t.Run("sort disabled", func(t *testing.T) {
		config := &Params.DataCoordCfg.EnableSortCompaction
		previous := config.SwapTempValue("false")
		defer config.SwapTempValue(previous)
		require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	})
	coll.Properties = []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "invalid"}}
	require.Nil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	_, _, _, _, err = single.TriggerOneCollection(ctx, id, false)
	require.Error(t, err)
	_, _, err = force.TriggerOneCollection(ctx, id, 1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	coll.Properties = nil
	require.NotNil(t, single.TriggerSegmentSortCompaction(ctx, 5001))
	_, err = realInspector.admitCompactionTask(sort)
	require.NoError(t, err)
	require.True(t, m.IsSegmentCompacting(5001))
}
