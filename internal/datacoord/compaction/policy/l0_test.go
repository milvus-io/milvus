package policy

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestMaterializedViewDefersL0Compaction(t *testing.T) {
	ctx := t.Context()
	m := meta.NewEmptyTestMeta()
	alloc := allocator.NewRootCoordAllocator(nil)
	ids := mockey.Mock(mockey.GetMethod(alloc, "AllocID")).Return(int64(42), nil).Build()
	defer ids.UnPatch()
	policy := NewL0CompactionPolicy(m, alloc)
	for id := int64(1); id <= 5; id++ {
		coll := &meta.CollectionInfo{ID: id, State: etcdpb.CollectionState_CollectionCreated}
		seg := &datapb.SegmentInfo{
			ID: 100 + id, CollectionID: id, PartitionID: 10, InsertChannel: "p",
			Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed, DmlPosition: &msgpb.MsgPosition{Timestamp: 80},
		}
		switch id {
		case 3:
			seg.Level = datapb.SegmentLevel_L1
		case 4:
			coll.Schema = &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{ExternalField: "external"}}}
		}
		m.Segments.SetSegment(seg.ID, meta.NewSegmentInfo(seg))
		if id != 5 {
			m.MetaStore.PutCollection(coll)
		}
	}
	m.MaterializedViews.Begin(1, map[string]uint64{"p": 70})
	policy.OnCollectionUpdate(1)
	events, err := policy.Trigger(ctx)
	require.NoError(t, err)
	require.Empty(t, events[TriggerTypeLevelZeroViewChange])
	require.Len(t, events[TriggerTypeLevelZeroViewIDLE], 1)
	for _, id := range []int64{1, 3, 4} {
		views, _, err := policy.TriggerOneCollection(ctx, id)
		require.NoError(t, err)
		require.Empty(t, views)
	}
	_, _, err = policy.TriggerOneCollection(ctx, 5)
	require.Error(t, err)
	m.MaterializedViews.Release(1)
	events, err = policy.Trigger(ctx)
	require.NoError(t, err)
	require.Len(t, events[TriggerTypeLevelZeroViewChange], 1)
	views, id, err := policy.TriggerOneCollection(ctx, 1)
	require.NoError(t, err)
	require.EqualValues(t, 42, id)
	require.Len(t, views, 1)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = policy.Trigger(canceled)
	require.ErrorIs(t, err, context.Canceled)
	ids.Return(int64(0), merr.ErrServiceUnavailable)
	_, err = policy.Trigger(ctx)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	_, _, err = policy.TriggerOneCollection(ctx, 1)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}
