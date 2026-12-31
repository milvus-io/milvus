package queryview

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/generic"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newTestCatalog(t *testing.T) (QueryViewCatalog, kv.MetaKv) {
	t.Helper()
	client, _ := kvfactory.GetEtcdAndPath()
	storage := etcdkv.NewEtcdKV(client, "query-view-catalog-"+uuid.New().String())
	return NewQueryViewCatalog(generic.NewCatalog(storage, "", generic.WithRetry())), storage
}

func makeTestView(collectionID, replicaID int64, vchannel string, sv, cv, qv int64, state viewpb.QueryViewState) *viewpb.QueryViewOfShard {
	return &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: collectionID,
			ReplicaId:    replicaID,
			Vchannel:     vchannel,
			Version: &viewpb.QueryViewVersion{
				DataVersion: &viewpb.DataVersion{
					StreamingVersion: sv,
					CompactVersion:   cv,
				},
				QueryVersion: qv,
			},
			State:           state,
			LoadInfoVersion: 7,
		},
		QueryNode: []*viewpb.QueryViewOfQueryNode{
			{
				NodeId: 1,
				Partitions: []*viewpb.QueryViewOfPartition{
					{
						PartitionId:     100,
						SegmentIds:      []int64{1001, 1002, 1003},
						ReadySegmentIds: []int64{1001},
					},
				},
			},
			{
				NodeId: 2,
				Partitions: []*viewpb.QueryViewOfPartition{
					{
						PartitionId:     200,
						SegmentIds:      []int64{2001, 2002},
						ReadySegmentIds: []int64{2001, 2002},
					},
				},
			},
		},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}
}

func TestQueryViewCatalog_EmptyList(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	views, err := catalog.ListQueryViews(context.Background())
	assert.NoError(t, err)
	assert.Empty(t, views)
}

func TestQueryViewCatalog_SaveAndList(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	ctx := context.Background()

	view := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)

	// Save Preparing
	err := catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view})
	assert.NoError(t, err)

	// List and verify
	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 1)

	// Verify ready_segment_ids is cleared in persisted data
	for _, qn := range views[0].QueryNode {
		for _, p := range qn.Partitions {
			assert.Empty(t, p.ReadySegmentIds)
		}
	}

	// Verify immutable fields are preserved
	assert.Equal(t, view.Meta.CollectionId, views[0].Meta.CollectionId)
	assert.Equal(t, view.Meta.ReplicaId, views[0].Meta.ReplicaId)
	assert.Equal(t, view.Meta.Vchannel, views[0].Meta.Vchannel)
	assert.True(t, proto.Equal(view.Meta.Version, views[0].Meta.Version))
	assert.Equal(t, view.Meta.LoadInfoVersion, views[0].Meta.LoadInfoVersion)
	assert.Equal(t, view.QueryNode[0].NodeId, views[0].QueryNode[0].NodeId)
	assert.Equal(t, view.QueryNode[0].Partitions[0].SegmentIds, views[0].QueryNode[0].Partitions[0].SegmentIds)
}

func TestQueryViewCatalog_StateTransition(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	ctx := context.Background()

	view := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)

	// Preparing
	err := catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view})
	assert.NoError(t, err)

	// Up
	view.Meta.State = viewpb.QueryViewState_QueryViewStateUp
	err = catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view})
	assert.NoError(t, err)

	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 1)
	assert.Equal(t, viewpb.QueryViewState_QueryViewStateUp, views[0].Meta.State)

	// Down
	view.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	err = catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view})
	assert.NoError(t, err)

	views, err = catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 1)
	assert.Equal(t, viewpb.QueryViewState_QueryViewStateDown, views[0].Meta.State)
}

func TestQueryViewCatalog_DroppedDeletesKey(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	ctx := context.Background()

	view := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)

	// Save then drop
	err := catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view})
	assert.NoError(t, err)

	view.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
	err = catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{view})
	assert.NoError(t, err)

	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Empty(t, views)
}

func TestQueryViewCatalog_AtomicDropAndCreate(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	ctx := context.Background()

	oldView := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateDown)
	err := catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{oldView})
	assert.NoError(t, err)

	// Atomic: drop old + create new
	oldView.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
	newView := makeTestView(1, 1, "p2_1v0", 2, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	err = catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{oldView, newView})
	assert.NoError(t, err)

	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 1)
	assert.Equal(t, viewpb.QueryViewState_QueryViewStatePreparing, views[0].Meta.State)
	assert.Equal(t, int64(2), views[0].Meta.Version.DataVersion.StreamingVersion)
}

func TestQueryViewCatalog_AtomicUnrecoverableAndCreate(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	ctx := context.Background()

	oldView := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp)
	err := catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{oldView})
	assert.NoError(t, err)

	// Atomic: mark old as Unrecoverable + create new Preparing
	oldView.Meta.State = viewpb.QueryViewState_QueryViewStateUnrecoverable
	newView := makeTestView(1, 1, "p2_1v0", 1, 0, 2, viewpb.QueryViewState_QueryViewStatePreparing)
	err = catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{oldView, newView})
	assert.NoError(t, err)

	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 2)
}

func TestQueryViewCatalog_MultipleShards(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	ctx := context.Background()

	v1 := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)
	v2 := makeTestView(1, 1, "p2_1v1", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp)
	v3 := makeTestView(2, 1, "p1_2v0", 3, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)

	err := catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{v1, v2, v3})
	assert.NoError(t, err)

	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 3)
}

func TestQueryViewCatalog_SaveEmptySlice(t *testing.T) {
	catalog, _ := newTestCatalog(t)
	err := catalog.SaveQueryViews(context.Background(), nil)
	assert.NoError(t, err)
	err = catalog.SaveQueryViews(context.Background(), []*viewpb.QueryViewOfShard{})
	assert.NoError(t, err)
}

func TestBuildKey(t *testing.T) {
	meta := &viewpb.QueryViewMeta{
		CollectionId: 100,
		ReplicaId:    1,
		Vchannel:     "by-dev-rootcoord-dml_0_100v0",
		Version: &viewpb.QueryViewVersion{
			DataVersion: &viewpb.DataVersion{
				StreamingVersion: 5,
				CompactVersion:   3,
			},
			QueryVersion: 2,
		},
	}

	buildKey := func(meta *viewpb.QueryViewMeta) (string, error) {
		t := metastore.CoordQueryViewType
		return t.RecordKey(t.Coordinate(&viewpb.QueryViewOfShard{Meta: meta}))
	}
	key, err := buildKey(meta)
	assert.NoError(t, err)
	assert.Equal(t, "coord/qv/100/1/0/5/3/2", key)

	meta.Vchannel = "by-dev-rootcoord-dml_2_100v17"
	key, err = buildKey(meta)
	assert.NoError(t, err)
	assert.Equal(t, "coord/qv/100/1/17/5/3/2", key)

	meta.CollectionId = 101
	_, err = buildKey(meta)
	assert.ErrorIs(t, err, merr.ErrServiceInternal, "a vchannel of another collection")
}

func TestQueryViewCatalog_CompactKeyKeepsVChannelIndexAndVersions(t *testing.T) {
	catalog, storage := newTestCatalog(t)
	ctx := context.Background()

	oldView := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp)
	newView := makeTestView(1, 1, "p2_1v0", 2, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)

	assert.NoError(t, catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{oldView}))
	_, err := storage.Load(ctx, "coord/qv/1/1/0/1/0/1")
	assert.NoError(t, err)

	assert.NoError(t, catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{newView}))

	views, err := catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 2)
	_, err = storage.Load(ctx, "coord/qv/1/1/0/2/0/1")
	assert.NoError(t, err)

	oldView.Meta.State = viewpb.QueryViewState_QueryViewStateDropped
	assert.NoError(t, catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{oldView, newView}))

	views, err = catalog.ListQueryViews(ctx)
	assert.NoError(t, err)
	assert.Len(t, views, 1)
	assert.Equal(t, int64(2), views[0].GetMeta().GetVersion().GetDataVersion().GetStreamingVersion())
}

func TestQueryViewCatalog_ListRejectsCompactKeyValueMismatch(t *testing.T) {
	catalog, storage := newTestCatalog(t)
	view := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp)
	data, err := metastore.CoordQueryViewType.Marshal(view)
	require.NoError(t, err)
	require.NoError(t, storage.Save(context.Background(), "coord/qv/1/1/1/1/0/1", string(data)))

	views, err := catalog.ListQueryViews(context.Background())
	require.Error(t, err)
	assert.Nil(t, views)
	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestMarshalForPersistence_ClearsReadySegmentIds(t *testing.T) {
	view := makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStatePreparing)

	// Verify source has ready_segment_ids set
	assert.NotEmpty(t, view.QueryNode[0].Partitions[0].ReadySegmentIds)

	data, err := metastore.CoordQueryViewType.Marshal(view)
	assert.NoError(t, err)

	// Verify original is not modified
	assert.NotEmpty(t, view.QueryNode[0].Partitions[0].ReadySegmentIds)

	// Verify persisted data has ready_segment_ids cleared
	restored := &viewpb.QueryViewOfShard{}
	err = proto.Unmarshal(data, restored)
	assert.NoError(t, err)
	for _, qn := range restored.QueryNode {
		for _, p := range qn.Partitions {
			assert.Empty(t, p.ReadySegmentIds)
		}
	}

	// Verify segment_ids are preserved
	assert.Equal(t, []int64{1001, 1002, 1003}, restored.QueryNode[0].Partitions[0].SegmentIds)
}

// listQueryViewsFromLoad is the former ListQueryViews: load every key and
// value, then decode them in key order.
func listQueryViewsFromLoad(t *testing.T, storage kv.MetaKv, prefix string) []*viewpb.QueryViewOfShard {
	_, values, err := storage.LoadWithPrefix(context.Background(), prefix)
	require.NoError(t, err)
	views := make([]*viewpb.QueryViewOfShard, 0, len(values))
	for i := range values {
		view, err := metastore.CoordQueryViewType.Unmarshal(nil, []byte(values[i]))
		require.NoError(t, err)
		views = append(views, view.(*viewpb.QueryViewOfShard))
	}
	return views
}

func TestQueryViewCatalog_ListWalksSameViewsAsLoad(t *testing.T) {
	catalog, storage := newTestCatalog(t)
	ctx := context.Background()
	states := []viewpb.QueryViewState{viewpb.QueryViewState_QueryViewStatePreparing, viewpb.QueryViewState_QueryViewStateUp, viewpb.QueryViewState_QueryViewStateDown, viewpb.QueryViewState_QueryViewStateUnrecoverable}
	views := make([]*viewpb.QueryViewOfShard, 0, 600)
	for i := int64(0); i < 600; i++ {
		collection := 469710755538785624 + i%150
		view := makeTestView(collection, 469872593869147457+i%3, fmt.Sprintf("by-dev-rootcoord-dml_%d_%dv%d", i%16, collection, i%2), 6+i%4, i%3, 1+i/150, states[i%4])
		view.QueryNode[0].Partitions[0].SegmentIds = []int64{i, i + 1}
		views = append(views, view)
	}
	for _, batch := range lo.Chunk(views, 64) {
		require.NoError(t, catalog.SaveQueryViews(ctx, batch))
	}

	got, err := catalog.ListQueryViews(ctx)
	require.NoError(t, err)
	want := listQueryViewsFromLoad(t, storage, "coord/qv/")
	require.Len(t, want, len(views))
	require.Len(t, got, len(want))
	for i := range want {
		require.True(t, proto.Equal(want[i], got[i]), "view %d differs", i)
	}
}

func TestQueryViewCatalog_ListReportsFirstInvalidKey(t *testing.T) {
	catalog, storage := newTestCatalog(t)
	ctx := context.Background()
	require.NoError(t, catalog.SaveQueryViews(ctx, []*viewpb.QueryViewOfShard{
		makeTestView(1, 1, "p1_1v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp),
		makeTestView(3, 1, "p1_3v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp),
	}))
	data, err := metastore.CoordQueryViewType.Marshal(makeTestView(2, 1, "p1_2v0", 1, 0, 1, viewpb.QueryViewState_QueryViewStateUp))
	require.NoError(t, err)
	// Both are invalid; the first in key order is reported, as before.
	require.NoError(t, storage.Save(ctx, "coord/qv/2/1/1/1/0/1", string(data)))
	require.NoError(t, storage.Save(ctx, "coord/qv/2/9/0/1/0/1", string(data)))
	require.NoError(t, storage.Save(ctx, "coord/qv/4/1/0/1/0/1", "invalid protobuf"))

	views, err := catalog.ListQueryViews(ctx)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "coord/qv/2/1/1/1/0/1")
	require.Nil(t, views)
}
