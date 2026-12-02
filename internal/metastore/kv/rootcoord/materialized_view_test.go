package rootcoord

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	mv "github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMaterializedViewCatalogRecovery(t *testing.T) {
	info := &pb.MaterializedViewInfo{
		Schema:          &schemapb.CollectionSchema{Name: "positive", DbName: "db", Fields: []*schemapb.FieldSchema{{Name: "id", FieldID: 100}}},
		QueryDefinition: &mv.QueryDefinition{Filter: "score > 1", OutputFields: []string{"id"}},
		Meta: &pb.MaterializedViewMeta{
			DbId: 2, MaterializedViewId: 50, MaterializedViewName: "positive", CreateTimetick: 200, UpdateTimetick: 201,
			SourceBinding: &mv.SourceBinding{SourceCollectionId: 30, SourceFieldIds: map[string]int64{"id": 100, "score": 104}},
			Shards:        []*pb.MaterializedViewShard{{PhysicalChannel: "p_0", Offset: 1, CreateTimetick: 512}},
			Partitions:    []*pb.PartitionInfo{{PartitionID: 51, CollectionId: 50, PartitionName: "early"}},
		},
	}
	coll := model.CollectionFromMaterializedView(info)
	key, value, err := buildCollectionKV(coll)
	require.NoError(t, err)
	require.Equal(t, materializedViewKey(2, 50), key)
	children, err := buildCreateCollectionChildKvs(coll)
	require.NoError(t, err)
	require.Empty(t, children)
	dropKey, dropChildren := buildDropCollectionKeys(coll)
	require.Equal(t, key, dropKey)
	require.Empty(t, dropChildren)
	data := map[string][]byte{key: []byte(value)}
	store := newRecoveryMetaKV(t, data, &recoveryWalkRecorder{calls: map[string]int{}})
	catalog := NewCatalog(store).(*Catalog)
	recovered, err := catalog.ListCollectionsForRecovery(t.Context(), []int64{2}, typeutil.MaxTimestamp)
	require.NoError(t, err)
	require.Len(t, recovered[2], 1)
	result := recovered[2][0]
	require.Equal(t, int64(50), result.CollectionID)
	require.Equal(t, []string{"p_0_50v1"}, result.VirtualChannelNames)
	require.Equal(t, int64(51), result.Partitions[0].PartitionID)
	require.Equal(t, info.QueryDefinition.Filter, result.MaterializedView.QueryDefinition.Filter)
	require.Equal(t, info.Meta.SourceBinding.SourceFieldIds, result.MaterializedView.Meta.SourceBinding.SourceFieldIds)
	ctx := t.Context()
	kv := memkv.NewMemoryKV()
	lookup := NewCatalog(kv).(*Catalog)
	coll.State = pb.CollectionState_CollectionCreated
	require.NoError(t, lookup.CreateCollection(ctx, coll, 200))
	byID, err := lookup.GetCollectionByID(ctx, 2, 201, 50)
	require.NoError(t, err)
	require.Equal(t, coll.Name, byID.Name)
	byName, err := lookup.GetCollectionByName(ctx, 2, "db", coll.Name, 201)
	require.NoError(t, err)
	require.Equal(t, int64(50), byName.CollectionID)
	_, err = lookup.GetCollectionByName(ctx, 3, "elsewhere", coll.Name, 201)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	listed, err := lookup.ListCollections(ctx, 2, 201)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	changed := coll.ShallowClone()
	changed.State = pb.CollectionState_CollectionDropping
	require.NoError(t, lookup.AlterCollection(ctx, coll, changed, metastore.MODIFY, 202, false))
	byID, err = lookup.GetCollectionByID(ctx, 2, 202, 50)
	require.NoError(t, err)
	require.Equal(t, changed.State, byID.State)
	require.NoError(t, lookup.DropCollection(ctx, changed, 203))
	_, err = lookup.GetCollectionByID(ctx, 2, 203, 50)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	require.NoError(t, kv.Save(ctx, key, "corrupt"))
	_, err = lookup.GetCollectionByName(ctx, 2, "db", coll.Name, 204)
	require.Error(t, err)

	for _, bad := range [][]byte{nil, []byte("invalid")} {
		_, err := decodeMaterializedView(bad)
		require.Error(t, err)
	}
}
