package ddl

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreReplayDropIndex(t *testing.T) {
	ctx := t.Context()
	publish := mockey.Mock(qvresource.PublishIndexes).Return(nil).Build()
	defer publish.UnPatch()
	for _, ids := range [][]int64{{11}, nil} {
		catalog := datacoordkv.NewCatalog(meta.NewMetaMemoryKV(), "")
		indexes, err := index.NewIndexMeta(ctx, catalog, []int64{100})
		require.NoError(t, err)
		for _, id := range []int64{11, 12} {
			require.NoError(t, indexes.CreateIndex(ctx, &model.Index{CollectionID: 100, IndexID: id, FieldID: id, IndexName: "idx"}))
		}
		m := meta.NewMetaWithCollections(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionRestoring})
		cb := &Callbacks{Deps: Deps{Meta: m, IndexMeta: indexes}}
		before := publish.Times()
		raw := message.NewDropIndexMessageBuilderV2().WithHeader(&message.DropIndexMessageHeader{CollectionId: 100, IndexIds: ids}).
			WithBody(&message.DropIndexMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
		drop := func() error {
			return cb.dropIndexV2Callback(ctx, message.BroadcastResultDropIndexMessageV2{Message: message.MustAsBroadcastDropIndexMessageV2(raw)})
		}
		if len(ids) == 0 {
			mark := mockey.Mock((*index.IndexMeta).MarkIndexAsDeleted).Return(merr.ErrServiceUnavailable).Build()
			require.ErrorIs(t, drop(), merr.ErrServiceUnavailable)
			require.Equal(t, before, publish.Times())
			mark.UnPatch()
			require.NoError(t, drop(), "DropCollection clears the entire index set")
			require.Equal(t, before+1, publish.Times())
		} else {
			require.ErrorIs(t, drop(), merr.ErrServiceNotReady)
			require.Equal(t, before, publish.Times())
		}
		// Check the durable outcome before publishing or retrying.
		cb.IndexMeta, err = index.NewIndexMeta(ctx, catalog, []int64{100})
		require.NoError(t, err)
		for _, id := range []int64{11, 12} {
			require.Equal(t, len(ids) > 0, cb.IndexMeta.IsIndexExist(100, id))
		}
		m.AddCollection(&meta.CollectionInfo{ID: 100, State: etcdpb.CollectionState_CollectionCreated})
		require.NoError(t, drop())
		require.NoError(t, drop())
		require.False(t, cb.IndexMeta.IsIndexExist(100, 11))
		require.Equal(t, len(ids) > 0, cb.IndexMeta.IsIndexExist(100, 12))
		m.DropCollection(100)
		require.NoError(t, drop())
	}
}
