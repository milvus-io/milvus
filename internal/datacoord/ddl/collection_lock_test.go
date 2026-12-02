package ddl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type lockGuard struct{ broadcaster.BroadcastAPI }

func (*lockGuard) Close() {}

func TestMaterializedViewDataDDLUsesSourceLock(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	c := &Callbacks{Deps: Deps{Meta: &meta.Meta{MetaStore: store}}}
	ctx := t.Context()
	_, err := c.StartLocalFlushBroadcast(ctx, 12)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	_, err = c.StartBroadcastForRestoreSnapshot(ctx, 12, "snap")
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)

	store.PutCollection(&metacache.CollectionInfo{ID: 10, DatabaseName: "db", Schema: &schemapb.CollectionSchema{Name: "source"}})
	store.PutCollection(&metacache.CollectionInfo{ID: 12, DatabaseName: "db", SourceCollectionID: 10, Schema: &schemapb.CollectionSchema{Name: "target"}})
	keys := []message.ResourceKey{message.NewSharedDBNameResourceKey("db"), message.NewExclusiveCollectionNameResourceKey("db", "source")}
	flush := mockey.Mock(broadcast.StartUnreplicableBroadcastWithResourceKeys).To(func(_ context.Context, got ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		require.Equal(t, keys, got)
		return &lockGuard{}, nil
	}).Build()
	defer flush.UnPatch()
	b, err := c.StartLocalFlushBroadcast(ctx, 12)
	require.NoError(t, err)
	b.Close()

	restore := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, got ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		require.Equal(t, append(keys, message.NewExclusiveSnapshotNameResourceKey(12, "snap")), got)
		return &lockGuard{}, nil
	}).Build()
	defer restore.UnPatch()
	b, err = c.StartBroadcastForRestoreSnapshot(ctx, 12, "snap")
	require.NoError(t, err)
	b.Close()
	restore.Return(nil, context.Canceled)
	_, err = c.StartBroadcastForRestoreSnapshot(ctx, 12, "snap")
	require.ErrorIs(t, err, context.Canceled)
}
