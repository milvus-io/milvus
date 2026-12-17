package querycoordv2

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/generic"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// failingListCatalog fails every List.
type failingListCatalog struct{ metastore.GenericCatalog }

func (failingListCatalog) List(context.Context, *metastore.ModelType, []string, metastore.ListOptions) (metastore.ListResult, error) {
	return metastore.ListResult{}, errors.New("list failed")
}

func TestMetaPrefetch(t *testing.T) {
	ctx := context.Background()
	newCatalog := func(t *testing.T) metastore.GenericCatalog {
		client, _ := kvfactory.GetEtcdAndPath()
		base := etcdkv.NewEtcdKV(client, "meta-prefetch-"+uuid.New().String())
		t.Cleanup(func() { _ = base.RemoveWithPrefix(context.Background(), "") })
		catalog := generic.NewCatalog(base, "")
		for _, version := range []uint64{1, 2} {
			require.NoError(t, catalog.Update(ctx, metastore.SaveLoadConfig(&viewpb.CollectionLoadConfig{CollectionID: 1, Version: version})))
		}
		return catalog
	}
	versions := func(t *testing.T, c queryview.CollectionLoadInfoCatalog) int {
		configs, err := c.List(ctx)
		require.NoError(t, err)
		return len(configs)
	}
	save3 := func(t *testing.T, c metastore.GenericCatalog) {
		require.NoError(t, c.Update(ctx, metastore.SaveLoadConfig(&viewpb.CollectionLoadConfig{CollectionID: 1, Version: 3})))
	}

	t.Run("serves the first listing from the prefetch", func(t *testing.T) {
		catalog := newCatalog(t)
		prefetch := startMetaPrefetch(ctx, catalog)
		<-prefetch.loadConfigs.Inner()
		wrapped := &prefetchedLoadInfoCatalog{queryview.NewCollectionLoadInfoCatalog(catalog), prefetch}
		// A change made behind the prefetch is not seen: the listing is replayed.
		save3(t, catalog)
		require.Equal(t, 2, versions(t, wrapped))
		require.Equal(t, 3, versions(t, wrapped), "later listings read the store")
	})

	t.Run("a write through it drops the prefetch", func(t *testing.T) {
		catalog := newCatalog(t)
		prefetch := startMetaPrefetch(ctx, catalog)
		wrapped := &prefetchedLoadInfoCatalog{queryview.NewCollectionLoadInfoCatalog(catalog), prefetch}
		require.NoError(t, wrapped.Save(ctx, &viewpb.CollectionLoadConfig{CollectionID: 1, Version: 3}))
		require.Equal(t, 3, versions(t, wrapped))
		require.Nil(t, prefetch.takeQueryViews(), "a write drops every listing")
	})

	t.Run("release makes it a pass-through", func(t *testing.T) {
		catalog := newCatalog(t)
		prefetch := startMetaPrefetch(ctx, catalog)
		wrapped := &prefetchedLoadInfoCatalog{queryview.NewCollectionLoadInfoCatalog(catalog), prefetch}
		prefetch.release()
		save3(t, catalog)
		require.Equal(t, 3, versions(t, wrapped))
	})

	t.Run("a failed prefetch lists again", func(t *testing.T) {
		catalog := newCatalog(t)
		prefetch := startMetaPrefetch(ctx, failingListCatalog{catalog})
		wrapped := &prefetchedLoadInfoCatalog{queryview.NewCollectionLoadInfoCatalog(catalog), prefetch}
		require.Equal(t, 2, versions(t, wrapped))
	})

	t.Run("a nil prefetch passes through", func(t *testing.T) {
		catalog := newCatalog(t)
		var prefetch *metaPrefetch
		prefetch.release()
		wrapped := &prefetchedLoadInfoCatalog{queryview.NewCollectionLoadInfoCatalog(catalog), prefetch}
		require.Equal(t, 2, versions(t, wrapped))
		require.NoError(t, wrapped.RemoveCollection(ctx, 1))
		require.Equal(t, 0, versions(t, wrapped))
	})
}
