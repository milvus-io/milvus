package querycoordv2

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
)

// metaPrefetch lists the records QueryCoord recovers in full while it
// initializes, load configs and QueryViews, in the background before
// QueryCoord initializes, so the cold reads overlap DataCoord recovery. The
// catalogs wrapped by it serve their first List from that listing.
//
// The listings stay exact until QueryCoord writes: nothing else writes these
// records before MixCoord registers the DDL callbacks and serves RPCs, which
// it does only after QueryCoord has initialized. A write through a wrapped
// catalog therefore drops both listings, and release, called once
// QueryCoord has initialized, makes the wrappers pass-throughs.
type metaPrefetch struct {
	mu          sync.Mutex
	queryViews  *conc.Future[[]*viewpb.QueryViewOfShard]
	loadConfigs *conc.Future[[]*viewpb.CollectionLoadConfig]
}

// startMetaPrefetch starts listing the load configs and QueryViews of
// catalog.
func startMetaPrefetch(ctx context.Context, catalog metastore.GenericCatalog) *metaPrefetch {
	return &metaPrefetch{
		queryViews: conc.Go(func() ([]*viewpb.QueryViewOfShard, error) {
			return metastore.ListCoordQueryViews(ctx, catalog)
		}),
		loadConfigs: conc.Go(func() ([]*viewpb.CollectionLoadConfig, error) {
			return metastore.ListLoadConfigs(ctx, catalog)
		}),
	}
}

// release stops serving the listings.
func (p *metaPrefetch) release() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queryViews, p.loadConfigs = nil, nil
}

func (p *metaPrefetch) takeQueryViews() *conc.Future[[]*viewpb.QueryViewOfShard] {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	f := p.queryViews
	p.queryViews = nil
	return f
}

func (p *metaPrefetch) takeLoadConfigs() *conc.Future[[]*viewpb.CollectionLoadConfig] {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	f := p.loadConfigs
	p.loadConfigs = nil
	return f
}

// awaitPrefetch returns the listing of f when it succeeded; ok is false when
// there is none, it failed, or ctx is done first, and the caller lists
// again, as a listing started now would have been attempted.
func awaitPrefetch[T any](ctx context.Context, f *conc.Future[T]) (v T, ok bool) {
	if f == nil {
		return v, false
	}
	select {
	case <-f.Inner():
		v, err := f.Await()
		return v, err == nil
	case <-ctx.Done():
		return v, false
	}
}

// prefetchedLoadInfoCatalog serves its first List from the prefetched load
// configs; any write discards the prefetch.
type prefetchedLoadInfoCatalog struct {
	queryview.CollectionLoadInfoCatalog
	prefetch *metaPrefetch
}

func (c *prefetchedLoadInfoCatalog) List(ctx context.Context) ([]*viewpb.CollectionLoadConfig, error) {
	if configs, ok := awaitPrefetch(ctx, c.prefetch.takeLoadConfigs()); ok {
		return configs, nil
	}
	return c.CollectionLoadInfoCatalog.List(ctx)
}

func (c *prefetchedLoadInfoCatalog) Save(ctx context.Context, info *viewpb.CollectionLoadConfig) error {
	c.prefetch.release()
	return c.CollectionLoadInfoCatalog.Save(ctx, info)
}

func (c *prefetchedLoadInfoCatalog) RemoveVersions(ctx context.Context, collectionID int64, versions []uint64) error {
	c.prefetch.release()
	return c.CollectionLoadInfoCatalog.RemoveVersions(ctx, collectionID, versions)
}

func (c *prefetchedLoadInfoCatalog) RemoveCollection(ctx context.Context, collectionID int64) error {
	c.prefetch.release()
	return c.CollectionLoadInfoCatalog.RemoveCollection(ctx, collectionID)
}
