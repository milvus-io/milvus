package queryview

import (
	"context"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// QueryViewCatalog persists the QueryViews QueryCoord owns
// (metastore.CoordQueryViewType). StreamingNode persists WAL-bound query
// view meta through StreamingNodeCataLog.
type QueryViewCatalog interface {
	// ListQueryViews loads all persisted query views.
	ListQueryViews(ctx context.Context) ([]*viewpb.QueryViewOfShard, error)

	// SaveQueryViews atomically persists a batch of query views.
	// - State == Dropped: deletes the record.
	// - Otherwise: saves the view (ready_segment_ids cleared).
	SaveQueryViews(ctx context.Context, views []*viewpb.QueryViewOfShard) error
}

type queryViewCatalog struct {
	catalog metastore.GenericCatalog
}

// NewQueryViewCatalog returns the QueryViewCatalog over catalog. A catalog
// built with generic.WithRetry retries a failed save until its ctx is done.
func NewQueryViewCatalog(catalog metastore.GenericCatalog) QueryViewCatalog {
	return &queryViewCatalog{catalog: catalog}
}

// ListQueryViews fails on the first record, in key order, that does not
// decode or whose value names another key.
func (c *queryViewCatalog) ListQueryViews(ctx context.Context) ([]*viewpb.QueryViewOfShard, error) {
	return metastore.ListCoordQueryViews(ctx, c.catalog)
}

// SaveQueryViews writes views in one txn, or fails without writing.
func (c *queryViewCatalog) SaveQueryViews(ctx context.Context, views []*viewpb.QueryViewOfShard) error {
	if len(views) == 0 {
		return nil
	}
	return c.catalog.UpdateAtomic(ctx, metastore.SaveCoordQueryViews(views)...)
}
