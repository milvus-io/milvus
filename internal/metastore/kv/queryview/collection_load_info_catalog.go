package queryview

import (
	"context"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// VersionedLoadInfoPrefix is the directory of the load config records, for
// tests that inspect the store.
var VersionedLoadInfoPrefix = metastore.LoadConfigType.Root()

// CollectionLoadInfoCatalog stores both the current intent and historical
// requirements (metastore.LoadConfigType). The owner serializes publications
// and reference acquisition with deletion; the catalog never decides which
// version is collectible.
type CollectionLoadInfoCatalog interface {
	List(context.Context) ([]*viewpb.CollectionLoadConfig, error)
	Save(context.Context, *viewpb.CollectionLoadConfig) error
	RemoveVersions(context.Context, int64, []uint64) error
	RemoveCollection(context.Context, int64) error
}

type collectionLoadInfoCatalog struct {
	catalog metastore.GenericCatalog
}

// NewCollectionLoadInfoCatalog returns the CollectionLoadInfoCatalog over
// catalog. A catalog built with generic.WithRetry retries a failed write
// until its ctx is done.
func NewCollectionLoadInfoCatalog(catalog metastore.GenericCatalog) CollectionLoadInfoCatalog {
	return &collectionLoadInfoCatalog{catalog: catalog}
}

// List reads only the independent QueryView records. Migration from legacy load
// metadata and broader crash-recovery integration are deliberately deferred.
func (c *collectionLoadInfoCatalog) List(ctx context.Context) ([]*viewpb.CollectionLoadConfig, error) {
	return metastore.ListLoadConfigs(ctx, c.catalog)
}

// Save publishes all requirements, including partition and replica membership,
// in one record. No legacy CollectionLoadInfo, PartitionLoadInfo or Replica is written.
func (c *collectionLoadInfoCatalog) Save(ctx context.Context, info *viewpb.CollectionLoadConfig) error {
	if info.GetVersion() == 0 {
		return merr.WrapErrServiceInternalMsg("cannot persist collection load info without a version")
	}
	return c.catalog.Update(ctx, metastore.SaveLoadConfig(info))
}

// RemoveVersions removes the versions in one write: one txn when they fit,
// ordered chunks otherwise.
func (c *collectionLoadInfoCatalog) RemoveVersions(ctx context.Context, collectionID int64, versions []uint64) error {
	return c.catalog.Update(ctx, lo.Map(versions, func(version uint64, _ int) metastore.UpdateAction {
		return metastore.DropLoadConfig(collectionID, version)
	})...)
}

// RemoveCollection removes every version of the collection's load config.
func (c *collectionLoadInfoCatalog) RemoveCollection(ctx context.Context, collectionID int64) error {
	return c.catalog.Update(ctx, metastore.DropLoadConfigsOfCollection(collectionID))
}
