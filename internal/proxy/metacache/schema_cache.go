package metacache

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// GetWriteSchema returns the cached current write schema, refreshing from SN on a miss. Unlike
// the published read schema in CollectionInfo, this schema includes system fields.
func (info *CollectionInfo) GetWriteSchema(ctx context.Context) (*SchemaInfo, error) {
	if len(info.VChannels) == 0 {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d has no schema channel", info.CollID)
	}
	return streaming.WAL().SchemaClient().GetCurrentWriteSchema(ctx, streaming.GetCurrentWriteSchemaRequest{VChannel: info.VChannels[0]})
}

// loadCollectionSchema refreshes the published version on every MetaCache miss,
// including metadata-only changes that do not advance the schema version.
func loadCollectionSchema(ctx context.Context, collection *milvuspb.DescribeCollectionResponse) (*SchemaInfo, error) {
	return streaming.GetPublishedReadSchema(ctx, streaming.WAL(), collection)
}
