package streaming

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// GetPublishedReadSchema binds a Coordinator description to the exact SN read schema.
func GetPublishedReadSchema(ctx context.Context, wal WALAccesser, collection *milvuspb.DescribeCollectionResponse) (*schemautil.SchemaInfo, error) {
	if len(collection.GetVirtualChannelNames()) == 0 {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d has no schema channel", collection.GetCollectionID())
	}
	full, err := wal.SchemaClient().GetSchemaVersion(ctx, GetSchemaVersionRequest{
		VChannel: collection.GetVirtualChannelNames()[0], Version: collection.GetSchema().GetVersion(), BypassCache: true,
	})
	if err != nil {
		return nil, err
	}
	// Only the protobuf envelope and field slice are detached. Field nodes stay
	// shared and immutable; build the read indices once for this cache entry so
	// name lookup has the same visibility as field enumeration.
	schema := schemautil.ShallowSchema(full.CollectionSchema)
	schema.Fields = make([]*schemapb.FieldSchema, 0, len(full.GetFields()))
	for _, field := range full.GetFields() {
		if !common.IsSystemField(field.GetFieldID()) {
			schema.Fields = append(schema.Fields, field)
		}
	}
	return schemautil.NewSchemaInfo(schema)
}
