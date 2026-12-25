package segments

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Physical metadata outlives the Collection used for initial preparation.
// It is installed before publishing a QueryView segment and never mutated.
type sealedRuntimeMetadata struct {
	database      string
	resourceGroup string
	delta         DeltaStorageMetadata
}

// DeltaStorageMetadata captures the decoding and storage settings needed
// for historical mutations after the preparing collection has been detached.
type DeltaStorageMetadata struct {
	Schema            *schemapb.CollectionSchema
	PrimaryKeyType    schemapb.DataType
	External          bool
	MilvusTable       bool
	MilvusTableRealPK bool
	Source            string
	Spec              string
}

func newDeltaStorageMetadata(schema *schemapb.CollectionSchema) DeltaStorageMetadata {
	resolver := typeutil.NewStorageColumnResolver(schema)
	return DeltaStorageMetadata{
		Schema:            schema,
		PrimaryKeyType:    GetPkField(schema).GetDataType(),
		External:          typeutil.IsExternalCollection(schema),
		MilvusTable:       resolver.IsMilvusTable(),
		MilvusTableRealPK: resolver.IsMilvusTable() && HasExternalPrimaryKey(schema),
		Source:            schema.GetExternalSource(),
		Spec:              schema.GetExternalSpec(),
	}
}

// DeltaStorage returns a copy so callers cannot change the segment's metadata.
func (s *LocalSegment) DeltaStorage() DeltaStorageMetadata {
	if s.sealedMetadata != nil {
		return s.sealedMetadata.delta
	}
	return newDeltaStorageMetadata(s.collection.Schema())
}

// FinalizeLoad caches the estimate and drops load-only metadata after all
// initial load work has finished. Detach the preparing collection before
// publishing the segment. Each QueryView supplies its own pinned collection.
// The load manifest must remain open until this returns.
func (s *LocalSegment) FinalizeLoad(ctx context.Context) error {
	if err := s.compactLoadInfoForRuntime(ctx); err != nil {
		return err
	}
	if s.resourceUsageCache.Load() == nil {
		return merr.WrapErrServiceInternalMsg("segment %d has no finalized resource estimate", s.ID())
	}
	s.sealedMetadata = &sealedRuntimeMetadata{
		database:      s.collection.GetDBName(),
		resourceGroup: s.collection.GetResourceGroup(),
		delta:         newDeltaStorageMetadata(s.collection.Schema()),
	}
	s.collection = nil
	return nil
}
