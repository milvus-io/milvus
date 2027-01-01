package growingruntime

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// A write schema and all segments allocated under it share one binding. Even
// an empty segment can outlive the schema and open its writer after an ALTER.
type textResources = typeutil.SharedReference[*textBinding]

type textBinding struct {
	*fileresource.Resources
	owner *segcore.CCollection
}

func (b *textBinding) Close() {
	b.owner.Release()
	b.Resources.Close()
}

func prepareTextResources(ctx context.Context, schema *schemapb.CollectionSchema) (*textResources, error) {
	if !fileresource.HasTextMatch(schema) {
		return nil, nil
	}
	resources, err := fileresource.AcquireTextMatch(ctx, schema)
	if err != nil {
		return nil, err
	}
	owner, err := segcore.PrepareTextSchema(schema, resources.ExtraInfo())
	if err != nil {
		resources.Close()
		return nil, err
	}
	return typeutil.NewSharedReference(&textBinding{Resources: resources, owner: owner}), nil
}

type preparedWriteSchema struct {
	schema    *schemapb.CollectionSchema
	resources *textResources
}

func (s *preparedWriteSchema) release() {
	if s != nil && s.resources != nil {
		s.resources.Close()
	}
}

// Snapshots clone the encoding schema for each segment. Legacy histories can
// have different schema bodies at the same version, so check both before reuse.
type snapshotTextResources map[int32][]*preparedWriteSchema

func (s snapshotTextResources) acquire(ctx context.Context, schema *schemapb.CollectionSchema) (*textResources, error) {
	if schema == nil {
		return nil, nil
	}
	version := schema.GetVersion()
	for _, entry := range s[version] {
		if proto.Equal(entry.schema, schema) {
			return cloneTextResources(entry.resources), nil
		}
	}
	resources, err := prepareTextResources(ctx, schema)
	if err != nil {
		return nil, err
	}
	s[version] = append(s[version], &preparedWriteSchema{schema: schema, resources: resources})
	return cloneTextResources(resources), nil
}

func cloneTextResources(resources *textResources) *textResources {
	if resources == nil {
		return nil
	}
	return resources.Clone()
}

func (s snapshotTextResources) close() {
	for _, entries := range s {
		for _, entry := range entries {
			entry.release()
		}
	}
}
