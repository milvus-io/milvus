package dml

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// upsertReadSchema checks the exact published schema selected for each read.
// The mutation keeps its WAL write schema, which can be ahead of publication.
func (t *UpsertTask) upsertReadSchema(readSchema *metacache.SchemaInfo, outputFields []string) error {
	if readSchema.GetVersion() == t.schema.GetVersion() {
		return nil
	}
	if t.req.GetPartialUpdate() {
		// A wildcard read supplies every inherited value. Require the same input
		// columns, including StructArray children and dynamic-field identity;
		// otherwise absent data could silently become NULL/default during merge.
		// Function outputs are regenerated from the merged inputs.
		if !proto.Equal(upsertInputSchema(readSchema.CollectionSchema), upsertInputSchema(t.schema.CollectionSchema)) {
			return merr.WrapErrServiceUnavailableMsg("partial upsert awaits publication of changed input fields")
		}
	} else {
		// Full AutoID/RLS upserts only retrieve their explicit lookup dependencies.
		for _, name := range outputFields {
			writeField, err := t.schema.SchemaHelper.GetFieldFromName(name)
			if err != nil {
				return err
			}
			readField, err := readSchema.SchemaHelper.GetFieldFromName(name)
			if err != nil || !proto.Equal(readField, writeField) {
				return merr.WrapErrServiceUnavailableMsg("upsert awaits publication of lookup field %s", name)
			}
		}
	}
	return nil
}

func upsertInputSchema(schema *schemapb.CollectionSchema) *schemapb.CollectionSchema {
	fields := make([]*schemapb.FieldSchema, 0, len(schema.GetFields()))
	for _, field := range schema.GetFields() {
		if !common.IsSystemField(field.GetFieldID()) && !field.GetIsFunctionOutput() {
			fields = append(fields, field)
		}
	}
	return &schemapb.CollectionSchema{
		Fields: fields, StructArrayFields: schema.GetStructArrayFields(),
		EnableDynamicField: schema.GetEnableDynamicField(),
	}
}
