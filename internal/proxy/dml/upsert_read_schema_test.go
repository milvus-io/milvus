package dml

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestUpsertReadSchemaDuringPublication(t *testing.T) {
	base := &schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
	}}
	for _, test := range []struct {
		name    string
		partial bool
		change  func(*schemapb.CollectionSchema)
		blocked bool
	}{
		{"new function output", true, func(s *schemapb.CollectionSchema) {
			s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "sparse", IsFunctionOutput: true, DataType: schemapb.DataType_SparseFloatVector})
		}, false},
		{"new inherited column", true, func(s *schemapb.CollectionSchema) {
			s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "new", Nullable: true, DataType: schemapb.DataType_Int64})
		}, true},
		{"same name different identity", true, func(s *schemapb.CollectionSchema) { s.Fields[1].FieldID = 102 }, true},
		{"dynamic enabled", true, func(s *schemapb.CollectionSchema) {
			s.EnableDynamicField = true
			s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 104, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true})
		}, true},
		{"struct array added", true, func(s *schemapb.CollectionSchema) {
			s.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 105, Name: "items", Fields: []*schemapb.FieldSchema{{FieldID: 106, Name: "value", DataType: schemapb.DataType_Int64}}}}
		}, true},
		{"removed column", true, func(s *schemapb.CollectionSchema) { s.Fields = s.Fields[:1] }, true},
		{"full lookup independent of new column", false, func(s *schemapb.CollectionSchema) {
			s.Fields = append(s.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "new", Nullable: true, DataType: schemapb.DataType_Int64})
		}, false},
		{"full lookup changed identity", false, func(s *schemapb.CollectionSchema) { s.Fields[0].FieldID = 103 }, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			task := createTestUpdateTask()
			write := proto.Clone(base).(*schemapb.CollectionSchema)
			write.Version = 2
			test.change(write)
			task.schema = mustNewSchemaInfo(write)
			task.req.PartialUpdate = test.partial
			published := mustNewSchemaInfo(base)
			err := task.validateUpsertReadSchema(published, []string{"id"})
			if test.blocked {
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			} else {
				require.NoError(t, err)
			}
			require.EqualValues(t, 2, task.schema.GetVersion(), "write encoding must stay on the admitted schema")
		})
	}
}

func TestUpsertReadSchemaResolution(t *testing.T) {
	task := createTestUpdateTask()
	task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Version: 1, Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}})
	require.NoError(t, task.validateUpsertReadSchema(task.schema, []string{"id"}))
	older := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
	older.Version = 0
	require.ErrorIs(t, task.validateUpsertReadSchema(mustNewSchemaInfo(older), []string{"unknown"}), merr.ErrParameterInvalid)
}
