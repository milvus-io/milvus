package dml

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/internal/querytest"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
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
			err := task.upsertReadSchema(published, []string{"id"})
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
	for _, tc := range []struct {
		name    string
		version int32
		wrongID bool
		output  []string
		err     error
		want    error
	}{
		{name: "same version", version: 1},
		{name: "lookup error", err: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "collection replaced", wrongID: true, want: merr.ErrCollectionNotFound},
		{name: "missing lookup dependency", output: []string{"missing"}, want: merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := createTestUpdateTask()
			task.req.PartialUpdate = false
			task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Name: "test", Version: 1, Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}})
			read := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
			read.Version = tc.version
			id := task.collectionID
			if tc.wrongID {
				id++
			}
			host := &dmlReadHost{meta: &queryclient.CollectionMetadata{CollectionID: id, Schema: mustNewSchemaInfo(read)}, err: tc.err}
			querytest.UseBatch(t)
			client := host.client(t, nil)
			client.onBound = func(b *frame.ReadBinding) { assert.Same(t, read, b.ReadSchema) }
			task.node.(*mockUpsertNode).client = client
			task.partitionKeyMode = true
			_, _, err := retrieveByPKs(t.Context(), task, partialUpdateCASIDs([]int64{2}), tc.output)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
