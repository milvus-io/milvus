package clustering

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestValidateSchema(t *testing.T) {
	require.NoError(t, ValidateSchema(nil))
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{DataType: schemapb.DataType_SparseFloatVector}}}
	require.NoError(t, ValidateSchema(schema), "ordinary sparse fields do not use Global Stats")
	schema.Functions = []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_TextEmbedding}}
	require.NoError(t, ValidateSchema(schema))
	schema.Functions = append(schema.Functions, &schemapb.FunctionSchema{Type: schemapb.FunctionType_BM25})
	require.ErrorIs(t, ValidateSchema(schema), merr.ErrServiceUnimplemented)
}
