package predicatetest

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	FactorTenant int64 = 101
	FactorPrice  int64 = 102
	cfRating     int64 = 103
	cfName       int64 = 104
	cfFlag       int64 = 105
	cfPlain      int64 = 109
)

func FactorSchema(t testing.TB) *typeutil.SchemaHelper {
	fields := []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: FactorTenant, Name: "tenant", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: FactorPrice, Name: "price", DataType: schemapb.DataType_Double, Nullable: true},
		{FieldID: cfRating, Name: "rating", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: cfName, Name: "name", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{
			{Key: "max_length", Value: "64"},
			{Key: "enable_match", Value: "True"},
			{Key: "enable_analyzer", Value: "True"},
		}},
		{FieldID: cfFlag, Name: "flag", DataType: schemapb.DataType_Bool, Nullable: true},
		{FieldID: 106, Name: "JSONField", DataType: schemapb.DataType_JSON},
		{FieldID: 107, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		{FieldID: 108, Name: "ArrayInt", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}}},
		{FieldID: cfPlain, Name: "plain", DataType: schemapb.DataType_Int64},
	}
	schema := &schemapb.CollectionSchema{
		Name:               "common_factor_test",
		Fields:             fields,
		EnableDynamicField: true,
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	return helper
}

// ParseRaw parses an expression without running the rewriter, so the result
// is the unmodified tree used as the differential baseline.
func ParseRaw(t testing.TB, helper *typeutil.SchemaHelper, expr string) *planpb.Expr {
	e, err := parser.ParseExprTemplate(helper, expr, nil)
	require.NoError(t, err, expr)
	return e
}

func FactorRows() []Row {
	fields := []int64{FactorTenant, FactorPrice, cfRating, cfName, cfFlag, cfPlain}
	domains := map[int64][]any{
		FactorTenant: {nil, int64(7), int64(8)},
		FactorPrice:  {nil, 50.0, 150.0},
		cfRating:     {nil, int64(3), int64(5)},
		cfName:       {nil, "a", "b"},
		cfFlag:       {nil, true, false},
		cfPlain:      {int64(1), int64(2)},
	}
	return EnumerateRows(fields, domains)
}
