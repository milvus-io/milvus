package planparserv2

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLegacyOmissionElementFilterCutover(t *testing.T) {
	params := paramtable.Get()
	legacy, builtin := &params.CommonCfg.EnabledOptimizeExpr, &params.ProxyCfg.EnablePredicateOptimization
	oldLegacy, oldBuiltin := legacy.SwapTempValue("false"), builtin.SwapTempValue("false")
	t.Cleanup(func() { legacy.SwapTempValue(oldLegacy); builtin.SwapTempValue(oldBuiltin) })
	schema := newTestSchema(false)
	schema.StructArrayFields[0].Fields = append(schema.StructArrayFields[0].Fields, &schemapb.FieldSchema{FieldID: 954, Name: "struct_array[weight]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Float})
	schema.StructArrayFields[0].Fields = append(schema.StructArrayFields[0].Fields, &schemapb.FieldSchema{FieldID: 955, Name: "struct_array[tiny]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int8})
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, tc := range []struct{ name, input, expected string }{
		{"bounds", `ELEMENT_FILTER(struct_array, $[sub_int] > 10 AND $[sub_int] > 20)`, `ELEMENT_FILTER(struct_array, $[sub_int] > 20)`},
		{"membership", `ELEMENT_FILTER(struct_array, $[sub_int] == 1 OR $[sub_int] == 3)`, `ELEMENT_FILTER(struct_array, $[sub_int] IN [1,3])`},
		{"compact union", `ELEMENT_FILTER(struct_array, (4 <= $[sub_int] <= 6) OR (0 <= $[sub_int] <= 3) OR (8 <= $[sub_int] <= 9))`, `ELEMENT_FILTER(struct_array, ($[sub_int] >= 0 AND $[sub_int] <= 6) OR ($[sub_int] >= 8 AND $[sub_int] <= 9))`},
		{"document condition", `Int64Field > 10 AND Int64Field > 20 AND ELEMENT_FILTER(struct_array, $[sub_int] > 10 AND $[sub_int] > 20)`, `Int64Field > 20 AND ELEMENT_FILTER(struct_array, $[sub_int] > 20)`},
		{"separate MATCH binding", `MATCH_ANY(struct_array, $[sub_int] < 5) AND ELEMENT_FILTER(struct_array, $[sub_int] > 10 AND $[sub_int] > 20)`, `MATCH_ANY(struct_array, $[sub_int] < 5) AND ELEMENT_FILTER(struct_array, $[sub_int] > 20)`},
		{"false body", `Int64Field > 0 AND ELEMENT_FILTER(struct_array, $[sub_int] > 10 AND $[sub_int] < 5)`, `Int64Field > 0 AND ELEMENT_FILTER(struct_array, FALSE)`},
		{"true body", `Int64Field > 0 AND ELEMENT_FILTER(struct_array, $[sub_int] > 10 OR $[sub_int] <= 10)`, `Int64Field > 0 AND ELEMENT_FILTER(struct_array, TRUE)`},
		{"unsupported body", `Int64Field > 10 AND Int64Field > 20 AND ELEMENT_FILTER(struct_array, $[tiny] == 200)`, `Int64Field > 20 AND ELEMENT_FILTER(struct_array, $[tiny] == 200)`},
		{"float32 narrowing", `Int64Field > 10 AND Int64Field > 20 AND ELEMENT_FILTER(struct_array, $[weight] == 0.1)`, `Int64Field > 20 AND ELEMENT_FILTER(struct_array, $[weight] == 0.10000000149011612)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builtin.SwapTempValue("false")
			source, err := ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			expected, err := ParseExpr(helper, tc.expected, nil)
			require.NoError(t, err)
			if tc.name == "compact union" {
				// Chained ranges carry scalar descriptors, which reconstruction preserves.
				for _, interval := range []*planpb.Expr{expected.GetElementFilterExpr().ElementExpr.GetBinaryExpr().Left, expected.GetElementFilterExpr().ElementExpr.GetBinaryExpr().Right} {
					for _, bound := range []*planpb.Expr{interval.GetBinaryExpr().Left, interval.GetBinaryExpr().Right} {
						column := bound.GetUnaryRangeExpr().ColumnInfo
						column.DataType = column.ElementType
					}
				}
			}
			snapshot := proto.Clone(source)
			validations := 0
			candidate, err := orchestration.Optimize(source, helper, func(expr *planpb.Expr) error { validations++; return validateElementFilterPlacement(expr) })
			require.NoError(t, err)
			require.Equal(t, 1, validations)
			require.True(t, proto.Equal(expected, candidate), "expected %s\ngot %s", expected, candidate)
			require.True(t, proto.Equal(snapshot, source))
			// Candidate rejection must return the original complete element-filter plan.
			rejected := orchestration.Apply(source, helper, func(*planpb.Expr) error { return errors.New("fixture rejects candidate") })
			require.Same(t, source, rejected)
			builtin.SwapTempValue("true")
			served, err := ParseExpr(helper, tc.input, nil)
			require.NoError(t, err)
			require.True(t, proto.Equal(expected, served), "expected %s\ngot %s", expected, served)
			require.NotNil(t, served.GetElementFilterExpr())
		})
	}
	for _, text := range []string{`NOT ELEMENT_FILTER(struct_array, $[sub_int] > 10)`, `Int64Field > 0 OR ELEMENT_FILTER(struct_array, $[sub_int] > 10)`, `ELEMENT_FILTER(struct_array, Int64Field > 10)`} {
		_, err := ParseExpr(helper, text, nil)
		require.Error(t, err, text)
	}
}
