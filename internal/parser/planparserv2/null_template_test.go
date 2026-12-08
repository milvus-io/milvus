package planparserv2

import (
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Exercise the request representation: protobuf normalizes nil messages differently from JSON null.
func parseWireTemplateQuery(t *testing.T, schema *typeutil.SchemaHelper, expr string, value *schemapb.TemplateValue) (*planpb.PlanNode, error) {
	t.Helper()
	encoded, err := proto.Marshal(&milvuspb.QueryRequest{
		Expr: expr, ExprTemplateValues: map[string]*schemapb.TemplateValue{"v": value},
	})
	require.NoError(t, err)
	var request milvuspb.QueryRequest
	require.NoError(t, proto.Unmarshal(encoded, &request))
	return CreateRetrievePlan(schema, request.GetExpr(), request.GetExprTemplateValues())
}

func TestNullTemplateQueryValuesRejected(t *testing.T) {
	values := []struct {
		name  string
		value *schemapb.TemplateValue
	}{
		{"nil", nil},
		{"unset", &schemapb.TemplateValue{}},
		{"json_null", generateTemplateValue(schemapb.DataType_Array,
			generateTemplateArrayValue(schemapb.DataType_JSON, [][]byte{[]byte(`null`)}))},
		{"mixed_json_null", generateTemplateValue(schemapb.DataType_Array,
			generateTemplateArrayValue(schemapb.DataType_JSON, [][]byte{[]byte(`1`), []byte(`null`), []byte(`2`)}))},
		{"nested_json_null", generateTemplateValue(schemapb.DataType_Array,
			generateTemplateArrayValue(schemapb.DataType_JSON, [][]byte{[]byte(`[1, null]`)}))},
	}
	for _, dynamic := range []bool{false, true} {
		schema, err := typeutil.CreateSchemaHelper(newTestSchema(dynamic))
		require.NoError(t, err)
		fields := []string{"Int64Field", `JSONField["a"]`}
		if dynamic {
			fields = append(fields, "A")
		}
		for _, field := range fields {
			for _, op := range []string{"in", "not in", "=="} {
				for _, tc := range values {
					t.Run(fmt.Sprintf("dynamic=%v/%s/%s/%s", dynamic, field, op, tc.name), func(t *testing.T) {
						plan, err := parseWireTemplateQuery(t, schema, field+" "+op+" {v}", tc.value)
						require.Error(t, err)
						require.Nil(t, plan)
					})
				}
			}
		}
	}
}

func TestEmptyTemplateQueryValuesAreNotNull(t *testing.T) {
	schema := newTestSchema(true)
	for _, field := range schema.Fields {
		if field.Name == "Int64Field" || field.Name == "BoolField" || field.Name == "VarCharField" {
			field.Nullable = true
		}
	}
	helper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		expr    string
		value   *schemapb.TemplateValue
		literal string
	}{
		{"zero", "Int64Field == {v}", generateTemplateValue(schemapb.DataType_Int64, int64(0)), "Int64Field == 0"},
		{"false", "BoolField == {v}", generateTemplateValue(schemapb.DataType_Bool, false), "BoolField == false"},
		{"empty_string", "VarCharField == {v}", generateTemplateValue(schemapb.DataType_VarChar, ""), `VarCharField == ""`},
		{"null_string", "VarCharField == {v}", generateTemplateValue(schemapb.DataType_VarChar, "null"), `VarCharField == "null"`},
		{"json_null_string", "VarCharField in {v}", generateTemplateValue(schemapb.DataType_Array,
			generateTemplateArrayValue(schemapb.DataType_JSON, [][]byte{[]byte(`"null"`)})), `VarCharField in ["null"]`},
		{"empty_array", "Int64Field in {v}", generateTemplateValue(schemapb.DataType_Array, &schemapb.TemplateArrayValue{}), "Int64Field in []"},
		{"empty_not_in", "Int64Field not in {v}", generateTemplateValue(schemapb.DataType_Array, &schemapb.TemplateArrayValue{}), "Int64Field not in []"},
		{"nil_array_message", `JSONField["a"] in {v}`, generateTemplateValue(schemapb.DataType_Array, (*schemapb.TemplateArrayValue)(nil)), `JSONField["a"] in []`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := parseWireTemplateQuery(t, helper, tc.expr, tc.value)
			require.NoError(t, err)
			expected, err := CreateRetrievePlan(helper, tc.literal, nil)
			require.NoError(t, err)
			// Substitution retains annotations; values, operators and nullability must match the literal plan.
			require.Empty(t, cmp.Diff(expected, plan, protocmp.Transform(),
				protocmp.IgnoreFields(&planpb.Expr{}, "is_template"),
				protocmp.IgnoreFields(&planpb.UnaryRangeExpr{}, "template_variable_name"),
				protocmp.IgnoreFields(&planpb.TermExpr{}, "template_variable_name")))
		})
	}
}
