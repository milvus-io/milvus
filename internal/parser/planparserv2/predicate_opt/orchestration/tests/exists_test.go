package tests

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/orchestration/internal/testutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestExistsOmission(t *testing.T) {
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "x", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 101, Name: "doc", DataType: schemapb.DataType_JSON, Nullable: true},
	}})
	require.NoError(t, err)
	exists := &planpb.Expr{Expr: &planpb.Expr_ExistsExpr{ExistsExpr: &planpb.ExistsExpr{Info: &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"a"}}}}}
	and := func(a, b *planpb.Expr) *planpb.Expr {
		return testutil.FactoringLogical(planpb.BinaryExpr_LogicalAnd, a, b)
	}
	or := func(a, b *planpb.Expr) *planpb.Expr {
		return testutil.FactoringLogical(planpb.BinaryExpr_LogicalOr, a, b)
	}
	f := testutil.FactoringComparison(100, 1)
	no := &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{Value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: false}}}}}
	for name, source := range map[string]*planpb.Expr{
		"absorption":        or(f, and(f, exists)),
		"outer NOT":         {Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: or(f, and(f, exists))}}},
		"decisive constant": and(no, exists),
	} {
		t.Run(name, func(t *testing.T) {
			before := proto.Clone(source)
			candidate, err := orchestration.Optimize(source, schema, func(*planpb.Expr) error { return nil })
			require.NoError(t, err)
			expected := f
			if name == "outer NOT" {
				expected = &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: f}}}
			}
			if name == "decisive constant" {
				expected = &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: &planpb.Expr{Expr: &planpb.Expr_AlwaysTrueExpr{AlwaysTrueExpr: &planpb.AlwaysTrueExpr{}}}}}}
			}
			require.True(t, proto.Equal(expected, candidate), "%s", candidate)
			require.True(t, proto.Equal(before, source))
		})
	}
}
