package translation

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Preserve the sampling factor and its optional inner predicate as one opaque Boolean leaf.
func TestOpaqueRandomSamplePredicate(t *testing.T) {
	translator := referenceTranslator(t, &schemapb.FieldSchema{FieldID: 100, Name: "age", DataType: schemapb.DataType_Int64})
	inner := &planpb.Expr{Expr: &planpb.Expr_UnaryRangeExpr{UnaryRangeExpr: &planpb.UnaryRangeExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64},
		Op:         planpb.OpType_GreaterThan,
		Value:      semantics.NewInteger(semantics.Int64Type, 18).GetGenericValue(),
	}}}
	for _, test := range []struct {
		name   string
		source *planpb.Expr
	}{
		{"bare", &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}},
		{"with predicate", &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.25, Predicate: inner}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := proto.Clone(test.source).(*planpb.Expr)
			for _, expected := range []*semantics.Type{nil, semantics.BoolType, semantics.BoolTypeNullable} {
				result, err := translator.FromExpr(source, expected)
				require.NoError(t, err)
				require.Equal(t, expressions.OpaqueKind, result.Kind())
				require.True(t, result.Type().Equal(semantics.BoolTypeNullable))
				require.Empty(t, result.Children())
				exported, err := result.ToExpr()
				require.NoError(t, err)
				require.True(t, proto.Equal(source, exported))
				again, err := result.ToExpr()
				require.NoError(t, err)
				require.Same(t, exported, again)
			}
			parent := &planpb.Expr{Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{Op: planpb.UnaryExpr_Not, Child: source}}}
			logical, err := translator.FromExpr(parent, nil)
			require.NoError(t, err)
			require.Equal(t, expressions.Not, logical.(*expressions.LogicalExpression).Operator())
			require.True(t, logical.Type().Equal(semantics.BoolTypeNullable))
			require.Equal(t, expressions.OpaqueKind, logical.ChildAt(0).Kind())
		})
	}
	if assertions.Enabled {
		require.Panics(t, func() {
			_, _ = translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5}}}, semantics.Int64Type)
		})
		require.Panics(t, func() { _, _ = translator.FromExpr(&planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{}}, nil) })
	}
}
