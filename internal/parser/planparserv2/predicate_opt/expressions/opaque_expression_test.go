package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Verify opaque occurrence identity and leaf behavior without exposing native descendants.
func TestOpaqueExpression(t *testing.T) {
	literal := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	child, err := literal.ToExpr()
	require.NoError(t, err)
	source := &planpb.Expr{Expr: &planpb.Expr_RandomSampleExpr{RandomSampleExpr: &planpb.RandomSampleExpr{SampleFactor: 0.5, Predicate: child}}}
	opaque := NewOpaqueExpression(source, semantics.BoolTypeNullable, "sampling")
	require.Same(t, semantics.BoolTypeNullable, opaque.Type())
	require.Equal(t, OpaqueKind, opaque.Kind())
	require.Equal(t, "sampling", opaque.DisplayName())
	require.Empty(t, opaque.Children())
	rebuilt, err := opaque.WithChildren(nil)
	require.NoError(t, err)
	require.Same(t, opaque, rebuilt)
	require.True(t, opaque.Equal(rebuilt))
	require.False(t, opaque.Equal(NewOpaqueExpression(source, opaque.Type(), "sampling")))
	require.False(t, opaque.Equal(literal))
	rejected, err := opaque.WithChildren([]Expression{literal})
	require.Nil(t, rejected)
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, IncompatibleChildren, failure.Category())
	require.Contains(t, opaque.String(), "sampling")
	require.NotContains(t, opaque.String(), "sample_factor")
	if assertions.Enabled {
		require.Panics(t, func() { opaque.ChildAt(0) })
		require.Panics(t, func() { NewOpaqueExpression(nil, opaque.Type(), "") })
		require.Panics(t, func() { NewOpaqueExpression(&planpb.Expr{}, opaque.Type(), "") })
		require.Panics(t, func() { NewOpaqueExpression(source, nil, "") })
	}
}

// Verify source sharing and repeated exports; callers must treat the source as immutable.
func TestOpaqueOwnership(t *testing.T) {
	source := &planpb.Expr{IsTemplate: true, Expr: &planpb.Expr_UnaryExpr{UnaryExpr: &planpb.UnaryExpr{
		Op:    planpb.UnaryExpr_Not,
		Child: &planpb.Expr{Expr: &planpb.Expr_ValueExpr{ValueExpr: &planpb.ValueExpr{TemplateVariableName: "pending"}}},
	}}}
	opaque := NewOpaqueExpression(source, semantics.BoolTypeNullable, "preserved subtree")
	first, err := opaque.ToExpr()
	require.NoError(t, err)
	require.Same(t, source, first)
	second, err := opaque.ToExpr()
	require.NoError(t, err)
	require.Same(t, first, second)
	parent := NewLogicalExpression(Not, []Expression{opaque})
	exportedParent, err := parent.ToExpr()
	require.NoError(t, err)
	require.Same(t, first, exportedParent.GetUnaryExpr().Child)
}
