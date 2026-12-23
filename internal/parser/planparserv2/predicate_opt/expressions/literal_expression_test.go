package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Verify exact typing, leaf rebuilding, structural identity and native exports.
func TestLiteralExpression(t *testing.T) {
	value := semantics.NewInteger(semantics.Int64TypeNullable, 18)
	literal := NewLiteralExpression(value)
	require.Same(t, value, literal.Value())
	require.Same(t, value.Type(), literal.Type())
	require.Equal(t, LiteralKind, literal.Kind())
	require.Empty(t, literal.Children())
	rebuilt, err := literal.WithChildren(nil)
	require.NoError(t, err)
	require.Same(t, literal, rebuilt)
	_, err = literal.WithChildren([]Expression{literal})
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, IncompatibleChildren, failure.Category())
	same := NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 18))
	// Plain literals match by complete typed value.
	require.True(t, literal.Equal(same))
	differentType := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 18))
	require.False(t, literal.Equal(differentType))
	differentValue := NewLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 21))
	require.False(t, literal.Equal(differentValue))
	first, err := literal.ToExpr()
	require.NoError(t, err)
	first = proto.Clone(first).(*planpb.Expr)
	first.GetValueExpr().Value = semantics.NewInteger(semantics.Int64Type, 99).GetGenericValue()
	second, err := literal.ToExpr()
	require.NoError(t, err)
	require.Equal(t, int64(18), second.GetValueExpr().Value.GetInt64Val())
	require.Equal(t, int64(18), literal.Value().Integer())
	require.Equal(t, value.String(), literal.String())
	_, err = proto.Marshal(second)
	require.NoError(t, err)
	if assertions.Enabled {
		require.Panics(t, func() { literal.ChildAt(0) })
		require.Panics(t, func() { NewLiteralExpression(nil) })
	}
}

// Template provenance participates in structural equality and survives export.
func TestTemplateLiteralExpression(t *testing.T) {
	value := semantics.NewInteger(semantics.Int64Type, 7)
	templated := NewTemplateLiteralExpression(value, "ids")
	require.Same(t, value, templated.Value())
	require.Equal(t, "ids", templated.TemplateVariableName())
	require.Empty(t, NewLiteralExpression(value).TemplateVariableName())
	plain := NewLiteralExpression(value)
	require.False(t, templated.Equal(plain))
	require.False(t, plain.Equal(templated))
	require.True(t, plain.Equal(NewTemplateLiteralExpression(value, "")))
	same := NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 7), "ids")
	require.True(t, templated.Equal(same))
	require.True(t, same.Equal(templated))
	require.False(t, templated.Equal(NewTemplateLiteralExpression(value, "other")))
	require.False(t, templated.Equal(NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 8), "ids")))
	require.False(t, templated.Equal(NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64TypeNullable, 7), "ids")))
	// Bound names distinguish structural identity, but not semantic equivalence.
	require.True(t, plain.EquivalentConservatively(templated))
	require.True(t, templated.EquivalentConservatively(NewTemplateLiteralExpression(value, "other")))
	require.False(t, templated.EquivalentConservatively(NewTemplateLiteralExpression(semantics.NewInteger(semantics.Int64Type, 8), "ids")))
	// Value-only equality remains available to evaluation and folding callers.
	require.True(t, plain.Value().Equal(templated.Value()))
	left := NewSpecialFormExpression(In, []Expression{plain, templated})
	right := NewSpecialFormExpression(In, []Expression{plain, plain})
	require.False(t, left.Equal(right))
	exported, err := templated.ToExpr()
	require.NoError(t, err)
	require.Equal(t, "ids", exported.GetValueExpr().GetTemplateVariableName())
	require.Equal(t, int64(7), exported.GetValueExpr().GetValue().GetInt64Val())
}

// Verify composite constants remain leaves and unsupported content is refused before native export.
func TestLiteralEncoding(t *testing.T) {
	arrayType := semantics.NewArrayType(semantics.Int64TypeNullable, false)
	array := semantics.NewArray(arrayType, []*semantics.Value{semantics.NewInteger(semantics.Int64TypeNullable, 1)})
	literal := NewLiteralExpression(array)
	require.Zero(t, literal.ChildCount())
	native, err := literal.ToExpr()
	require.NoError(t, err)
	require.True(t, array.Equal(semantics.ValueFromGenericValue(arrayType, native.GetValueExpr().Value)))
	for _, value := range []*semantics.Value{
		semantics.NewNull(semantics.Int64TypeNullable),
		semantics.NewStruct(semantics.NewStructType(nil, false), nil),
		semantics.NewArray(arrayType, []*semantics.Value{semantics.NewNull(semantics.Int64TypeNullable)}),
		semantics.NewVarChar(semantics.NewVarCharType(nil, false), string([]byte{0xff})),
	} {
		require.False(t, LiteralEncodable(value))
		if assertions.Enabled {
			require.Panics(t, func() { NewLiteralExpression(value) })
		}
	}
}
