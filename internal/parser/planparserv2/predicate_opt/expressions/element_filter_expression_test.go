package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestElementFilterTypedBodyRebuild(t *testing.T) {
	scope := new(FieldScopeId)
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Bool, IsElementLevel: true, Nullable: true}
	column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	body := NewScopedReferenceExpression(column, semantics.BoolTypeNullable, "items[flag]", scope)
	document := NewReferenceExpression(&planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Bool}, semantics.BoolType, "enabled")
	yes := NewLiteralExpression(semantics.NewBool(semantics.BoolType, true))
	no := NewLiteralExpression(semantics.NewBool(semantics.BoolType, false))
	for _, predicate := range []Expression{nil, document} {
		original := NewElementFilterExpression(body, predicate, "items", scope)
		require.True(t, original.Equal(NewElementFilterExpression(body, predicate, "items", scope)))
		other := NewElementFilterExpression(body, predicate, "items", new(FieldScopeId))
		require.False(t, original.Equal(other))
		require.False(t, original.EquivalentConservatively(other))
		snapshot, err := original.ToExpr()
		require.NoError(t, err)
		same, err := original.WithChildren(original.Children())
		require.NoError(t, err)
		require.Same(t, original, same)
		for _, replacement := range []Expression{yes, no} {
			children := original.Children()
			children[0] = replacement
			rebuilt, err := original.WithChildren(children)
			require.NoError(t, err)
			got := rebuilt.(*ElementFilterExpression)
			require.Same(t, scope, got.FieldScopeId())
			require.True(t, predicate == got.Predicate())
			require.Same(t, semantics.BoolTypeNullable, got.Type())
			require.NoError(t, CheckSanity(got))
			expected := proto.Clone(snapshot).(*planpb.Expr)
			expected.GetElementFilterExpr().ElementExpr, err = replacement.ToExpr()
			require.NoError(t, err)
			native, err := got.ToExpr()
			require.NoError(t, err)
			require.True(t, proto.Equal(expected, native))
		}
		rebuilt, err := original.WithChildren([]Expression{body, no})
		require.NoError(t, err)
		got := rebuilt.(*ElementFilterExpression)
		require.Same(t, scope, got.FieldScopeId())
		require.Same(t, body, got.ElementExpr())
		native, err := got.ToExpr()
		require.NoError(t, err)
		expected := proto.Clone(snapshot).(*planpb.Expr)
		expected.GetElementFilterExpr().Predicate, err = no.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(expected, native))
		after, err := original.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(snapshot, after))
		integer := NewLiteralExpression(semantics.NewInteger(semantics.Int64Type, 1))
		for _, children := range [][]Expression{{integer}, {body, integer}, {body, yes, no}} {
			result, err := original.WithChildren(children)
			require.Nil(t, result)
			require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		}
	}
}
