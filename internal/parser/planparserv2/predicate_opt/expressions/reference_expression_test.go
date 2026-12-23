package expressions

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Verify column identity, exact typing and leaf reconstruction without diagnostic-name identity.
func TestReferenceExpression(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, Nullable: true}
	reference := NewReferenceExpression(column, semantics.Int64TypeNullable, "age")
	require.Same(t, semantics.Int64TypeNullable, reference.Type())
	require.Equal(t, int64(100), reference.FieldID())
	require.Equal(t, "age", reference.DisplayName())
	require.Equal(t, ReferenceKind, reference.Kind())
	require.Empty(t, reference.Children())
	rebuilt, err := reference.WithChildren(nil)
	require.NoError(t, err)
	require.Same(t, reference, rebuilt)
	_, err = reference.WithChildren([]Expression{reference})
	var failure *ExpressionError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, IncompatibleChildren, failure.Category())
	require.True(t, reference.Equal(NewReferenceExpression(column, semantics.Int64TypeNullable, "renamed")))
	column.FieldId++
	require.False(t, reference.Equal(NewReferenceExpression(column, semantics.Int64TypeNullable, "age")))
	require.Contains(t, reference.String(), "age")
	if assertions.Enabled {
		require.Panics(t, func() { reference.ChildAt(0) })
		require.Panics(t, func() { NewReferenceExpression(nil, semantics.Int64TypeNullable, "") })
		require.Panics(t, func() { NewReferenceExpression(column, semantics.Int64Type, "") })
	}
}

// Verify resolved path typing, native metadata preservation and isolation from source/accessor mutation.
func TestReferenceOwnership(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 101, DataType: schemapb.DataType_JSON, NestedPath: []string{"name"}, IsPartitionKey: true}
	column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	bound := uint64(32)
	typ := semantics.NewVarCharType(&bound, true)
	reference := NewReferenceExpression(column, typ, "name")
	expected := proto.Clone(column).(*planpb.ColumnInfo)
	column.NestedPath[0] = "changed"
	reference.NestedPath()[0] = "changed again"
	reference.ColumnInfo().FieldId = 999
	first, err := reference.ToExpr()
	require.NoError(t, err)
	require.True(t, proto.Equal(expected, first.GetColumnExpr().Info))
	second := reference.GetExpr()
	require.Same(t, first, second)
	require.True(t, proto.Equal(expected, second.GetColumnExpr().Info))
	require.Same(t, typ, reference.Type())
	require.False(t, reference.Equal(NewReferenceExpression(expected, semantics.NewVarCharType(nil, true), "name")))
	differentPath := proto.Clone(expected).(*planpb.ColumnInfo)
	differentPath.NestedPath[0] = "other"
	require.False(t, reference.Equal(NewReferenceExpression(differentPath, typ, "name")))
	differentFlags := proto.Clone(expected).(*planpb.ColumnInfo)
	differentFlags.IsPartitionKey = false
	differentFlags.ProtoReflect().SetUnknown(nil)
	require.True(t, reference.Equal(NewReferenceExpression(differentFlags, typ, "name")))
	differentFlags.IsElementLevel = true
	require.False(t, reference.Equal(NewReferenceExpression(differentFlags, typ, "name")))
}

func TestLegacyStringReference(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_String, Nullable: nullable}
		typ := semantics.NewVarCharType(nil, nullable)
		reference := NewReferenceExpression(column, typ, "legacy")
		exported, err := reference.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(column, exported.GetColumnExpr().Info))
		if assertions.Enabled {
			bound := uint64(8)
			require.Panics(t, func() { NewReferenceExpression(column, semantics.NewVarCharType(&bound, nullable), "") })
			require.Panics(t, func() { NewReferenceExpression(column, typ.WithNullability(!nullable), "") })
			require.Panics(t, func() { NewReferenceExpression(column, semantics.Int64Type.WithNullability(nullable), "") })
		}
	}
}

func TestReferenceComponentPaths(t *testing.T) {
	makeReference := func(kind schemapb.DataType, path ...string) *ReferenceExpression {
		return NewReferenceExpression(&planpb.ColumnInfo{
			FieldId: 100, DataType: kind, ElementType: schemapb.DataType_Int64, NestedPath: path,
		}, semantics.Int64Type, "")
	}
	plain := makeReference(schemapb.DataType_Int64)
	require.Zero(t, plain.PathLength())

	source := []string{"items", "0"}
	json := makeReference(schemapb.DataType_JSON, source...)
	source[0] = "changed"
	require.Equal(t, 2, json.PathLength())
	require.Equal(t, NewJSONTokenComponent("items"), json.PathComponentAt(0))
	require.Equal(t, NewJSONTokenComponent("0"), json.PathComponentAt(1))
	component := json.PathComponentAt(0)
	component.text = "changed copy"
	require.True(t, json.Equal(makeReference(schemapb.DataType_JSON, "items", "0")))
	require.False(t, json.Equal(makeReference(schemapb.DataType_JSON, "0", "items")))
	require.False(t, json.Equal(makeReference(schemapb.DataType_JSON, "items")))

	array := makeReference(schemapb.DataType_Array, "0")
	require.Equal(t, NewIndexComponent(0), array.PathComponentAt(0))
	require.True(t, array.Equal(makeReference(schemapb.DataType_Array, "0")))
	require.False(t, array.Equal(makeReference(schemapb.DataType_Array, "1")))
	require.False(t, array.Equal(makeReference(schemapb.DataType_JSON, "0")))
	require.Equal(t, int64(9223372036854775807), makeReference(schemapb.DataType_Array, "9223372036854775807").PathComponentAt(0).Index())
	exported, err := array.ToExpr()
	require.NoError(t, err)
	require.Equal(t, []string{"0"}, exported.GetColumnExpr().Info.NestedPath)
	require.Equal(t, schemapb.DataType_Array, exported.GetColumnExpr().Info.DataType)
}

func TestPathComponentKinds(t *testing.T) {
	field, index, token := NewFieldComponent("0"), NewIndexComponent(0), NewJSONTokenComponent("0")
	require.Equal(t, "0", field.Text())
	require.Equal(t, int64(0), index.Index())
	require.Equal(t, "0", token.Text())
	require.NotEqual(t, field, index)
	require.NotEqual(t, field, token)
	require.NotEqual(t, index, token)
	if assertions.Enabled {
		require.Panics(t, func() { field.Index() })
		require.Panics(t, func() { index.Text() })
		require.Panics(t, func() { PathComponent{}.Text() })
	}
}

func TestReferenceFieldScopeIdentity(t *testing.T) {
	column := &planpb.ColumnInfo{FieldId: 100, DataType: schemapb.DataType_Int64, ElementType: schemapb.DataType_Int64, IsElementLevel: true, Nullable: true}
	column.ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	scope, otherScope := new(FieldScopeId), new(FieldScopeId)
	require.NotSame(t, scope, otherScope)
	first := NewScopedReferenceExpression(column, semantics.Int64TypeNullable, "price", scope)
	same := NewScopedReferenceExpression(column, semantics.Int64TypeNullable, "renamed", scope)
	other := NewScopedReferenceExpression(column, semantics.Int64TypeNullable, "price", otherScope)
	unbound := NewReferenceExpression(column, semantics.Int64TypeNullable, "price")
	require.Same(t, scope, first.FieldScopeId())
	require.Nil(t, unbound.FieldScopeId())
	require.True(t, first.Equal(same))
	require.True(t, first.EquivalentConservatively(same))
	for _, different := range []*ReferenceExpression{other, unbound} {
		require.False(t, first.Equal(different))
		require.False(t, different.Equal(first))
		require.False(t, first.EquivalentConservatively(different))
	}
	rebuilt, err := first.WithChildren(nil)
	require.NoError(t, err)
	require.Same(t, first, rebuilt)
	require.Same(t, scope, rebuilt.(*ReferenceExpression).FieldScopeId())
	for _, reference := range []*ReferenceExpression{first, same, other, unbound} {
		exported, err := reference.ToExpr()
		require.NoError(t, err)
		require.True(t, proto.Equal(column, exported.GetColumnExpr().Info))
	}
	plain := proto.Clone(column).(*planpb.ColumnInfo)
	plain.IsElementLevel = false
	require.Nil(t, NewReferenceExpression(plain, semantics.Int64TypeNullable, "price").FieldScopeId())
	if assertions.Enabled {
		require.Panics(t, func() { NewScopedReferenceExpression(column, semantics.Int64TypeNullable, "", nil) })
		require.Panics(t, func() { NewScopedReferenceExpression(plain, semantics.Int64TypeNullable, "", scope) })
	}
}
