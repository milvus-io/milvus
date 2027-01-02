package semantics

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

func TestUnionNormalizationAndOwnership(t *testing.T) {
	text := NewVarCharType(nil, false)
	nested := NewUnionType([]*Type{Int64TypeNullable, text}, false)
	input := []*Type{text, nested, Int64Type}
	union := NewUnionType(input, false)
	input[0] = BoolType
	require.True(t, union.IsUnion())
	require.Equal(t, UnionKind, union.Kind())
	require.True(t, union.Nullable())
	require.Len(t, union.Alternatives(), 2)
	for _, alternative := range union.Alternatives() {
		require.False(t, alternative.IsUnion())
		require.False(t, alternative.Nullable())
	}
	union.Alternatives()[0] = BoolType
	expected := NewUnionType([]*Type{Int64Type, text}, true)
	require.True(t, union.Equal(expected))
	require.True(t, expected.Equal(union))
	require.Equal(t, expected.String(), union.String())
	require.Equal(t, "Union{Int64!, VarChar(unbounded)!}?", union.String())

	require.Same(t, Int64TypeNullable, NewUnionType([]*Type{Int64Type, Int64TypeNullable}, false))
	require.Same(t, Int64Type, NewUnionType([]*Type{Int64Type}, false))
	require.Nil(t, Int64Type.Alternatives())
	require.False(t, Int64Type.IsUnion())
	if assertions.Enabled {
		require.Panics(t, func() { NewUnionType(nil, false) })
		require.Panics(t, func() { NewUnionType([]*Type{nil}, false) })
	}
}

func TestUnionEqualityAndNullability(t *testing.T) {
	a := NewUnionType([]*Type{Int64Type, BoolType}, false)
	b := NewUnionType([]*Type{BoolType, Int64Type}, false)
	require.True(t, a.Equal(b))
	require.Same(t, a, a.WithNullability(false))
	nullable := a.WithNullability(true)
	require.True(t, nullable.IsUnion())
	require.False(t, a.Equal(nullable))
	require.True(t, a.EqualIgnoringOuterNullability(nullable))
	require.True(t, nullable.WithNullability(false).Equal(a))
	require.False(t, a.Equal(NewUnionType([]*Type{Int64Type, Float64Type}, false)))
	require.False(t, a.Equal(NewUnionType([]*Type{Int64Type, BoolType, Float64Type}, false)))
	require.False(t, a.Equal(Int64Type))
	require.False(t, Int64Type.Equal(a))
	require.False(t, a.Equal(NewStructType(nil, false)))
	_, integer := a.IntegerWidth()
	_, floating := a.FloatWidth()
	_, bounded := a.MaxBytes()
	_, array := a.Element()
	require.False(t, integer)
	require.False(t, floating)
	require.False(t, bounded)
	require.False(t, array)
}

func TestUnionCompositeAlternatives(t *testing.T) {
	bound := uint64(10)
	small := NewVarCharType(&bound, false)
	bound = 20
	large := NewVarCharType(&bound, false)
	record := NewStructType([]StructField{{Name: "x", Type: Int64TypeNullable}}, false)
	array := NewArrayType(Int64TypeNullable, false)
	union := NewUnionType([]*Type{small, large, record, array}, false)
	require.Len(t, union.Alternatives(), 4)
	require.False(t, union.Nullable(), "nested nullability must not move to the union root")
	require.True(t, union.Equal(NewUnionType([]*Type{array, record, large, small}, false)))
	changed := NewStructType([]StructField{{Name: "x", Type: Int64Type}}, false)
	require.False(t, union.EqualIgnoringOuterNullability(NewUnionType([]*Type{small, large, changed, array}, false)))
	require.False(t, union.Equal(NewUnionType([]*Type{small, large, record, NewArrayType(Int64Type, false)}, false)))

	wrapped := NewArrayType(union, true)
	require.Equal(t, schemapb.DataType_Array, wrapped.Kind())
	require.False(t, wrapped.IsUnion())
	require.Nil(t, wrapped.Alternatives())
	element, ok := wrapped.WithNullability(false).Element()
	require.True(t, ok)
	require.Same(t, union, element)
	require.True(t, wrapped.Equal(NewArrayType(NewUnionType([]*Type{array, record, large, small}, false), true)))
	require.False(t, wrapped.EqualIgnoringOuterNullability(NewArrayType(union.WithNullability(true), false)))
}

func TestUnionNativeExport(t *testing.T) {
	union := NewUnionType([]*Type{Int64Type, Float64Type}, false)
	record := NewStructType([]StructField{{Name: "value", Type: union}}, false)
	for _, typ := range []*Type{union, union.WithNullability(true), NewArrayType(union, false), NewArrayType(NewArrayType(union, true), false), record, NewArrayType(record, false)} {
		require.Nil(t, typ.ToTypeSchema(), "optimizer-only types must not leak into native schemas")
	}
	scalar := NewUnionType([]*Type{Int64Type}, false)
	require.Equal(t, schemapb.DataType_Int64, scalar.ToTypeSchema().GetLeafType())
}
