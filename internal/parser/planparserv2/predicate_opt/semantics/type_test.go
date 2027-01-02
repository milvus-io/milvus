package semantics

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Verify numeric companions preserve native kinds and widths while differing only in nullability.
func TestNumericTypes(t *testing.T) {
	cases := []struct {
		base, nullable *Type
		kind           schemapb.DataType
		width          int
		floating       bool
	}{
		{Int8Type, Int8TypeNullable, schemapb.DataType_Int8, 8, false},
		{Int16Type, Int16TypeNullable, schemapb.DataType_Int16, 16, false},
		{Int32Type, Int32TypeNullable, schemapb.DataType_Int32, 32, false},
		{Int64Type, Int64TypeNullable, schemapb.DataType_Int64, 64, false},
		{Float32Type, Float32TypeNullable, schemapb.DataType_Float, 32, true},
		{Float64Type, Float64TypeNullable, schemapb.DataType_Double, 64, true},
	}
	for _, c := range cases {
		t.Run(c.kind.String(), func(t *testing.T) {
			fresh := NewScalarType(c.kind, false)
			require.Equal(t, c.kind, c.base.Kind())
			require.True(t, c.base.Equal(fresh))
			require.False(t, c.base.Nullable())
			require.True(t, c.nullable.Nullable())
			require.False(t, c.base.Equal(c.nullable))
			require.True(t, c.base.EqualIgnoringOuterNullability(c.nullable))
			require.True(t, c.base.WithNullability(true).Equal(c.nullable))
			require.True(t, c.nullable.WithNullability(false).Equal(c.base))
			iw, integer := c.base.IntegerWidth()
			fw, floating := c.base.FloatWidth()
			require.Equal(t, !c.floating, integer)
			require.Equal(t, c.floating, floating)
			if c.floating {
				require.Equal(t, c.width, fw)
				require.Zero(t, iw)
			} else {
				require.Equal(t, c.width, iw)
				require.Zero(t, fw)
			}
		})
	}
	require.False(t, Int8Type.Equal(Int64Type))
	require.False(t, Float32Type.Equal(Float64Type))
	for _, kind := range []schemapb.DataType{schemapb.DataType_Bool, schemapb.DataType_JSON, schemapb.DataType_Timestamptz} {
		typ := NewScalarType(kind, true)
		require.Equal(t, kind, typ.Kind())
		width, ok := typ.IntegerWidth()
		require.Zero(t, width)
		require.False(t, ok)
		width, ok = typ.FloatWidth()
		require.Zero(t, width)
		require.False(t, ok)
	}
}

// Verify composite types preserve nested nullability and own their layouts, with equality sensitive to field names and order.
// Reject schema exports that would lose struct fields.
func TestCompositeTypeOwnershipAndEquality(t *testing.T) {
	fields := []StructField{{Name: "age", Type: Int64TypeNullable}, {Name: "score", Type: Float32Type}}
	record := NewStructType(fields, false)
	fields[0].Name = "changed"
	require.Same(t, &record.fields[0], &record.Fields()[0])
	field, ok := record.Field("age")
	require.True(t, ok)
	require.True(t, field.Type.Equal(Int64TypeNullable))
	_, ok = record.Field("Age")
	require.False(t, ok)
	array := NewArrayType(record, true)
	nested := NewArrayType(array, false)
	inner, ok := nested.WithNullability(true).Element()
	require.True(t, ok)
	require.True(t, inner.Equal(array))
	element, ok := array.WithNullability(false).Element()
	require.True(t, ok)
	require.True(t, element.Equal(record))
	require.True(t, array.Nullable())
	require.False(t, record.Nullable())
	if assertions.Enabled {
		require.PanicsWithValue(t, "predicate_opt: Fields requires a Struct Type", func() { array.Fields() })
		require.PanicsWithValue(t, "predicate_opt: Field requires a Struct Type", func() { array.Field("age") })
	}
	altered := NewArrayType(record.WithNullability(true), true)
	require.False(t, array.EqualIgnoringOuterNullability(altered))
	for _, changed := range [][]StructField{
		{{Name: "other", Type: Int64TypeNullable}, {Name: "score", Type: Float32Type}},
		{{Name: "score", Type: Float32Type}, {Name: "age", Type: Int64TypeNullable}},
		{{Name: "age", Type: Int64Type}, {Name: "score", Type: Float32Type}},
	} {
		other := NewStructType(changed, false)
		require.False(t, record.Equal(other))
	}
	if assertions.Enabled {
		for _, typ := range []*Type{record, array, nested} {
			require.PanicsWithValue(t, "predicate_opt: TypeSchema cannot encode struct fields", func() { typ.ToTypeSchema() })
		}
	}
	empty := NewStructType(nil, false)
	require.NotNil(t, empty.Fields())
	require.Empty(t, empty.Fields())
	require.Equal(t, "Array<Struct{\"age\": Int64?, \"score\": Float!}!>?", array.String())
}

// Verify schema round trips normalize bounds without sharing mutable input or output data.
// Keep an unbounded VarChar distinct from a zero-byte bound.
func TestTypeSchemaRoundTripAndOwnership(t *testing.T) {
	bound := uint64(32)
	varchar := NewVarCharType(&bound, true)
	bound = 99
	n, ok := varchar.MaxBytes()
	require.True(t, ok)
	require.Equal(t, uint64(32), n)
	unbounded := NewVarCharType(nil, true)
	zero := uint64(0)
	empty := NewVarCharType(&zero, true)
	require.False(t, empty.Equal(unbounded))
	n, ok = unbounded.MaxBytes()
	require.False(t, ok)
	require.Zero(t, n)
	array := NewArrayType(varchar, false)
	source := array.ToTypeSchema()
	source.GetArrayElement().TypeParams[0].Value = "00032"
	imported := TypeFromTypeSchema(source)
	require.True(t, array.Equal(imported))
	source.GetArrayElement().TypeParams[0].Value = "99"
	require.True(t, array.Equal(imported))
	exported := imported.ToTypeSchema()
	require.Equal(t, "32", exported.GetArrayElement().TypeParams[0].Value)
	exported.GetArrayElement().Nullable = false
	require.True(t, array.Equal(imported))
}

// Verify schema and constructor misuse is asserted in debug builds without promising release validation.
func TestTypePreconditions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("Type preconditions are debug assertions")
	}
	leaf := func(kind schemapb.DataType, params ...*commonpb.KeyValuePair) *schemapb.TypeSchema {
		return &schemapb.TypeSchema{Kind: &schemapb.TypeSchema_LeafType{LeafType: kind}, TypeParams: params}
	}
	param := func(s string) *commonpb.KeyValuePair { return &commonpb.KeyValuePair{Key: "max_length", Value: s} }
	for _, source := range []*schemapb.TypeSchema{
		nil,
		{},
		leaf(schemapb.DataType_Struct), leaf(schemapb.DataType_ArrayOfStruct),
		{Kind: &schemapb.TypeSchema_ArrayElement{}},
		leaf(schemapb.DataType_Int64, param("1")),
		leaf(schemapb.DataType_VarChar, param("1"), param("1")),
		leaf(schemapb.DataType_VarChar, &commonpb.KeyValuePair{Key: "other"}),
		leaf(schemapb.DataType_VarChar, param("-1")),
		leaf(schemapb.DataType_VarChar, param("18446744073709551616")),
	} {
		require.Panics(t, func() { TypeFromTypeSchema(source) })
	}
	for _, element := range []*Type{nil, {}} {
		require.Panics(t, func() { NewArrayType(element, false) })
		require.Panics(t, func() { NewStructType([]StructField{{Name: "x", Type: element}}, false) })
	}
	for _, fields := range [][]StructField{
		{{Name: "", Type: Int8Type}},
		{{Name: "x", Type: Int8Type}, {Name: "x", Type: Int64Type}},
	} {
		require.Panics(t, func() { NewStructType(fields, false) })
	}
	for _, kind := range []schemapb.DataType{schemapb.DataType_None, schemapb.DataType_Array, schemapb.DataType_VarChar, schemapb.DataType_Struct, schemapb.DataType_FloatVector} {
		require.Panics(t, func() { NewScalarType(kind, false) })
	}
}

// Verify Boolean companions differ only in outer nullability and match independently constructed Types.
func TestBoolTypes(t *testing.T) {
	require.Equal(t, schemapb.DataType_Bool, BoolType.Kind())
	require.False(t, BoolType.Nullable())
	require.True(t, BoolTypeNullable.Nullable())
	require.True(t, BoolType.Equal(NewScalarType(schemapb.DataType_Bool, false)))
	require.False(t, BoolType.Equal(BoolTypeNullable))
	require.True(t, BoolType.EqualIgnoringOuterNullability(BoolTypeNullable))
	require.True(t, BoolType.WithNullability(true).Equal(BoolTypeNullable))
	require.True(t, BoolTypeNullable.WithNullability(false).Equal(BoolType))
}

// Independent arrays retain their immutable element views and compare without allocations.
func TestTypeArrayInspectionAllocations(t *testing.T) {
	left := NewArrayType(NewArrayType(Int64TypeNullable, false), false)
	right := TypeFromTypeSchema(left.ToTypeSchema())
	child, ok := left.Element()
	require.True(t, ok)
	require.Same(t, child, left.WithNullability(true).element)
	var inspected *Type
	allocs := testing.AllocsPerRun(100, func() {
		inspected, _ = left.Element()
		if !left.Equal(right) {
			t.Fatal("independently constructed arrays differ")
		}
	})
	require.Same(t, child, inspected)
	require.Zero(t, allocs)
	require.False(t, left.EqualIgnoringOuterNullability(
		NewArrayType(NewArrayType(Int64Type, false), true)))
}
