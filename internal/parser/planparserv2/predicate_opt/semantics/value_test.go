package semantics

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Verify scalar bounds and identity, including exact Float32 values, NaNs, signed zeros and byte strings.
func TestValueScalars(t *testing.T) {
	for _, integerType := range []*Type{Int8Type, Int16Type, Int32Type, Int64Type} {
		width, _ := integerType.IntegerWidth()
		max := int64(math.MaxInt64)
		if width < 64 {
			max = (int64(1) << (width - 1)) - 1
		}
		for _, n := range []int64{-max - 1, 0, max} {
			v := NewInteger(integerType, n)
			require.Equal(t, n, v.Integer())
			require.True(t, integerType.Equal(v.Type()))
			raw := v.GetGenericValue()
			require.True(t, v.Equal(ValueFromGenericValue(integerType, raw)))
		}
		if assertions.Enabled && width < 64 {
			for _, n := range []int64{-max - 2, max + 1} {
				require.PanicsWithValue(t, "predicate_opt: integer exceeds declared width", func() { NewInteger(integerType, n) })
			}
		}
	}
	for _, floating := range []*Type{Float32Type, Float64Type} {
		for _, n := range []float64{1.5, float64(math.SmallestNonzeroFloat32), math.Inf(1), math.Inf(-1)} {
			require.Equal(t, n, NewFloat(floating, n).Float())
		}
		positive := NewFloat(floating, 0)
		negative := NewFloat(floating, math.Copysign(0, -1))
		require.False(t, positive.Equal(negative))
		require.True(t, math.Signbit(negative.Float()))
		nan := NewFloat(floating, math.NaN())
		require.True(t, nan.Equal(NewFloat(floating, math.Float64frombits(0xfff0000000000001))))
		require.True(t, NewFloat(floating, math.NaN()).Equal(nan))
	}
	for _, n := range []float64{0.1, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		if assertions.Enabled {
			require.PanicsWithValue(t, "predicate_opt: float is not exactly representable at declared width", func() { NewFloat(Float32Type, n) })
		}
		require.Equal(t, n, NewFloat(Float64Type, n).Float())
	}
	bound := uint64(2)
	textType := NewVarCharType(&bound, false)
	require.Equal(t, "é", NewVarChar(textType, "é").VarChar())
	if assertions.Enabled {
		require.PanicsWithValue(t, "predicate_opt: string exceeds declared byte bound", func() { NewVarChar(textType, "abc") })
	}
	zero := uint64(0)
	emptyType := NewVarCharType(&zero, false)
	require.Empty(t, NewVarChar(emptyType, "").VarChar())
	require.Equal(t, "unbounded", NewVarChar(NewVarCharType(nil, false), "unbounded").VarChar())
	if assertions.Enabled {
		require.PanicsWithValue(t, "predicate_opt: string exceeds declared byte bound", func() {
			ValueFromGenericValue(textType, &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "secret"}})
		})
	}
	rawBytes := NewVarChar(textType, "\xff")
	require.Equal(t, "\xff", rawBytes.VarChar())
	boolean := NewBool(NewScalarType(schemapb.DataType_Bool, false), false)
	require.False(t, boolean.Bool())
	require.False(t, boolean.IsNull())
	timestamp := NewTimestamptz(NewScalarType(schemapb.DataType_Timestamptz, false), -123)
	require.Equal(t, int64(-123), timestamp.UnixMicros())
	require.False(t, timestamp.Equal(NewInteger(Int64Type, -123)))
	for _, scalar := range []*Value{boolean, timestamp} {
		raw := scalar.GetGenericValue()
		require.True(t, scalar.Equal(ValueFromGenericValue(scalar.Type(), raw)))
	}
	require.Equal(t, "Int8!(1)", NewInteger(Int8Type, 1).String())
}

// Verify known NULL retains its declaration and only present values may narrow nullability.
func TestValueNullability(t *testing.T) {
	null := NewNull(Int8TypeNullable)
	present := NewInteger(Int8TypeNullable, 0)
	require.True(t, null.IsNull())
	require.False(t, present.IsNull())
	require.False(t, null.Equal(present))
	require.True(t, null.Equal(NewNull(Int8TypeNullable)))
	require.False(t, null.Equal(NewNull(Int64TypeNullable)))
	narrowed := present.WithNullability(false)
	require.False(t, narrowed.Type().Nullable())
	require.True(t, present.Type().Nullable())
	require.True(t, narrowed.WithNullability(true).Equal(present))
	require.Same(t, null, null.WithNullability(true))
	if assertions.Enabled {
		require.PanicsWithValue(t, "predicate_opt: NULL cannot become nonnullable", func() { null.WithNullability(false) })
	}
	if assertions.Enabled {
		require.PanicsWithValue(t, "predicate_opt: NULL requires a nullable Type", func() { NewNull(Int8Type) })
	}
	if assertions.Enabled {
		for _, tpe := range []*Type{Int8TypeNullable, NewScalarType(schemapb.DataType_JSON, true), NewStructType(nil, true)} {
			require.PanicsWithValue(t, "predicate_opt: GetGenericValue requires native content", func() { NewNull(tpe).GetGenericValue() })
		}
	}
	if assertions.Enabled {
		require.Panics(t, func() { null.Integer() })
		require.Panics(t, func() { present.Bool() })
	}
}

// Verify composite ownership, ordered identity, exact child declarations and partial native export.
func TestValueComposites(t *testing.T) {
	one, two := NewInteger(Int8TypeNullable, 1), NewInteger(Int8TypeNullable, 2)
	null := NewNull(Int8TypeNullable)
	arrayType := NewArrayType(Int8TypeNullable, true)
	inputs := []*Value{one, two, one}
	array := NewArray(arrayType, inputs)
	inputs[0] = two
	array.Elements()[0] = two
	require.Equal(t, 3, array.ElementCount())
	require.True(t, array.ElementAt(0).Equal(one))
	require.True(t, array.ElementAt(2).Equal(one))
	require.False(t, array.Equal(NewArray(arrayType, []*Value{two, one, one})))
	require.False(t, array.Equal(NewArray(arrayType, []*Value{one, two})))
	require.True(t, array.WithNullability(false).ElementAt(0).Type().Nullable())
	extendedInputs := []*Value{one, null}
	extended := NewArray(arrayType, extendedInputs)
	extendedInputs[0] = two
	extended.Elements()[0] = two
	require.True(t, extended.ElementAt(0).Equal(one))
	require.True(t, extended.ElementAt(1).IsNull())
	nested := NewArray(NewArrayType(arrayType, false), []*Value{array, extended})
	require.True(t, nested.ElementAt(1).Equal(extended))
	require.True(t, nested.Equal(NewArray(nested.Type(), []*Value{array, extended})))
	if assertions.Enabled {
		for _, child := range []*Value{nil, {}, NewInteger(Int8Type, 1)} {
			require.PanicsWithValue(t, "predicate_opt: array child Type mismatch", func() { NewArray(arrayType, []*Value{child}) })
		}
	}
	structType := NewStructType([]StructField{{Name: "age", Type: Int8TypeNullable}}, false)
	fields := []*Value{one}
	record := NewStruct(structType, fields)
	fields[0] = two
	record.Fields()[0] = two
	require.True(t, record.Fields()[0].Equal(one))
	require.True(t, record.Equal(NewStruct(structType, []*Value{one})))
	require.False(t, record.Equal(NewStruct(structType, []*Value{two})))
	if assertions.Enabled {
		for _, children := range [][]*Value{nil, {one, two}} {
			require.PanicsWithValue(t, "predicate_opt: struct field count mismatch", func() { NewStruct(structType, children) })
		}
		for _, child := range []*Value{nil, {}, NewInteger(Int8Type, 1)} {
			require.PanicsWithValue(t, "predicate_opt: struct child Type mismatch", func() { NewStruct(structType, []*Value{child}) })
		}
	}
	structsType := NewArrayType(structType, false)
	structs := NewArray(structsType, []*Value{record})
	emptyStruct := NewStruct(NewStructType(nil, false), nil)
	require.NotNil(t, emptyStruct.Fields())
	require.Empty(t, emptyStruct.Fields())
	if assertions.Enabled {
		for _, v := range []*Value{extended, nested, record, structs, emptyStruct} {
			require.PanicsWithValue(t, "predicate_opt: GetGenericValue requires native content", func() { v.GetGenericValue() })
		}
	}
	emptyArray := NewArray(structsType, nil)
	raw := emptyArray.GetGenericValue()
	require.True(t, emptyArray.Equal(ValueFromGenericValue(structsType, raw)))
	require.Zero(t, emptyArray.ElementCount())
	if assertions.Enabled {
		require.Panics(t, func() { array.Fields() })
		require.Panics(t, func() { array.ElementAt(-1) })
	}
}

// Verify imports and exports isolate mutable data and normalize summaries without changing declared Types.
func TestValueNativeRoundTrip(t *testing.T) {
	elementType := Int8TypeNullable
	arrayType := NewArrayType(elementType, false)
	array := NewArray(arrayType, []*Value{NewInteger(elementType, 7)})
	raw := proto.Clone(array.GetGenericValue()).(*planpb.GenericValue)
	raw.GetArrayVal().ElementType = schemapb.DataType_Int64
	raw.GetArrayVal().SameType = false
	imported := ValueFromGenericValue(arrayType, raw)
	raw.GetArrayVal().Array[0].Val.(*planpb.GenericValue_Int64Val).Int64Val = 99
	require.True(t, array.Equal(imported))
	exported := proto.Clone(imported.GetGenericValue()).(*planpb.GenericValue)
	require.True(t, exported.GetArrayVal().SameType)
	require.Equal(t, schemapb.DataType_Int8, exported.GetArrayVal().ElementType)
	exported.GetArrayVal().Array[0].Val = &planpb.GenericValue_BoolVal{BoolVal: true}
	require.True(t, array.Equal(imported))
	nested := NewArray(NewArrayType(arrayType, false), []*Value{array, array})
	native := nested.GetGenericValue()
	require.True(t, nested.Equal(ValueFromGenericValue(nested.Type(), native)))
	_, err := proto.Marshal(native)
	require.NoError(t, err)
}

func TestGetGenericValueBorrowed(t *testing.T) {
	values := []*Value{
		NewBool(BoolType, false),
		NewInteger(Int64Type, math.MinInt64),
		NewTimestamptz(NewScalarType(schemapb.DataType_Timestamptz, false), -1),
		NewFloat(Float64Type, math.Copysign(0, -1)),
		NewFloat(Float64Type, math.NaN()),
		NewVarChar(NewVarCharType(nil, false), "text"),
		NewArray(NewArrayType(Int64Type, false), []*Value{NewInteger(Int64Type, 7)}),
	}
	for _, value := range values {
		borrowed := value.GetGenericValue()
		require.Same(t, borrowed, value.GetGenericValue())
		owned := proto.Clone(borrowed).(*planpb.GenericValue)
		owned.Reset()
		require.NotNil(t, borrowed.Val)
	}
}

// Verify missing and wrong-domain Types are constructor precondition failures in debug builds.
func TestValueTypePreconditions(t *testing.T) {
	if !assertions.Enabled {
		t.Skip("Type preconditions are debug assertions")
	}
	for _, typ := range []*Type{nil, {}} {
		calls := []func(){
			func() { NewNull(typ) },
			func() { NewBool(typ, false) },
			func() { NewInteger(typ, 0) },
			func() { NewFloat(typ, 0) },
			func() { NewVarChar(typ, "") },
			func() { NewTimestamptz(typ, 0) },
			func() { NewArray(typ, nil) },
			func() { NewStruct(typ, nil) },
			// A valid payload reaches the constructor that owns Type validation.
			func() {
				ValueFromGenericValue(typ, &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: false}})
			},
		}
		for _, call := range calls {
			require.PanicsWithValue(t, "predicate_opt: expected a constructed Type", call)
		}
	}
	wrongDomain := []func(){
		func() { NewBool(Int8Type, true) },
		func() { NewInteger(Float32Type, 1) },
		func() { NewFloat(Int8Type, 1) },
		func() { NewVarChar(Int8Type, "") },
		func() { NewTimestamptz(Int64Type, 1) },
		func() { NewArray(Int8Type, nil) },
		func() { NewStruct(Int8Type, nil) },
	}
	for _, call := range wrongDomain {
		require.Panics(t, call)
	}

	nativeMisuse := []func(){
		func() { ValueFromGenericValue(Int8Type, &planpb.GenericValue{Val: &planpb.GenericValue_BytesVal{}}) },
		func() {
			ValueFromGenericValue(Int8Type, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: 128}})
		},
		func() {
			ValueFromGenericValue(Float32Type, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: 0.1}})
		},
		func() { ValueFromGenericValue(Int8Type, nil) },
		func() { ValueFromGenericValue(Int8Type, &planpb.GenericValue{}) },
		func() { ValueFromGenericValue(Int8Type, &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{}}) },
		func() { ValueFromGenericValue(Float32Type, &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{}}) },
		func() { ValueFromGenericValue(Int8Type, &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{}}) },
		func() { ValueFromGenericValue(Int8Type, &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{}}) },
		func() {
			ValueFromGenericValue(Int8Type, &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{ArrayVal: &planpb.Array{}}})
		},
	}
	for _, call := range nativeMisuse {
		require.Panics(t, call)
	}
}
