package semantics

import (
	"math"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Successful constructors return immutable, fully known values with exact Types.
// Factories require constructed Types; nil and zero Values are invalid, and unavailable evaluation is not NULL.
type Value struct {
	// Complete declared type, including nested nullability.
	typ *Type
	// Owned native payload, exclusive with null and children.
	value *planpb.GenericValue
	// Explicit known SQL NULL with no payload.
	null bool
	// Ordered children when a present composite cannot use native storage.
	children []*Value
}

// Rejects absent or zero-value children; constructors guarantee their stored Type and payload validity.
func validValue(v *Value) bool { return v != nil && v.typ != nil }

// Asserts the caller supplied a constructed Type of the required domain.
func assertValueKind(typ *Type, kind schemapb.DataType) {
	assertValidType(typ)
	assertions.True(typ.Kind() == kind, "constructor requires the matching Type domain")
}

// Constructs a known NULL; the supplied Type must be nullable.
func NewNull(typ *Type) *Value {
	assertValidType(typ)
	assertions.True(typ.Nullable(), "NULL requires a nullable Type")
	return &Value{typ: typ, null: true}
}

// Constructs a present Boolean; the supplied Type must be Bool.
func NewBool(typ *Type, value bool) *Value {
	assertValueKind(typ, schemapb.DataType_Bool)
	return &Value{typ: typ, value: &planpb.GenericValue{Val: &planpb.GenericValue_BoolVal{BoolVal: value}}}
}

// Requires a payload within the declared signed width; debug builds assert the range without conversion.
func NewInteger(typ *Type, value int64) *Value {
	assertValidType(typ)
	if assertions.Enabled {
		width, ok := typ.IntegerWidth()
		assertions.True(ok, "constructor requires a signed-integer Type")
		if width < 64 {
			limit := int64(1) << (width - 1)
			assertions.True(value >= -limit && value < limit, "integer exceeds declared width")
		}
	}
	return &Value{typ: typ, value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: value}}}
}

// Requires exact Float32 representability and canonicalizes NaNs while preserving infinities and signed zeros.
func NewFloat(typ *Type, value float64) *Value {
	assertValidType(typ)
	if math.IsNaN(value) {
		value = math.Float64frombits(0x7ff8000000000000)
	}
	if assertions.Enabled {
		width, ok := typ.FloatWidth()
		assertions.True(ok, "constructor requires a Float or Double Type")
		assertions.True(width != 32 || math.IsNaN(value) || float64(float32(value)) == value, "float is not exactly representable at declared width")
	}
	return &Value{typ: typ, value: &planpb.GenericValue{Val: &planpb.GenericValue_FloatVal{FloatVal: value}}}
}

// Preserves string bytes; the caller must satisfy the declared byte bound, asserted in debug builds.
func NewVarChar(typ *Type, value string) *Value {
	assertValueKind(typ, schemapb.DataType_VarChar)
	if assertions.Enabled {
		limit, bounded := typ.MaxBytes()
		assertions.True(!bounded || uint64(len(value)) <= limit, "string exceeds declared byte bound")
	}
	return &Value{typ: typ, value: &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: value}}}
}

// Constructs signed Unix microseconds; the supplied Type must be Timestamptz.
func NewTimestamptz(typ *Type, unixMicros int64) *Value {
	assertValueKind(typ, schemapb.DataType_Timestamptz)
	return &Value{typ: typ, value: &planpb.GenericValue{Val: &planpb.GenericValue_Int64Val{Int64Val: unixMicros}}}
}

// Preserves ordered children with exactly the declared element Type; nil elements means an empty array.
// Debug builds assert valid children and exact Types; native payloads are shared when possible, otherwise the child slice is copied.
func NewArray(typ *Type, elements []*Value) *Value {
	assertValueKind(typ, schemapb.DataType_Array)
	elementType, _ := typ.Element()
	if assertions.Enabled {
		for _, child := range elements {
			assertions.True(validValue(child) && elementType.Equal(child.typ), "array child Type mismatch")
		}
	}
	native := true
	for _, child := range elements {
		native = native && child.value != nil
	}
	if !native {
		return &Value{typ: typ, children: append([]*Value{}, elements...)}
	}
	payload := make([]*planpb.GenericValue, len(elements))
	for i, child := range elements {
		payload[i] = child.value
	}
	return &Value{typ: typ, value: &planpb.GenericValue{Val: &planpb.GenericValue_ArrayVal{
		ArrayVal: &planpb.Array{Array: payload, SameType: true, ElementType: elementType.Kind()},
	}}}
}

// Copies children in declared field order, requiring exact field count and Types.
// Debug builds assert these preconditions; nil fields constructs an empty value only for an empty Struct Type.
func NewStruct(typ *Type, fields []*Value) *Value {
	assertValueKind(typ, schemapb.DataType_Struct)
	assertions.True(len(fields) == len(typ.fields), "struct field count mismatch")
	if assertions.Enabled {
		for i, child := range fields {
			assertions.True(validValue(child) && typ.fields[i].Type.Equal(child.typ), "struct child Type mismatch")
		}
	}
	return &Value{typ: typ, children: append([]*Value{}, fields...)}
}

// Returns the complete immutable declaration.
func (v *Value) Type() *Type {
	return v.typ
}

// Reports explicit known SQL NULL, independently of the declared nullability.
func (v *Value) IsNull() bool {
	return v.null
}

// Asserts a payload accessor's domain and presence preconditions in debug builds.
func (v *Value) assertPresent(kind schemapb.DataType) {
	assertions.True(!v.null && v.typ.Kind() == kind, "payload accessor requires a present value of the matching domain")
}

// Returns a present Boolean payload.
func (v *Value) Bool() bool {
	v.assertPresent(schemapb.DataType_Bool)
	return v.value.GetBoolVal()
}

// Returns a present signed-integer payload; timestamps require UnixMicros.
func (v *Value) Integer() int64 {
	if assertions.Enabled {
		_, ok := v.typ.IntegerWidth()
		assertions.True(!v.null && ok, "expected a present value of signed-integer Type")
	}
	return v.value.GetInt64Val()
}

// Returns a present Float or Double payload in a float64 carrier.
func (v *Value) Float() float64 {
	if assertions.Enabled {
		_, ok := v.typ.FloatWidth()
		assertions.True(!v.null && ok, "expected a present value of Float or Double Type")
	}
	return v.value.GetFloatVal()
}

// Returns the exact bytes of a present VarChar payload.
func (v *Value) VarChar() string {
	v.assertPresent(schemapb.DataType_VarChar)
	return v.value.GetStringVal()
}

// Returns a present timestamp's signed Unix microseconds.
func (v *Value) UnixMicros() int64 {
	v.assertPresent(schemapb.DataType_Timestamptz)
	return v.value.GetInt64Val()
}

// Returns an independent slice preserving order, duplicates and NULL elements.
func (v *Value) Elements() []*Value {
	result := make([]*Value, v.ElementCount())
	for i := range result {
		result[i] = v.ElementAt(i)
	}
	return result
}

// Counts every element of a present array without copying its children.
func (v *Value) ElementCount() int {
	v.assertPresent(schemapb.DataType_Array)
	if v.value != nil {
		return len(v.value.GetArrayVal().Array)
	}
	return len(v.children)
}

// Returns an immutable array child; the index must be within ElementCount.
func (v *Value) ElementAt(index int) *Value {
	v.assertPresent(schemapb.DataType_Array)
	if v.value != nil {
		typ, _ := v.typ.Element()
		return &Value{typ: typ, value: v.value.GetArrayVal().Array[index]}
	}
	return v.children[index]
}

// Returns an independent slice of immutable fields in declared order; requires a present Struct.
func (v *Value) Fields() []*Value {
	v.assertPresent(schemapb.DataType_Struct)
	return append([]*Value{}, v.children...)
}

// Changes only outer nullability; known NULL must remain nullable, asserted in debug builds.
func (v *Value) WithNullability(nullable bool) *Value {
	assertions.True(!v.null || nullable, "NULL cannot become nonnullable")
	if v.typ.Nullable() == nullable {
		return v
	}
	result := *v
	result.typ = v.typ.WithNullability(nullable)
	return &result
}

// Compares complete Types and ordered content; canonical NaNs agree and signed zeros differ.
// This is structural identity, not predicate comparison or analysis set equality.
func (v *Value) Equal(other *Value) bool {
	if !v.typ.Equal(other.typ) || v.null != other.null {
		return false
	}
	if v.null {
		return true
	}
	switch v.typ.Kind() {
	case schemapb.DataType_Bool:
		return v.Bool() == other.Bool()
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
		return v.value.GetInt64Val() == other.value.GetInt64Val()
	case schemapb.DataType_Float, schemapb.DataType_Double:
		return math.Float64bits(v.Float()) == math.Float64bits(other.Float())
	case schemapb.DataType_VarChar:
		return v.VarChar() == other.VarChar()
	case schemapb.DataType_Array:
		if v.ElementCount() != other.ElementCount() {
			return false
		}
		for i := 0; i < v.ElementCount(); i++ {
			if !v.ElementAt(i).Equal(other.ElementAt(i)) {
				return false
			}
		}
		return true
	case schemapb.DataType_Struct:
		for i, child := range v.children {
			if !child.Equal(other.children[i]) {
				return false
			}
		}
		return true
	default:
		assertions.True(false, "present Value has unsupported domain")
		return false
	}
}

// Returns diagnostic content with its exact Type; this is not serialization or a cache key.
func (v *Value) String() string {
	content := "NULL"
	if !v.null {
		switch v.typ.Kind() {
		case schemapb.DataType_Bool:
			content = strconv.FormatBool(v.Bool())
		case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz:
			content = strconv.FormatInt(v.value.GetInt64Val(), 10)
		case schemapb.DataType_Float, schemapb.DataType_Double:
			content = strconv.FormatFloat(v.Float(), 'g', -1, 64)
		case schemapb.DataType_VarChar:
			content = strconv.Quote(v.VarChar())
		case schemapb.DataType_Array:
			parts := make([]string, v.ElementCount())
			for i := range parts {
				parts[i] = v.ElementAt(i).String()
			}
			content = "[" + strings.Join(parts, ", ") + "]"
		case schemapb.DataType_Struct:
			parts := make([]string, len(v.children))
			for i, child := range v.children {
				parts[i] = strconv.Quote(v.typ.fields[i].Name) + ": " + child.String()
			}
			content = "{" + strings.Join(parts, ", ") + "}"
		default:
			assertions.True(false, "present Value has unsupported domain")
		}
	}
	return v.typ.String() + "(" + content + ")"
}

// Snapshots a well-formed, acyclic native value under a matching constructed Type.
// Requires a supported payload with no unknown schema extensions; constructors own domain and payload assertions.
func ValueFromGenericValue(typ *Type, source *planpb.GenericValue) *Value {
	assertions.True(source != nil && source.Val != nil, "expected a present native value")
	switch payload := source.Val.(type) {
	case *planpb.GenericValue_BoolVal:
		return NewBool(typ, payload.BoolVal)
	case *planpb.GenericValue_Int64Val:
		if typ.Kind() == schemapb.DataType_Timestamptz {
			return NewTimestamptz(typ, payload.Int64Val)
		}
		return NewInteger(typ, payload.Int64Val)
	case *planpb.GenericValue_FloatVal:
		return NewFloat(typ, payload.FloatVal)
	case *planpb.GenericValue_StringVal:
		return NewVarChar(typ, payload.StringVal)
	case *planpb.GenericValue_ArrayVal:
		assertValueKind(typ, schemapb.DataType_Array)
		assertions.True(payload != nil && payload.ArrayVal != nil, "expected a native array payload")
		array := payload.ArrayVal
		elementType, _ := typ.Element()
		elements := make([]*Value, len(array.Array))
		for i, sourceChild := range array.Array {
			elements[i] = ValueFromGenericValue(elementType, sourceChild)
		}
		return NewArray(typ, elements)
	default:
		assertions.True(false, "unsupported native Value payload")
		return nil
	}
}

// HasGenericValue reports whether a native payload exists, not whether its strings are valid UTF-8.
func (v *Value) HasGenericValue() bool { return v.value != nil }

// GetGenericValue returns the borrowed native payload, without wrapper-only Type declarations.
// The returned message and its descendants must not be mutated.
// Requires native content; callers ensure UTF-8 and consumer compatibility before serialization.
func (v *Value) GetGenericValue() *planpb.GenericValue {
	assertions.True(v.value != nil, "GetGenericValue requires native content")
	return v.value
}
