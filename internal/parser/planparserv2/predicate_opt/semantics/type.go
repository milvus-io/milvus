// Package semantics defines immutable types for predicate values and expressions.
package semantics

import (
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
)

// Successful constructors and imports return complete, valid, immutable descriptors.
// Methods require these descriptors; nil and zero values are invalid, and equality is structural.
type Type struct {
	// Immutable array chain ending at a scalar, Struct or optimizer-only Union leaf.
	schema *schemapb.TypeSchema
	// Ordered terminal Struct layout; nil for other leaves.
	fields []StructField
	// Retained immutable element view; nil for leaves.
	element *Type
	// Normalized nonnullable alternatives; nil for non-unions.
	alternatives []*Type
}

// An ordered, named member of a structural Type.
type StructField struct {
	// Nonempty, case-sensitive local name, unique within the struct.
	Name string
	// Complete immutable field type, including its own nullability.
	Type *Type
}

// Predefined types and domains are nonnullable unless suffixed Nullable; Float32/Float64 map to Float/Double.
// Treat these shared descriptors and their variable bindings as read-only.
var (
	BoolType          = NewScalarType(schemapb.DataType_Bool, false)
	Int8Type          = NewScalarType(schemapb.DataType_Int8, false)
	Int16Type         = NewScalarType(schemapb.DataType_Int16, false)
	Int32Type         = NewScalarType(schemapb.DataType_Int32, false)
	TimestamptzType   = NewScalarType(schemapb.DataType_Timestamptz, false)
	Int64Type         = NewScalarType(schemapb.DataType_Int64, false)
	Float32Type       = NewScalarType(schemapb.DataType_Float, false)
	Float64Type       = NewScalarType(schemapb.DataType_Double, false)
	JSONNumericDomain = NewUnionType([]*Type{Int64Type, Float64Type}, false)

	BoolTypeNullable        = NewScalarType(schemapb.DataType_Bool, true)
	Int8TypeNullable        = NewScalarType(schemapb.DataType_Int8, true)
	Int16TypeNullable       = NewScalarType(schemapb.DataType_Int16, true)
	Int32TypeNullable       = NewScalarType(schemapb.DataType_Int32, true)
	TimestamptzTypeNullable = NewScalarType(schemapb.DataType_Timestamptz, true)
	Int64TypeNullable       = NewScalarType(schemapb.DataType_Int64, true)
	Float32TypeNullable     = NewScalarType(schemapb.DataType_Float, true)
	Float64TypeNullable     = NewScalarType(schemapb.DataType_Double, true)
)

// Creates an owned leaf schema; callers validate the kind and supply any required layout.
func leafType(kind schemapb.DataType, nullable bool) *Type {
	return &Type{schema: &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_LeafType{LeafType: kind}, Nullable: nullable,
	}}
}

// Recognizes the supported parameterless scalar domains.
func scalarKind(kind schemapb.DataType) bool {
	switch kind {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16,
		schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float,
		schemapb.DataType_Double, schemapb.DataType_JSON, schemapb.DataType_Timestamptz:
		return true
	default:
		return false
	}
}

// Constructs a supported parameterless scalar; other domains require their dedicated constructors.
func NewScalarType(kind schemapb.DataType, nullable bool) *Type {
	assertions.True(scalarKind(kind), "expected a supported scalar kind")
	return leafType(kind, nullable)
}

// Snapshots an optional byte bound; nil means unbounded and zero permits only empty non-null strings.
func NewVarCharType(maxBytes *uint64, nullable bool) *Type {
	t := leafType(schemapb.DataType_VarChar, nullable)
	if maxBytes != nil {
		t.schema.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: strconv.FormatUint(*maxBytes, 10)}}
	}
	return t
}

// Asserts that a caller supplied a constructed Type; deeper invariants are guaranteed at construction.
func assertValidType(t *Type) {
	assertions.True(t != nil && t.schema != nil, "expected a constructed Type")
}

// Shares a valid immutable element Type and sets only the array's outer nullability.
func NewArrayType(element *Type, nullable bool) *Type {
	assertValidType(element)
	return &Type{schema: &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: element.schema}, Nullable: nullable,
	}, fields: element.fields, element: element}
}

// Copies an ordered layout with unique nonempty names and valid child Types.
// Debug builds assert layout validity; nil fields constructs an explicit empty Struct.
func NewStructType(fields []StructField, nullable bool) *Type {
	if assertions.Enabled {
		seen := make(map[string]bool, len(fields))
		for _, f := range fields {
			assertValidType(f.Type)
			assertions.True(f.Name != "" && !seen[f.Name], "expected unique nonempty field names")
			seen[f.Name] = true
		}
	}
	t := leafType(schemapb.DataType_Struct, nullable)
	t.fields = make([]StructField, len(fields))
	copy(t.fields, fields)
	return t
}

// Returns Array, a native leaf tag, or the optimizer-only UnionKind.
func (t *Type) Kind() schemapb.DataType {
	if _, ok := t.schema.Kind.(*schemapb.TypeSchema_ArrayElement); ok {
		return schemapb.DataType_Array
	}
	return t.schema.Kind.(*schemapb.TypeSchema_LeafType).LeafType
}

// Reports outer nullability only.
func (t *Type) Nullable() bool { return t.schema.Nullable }

// Returns the signed-integer width in bits, or (0, false) for other domains.
func (t *Type) IntegerWidth() (int, bool) {
	switch t.Kind() {
	case schemapb.DataType_Int8:
		return 8, true
	case schemapb.DataType_Int16:
		return 16, true
	case schemapb.DataType_Int32:
		return 32, true
	case schemapb.DataType_Int64:
		return 64, true
	default:
		return 0, false
	}
}

// Returns 32 for Float, 64 for Double, or (0, false).
func (t *Type) FloatWidth() (int, bool) {
	switch t.Kind() {
	case schemapb.DataType_Float:
		return 32, true
	case schemapb.DataType_Double:
		return 64, true
	default:
		return 0, false
	}
}

// Returns an immutable view over one array element level, or (nil, false) for non-arrays.
func (t *Type) Element() (*Type, bool) {
	return t.element, t.element != nil
}

// Returns a read-only view of a Struct's layout, including a non-nil slice for an empty Struct.
// Callers must not modify the returned slice or its elements.
// Requires a Struct receiver; debug builds assert this precondition.
func (t *Type) Fields() []StructField {
	assertions.True(t.Kind() == schemapb.DataType_Struct, "Fields requires a Struct Type")
	return t.fields
}

// Looks up a case-sensitive local name and returns false if absent.
// Requires a Struct receiver; debug builds assert this precondition.
func (t *Type) Field(name string) (StructField, bool) {
	assertions.True(t.Kind() == schemapb.DataType_Struct, "Field requires a Struct Type")
	for _, f := range t.fields {
		if f.Name == name {
			return f, true
		}
	}
	return StructField{}, false
}

// Returns the VarChar bound, or (0, false) if absent/inapplicable.
func (t *Type) MaxBytes() (uint64, bool) {
	if t.Kind() != schemapb.DataType_VarChar || len(t.schema.TypeParams) == 0 {
		return 0, false
	}
	n, _ := strconv.ParseUint(t.schema.TypeParams[0].Value, 10, 64)
	return n, true
}

// Changes only the root declaration, sharing immutable children. Scalar leaf
// kinds resolve to the shared predefined descriptors, so repeated nullability
// toggles on the hot translation path do not allocate.
func (t *Type) WithNullability(nullable bool) *Type {
	if t.Nullable() == nullable {
		return t
	}
	if _, ok := t.schema.Kind.(*schemapb.TypeSchema_LeafType); ok {
		if typ := PredefinedScalarType(t.Kind(), nullable); typ != nil {
			return typ
		}
	}
	return &Type{schema: &schemapb.TypeSchema{
		Kind: t.schema.Kind, TypeParams: t.schema.TypeParams, Nullable: nullable,
	}, fields: t.fields, element: t.element, alternatives: t.alternatives}
}

// Returns the shared immutable scalar descriptor for the given leaf kind and
// nullability, or nil for domains without a predefined descriptor. Used by the
// translation hot path so repeated per-comparison Type construction reuses the
// package-scoped constants instead of allocating.
func PredefinedScalarType(kind schemapb.DataType, nullable bool) *Type {
	if nullable {
		switch kind {
		case schemapb.DataType_Bool:
			return BoolTypeNullable
		case schemapb.DataType_Int8:
			return Int8TypeNullable
		case schemapb.DataType_Int16:
			return Int16TypeNullable
		case schemapb.DataType_Int32:
			return Int32TypeNullable
		case schemapb.DataType_Int64:
			return Int64TypeNullable
		case schemapb.DataType_Timestamptz:
			return TimestamptzTypeNullable
		case schemapb.DataType_Float:
			return Float32TypeNullable
		case schemapb.DataType_Double:
			return Float64TypeNullable
		}
		return nil
	}
	switch kind {
	case schemapb.DataType_Bool:
		return BoolType
	case schemapb.DataType_Int8:
		return Int8Type
	case schemapb.DataType_Int16:
		return Int16Type
	case schemapb.DataType_Int32:
		return Int32Type
	case schemapb.DataType_Int64:
		return Int64Type
	case schemapb.DataType_Timestamptz:
		return TimestamptzType
	case schemapb.DataType_Float:
		return Float32Type
	case schemapb.DataType_Double:
		return Float64Type
	}
	return nil
}

// Compares shape, parameters, ordered field names and all nullability.
func (t *Type) Equal(other *Type) bool {
	return t == other || t.Nullable() == other.Nullable() && t.EqualIgnoringOuterNullability(other)
}

// Compares shape, parameters and ordered fields, ignoring only root nullability.
func (t *Type) EqualIgnoringOuterNullability(other *Type) bool {
	if t == other {
		return true
	}
	kind := t.Kind()
	if kind != other.Kind() {
		return false
	}
	switch kind {
	case UnionKind:
		if len(t.alternatives) != len(other.alternatives) {
			return false
		}
		for _, alternative := range t.alternatives {
			found := false
			for _, candidate := range other.alternatives {
				if alternative.Equal(candidate) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	case schemapb.DataType_Array:
		return t.element.Equal(other.element)
	case schemapb.DataType_VarChar:
		a, b := t.schema.TypeParams, other.schema.TypeParams
		// Constructors and schema imports normalize bounds to decimal.
		return len(a) == len(b) && (len(a) == 0 || a[0].Value == b[0].Value)
	case schemapb.DataType_Struct:
		if len(t.fields) != len(other.fields) {
			return false
		}
		for i, f := range t.fields {
			g := other.fields[i]
			if f.Name != g.Name || !f.Type.Equal(g.Type) {
				return false
			}
		}
	}
	return true
}

// Clones a native-representable type; returns nil when any nested type is a union.
// Callers must exclude Struct layouts, which cannot be encoded either.
func (t *Type) ToTypeSchema() *schemapb.TypeSchema {
	if t.containsUnion() {
		return nil
	}
	assertions.True(t.fields == nil, "TypeSchema cannot encode struct fields")
	return proto.Clone(t.schema).(*schemapb.TypeSchema)
}

// Snapshots a well-formed, acyclic scalar/array schema without unknown extensions or unresolved struct layouts.
// Debug builds assert shape and parameter preconditions; accepted bounds are normalized to decimal.
func TypeFromTypeSchema(source *schemapb.TypeSchema) *Type {
	assertions.True(source != nil, "expected a native TypeSchema")
	switch kind := source.Kind.(type) {
	case *schemapb.TypeSchema_ArrayElement:
		assertions.True(kind != nil && kind.ArrayElement != nil, "expected an array element schema")
		assertions.True(len(source.TypeParams) == 0, "array schema cannot have type parameters")
		return NewArrayType(TypeFromTypeSchema(kind.ArrayElement), source.Nullable)
	case *schemapb.TypeSchema_LeafType:
		assertions.True(kind != nil, "expected a leaf schema")
		if kind.LeafType == schemapb.DataType_VarChar {
			assertions.True(len(source.TypeParams) <= 1, "VarChar accepts only one max_length parameter")
			if len(source.TypeParams) == 0 {
				return NewVarCharType(nil, source.Nullable)
			}
			param := source.TypeParams[0]
			assertions.True(param != nil && param.Key == "max_length", "expected max_length parameter")
			if assertions.Enabled {
				assertions.True(strings.IndexFunc(param.Value, func(r rune) bool { return r < '0' || r > '9' }) < 0, "max_length requires unsigned decimal digits")
			}
			bound, err := strconv.ParseUint(param.Value, 10, 64)
			assertions.True(err == nil, "max_length must fit uint64")
			return NewVarCharType(&bound, source.Nullable)
		}
		assertions.True(len(source.TypeParams) == 0, "scalar schema cannot have type parameters")
		return NewScalarType(kind.LeafType, source.Nullable)
	default:
		assertions.True(false, "expected a scalar or array schema kind")
		return nil
	}
}

// Returns diagnostic text, not serialization or a stable cache key.
func (t *Type) String() string {
	name := t.Kind().String()
	if element, ok := t.Element(); ok {
		name = "Array<" + element.String() + ">"
	} else if t.IsUnion() {
		parts := make([]string, len(t.alternatives))
		for i, alternative := range t.alternatives {
			parts[i] = alternative.String()
		}
		slices.Sort(parts)
		name = "Union{" + strings.Join(parts, ", ") + "}"
	} else if t.Kind() == schemapb.DataType_Struct {
		fields := make([]string, len(t.fields))
		for i, f := range t.fields {
			fields[i] = strconv.Quote(f.Name) + ": " + f.Type.String()
		}
		name = "Struct{" + strings.Join(fields, ", ") + "}"
	} else if t.Kind() == schemapb.DataType_VarChar {
		if n, ok := t.MaxBytes(); ok {
			name += "(max_bytes=" + strconv.FormatUint(n, 10) + ")"
		} else {
			name += "(unbounded)"
		}
	}
	if t.Nullable() {
		return name + "?"
	}
	return name + "!"
}

// Recognizes an Int64/Double pair in either order, ignoring nullability.
func IsInt64DoublePair(left, right *Type) bool {
	l, r := left.Kind(), right.Kind()
	return l == schemapb.DataType_Int64 && r == schemapb.DataType_Double ||
		l == schemapb.DataType_Double && r == schemapb.DataType_Int64
}
