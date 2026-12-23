package equatable_value_set

import (
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/internal/scalar"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
)

// Stores immutable finite inclusions or exclusions from one non-null scalar universe.
// Construct through the inclusion/exclusion constructors; operations check domain compatibility.
type EquatableValueSet struct {
	value_set.ValueSetMarker
	// Complete non-null scalar domain.
	typ *semantics.Type
	// Immutable normalized entries.
	elements valueArray
	// Whether stored entries are members rather than exclusions.
	inclusion bool
}

// Copies and normalizes non-null scalar entries, accepting nullable declarations with non-null payloads.
// Ordered domains sort and deduplicate; Boolean entries retain first-occurrence order.
func newEquatableValueSet(typ *semantics.Type, elements []*semantics.Value, inclusion bool) (*EquatableValueSet, error) {
	assertions.True(typ != nil, "expected a constructed Type")
	switch typ.Kind() {
	case schemapb.DataType_Bool, schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Timestamptz,
		schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar:
	default:
		return nil, analysis.NewError(analysis.Unsupported, "value set: unsupported scalar domain", nil)
	}
	normalized := typ.WithNullability(false)
	entries, err := newValueArray(normalized, elements)
	if err != nil {
		return nil, err
	}
	return newSet(normalized, entries, inclusion), nil
}

// Shares normalized immutable storage.
func newSet(typ *semantics.Type, elements valueArray, inclusion bool) *EquatableValueSet {
	return &EquatableValueSet{typ: typ, elements: elements, inclusion: inclusion}
}

// Returns the shared non-null domain.
func (s *EquatableValueSet) Type() *semantics.Type { s.assertConstructed(); return s.typ }

// Returns an owned slice of freshly materialized entries sharing the set's Type.
func (s *EquatableValueSet) Values() []*semantics.Value {
	s.assertConstructed()
	values := make([]*semantics.Value, 0, s.elements.count())
	for i := 0; i < s.elements.count(); i++ {
		values = append(values, s.elements.valueAt(s.typ, i))
	}
	return values
}

// Reports whether entries are inclusions rather than exclusions.
func (s *EquatableValueSet) IsInclusion() bool { s.assertConstructed(); return s.inclusion }

// Checks mathematical membership after validating the non-null scalar domain.
func (s *EquatableValueSet) Contains(value *semantics.Value) bool {
	s.assertConstructed()
	value, err := scalar.Normalize(s.typ, value)
	assertions.True(err == nil, "constructed compatible inputs must permit exact set operations")
	return s.elements.contains(value) == s.inclusion
}

// Flips polarity while sharing immutable entries.
func (s *EquatableValueSet) Complement() value_set.ValueSet {
	s.assertConstructed()
	return newSet(s.typ, s.elements, !s.inclusion)
}

// Renders stored inclusions or exclusions without their Type; diagnostic text is not set identity.
// Display order is ascending, including Boolean entries, without changing storage.
func (s *EquatableValueSet) String() string {
	s.assertConstructed()
	count := s.elements.count()
	if !s.inclusion && count == 0 {
		return "ALL"
	}
	var out strings.Builder
	if !s.inclusion {
		out.WriteString("ALL \\ ")
	}
	out.WriteByte('{')
	if s.typ.Kind() == schemapb.DataType_Bool && count == 2 {
		out.WriteString("false, true")
	} else {
		for i := 0; i < count; i++ {
			if i > 0 {
				out.WriteString(", ")
			}
			out.WriteString(scalar.Format(s.elements.valueAt(s.typ, i)))
		}
	}
	out.WriteByte('}')
	return out.String()
}

// Includes finite-universe coverage when checking exclusions for emptiness.
func (s *EquatableValueSet) IsEmpty() bool {
	s.assertConstructed()
	if s.inclusion {
		return s.elements.count() == 0
	}
	return coversUniverse(s.typ, uint64(s.elements.count()))
}

// Includes finite-universe coverage when checking inclusions for universality.
func (s *EquatableValueSet) IsUniversal() bool {
	s.assertConstructed()
	if !s.inclusion {
		return s.elements.count() == 0
	}
	return coversUniverse(s.typ, uint64(s.elements.count()))
}

// Constructs immutable finite inclusions, normalizing non-null Values and outer nullability.
func NewEquatableValueSet(typ *semantics.Type, elements []*semantics.Value) (*EquatableValueSet, error) {
	return newEquatableValueSet(typ, elements, true)
}

// Constructs immutable finite exclusions from the complete non-null domain.
func NewExcludedEquatableValueSet(typ *semantics.Type, elements []*semantics.Value) (*EquatableValueSet, error) {
	return newEquatableValueSet(typ, elements, false)
}

var _ value_set.ValueSet = (*EquatableValueSet)(nil)

func (s *EquatableValueSet) assertConstructed() {
	assertions.True(s != nil && s.typ != nil, "expected a constructed value set")
}
