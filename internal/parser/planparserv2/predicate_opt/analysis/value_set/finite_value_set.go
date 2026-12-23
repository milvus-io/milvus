package value_set

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"

// Exposes finite included or excluded entries for mixed dispatch without representation package cycles.
// An exclusion can describe an infinite region.
type FiniteValueSet interface {
	ValueSet
	// Returns an owned slice of immutable normalized entries, interpreted by the inclusion polarity.
	Values() []*semantics.Value
	// Reports whether entries are members or exclusions from the non-null universe.
	IsInclusion() bool
}
