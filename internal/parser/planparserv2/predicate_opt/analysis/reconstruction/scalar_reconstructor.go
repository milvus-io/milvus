// Package reconstruction builds equivalent expression candidates from exact
// predicate summaries. Candidate selection and rewrite safety belong to callers.
package reconstruction

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/facts"
	finite "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/equatable_value_set"
	sets "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/value_set/sorted_range_set"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Builds candidates using an admitted target FunctionContext. It shares immutable inputs and never evaluates expressions.
type ScalarReconstructor struct {
	// Shared target context for comparison and IN admission.
	context *fc.FunctionContext
}

// Shares the stable target context.
func NewScalarReconstructor(context *fc.FunctionContext) *ScalarReconstructor {
	assertions.True(context != nil, "expected a constructed function context")
	return &ScalarReconstructor{context: context}
}

// Builds an optional candidate under the requested equivalence mode while preserving the source Type.
// Literal encoding and unique, compatible target comparisons are asserted preconditions.
func (r *ScalarReconstructor) Reconstruct(summary *facts.PredicateSummary, mode ReconstructionMode) utils.Optional[expressions.Expression] {
	assertions.True(r != nil && r.context != nil, "expected a constructed reconstructor")
	sourceType := summary.Type() // Also asserts summary construction.
	if mode == TrueOnlyFiltering && summary.TrueSet().IsEmpty() {
		return utils.Some[expressions.Expression](expressions.NewLiteralExpression(semantics.NewBool(sourceType, false)))
	}
	absent := utils.Optional[expressions.Expression]{}
	// Legacy reconstruction models only a True region and the result at NULL
	// input. Prove that projection lossless before inspecting candidate forms.
	nullFree := summary.NullSet().NonNullValues().IsEmpty()
	if !nullFree {
		return absent
	}
	set := summary.TrueSet().NonNullValues()
	switch set.(type) {
	case *finite.EquatableValueSet, *sets.SortedRangeSet:
	default:
		return absent
	}
	empty := set.IsEmpty()
	universal := set.IsUniversal()
	nullTruth, nullable := summary.NullTruth().Get()
	if empty || universal {
		// A Boolean constant must agree at both non-null and admitted null inputs.
		truth := semantics.False
		if universal {
			truth = semantics.True
		}
		if nullable && nullTruth != truth {
			return absent
		}
		value := semantics.NewBool(sourceType, universal)
		literal := expressions.NewLiteralExpression(value)
		return utils.Some[expressions.Expression](literal)
	}

	// These predicate forms propagate null and derive their result nullability
	// from the operand. Preserve conservative source Types by declining mismatches.
	if (nullable && nullTruth != semantics.Null) || sourceType.Nullable() != summary.Operand().Type().Nullable() {
		return absent
	}
	switch set := set.(type) {
	case *finite.EquatableValueSet:
		return r.reconstructFinite(summary, set)
	case *sets.SortedRangeSet:
		return r.reconstructRanges(summary, set)
	default:
		return absent
	}
}
