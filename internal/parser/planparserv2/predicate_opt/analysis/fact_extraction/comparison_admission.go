package fact_extraction

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/analysis/internal/function_admission"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Memoizes scalar comparison admission within one scoped rewrite pass. One instance is
// owned and shared by a ScopedContextualRewriter and its extractor, so it is confined to a
// single optimizer attempt and requires no synchronization.
type ComparisonAdmission struct {
	results map[comparisonKey]comparisonResult
}

// Identifies one comparison lookup through its operator and ordered operand Type pair.
type comparisonKey struct {
	operator fu.OperatorType
	left     typeIdentity
	right    typeIdentity
}

// Captures scalar structure and immutable composite identity for comparison admission.
type typeIdentity struct {
	kind     schemapb.DataType
	nullable bool
	// VarChar byte bound; bounded distinguishes an explicit zero bound from unbounded.
	bound   uint64
	bounded bool
	// Pointer identity preserves every composite parameter without conflating unions.
	composite *semantics.Type
}

// Retains one resolved admission outcome, including refusals and catalog errors.
type comparisonResult struct {
	admitted bool
	err      error
}

func typeIdentityOf(typ *semantics.Type) typeIdentity {
	identity := typeIdentity{kind: typ.Kind(), nullable: typ.Nullable()}
	if typ.Kind() == schemapb.DataType_VarChar {
		identity.bound, identity.bounded = typ.MaxBytes()
	}
	if typ.IsUnion() || typ.Kind() == schemapb.DataType_Array || typ.Kind() == schemapb.DataType_Struct {
		identity.composite = typ
	}
	return identity
}

// Check reports comparison admission between two domains, reusing a prior outcome for the same
// operator and Type pair. A failed or refused lookup is cached alongside admitted results because
// both are deterministic for a fixed catalog.
func (a *ComparisonAdmission) Check(context *fc.FunctionContext, operator fu.OperatorType, left, right *semantics.Type) (bool, error) {
	key := comparisonKey{operator: operator, left: typeIdentityOf(left), right: typeIdentityOf(right)}
	if result, ok := a.results[key]; ok {
		return result.admitted, result.err
	}
	admitted, err := function_admission.CheckComparisonAdmission(context, operator, left, right)
	if a.results == nil {
		a.results = make(map[comparisonKey]comparisonResult)
	}
	a.results[key] = comparisonResult{admitted: admitted, err: err}
	return admitted, err
}
