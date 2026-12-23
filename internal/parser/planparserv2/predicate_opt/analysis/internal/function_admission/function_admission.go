package function_admission

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	fc "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
	fu "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
)

// Resolves a comparison and checks its operator identity, preserving catalog errors.
func CheckComparisonAdmission(context *fc.FunctionContext, operator fu.OperatorType, left, right *semantics.Type) (bool, error) {
	handle, err := context.ComparisonFunction(operator, left, right)
	if err != nil {
		return false, err
	}
	metadata, err := context.Metadata(handle)
	if err != nil {
		return false, err
	}
	resolved, present := metadata.Operator().Get()
	return present && resolved.IsComparisonOperator(), nil
}
