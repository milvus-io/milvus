// Package declarations assembles optimizer function registrations for the shared runtime.
package declarations

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functiondeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// ScalarComparisonDeclarations returns independent native comparison registrations with null propagation and no evaluators.
func ScalarComparisonDeclarations() []functiondeclarations.FunctionDeclaration {
	operators := []struct {
		name string
		op   functionutils.OperatorType
	}{
		{"eq", functionutils.Equal},
		{"ne", functionutils.NotEqual},
		{"lt", functionutils.LessThan},
		{"le", functionutils.LessThanOrEqual},
		{"gt", functionutils.GreaterThan},
		{"ge", functionutils.GreaterThanOrEqual},
	}
	text := functiondeclarations.NewParameterizedTypeSignature(
		semantics.NewVarCharType(nil, false),
		[]functiondeclarations.TypeSignatureParameter{functiondeclarations.VariableParameter("max_bytes")}, false,
	)
	domains := []struct {
		name    string
		typ     *functiondeclarations.TypeSignature
		ordered bool
	}{
		{"bool", functiondeclarations.NewConcreteTypeSignature(semantics.BoolType), false},
		{"i8", functiondeclarations.NewConcreteTypeSignature(semantics.Int8Type), true},
		{"i16", functiondeclarations.NewConcreteTypeSignature(semantics.Int16Type), true},
		{"i32", functiondeclarations.NewConcreteTypeSignature(semantics.Int32Type), true},
		{"i64", functiondeclarations.NewConcreteTypeSignature(semantics.Int64Type), true},
		{"timestamptz", functiondeclarations.NewConcreteTypeSignature(semantics.TimestamptzType), true},
		{"f32", functiondeclarations.NewConcreteTypeSignature(semantics.Float32Type), true},
		{"f64", functiondeclarations.NewConcreteTypeSignature(semantics.Float64Type), true},
		{"varchar", text, true},
	}
	result := make([]functiondeclarations.FunctionDeclaration, 0, 40)
	for _, domain := range domains {
		signature := functiondeclarations.NewDeclarationSignature(
			[]*functiondeclarations.TypeSignature{domain.typ, domain.typ},
			functiondeclarations.NewConcreteTypeSignature(semantics.BoolType),
		)
		for i, operator := range operators {
			if i >= 2 && !domain.ordered {
				break
			}
			name := domain.name + "." + operator.name
			result = append(result, functiondeclarations.NewFunctionDeclaration(
				functionutils.NewFunctionName("milvus.scalar.v1", name), signature, name,
				utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(operator.op),
				[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
			))
		}
	}
	// Keep concrete literal domains; the union operand does not coerce payloads.
	numeric := functiondeclarations.NewConcreteTypeSignature(semantics.JSONNumericDomain)
	for _, literal := range []*semantics.Type{semantics.Int64Type, semantics.Float64Type} {
		for _, reversed := range []bool{false, true} {
			args := []*functiondeclarations.TypeSignature{numeric, functiondeclarations.NewConcreteTypeSignature(literal)}
			suffix := "_bound"
			if reversed {
				args[0], args[1] = args[1], args[0]
				suffix = "_source"
			}
			signature := functiondeclarations.NewDeclarationSignature(args, functiondeclarations.NewConcreteTypeSignature(semantics.BoolType))
			for _, operator := range operators {
				name := "json_numeric." + literal.Kind().String() + suffix + "." + operator.name
				result = append(result, functiondeclarations.NewFunctionDeclaration(functionutils.NewFunctionName("milvus.scalar.v1", name), signature, name,
					utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(operator.op), []functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull}))
			}
		}
	}
	return result
}
