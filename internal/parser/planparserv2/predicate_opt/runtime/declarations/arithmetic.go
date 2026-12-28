package declarations

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	functiondeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/declarations"
	functionutils "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/utils"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/utils"
)

// Registers promoted operators and distinct single-precision built-ins without evaluators.
func ScalarArithmeticDeclarations() []functiondeclarations.FunctionDeclaration {
	operators := []struct {
		name string
		op   functionutils.OperatorType
	}{
		{"add", functionutils.Add},
		{"sub", functionutils.Subtract},
		{"mul", functionutils.Multiply},
		{"div", functionutils.Divide},
		{"mod", functionutils.Modulus},
	}
	domains := []struct {
		name    string
		typ     *functiondeclarations.TypeSignature
		integer bool
	}{
		{"i8", functiondeclarations.NewConcreteTypeSignature(semantics.Int8Type), true},
		{"i16", functiondeclarations.NewConcreteTypeSignature(semantics.Int16Type), true},
		{"i32", functiondeclarations.NewConcreteTypeSignature(semantics.Int32Type), true},
		{"i64", functiondeclarations.NewConcreteTypeSignature(semantics.Int64Type), true},
		{"f32", functiondeclarations.NewConcreteTypeSignature(semantics.Float32Type), false},
		{"f64", functiondeclarations.NewConcreteTypeSignature(semantics.Float64Type), false},
	}
	integerResult := functiondeclarations.NewConcreteTypeSignature(semantics.Int64Type)
	realResult := functiondeclarations.NewConcreteTypeSignature(semantics.Float64Type)
	result := make([]functiondeclarations.FunctionDeclaration, 0, 4*len(domains)*len(domains)+4*4+4)
	for _, operator := range operators {
		for _, left := range domains {
			for _, right := range domains {
				if operator.op == functionutils.Modulus && (!left.integer || !right.integer) {
					continue
				}
				typ := integerResult
				if !left.integer || !right.integer {
					typ = realResult
				}
				name := left.name + "." + operator.name + "." + right.name
				signature := functiondeclarations.NewDeclarationSignature(
					[]*functiondeclarations.TypeSignature{left.typ, right.typ}, typ,
				)
				result = append(result, functiondeclarations.NewFunctionDeclaration(
					functionutils.NewFunctionName("milvus.scalar.v1", name), signature, name,
					utils.Optional[functionutils.BuiltInFunctionName]{}, utils.Some(operator.op),
					[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
				))
			}
		}
	}
	// Separate identities keep ordinary FLOAT + FLOAT lookup unambiguously DOUBLE.
	f32 := functiondeclarations.NewConcreteTypeSignature(semantics.Float32Type)
	for _, name := range []functionutils.BuiltInFunctionName{
		functionutils.BuiltInFloat32Add, functionutils.BuiltInFloat32Subtract,
		functionutils.BuiltInFloat32Multiply, functionutils.BuiltInFloat32Divide,
	} {
		result = append(result, functiondeclarations.NewFunctionDeclaration(
			functionutils.NewFunctionName("milvus.scalar.v1", string(name)),
			functiondeclarations.NewDeclarationSignature([]*functiondeclarations.TypeSignature{f32, f32}, f32),
			string(name), utils.Some(name), utils.Optional[functionutils.OperatorType]{},
			[]functionutils.NullPolicy{functionutils.PropagateNull, functionutils.PropagateNull},
		))
	}
	return result
}
