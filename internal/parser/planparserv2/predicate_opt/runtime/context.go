package runtime

import (
	"sync"

	runtimedeclarations "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/runtime/declarations"
	functioncontext "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions/context"
)

var sharedFunctionContext = sync.OnceValue(func() *functioncontext.FunctionContext {
	declarations := append(runtimedeclarations.ScalarComparisonDeclarations(), runtimedeclarations.ScalarArithmeticDeclarations()...)
	declarations = append(declarations, runtimedeclarations.ArrayContainmentDeclarations()...)
	catalog := functioncontext.NewFunctionCatalog(declarations)
	return functioncontext.NewFunctionContext(catalog, nil)
})

// SharedFunctionContext returns a lazily initialized, concurrent-safe context without evaluators.
func SharedFunctionContext() *functioncontext.FunctionContext {
	return sharedFunctionContext()
}
