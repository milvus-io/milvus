package utils

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/internal/assertions"

// Identifies a function by its exact namespace and name, independently of display text.
// Construct with NewFunctionName and treat its fields as read-only; normalization belongs to the caller.
type FunctionName struct {
	// Exact semantic namespace.
	Namespace string
	// Exact name within the namespace.
	Name string
}

// Constructs a qualified identity with nonempty namespace and name.
func NewFunctionName(namespace, name string) FunctionName {
	assertions.True(namespace != "" && name != "", "expected a qualified function name")
	return FunctionName{Namespace: namespace, Name: name}
}
