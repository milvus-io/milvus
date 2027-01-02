// Analyzes contextual types of native expressions before translation.
package type_analysis

import (
	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// Holds per-attempt state for an immutable native tree; concurrent use is unsupported.
// Collection initializes the maps before recording facts.
type TypeInference struct {
	// Groups contexts by native operand pointer, not structural column identity.
	constraints map[*planpb.ColumnInfo][]TypeConstraint
	// Records only complete established types; absent entries are unresolved.
	knownTypes map[*planpb.Expr]*semantics.Type
	// Keeps resolved contextual uses together under their native column pointer.
	resolvedTypes map[*planpb.ColumnInfo][]resolvedType
}

// Retains the operation constraining the bucket's operand.
// Resolution recovers roles and contextual types from the native tree and cache.
type TypeConstraint struct {
	// Borrows the containing native expression, including inline column operands.
	Context *planpb.Expr
}

// Associates a consuming context with its complete inferred type.
type resolvedType struct {
	context *planpb.Expr
	typ     *semantics.Type
}

// Looks up a contextual use by native pointer identity; absent entries are unresolved.
func (t *TypeInference) ResolvedType(column *planpb.ColumnInfo, context *planpb.Expr) (*semantics.Type, bool) {
	for _, resolved := range t.resolvedTypes[column] {
		if resolved.context == context {
			return resolved.typ, true
		}
	}
	return nil, false
}
