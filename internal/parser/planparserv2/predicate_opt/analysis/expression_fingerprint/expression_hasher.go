package expression_fingerprint

import (
	"slices"

	"github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/expressions"
)

// Memoizes immutable expressions for its lifetime; the zero value is ready to use.
// Not safe for concurrent use.
type ExpressionHasher struct {
	// Completed fingerprints keyed by expression occurrence.
	memo   map[expressions.Expression]Fingerprint
	scopes map[*expressions.FieldScopeId]uint64
}

// Fingerprints immutable, acyclic expressions; matches require exact verification.
// Scoped fingerprints are comparable only within this hasher.
func (h *ExpressionHasher) Hash(expr expressions.Expression) Fingerprint {
	if fp, ok := h.memo[expr]; ok {
		return fp
	}
	if h.memo == nil {
		h.memo = make(map[expressions.Expression]Fingerprint)
	}
	var encoder basicHasher
	encoder.init(uint64(expr.Kind()))
	encoder.typ(expr.Type())
	unordered := false
	switch e := expr.(type) {
	case *expressions.LiteralExpression:
		// Match bound values independently of their template names.
		encoder.value(e.Value())
	case *expressions.ReferenceExpression:
		// Column identity includes the nested path and element scope.
		carrier := e.GetExpr()
		column := carrier.GetColumnExpr().Info
		encoder.uint64(h.scopeID(e.FieldScopeId()))
		encoder.uint64(uint64(column.FieldId))
		encoder.uint64(uint64(e.PathLength()))
		for i := 0; i < e.PathLength(); i++ {
			part := e.PathComponentAt(i)
			encoder.uint64(uint64(part.Kind()))
			if part.Kind() == expressions.IndexComponent {
				encoder.uint64(uint64(part.Index()))
			} else {
				encoder.string(part.Text())
			}
		}
		encoder.boolean(column.IsElementLevel)
	case *expressions.CallExpression:
		handle := e.Handle()
		encoder.string(handle.Namespace())
		encoder.string(handle.Name())
		signature := handle.Signature()
		encoder.typ(signature.ResultType())
		encoder.uint64(uint64(signature.ArgumentCount()))
		for i := 0; i < signature.ArgumentCount(); i++ {
			encoder.typ(signature.ArgumentTypeAt(i))
		}
	case *expressions.LogicalExpression:
		encoder.uint64(uint64(e.Operator()))
		unordered = e.Operator() == expressions.And || e.Operator() == expressions.Or
	case *expressions.SpecialFormExpression:
		encoder.uint64(uint64(e.Form()))
	case *expressions.MatchExpression:
		encoder.uint64(h.scopeID(e.FieldScopeId()))
		encoder.string(e.StructName())
		encoder.uint64(uint64(e.MatchType()))
		encoder.uint64(uint64(e.Count()))
		// Exact matching checks remaining native metadata, including unknown fields.
	case *expressions.ElementFilterExpression:
		encoder.uint64(h.scopeID(e.FieldScopeId()))
		encoder.string(e.StructName())
	case *expressions.OpaqueExpression:
		// Intentionally coarse: exact matching must check occurrence identity.
	}
	if unordered {
		children := make([]uint64, expr.ChildCount())
		for i := range children {
			children[i] = h.Hash(expr.ChildAt(i)).digest
		}
		slices.Sort(children)
		children = slices.Compact(children)
		encoder.uint64(uint64(len(children)))
		for _, child := range children {
			encoder.uint64(child)
		}
	} else {
		// Ordered children can be encoded directly without a temporary slice.
		encoder.uint64(uint64(expr.ChildCount()))
		for i := 0; i < expr.ChildCount(); i++ {
			encoder.uint64(h.Hash(expr.ChildAt(i)).digest)
		}
	}
	fp := encoder.result()
	h.memo[expr] = fp
	return fp
}

// Numbers live binding pointers locally, reserving zero for unbound references.
func (h *ExpressionHasher) scopeID(scope *expressions.FieldScopeId) uint64 {
	if scope == nil {
		return 0
	}
	if id, ok := h.scopes[scope]; ok {
		return id
	}
	if h.scopes == nil {
		h.scopes = make(map[*expressions.FieldScopeId]uint64)
	}
	id := uint64(len(h.scopes)) + 1
	h.scopes[scope] = id
	return id
}
