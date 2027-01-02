package context

import "github.com/milvus-io/milvus/internal/parser/planparserv2/predicate_opt/semantics/functions"

// Identifies one instantiated implementation within an immutable catalog snapshot.
type FunctionHandle struct {
	// Owning identity domain.
	catalog *FunctionCatalog
	// Canonical declaration position.
	index int
	// Concrete implementation semantics after substitution.
	metadata *functions.FunctionMetadata
	// Resolved operator handles in declaration order.
	dependencies []*FunctionHandle
}

// Returns the declaration's exact namespace.
func (h *FunctionHandle) Namespace() string { return h.catalog.entries[h.index].Name.Namespace }

// Returns the declaration's exact name.
func (h *FunctionHandle) Name() string { return h.catalog.entries[h.index].Name.Name }

// Returns declaration identity independently of resolved type parameters.
func (h *FunctionHandle) DeclarationID() DeclarationID {
	return DeclarationID{catalog: h.catalog, index: h.index}
}

// Returns the concrete implementation signature, before call-site nullability adaptation.
func (h *FunctionHandle) Signature() *functions.FunctionSignature { return h.metadata.Signature() }

// Shares the dependency slice in declaration order; callers must not modify it.
func (h *FunctionHandle) Dependencies() []*FunctionHandle {
	return h.dependencies
}

// Compares catalog identity, canonical entry and complete concrete signature.
func (h *FunctionHandle) Equal(other *FunctionHandle) bool {
	if h == other {
		return true
	}
	if h.catalog != other.catalog || h.index != other.index {
		return false
	}
	left, right := h.Signature(), other.Signature()
	if left.ArgumentCount() != right.ArgumentCount() || !left.ResultType().Equal(right.ResultType()) {
		return false
	}
	for i := 0; i < left.ArgumentCount(); i++ {
		if !left.ArgumentTypeAt(i).Equal(right.ArgumentTypeAt(i)) {
			return false
		}
	}
	return true
}
