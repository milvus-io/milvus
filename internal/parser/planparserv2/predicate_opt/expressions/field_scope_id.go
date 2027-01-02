package expressions

// Shared by one binder and its references, using pointer equality.
// Nonzero size ensures distinct allocations have distinct identities.
type FieldScopeId struct {
	_ byte
}
