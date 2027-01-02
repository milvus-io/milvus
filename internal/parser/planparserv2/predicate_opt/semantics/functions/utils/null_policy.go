package utils

// Describes how a function handles a NULL argument at one position.
// Its zero value establishes no null-handling guarantee.
type NullPolicy uint8

const (
	NullPolicyUnspecified NullPolicy = iota
	// Returns a typed NULL without executing the underlying function.
	PropagateNull
	// Passes NULL to a parameter whose implementation Type admits it.
	PassNull
)
