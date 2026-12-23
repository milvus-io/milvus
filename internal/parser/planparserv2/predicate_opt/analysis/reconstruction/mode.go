package reconstruction

// Describes which predicate outcomes its consumer observes.
type ReconstructionMode uint8

const (
	// Preserves TRUE, FALSE, and UNKNOWN independently.
	CanonicalBehavior ReconstructionMode = iota
	// Preserves selected TRUE inputs; FALSE and UNKNOWN both reject an input.
	TrueOnlyFiltering
)
