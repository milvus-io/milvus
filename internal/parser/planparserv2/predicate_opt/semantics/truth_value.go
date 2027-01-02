package semantics

// Represents a known Boolean result in three-valued logic; zero means False.
// Absence of an analysis conclusion is represented separately.
type TruthValue uint8

const (
	False TruthValue = iota
	True
	// Known NULL Boolean result, corresponding to SQL UNKNOWN.
	Null
)
