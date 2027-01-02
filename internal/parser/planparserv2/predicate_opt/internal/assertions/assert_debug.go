//go:build debug

package assertions

// Reports whether internal assertion checks are enabled.
const Enabled = true

// Panics with context when an internal precondition fails.
func True(condition bool, message string) {
	if !condition {
		panic("predicate_opt: " + message)
	}
}
