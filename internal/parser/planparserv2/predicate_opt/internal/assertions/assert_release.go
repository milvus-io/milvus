//go:build !debug

package assertions

// Reports whether internal assertion checks are enabled.
const Enabled = false

// Omits the check in release builds; arguments must be safe to evaluate and free of side effects.
func True(condition bool, message string) {}
