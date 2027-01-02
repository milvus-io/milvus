package assertions

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Verify failed preconditions panic with context only in debug builds, while valid conditions always pass.
func TestTrue(t *testing.T) {
	require.NotPanics(t, func() { True(true, "valid") })
	check := func() { True(false, "failed invariant") }
	if Enabled {
		require.PanicsWithValue(t, "predicate_opt: failed invariant", check)
	} else {
		require.NotPanics(t, check)
	}
}
