package predicatetest

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Switches restores both parser flags after each test.
func Switches(t *testing.T) func(bool, bool) {
	t.Helper()
	params := paramtable.Get()
	legacy, typed := &params.CommonCfg.EnabledOptimizeExpr, &params.ProxyCfg.EnablePredicateOptimization
	oldLegacy, oldTyped := legacy.GetValue(), typed.GetValue()
	t.Cleanup(func() {
		require.NoError(t, params.Save(legacy.Key, oldLegacy))
		require.NoError(t, params.Save(typed.Key, oldTyped))
	})
	return func(legacyEnabled, typedEnabled bool) {
		require.NoError(t, params.Save(legacy.Key, strconv.FormatBool(legacyEnabled)))
		require.NoError(t, params.Save(typed.Key, strconv.FormatBool(typedEnabled)))
	}
}
