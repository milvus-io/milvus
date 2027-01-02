package util

import (
	"testing"

	"github.com/blang/semver/v4"
	"github.com/stretchr/testify/require"
)

func TestIsWALReplicaCapable(t *testing.T) {
	for raw, capable := range map[string]bool{
		"3.0.8": false, "3.1.0-alpha": false, "3.1.0-beta": true,
		"3.1.0-beta.1": true, "3.1.0-rc.1": true, "3.1.0": true, "4.0.0": true,
	} {
		require.Equal(t, capable, IsWALReplicaCapable(semver.MustParse(raw)), raw)
		require.Equal(t, capable, IsWALReplicaCapableVersion(raw), raw)
	}
	for _, raw := range []string{"", "invalid", "3.1", "3.1.0-", "18446744073709551616.0.0"} {
		require.False(t, IsWALReplicaCapableVersion(raw), raw)
	}
}
