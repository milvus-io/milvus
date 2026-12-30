package util

import "github.com/blang/semver/v4"

// WALReplicaMinVersion is the first StreamingNode version supporting WAL replicas.
var WALReplicaMinVersion = semver.MustParse("3.1.0-beta")

func IsWALReplicaCapable(v semver.Version) bool {
	return v.GTE(WALReplicaMinVersion)
}

// IsWALReplicaCapableVersion treats missing or malformed session versions as legacy.
func IsWALReplicaCapableVersion(raw string) bool {
	v, err := semver.Parse(raw)
	return err == nil && IsWALReplicaCapable(v)
}
