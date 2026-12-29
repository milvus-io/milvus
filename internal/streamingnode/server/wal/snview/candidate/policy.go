// Package candidate scans Phase 1 QueryView generations and call-scoped leases.
package candidate

import (
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

// RouteRequest selects one replica of VChannel unless ShardID names a specific one.
type RouteRequest struct {
	RecoveryWaitDeadline time.Time // Only RW leaves this unset. An expired RO deadline still allows ready candidates.
	VChannel             string
	ShardID              *qviews.ShardID
	SchemaVersion        *int32 // nil for physical statistics
	PartitionIDs         []int64
	BypassHandoff        bool // Prefer the target without sampling. The source remains a fallback.
	TargetOnly           bool // Statistics and sealed-only reads cannot use the source, even on retry.
	PrimaryOnly          bool
	Exclusions           *qviews.QueryRoutingExclusions
}

func (r RouteRequest) shard() qviews.ShardID {
	if r.ShardID != nil {
		return *r.ShardID
	}
	return qviews.ShardID{VChannel: r.VChannel, ReplicaID: qviews.UnknownReplicaID}
}

// Candidates contains a detached slice and the notification captured with it.
type Candidates struct {
	Shards   []qviews.ShardID
	Changed  <-chan struct{}
	Rotation *Rotation
}

// Rotation lives as long as the VChannel's replica group. Only an initial scan advances it. Explicit shard lookups and retries have no rotation.
type Rotation struct {
	next atomic.Uint64
}
