// Package lb routes Phase 1 queries using snapshots and call-scoped leases.
package lb

import (
	"slices"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

// RouteRequest selects one replica of VChannel unless ShardID names a specific one.
type RouteRequest struct {
	RecoveryWaitBudget time.Duration // Zero keeps the writer's caller-bounded recovery wait.
	VChannel           string
	ShardID            *qviews.ShardID
	SchemaVersion      *int32 // nil for physical statistics
	PartitionIDs       []int64
	BypassHandoff      bool // Prefer the target without sampling. The source remains a fallback.
	TargetOnly         bool // Statistics and sealed-only reads cannot use the source, even on retry.
	PrimaryOnly        bool
	Exclusions         *qviews.QueryRoutingExclusions

	// Local to one Select call. Retry the rejected View's peer first.
	rejectedViews map[qviews.QueryViewKey]struct{}
	rejectedShard qviews.ShardID
}

// ExcludesView includes worker admission failures from this selection.
func (r RouteRequest) ExcludesView(key qviews.QueryViewKey) bool {
	_, rejected := r.rejectedViews[key]
	return rejected || r.Exclusions.ExcludesView(key)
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

// Rotation lives as long as the VChannel's replica group. Only the round-robin
// policy advances it. Explicit shard lookups and retries have no rotation.
type Rotation struct {
	next atomic.Uint64
}

// Policy orders one request's candidates. Implementations may reorder the
// detached slice and must be safe for concurrent requests.
type Policy interface {
	Order(RouteRequest, Candidates) []qviews.ShardID
}

type RoundRobinPolicy struct{}

func (RoundRobinPolicy) Order(_ RouteRequest, candidates Candidates) []qviews.ShardID {
	ids := candidates.Shards
	if candidates.Rotation == nil || len(ids) == 0 {
		return ids
	}
	start := (candidates.Rotation.next.Add(1) - 1) % uint64(len(ids))
	if start != 0 {
		slices.Reverse(ids[:start])
		slices.Reverse(ids[start:])
		slices.Reverse(ids)
	}
	return ids
}
