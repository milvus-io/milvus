package balancer

import (
	"sort"
	"sync"

	balancercache "github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/resourcewatermark"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// DefaultBalancePolicy computes placements against the cache and its pinned planning state.
type DefaultBalancePolicy struct {
	slow               slowStart
	feedback           ViewFeedbackReader
	mu                 sync.Mutex
	resourceWatermarks resourcewatermark.Reader
}

// NewDefaultBalancePolicy creates the standard balance policy.
func NewDefaultBalancePolicy(options ...PolicyOption) *DefaultBalancePolicy {
	p := &DefaultBalancePolicy{}
	for _, option := range options {
		option(p)
	}
	return p
}

type balanceCandidate struct {
	shardID  qviews.ShardID
	size     int64
	optional bool
}

// Plan classifies dirty shards and allocates eligible placements against one
// projected row tracker. Controller batches arrive in scheduling order.
func (p *DefaultBalancePolicy) Plan(reader balancercache.Reader, dirty []qviews.ShardID) *BalancePlan {
	p.mu.Lock()
	defer p.mu.Unlock()
	plan := &BalancePlan{
		Prepares: make(map[qviews.ShardID]*qviews.QueryViewAtCoordBuilder),
	}
	if reader == nil || len(dirty) == 0 {
		return plan
	}
	snap := newPlanningContext(reader)
	snap.feedback = p.feedback
	dirty = prepareLayouts(snap, dirty)
	plan.RescanCollections = snap.changedLayouts
	snap.resourceWatermarks = p.resourceWatermarks

	var candidates []balanceCandidate
	seen := make(map[qviews.ShardID]struct{}, len(dirty))
	for _, shardID := range dirty {
		if _, ok := seen[shardID]; ok {
			continue
		}
		seen[shardID] = struct{}{}

		// Layout publication can refresh cached inputs. A concurrently loaded
		// collection may not have been included in this pass's metadata read.
		cfg := snap.ConfigForShard(shardID)
		if cfg != nil && snap.schemaVersions != nil {
			if _, ok := snap.schemaVersions[cfg.CollectionID]; !ok {
				plan.Retries = append(plan.Retries, shardID)
				continue
			}
			if snap.schemaVersions[cfg.CollectionID] != snap.SchemaVersion(cfg.CollectionID) {
				continue // DataView publication will wake planning when materialization is complete.
			}
		}
		action := classifyShard(snap, shardID)
		switch action {
		case actionRelease:
			plan.Releases = append(plan.Releases, shardID)
		case actionMust, actionMayOptimize:
			optional := action == actionMayOptimize
			if optional && (snap.deferOptimization || !snap.GetBalanceConfig().OptimizationEnabled) &&
				!snap.GetCollection(cfg.CollectionID).GetShard(shardID).Stats().HasUnrecoverable {
				continue
			}
			candidate := balanceCandidate{shardID: shardID, optional: optional}
			if !snap.boundedBatch {
				candidate.size = shardTotalLoad(snap, shardID)
			}
			candidates = append(candidates, candidate)
		}
	}
	if !snap.boundedBatch {
		sortCandidates(candidates)
	}

	projectedRows := initialProjectedRows(snap.NodesMap())
	lost := p.slow.observe(snap)
	// Only the pinned cache baseline may change offsets across calls.
	// Later candidates can still use a temporary, post-recovery projection.
	if len(lost) > 0 && len(p.slow.ramps) > 0 {
		p.slow.project(snap.priorityNow, projectedRows, lost, true)
	}
	clear(lost)
	pending := len(p.slow.ramps) > 0
	for _, candidate := range candidates {
		if candidate.optional && pending {
			snap.virtual = p.slow.project(snap.priorityNow, projectedRows, lost, false)
			pending = false
		}
		oldRows := currentShardRows(snap, candidate.shardID)
		subtractRows(projectedRows, oldRows)
		result := allocate(snap, candidate.shardID, projectedRows, candidate.optional)
		if result == nil {
			addRows(projectedRows, oldRows)
			plan.Retries = append(plan.Retries, candidate.shardID)
			continue
		}
		// An unchanged successor retires an abandoned failed migration while
		// preserving the latest QueryVersion fence and the serving layout.
		if candidate.optional && assignmentsEqual(currentSegmentNodes(snap, candidate.shardID), result.assignments) &&
			!snap.GetCollection(result.collectionID).GetShard(candidate.shardID).Stats().HasUnrecoverable {
			addRows(projectedRows, oldRows)
			continue
		}
		snap.acceptRows(candidate.shardID, result.rowsByNode)
		plan.Prepares[candidate.shardID] = result.materialize(snap, candidate.shardID)
		addRows(projectedRows, result.rowsByNode)
		if !candidate.optional && len(p.slow.ramps) > 0 {
			if group, recovery := p.slow.recoveryGroup(snap, candidate.shardID); recovery {
				lost[group] = true
				pending = true
			}
		}
	}
	if len(lost) > 0 {
		for id := range p.slow.ramps {
			if lost[p.slow.members[id]] {
				if p.slow.beforeRecovery == nil {
					p.slow.beforeRecovery = make(map[int64]int64)
				}
				p.slow.beforeRecovery[id] = snap.nodes[id].TargetLogicalSize
			}
		}
	}
	snap.virtual = virtualLoads{}

	sort.Slice(plan.Releases, func(i, j int) bool {
		return shardLess(plan.Releases[i], plan.Releases[j])
	})
	return plan
}

func initialProjectedRows(nodes map[int64]*BalanceNode) map[int64]int64 {
	projected := make(map[int64]int64, len(nodes))
	for nodeID, node := range nodes {
		if node == nil {
			continue
		}
		rows := node.TargetLogicalSize
		if rows < 0 {
			rows = 0
		}
		projected[nodeID] = rows
	}
	return projected
}

func currentShardRows(snap balanceInput, shardID qviews.ShardID) map[int64]int64 {
	if snap == nil {
		return nil
	}
	return snap.CurrentSize(shardID)
}

// subtractRows mutates only the batch-owned prediction. Each shard is processed
// once, and remove comes from the same pinned node versions as the baselines.
// Rejected/failed allocations restore remove before planning the next shard.
func subtractRows(projected, remove map[int64]int64) {
	for node, rows := range remove {
		projected[node] -= rows
	}
}

func addRows(projected, add map[int64]int64) {
	for node, rows := range add {
		projected[node] += rows
	}
}

func assignmentsEqual(current, candidate map[int64]int64) bool {
	if len(current) != len(candidate) {
		return false
	}
	for segmentID, nodeID := range current {
		if candidate[segmentID] != nodeID {
			return false
		}
	}
	return true
}

func sortCandidates(candidates []balanceCandidate) {
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].optional != candidates[j].optional {
			return !candidates[i].optional
		}
		if candidates[i].size != candidates[j].size {
			return candidates[i].size > candidates[j].size
		}
		return shardLess(candidates[i].shardID, candidates[j].shardID)
	})
}

func shardLess(a, b qviews.ShardID) bool {
	if a.ReplicaID != b.ReplicaID {
		return a.ReplicaID < b.ReplicaID
	}
	return a.VChannel < b.VChannel
}

func shardTotalLoad(snap *planningContext, shardID qviews.ShardID) int64 {
	collection := snap.collectionForShard(shardID)
	if collection == nil {
		return 0
	}
	return collection.ShardLoadedSize(shardID.VChannel)
}

func flattenAssignments(view *viewpb.QueryViewOfShard) map[int64]int64 {
	out := make(map[int64]int64)
	for _, qn := range view.GetQueryNode() {
		for _, p := range qn.GetPartitions() {
			for _, segmentID := range p.GetSegmentIds() {
				out[segmentID] = qn.GetNodeId()
			}
		}
	}
	return out
}
