package balancer

import (
	"slices"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// actionKind is the Phase 1 classification for a dirty shard.
// It decides whether the Policy should produce a Prepare / Release / no-op
// and whether the decision is mandatory or a steady-state optimization.
type actionKind int

const (
	// actionNone: nothing to do for this shard in this batch.
	actionNone actionKind = iota

	// actionRelease drains a removed replica of a loaded collection.
	actionRelease

	// actionMust: a new view must be generated (e.g., initial load,
	// data version changed, node unavailable, load info changed).
	// The Policy unconditionally adds the candidate to the plan.
	actionMust

	// actionMayOptimize: the current placement is valid; the Policy may
	// emit a migration when a changed candidate passes the net-gain and
	// non-worsening RG-load checks.
	actionMayOptimize
)

// classifyShard inspects the snapshot and returns the action kind for shardID.
//
// The decision rules, in order:
//
//  1. Replica removed + remaining desired placement serving → Release
//  2. Desired replica has targets + no Up view        → Must unless Preparing exists
//  3. Already has a Preparing view        → None (avoid stacking)
//  4. Current DataVersion < DataView DV   → Must (data changed)
//  5. Current view references an unavailable node → Must (node lost)
//  6. LoadInfoVersion differs            → Must
//  7. Otherwise                           → MayOptimize
func classifyShard(snap *planningContext, shardID qviews.ShardID) actionKind {
	desired := snap.ConfigForShard(shardID)
	stats := snap.GetShardStats(shardID)
	// Full collection release is handled by DDL. Here we only drain a removed replica.
	if desired == nil {
		// Registry presence also covers SN-only Down/Unrecoverable views,
		// whose stats contain neither an Up version nor QN placements.
		if collection := snap.collectionForShard(shardID); stats != nil && collection != nil && collection.CanRetireReplicas(snap) {
			return actionRelease
		}
		return actionNone
	}
	if target, managed := snap.TargetNodes(shardID); managed && len(target) == 0 {
		// Topology changes will revisit this desired replica when it has a target.
		return actionNone
	}
	// A removed source remains a published read obligation until explicit release.
	coll := snap.GetCollection(desired.CollectionID)
	if stats != nil && stats.PublishedSchema != nil && coll.DataView() != nil && coll.DataView().Shard(shardID.VChannel) == nil {
		return actionNone
	}
	hasUpView := stats != nil && stats.UpVersion != nil
	hasPreparing := stats != nil && stats.PreparingVersion != nil
	// Supersede an in-flight view after DataView certifies a newer schema. This
	// check must precede the normal "wait for Preparing" rule.
	latestSchema := snap.SchemaVersion(desired.CollectionID)
	if hasPreparing && stats.PreparingSchemaVersion < latestSchema {
		return actionMust
	}
	if !hasPreparing && hasUpView && stats.UpSchemaVersion < latestSchema {
		return actionMust
	}
	if hasPreparing {
		if entry := snap.ShardEntry(shardID); entry != nil {
			for _, node := range entry.PreparingNodes() {
				if !eligibleShardNode(snap, desired, shardID, node) {
					return actionMust
				}
			}
		}
	}

	// 2. Desired present but no Up view → must create.
	if !hasUpView {
		if hasPreparing {
			return actionNone
		}
		return actionMust
	}

	// 3. Already have a Preparing view? Skip this cycle even if a newer
	// DataVersion or load config has arrived. The next reconcile after the
	// in-flight view reaches Up will pick up the latest snapshot.
	if hasPreparing {
		return actionNone
	}

	// 4. DataVersion advanced?
	if dataViewVersionAdvanced(snap, desired, stats) {
		return actionMust
	}

	// 5. Any node in the current Up view is unavailable?
	if hasUnavailableNode(stats, snap.NodesMap()) {
		return actionMust
	}

	// 6. LoadInfo differs between desired and current?
	if loadInfoDiffer(snap, desired, stats) {
		return actionMust
	}
	if target, managed := snap.TargetNodes(shardID); managed {
		if entry := snap.ShardEntry(shardID); entry != nil {
			for _, node := range entry.UpNodes() {
				if _, found := slices.BinarySearch(target, node); !found {
					return actionMust
				}
			}
		}
	}

	// 7. Steady-state — candidate for balance optimization.
	if shard := snap.DataViewForShard(shardID); shard != nil {
		if parentVC := shard.SplitSource.GetParentVchannel(); parentVC != "" &&
			coll.GetShard(qviews.ShardID{ReplicaID: shardID.ReplicaID, VChannel: parentVC}) != nil {
			return actionNone
		}
	}
	return actionMayOptimize
}

func eligibleShardNode(snap balanceInput, cfg *loadmgr.LoadConfig, id qviews.ShardID, node int64) bool {
	n := snap.NodesMap()[node]
	r := findReplica(cfg, id.ReplicaID)
	return n != nil && n.Alive && !n.Stopping && r != nil && n.ResourceGroup == r.ResourceGroup
}

func healthyUp(snap balanceInput, id qviews.ShardID) bool {
	stats := snap.GetShardStats(id)
	if stats == nil || stats.UpVersion == nil {
		return false
	}
	entry := snap.ShardEntry(id)
	if entry != nil {
		for _, node := range entry.UpNodes() {
			n := snap.GetNode(node)
			// Stopping forbids new placement, but an existing Up view can
			// still serve until its replacement is ready or a node fails.
			if n == nil || !n.Info().Alive {
				return false
			}
		}
	}
	return true
}

// dataViewVersionAdvanced returns true if the shard's current Up view was
// built on an older DataVersion than the collection's current DataView.
// Returns false when the snapshot has no DataVersion for the collection
// (DataView Manager hasn't reported one yet); the next reconcile cycle will
// pick up the change.
func dataViewVersionAdvanced(snap balanceInput, desired *loadmgr.LoadConfig, stats *coordview.ShardStats) bool {
	if stats.UpVersion == nil {
		return false
	}
	latest, ok := snap.DataVersionForCollection(desired.CollectionID)
	if !ok {
		return false
	}
	return latest.GT(stats.UpVersion.DataVersion)
}

// hasUnavailableNode returns true if any node in the Up view is missing
// from the snapshot's Nodes map or marked not-alive / stopping.
func hasUnavailableNode(stats *coordview.ShardStats, nodes map[int64]*BalanceNode) bool {
	for _, segment := range stats.Segments {
		for nodeID, state := range segment.Nodes {
			if state != coordview.SegmentStateUp {
				continue
			}
			n, ok := nodes[nodeID]
			if !ok {
				return true
			}
			if !n.Alive || n.Stopping {
				return true
			}
		}
	}
	return false
}

func loadInfoDiffer(snap balanceInput, desired *loadmgr.LoadConfig, stats *coordview.ShardStats) bool {
	if stats == nil {
		return true
	}
	if stats.UpLoadInfoVersion == 0 {
		return true
	}
	loadInfoVersion := snap.ConfigVersion(desired.CollectionID)
	if loadInfoVersion == 0 {
		return true
	}
	return stats.UpLoadInfoVersion != loadInfoVersion
}
