package balancer

import (
	"maps"
	"math"

	"github.com/cespare/xxhash/v2"

	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type allocationResult struct {
	collectionID int64
	shard        *ShardDataView
	entries      []*SegmentDataView
	assignments  map[int64]int64
	rowsByNode   map[int64]int64
}

// allocate produces a complete candidate for shardID against the supplied
// steady-state base rows. It returns nil if the shard cannot be
// allocated (missing DataView, missing replica, or any segment has no
// eligible node).
//
// Segments are processed by LogicalSize descending and SegmentID ascending. A
// shard-local allocationContext tracks partial rows and opened nodes.
//
// This is the Phase 2 "allocation" step; Phase 1 classification and Phase 3
// exact assignment-change emission live in classify.go / policy_impl.go.
func allocate(p *planningContext, shardID qviews.ShardID, baseRows map[int64]int64, optional bool) *allocationResult {
	desired := p.ConfigForShard(shardID)
	shard := p.DataViewForShard(shardID)
	if desired == nil || shard == nil {
		return nil
	}
	collection := p.collectionForShard(shardID)
	entries := shard.SegmentsBySize
	// Published-schema recovery uses every segment of the retained view.
	retained := p.recovery != nil && p.recovery.shardID == shardID
	if !retained && !collection.LoadsAllPartitions() {
		var loaded []*SegmentDataView
		for _, segment := range entries {
			if collection.LoadsPartition(segment.PartitionID) {
				loaded = append(loaded, segment)
			}
		}
		entries = loaded
	}
	replica := collection.Planning().Replica(shardID.ReplicaID)
	previous := replica.Fanout(shardID.VChannel)
	ctx := newAllocationContext(p, shardID, baseRows, entries, previous)
	if ctx.fanout != previous {
		replica.StoreFanout(shardID.VChannel, ctx.fanout)
	}
	if len(entries) > 0 && len(ctx.nodes) == 0 {
		return nil
	}
	// Pin failure facts once for both mandatory and optional placement.
	var original map[int64]int64
	if entry := collection.GetShard(shardID); entry != nil {
		if target := entry.Target(); target != nil {
			original = target.Assignments
		}
		ctx.capacity = newCapacityPlacement(p, shardID, ctx.segments, entry.Stats().FailedResources)
	}
	var parentOriginal map[int64]int64
	if parentVC := shard.SplitSource.GetParentVchannel(); parentVC != "" {
		parentID := qviews.ShardID{ReplicaID: shardID.ReplicaID, VChannel: parentVC}
		if planned := p.plannedAssignments[parentID]; planned != nil {
			parentOriginal = planned
		} else if current := currentSegmentNodes(p, parentID); current != nil {
			parentOriginal = current
		} else if stats := p.GetShardStats(parentID); stats != nil && stats.UpPlacement != nil {
			parentOriginal = stats.UpPlacement.Assignments
		}
	}
	eligible := make(map[int64]bool, len(ctx.nodes))
	for _, node := range ctx.nodes {
		eligible[node] = true
	}
	for _, segment := range entries {
		node, exists := original[segment.SegmentID]
		if !exists || !eligible[node] {
			if parentNode, ok := parentOriginal[segment.SegmentID]; ok {
				node, exists = parentNode, true
			}
		}
		if exists && eligible[node] {
			if !optional && ctx.capacity != nil {
				if blocked, selfFailed, _, _ := ctx.capacity.state(segment.SegmentID, node); blocked && selfFailed {
					continue
				}
			}
			ctx.assign([]*SegmentDataView{segment}, node)
		}
	}
	if len(ctx.assignments) < len(entries) {
		if optional {
			return nil
		}
		gains := make([]float64, len(ctx.nodes))
		vchannelHash := xxhash.Sum64String(shardID.VChannel)
		for _, segment := range entries {
			if _, placed := ctx.assignments[segment.SegmentID]; placed {
				continue
			}
			if ctx.capacity == nil {
				best := 0
				for i, node := range ctx.nodes {
					gains[i], _ = ctx.evaluate([]*SegmentDataView{segment}, node)
					if gains[i] > gains[best] {
						best = i
					}
				}
				node := ctx.mustDestination(segment, gains, best, desired.CollectionID, shardID.ReplicaID, vchannelHash)
				ctx.assign([]*SegmentDataView{segment}, node)
				continue
			}
			best, bestGain := ctx.nodes[0], -math.MaxFloat64
			var bestFailure qviews.QueryViewVersion
			bestBlocked, selected := false, false
			bestRisk := 0.0
			for _, node := range ctx.nodes {
				gain, _ := ctx.evaluate([]*SegmentDataView{segment}, node)
				blocked, selfFailed, risk, failure := ctx.capacity.state(segment.SegmentID, node)
				if !selfFailed && ctx.reusable[segment.SegmentID][node] {
					blocked, risk = false, 0
				}
				better := !selected || (bestBlocked && !blocked)
				if selected && blocked == bestBlocked {
					if blocked && failure != bestFailure {
						// No feasible alternative: keep probing fairly under the existing
						// preparation backoff, without dropping the old serving view.
						better = bestFailure.GT(failure)
					} else {
						better = risk < bestRisk-scoreEpsilon || (math.Abs(risk-bestRisk) <= scoreEpsilon && gain > bestGain+scoreEpsilon)
					}
				}
				if better {
					best, bestGain, bestRisk, bestFailure, bestBlocked, selected = node, gain, risk, failure, blocked, true
				}
			}
			ctx.assign([]*SegmentDataView{segment}, best)
		}
	}
	if optional && ctx.config.OptimizationEnabled && !p.deferOptimization {
		before := ctx.score()
		baseline := maps.Clone(ctx.assignments)
		ctx.optimize(entries)
		after := ctx.score()
		if after.global > before.global+scoreEpsilon || before.energy(ctx.config)-after.energy(ctx.config)-ctx.migrationCost(baseline) <= ctx.config.MinScoreGain {
			clear(ctx.assignments)
			clear(ctx.rows)
			clear(ctx.sharedRows)
			clear(ctx.counts)
			ctx.opened = 0
			for i, segment := range entries {
				ctx.assign(entries[i:i+1], baseline[segment.SegmentID])
			}
		}
	}
	physRows := ctx.rows
	if len(ctx.sharedRows) > 0 {
		physRows = make(map[int64]int64, len(ctx.rows))
		for node, count := range ctx.rows {
			if net := count - ctx.sharedRows[node]; net > 0 {
				physRows[node] = net
			}
		}
	}
	return &allocationResult{collectionID: desired.CollectionID, shard: shard, entries: entries, assignments: ctx.assignments, rowsByNode: physRows}
}

func (ctx *allocationContext) marginalPhysicalSize(segment *SegmentDataView, node int64) int64 {
	if segment == nil || ctx.sharedOnNode[segment.SegmentID][node] {
		return 0
	}
	return segment.LogicalSize
}

// Keep the band anchored at the true maximum even if a lower gain wins a tie.
func (ctx *allocationContext) mustDestination(segment *SegmentDataView, gains []float64, maxIndex int, collectionID, replicaID int64, vchannelHash uint64) int64 {
	best := ctx.nodes[maxIndex]
	for i, node := range ctx.nodes {
		if i == maxIndex || gains[maxIndex]-gains[i] > scoreEpsilon {
			continue
		}
		if ctx.config.ResourceGroupWeight > 0 {
			marginal := ctx.marginalPhysicalSize(segment, node)
			bestMarginal := ctx.marginalPhysicalSize(segment, best)
			load := ctx.base[node] + ctx.rows[node] - ctx.sharedRows[node] + marginal
			bestLoad := ctx.base[best] + ctx.rows[best] - ctx.sharedRows[best] + bestMarginal
			if load != bestLoad {
				if load < bestLoad {
					best = node
				}
				continue
			}
			if marginal != bestMarginal {
				if marginal < bestMarginal {
					best = node
				}
				continue
			}
		} else if segment != nil && ctx.sharedOnNode[segment.SegmentID][node] != ctx.sharedOnNode[segment.SegmentID][best] {
			if ctx.sharedOnNode[segment.SegmentID][node] {
				best = node
			}
			continue
		}
		tie := allocTie(collectionID, replicaID, vchannelHash, node)
		bestTie := allocTie(collectionID, replicaID, vchannelHash, best)
		if tie < bestTie || (tie == bestTie && node < best) {
			best = node
		}
	}
	return best
}

// Mix the VChannel into the node key before applying layoutTie's SplitMix64 mixer.
func allocTie(collectionID, replicaID int64, vchannelHash uint64, node int64) uint64 {
	return layoutTie(collectionID, replicaID, node^int64(vchannelHash))
}

// materialize is called only for submitted candidates. The sorted slice
// shares immutable segment metadata; no native DataView protobuf is needed.
func (r *allocationResult) materialize(p *planningContext, shardID qviews.ShardID) *qviews.QueryViewAtCoordBuilder {
	assignments := make(map[int64]map[int64][]int64)
	rows := make(map[int64]int64, len(r.entries))
	manifests := make(map[int64]int64, len(r.entries))
	for _, segment := range r.entries {
		node := r.assignments[segment.SegmentID]
		if assignments[node] == nil {
			assignments[node] = make(map[int64][]int64)
		}
		assignments[node][segment.PartitionID] = append(assignments[node][segment.PartitionID], segment.SegmentID)
		manifests[segment.SegmentID] = segment.ManifestVersion
		if !segment.MissingRowCount {
			rows[segment.SegmentID] = segment.RowNum
		}
	}
	stats := make(map[int64]int64, len(r.shard.Partitions))
	for _, partition := range r.shard.Partitions {
		stats[partition.PartitionID] = partition.PartitionStatsVersion
	}
	dataVersion, _ := p.DataVersionForCollection(r.collectionID)
	return qviews.NewQueryViewAtCoordBuilderFromMetadata(shardID, qviews.QueryViewBuilderMetadata{
		CollectionID: r.collectionID, DataVersion: dataVersion,
		MinimumHandoffDataVersion:   p.MinimumHandoffDataVersionForCollection(r.collectionID),
		RequiredStreamingVersion:    r.shard.RequiredStreamingVersion,
		SchemaVersion:               p.SchemaVersion(r.collectionID),
		SplitSource:                 r.shard.SplitSource,
		TransformStartAfterTimetick: r.shard.TransformStartAfterTimetick(),
		SegmentRowCounts:            rows,
		SegmentManifestVersions:     manifests, PartitionStatsVersions: stats,
	}).SetAssignments(assignments).SetLoadInfoVersion(p.ConfigVersion(r.collectionID)).
		SetPreparationPriority(p.preparationPriority(shardID))
}

// currentSegmentNodes returns the selected intended placement, preferring a
// valid Preparing target over the serving Up view. The result is immutable.
func currentSegmentNodes(snap balanceInput, shardID qviews.ShardID) map[int64]int64 {
	if shard := snap.ShardEntry(shardID); shard != nil && shard.Target() != nil {
		return shard.Target().Assignments
	}
	return nil
}

// findReplica returns the ReplicaAssignment whose ReplicaID matches.
func findReplica(cfg *loadmgr.LoadConfig, replicaID int64) *loadmgr.ReplicaAssignment {
	for _, r := range cfg.Replicas {
		if r.ReplicaID == replicaID {
			return r
		}
	}
	return nil
}

// syntheticDataView constructs the minimal DataViewOfCollection the builder
// needs from the native shard snapshot. Only collection identity, data version, handoff bound, and
// the target shard are populated — the builder does not look at other shards.
// The native structure is decoupled from the viewpb wire format, so the shard
// is re-materialized as proto here at the builder boundary, retaining the
// runtime transform frontier and the exact segment materialization metadata.
func syntheticDataView(
	data *CollectionDataView,
	shard *ShardDataView,
) *viewpb.DataViewOfCollection {
	return &viewpb.DataViewOfCollection{
		CollectionId:              data.CollectionID,
		DataVersion:               data.DataVersion.IntoProto(),
		MinimumHandoffDataVersion: qviews.EffectiveHandoffMinimum(data.DataVersion, data.MinimumHandoffDataVersion).IntoProto(),
		Shards:                    []*viewpb.DataViewOfShard{shardDataViewToProto(shard)},
	}
}

// shardDataViewToProto converts a native shard snapshot back to the viewpb
// wire form, including the coverage and materialization metadata consumed by
// QueryViewAtCoordBuilder.
func shardDataViewToProto(shard *ShardDataView) *viewpb.DataViewOfShard {
	if shard == nil {
		return nil
	}
	protoShard := &viewpb.DataViewOfShard{
		Vchannel:                             shard.VChannel,
		RequiredStreamingVersion:             shard.RequiredStreamingVersion,
		SplitSource:                          shard.SplitSource,
		GrowingTransformStartAfterTimetick:   shard.GrowingTransformStartAfterTimetick,
		CompactedTransformStartAfterTimetick: shard.CompactedTransformStartAfterTimetick,
		Partitions:                           make([]*viewpb.DataViewOfPartition, 0, len(shard.Partitions)),
	}
	for _, partition := range shard.Partitions {
		protoPartition := &viewpb.DataViewOfPartition{
			PartitionStatsVersion: partition.PartitionStatsVersion,
			PartitionId:           partition.PartitionID,
			SegmentIds:            make([]int64, 0, len(partition.Segments)),
		}
		for _, segment := range partition.Segments {
			protoPartition.SegmentIds = append(protoPartition.SegmentIds, segment.SegmentID)
			protoPartition.SegmentManifestVersions = append(protoPartition.SegmentManifestVersions, segment.ManifestVersion)
			protoPartition.SegmentTransformStartAfterTimeticks = append(protoPartition.SegmentTransformStartAfterTimeticks, segment.TransformStartAfterTimetick)
		}
		protoShard.Partitions = append(protoShard.Partitions, protoPartition)
	}
	return protoShard
}
