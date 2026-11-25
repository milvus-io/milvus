package balancer

import (
	"maps"
	"math"

	"github.com/cespare/xxhash/v2"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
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
	// Pin failure facts once per mandatory shard, not per segment/candidate.
	// Normal placement and optional optimization need no failure allocations.
	var original map[int64]int64
	var failures map[int64]map[coordview.ResourceKey]qviews.QueryViewVersion
	var failureKey coordview.ResourceKey
	if entry := collection.GetShard(shardID); entry != nil {
		if target := entry.Target(); target != nil {
			original = target.Assignments
		}
		if !optional {
			failures = entry.Stats().FailedResources
		}
	}
	if len(failures) > 0 {
		failureKey.DataVersion, _ = p.DataVersionForCollection(desired.CollectionID)
		failureKey.LoadInfoVersion = p.ConfigVersion(desired.CollectionID)
	}
	eligible := make(map[int64]bool, len(ctx.nodes))
	for _, node := range ctx.nodes {
		eligible[node] = true
	}
	for _, segment := range entries {
		if node, exists := original[segment.SegmentID]; exists && eligible[node] {
			if len(failures) > 0 {
				failureKey.PartitionID, failureKey.SegmentID = segment.PartitionID, segment.SegmentID
				if _, failed := failures[node][failureKey]; failed {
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
			if len(failures) == 0 {
				best := 0
				for i, node := range ctx.nodes {
					gains[i], _ = ctx.evaluate([]*SegmentDataView{segment}, node)
					if gains[i] > gains[best] {
						best = i
					}
				}
				node := ctx.mustDestination(gains, best, desired.CollectionID, shardID.ReplicaID, vchannelHash)
				ctx.assign([]*SegmentDataView{segment}, node)
				continue
			}
			best, bestGain := ctx.nodes[0], -math.MaxFloat64
			var bestFailure qviews.QueryViewVersion
			var bestFailed bool
			selected := false
			failureKey.PartitionID, failureKey.SegmentID = segment.PartitionID, segment.SegmentID
			for _, node := range ctx.nodes {
				gain, _ := ctx.evaluate([]*SegmentDataView{segment}, node)
				failure, failed := failures[node][failureKey]
				// Try unfailed nodes first. If every node rejected the requirement,
				// retry the least recently failed placement instead of starving peers.
				betterFailure := bestFailed && (!failed || bestFailure.GT(failure))
				sameFailure := failed == bestFailed && (!failed || failure == bestFailure)
				if !selected || betterFailure || (sameFailure && gain > bestGain+scoreEpsilon) {
					best, bestGain = node, gain
					bestFailure, bestFailed, selected = failure, failed, true
				}
			}
			ctx.assign([]*SegmentDataView{segment}, best)
		}
	}
	if optional {
		before := ctx.score()
		baseline := maps.Clone(ctx.assignments)
		ctx.optimize(entries)
		after := ctx.score()
		if after.global > before.global+scoreEpsilon || before.energy(ctx.config)-after.energy(ctx.config)-ctx.migrationCost(baseline) <= ctx.config.MinScoreGain {
			ctx.assignments = baseline
			clear(ctx.rows)
			clear(ctx.counts)
			ctx.opened = 0
			for _, segment := range entries {
				node := baseline[segment.SegmentID]
				ctx.rows[node] += segment.LogicalSize
				if ctx.counts[node] == 0 {
					ctx.opened++
				}
				ctx.counts[node]++
			}
		}
	}
	return &allocationResult{collectionID: desired.CollectionID, shard: shard, entries: entries, assignments: ctx.assignments, rowsByNode: ctx.rows}
}

// Keep the band anchored at the true maximum even if a lower gain wins a tie.
func (ctx *allocationContext) mustDestination(gains []float64, maxIndex int, collectionID, replicaID int64, vchannelHash uint64) int64 {
	best := ctx.nodes[maxIndex]
	for i, node := range ctx.nodes {
		if i == maxIndex || gains[maxIndex]-gains[i] > scoreEpsilon {
			continue
		}
		if ctx.config.ResourceGroupWeight > 0 {
			load, bestLoad := ctx.base[node]+ctx.rows[node], ctx.base[best]+ctx.rows[best]
			if load != bestLoad {
				if load < bestLoad {
					best = node
				}
				continue
			}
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
