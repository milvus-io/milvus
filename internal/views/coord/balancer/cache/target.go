package cache

import (
	"encoding/binary"
	"maps"
	"slices"

	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// TargetSegment records one segment's selected target QueryNode and physical size contribution.
type TargetSegment struct {
	Node int64
	Size int64
}

type targetContribution struct{ rows int64 }

type (
	targetLoad   struct{ rows int64 }
	demandBucket struct{ replicas, rows int64 }

	shardSegContribution struct {
		vchannel string
		size     int64
	}

	targetSegGroup struct {
		first shardSegContribution
		extra []shardSegContribution
	}
)

func (g targetSegGroup) overlap() int64 {
	if len(g.extra) == 0 {
		return 0
	}
	total := g.first.size
	maxSize := g.first.size
	for _, item := range g.extra {
		total += item.size
		if item.size > maxSize {
			maxSize = item.size
		}
	}
	return total - maxSize
}

func (g targetSegGroup) withUpsert(vchannel string, size int64) targetSegGroup {
	if g.first.vchannel == "" || g.first.vchannel == vchannel {
		g.first = shardSegContribution{vchannel: vchannel, size: size}
		return g
	}
	extra := make([]shardSegContribution, len(g.extra), len(g.extra)+1)
	copy(extra, g.extra)
	for i := range extra {
		if extra[i].vchannel == vchannel {
			extra[i].size = size
			g.extra = extra
			return g
		}
	}
	g.extra = append(extra, shardSegContribution{vchannel: vchannel, size: size})
	return g
}

func (g targetSegGroup) without(vchannel string) (targetSegGroup, bool) {
	if g.first.vchannel == vchannel {
		if n := len(g.extra); n > 0 {
			g.first = g.extra[n-1]
			if n == 1 {
				g.extra = nil
			} else {
				g.extra = slices.Clone(g.extra[:n-1])
			}
			return g, false
		}
		return targetSegGroup{}, true
	}
	for i := range g.extra {
		if g.extra[i].vchannel == vchannel {
			if len(g.extra) == 1 {
				g.extra = nil
				return g, false
			}
			extra := make([]shardSegContribution, len(g.extra)-1)
			copy(extra, g.extra[:i])
			copy(extra[i:], g.extra[i+1:])
			g.extra = extra
			return g, false
		}
	}
	return g, g.first.vchannel == ""
}

func targetSegKey(replica, segment, node int64) [24]byte {
	var key [24]byte
	binary.BigEndian.PutUint64(key[:8], uint64(replica))
	binary.BigEndian.PutUint64(key[8:16], uint64(segment))
	binary.BigEndian.PutUint64(key[16:], uint64(node))
	return key
}

func (n *NodeEntry) TargetSize() int64 { return n.info.TargetLogicalSize }
func (n *NodeEntry) TargetContribution(id qviews.ShardID) int64 {
	v, _ := n.targets.getShard(id)
	return v.rows
}
func (s *ShardEntry) Target() *coordview.ViewPlacement { return s.target }
func (c *CollectionEntry) ReplicaSize(replica, node int64) int64 {
	key := replicaNodeKey(replica, node)
	v, _ := c.targetLoads.get(key[:])
	return v.rows
}

// Demand visits replica-count buckets, not collection or segment membership.
func (r *ResourceGroupEntry) Demand(nodes int) int64 {
	var rows int64
	r.demand.each(func(b demandBucket) bool {
		rows += b.rows * min(b.replicas, int64(nodes))
		return true
	})
	return rows
}

func replicaNodeKey(replica, node int64) [16]byte {
	var key [16]byte
	binary.BigEndian.PutUint64(key[:8], uint64(replica))
	binary.BigEndian.PutUint64(key[8:], uint64(node))
	return key
}

func demandGroups(c *CollectionEntry) (map[string]int64, int64) {
	groups := make(map[string]int64)
	var rows int64
	if c.config != nil && c.data != nil {
		for _, replica := range c.config.Replicas {
			groups[replica.ResourceGroup]++
		}
		rows = c.LoadedSize()
	}
	return groups, rows
}

func (c *Cache) replaceDemand(old, next *CollectionEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, entry := range []*CollectionEntry{old, next} {
		groups, rows := demandGroups(entry)
		if i == 0 {
			rows = -rows
		}
		for name, replicas := range groups {
			group := c.groupLocked(name)
			key := idKey(replicas)
			bucket, _ := group.demand.get(key[:])
			bucket.replicas = replicas
			bucket.rows += rows
			if bucket.rows == 0 {
				group.demand = group.demand.remove(key[:])
			} else {
				group.demand = group.demand.set(key[:], bucket)
			}
			c.storeGroupLocked(name, group)
		}
	}
}

// PublishReplicaActivity publishes only the retained layout's active selector,
// never speculative segment assignments. It is a no-op for an unchanged layout.
func (c *Cache) PublishReplicaActivity(planned *CollectionEntry, active map[int64]bool) bool {
	slot := c.lockCollection(planned.id)
	defer c.finishCollection(planned.id, slot)
	next := *slot.value.Load()
	// An older Plan can finish after a release or replica replacement.
	if !planned.SameLoad(&next) {
		return false
	}
	// Even the first fully active layout has an empty suspended set.
	if c.promotions != nil {
		c.promotions.PublishPlacement(next.id, next.configVersion, active)
	}
	var suspended immutableIndex[bool]
	for replica, enabled := range active {
		if !enabled {
			key := idKey(replica)
			suspended = suspended.set(key[:], true)
		}
	}
	changed := suspended.len() != next.suspended.len()
	for replica, enabled := range active {
		key := idKey(replica)
		old, _ := next.suspended.get(key[:])
		changed = changed || old == enabled
	}
	if !changed {
		return false
	}
	next.suspended = suspended
	c.refreshTargets(&next, slot.rows)
	slot.value.Store(&next)
	return true
}

func (c *Cache) selectTarget(entry *CollectionEntry, id qviews.ShardID, stats *coordview.ShardStats, fallback, rows map[int64]int64, segs map[int64]TargetSegment) *coordview.ViewPlacement {
	if stats == nil || entry.config == nil {
		return nil
	}
	key := idKey(id.ReplicaID)
	if suspended, _ := entry.suspended.get(key[:]); suspended {
		return nil
	}
	group, found := "", false
	for _, r := range entry.config.Replicas {
		if r.ReplicaID == id.ReplicaID {
			group, found = r.ResourceGroup, true
			break
		}
	}
	if !found {
		return nil
	}
	eligible := func(node int64) bool {
		n := c.GetNode(node)
		return n != nil && n.info.Alive && !n.info.Stopping && n.info.ResourceGroup == group
	}
	target := stats.PreparingPlacement
	if target != nil {
		for _, node := range stats.PreparingNodes {
			if !eligible(node) {
				target = nil
				break
			}
		}
	}
	if target == nil {
		target = stats.UpPlacement
	}
	if target == nil {
		return nil
	}
	for partition, byNode := range target.PartitionSizes {
		if !entry.LoadsPartition(partition) {
			continue
		}
		for node, count := range byNode {
			rows[node] += count
		}
	}
	for _, segment := range target.LostStats {
		node := target.Assignments[segment]
		if entry.LoadsPartition(stats.Segments[segment].PartitionID) && eligible(node) {
			rows[node] += fallback[segment]
		}
	}
	for node := range rows {
		if !eligible(node) {
			delete(rows, node)
		}
	}
	populateTargetSegments(entry, stats, target, fallback, rows, segs)
	return target
}

func lookupTargetSegment(entry *CollectionEntry, stats *coordview.ShardStats, segID int64) (int64, int64, bool) {
	if seg := stats.Segments[segID]; seg != nil && !seg.LostStats {
		return seg.PartitionID, seg.LogicalSize, true
	}
	if entry.data != nil {
		if seg, ok := entry.data.Segment(segID); ok {
			return seg.PartitionID, seg.LogicalSize, true
		}
	}
	return 0, 0, false
}

func populateTargetSegments(entry *CollectionEntry, stats *coordview.ShardStats, target *coordview.ViewPlacement, fallback, rows map[int64]int64, segs map[int64]TargetSegment) {
	if segs == nil || len(target.Assignments) == 0 || len(rows) == 0 {
		return
	}
	var lost map[int64]struct{}
	for _, segID := range target.LostStats {
		if lost == nil {
			lost = make(map[int64]struct{}, len(target.LostStats))
		}
		lost[segID] = struct{}{}
		node := target.Assignments[segID]
		if _, ok := rows[node]; !ok {
			continue
		}
		segStats := stats.Segments[segID]
		if segStats == nil || !entry.LoadsPartition(segStats.PartitionID) {
			continue
		}
		if sz := fallback[segID]; sz > 0 {
			segs[segID] = TargetSegment{Node: node, Size: sz}
		}
	}
	type partNode struct{ part, node int64 }
	var sumByPN map[partNode]int64
	for segID, node := range target.Assignments {
		if _, isLost := lost[segID]; isLost {
			continue
		}
		if _, ok := rows[node]; !ok {
			continue
		}
		partID, sz, ok := lookupTargetSegment(entry, stats, segID)
		if !ok || !entry.LoadsPartition(partID) {
			continue
		}
		if sz > 0 && target.PartitionSizes[partID][node] > 0 {
			segs[segID] = TargetSegment{Node: node, Size: sz}
			if sumByPN == nil {
				sumByPN = make(map[partNode]int64)
			}
			sumByPN[partNode{partID, node}] += sz
		}
	}
	for pn, total := range sumByPN {
		budget := target.PartitionSizes[pn.part][pn.node]
		if total <= budget {
			continue
		}
		var ids []int64
		for segID, ts := range segs {
			if _, isLost := lost[segID]; isLost || ts.Node != pn.node {
				continue
			}
			if partID, _, ok := lookupTargetSegment(entry, stats, segID); ok && partID == pn.part {
				ids = append(ids, segID)
			}
		}
		slices.Sort(ids)
		rem := max(int64(0), budget)
		for _, segID := range ids {
			ts := segs[segID]
			capped := min(ts.Size, rem)
			rem -= capped
			if capped <= 0 {
				delete(segs, segID)
			} else {
				segs[segID] = TargetSegment{Node: ts.Node, Size: capped}
			}
		}
	}
}

func (c *Cache) refreshTargets(entry *CollectionEntry, fallback map[int64]int64) {
	// Scratch belongs only to this publication. Changed shards receive their own
	// map; unchanged shards retain their immutable object and index path.
	rows := make(map[int64]int64)
	entry.currentUps = 0
	entry.shards.each(func(old *ShardEntry) bool {
		if entry.currentUp(old.id, old.stats) {
			entry.currentUps++
		}
		clear(rows)
		c.refreshShardTarget(entry, old, fallback, rows)
		return true
	})
}

func (c *Cache) refreshShardTarget(entry *CollectionEntry, old *ShardEntry, fallback, rows map[int64]int64) bool {
	segs := make(map[int64]TargetSegment)
	target := c.selectTarget(entry, old.id, old.stats, fallback, rows, segs)
	if target == old.target && maps.Equal(rows, old.targetRows) && maps.Equal(segs, old.targetSegments) {
		return false
	}
	next := *old
	if len(segs) == 0 {
		segs = nil
	}
	next.target, next.targetRows, next.targetSegments = target, maps.Clone(rows), segs
	c.replaceTargetRows(entry, old.id, old.targetRows, next.targetRows, old.targetSegments, next.targetSegments)
	entry.shards = entry.shards.set(shardKey(old.id), &next)
	return true
}

func (c *Cache) replaceTarget(entry *CollectionEntry, id qviews.ShardID, old, next *ShardEntry, fallback map[int64]int64) {
	var previous, rows map[int64]int64
	var oldSegs, newSegs map[int64]TargetSegment
	if old != nil {
		previous = old.targetRows
		oldSegs = old.targetSegments
	}
	if next != nil {
		rows = make(map[int64]int64)
		newSegs = make(map[int64]TargetSegment)
		next.target = c.selectTarget(entry, id, next.stats, fallback, rows, newSegs)
		if maps.Equal(previous, rows) {
			rows = previous
		}
		if len(newSegs) == 0 {
			newSegs = nil
		} else if maps.Equal(oldSegs, newSegs) {
			newSegs = oldSegs
		}
		next.targetRows = rows
		next.targetSegments = newSegs
	}
	c.replaceTargetRows(entry, id, previous, rows, oldSegs, newSegs)
}

func (c *Cache) replaceTargetRows(entry *CollectionEntry, id qviews.ShardID, previous, rows map[int64]int64, oldSegs, newSegs map[int64]TargetSegment) {
	var overlapDelta map[int64]int64
	addOverlapDelta := func(node, delta int64) {
		if delta == 0 {
			return
		}
		if overlapDelta == nil {
			overlapDelta = make(map[int64]int64)
		}
		overlapDelta[node] += delta
	}
	for segID, oldTS := range oldSegs {
		if newTS, ok := newSegs[segID]; ok && newTS == oldTS {
			continue
		}
		key := targetSegKey(id.ReplicaID, segID, oldTS.Node)
		group, ok := entry.targetSegs.get(key[:])
		if !ok {
			continue
		}
		before := group.overlap()
		updated, empty := group.without(id.VChannel)
		if empty {
			entry.targetSegs = entry.targetSegs.remove(key[:])
			addOverlapDelta(oldTS.Node, -before)
		} else {
			entry.targetSegs = entry.targetSegs.set(key[:], updated)
			addOverlapDelta(oldTS.Node, updated.overlap()-before)
		}
	}
	for segID, newTS := range newSegs {
		if oldTS, ok := oldSegs[segID]; ok && oldTS == newTS {
			continue
		}
		key := targetSegKey(id.ReplicaID, segID, newTS.Node)
		group, _ := entry.targetSegs.get(key[:])
		before := group.overlap()
		updated := group.withUpsert(id.VChannel, newTS.Size)
		entry.targetSegs = entry.targetSegs.set(key[:], updated)
		addOverlapDelta(newTS.Node, updated.overlap()-before)
	}
	for node, count := range previous {
		if _, exists := rows[node]; !exists {
			c.replaceTargetContribution(entry, id, node, count, 0, overlapDelta[node])
			delete(overlapDelta, node)
		}
	}
	for node, count := range rows {
		c.replaceTargetContribution(entry, id, node, previous[node], count, overlapDelta[node])
		delete(overlapDelta, node)
	}
	for node, oDelta := range overlapDelta {
		c.replaceTargetContribution(entry, id, node, 0, 0, oDelta)
	}
}

func (c *Cache) replaceTargetContribution(entry *CollectionEntry, id qviews.ShardID, node, previous, rows, overlapDelta int64) {
	if previous == rows && overlapDelta == 0 {
		return
	}
	slot := c.lockNode(node)
	n := *slot.value.Load()
	oldContribution := n.TargetContribution(id)
	n.info.TargetLogicalSize += rows - oldContribution - overlapDelta
	if rows == 0 {
		n.targets = n.targets.remove(shardKey(id))
	} else {
		n.targets = n.targets.set(shardKey(id), targetContribution{rows: rows})
	}
	slot.value.Store(&n)
	c.finishNode(node, slot)
	key := replicaNodeKey(id.ReplicaID, node)
	load, _ := entry.targetLoads.get(key[:])
	load.rows += rows - previous - overlapDelta
	if load.rows == 0 {
		entry.targetLoads = entry.targetLoads.remove(key[:])
	} else {
		entry.targetLoads = entry.targetLoads.set(key[:], load)
	}
}

// TargetSize shares this immutable shard publication's selected contribution.
func (s *ShardEntry) TargetSize() map[int64]int64 { return s.targetRows }

// TargetSegments shares this immutable shard publication's per-segment target placement.
func (s *ShardEntry) TargetSegments() map[int64]TargetSegment { return s.targetSegments }
