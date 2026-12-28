package balancer

import (
	"time"

	balancercache "github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/coordview"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/coord/resourcewatermark"
	"github.com/milvus-io/milvus/internal/views/coord/viewfeedback"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// balanceInput is the object-local input consumed by allocation helpers.
// It exposes no mutable manager state or globally materialized snapshot.
type balanceInput interface {
	GetNode(int64) *balancercache.NodeEntry
	ConfigForShard(qviews.ShardID) *loadmgr.LoadConfig
	DataViewForShard(qviews.ShardID) *ShardDataView
	DataVersionForCollection(int64) (qviews.DataVersion, bool)
	GetShardStats(qviews.ShardID) *coordview.ShardStats
	ConfigVersion(int64) uint64
	SchemaVersion(int64) int32
	GetBalanceConfig() *BalanceConfig
	NodesMap() map[int64]*BalanceNode
	CandidateNodes(string) []int64
	CurrentSize(qviews.ShardID) map[int64]int64
	// TargetNodes returns a sorted, immutable target, including empty suspended targets.
	TargetNodes(qviews.ShardID) ([]int64, bool)
	ShardEntry(qviews.ShardID) *balancercache.ShardEntry
}

type planningContext struct {
	deferOptimization   bool // Target loads are still converging after a topology change.
	changedLayouts      []int64
	boundedBatch        bool // Controller routes layout-discovered siblings through the same priority queue.
	resourceWatermarks  resourcewatermark.Reader
	resourceSamples     map[int64]resourcewatermark.Sample
	feedback            ViewFeedbackReader
	preparationFeedback *viewfeedback.PlanningSnapshot
	priorityNow         time.Time
	recovery            *publishedRecoveryBase
	balancercache.Reader
	schemaVersions     map[int64]int32
	collections        map[int64]*balancercache.CollectionEntry
	nodeEntries        map[int64]*balancercache.NodeEntry
	nodes              map[int64]*BalanceNode
	groups             map[string][]int64
	groupEntries       map[string]*balancercache.ResourceGroupEntry
	config             *BalanceConfig
	targets            map[int64][]int64
	replicaDelta       map[int64]map[int64]int64
	plannedAssignments map[qviews.ShardID]map[int64]int64
}

func newPlanningContext(reader balancercache.Reader) *planningContext {
	if current, ok := reader.(*planningContext); ok {
		return current
	}
	p := &planningContext{Reader: reader, priorityNow: time.Now(), collections: make(map[int64]*balancercache.CollectionEntry), nodeEntries: make(map[int64]*balancercache.NodeEntry), nodes: make(map[int64]*BalanceNode), groups: make(map[string][]int64), config: reader.GetBalanceConfig()}
	p.targets = make(map[int64][]int64)
	p.groupEntries = make(map[string]*balancercache.ResourceGroupEntry)
	p.replicaDelta = make(map[int64]map[int64]int64)
	p.plannedAssignments = make(map[qviews.ShardID]map[int64]int64)
	if p.config == nil {
		p.config = DefaultBalanceConfig()
	}
	// Capture every baseline before accepting any candidate. Later cache updates
	// cannot enter the same batch a second time through actual Preparing rows.
	reader.RangeNodeIDs(func(id int64) bool {
		if node := reader.GetNode(id); node != nil {
			p.nodeEntries[id] = node
			p.nodes[id] = node.Info()
		}
		return true
	})
	return p
}

func (p *planningContext) TargetNodes(id qviews.ShardID) ([]int64, bool) {
	nodes, ok := p.targets[id.ReplicaID]
	return nodes, ok
}

func (p *planningContext) ShardEntry(id qviews.ShardID) *balancercache.ShardEntry {
	if c := p.collectionForShard(id); c != nil {
		return c.GetShard(id)
	}
	return nil
}

func (p *planningContext) GetCollection(id int64) *balancercache.CollectionEntry {
	if collection, ok := p.collections[id]; ok {
		return collection
	}
	collection := p.Reader.GetCollection(id)
	p.collections[id] = collection
	return collection
}

func (p *planningContext) GetResourceGroup(name string) *balancercache.ResourceGroupEntry {
	if group, ok := p.groupEntries[name]; ok {
		return group
	}
	group := p.Reader.GetResourceGroup(name)
	p.groupEntries[name] = group
	return group
}

func (p *planningContext) GetNode(id int64) *balancercache.NodeEntry {
	if p.nodeEntries == nil {
		return p.Reader.GetNode(id) // Queue admission reads only the shard's serving nodes.
	}
	return p.nodeEntries[id]
}
func (p *planningContext) GetBalanceConfig() *BalanceConfig { return p.config }
func (p *planningContext) NodesMap() map[int64]*BalanceNode { return p.nodes }
func (p *planningContext) collectionForShard(id qviews.ShardID) *balancercache.CollectionEntry {
	return collectionForShard(p, id)
}

func collectionForShard(reader balancercache.Reader, id qviews.ShardID) *balancercache.CollectionEntry {
	collectionID, ok := parseShardCollection(id)
	if !ok {
		collectionID, ok = reader.CollectionForReplica(id.ReplicaID)
	}
	if !ok {
		return nil
	}
	return reader.GetCollection(collectionID)
}

func (p *planningContext) ConfigForShard(id qviews.ShardID) *loadmgr.LoadConfig {
	return configForShard(p, id)
}

func configForShard(reader balancercache.Reader, id qviews.ShardID) *loadmgr.LoadConfig {
	if collection := collectionForShard(reader, id); collection != nil && collection.LoadConfig() != nil && findReplica(collection.LoadConfig(), id.ReplicaID) != nil {
		return collection.LoadConfig()
	}
	return nil
}

func (p *planningContext) DataViewForShard(id qviews.ShardID) *ShardDataView {
	if p.recovery != nil && p.recovery.shardID == id {
		return p.recovery.shard
	}
	if collection := p.collectionForShard(id); collection != nil && collection.DataView() != nil {
		return collection.DataView().Shard(id.VChannel)
	}
	return nil
}

func (p *planningContext) DataVersionForCollection(id int64) (qviews.DataVersion, bool) {
	if p.recovery != nil && p.recovery.collectionID == id {
		return p.recovery.dataVersion, true
	}
	if collection := p.GetCollection(id); collection != nil && collection.DataView() != nil {
		return collection.DataView().DataVersion, true
	}
	return qviews.DataVersion{}, false
}

func (p *planningContext) MinimumHandoffDataVersionForCollection(id int64) qviews.DataVersion {
	if p.recovery != nil && p.recovery.collectionID == id {
		return p.recovery.minimumHandoffDataVersion
	}
	if collection := p.GetCollection(id); collection != nil && collection.DataView() != nil {
		data := collection.DataView()
		return qviews.EffectiveHandoffMinimum(data.DataVersion, data.MinimumHandoffDataVersion)
	}
	return qviews.DataVersion{}
}

func (p *planningContext) GetShardStats(id qviews.ShardID) *coordview.ShardStats {
	if collection := p.collectionForShard(id); collection != nil {
		if shard := collection.GetShard(id); shard != nil {
			return shard.Stats()
		}
	}
	return nil
}

func (p *planningContext) ConfigVersion(id int64) uint64 {
	if p.recovery != nil && p.recovery.collectionID == id {
		return p.recovery.loadInfoVersion
	}
	if collection := p.GetCollection(id); collection != nil {
		return collection.ConfigVersion()
	}
	return 0
}

func (p *planningContext) CandidateNodes(name string) []int64 {
	if nodes, ok := p.groups[name]; ok {
		return nodes
	}
	var nodes []int64
	if group := p.GetResourceGroup(name); group != nil {
		group.RangeNodes(func(id int64) bool {
			if node := p.nodes[id]; node != nil && node.ResourceGroup == name && node.Alive && !node.Stopping {
				nodes = append(nodes, id)
			}
			return true
		})
	}
	p.groups[name] = nodes
	return nodes
}

func (p *planningContext) sharedTargetOverlapFor(c *balancercache.CollectionEntry, id qviews.ShardID) map[int64]int64 {
	if c == nil {
		return nil
	}
	entry := c.GetShard(id)
	if entry == nil {
		return nil
	}
	segs := entry.TargetSegments()
	if len(segs) == 0 {
		return nil
	}
	var shared map[int64]int64
	for segID, ts := range segs {
		var maxOther int64
		for otherID := range c.RangeReplicaShards(id.ReplicaID) {
			if otherID == id {
				continue
			}
			if planned, ok := p.plannedAssignments[otherID]; ok {
				if node, exists := planned[segID]; exists && node == ts.Node {
					maxOther = ts.Size
					break
				}
				continue
			}
			if otherTS, ok := c.GetShard(otherID).TargetSegments()[segID]; ok && otherTS.Node == ts.Node && otherTS.Size > maxOther {
				maxOther = otherTS.Size
				if maxOther >= ts.Size {
					break
				}
			}
		}
		if maxOther < ts.Size {
			for otherID, planned := range p.plannedAssignments {
				if otherID == id || otherID.ReplicaID != id.ReplicaID {
					continue
				}
				if node, exists := planned[segID]; exists && node == ts.Node {
					maxOther = ts.Size
					break
				}
			}
		}
		if overlap := min(ts.Size, maxOther); overlap > 0 {
			if shared == nil {
				shared = make(map[int64]int64)
			}
			shared[ts.Node] += overlap
		}
	}
	return shared
}

func (p *planningContext) CurrentSize(id qviews.ShardID) map[int64]int64 {
	rows := make(map[int64]int64)
	for nodeID, node := range p.nodeEntries {
		if total := node.TargetContribution(id); total != 0 {
			rows[nodeID] = total
		}
	}
	if len(rows) > 0 {
		for nodeID, overlap := range p.sharedTargetOverlapFor(p.collectionForShard(id), id) {
			if cur, ok := rows[nodeID]; ok {
				if cur <= overlap {
					delete(rows, nodeID)
				} else {
					rows[nodeID] = cur - overlap
				}
			}
		}
	}
	return rows
}

func (p *planningContext) collectionCurrentSizeFor(c *balancercache.CollectionEntry, id qviews.ShardID) map[int64]int64 {
	entry := c.GetShard(id)
	if entry == nil {
		return nil
	}
	raw := entry.TargetSize()
	if len(raw) == 0 {
		return nil
	}
	overlap := p.sharedTargetOverlapFor(c, id)
	if len(overlap) == 0 {
		return raw
	}
	out := make(map[int64]int64, len(raw))
	for nodeID, count := range raw {
		if rem := count - overlap[nodeID]; rem > 0 {
			out[nodeID] = rem
		}
	}
	return out
}

// Refresh after publishing layout selectors, before accepting any candidate.
func (p *planningContext) refreshTargetInputs() {
	p.groups = make(map[string][]int64)
	p.groupEntries = make(map[string]*balancercache.ResourceGroupEntry)
	// Refresh target accounting without switching an in-flight plan to a
	// different load (and hence different planning handles).
	for id, pinned := range p.collections {
		if current := p.Reader.GetCollection(id); pinned != nil && pinned.SameLoad(current) {
			p.collections[id] = current
		}
	}
	p.nodeEntries = make(map[int64]*balancercache.NodeEntry)
	p.nodes = make(map[int64]*BalanceNode)
	p.RangeNodeIDs(func(id int64) bool {
		if n := p.Reader.GetNode(id); n != nil {
			p.nodeEntries[id], p.nodes[id] = n, n.Info()
		}
		return true
	})
}

func (p *planningContext) acceptRows(id qviews.ShardID, rows map[int64]int64) {
	delta := p.replicaDelta[id.ReplicaID]
	if delta == nil {
		delta = make(map[int64]int64)
		p.replicaDelta[id.ReplicaID] = delta
	}
	if c := p.collectionForShard(id); c != nil {
		for node, count := range p.collectionCurrentSizeFor(c, id) {
			delta[node] -= count
		}
	}
	for node, count := range rows {
		delta[node] += count
	}
}

// SchemaVersion belongs to the exact immutable DataView selected in this pass.
func (p *planningContext) SchemaVersion(id int64) int32 {
	if p.recovery != nil && p.recovery.collectionID == id {
		return p.recovery.schemaVersion
	}
	if collection := p.GetCollection(id); collection != nil && collection.DataView() != nil {
		return collection.DataView().SchemaVersion
	}
	return 0
}

// targetSchemaVersion only preserves the old public schema's recovery obligation.
// It is never used to bind a normal QueryView to a physical DataView.
func (p *planningContext) targetSchemaVersion(id int64) int32 {
	if version, ok := p.schemaVersions[id]; ok {
		return version
	}
	return p.SchemaVersion(id)
}
