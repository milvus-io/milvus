package balancer

import (
	"slices"

	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
)

// Manual operations use the published layout, pinned before the callback
// can edit any assignments. A missing layout cannot authorize a destination.
func (p *planningContext) pinManualTargets(collection int64) {
	if _, pinned := p.collections[collection]; pinned {
		return
	}
	c := p.GetCollection(collection)
	if c == nil || c.LoadConfig() == nil {
		return
	}
	for _, replica := range c.LoadConfig().Replicas {
		if layout := c.Planning().Layout(replica.ResourceGroup); layout != nil {
			p.targets[replica.ReplicaID] = layout.Targets[replica.ReplicaID]
		}
	}
}

func (p *planningContext) targetCurrent(node int64, group string) bool {
	pinned := p.GetNode(node)
	return pinned.EligibleFor(group) && pinned.SameEligibility(p.Reader.GetNode(node))
}

// bindPlacement pins only the destinations receiving work. The predicate runs
// under the shard lock after I/O, so it reads immutable cache entries and the
// published layout, never the registry, RM or node publisher.
func (p *planningContext) bindPlacement(id qviews.ShardID, builder *qviews.QueryViewAtCoordBuilder, destinations []int64) {
	collection, version := builder.LoadIdentity()
	planned := p.GetCollection(collection)
	var replica *loadmgr.ReplicaAssignment
	// Recovery retains the source LoadInfoVersion. The desired load must
	// still be the same lifetime used to select its replacement workers.
	if planned != nil && planned.LoadConfig() != nil && version == p.ConfigVersion(collection) {
		replica = findReplica(planned.LoadConfig(), id.ReplicaID)
	}
	targets, _ := p.TargetNodes(id)
	builder.SetPlacementCheck(func() bool {
		if replica == nil || !planned.SameLoad(p.Reader.GetCollection(collection)) {
			return false
		}
		layout := planned.Planning().Layout(replica.ResourceGroup)
		for _, node := range destinations {
			if !p.targetCurrent(node, replica.ResourceGroup) {
				return false
			}
			if _, ok := slices.BinarySearch(targets, node); !ok || layout == nil || layout.Owners[node] != id.ReplicaID {
				return false
			}
		}
		return true
	})
}
