package api

// NodeInfo carries the QueryNode state provided by the coordinator-facing
// node view. Actual per-shard load is maintained by the cache.
type NodeInfo struct {
	NodeID        int64
	Generation    uint64 // Local QC instance generation, independent of load statistics.
	Alive         bool
	Stopping      bool
	ResourceGroup string
}

// NodeListener receives a committed Worker projection. Nil withdraws a node.
type NodeListener func(int64, *NodeInfo)
