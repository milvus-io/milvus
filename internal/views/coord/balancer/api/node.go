package api

// NodeInfo carries the QueryNode state provided by the coordinator-facing
// node view. Actual per-shard load is maintained by the cache.
type NodeInfo struct {
	NodeID        int64
	Alive         bool
	Stopping      bool
	ResourceGroup string
}

// NodeSnapshot is the coordinator's full topology at one local revision.
// Subscribers must not mutate Nodes or its entries.
type NodeSnapshot struct {
	Version uint64
	Nodes   map[int64]*NodeInfo
}
