package assignment

import (
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// sessionAssignments projects the highest advertised writer term in one etcd revision.
func sessionAssignments(state resolver.VersionedState, highestTerm map[string]int64) *types.VersionedStreamingNodeAssignments {
	result := &types.VersionedStreamingNodeAssignments{
		Version:     typeutil.VersionInt64Pair{Global: int64(state.Version.(typeutil.VersionInt64))},
		Assignments: make(map[int64]types.StreamingNodeAssignment),
	}
	writers := make(discoverer.WALWriters)
	for id, s := range state.Sessions() {
		node := types.StreamingNodeAssignment{
			NodeInfo:         types.StreamingNodeInfo{ServerID: id, Address: s.Address},
			Channels:         make(map[string]types.PChannelInfo),
			ReadOnlyChannels: discoverer.ReadOnlyChannels(s),
		}
		result.Assignments[id] = node
		writers.Observe(s)
	}
	for name, w := range writers {
		term := w.Ad.GetWriterTerm()
		if term < highestTerm[name] {
			continue
		}
		highestTerm[name] = term
		if w.Session == nil {
			continue
		}
		route := w.Assignment()
		node := result.Assignments[route.Node.ServerID]
		node.Channels[name] = route.Channel
		delete(node.ReadOnlyChannels, name)
	}
	return result
}
