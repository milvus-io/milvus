package assignment

import (
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// sessionAssignments projects the highest advertised writer term in one etcd revision.
func sessionAssignments(state resolver.VersionedState) *types.VersionedStreamingNodeAssignments {
	result := &types.VersionedStreamingNodeAssignments{
		Version:     typeutil.VersionInt64Pair{Global: int64(state.Version.(typeutil.VersionInt64))},
		Assignments: make(map[int64]types.StreamingNodeAssignment),
	}
	writers := make(discoverer.WALWriters)
	var controls []string
	for id, s := range state.Sessions() {
		node := types.StreamingNodeAssignment{
			NodeInfo: types.StreamingNodeInfo{ServerID: id, Address: s.Address},
			Channels: make(map[string]types.PChannelInfo),
		}
		result.Assignments[id] = node
		writers.Observe(s)
	}
	for name, w := range writers {
		if w.Session == nil {
			continue
		}
		route := w.Assignment()
		result.Assignments[route.Node.ServerID].Channels[name] = route.Channel
		if w.Ad.IsCchannel {
			controls = append(controls, name)
		}
	}
	if len(controls) == 1 {
		result.CChannel = &streamingpb.CChannelAssignment{Meta: &streamingpb.CChannelMeta{Pchannel: controls[0]}}
	}
	return result
}
