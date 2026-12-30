package balance

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

// LocalAssignmentWatcher discovers confirmed writers in the active MixCoord,
// including legacy StreamingNodes that do not advertise WAL replicas.
type LocalAssignmentWatcher struct{}

var _ types.AssignmentDiscoverWatcher = LocalAssignmentWatcher{}

func (LocalAssignmentWatcher) AssignmentDiscover(ctx context.Context, cb func(*types.VersionedStreamingNodeAssignments) error) error {
	b, err := GetWithContext(ctx)
	if err != nil {
		return err
	}
	return b.WatchChannelAssignments(ctx, func(param balancer.WatchChannelAssignmentsCallbackParam) error {
		return cb(localAssignments(ctx, b, param))
	})
}

func (LocalAssignmentWatcher) ReportAssignmentError(ctx context.Context, pchannel types.PChannelInfo, _ error) error {
	b, err := GetWithContext(ctx)
	if err != nil {
		return err
	}
	return b.MarkAsUnavailable(ctx, []types.PChannelInfo{pchannel})
}

func (LocalAssignmentWatcher) GetLatestAssignments(ctx context.Context) (*types.VersionedStreamingNodeAssignments, error) {
	b, err := GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	param, err := b.GetLatestChannelAssignment()
	if err != nil {
		return nil, err
	}
	return localAssignments(ctx, b, *param), nil
}

func localAssignments(ctx context.Context, b balancer.Balancer, param balancer.WatchChannelAssignmentsCallbackParam) *types.VersionedStreamingNodeAssignments {
	assignments := make(map[int64]types.StreamingNodeAssignment)
	for _, relation := range param.Relations {
		id := relation.Node.ServerID
		node, ok := assignments[id]
		if !ok {
			node = types.StreamingNodeAssignment{NodeInfo: relation.Node, Channels: make(map[string]types.PChannelInfo)}
			assignments[id] = node
		}
		node.Channels[relation.Channel.Name] = relation.Channel
	}

	// Channel-independent calls such as ValidateAnalyzer can use any ready SN.
	nodes, err := b.GetAllStreamingNodes(ctx)
	if err != nil {
		mlog.Warn(ctx, "failed to list streaming nodes, publishing confirmed writers only", mlog.Err(err))
	} else {
		for id, node := range nodes {
			if _, ok := assignments[id]; !ok {
				assignments[id] = types.StreamingNodeAssignment{NodeInfo: node.StreamingNodeInfo, Channels: make(map[string]types.PChannelInfo)}
			}
		}
	}
	return &types.VersionedStreamingNodeAssignments{
		Version:               param.Version,
		StreamingVersion:      param.StreamingVersion,
		ReplicateConfigHelper: replicateutil.MustNewConfigHelper(paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), param.ReplicateConfiguration),
		Assignments:           assignments,
	}
}
