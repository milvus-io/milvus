package dql

import (
	"context"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
)

// Keep MixCoord lookup lazy for legacy callers. Unrelated errors and
// cancellation can reach this boundary without a task node.
type taskLoadInfoClient struct{ node taskmodel.TaskNode }

func (c taskLoadInfoClient) GetQueryViewLoadInfo(ctx context.Context, req *querypb.GetQueryViewLoadInfoRequest, opts ...grpc.CallOption) (*querypb.GetQueryViewLoadInfoResponse, error) {
	return c.node.MixCoord().GetQueryViewLoadInfo(ctx, req, opts...)
}

// QueryViewLoadError adapts existing DQL and Delete tasks to the shared classifier.
func QueryViewLoadError(ctx context.Context, node taskmodel.TaskNode, collectionID int64, partitions []int64, queryErr error) error {
	return queryclient.QueryViewLoadError(ctx, taskLoadInfoClient{node}, collectionID, partitions, queryErr)
}

func loadErrorClassifier(node taskmodel.TaskNode, collectionID int64, partitions []int64) frame.LoadErrorClassifier {
	return func(ctx context.Context, err error) error {
		return QueryViewLoadError(ctx, node, collectionID, partitions, err)
	}
}
