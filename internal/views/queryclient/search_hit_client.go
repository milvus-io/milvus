package queryclient

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// SearchHitClient addresses the worker that returned the selected rows.
type SearchHitClient[T any] interface {
	ReadHitsOnView(context.Context, T, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
}

func (c *compositeViewQueryServiceClient) ReadHitsOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error) {
	switch n := node.(type) {
	case qviews.QueryNode:
		return c.queryNode.ReadHitsOnView(ctx, n.ID, req)
	case qviews.StreamingNode:
		return c.streamingNode.ReadHitsOnView(ctx, types.PChannelInfo{Name: n.PChannel}, req)
	default:
		return nil, invalidWorkNodeError(node)
	}
}
