package queryclient

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

// SearchHitClient addresses the owner that returned a Search pin.
type SearchHitClient[T any] interface {
	ReadSearchHits(context.Context, T, *viewpb.ReadSearchHitsRequest) (*internalpb.RetrieveResults, error)
	ReleaseSearchHits(context.Context, T, *viewpb.ReleaseSearchHitsRequest) (*commonpb.Status, error)
}

func (c *compositeViewQueryServiceClient) ReadSearchHits(ctx context.Context, node qviews.WorkNode, req *viewpb.ReadSearchHitsRequest) (*internalpb.RetrieveResults, error) {
	switch n := node.(type) {
	case qviews.QueryNode:
		return c.queryNode.ReadSearchHits(ctx, n.ID, req)
	case qviews.StreamingNode:
		return c.streamingNode.ReadSearchHits(ctx, types.PChannelInfo{Name: n.PChannel}, req)
	default:
		return nil, invalidWorkNodeError(node)
	}
}

func (c *compositeViewQueryServiceClient) ReleaseSearchHits(ctx context.Context, node qviews.WorkNode, req *viewpb.ReleaseSearchHitsRequest) (*commonpb.Status, error) {
	switch n := node.(type) {
	case qviews.QueryNode:
		return c.queryNode.ReleaseSearchHits(ctx, n.ID, req)
	case qviews.StreamingNode:
		return c.streamingNode.ReleaseSearchHits(ctx, types.PChannelInfo{Name: n.PChannel}, req)
	default:
		return nil, invalidWorkNodeError(node)
	}
}
