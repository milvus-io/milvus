package syncer

import (
	"context"

	qnmanager "github.com/milvus-io/milvus/internal/querynodev2/client/manager"
	snhandler "github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/views/coord/nodeview"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

var _ ViewSyncClient = (*DefaultViewSyncClient)(nil)

// DefaultViewSyncClient borrows the runtime's Worker directory and transports.
// StreamingNodes continue to resolve their logical pchannel on every attempt.
type DefaultViewSyncClient struct {
	workers        *nodeview.QueryNodePublisher
	queryNodes     qnmanager.ManagerClient
	streamingNodes snhandler.QueryViewSyncClient
}

func NewDefaultViewSyncClient(
	workers *nodeview.QueryNodePublisher,
	queryNodes qnmanager.ManagerClient,
	streamingNodes snhandler.QueryViewSyncClient,
) *DefaultViewSyncClient {
	return &DefaultViewSyncClient{workers: workers, queryNodes: queryNodes, streamingNodes: streamingNodes}
}

func (c *DefaultViewSyncClient) NodeChanges() *syncutil.VersionedListener {
	return c.workers.Changes()
}

func (c *DefaultViewSyncClient) IsNodeLost(node qviews.WorkNode) bool {
	qn, ok := node.(qviews.QueryNode)
	return ok && c.workers.Lost(qn.ID)
}

func (c *DefaultViewSyncClient) OpenSyncStream(ctx context.Context, node qviews.WorkNode) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
	switch n := node.(type) {
	case qviews.QueryNode:
		route, err := c.workers.WaitForRoute(ctx, n.ID)
		if err != nil {
			return nil, err
		}
		ctx, cancel := contextutil.MergeContext(ctx, route)
		client, err := c.queryNodes.CreateViewSyncClient(ctx, n.ID)
		if err != nil {
			cancel()
			return nil, err
		}
		// Getting the lazy connection may have waited through a replacement.
		if err := route.Err(); err != nil {
			cancel()
			return nil, err
		}
		stream, err := client.SyncQueryView(ctx)
		if err != nil {
			cancel()
			return nil, err
		}
		return &workerStream{ViewSyncService_SyncQueryViewClient: stream, route: route, cancel: cancel}, nil
	case qviews.StreamingNode:
		return c.streamingNodes.SyncQueryView(ctx, n.PChannel)
	default:
		return nil, merr.WrapErrServiceInternalMsg("unknown work node type %T", node)
	}
}

func (c *DefaultViewSyncClient) Close() {}

// A canceled route fences buffered responses and re-pushes even before the
// transport has noticed cancellation. The pending entries survive a retry.
type workerStream struct {
	viewpb.ViewSyncService_SyncQueryViewClient
	route  context.Context
	cancel context.CancelFunc
}

func (s *workerStream) Send(req *viewpb.SyncRequest) error {
	if err := s.route.Err(); err != nil {
		return err
	}
	return s.ViewSyncService_SyncQueryViewClient.Send(req)
}

func (s *workerStream) Recv() (*viewpb.SyncResponse, error) {
	resp, err := s.ViewSyncService_SyncQueryViewClient.Recv()
	if routeErr := s.route.Err(); routeErr != nil {
		return nil, routeErr
	}
	return resp, err
}

func (s *workerStream) CloseSend() error {
	s.cancel()
	return s.ViewSyncService_SyncQueryViewClient.CloseSend()
}
