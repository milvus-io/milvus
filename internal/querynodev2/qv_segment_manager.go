package querynodev2

import (
	"context"

	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/querynodev2/qvresource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
)

func (node *QueryNode) NewQueryViewSegmentManager(ctx context.Context, meta qnview.QueryViewLoadMetadataProvider, streams wal.TransformLogStreamManager, metadata qnview.SegmentLoadInfoProvider) qnview.SegmentManager {
	if node == nil {
		return nil
	}
	manager := qvresource.NewQueryViewSegmentManager(ctx, node.manager, node.loader, meta, streams, metadata)
	if manager == nil {
		return nil
	}
	node.queryViewSegments.Store(manager)
	return manager
}

type queryViewServices struct {
	handler   *qnview.QNQueryViewHandler
	scheduler *sqscheduler.SQScheduler
}

// SetQueryViewServices binds the RPC handler and its scheduler to the same shutdown lifecycle.
func (node *QueryNode) SetQueryViewServices(handler *qnview.QNQueryViewHandler, scheduler *sqscheduler.SQScheduler) {
	node.queryViewServices.Store(&queryViewServices{handler: handler, scheduler: scheduler})
}
