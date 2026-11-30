package grpcquerynode

import (
	qn "github.com/milvus-io/milvus/internal/querynodev2"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (s *Server) registerQueryViewServers() {
	node, _ := s.querynode.(*qn.QueryNode)
	handler := qnview.NewQNQueryViewHandler(&lazyQNSegmentManager{
		scheduler: nodescheduler.Get(),
		build: func() qnview.SegmentManager {
			if node == nil {
				return nil
			}
			metadata := &lazyQueryViewLoadMetadataProvider{ctx: s.ctx, mixCoord: s.mixCoord}
			return node.NewQueryViewSegmentManager(
				s.ctx,
				metadata,
				queryViewTransformLogStreamManager(),
				metadata,
			)
		},
	})
	var scheduler *segmentscheduler.SQScheduler
	if node != nil {
		scheduler = segmentscheduler.NewSQScheduler(paramtable.GetNodeID(), metrics.QueryNodeSegmentScheduler)
		node.SetQueryViewServices(handler, scheduler)

	}
	registerQueryViewSyncHandler(s.grpcServer, handler)
	viewpb.RegisterViewQueryServiceServer(s.grpcServer, viewquery.NewFramework(handler, optimizer.NewNoopLocalOptimizer(), scheduler))
}
