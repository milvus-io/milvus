package grpcquerynode

import (
	qn "github.com/milvus-io/milvus/internal/querynodev2"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (s *Server) registerQueryViewServers() {
	node, _ := s.querynode.(*qn.QueryNode)
	queryViewHandler := qnview.NewQNQueryViewHandler(&lazyQNSegmentManager{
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
	var scheduler *sqscheduler.SQScheduler
	var options []handler.SyncServerOption
	if node != nil {
		scheduler = sqscheduler.NewSQScheduler(paramtable.GetNodeID(), metrics.QueryNodeSQScheduler)
		node.SetQueryViewServices(queryViewHandler, scheduler)
		options = append(options, handler.WithResourceWatermarks(node.QueryViewResourceWatermarks))
	}
	registerQueryViewSyncHandler(s.grpcServer, queryViewHandler, options...)
	viewpb.RegisterViewQueryServiceServer(s.grpcServer, viewquery.NewFramework(queryViewHandler, queryViewHandler.LocalOptimizer(), scheduler))
}
