package grpcquerynode

import (
	"context"

	qn "github.com/milvus-io/milvus/internal/querynodev2"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	worknodehandler "github.com/milvus-io/milvus/internal/views/worknode/handler"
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
	var scheduler *sqscheduler.SQScheduler
	if node != nil {
		scheduler = sqscheduler.NewSQScheduler(paramtable.GetNodeID(), metrics.QueryNodeSQScheduler)
		node.SetQueryViewServices(handler, scheduler)
	}
	var coordResolver worknodehandler.CoordOwnerResolver
	if s.etcdCli != nil {
		etcdCli := s.etcdCli
		metaRoot := paramtable.Get().EtcdCfg.MetaRootPath.GetValue()
		coordResolver = func(ctx context.Context) (uint64, bool, bool, error) {
			return sessionutil.LookupActiveCoordEpoch(ctx, etcdCli, metaRoot)
		}
	}
	syncServer := registerQueryViewSyncHandler(s.grpcServer, handler, coordResolver)
	if s.etcdCli != nil {
		etcdCli := s.etcdCli
		metaRoot := paramtable.Get().EtcdCfg.MetaRootPath.GetValue()
		watchCtx := s.ctx
		if watchCtx == nil {
			watchCtx = context.Background()
		}
		go sessionutil.WatchActiveCoordEpoch(watchCtx, etcdCli, metaRoot, syncServer.AdvanceObservedCoord)
	}
	viewpb.RegisterViewQueryServiceServer(s.grpcServer, viewquery.NewFramework(handler, handler.LocalOptimizer(), scheduler))
}
