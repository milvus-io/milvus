package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	pkindexclient "github.com/milvus-io/milvus/internal/datacoord/pkindex/client"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/registry"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/queryplan"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/service"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/walmanager"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/internal/util/function/chain/expr"
	"github.com/milvus-io/milvus/internal/util/initcore"
	searchoptimizers "github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewquery"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	_ "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/kafka"
	_ "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/pulsar"
	_ "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Server is the streamingnode server.
type Server struct {
	topologyCatalog *streamingcoord.ReplicaTopologyCatalog
	// session of current server.
	session    *sessionutil.Session
	grpcServer *grpc.Server

	// service level instances.
	handlerService service.HandlerService
	managerService service.ManagerService

	// basic component instances.
	walManager     walmanager.Manager
	replicaControl *walmanager.ReplicaControl
	sqScheduler    *sqscheduler.SQScheduler

	pkindexManager        *snpkindex.Manager
	pkindexManifestClient pkindexclient.Client
	closeQueryHook        func()
}

func (s *Server) initQueryHook() {
	hook, err := searchoptimizers.LoadQueryHook()
	if err != nil {
		if paramtable.Get().AutoIndexConfig.Enable.GetAsBool() {
			mlog.Error(context.TODO(), "streamingnode load query hook failed; falling back to built-in query routing", mlog.Err(err))
		}
		return
	}
	if hook == nil {
		return
	}
	if err := searchoptimizers.InitQueryHook(hook); err != nil {
		if paramtable.Get().AutoIndexConfig.Enable.GetAsBool() {
			mlog.Error(context.TODO(), "streamingnode init query hook failed; falling back to built-in query routing", mlog.Err(err))
		}
		return
	}
	s.closeQueryHook = searchoptimizers.WatchQueryHook(context.TODO(), hook, "streamingNodeQueryHook")
}

// Init initializes the streamingnode server.
func (s *Server) init() {
	mlog.Info(context.TODO(), "init streamingnode server...")
	s.initQueryHook()
	// Install on-demand resource loading before WAL recovery registers function runners.
	fileresource.InitManager(resource.Resource().ChunkManager(), fileresource.GetLocalMode())
	fileresource.SetResourceFetcher(resource.Resource().ChunkManager(), fetchFileResources)
	// init all basic components.
	s.initBasicComponent()

	// init all service.
	s.initService()

	if err := analyzer.InitOptions(); err != nil {
		panic(fmt.Sprintf("init analyzer options failed, %+v", err))
	}

	mlog.Info(context.TODO(), "init query segcore...")
	if err := initcore.InitQueryNode(context.TODO()); err != nil {
		panic(fmt.Sprintf("init query node segcore failed, %+v", err))
	}

	mlog.Info(context.TODO(), "streamingnode server initialized")
}

// WaitForWALMigration lets Coord finish moving every local replica before shutdown.
func (s *Server) WaitForWALMigration(ctx context.Context) error {
	return s.replicaControl.WaitForMigration(ctx)
}

// Stop stops the streamingnode server.
func (s *Server) Stop() {
	mlog.Info(context.TODO(), "stopping streamingnode server...")
	if s.closeQueryHook != nil {
		s.closeQueryHook()
		s.closeQueryHook = nil
	}
	if s.sqScheduler != nil {
		s.sqScheduler.Close()
	}
	mlog.Info(context.TODO(), "close wal manager...")
	s.walManager.Close()
	// Close the index manager, manifest client, and shared caches after every WAL has stopped.
	if s.pkindexManager != nil {
		mlog.Info(context.TODO(), "close primary key index...")
		s.pkindexManager.Close()
	}
	if s.pkindexManifestClient != nil {
		s.pkindexManifestClient.Close()
	}
	expr.CloseXGBoostModels()
	fileresource.CloseAnalyzerResourceManager()
	mlog.Info(context.TODO(), "release streamingnode resources...")
	resource.Release()
	mlog.Info(context.TODO(), "streamingnode server stopped")
}

// initBasicComponent initialize all underlying dependency for streamingnode.
func (s *Server) initBasicComponent() {
	manager, err := walmanager.OpenManager()
	if err != nil {
		panic(fmt.Sprintf("open wal manager failed, %+v", err))
	}
	s.walManager = manager
	s.replicaControl = manager.EnableReplicaControl(s.session, s.topologyCatalog)
	// Register the wal manager to the local registry.
	registry.RegisterLocalWALManager(s.walManager)
}

// initService initializes the grpc service.
func (s *Server) initService() {
	s.handlerService = service.NewHandlerService(s.walManager)
	s.managerService = service.NewManagerService(s.walManager)
	s.registerGRPCService(s.grpcServer)
}

// registerGRPCService register all grpc service to grpc server.
func (s *Server) registerGRPCService(grpcServer *grpc.Server) {
	streamingpb.RegisterStreamingNodeHandlerServiceServer(grpcServer, s.handlerService)
	streamingpb.RegisterStreamingNodeManagerServiceServer(grpcServer, s.managerService)
	streamingpb.RegisterStreamingNodeWALReplicaServiceServer(grpcServer, service.NewWALReplicaService(s.walManager, s.replicaControl))
	viewpb.RegisterViewSyncServiceServer(grpcServer, snview.NewPChannelViewSyncServer(s.walManager))
	s.sqScheduler = sqscheduler.NewSQScheduler(paramtable.GetNodeID(), metrics.StreamingNodeSQScheduler)
	viewpb.RegisterViewQueryServiceServer(grpcServer, viewquery.NewFramework(snview.NewPChannelSegmentProvider(s.walManager), optimizer.NewNoopLocalOptimizer(), s.sqScheduler))
	viewpb.RegisterQueryPlanServiceServer(grpcServer, queryplan.NewServer(s.walManager))
}
