package grpcquerynode

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/querynodev2/pkoracle"
	"github.com/milvus-io/milvus/internal/querynodev2/qnview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

func registerQueryViewSyncHandler(grpcServer *grpc.Server, queryViewHandler *qnview.QNQueryViewHandler, options ...handler.SyncServerOption) {
	viewpb.RegisterViewSyncServiceServer(grpcServer, &queryNodeViewSyncServer{
		ViewSyncServer: handler.NewViewSyncServer(queryViewHandler, options...),
		closing:        queryViewHandler.Closing(),
	})
}

type queryNodeViewSyncServer struct {
	viewpb.UnimplementedViewSyncServiceServer
	*handler.ViewSyncServer
	closing <-chan struct{}
}

func (s *queryNodeViewSyncServer) SyncQueryView(stream viewpb.ViewSyncService_SyncQueryViewServer) error {
	return s.SyncQueryViewUntil(stream, s.closing)
}

var _ qnview.SegmentPrewarmer = (*lazyQNSegmentManager)(nil)

type lazyQNSegmentManager struct {
	build     func() qnview.SegmentManager
	scheduler nodescheduler.Scheduler

	mu      sync.Mutex
	manager qnview.SegmentManager
}

func (m *lazyQNSegmentManager) Acquire(req qnview.AcquireSegments) {
	manager := m.get()
	if manager == nil {
		if req.OnUnrecoverable != nil {
			m.submitCallback(func() { req.OnUnrecoverable() })
		}
		return
	}
	manager.Acquire(req)
}

func (m *lazyQNSegmentManager) Release(req qnview.ReleaseSegments) {
	manager := m.get()
	if manager == nil {
		m.submitCallback(req.OnDropped)
		return
	}
	manager.Release(req)
}

// Close does not initialize an unused runtime. Handler shutdown has already
// stopped admission and joined all admitted Acquire/Release calls.
func (m *lazyQNSegmentManager) Close() {
	m.mu.Lock()
	manager := m.manager
	m.manager, m.build = nil, nil
	m.mu.Unlock()
	if manager != nil {
		manager.Close()
	}
}

func (m *lazyQNSegmentManager) submitCallback(callback func()) {
	if callback == nil {
		return
	}
	m.scheduler.Submit(queryNodeTaskFunc(func(context.Context) error {
		callback()
		return nil
	}))
}

type queryNodeTaskFunc func(context.Context) error

func (f queryNodeTaskFunc) Execute(ctx context.Context) error {
	return f(ctx)
}

func (m *lazyQNSegmentManager) SealedPKCandidates(key qviews.QueryViewKey, partitions []*viewpb.QueryViewOfPartition) []pkoracle.PKFilterTarget {
	if manager := m.get(); manager != nil {
		return manager.SealedPKCandidates(key, partitions)
	}
	return nil
}

func (m *lazyQNSegmentManager) AcquireSealedSegmentHandles(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode, timetick uint64) ([]qnview.SealedSegmentHandle, error) {
	manager := m.get()
	if manager == nil {
		return nil, merr.WrapErrServiceUnavailable("query view segment manager is not initialized")
	}
	return manager.AcquireSealedSegmentHandles(ctx, key, view, timetick)
}

func (m *lazyQNSegmentManager) WaitTransformVisible(ctx context.Context, key qviews.QueryViewKey, timetick uint64) error {
	manager := m.get()
	if manager == nil {
		return merr.WrapErrServiceUnavailable("query view segment manager is not initialized")
	}
	return manager.WaitTransformVisible(ctx, key, timetick)
}

func (m *lazyQNSegmentManager) Prewarm(ctx context.Context, key qviews.QueryViewKey, view *viewpb.QueryViewOfQueryNode) error {
	manager := m.get()
	if manager == nil {
		return merr.WrapErrServiceUnavailable("query view segment manager is not initialized")
	}
	warmer, ok := manager.(qnview.SegmentPrewarmer)
	if !ok {
		return merr.Wrap(merr.ErrServiceUnimplemented, "segment manager does not support prewarm")
	}
	return warmer.Prewarm(ctx, key, view)
}

func (m *lazyQNSegmentManager) get() qnview.SegmentManager {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.manager == nil && m.build != nil {
		m.manager = m.build()
	}
	return m.manager
}

func queryViewTransformLogStreamManager() wal.TransformLogStreamManager {
	// The WAL entry can be absent before streaming initialization in tests.
	if provider := streaming.WAL(); provider != nil {
		return provider.TransformLogStreamManager()
	}
	return wal.NewTransformLogErrorAccesser(merr.WrapErrServiceNotReadyMsg("remote TransformLog transport is not available"))
}

type lazyQueryViewLoadMetadataProvider struct {
	ctx      context.Context
	batchMu  sync.Mutex
	pending  map[int64]*queryViewMetadataBatch
	mixCoord *syncutil.Future[types.MixCoordClient]
}

func (p *lazyQueryViewLoadMetadataProvider) client(ctx context.Context) (types.MixCoordClient, error) {
	if p.mixCoord == nil {
		return nil, merr.WrapErrServiceUnavailable("mixcoord client is not initialized")
	}
	return p.mixCoord.GetWithContext(ctx)
}

func (p *lazyQueryViewLoadMetadataProvider) GetQueryViewLoadInfo(ctx context.Context, collectionID int64, version qnview.QueryViewLoadInfoVersion) (qnview.QueryViewLoadInfo, error) {
	var resp *querypb.GetQueryViewLoadInfoResponse
	err := queryViewMetadataRPC(ctx, func(rpcCtx context.Context) error {
		client, err := p.client(rpcCtx)
		if err != nil {
			return merr.Wrapf(err, "get query view load info for collection %d", collectionID)
		}
		var callErr error
		resp, callErr = client.GetQueryViewLoadInfo(rpcCtx, &querypb.GetQueryViewLoadInfoRequest{
			CollectionID: collectionID,
			Version:      uint64(version),
		})
		if err := merr.CheckRPCCall(resp, callErr); err != nil {
			return merr.Wrapf(err, "get query view load info for collection %d", collectionID)
		}
		return nil
	})
	if err != nil {
		return qnview.QueryViewLoadInfo{}, err
	}
	return qnview.QueryViewLoadInfo{
		CollectionID:   resp.GetCollectionID(),
		Version:        qnview.QueryViewLoadInfoVersionFromProto(resp.GetVersion()),
		PartitionIDs:   append([]int64(nil), resp.GetPartitionIDs()...),
		LoadFields:     resp.GetLoadFields(),
		RequiredFields: resp.GetRequiredFields(),
		IndexInfos:     resp.GetIndexInfoList(),
	}, nil
}

func queryViewMetadataRPC(ctx context.Context, fn func(context.Context) error) error {
	rpcCtx, cancel := context.WithTimeout(ctx, paramtable.Get().QueryCoordCfg.BrokerTimeout.GetAsDuration(time.Millisecond))
	defer cancel()
	return fn(rpcCtx)
}
