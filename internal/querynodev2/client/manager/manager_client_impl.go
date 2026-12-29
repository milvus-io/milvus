package manager

import (
	"context"
	"maps"
	"sync"

	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

var _ ManagerClient = (*managerClientImpl)(nil)

// managerClientImpl implements ManagerClient using etcd session discovery.
type managerClientImpl struct {
	lifetime *typeutil.Lifetime
	stopped  chan struct{}

	rb      resolver.Builder
	service lazygrpc.Service[viewpb.ViewSyncServiceClient]

	mu                   sync.RWMutex
	nodeChangedNotifiers []func()
	watchStarted         bool
	nodeListeners        map[uint64]func(*NodeSnapshot)
	nextNodeListener     uint64
	snapshot             *NodeSnapshot
	discoveryReady       chan struct{}
	watchCancel          context.CancelFunc
	watchWG              sync.WaitGroup
}

func (c *managerClientImpl) RegisterNodeChangedNotifier(notifier func()) {
	if notifier == nil {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.nodeChangedNotifiers = append(c.nodeChangedNotifiers, notifier)
	c.startWatchLocked()
}

func (c *managerClientImpl) startWatchLocked() {
	if c.watchStarted {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	c.watchStarted = true
	c.discoveryReady = make(chan struct{})
	c.watchCancel = cancel
	c.watchWG.Add(1)
	go c.watchNodeChanged(ctx)
}

func (c *managerClientImpl) watchNodeChanged(ctx context.Context) {
	defer c.watchWG.Done()

	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return
	}
	defer c.lifetime.Done()

	_ = c.rb.Resolver().Watch(ctx, func(state resolver.VersionedState) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.stopped:
			return status.NewOnShutdownError("querynode manager client is closing")
		default:
		}
		c.publishNodeState(state)
		c.notifyNodeChanged()
		return nil
	})
}

func (c *managerClientImpl) notifyNodeChanged() {
	c.mu.RLock()
	notifiers := append([]func(){}, c.nodeChangedNotifiers...)
	c.mu.RUnlock()

	for _, notifier := range notifiers {
		notifier()
	}
}

func (c *managerClientImpl) GetAllQueryNodes(ctx context.Context) (map[int64]*NodeInfo, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("querynode manager client is closing")
	}
	defer c.lifetime.Done()

	state, err := c.rb.Resolver().GetLatestState(ctx)
	if err != nil {
		return nil, err
	}

	return buildNodeInfoMap(state), nil
}

func buildNodeInfoMap(state resolver.VersionedState) map[int64]*NodeInfo {
	result := make(map[int64]*NodeInfo, len(state.State.Addresses))
	for serverID, session := range state.Sessions() {
		result[serverID] = &NodeInfo{
			ServerID:     serverID,
			Address:      session.Address,
			Stopping:     session.Stopping,
			HostName:     session.HostName,
			Version:      session.Version,
			ServerLabels: maps.Clone(session.ServerLabels),
		}
	}
	return result
}

func nodeInfoMapsEqual(a, b map[int64]*NodeInfo) bool {
	return maps.EqualFunc(a, b, func(x, y *NodeInfo) bool {
		return x.ServerID == y.ServerID && x.Address == y.Address && x.Stopping == y.Stopping &&
			x.HostName == y.HostName && x.Version == y.Version && maps.Equal(x.ServerLabels, y.ServerLabels)
	})
}

func (c *managerClientImpl) CreateViewSyncClient(ctx context.Context, queryNodeID int64) (viewpb.ViewSyncServiceClient, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("querynode manager client is closing")
	}
	defer c.lifetime.Done()

	client, err := c.service.GetService(ctx)
	if err != nil {
		return nil, err
	}
	return &routedViewSyncServiceClient{
		queryNodeID: queryNodeID,
		client:      client,
	}, nil
}

func (c *managerClientImpl) Close() {
	c.lifetime.SetState(typeutil.LifetimeStateStopped)
	c.mu.Lock()
	close(c.stopped)
	cancel := c.watchCancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.lifetime.Wait()
	c.watchWG.Wait()

	c.service.Close()
	c.rb.Close()
}

type routedViewSyncServiceClient struct {
	queryNodeID int64
	client      viewpb.ViewSyncServiceClient
}

func (c *routedViewSyncServiceClient) SyncQueryView(ctx context.Context, opts ...grpc.CallOption) (viewpb.ViewSyncService_SyncQueryViewClient, error) {
	return c.client.SyncQueryView(contextutil.WithPickServerID(ctx, c.queryNodeID), opts...)
}

func (c *managerClientImpl) RegisterQueryNodeListener(ctx context.Context, listener func(*NodeSnapshot)) (func(), error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, merr.WrapErrServiceUnavailableMsg("querynode manager client is closing")
	}
	defer c.lifetime.Done()
	c.mu.Lock()
	c.startWatchLocked()
	ready := c.discoveryReady
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.stopped:
		return nil, merr.WrapErrServiceUnavailableMsg("querynode manager client is closing")
	case <-ready:
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// Discovery and shutdown can both be ready when the select returns.
	select {
	case <-c.stopped:
		return nil, merr.WrapErrServiceUnavailableMsg("querynode manager client is closing")
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.nodeListeners == nil {
		c.nodeListeners = make(map[uint64]func(*NodeSnapshot))
	}
	c.nextNodeListener++
	id := c.nextNodeListener
	c.nodeListeners[id] = listener
	listener(c.snapshot)
	return func() { c.mu.Lock(); delete(c.nodeListeners, id); c.mu.Unlock() }, nil
}

func (c *managerClientImpl) publishNodeState(state resolver.VersionedState) {
	next := &NodeSnapshot{Version: state.Version, Nodes: buildNodeInfoMap(state)}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev := c.snapshot
	if prev != nil && prev.Version != nil && next.Version != nil && prev.Version.GT(next.Version) {
		return
	}
	// Retain the latest revision even if discovery did not change any facts.
	c.snapshot = next
	if prev == nil {
		close(c.discoveryReady)
		return
	}
	if nodeInfoMapsEqual(prev.Nodes, next.Nodes) {
		return
	}
	for _, listener := range c.nodeListeners {
		listener(next)
	}
}
