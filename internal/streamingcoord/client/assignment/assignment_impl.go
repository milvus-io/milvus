package assignment

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/lazygrpc"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NewAssignmentService creates a new assignment service.
func NewAssignmentService(service lazygrpc.Service[streamingpb.StreamingCoordAssignmentServiceClient], sessions resolver.Resolver) *AssignmentServiceImpl {
	s := newAssignmentService(service)
	s.workers.Go(func() {
		_ = sessions.Watch(s.ctx, func(state resolver.VersionedState) error {
			s.watcher.updateSessions(state)
			return nil
		})
	})
	return s
}

func newAssignmentService(service lazygrpc.Service[streamingpb.StreamingCoordAssignmentServiceClient]) *AssignmentServiceImpl {
	ctx, cancel := context.WithCancel(context.Background())
	s := &AssignmentServiceImpl{
		ctx:        ctx,
		cancel:     cancel,
		lifetime:   typeutil.NewLifetime(),
		watcher:    newWatcher(),
		service:    service,
		cond:       syncutil.NewContextCond(&sync.Mutex{}),
		discoverer: nil,
		logger:     mlog.With(),
	}
	s.workers.Go(s.resumeLoop)
	return s
}

type AssignmentServiceImpl struct {
	ctx        context.Context
	cancel     context.CancelFunc
	lifetime   *typeutil.Lifetime
	watcher    *watcher
	service    lazygrpc.Service[streamingpb.StreamingCoordAssignmentServiceClient]
	workers    sync.WaitGroup
	cond       *syncutil.ContextCond
	discoverer *assignmentDiscoverClient
	logger     *mlog.Logger
}

// GetLatestStreamingVersion returns the version of the streaming service.
func (c *AssignmentServiceImpl) GetLatestStreamingVersion(ctx context.Context) (*streamingpb.StreamingVersion, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	return c.watcher.GetLatestStreamingVersion(ctx)
}

// TryGetLatestAssignments reads the same immutable session snapshot as
// GetLatestAssignments, without blocking a caller that holds an execution slot.
func (c *AssignmentServiceImpl) TryGetLatestAssignments() (*types.VersionedStreamingNodeAssignments, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()
	c.watcher.cond.L.Lock()
	defer c.watcher.cond.L.Unlock()
	return c.watcher.routes, nil
}

// GetLatestAssignments returns the latest assignment discovery result.
func (c *AssignmentServiceImpl) GetLatestAssignments(ctx context.Context) (*types.VersionedStreamingNodeAssignments, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, c.ctx)
	defer cancel()
	return c.watcher.GetLatestDiscover(ctx)
}

func (c *AssignmentServiceImpl) UpdateWALBalancePolicy(ctx context.Context, req *streamingpb.UpdateWALBalancePolicyRequest) (*types.UpdateWALBalancePolicyResponse, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	service, err := c.service.GetService(c.ctx)
	if err != nil {
		return nil, err
	}
	return service.UpdateWALBalancePolicy(ctx, req)
}

// AssignmentDiscover watches the assignment discovery.
func (c *AssignmentServiceImpl) AssignmentDiscover(ctx context.Context, cb func(*types.VersionedStreamingNodeAssignments) error) error {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, c.ctx)
	defer cancel()
	return c.watcher.AssignmentDiscover(ctx, cb)
}

// ReportAssignmentError reports the assignment error to server.
func (c *AssignmentServiceImpl) ReportAssignmentError(ctx context.Context, pchannel types.PChannelInfo, assignmentErr error) error {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	var rejected *assignmentDiscoverClient
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// The discover stream can close after it is selected. Retry only a
		// rejected enqueue; an accepted report keeps its existing delivery policy.
		assignment, err := c.getAssignmentDiscoverOrWait(ctx, rejected)
		if err != nil {
			return merr.Wrap(err, "at creating assignment service")
		}
		err = assignment.ReportAssignmentError(ctx, pchannel, assignmentErr)
		if err == nil || !status.AsStreamingError(err).IsOnShutdown() {
			return err
		}
		rejected = assignment
	}
}

// GetReplicateConfigurationOpt is the option for GetReplicateConfiguration.
type GetReplicateConfigurationOpt func(*getReplicateConfigurationOpts)

type getReplicateConfigurationOpts struct {
	freshRead bool
}

// WithFreshRead forces reading the latest state from the coord
// instead of from the local watcher cache.
// This ensures strong consistency after UpdateReplicateConfiguration.
func WithFreshRead() GetReplicateConfigurationOpt {
	return func(o *getReplicateConfigurationOpts) {
		o.freshRead = true
	}
}

// UpdateReplicateConfiguration updates the replicate configuration to the milvus cluster.
func (c *AssignmentServiceImpl) UpdateReplicateConfiguration(ctx context.Context, req *milvuspb.UpdateReplicateConfigurationRequest) error {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	service, err := c.service.GetService(c.ctx)
	if err != nil {
		return err
	}
	_, err = service.UpdateReplicateConfiguration(ctx, &streamingpb.UpdateReplicateConfigurationRequest{
		Configuration: req.GetReplicateConfiguration(),
		ForcePromote:  req.GetForcePromote(),
	})
	return err
}

func (c *AssignmentServiceImpl) GetReplicateConfiguration(ctx context.Context, opts ...GetReplicateConfigurationOpt) (*replicateutil.ConfigHelper, error) {
	if !c.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("assignment service client is closing")
	}
	defer c.lifetime.Done()

	o := &getReplicateConfigurationOpts{}
	for _, opt := range opts {
		opt(o)
	}
	if o.freshRead {
		return c.getFreshReplicateConfiguration(ctx)
	}
	return c.watcher.GetLatestReplicateConfiguration(ctx)
}

// getFreshReplicateConfiguration creates a new temporary watcher and discover client
// to get the latest replicate configuration directly from the coord,
// ensuring strong consistency after UpdateReplicateConfiguration.
func (c *AssignmentServiceImpl) getFreshReplicateConfiguration(ctx context.Context) (*replicateutil.ConfigHelper, error) {
	tmpWatcher := newWatcher()

	service, err := c.service.GetService(ctx)
	if err != nil {
		return nil, err
	}
	streamClient, err := service.AssignmentDiscover(ctx)
	if err != nil {
		return nil, err
	}
	adc := newAssignmentDiscoverClient(tmpWatcher, streamClient)
	defer adc.Close()

	// Cancel the watcher wait if the discover client becomes unavailable.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-adc.Available():
			cancel()
		case <-ctx.Done():
		}
	}()

	return tmpWatcher.GetLatestReplicateConfiguration(ctx)
}

// Close closes the assignment service.
func (c *AssignmentServiceImpl) Close() {
	c.lifetime.SetState(typeutil.LifetimeStateStopped)
	c.cancel()
	c.lifetime.Wait()
	c.workers.Wait()
	c.cond.L.Lock()
	if c.discoverer != nil {
		c.discoverer.Close()
	}
	c.cond.L.Unlock()
}

// getProducerOrWaitProducerReady get producer or wait the new producer is available.
func (c *AssignmentServiceImpl) getAssignmentDiscoverOrWait(ctx context.Context, rejected *assignmentDiscoverClient) (*assignmentDiscoverClient, error) {
	c.cond.L.Lock()
	for c.discoverer == nil || c.discoverer == rejected || !c.discoverer.IsAvailable() {
		if err := c.cond.Wait(ctx); err != nil {
			return nil, err
		}
	}
	discoverer := c.discoverer
	c.cond.L.Unlock()
	return discoverer, nil
}

func (c *AssignmentServiceImpl) resumeLoop() {
	for {
		adc, err := c.swapAssignmentDiscoverClient()
		if err == nil {
			err = c.waitUntilUnavailable(adc)
		}
		if err != nil {
			c.logger.Warn(c.ctx, "stop resuming", mlog.Err(err))
			return
		}
	}
}

// swapAssignmentDiscoverClient swaps the assignment discover client.
func (c *AssignmentServiceImpl) swapAssignmentDiscoverClient() (*assignmentDiscoverClient, error) {
	adc, err := c.createNewAssignmentDiscoverClient()
	if err != nil {
		return nil, err
	}
	c.cond.LockAndBroadcast()
	oldADC := c.discoverer
	c.discoverer = adc
	c.cond.L.Unlock()

	c.logger.Info(c.ctx, "swap assignment discover client")
	if oldADC != nil {
		oldADC.Close()
	}
	c.logger.Info(c.ctx, "old assignment discover client closed")
	return adc, nil
}

// getAssignmentDiscoverClient returns the assignment discover client.
func (c *AssignmentServiceImpl) createNewAssignmentDiscoverClient() (*assignmentDiscoverClient, error) {
	for {
		// Create a new available assignment discover client.
		service, err := c.service.GetService(c.ctx)
		if err != nil {
			return nil, err
		}
		client, err := service.AssignmentDiscover(c.ctx)
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		if err != nil {
			c.logger.Warn(c.ctx, "create a assignment discover stream failed", mlog.Err(err))
			// TODO: backoff
			time.Sleep(50 * time.Millisecond)
			continue
		}
		return newAssignmentDiscoverClient(c.watcher, client), nil
	}
}

func (c *AssignmentServiceImpl) waitUntilUnavailable(adc *assignmentDiscoverClient) error {
	select {
	case <-adc.Available():
		c.logger.Warn(c.ctx, "assignment discover client is unavailable, try to resuming...")
		return nil
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
}
