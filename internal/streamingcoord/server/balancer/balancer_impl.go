package balancer

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/topology"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/internal/util/streamingutil/util"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	versionChecker300 = "<3.0.0-beta"
)

// errVersionWatchDone is an INTERNAL break-signal sentinel used by
// blockUntilRoleGreaterThanVersion to exit the resolver watch callback.
// Never crosses any gRPC boundary.
var errVersionWatchDone = errors.New("done")

// RecoverBalancer recover the balancer working.
func RecoverBalancer(
	ctx context.Context,
	provider ChannelProvider,
) (Balancer, error) {
	policyBuilder := mustGetPolicy(paramtable.Get().StreamingCfg.WALBalancerPolicyName.GetValue())
	policy := policyBuilder.Build()
	logger := resource.Resource().Logger().With(mlog.FieldComponent("balancer"), mlog.String("policy", policyBuilder.Name()))
	policy.SetLogger(logger)

	controller, err := topology.Recover(ctx, resource.Resource().TopologyCatalog(), resource.Resource().IDAllocator().Allocate)
	if err != nil {
		return nil, merr.Wrap(err, "recover WAL replica topologies")
	}
	names := append(slices.Clone(provider.GetInitialChannels()), controller.Channels()...)
	manager, err := channel.RecoverChannelManager(ctx, names...)
	if err != nil {
		return nil, merr.Wrap(err, "recover channel manager")
	}
	manager.SetLogger(resource.Resource().Logger().With(mlog.FieldComponent("channel-manager")))
	ctx, cancel := context.WithCancelCause(context.Background())
	peers := topology.NewPeers(resource.Resource().ReplicaClient().Sync,
		resource.Resource().StreamingNodeManagerClient().Remove, resource.Resource().IDAllocator().Allocate)
	b := &balancerImpl{
		ctx:                    ctx,
		cancel:                 cancel,
		lifetime:               typeutil.NewLifetime(),
		provider:               provider,
		channelMetaManager:     manager,
		controller:             controller,
		peers:                  peers,
		pendingTransfers:       make(map[string]int64),
		policy:                 policy,
		reqCh:                  make(chan *request, 5),
		backgroundTaskNotifier: syncutil.NewAsyncTaskNotifier[struct{}](),
		freezeNodes:            typeutil.NewConcurrentSet[int64](),
		balanceConfigChangedCh: make(chan struct{}, 1),
	}
	b.publishDesiredWriters()
	b.SetLogger(logger)
	if err := manager.MarkStreamingHasEnabled(ctx); err != nil {
		return nil, err
	}
	b.watchBalanceConfigChanges()
	go b.execute()
	return b, nil
}

// balancerImpl is a implementation of Balancer.
type balancerImpl struct {
	controller       *topology.Controller
	pendingTransfers map[string]int64 // serialized balance loop only, while a manual legacy transfer waits or drains
	desiredWriters   atomic.Pointer[map[string]int64]
	peers            *topology.Peers
	mlog.Binder

	ctx                    context.Context
	cancel                 context.CancelCauseFunc
	lifetime               *typeutil.Lifetime
	provider               ChannelProvider
	channelMetaManager     *channel.ChannelManager
	policy                 Policy                                // policy is the balance policy, TODO: should be dynamic in future.
	reqCh                  chan *request                         // reqCh is the request channel, send the operation to background task.
	backgroundTaskNotifier *syncutil.AsyncTaskNotifier[struct{}] // backgroundTaskNotifier is used to conmunicate with the background task.
	freezeNodes            *typeutil.ConcurrentSet[int64]        // freezeNodes is the nodes that will be frozen, no more wal will be assigned to these nodes and wal will be removed from these nodes.
	balanceConfigChangedCh chan struct{}
	unwatchBalanceConfig   func()
}

func (b *balancerImpl) watchBalanceConfigChanges() {
	params := paramtable.Get()
	cfg := &params.StreamingCfg
	handler := config.NewHandler("streamingcoord.balancer.config", func(_ *config.Event) {
		// Config writes can run on the balance loop itself. Coalesce notifications
		// without waiting for the loop, which reads the effective values on wakeup.
		select {
		case b.balanceConfigChangedCh <- struct{}{}:
		default:
		}
	})
	params.Watch(cfg.PrimaryResourceGroup.Key, handler)
	params.Watch(cfg.WALBalancerPolicyAllowRebalance.Key, handler)
	b.unwatchBalanceConfig = func() {
		params.Unwatch(cfg.PrimaryResourceGroup.Key, handler)
		params.Unwatch(cfg.WALBalancerPolicyAllowRebalance.Key, handler)
	}
}

// RegisterStreamingEnabledNotifier registers a notifier into the balancer.
func (b *balancerImpl) RegisterStreamingEnabledNotifier(notifier *syncutil.AsyncTaskNotifier[struct{}]) {
	b.channelMetaManager.RegisterStreamingEnabledNotifier(notifier)
}

func (b *balancerImpl) GetLatestChannelAssignment() (*WatchChannelAssignmentsCallbackParam, error) {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	return b.channelMetaManager.GetLatestChannelAssignment()
}

// ReplicateRole returns the replicate role of the balancer.
func (b *balancerImpl) ReplicateRole() replicateutil.Role {
	return b.channelMetaManager.ReplicateRole()
}

// GetAllStreamingNodes fetches all streaming node info with resource group (including frozen nodes).
func (b *balancerImpl) GetAllStreamingNodes(ctx context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
	return resource.Resource().StreamingNodeManagerClient().GetAllStreamingNodes(ctx)
}

// GetAvailableStreamingNodes fetches streaming node info with resource group excluding frozen nodes.
func (b *balancerImpl) GetAvailableStreamingNodes(ctx context.Context) (map[int64]*types.StreamingNodeInfoWithResourceGroup, error) {
	nodes, err := resource.Resource().StreamingNodeManagerClient().GetAllStreamingNodes(ctx)
	if err != nil {
		return nil, err
	}

	filtered := make(map[int64]*types.StreamingNodeInfoWithResourceGroup, len(nodes))
	for nodeID, info := range nodes {
		if !b.freezeNodes.Contain(nodeID) {
			filtered[nodeID] = info
		}
	}
	return filtered, nil
}

// ConfirmPrimaryResourceGroupReady returns nil iff every RW pchannel is currently
// assigned to a streaming node that belongs to the configured primary resource group.
// If streaming.primaryResourceGroup is not configured, returns nil.
func (b *balancerImpl) ConfirmPrimaryResourceGroupReady(ctx context.Context) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	primaryRG := paramtable.Get().StreamingCfg.PrimaryResourceGroup.GetValue()
	if primaryRG == "" {
		return nil
	}
	nodes, err := b.GetAllStreamingNodes(ctx)
	if err != nil {
		return err
	}
	assignment, err := b.channelMetaManager.GetLatestChannelAssignment()
	if err != nil {
		return err
	}
	for _, ch := range assignment.PChannelView.Channels {
		// Relations omits unassigned channels during an empty-topology drain.
		if ch.ChannelInfo().AccessMode != types.AccessModeRW {
			continue
		}
		if !ch.IsAssigned() {
			return merr.WrapErrServiceUnavailableMsg("pchannel %s has no confirmed writer", ch.Name())
		}
		node, ok := nodes[ch.CurrentServerID()]
		if !ok {
			return status.NewInner("pchannel %s: assigned node %d not found in streaming nodes",
				ch.Name(), ch.CurrentServerID())
		}
		if node.ResourceGroup != primaryRG {
			return status.NewInner("pchannel %s still on rg=%s, expected primary rg=%s (WAL migration in progress)",
				ch.Name(), node.ResourceGroup, primaryRG)
		}
	}
	return nil
}

// GetLatestWALLocated returns the server id of the node that the wal of the vChannel is located.
func (b *balancerImpl) GetLatestWALLocated(ctx context.Context, pchannel string) (int64, bool) {
	if id, ok := b.channelMetaManager.GetLatestWALLocated(ctx, pchannel); ok {
		return id, true
	}
	// DataCoord may receive recovery flushes before the writer finishes opening.
	id := (*b.desiredWriters.Load())[pchannel]
	return id, id > 0
}

func (b *balancerImpl) publishDesiredWriters() {
	desired := b.controller.DesiredWriters()
	b.desiredWriters.Store(&desired)
}

// WaitUntilSchemaDropReady waits until every Proxy can attach schema version
// to insert messages, so schema-drop DDL cannot race with legacy writes.
func (b *balancerImpl) WaitUntilSchemaDropReady(ctx context.Context) error {
	if b.channelMetaManager.IsStreamingVersionAtLeast(channel.StreamingVersion300) {
		return nil
	}
	if err := b.blockUntilRoleGreaterThanVersion(ctx, typeutil.ProxyRole, versionChecker300); err != nil {
		return err
	}
	return b.channelMetaManager.MarkStreamingVersion(ctx, channel.StreamingVersion300)
}

// WatchChannelAssignments watches the balance result.
func (b *balancerImpl) WatchChannelAssignments(ctx context.Context, cb WatchChannelAssignmentsCallback) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, b.ctx)
	defer cancel()
	return b.channelMetaManager.WatchAssignmentResult(ctx, cb)
}

// UpdateReplicateConfiguration updates the replicate configuration.
func (b *balancerImpl) UpdateReplicateConfiguration(ctx context.Context, result message.BroadcastResultAlterReplicateConfigMessageV2) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, b.ctx)
	defer cancel()

	if err := b.channelMetaManager.UpdateReplicateConfiguration(ctx, result); err != nil {
		return err
	}
	return nil
}

// AllocVirtualChannels allocates virtual channels for a collection.
func (b *balancerImpl) AllocVirtualChannels(ctx context.Context, param AllocVChannelParam) ([]string, error) {
	return b.channelMetaManager.AllocVirtualChannels(ctx, param)
}

// UpdateBalancePolicy update the balance policy.
func (b *balancerImpl) UpdateBalancePolicy(ctx context.Context, req *types.UpdateWALBalancePolicyRequest) (*types.UpdateWALBalancePolicyResponse, error) {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, b.ctx)
	defer cancel()
	resp, err := b.sendRequestAndWaitFinish(ctx, newOpUpdateBalancePolicy(ctx, req))
	if err != nil {
		return nil, err
	}
	return resp.(*types.UpdateWALBalancePolicyResponse), nil
}

// MarkAsUnavailable mark the pchannels as unavailable.
func (b *balancerImpl) MarkAsUnavailable(ctx context.Context, pChannels []types.PChannelInfo) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, b.ctx)
	defer cancel()
	_, err := b.sendRequestAndWaitFinish(ctx, newOpMarkAsUnavailable(ctx, pChannels))
	return err
}

// Trigger trigger a re-balance.
func (b *balancerImpl) Trigger(ctx context.Context) error {
	if !b.lifetime.Add(typeutil.LifetimeStateWorking) {
		return status.NewOnShutdownError("balancer is closing")
	}
	defer b.lifetime.Done()

	ctx, cancel := contextutil.MergeContext(ctx, b.ctx)
	defer cancel()
	_, err := b.sendRequestAndWaitFinish(ctx, newOpTrigger(ctx))
	return err
}

// sendRequestAndWaitFinish send a request to the background task and wait for it to finish.
func (b *balancerImpl) sendRequestAndWaitFinish(ctx context.Context, newReq *request) (any, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case b.reqCh <- newReq:
	}
	resp, err := newReq.future.GetWithContext(ctx)
	if err != nil {
		return nil, err
	}
	return resp.resp, resp.err
}

// Close close the balancer.
func (b *balancerImpl) Close() {
	if b.unwatchBalanceConfig != nil {
		b.unwatchBalanceConfig()
	}
	b.lifetime.SetState(typeutil.LifetimeStateStopped)
	b.provider.Close()
	// cancel all watch opeartion by context.
	b.cancel(ErrBalancerClosed)
	b.lifetime.Wait()

	b.backgroundTaskNotifier.Cancel()
	b.backgroundTaskNotifier.BlockUntilFinish()
	b.peers.Close()
}

// execute the balancer.
func (b *balancerImpl) execute() {
	b.Logger().Info(b.backgroundTaskNotifier.Context(), "balancer start to execute")
	defer func() {
		b.backgroundTaskNotifier.Finish(struct{}{})
		b.Logger().Info(b.backgroundTaskNotifier.Context(), "balancer execute finished")
	}()

	if err := b.blockUntilExpectedInitialStreamingNodeNumReached(b.backgroundTaskNotifier.Context()); err != nil {
		b.Logger().Warn(b.backgroundTaskNotifier.Context(), "fail to block until expected initial streaming node number reached", mlog.Err(err))
		return
	}

	balanceTimer := typeutil.NewBackoffTimer(&backoffConfigFetcher{})
	nodeChanged, err := resource.Resource().StreamingNodeManagerClient().WatchNodeChanged(b.backgroundTaskNotifier.Context())
	if err != nil {
		b.Logger().Warn(b.backgroundTaskNotifier.Context(), "fail to watch node changed", mlog.Err(err))
		return
	}
	statsManager, err := channel.StaticPChannelStatsManager.GetWithContext(b.backgroundTaskNotifier.Context())
	if err != nil {
		b.Logger().Warn(b.backgroundTaskNotifier.Context(), "fail to get pchannel stats manager", mlog.Err(err))
		return
	}
	channelChanged := statsManager.WatchAtChannelCountChanged()

	for {
		// Wait for next balance trigger.
		// Maybe trigger by timer or by request.
		nextTimer, nextBalanceInterval := balanceTimer.NextTimer()
		b.Logger().Info(b.backgroundTaskNotifier.Context(), "balance wait", mlog.Duration("nextBalanceInterval", nextBalanceInterval))
		select {
		case <-b.backgroundTaskNotifier.Context().Done():
			return
		case newReq := <-b.reqCh:
			newReq.apply(b)
			b.applyAllRequest()
		case <-nextTimer:
			// balance triggered by timer.
		case _, ok := <-nodeChanged:
			if !ok {
				return // nodeChanged is only closed if context cancel.
				// in other word, balancer is closed.
			}
			// trigger the watch update.
			b.channelMetaManager.TriggerWatchUpdate()
			// balance triggered by new streaming node changed.
		case <-b.peers.Changed():
			// A node reported a new inventory.
		case <-b.controller.RetryTimer():
			// Reissue the desired topology while replicas are converging.
		case <-channelChanged.WaitChan():
			// balance triggered by channel changed.
			channelChanged.Sync()
		case <-b.balanceConfigChangedCh:
			cfg := &paramtable.Get().StreamingCfg
			b.Logger().Info(
				b.backgroundTaskNotifier.Context(),
				"balance triggered by config change",
				mlog.String("primaryResourceGroup", cfg.PrimaryResourceGroup.GetValue()),
				mlog.Bool("allowRebalance", cfg.WALBalancerPolicyAllowRebalance.GetAsBool()),
			)
		case newChannels, ok := <-b.provider.NewIncomingChannels():
			if !ok {
				return
			}
			if err := b.channelMetaManager.AddPChannels(b.backgroundTaskNotifier.Context(), newChannels); err != nil {
				b.Logger().Warn(b.backgroundTaskNotifier.Context(), "failed to add dynamic channels", mlog.Err(err), mlog.Strings("channels", newChannels))
			}
			// new pchannels added dynamically, trigger rebalance
		}
		if err := b.balanceUntilNoChanged(b.backgroundTaskNotifier.Context()); err != nil {
			if b.backgroundTaskNotifier.Context().Err() != nil {
				// balancer is closed.
				return
			}
			b.Logger().Warn(b.backgroundTaskNotifier.Context(), "fail to apply balance, start a backoff...", mlog.Err(err))
			balanceTimer.EnableBackoff()
			continue
		}
		b.Logger().Info(b.backgroundTaskNotifier.Context(), "apply balance success")
		balanceTimer.DisableBackoff()
	}
}

// blockUntilExpectedInitialStreamingNodeNumReached block until the expected initial streaming node number is reached.
func (b *balancerImpl) blockUntilExpectedInitialStreamingNodeNumReached(ctx context.Context) error {
	if b.channelMetaManager.IsStreamingEnabledOnce() {
		b.Logger().Info(ctx, "streaming has been enabled once, skip waiting initial streaming node number reached")
		return nil
	}

	expectedInitialStreamingNodeNum := paramtable.Get().StreamingCfg.WALBalancerExpectedInitialStreamingNodeNum.GetAsInt()
	if expectedInitialStreamingNodeNum <= 0 {
		b.Logger().Info(ctx, "no expected initial streaming node number, skip waiting initial streaming node number reached")
		return nil
	}
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	logger := b.Logger().With(mlog.Int("expectedInitialStreamingNodeNum", expectedInitialStreamingNodeNum))
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			nodes, err := resource.Resource().StreamingNodeManagerClient().GetAllStreamingNodes(ctx)
			if err != nil {
				logger.Warn(ctx, "fail to get all streaming nodes, ignore the error and continue to wait...", mlog.Err(err))
				continue
			}
			if len(nodes) >= expectedInitialStreamingNodeNum {
				logger.Info(ctx, "expected initial streaming node number reached, stop waiting...", mlog.Int("streamingNodeNum", len(nodes)))
				return nil
			}
			logger.Info(ctx, "streaming node number is not enough, continue to wait...", mlog.Int("streamingNodeNum", len(nodes)))
		}
	}
}

// blockUntilRoleGreaterThanVersion blocks until every session of the role is outside versionChecker.
func (b *balancerImpl) blockUntilRoleGreaterThanVersion(ctx context.Context, role string, versionChecker string) error {
	logger := b.Logger().With(mlog.String("role", role))
	logger.Info(ctx, "start to wait that the nodes is greater than version", mlog.String("version", versionChecker))
	rb := resolver.NewSessionBuilder(resource.Resource().ETCD(),
		discoverer.OptSDPrefix(sessionutil.GetSessionPrefixByRole(role)),
		discoverer.OptSDVersionRange(versionChecker))
	defer rb.Close()

	r := rb.Resolver()
	err := r.Watch(ctx, func(vs resolver.VersionedState) error {
		if len(vs.Sessions()) == 0 {
			return errVersionWatchDone
		}
		logger.Info(ctx, "session changes", mlog.Int("sessionCount", len(vs.Sessions())))
		return nil
	})
	if err != nil && !errors.Is(err, errVersionWatchDone) {
		logger.Info(ctx, "fail to wait that the nodes is greater than version", mlog.String("version", versionChecker), mlog.Err(err))
		return err
	}
	logger.Info(ctx, "all nodes is greater than version when watching", mlog.String("version", versionChecker))
	return nil
}

// applyAllRequest apply all request in the request channel.
func (b *balancerImpl) applyAllRequest() {
	for {
		select {
		case newReq := <-b.reqCh:
			newReq.apply(b)
		default:
			return
		}
	}
}

// balanceUntilNoChanged try to balance until there's changed.
func (b *balancerImpl) balanceUntilNoChanged(ctx context.Context) error {
	for {
		layoutChanged, err := b.balance(ctx)
		if err != nil {
			return err
		}
		if !layoutChanged {
			return nil
		}
	}
}

// Trigger a balance of layout.
// Return a nil chan to avoid
// Return a channel to notify the balance trigger again.
func (b *balancerImpl) balance(ctx context.Context) (bool, error) {
	return b.balanceWithTargets(ctx, nil)
}

func (b *balancerImpl) balanceWithTargets(ctx context.Context, requested map[types.ChannelID]types.PChannelInfoAssigned) (bool, error) {
	if err := b.controller.ReloadIfStale(ctx); err != nil {
		return false, err
	}
	b.publishDesiredWriters()
	nodes, err := b.placementNodes(ctx)
	if err != nil {
		return false, err
	}
	// Always drive peer reconciliation, even without a placement candidate.
	// Request suppresses publication after an uncertain catalog write.
	defer b.peers.Broadcast(b.ctx, nodes.live, nodes.legacy, b.controller)
	reports := b.peers.Reports()
	desired, confirmed := b.controller.Writers(nodes.live, reports)
	b.channelMetaManager.ObserveWriters(confirmed)
	nodeStatus, err := b.writerCandidates(ctx, nodes)
	if err != nil {
		return false, err
	}
	for name, target := range b.pendingTransfers {
		if id := desired[name]; nodeStatus[target] == nil || (nodes.live[id] != nil && !nodes.legacy[id]) {
			delete(b.pendingTransfers, name)
		}
	}
	for _, route := range requested {
		if nodeStatus[route.Node.ServerID] == nil {
			return false, merr.WrapErrServiceUnavailable("requested WAL transfer destination left")
		}
	}
	// A healthy legacy primary group can have no eligible destinations.
	// Keep serving the existing writers and still drive the inventory barrier.
	if len(nodeStatus) == 0 {
		return false, nil
	}
	layout := generateCurrentLayout(b.channelMetaManager.CurrentPChannelsView(), nodeStatus, desired, types.AccessModeRW)
	next, err := b.policy.Balance(layout)
	if err != nil {
		return false, err
	}
	targets := make(map[string]int64, len(next.ChannelAssignment))
	for id, assigned := range next.ChannelAssignment {
		targets[id.Name] = assigned.Node.ServerID
	}
	pinned := make(map[string]bool, len(requested)+len(b.pendingTransfers))
	for name, target := range b.pendingTransfers {
		targets[name] = target
		pinned[name] = true
	}
	for id, route := range requested {
		targets[id.Name] = route.Node.ServerID
		pinned[id.Name] = true
	}
	err = b.controller.Plan(ctx, targets, pinned, nodes.eligible, nodes.live, nodes.legacy, reports)
	b.publishDesiredWriters()
	// A plan can persist some channels before another channel's CAS fails.
	after := *b.desiredWriters.Load()
	// Withdraw closed legacy routes before Broadcast starts Remove. Otherwise
	// a second manual transfer can still select the draining source.
	before := len(confirmed)
	for name, route := range confirmed {
		if nodes.legacy[route.Node.ServerID] && after[name] == 0 {
			delete(confirmed, name)
		}
	}
	if len(confirmed) != before {
		b.channelMetaManager.ObserveWriters(confirmed)
	}
	// Keep queued destinations across source session loss and empty grants.
	for name := range pinned {
		if id := after[name]; nodes.live[id] != nil && !nodes.legacy[id] {
			delete(b.pendingTransfers, name)
		} else {
			b.pendingTransfers[name] = targets[name]
		}
	}
	return false, err
}

type placementNodes struct {
	live, eligible map[int64]*types.StreamingNodeInfoWithResourceGroup
	legacy         map[int64]bool
}

func (b *balancerImpl) placementNodes(ctx context.Context) (*placementNodes, error) {
	// Registrations determine liveness and placement eligibility. Sync reports confirm writer grants.
	sessions, _, err := resource.Resource().Session().GetSessions(ctx, typeutil.StreamingNodeRole)
	if err != nil {
		return nil, err
	}
	live := make(map[int64]*types.StreamingNodeInfoWithResourceGroup, len(sessions))
	eligible := make(map[int64]*types.StreamingNodeInfoWithResourceGroup, len(sessions))
	legacy := make(map[int64]bool)
	for _, s := range sessions {
		rg := s.GetResourceGroupName()
		if rg == "" {
			rg = common.DefaultResourceGroupName
		}
		node := &types.StreamingNodeInfoWithResourceGroup{StreamingNodeInfo: types.StreamingNodeInfo{ServerID: s.ServerID, Address: s.Address}, ResourceGroup: rg}
		live[s.ServerID] = node
		if !util.IsWALReplicaCapableVersion(s.SessionRaw.Version) {
			legacy[s.ServerID] = true
		} else if !s.Stopping && !b.freezeNodes.Contain(s.ServerID) {
			eligible[s.ServerID] = node
		}
	}
	return &placementNodes{live: live, eligible: eligible, legacy: legacy}, nil
}

func (b *balancerImpl) writerCandidates(ctx context.Context, nodes *placementNodes) (map[int64]*types.StreamingNodeStatus, error) {
	nodeStatus, err := b.fetchStreamingNodeStatus(ctx, paramtable.Get().StreamingCfg.PrimaryResourceGroup.GetValue())
	if err != nil {
		return nil, err
	}
	for id, s := range nodeStatus {
		if nodes.eligible[id] == nil || !s.IsHealthy() {
			delete(nodeStatus, id)
		}
	}
	return nodeStatus, nil
}

// fetchStreamingNodeStatus fetch the streaming node status.
func (b *balancerImpl) fetchStreamingNodeStatus(ctx context.Context, rgName string) (map[int64]*types.StreamingNodeStatus, error) {
	nodeStatus, err := resource.Resource().StreamingNodeManagerClient().CollectAllStatus(ctx, rgName)
	if err != nil {
		return nil, merr.Wrap(err, "fail to collect all status")
	}

	// clean up the freeze node that has been removed from session.
	// Use the full session view (all resource groups) instead of nodeStatus:
	// nodeStatus only contains nodes of the primary/fallback resource group
	// (see CollectAllStatus), so a frozen node in
	// another resource group would otherwise be wrongly unfrozen.
	// Run before marking frozen nodes below so the marking uses the
	// post-cleanup freeze set. Non-fatal: a transient failure to get the
	// session view must not abort the whole balance round, so skip the
	// cleanup this round and log a warning instead.
	allNodes, err := b.GetAllStreamingNodes(ctx)
	if err != nil {
		b.Logger().Warn(ctx, "fail to get all streaming nodes, skip freeze cleanup this round", mlog.Err(err))
	} else {
		b.freezeNodes.Range(func(serverID int64) bool {
			if _, ok := allNodes[serverID]; !ok {
				b.Logger().Info(ctx, "freeze node has been removed from session", mlog.Int64("serverID", serverID))
				b.freezeNodes.Remove(serverID)
			}
			return true
		})
	}

	// mark the frozen node as frozen in the node status.
	for _, node := range nodeStatus {
		if b.freezeNodes.Contain(node.ServerID) && node.IsHealthy() {
			node.Err = types.ErrFrozen
		}
	}

	// File resources are prepared by each SN consumer through the pull path.
	// QN push acknowledgments do not describe whether an SN can own a WAL.
	return nodeStatus, nil
}

// generateCurrentLayout combines confirmed writer locations with node capacity and WAL metrics.
func generateCurrentLayout(view *channel.PChannelView, allNodesStatus map[int64]*types.StreamingNodeStatus, desiredWriters map[string]int64, accessMode types.AccessMode) CurrentLayout {
	channelsToNodes := make(map[types.ChannelID]int64, len(view.Channels))
	channels := make(map[channel.ChannelID]types.PChannelInfo, len(view.Channels))
	expectedAccessMode := make(map[types.ChannelID]types.AccessMode, len(view.Channels))
	pending := typeutil.NewSet[types.ChannelID]()

	for id, meta := range view.Channels {
		expectedAccessMode[id] = accessMode
		channels[id] = meta.ChannelInfo()
		// Count a handoff against its destination while the old writer is still
		// serving or the successor has yet to report RW. Other channels may still move.
		if target := desiredWriters[id.Name]; target != 0 && (!meta.IsAssigned() || target != meta.CurrentServerID()) {
			if node := allNodesStatus[target]; node != nil && node.IsHealthy() {
				channelsToNodes[id] = target
				pending.Insert(id)
				continue
			}
		}
		if !meta.IsAssigned() {
			// dead or expired relationship.
			mlog.Warn(context.TODO(), "channel is not assigned to any server",
				mlog.Stringer("channel", id),
				mlog.Int64("term", meta.CurrentTerm()),
				mlog.Int64("serverID", meta.CurrentServerID()),
				mlog.String("state", meta.State().String()),
			)
			continue
		}
		if nodeStatus, ok := allNodesStatus[meta.CurrentServerID()]; ok && nodeStatus.IsHealthy() {
			channelsToNodes[id] = meta.CurrentServerID()
		} else {
			// dead or expired relationship.
			mlog.Warn(context.TODO(), "channel of current server id is not healthy or not alive",
				mlog.Stringer("channel", id),
				mlog.Int64("term", meta.CurrentTerm()),
				mlog.Int64("serverID", meta.CurrentServerID()),
				mlog.Err(nodeStatus.ErrorOfNode()),
			)
		}
	}
	allNodesInfo := make(map[int64]types.StreamingNodeStatus, len(allNodesStatus))
	for serverID, nodeStatus := range allNodesStatus {
		// filter out the unhealthy nodes.
		if nodeStatus.IsHealthy() {
			allNodesInfo[serverID] = *nodeStatus
		}
	}
	return CurrentLayout{
		Config:             newCommonBalancePolicyConfig(),
		Channels:           channels,
		Stats:              view.Stats,
		AllNodesInfo:       allNodesInfo,
		ChannelsToNodes:    channelsToNodes,
		PendingWriters:     pending,
		ExpectedAccessMode: expectedAccessMode,
	}
}

type backoffConfigFetcher struct{}

func (f *backoffConfigFetcher) BackoffConfig() typeutil.BackoffConfig {
	return typeutil.BackoffConfig{
		InitialInterval: paramtable.Get().StreamingCfg.WALBalancerBackoffInitialInterval.GetAsDurationByParse(),
		Multiplier:      paramtable.Get().StreamingCfg.WALBalancerBackoffMultiplier.GetAsFloat(),
		MaxInterval:     paramtable.Get().StreamingCfg.WALBalancerBackoffMaxInterval.GetAsDurationByParse(),
	}
}

func (f *backoffConfigFetcher) DefaultInterval() time.Duration {
	return paramtable.Get().StreamingCfg.WALBalancerTriggerInterval.GetAsDurationByParse()
}
