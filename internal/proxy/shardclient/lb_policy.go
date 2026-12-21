// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shardclient

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/querycoordv2/params"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v2/log"
	"github.com/milvus-io/milvus/pkg/v2/metrics"
	"github.com/milvus-io/milvus/pkg/v2/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v2/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
	"github.com/milvus-io/milvus/pkg/v2/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v2/util/retry"
	"github.com/milvus-io/milvus/pkg/v2/util/typeutil"
)

type ExecuteFunc func(context.Context, UniqueID, types.QueryNodeClient, string) error

type ChannelWorkload struct {
	Db              string
	CollectionName  string
	CollectionID    int64
	Channel         string
	Nq              int64
	Exec            ExecuteFunc
	PreferredNodeID int64
	// StatsClass groups the requests whose outcomes say the same thing about a
	// replica: the request kind and consistency level, e.g. "search/Strong".
	// Balancers that learn from outcomes keep statistics per channel and class.
	StatsClass string
	// Hedgeable allows a concurrent speculative attempt. Exec must publish
	// through CommitAttempt. Hedging and overload failover share one extra slot.
	Hedgeable bool
	// OverloadRetryable allows one serial failover after an overload refusal,
	// without allowing concurrent execution. Exec must not publish partial
	// results or perform writes before returning an overload error.
	OverloadRetryable bool
}

type CollectionWorkLoad struct {
	// SkipChannel omits requery channels with no hits before replica selection.
	SkipChannel    func(string) bool
	Db             string
	CollectionName string
	CollectionID   int64
	Nq             int64
	Exec           ExecuteFunc
	PreferredNodes map[string]int64
	// StatsClass and Hedgeable: see ChannelWorkload.
	StatsClass        string
	Hedgeable         bool
	OverloadRetryable bool
	// ReadOnly tells that the channels only read. Once one channel of a
	// read-only workload has failed, Execute cancels the others; a workload
	// that writes keeps every channel running, see Execute.
	ReadOnly bool
}

type LBPolicy interface {
	Execute(ctx context.Context, workload CollectionWorkLoad) error
	ExecuteOneChannel(ctx context.Context, workload CollectionWorkLoad) error
	ExecuteWithRetry(ctx context.Context, workload ChannelWorkload) error
	UpdateCostMetrics(node int64, cost *internalpb.CostAggregation)
	Start(ctx context.Context)
	Close()
}

const (
	RoundRobin      = "round_robin"
	LookAside       = "look_aside"
	LatencyWeighted = "latency_weighted"
)

type LBPolicyImpl struct {
	getBalancer    func() LBBalancer
	clientMgr      ShardClientMgr
	balancerMap    map[string]LBBalancer
	hedging        *hedgeTracker
	retryOnReplica int
}

func NewLBPolicyImpl(clientMgr ShardClientMgr) *LBPolicyImpl {
	balancerMap := make(map[string]LBBalancer)
	balancerMap[LookAside] = NewLookAsideBalancer(clientMgr)
	balancerMap[RoundRobin] = NewRoundRobinBalancer()
	balancerMap[LatencyWeighted] = NewLatencyWeightedBalancer(clientMgr)

	getBalancer := func() LBBalancer {
		balancePolicy := params.Params.ProxyCfg.ReplicaSelectionPolicy.GetValue()
		if _, ok := balancerMap[balancePolicy]; !ok {
			return balancerMap[LookAside]
		}
		return balancerMap[balancePolicy]
	}

	retryOnReplica := paramtable.Get().ProxyCfg.RetryTimesOnReplica.GetAsInt()

	return &LBPolicyImpl{
		getBalancer:    getBalancer,
		clientMgr:      clientMgr,
		balancerMap:    balancerMap,
		hedging:        newHedgeTracker(),
		retryOnReplica: retryOnReplica,
	}
}

func (lb *LBPolicyImpl) Start(ctx context.Context) {
	for _, lb := range lb.balancerMap {
		lb.Start(ctx)
	}
	lb.hedging.Start(ctx)
}

// GetShard will retry until ctx done, except the collection is not loaded.
// return all replicas of shard from cache if withCache is true, otherwise return shard leaders from coord.
func (lb *LBPolicyImpl) GetShard(ctx context.Context, dbName string, collName string, collectionID int64, channel string, withCache bool) ([]NodeInfo, error) {
	var shardLeaders []NodeInfo
	err := retry.Handle(ctx, func() (bool, error) {
		var err error
		shardLeaders, err = lb.clientMgr.GetShard(ctx, withCache, dbName, collName, collectionID, channel)
		return !errors.Is(err, merr.ErrCollectionNotLoaded), err
	})
	return shardLeaders, err
}

// GetShardLeaderList will retry until ctx done, except the collection is not loaded.
// return all shard(channel) from cache if withCache is true, otherwise return shard leaders from coord.
func (lb *LBPolicyImpl) GetShardLeaderList(ctx context.Context, dbName string, collName string, collectionID int64, withCache bool) ([]string, error) {
	var ret []string
	err := retry.Handle(ctx, func() (bool, error) {
		var err error
		ret, err = lb.clientMgr.GetShardLeaderList(ctx, dbName, collName, collectionID, withCache)
		return !errors.Is(err, merr.ErrCollectionNotLoaded), err
	})
	return ret, err
}

// statsKey is the key outcome-learning balancers keep statistics under: the
// channel, and the request class when set.
func statsKey(workload ChannelWorkload) string {
	if workload.StatsClass == "" {
		return workload.Channel
	}
	return workload.Channel + "|" + workload.StatsClass
}

func recordPreferredNodeSelection(status string) {
	metrics.ProxyShardLeaderPreferredNodeCount.WithLabelValues(
		status,
	).Inc()
}

func preferredNodeID(workload CollectionWorkLoad, channel string) int64 {
	if workload.PreferredNodes == nil {
		return 0
	}
	nodeID := workload.PreferredNodes[channel]
	if nodeID == 0 {
		recordPreferredNodeSelection(metrics.PreferredNodeMissLabel)
	}
	return nodeID
}

// snapshotBalancer captures the accounting owner for this request.
func snapshotBalancer(balancer LBBalancer) (LBBalancer, *LatencyWeightedBalancer) {
	lw, _ := balancer.(*LatencyWeightedBalancer)
	return balancer, lw
}

func (lb *LBPolicyImpl) selectNode(ctx context.Context, balancer LBBalancer, workload ChannelWorkload, excludeNodes *typeutil.UniqueSet) (NodeInfo, bool, error) {
	balancer, lw := snapshotBalancer(balancer)
	node, selected, _, err := lb.selectNodeWithPolicy(ctx, balancer, lw, workload, excludeNodes)
	return node, selected, err
}

// selectNodeWithPolicy returns the leader snapshot used for selection, including
// any refresh, so overload failover can reuse it without another lookup. Hedge
// execution performs its lookup asynchronously before calling selectCandidate.
func (lb *LBPolicyImpl) selectNodeWithPolicy(ctx context.Context, balancer LBBalancer, lw *LatencyWeightedBalancer, workload ChannelWorkload, excludeNodes *typeutil.UniqueSet) (NodeInfo, bool, []NodeInfo, error) {
	trySelectNode := func(withCache bool) (NodeInfo, bool, []NodeInfo, error) {
		leaders, err := lb.GetShard(ctx, workload.Db, workload.CollectionName, workload.CollectionID, workload.Channel, withCache)
		if err != nil {
			return NodeInfo{}, false, nil, err
		}
		if !withCache && len(leaders) > 0 && !hasAvailableUntriedLeader(leaders, excludeNodes, balancer, lw, workload.PreferredNodeID) {
			excludeNodes.Clear()
		}
		node, selected, err := lb.selectCandidate(ctx, balancer, lw, workload, leaders, excludeNodes, false)
		return node, selected, leaders, err
	}
	node, selected, leaders, err := trySelectNode(true)
	if err != nil {
		return trySelectNode(false)
	}
	return node, selected, leaders, nil
}

// selectCandidate never performs a coordinator RPC or clears exclusions. Its
// selection and workload reservation both belong to the calling goroutine.
func (lb *LBPolicyImpl) selectCandidate(ctx context.Context, balancer LBBalancer, lw *LatencyWeightedBalancer, workload ChannelWorkload, shardLeaders []NodeInfo, excludeNodes *typeutil.UniqueSet, forHedge bool) (_ NodeInfo, _ bool, err error) {
	log := log.Ctx(ctx).With(zap.Int64("collectionID", workload.CollectionID), zap.String("channelName", workload.Channel))
	candidateNodes := make(map[int64]NodeInfo)
	serviceableNodes := make(map[int64]NodeInfo)
	defer func() {
		if err != nil {
			candidatesInStr := lo.Map(shardLeaders, func(node NodeInfo, _ int) string {
				return node.String()
			})
			serviceableNodesInStr := lo.Map(lo.Values(serviceableNodes), func(node NodeInfo, _ int) string {
				return node.String()
			})
			log.Warn("failed to select shard",
				zap.Int64s("excluded", excludeNodes.Collect()),
				zap.String("candidates", strings.Join(candidatesInStr, ", ")),
				zap.String("serviceableNodes", strings.Join(serviceableNodesInStr, ", ")),
				zap.Error(err))
		}
	}()

	// Filter nodes based on excludeNodes
	for _, node := range shardLeaders {
		if !excludeNodes.Contain(node.NodeID) {
			if node.Serviceable {
				serviceableNodes[node.NodeID] = node
			}
			candidateNodes[node.NodeID] = node
		}
	}
	if len(candidateNodes) == 0 {
		err = merr.WrapErrChannelNotAvailable(workload.Channel, "no available shard leaders")
		return NodeInfo{}, false, err
	}

	if preferredNode, ok := serviceableNodes[workload.PreferredNodeID]; ok {
		recordPreferredNodeSelection(metrics.PreferredNodeHitLabel)
		return preferredNode, false, nil
	} else if workload.PreferredNodeID != 0 {
		recordPreferredNodeSelection(metrics.PreferredNodeUnavailableLabel)
	}

	balancer.RegisterNodeInfo(lo.Values(candidateNodes))

	// prefer serviceable nodes
	nodes := lo.Keys(candidateNodes)
	if len(serviceableNodes) > 0 {
		nodes = lo.Keys(serviceableNodes)
	}
	var targetNodeID int64
	if lw != nil {
		if len(shardLeaders) == 1 && len(nodes) == 1 {
			if !lw.isNodeAvailable(nodes[0]) {
				err = merr.WrapErrServiceUnavailable("all available nodes are unreachable")
				return NodeInfo{}, false, err
			}
			return candidateNodes[nodes[0]], false, nil
		}
		targetNodeID, err = lw.SelectNodeForKey(ctx, statsKey(workload), nodes)
	} else if roundRobin, ok := balancer.(*RoundRobinBalancer); ok && forHedge {
		targetNodeID = roundRobin.selectHedgeNode(nodes)
	} else {
		targetNodeID, err = balancer.SelectNode(ctx, nodes, workload.Nq)
	}
	if err != nil {
		return NodeInfo{}, false, err
	}

	if _, ok := candidateNodes[targetNodeID]; !ok {
		err = merr.WrapErrNodeNotAvailable(targetNodeID)
		return NodeInfo{}, false, err
	}

	return candidateNodes[targetNodeID], true, nil
}

// selectAfterOverload uses the request's latest selection snapshot. No cache lookup
// occurs here: even a cache-preferred lookup refreshes on a miss. The captured
// balancer still checks heartbeat health and the request's routing scope.
func (lb *LBPolicyImpl) selectAfterOverload(ctx context.Context, balancer LBBalancer, lw *LatencyWeightedBalancer, workload ChannelWorkload, leaders []NodeInfo, excluded *typeutil.UniqueSet) (NodeInfo, bool, error) {
	// Failover candidates must pass the captured balancer's health check.
	workload.PreferredNodeID = 0
	return lb.selectCandidate(ctx, balancer, lw, workload, leaders, excluded, false)
}

const (
	replicaRecoveryInitialBackoff = 200 * time.Millisecond
	replicaRecoveryMaxBackoff     = 3 * time.Second
)

// hasAvailableUntriedLeader follows selectCandidate's serviceability preference
// and preferred-node fast path without reserving workload or selecting a node.
func hasAvailableUntriedLeader(leaders []NodeInfo, excluded *typeutil.UniqueSet, balancer LBBalancer, lw *LatencyWeightedBalancer, preferred int64) bool {
	serviceable := false
	for _, node := range leaders {
		if !excluded.Contain(node.NodeID) && node.Serviceable {
			if node.NodeID == preferred {
				return true
			}
			serviceable = true
		}
	}
	for _, node := range leaders {
		if !excluded.Contain(node.NodeID) && (!serviceable || node.Serviceable) && isCandidateAvailable(balancer, lw, node.NodeID) {
			return true
		}
	}
	return false
}

func isCandidateAvailable(balancer LBBalancer, lw *LatencyWeightedBalancer, nodeID int64) bool {
	if lw != nil {
		return lw.isNodeAvailable(nodeID)
	}
	if la, ok := balancer.(*LookAsideBalancer); ok {
		m, exists := la.metricsMap.Get(nodeID)
		return !exists || !m.unavailable.Load()
	}
	return true
}

// isSingleLiveReplica reports whether the channel's leader list has at most one
// live candidate before applying per-request exclusions. Multi-replica channels
// stay false even on the final retry attempt so overloaded replicas keep fast
// shedding and do not attract traffic away from healthy peers.
func isSingleLiveReplica(leaders []NodeInfo, balancer LBBalancer, lw *LatencyWeightedBalancer) bool {
	serviceable := false
	for _, node := range leaders {
		if node.Serviceable {
			serviceable = true
			break
		}
	}
	live := 0
	for _, node := range leaders {
		if (!serviceable || node.Serviceable) && isCandidateAvailable(balancer, lw, node.NodeID) {
			live++
			if live > 1 {
				return false
			}
		}
	}
	return true
}

// hasAlternativeLeader reports whether at least one non-primary, non-excluded
// leader is selectable as a hedge target under balancer's availability and
// serviceability preference rules.
func hasAlternativeLeader(leaders []NodeInfo, primary int64, excluded *typeutil.UniqueSet, balancer LBBalancer, lw *LatencyWeightedBalancer, preferred int64) bool {
	serviceable := false
	for _, node := range leaders {
		if node.NodeID != primary && !excluded.Contain(node.NodeID) && node.Serviceable {
			if node.NodeID == preferred {
				return true
			}
			serviceable = true
		}
	}
	for _, node := range leaders {
		if node.NodeID != primary && !excluded.Contain(node.NodeID) && (!serviceable || node.Serviceable) && isCandidateAvailable(balancer, lw, node.NodeID) {
			return true
		}
	}
	return false
}

// retryWithReplicaBackoff uses a short pause when another untried replica can
// be attempted immediately, and falls back to exponential backoff once a round
// exhausts all eligible replicas or only one replica exists.
func retryWithReplicaBackoff(ctx context.Context, attempts int, fn func() (shouldRetry bool, fastFailover bool, err error)) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var lastErr error
	backoff := replicaRecoveryInitialBackoff
	for i := 0; i < attempts; i++ {
		shouldRetry, fastFailover, err := fn()
		if err == nil {
			return nil
		}
		if !shouldRetry {
			if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) && lastErr != nil {
				return lastErr
			}
			return err
		}

		wait := backoff
		if fastFailover {
			wait = latencyWeightedRetryInterval
		} else {
			backoff = min(backoff*2, replicaRecoveryMaxBackoff)
		}

		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < wait {
			if errors.IsAny(err, context.Canceled, context.DeadlineExceeded) && lastErr != nil {
				return lastErr
			}
			return err
		}

		lastErr = err
		if i+1 >= attempts {
			break
		}

		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return lastErr
		}
	}

	if lastErr != nil {
		log.Ctx(ctx).Warn("retry func failed, reach max retry", zap.Int("attempt", attempts), zap.Error(lastErr))
	}
	return lastErr
}

// ExecuteWithRetry will choose a qn to execute the workload, and retry if failed, until reach the max retryTimes.
func (lb *LBPolicyImpl) ExecuteWithRetry(ctx context.Context, workload ChannelWorkload) error {
	log := log.Ctx(ctx).With(
		zap.Int64("collectionID", workload.CollectionID),
		zap.String("channelName", workload.Channel),
	)
	var lastErr error
	var shardLeaders []NodeInfo
	balancer, lw := snapshotBalancer(lb.getBalancer())
	excludeNodes := typeutil.NewUniqueSet()
	// Under every policy, a replica that refuses the request as overloaded is
	// not asked again by the RPC client, see isOverloadErr.
	ctx = grpcclient.WithFailFastOnOverload(ctx)
	// overloadErr is the refusal of an overloaded replica, when an attempt of
	// this request met one. refused tells whether the last attempt did.
	var overloadErr error
	refused := false
	// extraUsed tells that the request has had its one extra attempt, see
	// ChannelWorkload.Hedgeable.
	extraUsed := false
	fastFailover := false
	tryOnce := func() (bool, error) {
		refused = false
		fastFailover = false
		var targetNode NodeInfo
		var selectedByBalancer bool
		var err error
		if overloadErr != nil {
			targetNode, selectedByBalancer, err = lb.selectAfterOverload(ctx, balancer, lw, workload, shardLeaders, &excludeNodes)
			if err != nil {
				return false, overloadErr
			}
			overloadErr = nil
		} else {
			targetNode, selectedByBalancer, shardLeaders, err = lb.selectNodeWithPolicy(ctx, balancer, lw, workload, &excludeNodes)
		}
		if err != nil {
			log.Warn("failed to select node for shard",
				zap.Int64("nodeID", targetNode.NodeID),
				zap.Int64s("excluded", excludeNodes.Collect()),
				zap.Error(err),
			)
			if lastErr != nil {
				return true, lastErr
			}
			return true, err
		}
		attemptStart := time.Now()
		multiReplica := len(shardLeaders) > 1
		execCtx := contextutil.WithSingleReplica(ctx, isSingleLiveReplica(shardLeaders, balancer, lw))
		if workload.Hedgeable && !extraUsed && hasAlternativeLeader(shardLeaders, targetNode.NodeID, &excludeNodes, balancer, lw, workload.PreferredNodeID) {
			if delay, ok := lb.hedging.HedgeDelay(statsKey(workload)); ok {
				shouldRetry, hedged, err := lb.executeHedged(execCtx, workload, balancer, lw, targetNode, selectedByBalancer, attemptStart, delay, &excludeNodes)
				if hedged {
					extraUsed = true
				}
				if err != nil {
					lastErr = err
					if isOverloadErr(err) {
						overloadErr, refused = err, true
					} else if lw != nil && shouldRetry {
						fastFailover = hasAvailableUntriedLeader(shardLeaders, &excludeNodes, balancer, lw, workload.PreferredNodeID)
					}
				}
				return shouldRetry, err
			}
		}
		// cancel work load which assign to the target node
		if selectedByBalancer && lw == nil {
			defer balancer.CancelWorkload(targetNode.NodeID, workload.Nq)
		}
		observe := func(err error) {
			if lw != nil && (selectedByBalancer || multiReplica) {
				lw.ObserveAttempt(ctx, statsKey(workload), targetNode.NodeID, selectedByBalancer, attemptStart, err)
			}
		}

		client, err := lb.clientMgr.GetClient(ctx, targetNode)
		if err != nil {
			if ctx.Err() != nil {
				if lw != nil && selectedByBalancer {
					lw.ReleaseSelection(statsKey(workload), targetNode.NodeID)
				}
				return false, ctx.Err()
			}
			observe(err)
			log.Warn("search/query channel failed, node not available",
				zap.Int64("nodeID", targetNode.NodeID),
				zap.Error(err))
			excludeNodes.Insert(targetNode.NodeID)

			lastErr = errors.Wrapf(err, "failed to get delegator %d for channel %s", targetNode.NodeID, workload.Channel)
			if lw != nil {
				fastFailover = hasAvailableUntriedLeader(shardLeaders, &excludeNodes, balancer, lw, workload.PreferredNodeID)
			}
			return true, lastErr
		}

		err = workload.Exec(execCtx, targetNode.NodeID, client, workload.Channel)
		observe(err)
		if err != nil {
			log.Warn("search/query channel failed",
				zap.Int64("nodeID", targetNode.NodeID),
				zap.Error(err))
			// Stop retrying on caller cancellation, undispatched local errors, or
			// input errors without excluding the replica.
			if errors.Is(ctx.Err(), context.Canceled) {
				// The caller gave up. An RPC that was in flight reports that as
				// a gRPC status (codes.Canceled), which is not context.Canceled:
				// merr.Code would map it to the unexpected-error code and the
				// request would count as a system failure. Combine it with the
				// caller's own context error: the last error is the cause, which
				// decides the code, and the RPC error stays in the chain.
				if !errors.Is(err, context.Canceled) {
					err = merr.Combine(err, ctx.Err())
				}
				return false, err
			}
			if grpcclient.IsRequestNotDispatched(err) || merr.GetErrorType(err) == merr.InputError {
				return false, err
			}
			excludeNodes.Insert(targetNode.NodeID)
			lastErr = errors.Wrapf(err, "failed to search/query delegator %d for channel %s", targetNode.NodeID, workload.Channel)
			if isOverloadErr(err) {
				overloadErr, refused = lastErr, true
			} else if lw != nil {
				fastFailover = hasAvailableUntriedLeader(shardLeaders, &excludeNodes, balancer, lw, workload.PreferredNodeID)
			}
			return true, lastErr
		}

		if workload.Hedgeable && multiReplica {
			lb.hedging.ObserveRequest(statsKey(workload), time.Since(attemptStart))
		}
		return true, nil
	}
	tryExecute := func() (bool, error) {
		for {
			again, err := tryOnce()
			if !again || !refused || ctx.Err() != nil {
				return again, err
			}
			// Refused for overload. The request ends with the refusal when
			// it may not have an extra attempt, has had it, or no other
			// replica is left: it is not tried on a third replica, nor are
			// the shard leaders refreshed to go around again, which would
			// add to the queues that refused it. The client may try again.
			if extraUsed || !workload.Hedgeable && !workload.OverloadRetryable {
				return false, overloadErr
			}
			// The extra attempt takes the place of the refused one. The
			// replica is excluded for the request and there is nothing to
			// wait for: go on at once, whatever the retry interval of the
			// policy.
			extraUsed = true
		}
	}

	shardLeaders, err := lb.GetShard(ctx, workload.Db, workload.CollectionName, workload.CollectionID, workload.Channel, true)
	if err != nil {
		log.Warn("failed to get shard leaders", zap.Error(err))
		return err
	}
	// Sweep all shard leaders once, then allow configured request-level retries after every leader has been tried.
	retryTimes := len(shardLeaders) + max(lb.retryOnReplica, 1)
	if lw != nil {
		err = retryWithReplicaBackoff(ctx, retryTimes, func() (bool, bool, error) {
			again, err := tryExecute()
			return again, fastFailover, err
		})
	} else {
		err = retry.Handle(ctx, tryExecute, retry.Attempts(uint(retryTimes)))
	}
	if err != nil {
		log.Warn("failed to execute",
			zap.String("channel", workload.Channel),
			zap.Error(err))
	}

	return err
}

// Execute will execute collection workload in parallel
func (lb *LBPolicyImpl) Execute(ctx context.Context, workload CollectionWorkLoad) error {
	log := log.Ctx(ctx).With(
		zap.Int64("collectionID", workload.CollectionID),
	)
	channelList, err := lb.GetShardLeaderList(ctx, workload.Db, workload.CollectionName, workload.CollectionID, true)
	if err != nil {
		log.Warn("failed to get shards", zap.Error(err))
		return err
	}

	if len(channelList) == 0 {
		log.Info("no shard leaders found", zap.Int64("collectionID", workload.CollectionID))
		return merr.WrapErrCollectionNotLoaded(workload.CollectionID)
	}

	if workload.SkipChannel != nil {
		channelList = lo.Filter(channelList, func(channel string, _ int) bool {
			return !workload.SkipChannel(channel)
		})
	}

	// Single channel fast path: skip errgroup/goroutine overhead
	if len(channelList) == 1 {
		return lb.ExecuteWithRetry(ctx, ChannelWorkload{
			Db:                workload.Db,
			CollectionName:    workload.CollectionName,
			CollectionID:      workload.CollectionID,
			Channel:           channelList[0],
			Nq:                workload.Nq,
			Exec:              workload.Exec,
			PreferredNodeID:   preferredNodeID(workload, channelList[0]),
			StatsClass:        workload.StatsClass,
			Hedgeable:         workload.Hedgeable,
			OverloadRetryable: workload.OverloadRetryable,
		})
	}

	// A read fails as soon as one channel has failed, so cancel the other
	// channels then: otherwise they keep their QueryNodes busy with work whose
	// result is discarded, and the error returns only after the slowest of
	// them. A canceled attempt is neither retried nor held against its
	// replica. A workload that writes keeps every channel on the caller's
	// context: stopping a channel midway would leave its writes partly applied
	// while the request reports another channel's error.
	// QueryNodes isolate cancellation inside a merged search group from the
	// release that carries #55623; on older ones a cancel also fails the other
	// requests of the group, which then retry like any failed attempt.
	wg, gCtx := errgroup.WithContext(ctx)
	channelCtx := ctx
	if workload.ReadOnly {
		channelCtx = gCtx
	}
	// Launch a goroutine for each channel
	for _, channel := range channelList {
		wg.Go(func() error {
			return lb.ExecuteWithRetry(channelCtx, ChannelWorkload{
				Db:                workload.Db,
				CollectionName:    workload.CollectionName,
				CollectionID:      workload.CollectionID,
				Channel:           channel,
				Nq:                workload.Nq,
				Exec:              workload.Exec,
				PreferredNodeID:   preferredNodeID(workload, channel),
				StatsClass:        workload.StatsClass,
				Hedgeable:         workload.Hedgeable,
				OverloadRetryable: workload.OverloadRetryable,
			})
		})
	}
	return wg.Wait()
}

// ExecuteOneChannel will execute at any one channel in collection
func (lb *LBPolicyImpl) ExecuteOneChannel(ctx context.Context, workload CollectionWorkLoad) error {
	channelList, err := lb.GetShardLeaderList(ctx, workload.Db, workload.CollectionName, workload.CollectionID, true)
	if err != nil {
		log.Ctx(ctx).Warn("failed to get shards", zap.Error(err))
		return err
	}

	// let every request could retry at least twice, which could retry after update shard leader cache
	for _, channel := range channelList {
		return lb.ExecuteWithRetry(ctx, ChannelWorkload{
			Db:                workload.Db,
			CollectionName:    workload.CollectionName,
			CollectionID:      workload.CollectionID,
			Channel:           channel,
			Nq:                workload.Nq,
			Exec:              workload.Exec,
			PreferredNodeID:   preferredNodeID(workload, channel),
			StatsClass:        workload.StatsClass,
			Hedgeable:         workload.Hedgeable,
			OverloadRetryable: workload.OverloadRetryable,
		})
	}
	// An empty leader list here is a transient routing-cache state (leaders are
	// re-discovered on retry); reporting "collection not loaded" would tell the
	// user to re-load a collection that is loaded.
	return merr.WrapErrServiceUnavailable(fmt.Sprintf("no available shard leader for collection %d", workload.CollectionID))
}

func (lb *LBPolicyImpl) UpdateCostMetrics(node int64, cost *internalpb.CostAggregation) {
	lb.getBalancer().UpdateCostMetrics(node, cost)
}

func (lb *LBPolicyImpl) Close() {
	for _, lb := range lb.balancerMap {
		lb.Close()
	}
	lb.hedging.Close()
}
