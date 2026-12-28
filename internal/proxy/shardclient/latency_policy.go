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

	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	replicaRecoveryInitialBackoff = 200 * time.Millisecond
	replicaRecoveryMaxBackoff     = 3 * time.Second
)

// statsKey is the key outcome-learning balancers keep statistics under: the
// channel, and the request class when set.
func statsKey(workload ChannelWorkload) string {
	if workload.StatsClass == "" {
		return workload.Channel
	}
	return workload.Channel + "|" + workload.StatsClass
}

// hedgeStatsKey separates pooled timing and hedge outcomes by request routing scope.
// Replica latency and in-flight observations remain shared for the same node.
func hedgeStatsKey(workload ChannelWorkload) string {
	if workload.ResourceGroup == "" {
		return statsKey(workload)
	}
	return fmt.Sprintf("%s|resource_group=%q", statsKey(workload), workload.ResourceGroup)
}

// snapshotBalancer captures the accounting owner for this request.
func snapshotBalancer(balancer LBBalancer) (LBBalancer, *LatencyWeightedBalancer) {
	lw, _ := balancer.(*LatencyWeightedBalancer)
	return balancer, lw
}

// selectNodeWithPolicy may refresh shard locations and returns the full leader
// snapshot used for selection. Hedge execution performs that lookup
// asynchronously and calls selectCandidate only after it completes.
func (lb *LBPolicyImpl) selectNodeWithPolicy(ctx context.Context, balancer LBBalancer, lw *LatencyWeightedBalancer, workload ChannelWorkload, excludeNodes *typeutil.UniqueSet) (NodeInfo, bool, []NodeInfo, error) {
	trySelectNode := func(withCache bool) (NodeInfo, bool, []NodeInfo, error) {
		leaders, err := lb.GetShard(ctx, workload.Db, workload.CollectionName, workload.CollectionID, workload.Channel, withCache)
		if err != nil {
			return NodeInfo{}, false, nil, err
		}
		allLeaders := leaders
		leaders = FilterByResourceGroup(leaders, workload.ResourceGroup)
		if !withCache && len(leaders) > 0 && !hasAvailableUntriedLeader(leaders, excludeNodes, balancer, lw, workload.PreferredNodeID) {
			excludeNodes.Clear()
		}
		node, selected, err := lb.selectCandidate(ctx, balancer, lw, workload, allLeaders, excludeNodes, false)
		return node, selected, allLeaders, err
	}
	node, selected, leaders, err := trySelectNode(true)
	if err != nil {
		return trySelectNode(false)
	}
	return node, selected, leaders, nil
}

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

// isSingleLiveReplica reports whether the channel's scoped leader list has at
// most one live candidate before applying per-request exclusions. When excluded
// is non-nil (e.g. a channel-level blacklist), excluded nodes are skipped only
// if at least one non-excluded leader remains, matching selectNode's fallback
// when every leader is blacklisted. Multi-replica channels stay false even on
// the final retry attempt so overloaded replicas keep fast shedding and do not
// attract traffic away from healthy peers.
func isSingleLiveReplica(leaders []NodeInfo, excluded *typeutil.UniqueSet, balancer LBBalancer, lw *LatencyWeightedBalancer) bool {
	if excluded != nil && excluded.Len() > 0 {
		hasNonExcluded := false
		for _, node := range leaders {
			if !excluded.Contain(node.NodeID) {
				hasNonExcluded = true
				break
			}
		}
		if !hasNonExcluded {
			excluded = nil
		}
	}
	serviceable := false
	for _, node := range leaders {
		if (excluded == nil || !excluded.Contain(node.NodeID)) && node.Serviceable {
			serviceable = true
			break
		}
	}
	live := 0
	for _, node := range leaders {
		if (excluded == nil || !excluded.Contain(node.NodeID)) && (!serviceable || node.Serviceable) && isCandidateAvailable(balancer, lw, node.NodeID) {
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

// selectCandidate never performs a coordinator RPC or clears exclusions. Its
// selection and workload reservation both belong to the calling goroutine.
func (lb *LBPolicyImpl) selectCandidate(ctx context.Context, balancer LBBalancer, lw *LatencyWeightedBalancer, workload ChannelWorkload, shardLeaders []NodeInfo, excludeNodes *typeutil.UniqueSet, forHedge bool) (_ NodeInfo, _ bool, err error) {
	log := mlog.With(mlog.FieldCollectionID(workload.CollectionID), mlog.String("channelName", workload.Channel))
	totalReplicas := len(shardLeaders)
	shardLeaders = FilterByResourceGroup(shardLeaders, workload.ResourceGroup)
	if len(shardLeaders) == 0 && workload.ResourceGroup != "" {
		return NodeInfo{}, false, merr.WrapErrCollectionNotFullyLoaded(workload.CollectionID,
			fmt.Sprintf("no shard leader for channel %s in resource group %s", workload.Channel, workload.ResourceGroup))
	}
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
			log.Warn(ctx, "failed to select shard",
				mlog.Int64s("excluded", excludeNodes.Collect()),
				mlog.String("candidates", strings.Join(candidatesInStr, ", ")),
				mlog.String("serviceableNodes", strings.Join(serviceableNodesInStr, ", ")),
				mlog.Err(err))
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
		if totalReplicas == 1 && len(nodes) == 1 {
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

// selectAfterOverload uses the request's captured leader snapshot. No cache lookup
// occurs here: even a cache-preferred lookup refreshes on a miss. The captured
// balancer still checks heartbeat health and the request's routing scope.
func (lb *LBPolicyImpl) selectAfterOverload(ctx context.Context, balancer LBBalancer, lw *LatencyWeightedBalancer, workload ChannelWorkload, leaders []NodeInfo, excluded *typeutil.UniqueSet) (NodeInfo, bool, error) {
	// Failover candidates must pass the captured balancer's health check.
	workload.PreferredNodeID = 0
	return lb.selectCandidate(ctx, balancer, lw, workload, leaders, excluded, false)
}

// executeOverloadAware wraps a single retry attempt so overload refusals switch
// to another replica immediately until the single extra attempt is spent or no
// untried replica remains.
func (lb *LBPolicyImpl) executeOverloadAware(
	ctx context.Context,
	workload ChannelWorkload,
	refused *bool,
	extraUsed *bool,
	overloadErr *error,
	tryOnce func() (bool, error),
) func() (bool, error) {
	return func() (bool, error) {
		for {
			again, err := tryOnce()
			if !again || !*refused || ctx.Err() != nil {
				return again, err
			}
			if *extraUsed || !workload.Hedgeable && !workload.OverloadRetryable {
				return false, *overloadErr
			}
			*extraUsed = true
		}
	}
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
		mlog.Warn(ctx, "retry func failed, reach max retry", mlog.Int("attempt", attempts), mlog.Err(lastErr))
	}
	return lastErr
}

// executeWeightedWithRetry uses request exclusions and decaying penalties rather
// than the legacy channel blacklist. The policy is captured at request entry.
func (lb *LBPolicyImpl) executeWeightedWithRetry(ctx context.Context, workload ChannelWorkload, balancer LBBalancer, lw *LatencyWeightedBalancer) error {
	excludeNodes := typeutil.NewUniqueSet()
	var lastErr error
	var leaders []NodeInfo
	var overloadErr error
	refused := false
	extraUsed := false
	fastFailover := false
	tryOnce := func() (bool, error) {
		refused = false
		fastFailover = false
		var node NodeInfo
		var selected bool
		var err error
		if overloadErr != nil {
			node, selected, err = lb.selectAfterOverload(ctx, balancer, lw, workload, leaders, &excludeNodes)
			if err != nil {
				return false, overloadErr
			}
			overloadErr = nil
		} else {
			var selectionLeaders []NodeInfo
			node, selected, selectionLeaders, err = lb.selectNodeWithPolicy(ctx, balancer, lw, workload, &excludeNodes)
			if err == nil {
				leaders = selectionLeaders
			}
		}
		if err != nil {
			// An input error from the coordinator is final, see the same
			// check in ExecuteWithRetry.
			if merr.GetErrorType(err) == merr.InputError {
				return false, err
			}
			// Preserve the existing scoped retry contract when a group's last
			// leader disappears after an execution error.
			scopedFreshRefusal := workload.ResourceGroup != "" && errors.Is(err, merr.ErrCollectionNotFullyLoaded) && !merr.IsRetryableErr(lastErr)
			if lastErr != nil && !scopedFreshRefusal {
				return true, lastErr
			}
			return true, err
		}
		start := time.Now()
		scopedLeaders := FilterByResourceGroup(leaders, workload.ResourceGroup)
		multiReplica := len(scopedLeaders) > 1
		execCtx := contextutil.WithSingleReplica(ctx, isSingleLiveReplica(scopedLeaders, nil, balancer, lw))
		if workload.Hedgeable && !extraUsed && hasAlternativeLeader(scopedLeaders, node.NodeID, &excludeNodes, balancer, lw, workload.PreferredNodeID) {
			if delay, enabled := lb.hedging.HedgeDelay(hedgeStatsKey(workload)); enabled {
				again, hedged, err := lb.executeHedged(execCtx, workload, balancer, lw, node, selected, start, delay, nil, &excludeNodes)
				if hedged {
					extraUsed = true
				}
				if err != nil {
					lastErr = err
					if isOverloadErr(err) {
						overloadErr, refused = err, true
					} else if again {
						fastFailover = hasAvailableUntriedLeader(scopedLeaders, &excludeNodes, balancer, lw, workload.PreferredNodeID)
					}
				}
				return again, err
			}
		}
		client, err := lb.clientMgr.GetClient(ctx, node)
		if err != nil && ctx.Err() != nil {
			if selected {
				lw.ReleaseSelection(statsKey(workload), node.NodeID)
			}
			return false, ctx.Err()
		}
		if err == nil {
			err = workload.Exec(execCtx, node.NodeID, client, workload.Channel)
		}
		if errors.Is(err, merr.ErrServiceWriteOutcomeUnknown) {
			// The write outcome says nothing about the read replica's health.
			// Release its selection without recording success or failure.
			if selected {
				lw.ReleaseSelection(statsKey(workload), node.NodeID)
			}
			return false, err
		}
		if selected || len(leaders) > 1 {
			lw.ObserveAttempt(ctx, statsKey(workload), node.NodeID, selected, start, err)
		}
		if err != nil {
			// Stop retrying on caller cancellation, undispatched local errors, or
			// input errors without excluding the replica.
			if errors.Is(ctx.Err(), context.Canceled) {
				return false, callerCanceledError(ctx, err)
			}
			if grpcclient.IsRequestNotDispatched(err) || merr.GetErrorType(err) == merr.InputError {
				return false, err
			}
			excludeNodes.Insert(node.NodeID)
			lastErr = merr.Wrapf(err, "failed to search/query delegator %d for channel %s", node.NodeID, workload.Channel)
			if isOverloadErr(err) {
				overloadErr, refused = lastErr, true
			} else {
				fastFailover = hasAvailableUntriedLeader(scopedLeaders, &excludeNodes, balancer, lw, workload.PreferredNodeID)
			}
			return true, lastErr
		}
		if workload.Hedgeable && multiReplica {
			lb.hedging.ObserveRequest(hedgeStatsKey(workload), time.Since(start))
		}
		return true, nil
	}
	tryExecute := lb.executeOverloadAware(ctx, workload, &refused, &extraUsed, &overloadErr, tryOnce)
	initialLeaders, err := lb.GetShard(ctx, workload.Db, workload.CollectionName, workload.CollectionID, workload.Channel, true)
	if err != nil {
		return err
	}
	leaders = initialLeaders
	// Retain the unscoped retry budget used by the existing resource-group
	// path. Switch to untried replicas after 10ms; use exponential backoff once
	// all eligible replicas in a round have been tried.
	attempts := len(initialLeaders) + max(lb.retryOnReplica, 1)
	return retryWithReplicaBackoff(ctx, attempts, func() (bool, bool, error) {
		again, err := tryExecute()
		return again, fastFailover, err
	})
}
