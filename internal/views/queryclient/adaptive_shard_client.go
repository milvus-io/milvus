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
package queryclient

import (
	"context"
	"maps"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (s *shardViewQueryClient) replicaSelectionConfig() ReplicaSelectionConfig {
	if s.selectionConfig == nil {
		return ReplicaSelectionConfig{}
	}
	return s.selectionConfig().normalized()
}

func (s *shardViewQueryClient) searchWithReplicaSelection(ctx context.Context, req *ShardSearchRequest, cfg ReplicaSelectionConfig) (*ShardPlan, error) {
	key := replicaPolicyKey{channel: req.VChannel, class: "search/" + req.Req.ConsistencyLevel.String()}
	return s.executeAdaptiveShard(ctx, key, req.Req.CollectionID, cfg, len(req.retryErrors) > 0, req.commit, func(observation *replicaObservation) *shardExecParams {
		client := *s
		client.queryServiceClient = &observedViewQueryService{ViewQueryServiceClient: s.queryServiceClient, observation: observation}
		return client.searchParams(req, true)
	})
}

func (s *shardViewQueryClient) queryWithReplicaSelection(ctx context.Context, req *ShardQueryRequest, cfg ReplicaSelectionConfig) (*ShardPlan, error) {
	key := replicaPolicyKey{channel: req.VChannel, class: "query/" + req.Req.ConsistencyLevel.String()}
	return s.executeAdaptiveShard(ctx, key, req.Req.CollectionID, cfg, len(req.retryErrors) > 0, req.commit, func(observation *replicaObservation) *shardExecParams {
		client := *s
		client.queryServiceClient = &observedViewQueryService{ViewQueryServiceClient: s.queryServiceClient, observation: observation}
		return client.queryParams(req, true)
	})
}

// observedViewQueryService tracks only QN work. A shared WAL-owner planning or
// growing-side wait alone must not penalize a particular replica.
type observedViewQueryService struct {
	ViewQueryServiceClient
	observation *replicaObservation
}

func (s *observedViewQueryService) SearchOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
	defer s.observation.workerStarted(node)()
	return s.ViewQueryServiceClient.SearchOnView(ctx, node, req)
}

func (s *observedViewQueryService) QueryOnView(ctx context.Context, node qviews.WorkNode, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
	defer s.observation.workerStarted(node)()
	return s.ViewQueryServiceClient.QueryOnView(ctx, node, req)
}

type adaptiveReplicaResult struct {
	branchResult
	candidate qviews.Replica
	latency   time.Duration
	blocked   bool
}

func (s *shardViewQueryClient) executeAdaptiveShard(ctx context.Context, key replicaPolicyKey, collectionID int64, cfg ReplicaSelectionConfig, retryRound bool, commit func(branchResult) error, newAttempt func(*replicaObservation) *shardExecParams) (*ShardPlan, error) {
	// Single-replica traffic can also reclaim state left by retired multi-replica channels.
	s.selection.maybeCleanup(time.Now())
	route, err := s.replicas.route(key.channel)
	if err != nil {
		return nil, err
	}
	var loadCheck *collectionLoadCheck
	defer func() {
		if loadCheck != nil {
			loadCheck.release()
		}
	}()
	checkLoad := func(ctx context.Context) (time.Time, error) {
		if loadCheck == nil {
			loadCheck = s.loadChecks.acquire(collectionID)
		}
		return loadCheck.check(ctx)
	}
	var choose func([]qviews.Replica) qviews.Replica
	if cfg.LatencyWeighted {
		choose = func(candidates []qviews.Replica) qviews.Replica {
			return s.selection.selectReplica(key, candidates, cfg)
		}
	}
	tried := make(map[qviews.Replica]bool)
	deadNodes := make(map[int64]struct{})
	retry := shardRetryState{tried: tried, deadNodes: deadNodes}
	var overloadErr error
	// Mirror and hedge compete for one concurrent slot. Only a sent hedge
	// also consumes the sequential overload failover.
	var extraUsed atomic.Bool
	tryClaimExtra := func() bool { return extraUsed.CompareAndSwap(false, true) }
	retryOverload := false
	for attempts := 0; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !retryOverload && s.maxRetries > 0 && attempts >= s.maxRetries && !route.hasUntried(tried) {
			return nil, retry.lastErr
		}
		var primary qviews.Replica
		var sessionsUpdated bool
		var err error
		if retryOverload {
			var found bool
			primary, found = route.alternative(retry.lastReplica, tried, choose)
			if !found {
				return nil, overloadErr
			}
			retryOverload = false
		} else {
			primary, sessionsUpdated, err = route.nextReplicaWithSelector(ctx, tried, retry.sessionChanged, checkLoad, choose)
		}
		if sessionsUpdated {
			clear(tried)
			clear(deadNodes)
			retry.sessionChanged = nil
			continue
		}
		if err != nil {
			return nil, err
		}
		multiReplica := route.replicaCount() > 1
		started := time.Now()
		results := make(chan adaptiveReplicaResult, 2)
		plan, done, roundRefused, roundOverloadErr, err := func() (*ShardPlan, bool, bool, error, error) {
			roundCtx, cancelRound := context.WithCancel(ctx)
			var liveAttempts atomic.Int32
			liveAttempts.Store(1)
			releaseRound := func() {
				if liveAttempts.Add(-1) == 0 {
					cancelRound()
				}
			}
			defer releaseRound()
			launch := func(candidate qviews.Replica, bypassHandoff bool) *replicaObservation {
				tried[candidate] = false
				attempts++
				var observation *replicaObservation
				if cfg.LatencyWeighted && multiReplica {
					observation = s.selection.begin(key, candidate.ReplicaID, cfg)
				}
				params := newAttempt(observation)
				params.tryClaimExtra = tryClaimExtra
				knownDead := maps.Clone(deadNodes)
				attemptStarted := time.Now()
				liveAttempts.Add(1)
				go func() {
					defer releaseRound()
					branch, blocked := s.executeReplica(roundCtx, qviews.ShardID{ReplicaID: candidate.ReplicaID, VChannel: key.channel}, params, knownDead, bypassHandoff)
					err := branch.err
					var failure *workNodeFailure
					qnFailure := errors.As(err, &failure) && failure.node.NodeType() == qviews.NodeTypeQueryNode
					observation.finish(roundCtx, err, qnFailure, err == nil && !blocked)
					results <- adaptiveReplicaResult{candidate: candidate, branchResult: branch, latency: time.Since(attemptStarted), blocked: blocked}
				}()
				return observation
			}
			primaryObservation := launch(primary, retryRound)
			pending := 1
			var terminalErr error
			roundRefused := false
			var roundOverloadErr error
			hedgeSent := false
			var hedgeTimer *time.Timer
			var hedgeReady <-chan time.Time
			if cfg.HedgeEnabled && !extraUsed.Load() && route.hasAlternative(primary.ReplicaID, tried) {
				hedgeTimer = time.NewTimer(s.selection.hedgeDelay(key, cfg))
				hedgeReady = hedgeTimer.C
			}
			stopTimer := func() {
				if hedgeTimer != nil {
					hedgeTimer.Stop()
				}
			}
			defer stopTimer()
			recordCompleted := func(latency time.Duration, success, hedgeWon bool) {
				if multiReplica || hedgeSent {
					s.selection.completed(key, latency, success, hedgeSent, hedgeWon)
				}
			}
			for pending > 0 {
				select {
				case <-ctx.Done():
					recordCompleted(time.Since(started), false, false)
					return nil, true, false, nil, ctx.Err()
				case <-hedgeReady:
					hedgeReady = nil
					if extraUsed.Load() {
						continue
					}
					if !s.selection.allowHedge(key) {
						metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "skipped_low_win_rate").Inc()
						continue
					}
					if candidate, ok := route.alternative(primary.ReplicaID, tried, choose); ok {
						if !tryClaimExtra() {
							continue
						}
						launch(candidate, retryRound)
						pending++
						hedgeSent = true
						retry.overloadExtraUsed = true
						metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "sent").Inc()
					} else {
						metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "skipped_no_replica").Inc()
					}
				case result := <-results:
					pending--
					if result.blocked {
						plannedMaximum := qviews.FromProtoQueryViewVersion(result.plan.Version) == result.candidate.MaxUpViewVersion
						tried[result.candidate] = tried[result.candidate] || plannedMaximum
						continue
					}
					if result.err == nil {
						if err := commit(result.branchResult); err != nil {
							recordCompleted(time.Since(started), false, false)
							return nil, true, false, nil, err
						}
						hedgeWon := result.candidate.ReplicaID != primary.ReplicaID
						if hedgeWon {
							metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "won").Inc()
							primaryObservation.overtaken(ctx)
						}
						recordCompleted(result.latency, true, hedgeWon)
						return result.plan, true, false, nil, nil
					}
					if errors.Is(result.err, errReadTopologyChanged) {
						cancelRound()
						recordCompleted(time.Since(started), false, false)
						return nil, true, false, nil, result.err
					}
					retry.lastErr = result.err
					if isOverloadErr(result.err) {
						tried[result.candidate] = true
						roundOverloadErr = result.err
						retry.lastReplica = result.candidate.ReplicaID
						roundRefused = true
						continue
					}
					if merr.GetErrorType(ToMilvusError(result.err)) == merr.InputError {
						// Stop retrying, but allow an already dispatched sibling to succeed.
						terminalErr = result.err
						continue
					}
					if !retryableQueryError(result.err) {
						// This error prevents another retry round, but an already
						// dispatched sibling can still succeed. Preserve it even if
						// the sibling subsequently returns a retryable error.
						if terminalErr == nil {
							terminalErr = result.err
						}
						continue
					}
					retry.recordBranchFailure(result.candidate, result.branchResult)
				}
			}
			recordCompleted(time.Since(started), false, false)
			if terminalErr != nil {
				return nil, true, false, nil, terminalErr
			}
			return nil, false, roundRefused, roundOverloadErr, nil
		}()
		if done {
			return plan, err
		}
		if roundOverloadErr != nil {
			overloadErr = roundOverloadErr
		}
		retryRound = true
		if roundRefused {
			if !retry.overloadExtraUsed {
				retry.overloadExtraUsed = true
				extraUsed.Store(true)
				retryOverload = true
				continue
			}
			return nil, overloadErr
		}
	}
}
