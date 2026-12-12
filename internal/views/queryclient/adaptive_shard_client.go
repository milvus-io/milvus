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

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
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

// adaptiveShardAttempt owns everything that may be mutated by one replica.
// Only the winning attempt's commit can reach the request reducer.
type adaptiveShardAttempt struct {
	params *shardExecParams
	commit func(qviews.ShardID) error
}

func (s *shardViewQueryClient) searchWithReplicaSelection(ctx context.Context, req *ShardSearchRequest, cfg ReplicaSelectionConfig) (*ShardPlan, error) {
	key := replicaPolicyKey{channel: req.VChannel, class: "search/" + req.Req.ConsistencyLevel.String()}
	return s.executeAdaptiveShard(ctx, key, req.Req.CollectionID, cfg, len(req.retryErrors) > 0, func(observation *replicaObservation) *adaptiveShardAttempt {
		client := *s
		client.queryServiceClient = &observedViewQueryService{ViewQueryServiceClient: s.queryServiceClient, observation: observation}
		return &adaptiveShardAttempt{params: client.searchParams(req, true)}
	})
}

func (s *shardViewQueryClient) queryWithReplicaSelection(ctx context.Context, req *ShardQueryRequest, cfg ReplicaSelectionConfig) (*ShardPlan, error) {
	key := replicaPolicyKey{channel: req.VChannel, class: "query/" + req.Req.ConsistencyLevel.String()}
	return s.executeAdaptiveShard(ctx, key, req.Req.CollectionID, cfg, len(req.retryErrors) > 0, func(observation *replicaObservation) *adaptiveShardAttempt {
		client := *s
		client.queryServiceClient = &observedViewQueryService{ViewQueryServiceClient: s.queryServiceClient, observation: observation}
		return &adaptiveShardAttempt{params: client.queryParams(req, true)}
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
	mirrorVersion *viewpb.QueryViewVersion
	candidate     qviews.Replica
	attempt       *adaptiveShardAttempt
	plan          *ShardPlan
	latency       time.Duration
	blocked       bool
	err           error
}

func (s *shardViewQueryClient) executeAdaptiveShard(ctx context.Context, key replicaPolicyKey, collectionID int64, cfg ReplicaSelectionConfig, retryRound bool, newAttempt func(*replicaObservation) *adaptiveShardAttempt) (*ShardPlan, error) {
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
	var sessionChanged <-chan struct{}
	var lastErr error
	var overloadErr error
	// Mirror execution, cross-replica hedging and overload failover share one
	// extra attempt. A slow planner can lose the slot to the hedge timer.
	var extraUsed atomic.Bool
	tryClaimExtra := func() bool { return extraUsed.CompareAndSwap(false, true) }
	retryOverload := false
	for attempts := 0; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !retryOverload && s.maxRetries > 0 && attempts >= s.maxRetries && !route.hasUntried(tried) {
			return nil, lastErr
		}
		var primary qviews.Replica
		var sessionsUpdated bool
		var err error
		if retryOverload {
			var found bool
			primary, found = route.alternative(0, tried, choose)
			if !found {
				return nil, overloadErr
			}
			retryOverload = false
		} else {
			primary, sessionsUpdated, err = route.nextReplicaWithSelector(ctx, tried, sessionChanged, checkLoad, choose)
		}
		if sessionsUpdated {
			clear(tried)
			clear(deadNodes)
			sessionChanged = nil
			continue
		}
		if err != nil {
			return nil, err
		}
		multiReplica := route.replicaCount() > 1
		started := time.Now()
		results := make(chan adaptiveReplicaResult, 2)
		launch := func(candidate qviews.Replica, bypassHandoff bool) *replicaObservation {
			tried[candidate] = false
			attempts++
			var observation *replicaObservation
			if cfg.LatencyWeighted && multiReplica {
				observation = s.selection.begin(key, candidate.ReplicaID, cfg)
			}
			attempt := newAttempt(observation)
			attempt.params.tryClaimExtra = tryClaimExtra
			knownDead := maps.Clone(deadNodes)
			attemptStarted := time.Now()
			go func() {
				branch, blocked := s.executeReplica(ctx, qviews.ShardID{ReplicaID: candidate.ReplicaID, VChannel: key.channel}, attempt.params, knownDead, bypassHandoff)
				err := branch.err
				if branch.attempt != nil {
					attempt.commit = branch.attempt.commit
				}
				var failure *workNodeFailure
				qnFailure := errors.As(err, &failure) && failure.node.NodeType() == qviews.NodeTypeQueryNode
				observation.finish(ctx, err, qnFailure, err == nil && !blocked)
				results <- adaptiveReplicaResult{candidate: candidate, attempt: attempt, plan: branch.plan, mirrorVersion: branch.mirrorVersion, latency: time.Since(attemptStarted), blocked: blocked, err: err}
			}()
			return observation
		}
		primaryObservation := launch(primary, retryRound)
		pending := 1
		var terminalErr error
		roundRefused := false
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
		recordCompleted := func(latency time.Duration, success, hedgeWon bool) {
			if multiReplica || hedgeSent {
				s.selection.completed(key, latency, success, hedgeSent, hedgeWon)
			}
		}
		for pending > 0 {
			select {
			case <-ctx.Done():
				stopTimer()
				recordCompleted(time.Since(started), false, false)
				return nil, ctx.Err()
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
					metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "sent").Inc()
				} else {
					metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "skipped_no_replica").Inc()
				}
			case result := <-results:
				pending--
				plannedMaximum := result.plan == nil || qviews.FromProtoQueryViewVersion(result.plan.Version) == result.candidate.MaxUpViewVersion
				if result.mirrorVersion != nil && qviews.FromProtoQueryViewVersion(result.mirrorVersion) == result.candidate.MaxUpViewVersion {
					plannedMaximum = true
				}
				if result.blocked {
					tried[result.candidate] = tried[result.candidate] || plannedMaximum
					continue
				}
				if result.err == nil {
					stopTimer()
					if err := result.attempt.commit(result.plan.ShardID); err != nil {
						recordCompleted(time.Since(started), false, false)
						return nil, err
					}
					hedgeWon := result.candidate.ReplicaID != primary.ReplicaID
					if hedgeWon {
						metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), "won").Inc()
						primaryObservation.overtaken(ctx)
					}
					recordCompleted(result.latency, true, hedgeWon)
					return result.plan, nil
				}
				lastErr = result.err
				if isOverloadErr(result.err) {
					tried[result.candidate] = true
					overloadErr = result.err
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
				var failure *workNodeFailure
				var missing *viewerror.NodeSessionUnavailable
				missingSession := errors.As(result.err, &missing)
				if errors.As(result.err, &failure) && (missingSession || picker.IsErrSubConnNoExist(failure.err)) {
					if node, ok := failure.node.(qviews.QueryNode); ok {
						deadNodes[node.ID] = struct{}{}
						tried[result.candidate] = tried[result.candidate] || plannedMaximum
						if missingSession && sessionChanged == nil {
							sessionChanged = missing.Changed
						}
					}
				}
			}
		}
		stopTimer()
		recordCompleted(time.Since(started), false, false)
		retryRound = true
		if terminalErr != nil {
			return nil, terminalErr
		}
		if roundRefused {
			if tryClaimExtra() {
				retryOverload = true
				continue
			}
			return nil, overloadErr
		}
	}
}
