package queryclient

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/lbstats"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type pendingQNKey struct{}

type overtakenCall struct {
	nodeID int64
	start  time.Time
}

type pendingQNCall struct {
	overtakenCall
	overtaken bool
}

// Hybrid filters can have several outstanding RPCs to the same node.
type pendingQNTracker struct {
	mu    sync.Mutex
	calls map[*pendingQNCall]struct{}
}

func (t *pendingQNTracker) begin(id int64, start time.Time) *pendingQNCall {
	call := &pendingQNCall{overtakenCall: overtakenCall{id, start}}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.calls == nil {
		t.calls = make(map[*pendingQNCall]struct{})
	}
	t.calls[call] = struct{}{}
	return call
}

func (t *pendingQNTracker) finish(call *pendingQNCall) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.calls, call)
	return call.overtaken
}

func (t *pendingQNTracker) PendingNodeIDs() map[int64]struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	ids := make(map[int64]struct{}, len(t.calls))
	for call := range t.calls {
		ids[call.nodeID] = struct{}{}
	}
	return ids
}

func (t *pendingQNTracker) MarkPendingOvertaken() []overtakenCall {
	t.mu.Lock()
	defer t.mu.Unlock()
	calls := make([]overtakenCall, 0, len(t.calls))
	for call := range t.calls {
		call.overtaken = true
		calls = append(calls, call.overtakenCall)
	}
	clear(t.calls)
	return calls
}

func countHedge(decision string) {
	metrics.ProxyReplicaHedgeCount.WithLabelValues(paramtable.GetStringNodeID(), decision).Inc()
}

func isQueryInputError(err error) bool {
	return status.Code(err) == codes.InvalidArgument || merr.GetErrorType(err) == merr.InputError ||
		merr.GetErrorType(businessCause(err)) == merr.InputError
}

// Only the foreground coordinator selects and registers routes. Recheck
// completion after selection before spending a token or cloning another plan.
func (s *shardViewQueryClient) selectHedge(ctx context.Context, r *shardRetryState, cfg SelectionConfig, tracker *pendingQNTracker, finished func() bool) *plannedShard {
	now := time.Now()
	if deadline, ok := ctx.Deadline(); ctx.Err() != nil || ok && deadline.Sub(now) <= 20*time.Millisecond {
		return nil
	}
	if !s.stats.AllowHedge(r.key.collectionID, now, rand.Float64()) {
		countHedge("skipped_low_win_rate")
		return nil
	}
	unavailable, changed := s.queryServiceClient.UnavailableQueryNodes()
	_, routing := s.breaker.begin(ctx, r.key.vchannel, unavailable, changed)
	pick, ok := s.selector.Select(ctx, r.resolved, RouteFilter{
		selection:        cfg,
		Exclusions:       qviews.NewQueryRoutingExclusions(r.key.vchannel, routing.constraints),
		FailedQueryNodes: tracker.PendingNodeIDs(),
		TriedRoutes:      r.tried, TriedReplicas: r.replicas,
		BypassHandoff: true, RequireNewReplica: true,
	})
	if !ok {
		countHedge("skipped_no_replica")
		return nil
	}
	if ctx.Err() != nil || finished() {
		return nil
	}
	if !s.retryBudget.TryConsume(now) {
		countHedge("skipped_budget")
		return nil
	}
	if !r.retry.TryClaimExecHedge(r.key) {
		return nil
	}
	r.tried[pick.Primary.key()] = struct{}{}
	r.replicas[pick.Primary.ShardID.ReplicaID] = struct{}{}
	countHedge("sent")
	return pick.Primary.prepareAttempt(routing, r.key.collectionID, true)
}

func (s *shardViewQueryClient) recordOvertaken(ctx context.Context, id int64, tracker *pendingQNTracker, now time.Time, decay time.Duration) {
	seen := make(map[int64]bool)
	for _, call := range tracker.MarkPendingOvertaken() {
		if !seen[call.nodeID] {
			seen[call.nodeID] = true
			s.stats.record(ctx, qnKey{id, call.nodeID}, call.start, now, decay, queryNodeFailure)
		}
	}
	countHedge("won")
}

// Batch and stream setup share selection, failure arbitration and accounting.
func raceQN[T any](ctx context.Context, s *shardViewQueryClient, r *shardRetryState, cfg SelectionConfig, primary *plannedShard,
	prepare func(context.Context, int, *plannedShard) func() (T, error), discard func(int),
) (T, *plannedShard, int, bool, error) {
	id := r.key.collectionID
	p99, _ := s.stats.P99(id, time.Now())
	tracker := &pendingQNTracker{}
	shards := [2]*plannedShard{primary}
	var failure error
	value, winner, errs := lbstats.RaceHedge(ctx, lbstats.Hedge[T]{
		Delay: max(cfg.HedgeMinDelay, p99),
		Prepare: func(branch context.Context, i int) func() (T, error) {
			if i == 0 {
				branch = context.WithValue(branch, pendingQNKey{}, tracker)
			}
			return prepare(branch, i, shards[i])
		},
		Admit: func(finished func() bool) bool {
			shards[1] = s.selectHedge(ctx, r, cfg, tracker, finished)
			return shards[1] != nil
		},
		Discard:       discard,
		Overtaken:     func(now time.Time) { s.recordOvertaken(ctx, id, tracker, now, cfg.Decay) },
		RecordOutcome: func(now time.Time, won bool) { s.stats.RecordHedge(id, now, won, cfg.Decay) },
		CountFailures: func(errs [2]error) bool {
			failure = selectFailure(ctx, errs[:])
			if classifyQueryError(failure) == queryQNOverload {
				primary.hasDifferentReplica = false
				r.retry.markOverloadSwitched(r.key)
			}
			return !isQueryInputError(failure)
		},
	})
	if winner < 0 {
		if failure == nil {
			failure = errs[0]
		}
		return value, primary, winner, shards[1] != nil, failure
	}
	return value, shards[winner], winner, shards[1] != nil, nil
}

func runHedge[T any](ctx context.Context, s *shardViewQueryClient, r *shardRetryState, cfg SelectionConfig, primary *plannedShard,
	run func(context.Context, *plannedShard, *batchResponses[T]) error,
) attemptResult[*batchResponses[T]] {
	var responses [2]*batchResponses[T]
	var failures [2]workerFailures
	// Replay into the foreground attempt only up to the publication boundary.
	defer func() {
		for i := range failures {
			for _, failure := range failures[i].take() {
				failure.observe(ctx, s.breaker)
			}
		}
	}()
	// Both branches can run two-stage FilterOnly concurrently while a canceled
	// loser is still active; match mirror.go so payloads are deep-cloned.
	ctx = context.WithValue(ctx, mirrorRaceKey{}, true)

	value, shard, _, _, err := raceQN(ctx, s, r, cfg, primary, func(branch context.Context, i int, shard *plannedShard) func() (*batchResponses[T], error) {
		buffer := &batchResponses[T]{values: make([]*T, 0, len(shard.plan.WorkNodes))}
		responses[i] = buffer
		failures[i].deferred = true
		branch = context.WithValue(branch, workerFailuresKey{}, &failures[i])
		return func() (*batchResponses[T], error) { return buffer, run(branch, shard, buffer) }
	}, func(i int) { responses[i].discard() })
	return attemptResult[*batchResponses[T]]{plan: shard.plan, value: value, err: err}
}
