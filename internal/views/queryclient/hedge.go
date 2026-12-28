package queryclient

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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
	routing.collectionID = r.key.collectionID
	return pick.Primary.prepare(routing)
}

func runHedge[T any](ctx context.Context, s *shardViewQueryClient, r *shardRetryState, cfg SelectionConfig, primary *plannedShard,
	run func(context.Context, *plannedShard, *batchResponses[T]) error,
) attemptResult[*batchResponses[T]] {
	id := r.key.collectionID
	p99, _ := s.stats.P99(id, time.Now())
	timer := time.NewTimer(max(cfg.HedgeMinDelay, p99))
	defer timer.Stop()
	tracker := &pendingQNTracker{}
	type completion struct {
		index int
		err   error
	}
	done := make(chan completion, 2)
	var responses [2]*batchResponses[T]
	var failures [2]workerFailures
	shards := [2]*plannedShard{primary}
	launch := func(branchCtx context.Context, i int) {
		shard := shards[i]
		buffer := &batchResponses[T]{values: make([]*T, 0, len(shard.plan.WorkNodes))}
		responses[i] = buffer
		failures[i].deferred = true
		branchCtx = context.WithValue(branchCtx, workerFailuresKey{}, &failures[i])
		go func() {
			done <- completion{i, run(branchCtx, shard, buffer)}
		}()
	}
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
	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()
	launch(context.WithValue(primaryCtx, pendingQNKey{}, tracker), 0)
	var cancelHedge context.CancelFunc
	var branches [2]error
	result := attemptResult[*batchResponses[T]]{plan: primary.plan}
	for remaining := 1; remaining > 0; {
		select {
		case <-ctx.Done():
			result.err = ctx.Err()
			return result
		case <-timer.C:
			if len(done) != 0 {
				continue
			}
			shards[1] = s.selectHedge(ctx, r, cfg, tracker, func() bool { return len(done) != 0 })
			if shards[1] != nil {
				var hedgeCtx context.Context
				hedgeCtx, cancelHedge = context.WithCancel(ctx)
				defer cancelHedge()
				launch(hedgeCtx, 1)
				remaining++
			}
		case c := <-done:
			timer.Stop()
			if err := ctx.Err(); err != nil {
				result.err = err
				return result
			}
			remaining--
			if c.err != nil {
				branches[c.index] = c.err
				continue
			}
			if shards[1] != nil {
				now := time.Now()
				if c.index == 1 {
					for _, call := range tracker.MarkPendingOvertaken() {
						s.stats.record(ctx, qnKey{id, call.nodeID}, call.start, now, cfg.Decay, queryNodeFailure)
					}
					cancelPrimary()
					countHedge("won")
				} else {
					cancelHedge()
				}
				responses[1-c.index].discard()
				s.stats.RecordHedge(id, now, c.index == 1, cfg.Decay)
			}
			return attemptResult[*batchResponses[T]]{plan: shards[c.index].plan, value: responses[c.index]}
		}
	}
	result.err = selectFailure(ctx, branches[:])
	if shards[1] != nil && ctx.Err() == nil {
		if classifyQueryError(result.err) == queryQNOverload {
			primary.hasDifferentReplica = false
			r.retry.markOverloadSwitched(r.key)
		}
		if !isQueryInputError(result.err) {
			s.stats.RecordHedge(id, time.Now(), false, cfg.Decay)
		}
	}
	return result
}
