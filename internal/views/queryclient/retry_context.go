package queryclient

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	defaultMaxWholeAttempts = 3
	defaultMaxRetries       = 4
	defaultRoutingWait      = routing.DefaultRoutingWait
)

type queryRetryKey struct{}

// A logical shard survives changes in both QueryView replica and WAL owner.
type logicalShard struct {
	collectionID int64
	vchannel     string
}

type shardBudget struct {
	fallbackUsed     bool
	deposited        bool
	planHedgeUsed    bool
	execHedgeUsed    bool
	charge           error // Failure authorizing the next controlled dispatch, including a whole retry.
	attempts         int
	overloadSwitched bool
	pendingOverload  *overloadRetry
	transient        *transientRetry
}

// An attempt may fail independently on multiple QNs. All soft avoidances
// apply to the same next plan only, including a replan by the whole request.
type transientRetry struct {
	avoid   []int64
	changed <-chan struct{}
}

// QueryRetryContext belongs to one public request. Attach it before resolving
// shards and keep it across whole-request retries, including retained refills.
type QueryRetryContext struct {
	mu                  sync.Mutex
	configured          bool
	correctnessFallback bool
	maxWholeAttempts    int
	wholeAttempts       int
	maxShardAttempts    int
	shards              map[logicalShard]shardBudget

	// Charge the union of concurrent admission waits, once per wall-clock
	// interval. Time spent executing healthy work does not spend this budget.
	routingWaitBudget       time.Duration
	waitStarted             time.Time
	waiters                 int
	routingWaitExhausted    bool
	workerAttributedFailure bool
	retainedFailure         bool

	failedNodes map[int64]routing.LocalNodeExclusion
	failedViews map[qviews.QueryViewKey]time.Time
	version     uint64
}

// NewQueryRetryContext starts the initial whole-request attempt.
func NewQueryRetryContext() *QueryRetryContext {
	return &QueryRetryContext{
		maxWholeAttempts: defaultMaxWholeAttempts, wholeAttempts: 1,
		maxShardAttempts: defaultMaxRetries, shards: make(map[logicalShard]shardBudget),
		routingWaitBudget: defaultRoutingWait,
		failedNodes:       make(map[int64]routing.LocalNodeExclusion),
		failedViews:       make(map[qviews.QueryViewKey]time.Time),
	}
}

func WithQueryRetryContext(ctx context.Context, retry *QueryRetryContext) context.Context {
	return context.WithValue(ctx, queryRetryKey{}, retry)
}

func QueryRetryContextFromContext(ctx context.Context) *QueryRetryContext {
	retry, _ := ctx.Value(queryRetryKey{}).(*QueryRetryContext)
	return retry
}

// EnsureQueryRetryContext lets standalone Proxy tasks share the same budget
// across stream attempts without replacing a parent request's budget.
func EnsureQueryRetryContext(ctx context.Context) context.Context {
	if QueryRetryContextFromContext(ctx) == nil {
		return WithQueryRetryContext(ctx, NewQueryRetryContext())
	}
	return ctx
}

func (s *shardExecutor) withRetryContext(ctx context.Context) context.Context {
	ctx = EnsureQueryRetryContext(ctx)
	r := QueryRetryContextFromContext(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.configured {
		r.configured = true
		if s.maxRetries > 0 {
			r.maxShardAttempts = s.maxRetries
		}
		if !r.routingWaitExhausted {
			r.routingWaitBudget = s.breaker.Config().MaxRoutingWait
		}
	}
	return ctx
}

// BeginCorrectnessFallback switches the public request to its final, unoptimized
// pass. Each logical shard gets exactly one dispatch, including shards that have
// exhausted ordinary attempts. No observations, limits or switch flags reset.
func (r *QueryRetryContext) BeginCorrectnessFallback() func() {
	if r == nil {
		return func() {}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.correctnessFallback = true
	// AutoLoad may still use a previously unspent ordinary retry after a
	// failed fallback. Ending this scope never restores any consumed budget.
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.correctnessFallback = false
	}
}

func (r *QueryRetryContext) inCorrectnessFallback() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.correctnessFallback
}

func (r *QueryRetryContext) exhausted(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.shards[key]
	if r.correctnessFallback {
		return b.fallbackUsed
	}
	return b.attempts >= r.maxShardAttempts
}

func (r *QueryRetryContext) canRetryWholeLocked(vchannels []string, collectionID *int64) bool {
	if r.correctnessFallback || r.wholeAttempts >= r.maxWholeAttempts || r.routingWaitExhausted {
		return false
	}
	for key, budget := range r.shards {
		if collectionID != nil && key.collectionID != *collectionID {
			continue
		}
		if budget.attempts >= r.maxShardAttempts && (len(vchannels) == 0 || slices.Contains(vchannels, key.vchannel)) {
			return false
		}
	}
	return true
}

// CanRetryWhole checks the resolved vchannels before starting another fanout.
// A Milvus vchannel name already identifies its collection.
func (r *QueryRetryContext) CanRetryWhole(vchannels []string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.canRetryWholeLocked(vchannels, nil)
}

// TryBeginWholeRetry atomically admits the next round. Only stage attribution
// resets. All shard budgets and routing observations survive.
// Before Proxy resolves the collection, zero checks every tracked collection.
// Empty vchannels check every tracked shard in the selected collection.
func (r *QueryRetryContext) TryBeginWholeRetry(collectionID int64, vchannels []string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tryBeginWholeRetryLocked(collectionID, vchannels)
}

func (r *QueryRetryContext) tryBeginWholeRetryLocked(collectionID int64, vchannels []string) bool {
	var id *int64
	if collectionID != 0 {
		id = &collectionID
	}
	if !r.canRetryWholeLocked(vchannels, id) {
		return false
	}
	r.wholeAttempts++
	r.workerAttributedFailure = false
	r.retainedFailure = false
	return true
}

// MarkRetainedFailure identifies a failed pinned refill after fanout arbitration.
func (r *QueryRetryContext) MarkRetainedFailure() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.retainedFailure = true
}

func (r *QueryRetryContext) RetainedFailure() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.retainedFailure
}

func (r *QueryRetryContext) WorkerAttributedFailure() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.workerAttributedFailure
}

func (r *QueryRetryContext) RoutingWaitExhausted() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.routingWaitExhausted
}

func (r *QueryRetryContext) ShardAttempts(collectionID int64, vchannel string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.shards[logicalShard{collectionID, vchannel}].attempts
}

func (r *QueryRetryContext) TryMarkDeposited(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.shards[key]
	if b.deposited {
		return false
	}
	b.deposited = true
	r.shards[key] = b
	return true
}

func (r *QueryRetryContext) markCharge(key logicalShard, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.markChargeLocked(key, err)
}

func (r *QueryRetryContext) markChargeLocked(key logicalShard, err error) {
	b := r.shards[key]
	b.charge = err
	r.shards[key] = b
}

// Planning failures count against the attempt limit without dispatching.
func (r *QueryRetryContext) consumeShard(key logicalShard, switchReplica bool) bool {
	ok, _ := r.admitShard(key, switchReplica, nil)
	return ok
}

// Check both limits before committing either. The shared bucket never calls
// back into a request. Planning waits preserve the pending charge.
func (r *QueryRetryContext) admitShard(key logicalShard, switchReplica bool, bucket *ha.RetryBudget) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	budget := r.shards[key]
	if r.correctnessFallback {
		if budget.fallbackUsed || (switchReplica && budget.overloadSwitched) {
			return false, nil
		}
		budget.fallbackUsed = true
		budget.attempts++
		budget.overloadSwitched = budget.overloadSwitched || switchReplica
		r.shards[key] = budget
		return true, nil
	}
	if budget.attempts >= r.maxShardAttempts || (switchReplica && budget.overloadSwitched) {
		return false, nil
	}
	if bucket != nil && budget.charge != nil {
		if !bucket.TryConsume(time.Now()) {
			return false, budget.charge
		}
		budget.charge = nil
	}
	budget.attempts++
	budget.overloadSwitched = budget.overloadSwitched || switchReplica
	r.shards[key] = budget
	return true, nil
}

func (r *QueryRetryContext) recordTransientLocked(key logicalShard, nodeID int64, a *routingAttempt) {
	budget := r.shards[key]
	if budget.transient == nil {
		budget.transient = &transientRetry{changed: a.pickerChanged}
	}
	if a.hasDifferentReplica {
		budget.transient.avoid = append(budget.transient.avoid, nodeID)
	}
	r.shards[key] = budget
}

func (r *QueryRetryContext) takeTransient(key logicalShard) *transientRetry {
	r.mu.Lock()
	defer r.mu.Unlock()
	budget := r.shards[key]
	transient := budget.transient
	if transient != nil {
		budget.transient = nil
		r.shards[key] = budget
	}
	return transient
}

func (r *QueryRetryContext) bypassHandoff(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.correctnessFallback || r.wholeAttempts > 1 || r.shards[key].attempts > 0
}

func (r *QueryRetryContext) beginWait() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.waiters == 0 {
		r.waitStarted = time.Now()
	}
	r.waiters++
	return r.routingWaitBudget - time.Since(r.waitStarted)
}

func (r *QueryRetryContext) endWait() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.waiters--
	remaining := r.routingWaitBudget - time.Since(r.waitStarted)
	if r.waiters == 0 {
		r.routingWaitBudget = remaining
	}
	r.routingWaitExhausted = remaining <= 0
	return r.routingWaitExhausted
}

func (r *QueryRetryContext) CanClaimPlanHedge(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.correctnessFallback && !r.shards[key].planHedgeUsed
}

func (r *QueryRetryContext) TryClaimPlanHedge(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.shards[key]
	if r.correctnessFallback || b.planHedgeUsed {
		return false
	}
	b.planHedgeUsed = true
	r.shards[key] = b
	return true
}

func (r *QueryRetryContext) CanClaimExecHedge(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.correctnessFallback && !r.shards[key].execHedgeUsed
}

func (r *QueryRetryContext) TryClaimExecHedge(key logicalShard) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.shards[key]
	if r.correctnessFallback || b.execHedgeUsed {
		return false
	}
	b.execHedgeUsed = true
	r.shards[key] = b
	return true
}

func (r *QueryRetryContext) markOverloadSwitched(key logicalShard) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.shards[key]
	b.overloadSwitched = true
	r.shards[key] = b
}

type overloadRetry struct {
	err       error
	replicaID int64
}

func (r *QueryRetryContext) takeOverload(key logicalShard) *overloadRetry {
	r.mu.Lock()
	defer r.mu.Unlock()
	b := r.shards[key]
	pending := b.pendingOverload
	if pending != nil {
		b.pendingOverload = nil
		r.shards[key] = b
	}
	return pending
}

// A round belongs to a single Hybrid result. A final reducer can surface
// only one error, so capture independent failures below that reducer.
type hybridReceiveRound struct {
	mu       sync.Mutex
	failures []shardReceiveFailure
}

type shardReceiveFailure struct {
	key               logicalShard
	err               error
	replicaID         int64
	hasAlternative    bool
	hedgeSent         bool
	wasOverloadSwitch bool
}

func (round *hybridReceiveRound) record(f shardReceiveFailure) {
	round.mu.Lock()
	defer round.mu.Unlock()
	round.failures = append(round.failures, f)
}

// AdmitStreamReceiveRetry runs after Close has joined every receiver. Only
// Hybrid carries a round. Ordinary Search and Query retain their original gate.
func (r *QueryRetryContext) AdmitStreamReceiveRetry(collectionID int64, result *LegacySearchResult, err error) bool {
	unavailable := errors.IsAny(err, merr.ErrServiceUnavailable, merr.ErrQueryViewNotReady)
	if merr.GetErrorType(err) == merr.InputError || merr.IsCanceledOrTimeout(err) || IsAllCandidatesExcluded(err) {
		return false
	}
	if result == nil || result.round == nil {
		return unavailable && IsStreamWorkerError(err) && r.TryBeginWholeRetry(collectionID, nil)
	}
	if !unavailable && !errors.Is(err, merr.ErrServiceTooManyRequests) {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	overloads := make(map[logicalShard]overloadRetry)
	var workers []*workNodeFailure
	for _, f := range result.round.failures {
		class := classifyQueryError(f.err)
		if f.wasOverloadSwitch || !canRestartStream(f.err) {
			return false
		}
		var worker *workNodeFailure
		if errors.As(f.err, &worker) {
			workers = append(workers, worker)
		}
		if class == queryQNOverload {
			if worker == nil || worker.node.NodeType() != qviews.NodeTypeQueryNode ||
				f.hedgeSent || !f.hasAlternative || r.shards[f.key].overloadSwitched {
				return false
			}
			overloads[f.key] = overloadRetry{f.err, f.replicaID}
		}
	}
	if len(workers) == 0 || (!unavailable && len(overloads) == 0) || !r.tryBeginWholeRetryLocked(collectionID, nil) {
		return false
	}
	// No shard is charged until every failure and the whole round qualify.
	for _, worker := range workers {
		r.markWholeChargeLocked(worker)
	}
	for key, pending := range overloads {
		b := r.shards[key]
		b.pendingOverload = &pending
		r.shards[key] = b
		r.markChargeLocked(key, pending.err)
	}
	return true
}
