package queryclient

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
)

const (
	defaultMaxWholeAttempts = 3
	defaultMaxRetries       = 4
	defaultRoutingWait      = 5 * time.Second
)

type queryRetryKey struct{}

// A logical shard survives changes in both QueryView replica and WAL owner.
type logicalShard struct {
	collectionID int64
	vchannel     string
}

type shardBudget struct {
	attempts         int
	overloadSwitched bool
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
	mu               sync.Mutex
	maxWholeAttempts int
	wholeAttempts    int
	maxShardAttempts int
	shards           map[logicalShard]shardBudget

	// Charge the union of concurrent admission waits, once per wall-clock
	// interval. Time spent executing healthy work does not spend this budget.
	routingWaitBudget       time.Duration
	waitStarted             time.Time
	waiters                 int
	routingWaitExhausted    bool
	workerAttributedFailure bool
	retainedFailure         bool

	failedNodes map[int64]localNodeExclusion
	failedViews map[qviews.QueryViewKey]time.Time
	version     uint64
}

// NewQueryRetryContext starts the initial whole-request attempt.
func NewQueryRetryContext() *QueryRetryContext {
	return &QueryRetryContext{
		maxWholeAttempts: defaultMaxWholeAttempts, wholeAttempts: 1,
		maxShardAttempts: defaultMaxRetries, shards: make(map[logicalShard]shardBudget),
		routingWaitBudget: defaultRoutingWait,
		failedNodes:       make(map[int64]localNodeExclusion),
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

func (s *shardViewQueryClient) withRetryContext(ctx context.Context) context.Context {
	if QueryRetryContextFromContext(ctx) != nil {
		return ctx
	}
	retry := NewQueryRetryContext()
	if s.maxRetries > 0 {
		retry.maxShardAttempts = s.maxRetries
	}
	retry.routingWaitBudget = s.breaker.cfg.MaxRoutingWait
	return WithQueryRetryContext(ctx, retry)
}

func (r *QueryRetryContext) canRetryWholeLocked(vchannels []string, collectionID *int64) bool {
	if r.wholeAttempts >= r.maxWholeAttempts || r.routingWaitExhausted {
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

func (r *QueryRetryContext) consumeShard(key logicalShard, switchReplica bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	budget := r.shards[key]
	if budget.attempts >= r.maxShardAttempts || (switchReplica && budget.overloadSwitched) {
		return false
	}
	budget.attempts++
	budget.overloadSwitched = budget.overloadSwitched || switchReplica
	r.shards[key] = budget
	return true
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
	return r.wholeAttempts > 1 || r.shards[key].attempts > 0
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
