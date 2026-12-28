package queryclient

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// QueryViewCircuitBreakerConfig bounds both routing memory and failure recovery.
// Zero values use defaults. Configuration is immutable after construction.
type QueryViewCircuitBreakerConfig struct {
	ViewExclusionTTL time.Duration
	SessionGoneTTL   time.Duration
	MaxRoutingWait   time.Duration
	MaxNodes         int
	MaxViews         int
}

// QueryViewCircuitBreaker shares exact View and confirmed session exclusions.
type QueryViewCircuitBreaker struct {
	mu        sync.Mutex
	cfg       QueryViewCircuitBreakerConfig
	nodes     map[int64]localNodeExclusion
	views     map[string]map[qviews.QueryViewKey]*list.Element
	viewTTL   list.List
	seq       uint64
	nodeAdded uint64
	viewAdded map[string]uint64
}

type excludedView struct {
	key     qviews.QueryViewKey
	expires time.Time
}

type routingAttemptKey struct{}

// A missing picker entry is avoided until the picker changes. A confirmed
// session removal is avoided until expiry, even if the shared table is full.
type localNodeExclusion struct {
	changed <-chan struct{}
	until   time.Time
}

type routingAttempt struct {
	gone                []int64
	failedWorkers       map[int64]struct{} // Per-dispatch locality preference, protected by retry.mu.
	constraints         *viewpb.QueryRoutingConstraints
	pickerChanged       <-chan struct{}
	breaker             *QueryViewCircuitBreaker
	vchannel            string
	collectionID        int64
	hasDifferentReplica bool
	seq                 uint64
	nextExpiry          time.Time
	retry               *QueryRetryContext
	version             uint64
}

func NewQueryViewCircuitBreaker(cfg QueryViewCircuitBreakerConfig) *QueryViewCircuitBreaker {
	if cfg.ViewExclusionTTL <= 0 {
		cfg.ViewExclusionTTL = time.Minute
	}
	if cfg.SessionGoneTTL <= 0 {
		cfg.SessionGoneTTL = 5 * time.Minute
	}
	if cfg.MaxRoutingWait <= 0 {
		cfg.MaxRoutingWait = defaultRoutingWait
	}
	if cfg.MaxNodes <= 0 {
		cfg.MaxNodes = 1024
	}
	if cfg.MaxViews <= 0 {
		cfg.MaxViews = 16384
	}
	return &QueryViewCircuitBreaker{cfg: cfg, nodes: make(map[int64]localNodeExclusion), views: make(map[string]map[qviews.QueryViewKey]*list.Element), viewAdded: make(map[string]uint64)}
}

func (a *routingAttempt) includeExpiry(until time.Time) {
	if !until.IsZero() && (a.nextExpiry.IsZero() || until.Before(a.nextExpiry)) {
		a.nextExpiry = until
	}
}

func (b *QueryViewCircuitBreaker) removeViewLocked(e *list.Element, reason string) {
	v := e.Value.(excludedView)
	delete(b.views[v.key.ShardID.VChannel], v.key)
	if len(b.views[v.key.ShardID.VChannel]) == 0 {
		delete(b.views, v.key.ShardID.VChannel)
		delete(b.viewAdded, v.key.ShardID.VChannel)
	}
	b.viewTTL.Remove(e)
	metrics.QueryViewCircuitBreakerEvents.WithLabelValues("view", reason).Inc()
}

func (b *QueryViewCircuitBreaker) expireLocked(now time.Time) {
	for e := b.viewTTL.Front(); e != nil && !e.Value.(excludedView).expires.After(now); e = b.viewTTL.Front() {
		b.removeViewLocked(e, "expired")
	}
	for id, record := range b.nodes {
		if record.expired(now) {
			delete(b.nodes, id)
			metrics.QueryViewCircuitBreakerEvents.WithLabelValues("node", "expired").Inc()
		}
	}
}

func (e localNodeExclusion) expired(now time.Time) bool {
	select {
	case <-e.changed:
		return true
	default:
		return !e.until.IsZero() && !e.until.After(now)
	}
}

func (b *QueryViewCircuitBreaker) begin(ctx context.Context, vchannel string, unavailable []int64, pickerChanged <-chan struct{}) (context.Context, *routingAttempt) {
	a := &routingAttempt{
		breaker: b, vchannel: vchannel, constraints: &viewpb.QueryRoutingConstraints{},
		pickerChanged: pickerChanged, retry: QueryRetryContextFromContext(ctx),
	}
	nodes := make(map[int64]struct{})
	views := make(map[qviews.QueryViewKey]struct{})
	for _, id := range unavailable {
		nodes[id] = struct{}{}
	}
	b.mu.Lock()
	now := time.Now()
	b.expireLocked(now)
	a.seq = b.seq
	for id, record := range b.nodes {
		a.gone = append(a.gone, id)
		a.includeExpiry(record.until)
		nodes[id] = struct{}{}
	}
	for key, e := range b.views[vchannel] {
		a.includeExpiry(e.Value.(excludedView).expires)
		views[key] = struct{}{}
	}
	b.mu.Unlock()

	r := a.retry
	r.mu.Lock()
	for id, record := range r.failedNodes {
		if record.expired(now) {
			delete(r.failedNodes, id)
			r.version++
			continue
		}
		nodes[id] = struct{}{}
		a.includeExpiry(record.until)
		if a.pickerChanged == nil {
			a.pickerChanged = record.changed
		}
	}
	for key, until := range r.failedViews {
		if !until.After(now) {
			delete(r.failedViews, key)
		} else if key.ShardID.VChannel == vchannel {
			a.includeExpiry(until)
			views[key] = struct{}{}
		}
	}
	a.version = r.version
	r.mu.Unlock()
	for id := range nodes {
		a.constraints.ExcludedQueryNodeIds = append(a.constraints.ExcludedQueryNodeIds, id)
	}
	for key := range views {
		a.constraints.ExcludedQueryViews = append(a.constraints.ExcludedQueryViews, &viewpb.QueryViewIdentity{ReplicaId: key.ShardID.ReplicaID, Version: key.QueryViewVersion.IntoProto()})
	}
	return context.WithValue(ctx, routingAttemptKey{}, a), a
}

func (b *QueryViewCircuitBreaker) excludeViewLocked(key qviews.QueryViewKey, now time.Time) {
	if existing := b.views[key.ShardID.VChannel][key]; existing != nil {
		if existing.Value.(excludedView).expires.After(now) {
			return
		}
		b.removeViewLocked(existing, "expired")
	}
	if b.viewTTL.Len() >= b.cfg.MaxViews {
		b.removeViewLocked(b.viewTTL.Front(), "capacity")
	}
	if b.views[key.ShardID.VChannel] == nil {
		b.views[key.ShardID.VChannel] = make(map[qviews.QueryViewKey]*list.Element)
	}
	e := b.viewTTL.PushBack(excludedView{key: key, expires: now.Add(b.cfg.ViewExclusionTTL)})
	b.views[key.ShardID.VChannel][key] = e
	metrics.QueryViewCircuitBreakerEvents.WithLabelValues("view", "excluded").Inc()
	b.seq++
	b.viewAdded[key.ShardID.VChannel] = b.seq
}

// observe accepts independent worker outcomes even if a sibling has already
// canceled the fanout. Only the error itself establishes failure evidence.
func (b *QueryViewCircuitBreaker) observe(ctx context.Context, node qviews.WorkNode, key qviews.QueryViewKey, started time.Time, err error) {
	class := classifyQueryError(err)
	if class == queryOK || class == queryCanceled || class == queryLocalClient {
		return
	}
	qn, isQN := node.(qviews.QueryNode)
	r := QueryRetryContextFromContext(ctx)
	a, _ := ctx.Value(routingAttemptKey{}).(*routingAttempt)
	if r != nil {
		r.mu.Lock()
		r.workerAttributedFailure = true
		if isQN && a != nil {
			if a.failedWorkers == nil {
				a.failedWorkers = make(map[int64]struct{})
			}
			a.failedWorkers[qn.ID] = struct{}{}
		}
		if class == queryTransient && isQN && a != nil {
			r.recordTransientLocked(logicalShard{a.collectionID, key.ShardID.VChannel}, qn.ID, a)
		}
		r.mu.Unlock()
	}
	if !isQN {
		// WAL ownership changes do not invalidate a QN View.
		return
	}
	now := time.Now()
	switch class {
	case queryViewFailure:
		if now.Sub(started) >= b.cfg.ViewExclusionTTL {
			return
		}
		b.mu.Lock()
		b.excludeViewLocked(key, time.Now())
		until := b.views[key.ShardID.VChannel][key].Value.(excludedView).expires
		b.mu.Unlock()
		if r != nil {
			r.mu.Lock()
			r.failedViews[key] = until
			r.mu.Unlock()
		}
	case queryNodeFailure:
		var missing *viewerror.NodeSessionUnavailable
		var record localNodeExclusion
		if errors.As(err, &missing) {
			record.changed = missing.Changed
		}
		if missing != nil && missing.Gone {
			if now.Sub(started) >= b.cfg.SessionGoneTTL {
				return
			}
			record = localNodeExclusion{until: now.Add(b.cfg.SessionGoneTTL)}
			if missing.Removal != nil {
				record.changed = missing.Removal.Done()
			}
			b.excludeGone(missing.Removal, qn.ID, record)
		} else if a != nil && record.changed == nil {
			record.changed = a.pickerChanged
		}
		if r != nil {
			r.excludeNode(qn.ID, record)
		}
	}
}

func (r *QueryRetryContext) excludeNode(id int64, record localNodeExclusion) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if record.expired(now) {
		return
	}
	if existing, ok := r.failedNodes[id]; ok && !existing.expired(now) {
		// A picker miss cannot weaken a confirmed removal or renew its TTL.
		if !existing.until.IsZero() || existing == record {
			return
		}
	}
	r.failedNodes[id] = record
	r.version++
}

func (b *QueryViewCircuitBreaker) excludeGone(removal context.Context, id int64, record localNodeExclusion) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.expireLocked(now)
	if _, exists := b.nodes[id]; exists || record.expired(now) {
		return
	}
	if len(b.nodes) >= b.cfg.MaxNodes {
		metrics.QueryViewCircuitBreakerEvents.WithLabelValues("node", "capacity").Inc()
		return
	}
	b.nodes[id] = record
	metrics.QueryViewCircuitBreakerEvents.WithLabelValues("node", "session_gone").Inc()
	b.seq++
	b.nodeAdded = b.seq
	if removal != nil {
		// One callback per shared tombstone. The generation check protects
		// against remove -> reappear -> remove racing with this callback.
		context.AfterFunc(removal, func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.nodes[id] == record {
				delete(b.nodes, id)
			}
		})
	}
}

// Periodic replanning also discovers newly published Views on the SN.
func (a *routingAttempt) wait(ctx context.Context) error {
	delay := time.Second
	if !a.nextExpiry.IsZero() {
		// If an exclusion expired during the RPC, rebuild immediately.
		delay = min(delay, time.Until(a.nextExpiry))
	}
	return waitForRetry(ctx, delay, a.pickerChanged)
}

func (a *routingAttempt) waitForAdmission(ctx context.Context, failure error, stalls int) error {
	budget := a.retry.beginWait()
	waitCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if stalls > 1 && a.stale() {
		// Repeated already-closed revisions must not create a busy loop.
		_ = waitForRetry(waitCtx, retryJitter(), nil)
	} else {
		_ = a.wait(waitCtx)
	}
	exhausted := a.retry.endWait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if exhausted {
		return failure
	}
	return nil
}

func (a *routingAttempt) stale() bool {
	select {
	case <-a.pickerChanged:
		return true
	default:
	}
	r := a.retry
	r.mu.Lock()
	changed := a.version != r.version
	r.mu.Unlock()
	if changed {
		return true
	}
	b := a.breaker
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nodeAdded > a.seq || b.viewAdded[a.vchannel] > a.seq
}
