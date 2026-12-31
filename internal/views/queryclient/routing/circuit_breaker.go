package routing

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
)

// CircuitBreakerConfig bounds both routing memory and failure recovery.
// Zero values use defaults. Configuration is immutable after construction.
type CircuitBreakerConfig struct {
	ViewExclusionTTL time.Duration
	SessionGoneTTL   time.Duration
	MaxRoutingWait   time.Duration
	MaxNodes         int
	MaxViews         int
}

// CircuitBreaker shares exact View and confirmed session exclusions.
type CircuitBreaker struct {
	mu        sync.Mutex
	cfg       CircuitBreakerConfig
	nodes     map[int64]LocalNodeExclusion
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

// A missing picker entry is avoided until the picker changes. A confirmed
// session removal is avoided until expiry, even if the shared table is full.
type LocalNodeExclusion struct {
	Changed <-chan struct{}
	Until   time.Time
}

func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	if cfg.ViewExclusionTTL <= 0 {
		cfg.ViewExclusionTTL = time.Minute
	}
	if cfg.SessionGoneTTL <= 0 {
		cfg.SessionGoneTTL = 5 * time.Minute
	}
	if cfg.MaxRoutingWait <= 0 {
		cfg.MaxRoutingWait = DefaultRoutingWait
	}
	if cfg.MaxNodes <= 0 {
		cfg.MaxNodes = 1024
	}
	if cfg.MaxViews <= 0 {
		cfg.MaxViews = 16384
	}
	return &CircuitBreaker{cfg: cfg, nodes: make(map[int64]LocalNodeExclusion), views: make(map[string]map[qviews.QueryViewKey]*list.Element), viewAdded: make(map[string]uint64)}
}

func (b *CircuitBreaker) removeViewLocked(e *list.Element, reason string) {
	v := e.Value.(excludedView)
	delete(b.views[v.key.ShardID.VChannel], v.key)
	if len(b.views[v.key.ShardID.VChannel]) == 0 {
		delete(b.views, v.key.ShardID.VChannel)
		delete(b.viewAdded, v.key.ShardID.VChannel)
	}
	b.viewTTL.Remove(e)
	metrics.QueryViewCircuitBreakerEvents.WithLabelValues("view", reason).Inc()
}

func (b *CircuitBreaker) expireLocked(now time.Time) {
	for e := b.viewTTL.Front(); e != nil && !e.Value.(excludedView).expires.After(now); e = b.viewTTL.Front() {
		b.removeViewLocked(e, "expired")
	}
	for id, record := range b.nodes {
		if record.Expired(now) {
			delete(b.nodes, id)
			metrics.QueryViewCircuitBreakerEvents.WithLabelValues("node", "expired").Inc()
		}
	}
}

func (e LocalNodeExclusion) Expired(now time.Time) bool {
	select {
	case <-e.Changed:
		return true
	default:
		return !e.Until.IsZero() && !e.Until.After(now)
	}
}

const DefaultRoutingWait = 5 * time.Second

func (b *CircuitBreaker) Config() CircuitBreakerConfig { return b.cfg }

// BreakerSnapshot contains only confirmed removals and exact View exclusions
// for the requested VChannel. Picker and request-local failures belong to the caller.
type BreakerSnapshot struct {
	AsOf          time.Time // Shared and request-local exclusions use the same expiry cutoff.
	GoneNodes     []int64
	ExcludedViews []qviews.QueryViewKey
	Seq           uint64
	NextExpiry    time.Time
}

func (b *CircuitBreaker) Snapshot(vchannel string) BreakerSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.expireLocked(now)
	snapshot := BreakerSnapshot{AsOf: now, Seq: b.seq}
	includeExpiry := func(until time.Time) {
		if !until.IsZero() && (snapshot.NextExpiry.IsZero() || until.Before(snapshot.NextExpiry)) {
			snapshot.NextExpiry = until
		}
	}
	for id, record := range b.nodes {
		snapshot.GoneNodes = append(snapshot.GoneNodes, id)
		includeExpiry(record.Until)
	}
	for key, e := range b.views[vchannel] {
		snapshot.ExcludedViews = append(snapshot.ExcludedViews, key)
		includeExpiry(e.Value.(excludedView).expires)
	}
	return snapshot
}

// HasChangedSince reports additions that may invalidate an in-flight plan.
func (b *CircuitBreaker) HasChangedSince(vchannel string, seq uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nodeAdded > seq || b.viewAdded[vchannel] > seq
}

// ExcludeView returns the original expiry for repeated failures.
func (b *CircuitBreaker) ExcludeView(key qviews.QueryViewKey, started time.Time) (time.Time, bool) {
	if time.Since(started) >= b.cfg.ViewExclusionTTL {
		return time.Time{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.excludeViewLocked(key, time.Now())
	return b.views[key.ShardID.VChannel][key].Value.(excludedView).expires, true
}

func (b *CircuitBreaker) excludeViewLocked(key qviews.QueryViewKey, now time.Time) {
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

// ExcludeGoneNode returns the request-local exclusion even when the shared
// cache is full. Late failures cannot reintroduce expired removals.
func (b *CircuitBreaker) ExcludeGoneNode(id int64, removal context.Context, started time.Time) (LocalNodeExclusion, bool) { //nolint:revive // removal tracks the lifetime of the node session.
	now := time.Now()
	if now.Sub(started) >= b.cfg.SessionGoneTTL {
		return LocalNodeExclusion{}, false
	}
	record := LocalNodeExclusion{Until: now.Add(b.cfg.SessionGoneTTL)}
	if removal != nil {
		record.Changed = removal.Done()
	}
	b.excludeGone(removal, id, record)
	return record, true
}

func (b *CircuitBreaker) excludeGone(removal context.Context, id int64, record LocalNodeExclusion) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.expireLocked(now)
	if _, exists := b.nodes[id]; exists || record.Expired(now) {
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
