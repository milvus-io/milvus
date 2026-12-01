package queryclient

import (
	"context"
	"sync"
	"time"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const replicaRetryInterval = 100 * time.Millisecond

// replicaRouter retains one subscription per encountered VChannel. Callbacks
// update local state only; the discovery client owns PChannel-shared workers.
// TODO: evict idle collection subscriptions together with proxy metadata GC.
type replicaRouter struct {
	mu       sync.Mutex
	source   QueryPlanClient
	channels map[string]*replicaRoute
	closed   bool
}

type replicaRoute struct {
	mu       sync.Mutex
	snapshot qviews.ReplicaSnapshot
	changed  chan struct{}
	next     uint64
	sub      wal.ReplicaWatchSubscription
	closed   bool
}

func newReplicaRouter(source QueryPlanClient) *replicaRouter {
	return &replicaRouter{source: source, channels: make(map[string]*replicaRoute)}
}

func (r *replicaRouter) route(vc string) (*replicaRoute, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, merr.Wrap(merr.ErrServiceNotReady, "replica router closed")
	}
	if route := r.channels[vc]; route != nil {
		return route, nil
	}
	route := &replicaRoute{changed: make(chan struct{})}
	sub, err := r.source.SubscribeReplicas(vc, func(snapshot qviews.ReplicaSnapshot) {
		route.mu.Lock()
		defer route.mu.Unlock()
		if route.closed {
			return
		}
		route.snapshot = snapshot
		close(route.changed)
		route.changed = make(chan struct{})
	})
	if err != nil {
		return nil, err
	}
	route.sub = sub
	r.channels[vc] = route
	return route, nil
}

func (r *replicaRouter) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	for _, route := range r.channels {
		route.mu.Lock()
		route.closed = true
		close(route.changed)
		route.mu.Unlock()
		route.sub.Close()
	}
	r.channels = nil
}

func (r *replicaRoute) hasAvailableReplica(ctx context.Context) (bool, error) {
	for {
		r.mu.Lock()
		snapshot, changed, closed := r.snapshot, r.changed, r.closed
		r.mu.Unlock()
		if closed {
			return false, merr.Wrap(merr.ErrServiceNotReady, "replica router closed")
		}
		if snapshot.Valid {
			return len(snapshot.Replicas) > 0, nil
		}
		select {
		case <-ctx.Done():
			return false, context.Cause(ctx)
		case <-changed:
		}
	}
}

// nextReplica visits every candidate before retrying a temporarily failed one.
// A permanently unavailable candidate is retried only after its advertised
// maximum or QN session directory changes. The caller additionally rejects
// plans containing dead nodes.
func (r *replicaRoute) nextReplica(ctx context.Context, tried map[qviews.Replica]bool, sessionChanged <-chan struct{}, checkLoad func(context.Context) (time.Time, error)) (qviews.Replica, bool, error) {
	return r.nextReplicaWithSelector(ctx, tried, sessionChanged, checkLoad, nil)
}

func (r *replicaRoute) nextReplicaWithSelector(ctx context.Context, tried map[qviews.Replica]bool, sessionChanged <-chan struct{}, checkLoad func(context.Context) (time.Time, error), selectReplica func([]qviews.Replica) qviews.Replica) (qviews.Replica, bool, error) {
	for {
		select {
		case <-sessionChanged:
			return qviews.Replica{}, true, nil
		default:
		}
		if err := ctx.Err(); err != nil {
			return qviews.Replica{}, false, err
		}
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return qviews.Replica{}, false, merr.Wrap(merr.ErrServiceNotReady, "replica router closed")
		}
		snapshot, changed := r.snapshot, r.changed
		retry := false
		if snapshot.Valid {
			var eligible []qviews.Replica
			for i := 0; i < len(snapshot.Replicas); i++ {
				candidate := snapshot.Replicas[(r.next+uint64(i))%uint64(len(snapshot.Replicas))]
				permanent, attempted := tried[candidate]
				if !attempted {
					if selectReplica != nil {
						eligible = append(eligible, candidate)
						continue
					}
					r.next += uint64(i) + 1
					r.mu.Unlock()
					return candidate, false, nil
				}
				retry = retry || !permanent
			}
			if len(eligible) == 1 {
				r.mu.Unlock()
				return eligible[0], false, nil
			}
			if len(eligible) > 1 {
				r.mu.Unlock()
				return selectReplica(eligible), false, nil
			}
		}
		r.mu.Unlock()
		var timer *time.Timer
		var ready <-chan time.Time
		if snapshot.Valid && len(snapshot.Replicas) == 0 {
			nextCheck, err := checkLoad(ctx)
			if ctx.Err() != nil {
				return qviews.Replica{}, false, ctx.Err()
			}
			// A replica publication/reconnect racing the probe supersedes its result.
			r.mu.Lock()
			stale := r.changed != changed || r.closed
			r.mu.Unlock()
			if stale {
				continue
			}
			if err != nil {
				return qviews.Replica{}, false, err
			}
			timer = time.NewTimer(time.Until(nextCheck))
			ready = timer.C
		} else if retry {
			timer = time.NewTimer(replicaRetryInterval)
			ready = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return qviews.Replica{}, false, ctx.Err()
		case <-sessionChanged:
			if timer != nil {
				timer.Stop()
			}
			return qviews.Replica{}, true, nil
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		case <-ready:
			for candidate, permanent := range tried {
				if !permanent {
					delete(tried, candidate)
				}
			}
		}
	}
}

func (r *replicaRoute) replicaCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || !r.snapshot.Valid {
		return 0
	}
	return len(r.snapshot.Replicas)
}

// hedgeState reads eligibility and its corresponding notification under one lock,
// so a publication between checking candidates and waiting cannot be missed.
func (r *replicaRoute) hedgeState(primary int64, tried map[qviews.Replica]bool, excludedIDs map[int64]struct{}) (bool, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false, nil
	}
	if !r.snapshot.Valid {
		return false, r.changed
	}
	for _, candidate := range r.snapshot.Replicas {
		if candidate.ReplicaID == primary {
			continue
		}
		if _, excluded := excludedIDs[candidate.ReplicaID]; excluded {
			continue
		}
		if _, attempted := tried[candidate]; !attempted {
			return true, r.changed
		}
	}
	return false, r.changed
}

// alternative uses only the subscription's current snapshot. A disconnected
// directory or a lack of another eligible replica never stalls a running primary.
func (r *replicaRoute) alternative(primary int64, tried map[qviews.Replica]bool, selectReplica func([]qviews.Replica) qviews.Replica) (qviews.Replica, bool) {
	return r.alternativeExcluding(primary, tried, nil, selectReplica)
}

func (r *replicaRoute) alternativeExcluding(primary int64, tried map[qviews.Replica]bool, excludedIDs map[int64]struct{}, selectReplica func([]qviews.Replica) qviews.Replica) (qviews.Replica, bool) {
	r.mu.Lock()
	var eligible []qviews.Replica
	if !r.closed && r.snapshot.Valid && len(r.snapshot.Replicas) > 0 {
		for i := 0; i < len(r.snapshot.Replicas); i++ {
			candidate := r.snapshot.Replicas[(r.next+uint64(i))%uint64(len(r.snapshot.Replicas))]
			if candidate.ReplicaID == primary {
				continue
			}
			if _, excluded := excludedIDs[candidate.ReplicaID]; excluded {
				continue
			}
			if _, attempted := tried[candidate]; !attempted {
				if selectReplica == nil {
					r.next += uint64(i) + 1
					r.mu.Unlock()
					return candidate, true
				}
				eligible = append(eligible, candidate)
			}
		}
	}
	r.mu.Unlock()
	if len(eligible) == 0 {
		return qviews.Replica{}, false
	}
	if len(eligible) == 1 {
		return eligible[0], true
	}
	return selectReplica(eligible), true
}

func (r *replicaRoute) hasUntried(tried map[qviews.Replica]bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.snapshot.Valid {
		for _, candidate := range r.snapshot.Replicas {
			if _, ok := tried[candidate]; !ok {
				return true
			}
		}
	}
	return false
}
