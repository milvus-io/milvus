package broadcaster

import (
	"context"
	"slices"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

var errFastLockFailed = errors.New("fast lock failed")

type resourceLockKey struct {
	Domain messagespb.ResourceDomain
	Key    string
}

func newResourceLockKey(key message.ResourceKey) resourceLockKey {
	return resourceLockKey{Domain: key.Domain, Key: key.Key}
}

type lockKind int

const (
	ddlLock lockKind = iota
	// taskLock retains a durable Task's keys without ordering replicated tasks
	// by arrival. Their execution is ordered separately by the CChannel scheduler.
	taskLock
	localLock
)

// resourceKeyLocker owns both pending and held requests. All modes use the
// same ResourceKey conflict rule; no separate GC admission state is maintained.
type resourceKeyLocker struct {
	mu       sync.Mutex
	changed  chan struct{}
	requests []*lockGuards
}

func newResourceKeyLocker() *resourceKeyLocker {
	return &resourceKeyLocker{changed: make(chan struct{})}
}

// lockGuards is also the public Guard. A Task retains its guard through durable
// completion; a local caller owns it only for its short critical section.
type lockGuards struct {
	locker    *resourceKeyLocker
	keys      []message.ResourceKey
	kind      lockKind
	held      bool
	released  bool
	onRelease func()
}

func (g *lockGuards) ResourceKeys() []message.ResourceKey {
	g.locker.mu.Lock()
	defer g.locker.mu.Unlock()
	return slices.Clone(g.keys)
}

func (g *lockGuards) Unlock() { g.Release() }

func (g *lockGuards) Release() {
	r := g.locker
	r.mu.Lock()
	if g.released {
		r.mu.Unlock()
		return
	}
	g.released = true
	r.requests = slices.Delete(r.requests, slices.Index(r.requests, g), slices.Index(r.requests, g)+1)
	close(r.changed)
	r.changed = make(chan struct{})
	r.mu.Unlock()
	if g.onRelease != nil {
		g.onRelease()
	}
}

func (r *resourceKeyLocker) request(kind lockKind, keys ...message.ResourceKey) *lockGuards {
	g := &lockGuards{locker: r, keys: uniqueSortResourceKeys(keys), kind: kind}
	r.mu.Lock()
	r.requests = append(r.requests, g)
	r.mu.Unlock()
	return g
}

// reserve installs a recovered/replicated Task's lock before exposing it to
// ACK processing. Waiting for earlier local work never holds the task mutex.
func (r *resourceKeyLocker) reserve(keys []message.ResourceKey) *lockGuards {
	return r.request(taskLock, keys...)
}

func (g *lockGuards) Wait(ctx context.Context) error {
	r := g.locker
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.mu.Lock()
		ready := r.canAcquire(g)
		if ready {
			g.held = true
		}
		changed := r.changed
		r.mu.Unlock()
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// canAcquire is called with mu held. Pending DDLs take precedence over local
// work. Task guards conflict only with local work: CChannel owns DDL order.
func (r *resourceKeyLocker) canAcquire(g *lockGuards) bool {
	if g.held || g.released {
		return true
	}
	earlier := true
	for _, other := range r.requests {
		if other == g {
			earlier = false
			continue
		}
		if (g.kind == taskLock || other.kind == taskLock) && g.kind != localLock && other.kind != localLock {
			continue
		}
		if other.kind == localLock && !other.held && (g.kind != localLock || !earlier) {
			continue
		}
		if other.kind == ddlLock && !other.held && g.kind == ddlLock && !earlier {
			continue
		}
		if resourceKeysConflict(g.keys, other.keys) {
			return false
		}
	}
	return true
}

func resourceKeysConflict(a, b []message.ResourceKey) bool {
	for _, x := range a {
		for _, y := range b {
			if newResourceLockKey(x) == newResourceLockKey(y) && (!x.Shared || !y.Shared) {
				return true
			}
		}
	}
	return false
}

func (r *resourceKeyLocker) acquire(ctx context.Context, kind lockKind, keys ...message.ResourceKey) (*lockGuards, error) {
	g := r.request(kind, keys...)
	if err := g.Wait(ctx); err != nil {
		g.Release()
		return nil, err
	}
	return g, nil
}

func (r *resourceKeyLocker) FastLock(keys ...message.ResourceKey) (*lockGuards, error) {
	return r.tryAcquire(ddlLock, keys...)
}

func (r *resourceKeyLocker) tryAcquire(kind lockKind, keys ...message.ResourceKey) (*lockGuards, error) {
	g := r.request(kind, keys...)
	r.mu.Lock()
	g.held = r.canAcquire(g)
	r.mu.Unlock()
	if !g.held {
		g.Release()
		return nil, errFastLockFailed
	}
	return g, nil
}

func (r *resourceKeyLocker) Lock(keys ...message.ResourceKey) *lockGuards {
	g, _ := r.acquire(context.Background(), ddlLock, keys...)
	return g
}

func uniqueSortResourceKeys(keys []message.ResourceKey) []message.ResourceKey {
	modes := make(map[resourceLockKey]message.ResourceKey, len(keys))
	for _, key := range keys {
		id := newResourceLockKey(key)
		if existing, ok := modes[id]; !ok || existing.Shared {
			modes[id] = key
		}
	}
	keys = make([]message.ResourceKey, 0, len(modes))
	for _, key := range modes {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Domain != keys[j].Domain {
			return keys[i].Domain < keys[j].Domain
		}
		return keys[i].Key < keys[j].Key
	})
	return keys
}
