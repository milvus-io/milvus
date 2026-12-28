package broadcaster

import (
	"context"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/semaphore"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// errFastLockFailed is the error for fast lock failed.
var errFastLockFailed = errors.New("fast lock failed")

// newResourceKeyLocker creates a new resource key locker.
func newResourceKeyLocker() *resourceKeyLocker {
	return &resourceKeyLocker{
		locks: make(map[resourceLockKey]*resourceLock),
	}
}

// newResourceLockKey creates a new resource lock key.
func newResourceLockKey(key message.ResourceKey) resourceLockKey {
	return resourceLockKey{
		Domain: key.Domain,
		Key:    key.Key,
	}
}

// resourceLockKey is the key for the resource lock.
type resourceLockKey struct {
	Domain messagespb.ResourceDomain
	Key    string
}

// The reference count includes blocked waiters. A canceled waiter must drop its
// reference even when it never owned the semaphore.
type resourceKeyLocker struct {
	mu    sync.Mutex
	locks map[resourceLockKey]*resourceLock
}

type resourceLock struct {
	sem  *semaphore.Weighted
	refs int
}

// A queued writer prevents later readers from barging. Acquire can be
// canceled without leaving a goroutine behind holding a resource key.
const allReaders = 1 << 30

func lockWeight(key message.ResourceKey) int64 {
	if key.Shared {
		return 1
	}
	return allReaders
}

// lockGuards is the guards for multiple resource keys.
type lockGuards struct {
	guards []*lockGuard
}

// ResourceKeys returns the resource keys.
func (l *lockGuards) ResourceKeys() []message.ResourceKey {
	keys := make([]message.ResourceKey, 0, len(l.guards))
	for _, guard := range l.guards {
		keys = append(keys, guard.key)
	}
	return keys
}

// append appends the guard to the guards.
func (l *lockGuards) append(guard *lockGuard) {
	l.guards = append(l.guards, guard)
}

// Unlock unlocks the resource keys.
func (l *lockGuards) Unlock() {
	// release the locks in reverse order to avoid deadlock.
	for i := len(l.guards) - 1; i >= 0; i-- {
		l.guards[i].Unlock()
	}
	l.guards = nil
}

type lockGuard struct {
	locker *resourceKeyLocker
	key    message.ResourceKey
	entry  *resourceLock
}

func (l *lockGuard) Unlock() {
	l.entry.sem.Release(lockWeight(l.key))
	l.unref()
}

func (l *lockGuard) unref() {
	l.locker.mu.Lock()
	defer l.locker.mu.Unlock()
	l.entry.refs--
	if l.entry.refs == 0 {
		delete(l.locker.locks, newResourceLockKey(l.key))
	}
}

func (r *resourceKeyLocker) ref(key message.ResourceKey) *lockGuard {
	id := newResourceLockKey(key)
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := r.locks[id]
	if entry == nil {
		entry = &resourceLock{sem: semaphore.NewWeighted(allReaders)}
		r.locks[id] = entry
	}
	entry.refs++
	return &lockGuard{locker: r, key: key, entry: entry}
}

// FastLock never blocks the ACK scheduler behind a conflicting task.
func (r *resourceKeyLocker) FastLock(keys ...message.ResourceKey) (*lockGuards, error) {
	return r.acquire(context.Background(), false, keys)
}

func (r *resourceKeyLocker) LockContext(ctx context.Context, keys ...message.ResourceKey) (*lockGuards, error) {
	return r.acquire(ctx, true, keys)
}

func (r *resourceKeyLocker) acquire(ctx context.Context, wait bool, keys []message.ResourceKey) (*lockGuards, error) {
	guards := &lockGuards{}
	for _, key := range uniqueSortResourceKeys(keys) {
		guard := r.ref(key)
		var err error
		if wait {
			err = guard.entry.sem.Acquire(ctx, lockWeight(key))
		} else if !guard.entry.sem.TryAcquire(lockWeight(key)) {
			err = errFastLockFailed
		}
		if err != nil {
			guard.unref()
			guards.Unlock()
			return nil, err
		}
		guards.append(guard)
	}
	return guards, nil
}

// Lock identity excludes Shared. Take a mixed-mode key once, exclusively,
// so a request cannot block on its own read lock.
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
