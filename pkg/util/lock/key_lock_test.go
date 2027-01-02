package lock

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestKeyLock(t *testing.T) {
	keys := []string{"Milvus", "Blazing", "Fast"}

	keyLock := NewKeyLock[string]()

	keyLock.Lock(keys[0])
	keyLock.Lock(keys[1])
	keyLock.Lock(keys[2])

	// should work
	wg := sync.WaitGroup{}
	wg.Add(2)
	go func() {
		keyLock.Lock(keys[0])
		keyLock.Unlock(keys[0])
		wg.Done()
	}()

	go func() {
		keyLock.Lock(keys[0])
		keyLock.Unlock(keys[0])
		wg.Done()
	}()

	assert.Equal(t, keyLock.size(), 3)

	time.Sleep(10 * time.Millisecond)
	keyLock.Unlock(keys[0])
	keyLock.Unlock(keys[1])
	keyLock.Unlock(keys[2])
	wg.Wait()

	assert.Equal(t, keyLock.size(), 0)
}

func TestKeyRLock(t *testing.T) {
	keys := []string{"Milvus", "Blazing", "Fast"}

	keyLock := NewKeyLock[string]()

	keyLock.RLock(keys[0])
	keyLock.RLock(keys[0])

	// should work
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		keyLock.Lock(keys[0])
		keyLock.Unlock(keys[0])
		wg.Done()
	}()

	time.Sleep(10 * time.Millisecond)
	keyLock.RUnlock(keys[0])
	keyLock.RUnlock(keys[0])

	wg.Wait()
	assert.Equal(t, keyLock.size(), 0)
}

func TestNewKeyLock(t *testing.T) {
	keyLock := NewKeyLock[string]()
	keyLock.Lock("a")
	keyLock.Lock("b")

	keyLock.Unlock("a")
	keyLock.Unlock("b")

	assert.Equal(t, 0, keyLock.size())
	keyLock.keyLocksMutex.Lock()
	keyLen := len(keyLock.refLocks)
	keyLock.keyLocksMutex.Unlock()
	assert.Equal(t, 0, keyLen)
}

func TestKeyLockTryLock(t *testing.T) {
	keyLock := NewKeyLock[string]()
	ok := keyLock.TryLock("a")
	assert.True(t, ok)
	ok = keyLock.TryLock("b")
	assert.True(t, ok)

	ok = keyLock.TryLock("a")
	assert.False(t, ok)
	ok = keyLock.TryLock("b")
	assert.False(t, ok)

	ok = keyLock.TryRLock("a")
	assert.False(t, ok)
	ok = keyLock.TryRLock("b")
	assert.False(t, ok)

	assert.Equal(t, 2, keyLock.size())
	keyLock.Unlock("a")
	keyLock.Unlock("b")
	assert.Zero(t, keyLock.size())

	ok = keyLock.TryRLock("a")
	assert.True(t, ok)
	ok = keyLock.TryRLock("b")
	assert.True(t, ok)

	ok = keyLock.TryLock("a")
	assert.False(t, ok)
	ok = keyLock.TryLock("b")
	assert.False(t, ok)

	ok = keyLock.TryRLock("a")
	assert.True(t, ok)
	ok = keyLock.TryRLock("b")
	assert.True(t, ok)

	assert.Equal(t, 2, keyLock.size())
	keyLock.RUnlock("a")
	keyLock.RUnlock("b")
	assert.Equal(t, 2, keyLock.size())

	keyLock.RUnlock("a")
	keyLock.RUnlock("b")
	assert.Equal(t, 0, keyLock.size())
}

func TestTryLockMany(t *testing.T) {
	keyLock := NewKeyLock[int]()

	// All keys free: acquire the whole set atomically.
	assert.True(t, keyLock.TryLockMany([]int{1, 2, 3}))
	assert.Equal(t, 3, keyLock.size())

	// Any overlapping key held makes the whole attempt fail and leave nothing new
	// held: size is unchanged and the disjoint keys stay free afterwards.
	assert.False(t, keyLock.TryLockMany([]int{3, 4, 5}))
	assert.Equal(t, 3, keyLock.size())
	assert.True(t, keyLock.TryLock(4))
	assert.True(t, keyLock.TryLock(5))
	keyLock.Unlock(4)
	keyLock.Unlock(5)

	keyLock.UnlockMany([]int{1, 2, 3})
	assert.Zero(t, keyLock.size())

	// A fully disjoint attempt after release succeeds again.
	assert.True(t, keyLock.TryLockMany([]int{7, 8}))
	keyLock.UnlockMany([]int{8, 7})
	assert.Zero(t, keyLock.size())
}

// TestTryLockManyContendedSingleKey pins the rollback path: when a single-key
// holder owns exactly one member of the requested set, the batch attempt fails
// and releases every other member it briefly touched, so a plain Lock on those
// members proceeds without blocking.
func TestTryLockManyContendedSingleKey(t *testing.T) {
	keyLock := NewKeyLock[int]()
	keyLock.Lock(2)

	assert.False(t, keyLock.TryLockMany([]int{1, 2, 3}))
	// 1 and 3 must be free (rolled back), only 2 remains held.
	assert.True(t, keyLock.TryLock(1))
	assert.True(t, keyLock.TryLock(3))
	keyLock.Unlock(1)
	keyLock.Unlock(3)
	keyLock.Unlock(2)
	assert.Zero(t, keyLock.size())
}

// TestTryLockManyAtomicity asserts the mutual-exclusion guarantee under
// contention: two workers repeatedly grabbing overlapping sets must never both
// hold the set at once. A non-atomic ordered acquire could interleave partial
// holds; TryLockMany cannot.
func TestTryLockManyAtomicity(t *testing.T) {
	keyLock := NewKeyLock[int]()
	setA := []int{1, 2, 3}
	setB := []int{3, 4, 5} // overlaps A on key 3

	var inside int32
	worker := func(keys []int, wg *sync.WaitGroup) {
		defer wg.Done()
		for i := 0; i < 2000; i++ {
			if !keyLock.TryLockMany(keys) {
				continue
			}
			// Only one holder of an overlapping set may be here at a time.
			if atomic.AddInt32(&inside, 1) != 1 {
				atomic.AddInt32(&inside, -1)
				keyLock.UnlockMany(keys)
				t.Errorf("two batches held overlapping sets simultaneously")
				return
			}
			atomic.AddInt32(&inside, -1)
			keyLock.UnlockMany(keys)
		}
	}

	wg := sync.WaitGroup{}
	wg.Add(2)
	go worker(setA, &wg)
	go worker(setB, &wg)
	wg.Wait()
	assert.Zero(t, keyLock.size())
}

func TestLockManyAcquiresAndReleases(t *testing.T) {
	keyLock := NewKeyLock[int64]()
	keys := []int64{1, 2, 3}
	LockManyOrdered(keyLock, keys)
	for _, key := range keys {
		assert.False(t, keyLock.TryLock(key))
	}
	keyLock.UnlockMany(keys)
	assert.Zero(t, keyLock.size())
	assert.True(t, keyLock.TryLockMany(keys))
	keyLock.UnlockMany(keys)
}

func TestLockManyWaitsForHeldKey(t *testing.T) {
	keyLock := NewKeyLock[int64]()
	keyLock.Lock(2)

	done := make(chan struct{})
	go func() {
		LockManyOrdered(keyLock, []int64{1, 2, 3})
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("LockManyOrdered completed while a key was held elsewhere")
	case <-time.After(50 * time.Millisecond):
	}
	keyLock.Unlock(2)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("LockManyOrdered did not complete after the held key was released")
	}
	keyLock.UnlockMany([]int64{1, 2, 3})
	assert.Zero(t, keyLock.size())
}

// The starvation regression LockManyOrdered exists for: a sustained stream of
// single-key Lock callers keeps the hot key's mutex in Go's starvation mode,
// in which unlock hands the mutex directly to the queue head and TryLock —
// and therefore TryLockMany — fails unconditionally no matter when it retries.
// LockManyOrdered joins the FIFO queue instead and must complete in bounded time.
func TestLockManyBoundedUnderSustainedSingleKeyContention(t *testing.T) {
	keyLock := NewKeyLock[int64]()
	const hotKey = int64(7)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				keyLock.Lock(hotKey)
				// Hold long enough that competing waiters queue past the 1ms
				// starvation-mode trigger.
				time.Sleep(2 * time.Millisecond)
				keyLock.Unlock(hotKey)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		LockManyOrdered(keyLock, []int64{5, hotKey, 9})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("LockManyOrdered starved under sustained single-key contention")
	}
	keyLock.UnlockMany([]int64{5, hotKey, 9})
	close(stop)
	wg.Wait()
	assert.Zero(t, keyLock.size())
}

func TestLockManyOrderedSortsAndDeduplicates(t *testing.T) {
	keyLock := NewKeyLock[int64]()
	// Unsorted input with a duplicate: the raw ordered-blocking loop would self-deadlock on the
	// repeated key; LockManyOrdered must normalize and complete.
	LockManyOrdered(keyLock, []int64{3, 1, 3, 2})
	for _, key := range []int64{1, 2, 3} {
		assert.False(t, keyLock.TryLock(key))
	}
	keyLock.UnlockMany([]int64{1, 2, 3})
	assert.Zero(t, keyLock.size())
}

// Two acquirers handing LockManyOrdered opposite input orders must not deadlock:
// the internal sort is what collapses both onto the one global acquisition order.
func TestLockManyOrderedConcurrentReversedInputs(t *testing.T) {
	keyLock := NewKeyLock[int64]()
	var wg sync.WaitGroup
	worker := func(keys []int64) {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			LockManyOrdered(keyLock, keys)
			keyLock.UnlockMany([]int64{1, 2, 3})
		}
	}
	wg.Add(2)
	go worker([]int64{1, 2, 3})
	go worker([]int64{3, 2, 1})
	wg.Wait()
	assert.Zero(t, keyLock.size())
}

func TestKeyLockUnlockBeforeReturningToPool(t *testing.T) {
	const iterations = 20000

	runCase := func(t *testing.T, name string, releaser func(*KeyLock[int]), acquirer func(*KeyLock[int]) bool) {
		t.Run(name, func(t *testing.T) {
			kl1 := NewKeyLock[int]()
			kl2 := NewKeyLock[int]()

			stop := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						releaser(kl1)
					}
				}
			}()

			var spuriousFailures atomic.Int32
			for i := 0; i < iterations; i++ {
				if !acquirer(kl2) {
					spuriousFailures.Add(1)
				}
			}

			close(stop)
			wg.Wait()

			assert.Zero(t, spuriousFailures.Load(), "uncontended KeyLock observed a still-locked RefLock from shared pool")
			assert.Zero(t, kl1.size())
			assert.Zero(t, kl2.size())
		})
	}

	runCase(t, "Unlock",
		func(kl *KeyLock[int]) {
			kl.Lock(1)
			kl.Unlock(1)
		},
		func(kl *KeyLock[int]) bool {
			if !kl.TryLock(2) {
				return false
			}
			kl.Unlock(2)
			return true
		},
	)

	runCase(t, "RUnlock",
		func(kl *KeyLock[int]) {
			kl.RLock(1)
			kl.RUnlock(1)
		},
		func(kl *KeyLock[int]) bool {
			if !kl.TryLock(2) {
				return false
			}
			kl.Unlock(2)
			return true
		},
	)

	runCase(t, "UnlockMany",
		func(kl *KeyLock[int]) {
			LockManyOrdered(kl, []int{1, 2})
			kl.UnlockMany([]int{1, 2})
		},
		func(kl *KeyLock[int]) bool {
			if !kl.TryLockMany([]int{10, 11}) {
				return false
			}
			kl.UnlockMany([]int{10, 11})
			return true
		},
	)
}
