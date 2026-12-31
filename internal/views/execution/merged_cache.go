package execution

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

// A nonzero-sized identity pins neither the member's plan nor its results.
// Each prepared input fixes both the plan and the vectors for its lifetime.
type inputID struct{ _ byte }

// Keep two ordered groups per leading input so alternating segment sets do not thrash. Evicted groups
// remain alive only while in flight. This mutex is local to preparation and
// never held across segment execution or under the scheduler lock.
type mergedCache[T any] struct {
	mu             sync.Mutex
	last, previous *mergedEntry[T]
}

type mergedEntry[T any] struct {
	ids     []*inputID
	value   T
	dispose func()
	refs    atomic.Int64
}

func (e *mergedEntry[T]) drop() {
	if e != nil && e.refs.Add(-1) == 0 {
		e.dispose()
	}
}

func (c *mergedCache[T]) clear() {
	c.mu.Lock()
	old, previous := c.last, c.previous
	c.last, c.previous = nil, nil
	c.mu.Unlock()
	previous.drop()
	old.drop()
}

// The caller transfers ownership of ids and holds a stage reference through
// the scan. Cancellation never invalidates another worker's reference.
func (c *mergedCache[T]) acquire(ctx context.Context, ids []*inputID, build func() (T, func(), error)) (*mergedEntry[T], error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e := c.last; e != nil && slices.Equal(e.ids, ids) {
		e.refs.Add(1)
		return e, nil
	}
	if e := c.previous; e != nil && slices.Equal(e.ids, ids) {
		c.last, c.previous = e, c.last
		e.refs.Add(1)
		return e, nil
	}
	value, dispose, err := build()
	if err != nil {
		return nil, err
	}
	e := &mergedEntry[T]{ids: ids, value: value, dispose: dispose}
	e.refs.Store(2) // one cache reference and one scan
	old := c.previous
	c.previous, c.last = c.last, e
	old.drop()
	return e, nil
}
