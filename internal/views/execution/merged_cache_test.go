package execution

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
)

func TestMergedCacheLifetime(t *testing.T) {
	var c mergedCache[int]
	a, b, d := new(inputID), new(inputID), new(inputID)
	ids := []*inputID{a, b, d}
	var builds, frees atomic.Int32
	build := func() (int, func(), error) { return int(builds.Add(1)), func() { frees.Add(1) }, nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var ready, finished sync.WaitGroup
	resume := make(chan struct{})
	for range 32 {
		ready.Add(1)
		finished.Go(func() {
			e, err := c.acquire(ctx, ids, build)
			ready.Done()
			if err != nil {
				t.Error(err)
				return
			}
			defer e.drop()
			<-resume
			if e.value != 1 {
				t.Error("unexpected group")
			}
		})
	}
	ready.Wait()
	cancel()
	if _, err := c.acquire(ctx, ids, build); !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	for _, key := range [][]*inputID{{a, d, b}, ids, {a, d, b}, {a, d, new(inputID)}, {a, d}} {
		e, err := c.acquire(context.Background(), key, build)
		if err != nil {
			t.Error(err)
			continue
		}
		e.drop()
	}
	c.clear()
	if builds.Load() != 4 || frees.Load() != 3 {
		t.Errorf("builds=%d frees=%d", builds.Load(), frees.Load())
	}
	close(resume)
	finished.Wait()
	if frees.Load() != 4 {
		t.Error("last scan did not free group")
	}
}

func TestMergedCacheRetry(t *testing.T) {
	var c mergedCache[int]
	ids := []*inputID{new(inputID), new(inputID)}
	bad := errors.New("parse")
	if _, err := c.acquire(t.Context(), ids, func() (int, func(), error) { return 0, nil, bad }); err != bad {
		t.Fatal(err)
	}
	e, err := c.acquire(t.Context(), ids, func() (int, func(), error) { return 1, func() {}, nil })
	if err != nil {
		t.Fatal(err)
	}
	e.drop()
	c.clear()
}
