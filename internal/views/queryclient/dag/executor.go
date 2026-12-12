package dag

import (
	"context"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Results contains the requested exits and their reachable work exactly once.
type Results struct {
	exits map[port]value
	Delta Delta
}

// Get extracts an exit while checking the name and type supplied at compilation.
func Get[T any](r *Results, out Ref[T]) (T, error) {
	v, ok := r.exits[out.port()]
	if !ok {
		var zero T
		return zero, merr.WrapErrServiceInternalMsg("query output %q of type %v was not selected", out.name, out.port().typ)
	}
	return v.artifact.(Artifact[T]).Value, nil
}

func (g *Graph) Run(ctx context.Context) (*Results, error) {
	group, work := errgroup.WithContext(ctx)
	values := make([]value, len(g.ops))
	remaining := make([]int, len(g.ops))
	roots := make([]int, 0)
	for i, op := range g.ops {
		remaining[i] = len(op.inputs)
		if len(op.inputs) == 0 {
			roots = append(roots, i)
		}
	}
	var mu sync.Mutex
	var schedule func(int)
	schedule = func(i int) {
		group.Go(func() error {
			if err := context.Cause(work); err != nil {
				return err
			}
			op := g.ops[i]
			inputs := make([]value, len(op.inputs))
			for j, src := range op.inputs {
				inputs[j] = values[src]
			}
			out, err := op.node.run(work, inputs)
			if err != nil {
				return err
			}
			values[i] = out

			// The last producer sees all previous producers' completed writes
			// through the mutex and starts each consumer exactly once.
			mu.Lock()
			for _, user := range op.users {
				remaining[user]--
				if remaining[user] == 0 {
					schedule(user)
				}
			}
			mu.Unlock()
			return nil
		})
	}
	for _, i := range roots {
		schedule(i)
	}
	err := group.Wait()
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	if err != nil {
		return nil, err
	}
	r := &Results{exits: make(map[port]value, len(g.exits))}
	for _, v := range values {
		if err := r.Delta.add(v.delta); err != nil {
			return nil, err
		}
	}
	for p, i := range g.exits {
		r.exits[p] = values[i]
	}
	return r, nil
}
