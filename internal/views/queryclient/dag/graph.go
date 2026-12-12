package dag

import (
	"context"
	"reflect"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Ref names one output of type T. Named references can point forward, so the
// frontend can declare nodes independently of their eventual execution order.
type Ref[T any] struct{ name string }

func Port[T any](name string) Ref[T] { return Ref[T]{name: name} }

type port struct {
	name string
	typ  reflect.Type
}

func (r Ref[T]) port() port { return port{r.name, reflect.TypeFor[T]()} }

// Output permits several differently typed exits in one graph.
type Output interface{ port() port }

type value struct {
	artifact any // Always an Artifact[T], including when its Value is nil.
	delta    Delta
}

// Node's typed constructors own its immutable port and operation descriptors.
type Node struct {
	out port
	in  []port
	run func(context.Context, []value) (value, error)
}

func Source[T any](out Ref[T], run func(context.Context) (Artifact[T], error)) Node {
	return Node{out: out.port(), run: func(ctx context.Context, _ []value) (value, error) {
		v, err := run(ctx)
		return value{v, v.Delta}, err
	}}
}

func Map[I, O any](out Ref[O], in Ref[I], run func(context.Context, I) (Artifact[O], error)) Node {
	return Node{out: out.port(), in: []port{in.port()}, run: func(ctx context.Context, inputs []value) (value, error) {
		v, err := run(ctx, inputs[0].artifact.(Artifact[I]).Value)
		return value{v, v.Delta}, err
	}}
}

func Join[A, B, O any](out Ref[O], a Ref[A], b Ref[B], run func(context.Context, A, B) (Artifact[O], error)) Node {
	return Node{out: out.port(), in: []port{a.port(), b.port()}, run: func(ctx context.Context, inputs []value) (value, error) {
		v, err := run(ctx, inputs[0].artifact.(Artifact[A]).Value, inputs[1].artifact.(Artifact[B]).Value)
		return value{v, v.Delta}, err
	}}
}

type operation struct {
	node   Node
	inputs []int
	users  []int
}

// Graph contains only immutable, output-reachable operations. Run may be
// called concurrently, and each invocation owns its outputs and ready counts.
type Graph struct {
	ops   []operation
	exits map[port]int
}

// Compile checks all declared edges and cycles, then retains only the
// transitive dependencies of the requested outputs.
func Compile(nodes []Node, outputs ...Output) (*Graph, error) {
	if len(outputs) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("query graph needs at least one output")
	}
	index := make(map[string]int, len(nodes))
	for i, n := range nodes {
		if n.out.name == "" {
			return nil, merr.WrapErrServiceInternalMsg("query graph has unnamed node")
		}
		if _, ok := index[n.out.name]; ok {
			return nil, merr.WrapErrServiceInternalMsg("duplicate query node %q", n.out.name)
		}
		index[n.out.name] = i
	}
	lookup := func(p port) (int, error) {
		i, ok := index[p.name]
		if !ok {
			return 0, merr.WrapErrServiceInternalMsg("unknown query graph port %q", p.name)
		}
		if nodes[i].out.typ != p.typ {
			return 0, merr.WrapErrServiceInternalMsg("query port %q produces %v, expected %v", p.name, nodes[i].out.typ, p.typ)
		}
		return i, nil
	}
	const visiting = -1
	// 0 = unseen, -1 = visiting, otherwise the 1-based topological position.
	position := make([]int, len(nodes))
	g := &Graph{exits: make(map[port]int, len(outputs))}
	var visit func(int) error
	visit = func(i int) error {
		switch position[i] {
		case visiting:
			return merr.WrapErrServiceInternalMsg("cycle at query node %q", nodes[i].out.name)
		case 0:
		default:
			return nil
		}
		position[i] = visiting
		op := operation{node: nodes[i]}
		for _, p := range op.node.in {
			j, err := lookup(p)
			if err != nil {
				return err
			}
			if err := visit(j); err != nil {
				return err
			}
			op.inputs = append(op.inputs, position[j]-1)
		}
		g.ops = append(g.ops, op)
		position[i] = len(g.ops)
		return nil
	}
	for _, output := range outputs {
		if output == nil {
			return nil, merr.WrapErrServiceInternalMsg("query graph has nil output")
		}
		p := output.port()
		i, err := lookup(p)
		if err != nil {
			return nil, err
		}
		if err := visit(i); err != nil {
			return nil, err
		}
		g.exits[p] = position[i] - 1
	}
	reachable := len(g.ops)
	for i := range nodes {
		if err := visit(i); err != nil {
			return nil, err
		}
	}
	// Release the closures and configurations of pruned nodes.
	clear(g.ops[reachable:])
	g.ops = g.ops[:reachable]
	for i, op := range g.ops {
		for _, j := range op.inputs {
			g.ops[j].users = append(g.ops[j].users, i)
		}
	}
	return g, nil
}
