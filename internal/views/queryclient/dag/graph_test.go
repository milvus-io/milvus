package dag

import (
	"context"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func integerSource(out Ref[int], number int) Node {
	return Source(out, func(context.Context) (Artifact[int], error) { return Artifact[int]{Value: number}, nil })
}

func TestCompileValidatesAllNodes(t *testing.T) {
	a, b, c := Port[int]("a"), Port[int]("b"), Port[int]("c")
	passthrough := func(_ context.Context, n int) (Artifact[int], error) { return Artifact[int]{Value: n}, nil }
	for _, tc := range []struct {
		label   string
		nodes   []Node
		outputs []Output
	}{
		{"no exits", []Node{integerSource(a, 1)}, nil},
		{"nil exit", nil, []Output{nil}},
		{"unknown exit", nil, []Output{a}},
		{"uninitialized node", []Node{{}}, []Output{a}},
		{"duplicate", []Node{integerSource(a, 1), integerSource(a, 2)}, []Output{a}},
		{"missing dependency", []Node{Map(b, a, passthrough)}, []Output{b}},
		{"incorrect exit type", []Node{integerSource(a, 1)}, []Output{Port[string]("a")}},
		{"incorrect input type", []Node{integerSource(a, 1), Map(b, Port[string]("a"), func(context.Context, string) (Artifact[int], error) { panic("unreachable") })}, []Output{b}},
		{"cycle", []Node{Map(b, a, passthrough), Map(a, b, passthrough)}, []Output{b}},
		{"unreachable cycle", []Node{integerSource(a, 1), Map(c, b, passthrough), Map(b, c, passthrough)}, []Output{a}},
	} {
		t.Run(tc.label, func(t *testing.T) {
			g, err := Compile(tc.nodes, tc.outputs...)
			require.Nil(t, g)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
}

func TestGraphFanoutAccounting(t *testing.T) {
	source, left, right, dead := Port[int]("source"), Port[string]("left"), Port[int]("right"), Port[int]("dead")
	out := Port[string]("answer")
	amount := &internalpb.QueryReadUsage{DataBytes: 10, ValidityBits: map[int64]uint64{4: 2}}
	frontiers := map[string]uint64{"empty": 0, "live": 4}
	var calls atomic.Int32
	nodes := []Node{
		Map(left, source, func(_ context.Context, x int) (Artifact[string], error) {
			return Artifact[string]{Value: strconv.Itoa(x), Delta: Delta{ReadUsage: &internalpb.QueryReadUsage{DataBytes: 4}, ChannelSnapshots: map[string]uint64{"live": 5}}}, nil
		}),
		Source(dead, func(context.Context) (Artifact[int], error) { panic("unreachable source") }),
		Join(right, source, source, func(_ context.Context, x, y int) (Artifact[int], error) { return Artifact[int]{Value: x + y}, nil }),
		Source(source, func(context.Context) (Artifact[int], error) {
			calls.Add(1)
			return Artifact[int]{Value: 2, Delta: Delta{ReadUsage: amount, ScannedRemoteBytes: 3, ScannedTotalBytes: 7, RelatedDataSize: 56, ChannelSnapshots: frontiers}}, nil
		}),
		Join(out, left, right, func(_ context.Context, x string, y int) (Artifact[string], error) {
			return Artifact[string]{Value: x + strconv.Itoa(y)}, nil
		}),
	}
	g, err := Compile(nodes, out, right, out)
	require.NoError(t, err)
	require.Len(t, g.ops, 4)
	clear(nodes)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			r, err := g.Run(t.Context())
			if !assert.NoError(t, err) {
				return
			}
			v, err := Get(r, out)
			if !assert.NoError(t, err) {
				return
			}
			if v != "24" || r.Delta.ScannedRemoteBytes != 3 || r.Delta.ScannedTotalBytes != 7 || r.Delta.RelatedDataSize != 56 || r.Delta.ReadUsage.DataBytes != 14 || r.Delta.ReadUsage.ValidityBits[4] != 2 {
				t.Errorf("result=%q delta=%+v", v, r.Delta)
			}
			if _, ok := r.Delta.ChannelSnapshots["empty"]; !ok || r.Delta.ChannelSnapshots["live"] != 5 {
				t.Errorf("snapshots=%v", r.Delta.ChannelSnapshots)
			}
			r.Delta.ReadUsage.ValidityBits[4] = 17
			r.Delta.ChannelSnapshots["empty"] = 9
			_, err = Get(r, source)
			if !errors.Is(err, merr.ErrServiceInternal) {
				t.Errorf("read intermediate: %v", err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 8, calls.Load())
	require.EqualValues(t, 2, amount.ValidityBits[4])
	require.Zero(t, frontiers["empty"])
}

func TestGraphCancelsAndJoinsOtherRoots(t *testing.T) {
	a, b := Port[int]("wait"), Port[int]("fail")
	started, stopped := make(chan struct{}), make(chan struct{})
	want := merr.ErrServiceUnavailable
	g, err := Compile([]Node{
		Source(a, func(ctx context.Context) (Artifact[int], error) {
			close(started)
			<-ctx.Done()
			close(stopped)
			return Artifact[int]{}, context.Cause(ctx)
		}),
		Source(b, func(ctx context.Context) (Artifact[int], error) {
			select {
			case <-started:
				return Artifact[int]{}, want
			case <-ctx.Done():
				return Artifact[int]{}, context.Cause(ctx)
			}
		}),
	}, a, b)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	r, err := g.Run(ctx)
	require.Nil(t, r)
	require.ErrorIs(t, err, want)
	select {
	case <-stopped:
	default:
		t.Fatal("sibling still running")
	}
	ctx2, cancel2 := context.WithCancelCause(t.Context())
	cancel2(want)
	r, err = g.Run(ctx2)
	require.ErrorIs(t, err, want)
	require.Nil(t, r)
}

func TestAccountingOverflowDiscardsResults(t *testing.T) {
	a, b := Port[int]("a"), Port[int]("b")
	node := func(ctx context.Context) (Artifact[int], error) {
		return Artifact[int]{Delta: Delta{ReadUsage: &internalpb.QueryReadUsage{DataBytes: math.MaxUint64}}}, nil
	}
	g, err := Compile([]Node{Source(a, node), Source(b, node)}, a, b)
	require.NoError(t, err)
	r, err := g.Run(t.Context())
	require.Nil(t, r)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestNilInterfaceArtifact(t *testing.T) {
	p := Port[error]("err")
	g, err := Compile([]Node{Source(p, func(context.Context) (Artifact[error], error) { return Artifact[error]{}, nil })}, p)
	require.NoError(t, err)
	r, err := g.Run(t.Context())
	require.NoError(t, err)
	v, err := Get(r, p)
	require.NoError(t, err)
	require.Nil(t, v)
}
