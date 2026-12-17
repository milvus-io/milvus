// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dag

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// recv only observes Close. Close may itself need a different stream or a
// worker to finish, so waiting for close synchronously would deadlock.
type blockingStream struct {
	started      chan struct{}
	wake         chan struct{}
	exited       chan struct{}
	waitFor      <-chan struct{}
	closed       chan struct{}
	count        atomic.Int32
	once         sync.Once
	closeErr     error
	panicOnClose bool
}

func newStream() *blockingStream {
	return &blockingStream{started: make(chan struct{}), wake: make(chan struct{}), exited: make(chan struct{}), closed: make(chan struct{})}
}

func (s *blockingStream) recv() {
	close(s.started)
	<-s.wake
	close(s.exited)
}

func (s *blockingStream) Close() error {
	s.count.Add(1)
	s.once.Do(func() {
		close(s.wake)
		if s.waitFor != nil {
			<-s.waitFor
		}
		close(s.closed)
	})
	if s.panicOnClose {
		panic("bad close")
	}
	return s.closeErr
}

func requireClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	default:
		t.Fatal("resource still active when Run returned")
	}
}

func source(b *Builder, id NodeID, s *blockingStream) Ref[*blockingStream] {
	return AddStream(b, constant(NodeSpec{ID: id, OutputMode: OutputStream}, s))
}

func TestTwoPhaseCancellation(t *testing.T) {
	for _, failure := range []string{"sibling", "panic", "parent", "parent during drain", "partial setup"} {
		t.Run(failure, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			rootCause := merr.WrapErrServiceUnavailableMsg("first failure")
			parentCause := merr.WrapErrServiceInternalMsg("request canceled by parent")
			blocked, late, partial := newStream(), newStream(), newStream()
			// The first Close cannot complete until a late stream is registered.
			blocked.waitFor = late.closed
			late.waitFor = blocked.exited
			var b Builder
			handle := source(&b, "open", blocked)
			Add(&b, NewFuncNode(NodeSpec{ID: "sink"}.WithDeps(handle), func(_ context.Context, _ *ExecContext, in Inputs) (Result[int], error) {
				stream, err := MustRead(in, handle)
				if err != nil {
					return Result[int]{}, err
				}
				stream.recv()
				return Result[int]{}, merr.WrapErrServiceInternalMsg("closed receiver")
			}))
			lateStarted := make(chan struct{})
			lateRef := AddStream(&b, NewFuncNode(NodeSpec{ID: "late", OutputMode: OutputStream}, func(ctx context.Context, _ *ExecContext, _ Inputs) (Result[*blockingStream], error) {
				close(lateStarted)
				<-ctx.Done()
				if failure == "parent during drain" {
					cancel(parentCause)
				}
				return Continue(late), nil
			}))
			var ran atomic.Bool
			Add(&b, NewFuncNode(NodeSpec{ID: "never"}.WithDeps(lateRef), func(context.Context, *ExecContext, Inputs) (Result[int], error) {
				ran.Store(true)
				return Continue(0), nil
			}))
			Add(&b, NewFuncNode(NodeSpec{ID: "sibling"}, func(context.Context, *ExecContext, Inputs) (Result[int], error) {
				<-blocked.started
				// Only a source that actually entered Run can publish a late handle.
				<-lateStarted
				switch failure {
				case "panic":
					panic("worker failure")
				case "parent":
					cancel(parentCause)
				case "partial setup":
					// A source remains responsible for resources it never publishes.
					defer partial.Close()
				}
				return Result[int]{}, rootCause
			}))
			graph := build(t, &b, "sink", "sibling", "never")
			done := make(chan error, 1)
			go func() {
				_, err := NewExecutor(ExecConfig{}).Run(ctx, graph)
				done <- err
			}()
			select {
			case err := <-done:
				switch failure {
				case "parent", "parent during drain":
					require.Same(t, parentCause, err)
				case "panic":
					require.ErrorIs(t, err, merr.ErrServiceInternal)
					require.ErrorContains(t, err, "worker failure")
				default:
					require.Same(t, rootCause, err)
				}
			case <-time.After(3 * time.Second):
				cancel(parentCause)
				go late.Close()
				go blocked.Close()
				t.Fatal("scheduler did not unblock Recv and drain late producers")
			}
			require.False(t, ran.Load())
			requireClosed(t, blocked.exited)
			for _, s := range []*blockingStream{blocked, late} {
				requireClosed(t, s.closed)
				require.EqualValues(t, 1, s.count.Load())
			}
			if failure == "partial setup" {
				requireClosed(t, partial.closed)
			}
		})
	}
}

func TestStreamOwnership(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setup   func(*Builder)
		outputs []NodeID
		reason  string
	}{
		{"output", func(b *Builder) { source(b, "s", newStream()) }, []NodeID{"s"}, "non-materialized"},
		{"implicit", func(b *Builder) { Add(b, constant(NodeSpec{ID: "s"}, newStream())) }, []NodeID{"s"}, "AddStream"},
		{"wrong mode", func(b *Builder) { AddStream(b, constant(NodeSpec{ID: "s"}, newStream())) }, []NodeID{"s"}, "output mode"},
		{"two sinks", func(b *Builder) {
			r := source(b, "s", newStream())
			Add(b, constant(NodeSpec{ID: "a"}.WithDeps(r), 1))
			Add(b, constant(NodeSpec{ID: "b"}.WithDeps(r), 1))
		}, []NodeID{"a", "b"}, "one consumer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b Builder
			tc.setup(&b)
			_, err := b.Build(tc.outputs...)
			require.ErrorContains(t, err, tc.reason)
		})
	}
	for _, tc := range []string{"success", "close error", "panic", "partial output", "duplicate", "bypass", "hidden", "nil"} {
		t.Run(tc, func(t *testing.T) {
			var b Builder
			s := newStream()
			failure := merr.WrapErrServiceUnavailableMsg("setup failed")
			switch tc {
			case "close error":
				s.closeErr = merr.WrapErrServiceInternalMsg("close failed")
			case "panic":
				s.panicOnClose = true
			}
			ref := AddStream(&b, NewFuncNode(NodeSpec{ID: "s", OutputMode: OutputStream}, func(context.Context, *ExecContext, Inputs) (Result[*blockingStream], error) {
				switch tc {
				case "partial output":
					return Continue(s), failure
				case "bypass":
					return Skip(s), nil
				case "nil":
					return Continue[*blockingStream](nil), nil
				}
				return Continue(s), nil
			}))
			Add(&b, constant(NodeSpec{ID: "pruned"}.WithDeps(ref), 0))
			switch tc {
			case "duplicate":
				second := AddStream(&b, constant(NodeSpec{ID: "dup", OutputMode: OutputStream}.WithDeps(ref), s))
				Add(&b, constant(NodeSpec{ID: "end"}.WithDeps(second), 1))
			case "hidden":
				Add(&b, constant[any](NodeSpec{ID: "end"}, s))
			default:
				Add(&b, constant(NodeSpec{ID: "end"}.WithDeps(ref), 1))
			}
			result, err := NewExecutor(ExecConfig{}).Run(t.Context(), build(t, &b, "end"))
			switch tc {
			case "success", "nil":
				require.NoError(t, err)
				require.Equal(t, []any{1}, result.Outputs)
			case "close error":
				require.Same(t, s.closeErr, err)
			case "panic":
				require.ErrorContains(t, err, "close panicked")
			case "partial output":
				require.Same(t, failure, err)
			case "duplicate":
				require.ErrorContains(t, err, "more than once")
			default:
				require.ErrorContains(t, err, "materialize or bypass")
			}
			if tc != "nil" {
				require.EqualValues(t, 1, s.count.Load())
				requireClosed(t, s.closed)
			}
		})
	}
}

type valueStream []int

func (valueStream) Close() error { return nil }

func TestConcurrentStreamRegistration(t *testing.T) {
	var tracker streamTracker
	require.ErrorContains(t, tracker.register(valueStream{}, OutputStream, ActionContinue), "pointer identity")
	s := newStream()
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = tracker.register(s, OutputStream, ActionContinue)
			tracker.closeAll()
		}()
	}
	wg.Wait()
	require.NoError(t, tracker.wait())
	require.EqualValues(t, 1, s.count.Load())
	requireClosed(t, s.closed)
}

func TestMaterializedEnvelopeCannotTransferStream(t *testing.T) {
	type envelope struct {
		Next    *envelope
		Handles map[string][]WakeableStream
	}
	var b Builder
	stream := source(&b, "source", newStream())
	Add(&b, constant(NodeSpec{ID: "hidden"}.WithDeps(stream), &envelope{}))
	_, err := b.Build("hidden")
	require.ErrorContains(t, err, "must use AddStream")

	// Even an interface-typed input cannot introduce a live stream.
	var inputs Builder
	arg := AddInput[any](&inputs, "arg")
	g := build(t, &inputs, arg.NodeID())
	s := newStream()
	e := NewExecutor(ExecConfig{})
	_, err = e.Run(t.Context(), g, arg.Bind(s))
	require.ErrorContains(t, err, "materialize or bypass")
	requireClosed(t, s.closed)

	// A consumer cannot use a dynamically typed envelope to hand off the
	// same handle. The source remains its only registered owner.
	s = newStream()
	stream = source(&inputs, "source", s)
	Add(&inputs, constant[any](NodeSpec{ID: "hidden"}.WithDeps(stream), &envelope{
		Handles: map[string][]WakeableStream{"stream": {s}},
	}))
	_, err = e.Run(t.Context(), build(t, &inputs, "hidden"))
	require.ErrorContains(t, err, "contains a stream")
	requireClosed(t, s.closed)
	require.EqualValues(t, 1, s.count.Load())
}
