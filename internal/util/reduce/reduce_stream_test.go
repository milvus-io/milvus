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

package reduce

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type cancelableChildStream struct {
	started   chan struct{}
	canceled  chan struct{}
	release   <-chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func (s *cancelableChildStream) Recv() (int, error) {
	close(s.started)
	<-s.canceled
	<-s.release
	return 0, context.Canceled
}

func (s *cancelableChildStream) Close() error {
	s.closeOnce.Do(func() { close(s.canceled) })
	return s.closeErr
}

func (*cancelableChildStream) Interrupt() (int, error) {
	panic("child receive scheduling must not call Interrupt")
}

func TestChildStreamsCancelAndClose(t *testing.T) {
	for _, mode := range []string{"all", "any"} {
		t.Run(mode, func(t *testing.T) {
			releaseContext, release := context.WithCancel(context.Background())
			defer release()
			child := &cancelableChildStream{
				started: make(chan struct{}), canceled: make(chan struct{}),
				release: releaseContext.Done(),
			}
			streams := NewChildStreams[int]([]ReduceStream[int]{child})
			receive := streams.ReceiveUntilReady
			if mode == "any" {
				receive = streams.ReceiveAnyReady
			}
			received := make(chan error, 1)
			go func() {
				received <- receive(func(int) bool { return false }, func(int, int) error {
					t.Error("canceled receive must not accept a Chunk")
					return nil
				})
			}()
			select {
			case <-child.started:
			case <-time.After(5 * time.Second):
				t.Fatal("child Recv did not start")
			}

			streams.Cancel()
			streams.Cancel()
			select {
			case err := <-received:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("Cancel did not wake the receive wait")
			}
			select {
			case <-child.canceled:
				t.Fatal("Cancel must not close a child before the owner unwinds")
			default:
			}

			closed := make(chan error, 1)
			go func() { closed <- streams.Close() }()
			select {
			case <-child.canceled:
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not cancel the child")
			}
			select {
			case <-closed:
				t.Fatal("Close did not wait for the pending receive")
			default:
			}
			release()
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not join the pending receive")
			}
			require.Empty(t, streams.completions)
			require.Equal(t, []bool{false}, streams.receiving)
			require.NoError(t, streams.Close())
			require.ErrorIs(t, receive(func(int) bool { return true }, nil), context.Canceled)
		})
	}
}

func TestChildStreamsClosePreservesSingleErrorCode(t *testing.T) {
	closeErr := merr.WrapErrParameterInvalidMsg("child cleanup failed")
	child := &cancelableChildStream{canceled: make(chan struct{}), closeErr: closeErr}
	streams := NewChildStreams[int]([]ReduceStream[int]{child})
	err := streams.Close()
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, int32(1100), merr.Status(err).GetCode())
	require.ErrorIs(t, streams.Close(), closeErr)
}

func TestChildStreamsClosePreservesMultipleErrors(t *testing.T) {
	first := merr.WrapErrParameterInvalidMsg("first cleanup failed")
	second := merr.WrapErrServiceInternalMsg("second cleanup failed")
	streams := NewChildStreams[int]([]ReduceStream[int]{
		&cancelableChildStream{canceled: make(chan struct{}), closeErr: first},
		&cancelableChildStream{canceled: make(chan struct{}), closeErr: second},
	})
	err := streams.Close()
	require.ErrorIs(t, err, first)
	require.ErrorIs(t, err, second)
}

type scriptedChildStream struct {
	chunks []int
	next   int
	recvs  atomic.Int32
	closed atomic.Int32
}

func (s *scriptedChildStream) Recv() (int, error) {
	s.recvs.Add(1)
	if s.next >= len(s.chunks) {
		return 0, io.EOF
	}
	v := s.chunks[s.next]
	s.next++
	return v, nil
}

func (s *scriptedChildStream) Close() error {
	s.closed.Add(1)
	return nil
}

func (*scriptedChildStream) Interrupt() (int, error) {
	panic("not implemented")
}

func TestChildStreamsReusesPullLoopAndRespectsBackpressure(t *testing.T) {
	for _, mode := range []string{"all", "any"} {
		t.Run(mode, func(t *testing.T) {
			c0 := &scriptedChildStream{chunks: []int{1, 2, 3}}
			c1 := &scriptedChildStream{chunks: []int{10, 20}}
			streams := NewChildStreams[int]([]ReduceStream[int]{c0, c1})
			buf := make([][]int, 2)
			receive := streams.ReceiveUntilReady
			if mode == "any" {
				receive = streams.ReceiveAnyReady
			}

			var collected []int
			for {
				err := receive(
					func(i int) bool { return len(buf[i]) > 0 },
					func(i int, chunk int) error {
						buf[i] = append(buf[i], chunk)
						return nil
					},
				)
				require.NoError(t, err)
				progressed := false
				for i := range buf {
					if len(buf[i]) > 0 {
						collected = append(collected, buf[i][0])
						buf[i] = buf[i][1:]
						progressed = true
					}
				}
				if !progressed {
					break
				}
			}
			require.ElementsMatch(t, []int{1, 2, 3, 10, 20}, collected)
			require.Equal(t, int32(4), c0.recvs.Load())
			require.Equal(t, int32(3), c1.recvs.Load())
			require.True(t, streams.IsDrained(0))
			require.True(t, streams.IsDrained(1))
			require.NoError(t, streams.Close())
			require.Equal(t, int32(1), c0.closed.Load())
			require.Equal(t, int32(1), c1.closed.Load())
		})
	}

	// Early Close after receiving Chunk 0 must stop the idle pull goroutine cleanly.
	child := &scriptedChildStream{chunks: []int{1, 2, 3}}
	streams := NewChildStreams[int]([]ReduceStream[int]{child})
	got := 0
	err := streams.ReceiveUntilReady(
		func(int) bool { return got > 0 },
		func(_ int, chunk int) error {
			got = chunk
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, 1, got)
	require.Equal(t, int32(1), child.recvs.Load())
	require.NoError(t, streams.Close())
	require.Equal(t, int32(1), child.recvs.Load())
	require.Equal(t, int32(1), child.closed.Load())
}
