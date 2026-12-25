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
	releaseContext, release := context.WithCancel(context.Background())
	defer release()
	child := &cancelableChildStream{
		started: make(chan struct{}), canceled: make(chan struct{}),
		release: releaseContext.Done(),
	}
	streams := NewChildStreams[int]([]ReduceStream[int]{child})
	received := make(chan error, 1)
	go func() {
		received <- streams.ReceiveUntilReady(func(int) bool { return false }, func(int, int) error {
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
	require.ErrorIs(t, streams.ReceiveUntilReady(func(int) bool { return true }, nil), context.Canceled)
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

type bufferedTryRecvStream struct {
	chunks    []int
	recvCalls int
	tryCalls  int
}

func (s *bufferedTryRecvStream) TryRecv() (int, bool, error) {
	s.tryCalls++
	if len(s.chunks) > 0 {
		v := s.chunks[0]
		s.chunks = s.chunks[1:]
		return v, true, nil
	}
	return 0, true, io.EOF
}

func (s *bufferedTryRecvStream) Recv() (int, error) {
	s.recvCalls++
	chunk, _, err := s.TryRecv()
	return chunk, err
}

func (*bufferedTryRecvStream) Close() error            { return nil }
func (*bufferedTryRecvStream) Interrupt() (int, error) { return 0, merr.ErrServiceUnimplemented }

func TestChildStreamsTryRecvDrainsBufferedWithoutSpawning(t *testing.T) {
	a := &bufferedTryRecvStream{chunks: []int{10}}
	b := &bufferedTryRecvStream{chunks: []int{20}}
	streams := NewChildStreams[int]([]ReduceStream[int]{a, b})
	defer streams.Close()

	got := make([]int, 2)
	has := make([]bool, 2)
	err := streams.ReceiveUntilReady(
		func(i int) bool { return has[i] },
		func(i int, chunk int) error {
			got[i] = chunk
			has[i] = true
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int{10, 20}, got)
	require.Zero(t, a.recvCalls, "buffered first Chunk should not spawn a Recv goroutine")
	require.Zero(t, b.recvCalls, "buffered first Chunk should not spawn a Recv goroutine")

	// Draining terminal non-blocking EOF should also avoid spawning Recv goroutines.
	has[0], has[1] = false, false
	require.NoError(t, streams.ReceiveUntilReady(
		func(i int) bool { return has[i] },
		func(int, int) error { t.Fatal("unexpected Chunk after EOF"); return nil },
	))
	require.Zero(t, a.recvCalls)
	require.Zero(t, b.recvCalls)
}
