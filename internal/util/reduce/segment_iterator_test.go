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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSegmentIteratorPullAndCloseOrder(t *testing.T) {
	items := []int{10, 20}
	idx := 0
	var events []string

	it := NewSegmentIterator(
		nil,
		func(ctx context.Context) (int, error) {
			if idx >= len(items) {
				return 0, io.EOF
			}
			v := items[idx]
			idx++
			return v, nil
		},
		func() error {
			events = append(events, "close_native")
			return nil
		},
		func() {
			events = append(events, "release_handle")
		},
	)

	v1, err := it.Recv()
	require.NoError(t, err)
	assert.Equal(t, 10, v1)

	v2, err := it.Recv()
	require.NoError(t, err)
	assert.Equal(t, 20, v2)

	_, err = it.Recv()
	assert.ErrorIs(t, err, io.EOF)

	_, err = it.Interrupt()
	assert.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	require.NoError(t, it.Close())
	require.NoError(t, it.Close()) // idempotent
	assert.Equal(t, []string{"close_native", "release_handle"}, events)

	_, err = it.Recv()
	assert.ErrorIs(t, err, context.Canceled)
}

func TestSegmentIteratorConcurrentCloseJoinsInFlightRecv(t *testing.T) {
	entered := make(chan struct{})
	allowExit := make(chan struct{})
	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}

	it := NewSegmentIterator(
		context.Background(),
		func(ctx context.Context) (string, error) {
			close(entered)
			<-ctx.Done()
			<-allowExit
			record("recv_returned")
			return "", ctx.Err()
		},
		func() error {
			record("close_native")
			return nil
		},
		func() {
			record("release_handle")
		},
	)

	recvDone := make(chan error, 1)
	go func() {
		_, err := it.Recv()
		recvDone <- err
	}()

	<-entered
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- it.Close()
	}()

	select {
	case <-closeDone:
		t.Fatal("Close returned before in-flight Recv exited")
	default:
	}

	close(allowExit)
	assert.ErrorIs(t, <-recvDone, context.Canceled)
	assert.NoError(t, <-closeDone)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"recv_returned", "close_native", "release_handle"}, events)
}
