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

package clusteringindex

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
)

type gatedReadChunkManager struct {
	storage.ChunkManager
	readStarted chan struct{}
	unblockRead chan struct{}
	startedOnce sync.Once
	readCalls   atomic.Int32
}

func (g *gatedReadChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	g.readCalls.Add(1)
	g.startedOnce.Do(func() {
		close(g.readStarted)
	})
	select {
	case <-g.unblockRead:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.ChunkManager.Read(ctx, filePath)
}

type countingReadChunkManager struct {
	storage.ChunkManager
	reads atomic.Int32
}

func (c *countingReadChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	c.reads.Add(1)
	return c.ChunkManager.Read(ctx, filePath)
}

func TestHeadSingleflightCoalescesAndReleasesImmediatelyWhenIdle(t *testing.T) {
	baseCtx := context.Background()
	cm, snapshot, centroids, queries := headFixture(t, schemapb.DataType_FloatVector, "L2")
	files, err := Build(baseCtx, cm, snapshot, centroids, cm.RootPath()+"/attempt-sf")
	require.NoError(t, err)
	snapshot.GetVector().HeadIndexFiles = files

	gatedCM := &gatedReadChunkManager{
		ChunkManager: cm,
		readStarted:  make(chan struct{}),
		unblockRead:  make(chan struct{}),
	}

	sf := NewHeadSingleflight()
	ctx1, cancel1 := context.WithCancel(baseCtx)
	defer cancel1()

	err1Ch := make(chan error, 1)
	go func() {
		lease, err := sf.Acquire(ctx1, gatedCM, snapshot)
		if lease != nil {
			lease.Release()
		}
		err1Ch <- err
	}()

	select {
	case <-gatedCM.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for leader Read to start")
	}

	type res2 struct {
		lease *SharedHeadLease
		err   error
	}
	res2Ch := make(chan res2, 1)
	go func() {
		l, e := sf.Acquire(baseCtx, gatedCM, snapshot)
		res2Ch <- res2{lease: l, err: e}
	}()

	key := headFilesKey(snapshot)
	require.Eventually(t, func() bool {
		sf.mu.Lock()
		defer sf.mu.Unlock()
		call := sf.inflight[key]
		return call != nil && call.waiters == 2
	}, 5*time.Second, 5*time.Millisecond)

	// Canceling caller 1 must not abort coalesced caller 2.
	cancel1()
	select {
	case err1 := <-err1Ch:
		require.ErrorIs(t, err1, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for canceled caller to return")
	}

	close(gatedCM.unblockRead)
	var r2 res2
	select {
	case r2 = <-res2Ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for coalesced caller to finish")
	}
	require.NoError(t, r2.err)
	require.NotNil(t, r2.lease)
	require.Equal(t, int32(len(files)), gatedCM.readCalls.Load())

	// While r2.lease is active, another concurrent caller shares the live handle without re-reading.
	lease3, err := sf.Acquire(baseCtx, gatedCM, snapshot)
	require.NoError(t, err)
	require.Same(t, r2.lease.Index(), lease3.Index())
	require.Equal(t, int32(len(files)), gatedCM.readCalls.Load())

	labels, _, err := r2.lease.Index().Search(baseCtx, queries, 3, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2}, labels)

	// Once all active leases release, zero idle entries remain cached.
	r2.lease.Release()
	sf.mu.Lock()
	require.Equal(t, 1, len(sf.active))
	sf.mu.Unlock()

	lease3.Release()
	sf.mu.Lock()
	require.Empty(t, sf.active)
	require.Empty(t, sf.inflight)
	sf.mu.Unlock()

	// A subsequent task after idle release loads fresh from storage (confirming no resident cache).
	countCM := &countingReadChunkManager{ChunkManager: cm}
	lease4, err := sf.Acquire(baseCtx, countCM, snapshot)
	require.NoError(t, err)
	require.Equal(t, int32(len(files)), countCM.reads.Load())
	lease4.Release()
	sf.mu.Lock()
	require.Empty(t, sf.active)
	sf.mu.Unlock()
}

type twoFlightChunkManager struct {
	storage.ChunkManager
	flight1Started chan struct{}
	unblockFlight1 chan struct{}
	calls          atomic.Int32
}

func (m *twoFlightChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	n := m.calls.Add(1)
	if n == 1 {
		close(m.flight1Started)
		// Deliberately ignore ctx.Done() until unblockFlight1 to simulate an in-flight
		// CGo / storage call that finishes slightly after its caller canceled.
		<-m.unblockFlight1
	}
	return m.ChunkManager.Read(context.Background(), filePath)
}

func TestHeadSingleflightCrossFlightCancelDoesNotCorruptNextFlight(t *testing.T) {
	baseCtx := context.Background()
	cm, snapshot, centroids, queries := headFixture(t, schemapb.DataType_FloatVector, "L2")
	files, err := Build(baseCtx, cm, snapshot, centroids, cm.RootPath()+"/attempt-sf-race")
	require.NoError(t, err)
	snapshot.GetVector().HeadIndexFiles = files

	raceCM := &twoFlightChunkManager{
		ChunkManager:   cm,
		flight1Started: make(chan struct{}),
		unblockFlight1: make(chan struct{}),
	}
	sf := NewHeadSingleflight()

	// Flight 1 starts and blocks inside Read, then its sole caller cancels ctx1.
	ctx1, cancel1 := context.WithCancel(baseCtx)
	err1Ch := make(chan error, 1)
	go func() {
		lease, err := sf.Acquire(ctx1, raceCM, snapshot)
		if lease != nil {
			lease.Release()
		}
		err1Ch <- err
	}()
	<-raceCM.flight1Started
	cancel1()
	require.ErrorIs(t, <-err1Ch, context.Canceled)

	// Flight 2 immediately starts on the exact same key and completes BEFORE Flight 1's background goroutine returns.
	lease2, err := sf.Acquire(baseCtx, raceCM, snapshot)
	require.NoError(t, err)
	require.NotNil(t, lease2)

	// Now unblock Flight 1's lingering leader goroutine: it must NOT overwrite sf.active or delete Flight 2's handle.
	close(raceCM.unblockFlight1)
	time.Sleep(30 * time.Millisecond)

	lease3, err := sf.Acquire(baseCtx, raceCM, snapshot)
	require.NoError(t, err)
	require.Same(t, lease2.Index(), lease3.Index(), "Flight 1 completion must not overwrite Flight 2 active entry")

	labels, _, err := lease2.Index().Search(baseCtx, queries, 3, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2}, labels)

	lease3.Release()
	lease2.Release()
	sf.mu.Lock()
	require.Empty(t, sf.active)
	require.Empty(t, sf.inflight)
	sf.mu.Unlock()
}
