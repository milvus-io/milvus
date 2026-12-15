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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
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

func TestProcessHeadCacheLeaderCancelDoesNotFailCoalescedWaiter(t *testing.T) {
	baseCtx := context.Background()
	cm, snapshot, centroids, queries := headFixture(t, schemapb.DataType_FloatVector, "L2")
	prefix := cm.RootPath() + "/attempt-sf"
	files, err := Build(baseCtx, cm, snapshot, centroids, prefix)
	require.NoError(t, err)
	snapshot.GetVector().HeadIndexFiles = files

	gatedCM := &gatedReadChunkManager{
		ChunkManager: cm,
		readStarted:  make(chan struct{}),
		unblockRead:  make(chan struct{}),
	}

	cache := NewProcessHeadCache(2, 16*1024*1024)
	ctx1, cancel1 := context.WithCancel(baseCtx)
	defer cancel1()

	err1Ch := make(chan error, 1)
	go func() {
		lease, err := cache.Acquire(ctx1, gatedCM, snapshot)
		if lease != nil {
			lease.Release()
		}
		err1Ch <- err
	}()

	// Wait until leader enters Load -> gatedCM.Read.
	select {
	case <-gatedCM.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for leader Read to start")
	}

	// Start coalesced caller 2 with an active context.
	type res2 struct {
		lease *CachedHeadLease
		err   error
	}
	res2Ch := make(chan res2, 1)
	go func() {
		l, e := cache.Acquire(baseCtx, gatedCM, snapshot)
		res2Ch <- res2{lease: l, err: e}
	}()

	// Wait until caller 2 registers as an active waiter on the inflight call.
	key := headFilesCacheKey(snapshot)
	require.Eventually(t, func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		call := cache.inflight[key]
		return call != nil && call.activeWaiters == 2
	}, 5*time.Second, 5*time.Millisecond)

	// Cancel caller 1 mid-load: caller 1 must return context.Canceled immediately while Read is still blocked.
	cancel1()
	select {
	case err1 := <-err1Ch:
		require.ErrorIs(t, err1, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for canceled leader caller to return")
	}

	// Unblock the shared load: caller 2 must succeed directly from the single load without re-reading.
	close(gatedCM.unblockRead)
	var r2 res2
	select {
	case r2 = <-res2Ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for coalesced waiter to finish")
	}
	require.NoError(t, r2.err)
	require.NotNil(t, r2.lease)
	require.NotNil(t, r2.lease.Index())
	require.Equal(t, int32(len(files)), gatedCM.readCalls.Load())

	labels, _, err := r2.lease.Index().Search(baseCtx, queries, 3, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 2}, labels)
	r2.lease.Release()
}

type countingReadChunkManager struct {
	storage.ChunkManager
	reads atomic.Int32
}

func (c *countingReadChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	c.reads.Add(1)
	return c.ChunkManager.Read(ctx, filePath)
}

func TestProcessHeadCacheKeepsPinnedEntriesDiscoverableUntilRelease(t *testing.T) {
	ctx := context.Background()
	cm, snap1, centroids, _ := headFixture(t, schemapb.DataType_FloatVector, "L2")
	files1, err := Build(ctx, cm, snap1, centroids, cm.RootPath()+"/att-pin-1")
	require.NoError(t, err)
	snap1.GetVector().HeadIndexFiles = files1

	snap2 := proto.Clone(snap1).(*clusteringpb.ClusterStatsSnapshot)
	snap2.Version = 8
	files2, err := Build(ctx, cm, snap2, centroids, cm.RootPath()+"/att-pin-2")
	require.NoError(t, err)
	snap2.GetVector().HeadIndexFiles = files2

	countCM := &countingReadChunkManager{ChunkManager: cm}
	// maxEntries = 1, so snap1 exceeds entry cap once snap2 is loaded while snap1 is still leased.
	cache := NewProcessHeadCache(1, 16*1024*1024)

	lease1a, err := cache.Acquire(ctx, countCM, snap1)
	require.NoError(t, err)
	readsAfterSnap1 := countCM.reads.Load()
	require.Equal(t, int32(len(files1)), readsAfterSnap1)

	lease2, err := cache.Acquire(ctx, countCM, snap2)
	require.NoError(t, err)
	readsAfterSnap2 := countCM.reads.Load()
	require.Equal(t, int32(len(files1)+len(files2)), readsAfterSnap2)

	// snap1 is still pinned by lease1a: another task for snap1 must reuse the live Index without re-reading.
	lease1b, err := cache.Acquire(ctx, countCM, snap1)
	require.NoError(t, err)
	require.Same(t, lease1a.Index(), lease1b.Index())
	require.Equal(t, readsAfterSnap2, countCM.reads.Load())

	// Releasing lease2 leaves snap2 idle while cache has 2 entries > maxEntries(1): snap2 must be evicted immediately.
	lease2.Release()
	cache.mu.Lock()
	require.Equal(t, 1, len(cache.items))
	require.Equal(t, 1, cache.lru.Len())
	cache.mu.Unlock()

	lease1a.Release()
	lease1b.Release()
	cache.mu.Lock()
	require.Equal(t, 1, len(cache.items))
	cache.mu.Unlock()
}

func TestProcessHeadCacheEvictsSingleOversizedEntryOnRelease(t *testing.T) {
	ctx := context.Background()
	cm, snap, centroids, _ := headFixture(t, schemapb.DataType_FloatVector, "L2")
	files, err := Build(ctx, cm, snap, centroids, cm.RootPath()+"/att-oversize")
	require.NoError(t, err)
	snap.GetVector().HeadIndexFiles = files

	countCM := &countingReadChunkManager{ChunkManager: cm}
	// maxBytes = 1 makes any serialized head oversized (> maxBytes).
	cache := NewProcessHeadCache(8, 1)

	lease1, err := cache.Acquire(ctx, countCM, snap)
	require.NoError(t, err)
	require.Greater(t, lease1.Index().ByteSize(), int64(1))
	initialReads := countCM.reads.Load()

	// While lease1 is active, a second caller must still share the same in-RAM Index.
	lease2, err := cache.Acquire(ctx, countCM, snap)
	require.NoError(t, err)
	require.Same(t, lease1.Index(), lease2.Index())
	require.Equal(t, initialReads, countCM.reads.Load())

	lease1.Release()
	cache.mu.Lock()
	require.Equal(t, 1, len(cache.items), "still pinned by lease2")
	cache.mu.Unlock()

	// Once the final lease releases, the oversized head must be evicted immediately rather than lingering.
	lease2.Release()
	cache.mu.Lock()
	require.Equal(t, 0, len(cache.items))
	require.Equal(t, 0, cache.lru.Len())
	require.Equal(t, int64(0), cache.usedBytes)
	cache.mu.Unlock()
}
