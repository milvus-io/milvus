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

package metacache

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func saveMetaCacheParams(t *testing.T, overrides map[string]string) {
	t.Helper()
	params := paramtable.Get()
	for k, v := range overrides {
		params.Save(k, v)
		key := k
		t.Cleanup(func() {
			params.Reset(key)
		})
	}
}

// idsForShard generates count unique positive collection IDs that all route to targetShard.
func idsForShard(targetShard, count int) []typeutil.UniqueID {
	out := make([]typeutil.UniqueID, 0, count)
	for id := typeutil.UniqueID(1); len(out) < count; id++ {
		if shardIndex(id) == targetShard {
			out = append(out, id)
		}
	}
	return out
}

func makeDescribeResp(db, name string, id typeutil.UniqueID, numFields int, aliases ...string) *milvuspb.DescribeCollectionResponse {
	fields := make([]*schemapb.FieldSchema, 0, max(2, numFields))
	fields = append(fields,
		&schemapb.FieldSchema{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		&schemapb.FieldSchema{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
	)
	for i := 2; i < numFields; i++ {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:  int64(100 + i),
			Name:     fmt.Sprintf("f_%d", i),
			DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: "max_length", Value: "256"},
			},
		})
	}
	return &milvuspb.DescribeCollectionResponse{
		Status:               merr.Success(),
		DbName:               db,
		CollectionID:         id,
		CollectionName:       name,
		VirtualChannelNames:  []string{fmt.Sprintf("by-dev-rootcoord-dml_0_%dv0", id)},
		PhysicalChannelNames: []string{"by-dev-rootcoord-dml_0"},
		ShardsNum:            1,
		NumPartitions:        1,
		Aliases:              aliases,
		Schema: &schemapb.CollectionSchema{
			Name:   name,
			DbName: db,
			Fields: fields,
		},
	}
}

func makeShowPartitionsResp(count int, partitionKey bool) *milvuspb.ShowPartitionsResponse {
	names := make([]string, count)
	ids := make([]int64, count)
	ts := make([]uint64, count)
	for i := 0; i < count; i++ {
		if partitionKey {
			names[i] = fmt.Sprintf("_default_%d", i)
		} else {
			names[i] = fmt.Sprintf("part_%d", i)
		}
		ids[i] = int64(1000 + i)
		ts[i] = uint64(1000 + i)
	}
	return &milvuspb.ShowPartitionsResponse{
		Status:               merr.Success(),
		PartitionNames:       names,
		PartitionIDs:         ids,
		CreatedTimestamps:    ts,
		CreatedUtcTimestamps: ts,
	}
}

func assertCacheInvariants(t *testing.T, m *MetaCache) {
	t.Helper()
	m.idxMu.RLock()
	defer m.idxMu.RUnlock()

	for db, names := range m.nameIdx {
		require.NotEmpty(t, names, "nameIdx[%s] must not linger empty", db)
	}
	for db, aliases := range m.aliasInfo {
		require.NotEmpty(t, aliases, "aliasInfo[%s] must not linger empty", db)
	}

	var sumEntries, sumPartEntries int64
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		require.Equal(t, len(s.collections), s.smallQueue.Len()+s.mainQueue.Len(), "shard %d queue count mismatch", i)
		for id := range s.collections {
			require.Equal(t, i, shardIndex(id))
		}
		for id := range s.partitionCache {
			_, hasOwner := s.collections[id]
			require.True(t, hasOwner, "orphan partitionCache entry for collection %d in shard %d", id, i)
		}
		sumEntries += int64(len(s.collections))
		sumPartEntries += int64(len(s.partitionCache))
		s.mu.RUnlock()
	}

	require.Equal(t, sumEntries, m.totalEntries.Load(), "totalEntries mismatch")
	require.Equal(t, sumPartEntries, m.totalPartEntries.Load(), "totalPartEntries mismatch")
}

func TestS3FIFO_PromotionAndGhostReinsertion(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	// 10 entries per shard -> 640 total.
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", 10*metaCacheShardCount),
	})

	ids := idsForShard(0, 20)
	byName := make(map[string]typeutil.UniqueID, len(ids))
	for i, id := range ids {
		byName[fmt.Sprintf("c_%d", i)] = id
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			id := byName[req.GetCollectionName()]
			return makeDescribeResp("default", req.GetCollectionName(), id, 4), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	ctx := t.Context()
	// Insert 10 collections into shard 0 -> all enter Small queue.
	for i := 0; i < 10; i++ {
		_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("c_%d", i))
		require.NoError(t, err)
	}
	shard := &cache.shards[0]
	require.Equal(t, 10, shard.smallQueue.Len())
	require.Equal(t, 0, shard.mainQueue.Len())

	// Touch c_0 (make freq > 0 so it promotes to Main when Small overflows).
	// Leave c_1 untouched (freq == 0 so it gets evicted to Ghost).
	_, err = cache.GetCollectionID(ctx, "default", "c_0")
	require.NoError(t, err)

	// Insert c_10 -> overflows shard (11 > 10), pops c_0 (promotes to Main), pops c_1 (evicts to Ghost).
	_, err = cache.GetCollectionID(ctx, "default", "c_10")
	require.NoError(t, err)

	shard.mu.RLock()
	node0, ok0 := shard.collections[ids[0]]
	_, ok1 := shard.collections[ids[1]]
	inGhost1 := shard.ghost.contains(ids[1])
	shard.mu.RUnlock()

	require.True(t, ok0, "touched c_0 must be promoted, not evicted")
	require.Equal(t, queueMain, node0.queueKind, "c_0 must reside in Main queue")
	require.False(t, ok1, "cold c_1 must be evicted from Small queue")
	require.True(t, inGhost1, "evicted cold c_1 ID must be tracked in Ghost queue")

	// Re-insert c_1 -> ghost hit must promote directly to Main queue.
	_, err = cache.GetCollectionID(ctx, "default", "c_1")
	require.NoError(t, err)

	shard.mu.RLock()
	node1, ok1 := shard.collections[ids[1]]
	inGhostAfter := shard.ghost.contains(ids[1])
	shard.mu.RUnlock()

	require.True(t, ok1)
	require.Equal(t, queueMain, node1.queueKind, "ghost re-insertion must go straight to Main queue")
	require.False(t, inGhostAfter)
	assertCacheInvariants(t, cache)
}

func TestGhostQueue_RemoveReAddWrapAround(t *testing.T) {
	var g ghostQueue
	const capSize = 4

	// Add 42 into slot 0, remove it (leaving stale 42 in ring[0]), then re-add 42 into slot 1.
	g.add(42, capSize)
	require.True(t, g.contains(42))
	g.remove(42)
	require.False(t, g.contains(42))
	g.add(42, capSize)
	require.True(t, g.contains(42))

	// Fill remaining slots [2, 3] and wrap around to overwrite stale slot 0.
	g.add(100, capSize)
	g.add(101, capSize)
	g.add(102, capSize) // overwrites ring[0] (stale 42) -> must NOT delete live 42 at slot 1!
	require.True(t, g.contains(42), "overwriting stale ring slot must not evict re-added live ID")
	require.True(t, g.contains(100))
	require.True(t, g.contains(101))
	require.True(t, g.contains(102))

	// Next write overwrites live slot 1 (42) -> now 42 must be evicted.
	g.add(103, capSize)
	require.False(t, g.contains(42))
	require.True(t, g.contains(103))

	// Verify resize ignores stale slots and preserves live re-added IDs.
	g.remove(101)
	g.add(101, capSize)
	g.add(200, capSize*2) // triggers resize
	require.True(t, g.contains(101))
	require.True(t, g.contains(200))
}

func TestGhostQueue_ShrinkWithHolesPreservesLiveOrder(t *testing.T) {
	t.Run("unwrapped ring with hole", func(t *testing.T) {
		var g ghostQueue
		for _, id := range []typeutil.UniqueID{10, 20, 30, 40} {
			g.add(id, 4)
		}
		g.remove(30) // creates hole between 20 and 40

		g.resize(2)
		require.Equal(t, 2, g.count)
		require.False(t, g.contains(10))
		require.True(t, g.contains(20), "live hot ID 20 must survive shrink across hole")
		require.False(t, g.contains(30))
		require.True(t, g.contains(40))

		// Verify FIFO order is [20, 40]: adding 50 must evict 20 first, keeping 40 and 50.
		g.add(50, 2)
		require.False(t, g.contains(20))
		require.True(t, g.contains(40))
		require.True(t, g.contains(50))
	})

	t.Run("wrapped ring with holes", func(t *testing.T) {
		var g ghostQueue
		for _, id := range []typeutil.UniqueID{1, 2, 3, 4, 5, 6} {
			g.add(id, 4) // ring wraps: logical FIFO is [3, 4, 5, 6] with head=2
		}
		g.remove(5)

		g.resize(2)
		require.Equal(t, 2, g.count)
		require.False(t, g.contains(3))
		require.True(t, g.contains(4))
		require.False(t, g.contains(5))
		require.True(t, g.contains(6))

		g.add(7, 2)
		require.False(t, g.contains(4))
		require.True(t, g.contains(6))
		require.True(t, g.contains(7))
	})
}

func TestS3FIFO_HotMainQueueEviction(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg

	t.Run("codex sequence maxCollections 64 enforces per-shard cap 1", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  "64", // 1 entry per shard
		})

		ids := idsForShard(0, 2)
		byName := map[string]typeutil.UniqueID{
			"A": ids[0],
			"B": ids[1],
		}

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				name := req.GetCollectionName()
				return makeDescribeResp("default", name, byName[name], 4), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ctx := t.Context()
		// Exact sequence: A, B, A, A, A, A, B -> promotes A into Main with freq=3,
		// then re-inserts B via ghost into Main while keepID=B.
		for _, name := range []string{"A", "B", "A", "A", "A", "A", "B"} {
			id, err := cache.GetCollectionID(ctx, "default", name)
			require.NoError(t, err)
			require.Equal(t, byName[name], id)
		}

		shard := &cache.shards[0]
		shard.mu.RLock()
		shardLen := len(shard.collections)
		_, aAlive := shard.collections[ids[0]]
		_, bAlive := shard.collections[ids[1]]
		shard.mu.RUnlock()

		require.LessOrEqual(t, shardLen, 1, "shard must strictly obey cap 1 even when Main holds freq=3 entry")
		require.False(t, aAlive, "hot A must be evicted after decrementing freq to 0")
		require.True(t, bAlive, "newly written keepID B must survive")
		assertCacheInvariants(t, cache)
	})

	t.Run("small promotion to main retries main eviction under cap 1", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  "64", // 1 entry per shard
		})

		ids := idsForShard(0, 2)
		byName := map[string]typeutil.UniqueID{
			"A": ids[0],
			"B": ids[1],
		}

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				name := req.GetCollectionName()
				return makeDescribeResp("default", name, byName[name], 4), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ctx := t.Context()
		// Exact 4-step sequence: A, B, B, A.
		// After A, B, B: A is in ghost and B is in Small with freq=1.
		// Re-reading A hits ghost -> inserts A(keepID) into Main; preferSmall is false,
		// Main only has keepID, Small promotes B to Main (freq=0), and eviction must
		// retry Main to evict B instead of breaking with 2 entries.
		for _, name := range []string{"A", "B", "B", "A"} {
			id, err := cache.GetCollectionID(ctx, "default", name)
			require.NoError(t, err)
			require.Equal(t, byName[name], id)
		}

		shard := &cache.shards[0]
		shard.mu.RLock()
		shardLen := len(shard.collections)
		queueLen := shard.smallQueue.Len() + shard.mainQueue.Len()
		_, aAlive := shard.collections[ids[0]]
		_, bAlive := shard.collections[ids[1]]
		shard.mu.RUnlock()

		require.Equal(t, 1, shardLen, "shard must strictly obey cap 1 after Small->Main promotion")
		require.Equal(t, 1, queueLen, "queue count must strictly equal 1")
		require.True(t, aAlive, "newly re-inserted keepID A must survive")
		require.False(t, bAlive, "promoted B must be evicted on Main retry")
		assertCacheInvariants(t, cache)
	})

	t.Run("all hot main queue dynamic cap reduction hits low watermark", func(t *testing.T) {
		const (
			initialShardCap = 20
			reducedShardCap = 10 // lowWatermark(10) = 9
		)
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", initialShardCap*metaCacheShardCount),
		})

		ids := idsForShard(0, initialShardCap+2)
		byName := make(map[string]typeutil.UniqueID, len(ids))
		for i, id := range ids {
			byName[fmt.Sprintf("hot_main_%d", i)] = id
		}

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				name := req.GetCollectionName()
				return makeDescribeResp("default", name, byName[name], 4), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ctx := t.Context()
		// Populate 20 collections in shard 0, move all of them to Main with freq=3.
		for i := 0; i < initialShardCap; i++ {
			_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("hot_main_%d", i))
			require.NoError(t, err)
		}
		shard := &cache.shards[0]
		shard.mu.Lock()
		for shard.smallQueue.Len() > 0 {
			elem := shard.smallQueue.Front()
			node := elem.Value.(*cacheNode)
			shard.smallQueue.Remove(elem)
			node.queueKind = queueMain
			node.freq.Store(s3fifoMaxFreq)
			node.elem = shard.mainQueue.PushBack(node)
		}
		shard.mu.Unlock()

		// Dynamically reduce cap to 10/shard and insert a new collection (keepID).
		paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, fmt.Sprintf("%d", reducedShardCap*metaCacheShardCount))
		keepIdx := initialShardCap
		_, err = cache.GetCollectionID(ctx, "default", fmt.Sprintf("hot_main_%d", keepIdx))
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			shard.mu.RLock()
			n := len(shard.collections)
			shard.mu.RUnlock()
			return n <= reducedShardCap
		}, 5*time.Second, 5*time.Millisecond, "all-hot Main queue must evict within reduced shard cap")

		shard.mu.RLock()
		shardLen := len(shard.collections)
		_, keepAlive := shard.collections[ids[keepIdx]]
		shard.mu.RUnlock()

		require.LessOrEqual(t, shardLen, reducedShardCap, "all-hot Main queue must obey reduced shard cap")
		require.GreaterOrEqual(t, shardLen, int(lowWatermark(reducedShardCap)))
		require.True(t, keepAlive, "newly written keepID must survive")
		assertCacheInvariants(t, cache)
	})
}

func TestMetaCache_AliasRebindTwoLockTOCTOU(t *testing.T) {
	MockPublishedSchemaForTest(t)

	var (
		catMu   sync.RWMutex
		altered bool
	)
	const (
		db  = "default"
		idA = typeutil.UniqueID(1001)
		idB = typeutil.UniqueID(1002)
	)

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			catMu.RLock()
			isAltered := altered
			catMu.RUnlock()

			switch req.GetCollectionName() {
			case "A":
				if isAltered {
					return makeDescribeResp(db, "A", idA, 4), nil
				}
				return makeDescribeResp(db, "A", idA, 4, "a"), nil
			case "B":
				if isAltered {
					return makeDescribeResp(db, "B", idB, 4, "a"), nil
				}
				return makeDescribeResp(db, "B", idB, 4), nil
			case "a":
				if isAltered {
					return makeDescribeResp(db, "B", idB, 4, "a"), nil
				}
				return makeDescribeResp(db, "A", idA, 4, "a"), nil
			default:
				return &milvuspb.DescribeCollectionResponse{
					Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionName())),
				}, nil
			}
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	ctx := t.Context()
	// Warm cache: alias "a" -> A (idA), plus B (idB).
	infoA, err := cache.GetCollectionInfo(ctx, db, "A", 0)
	require.NoError(t, err)
	require.Equal(t, idA, infoA.CollID)
	infoB, err := cache.GetCollectionInfo(ctx, db, "B", 0)
	require.NoError(t, err)
	require.Equal(t, idB, infoB.CollID)

	// Pause ONLY the first getCollection lookup right between idxMu.RUnlock() and shard.mu.RLock().
	var hooked atomic.Bool
	enteredHook := make(chan struct{})
	releaseHook := make(chan struct{})
	cleanupHook := cache.SetAfterIdxLookupHookForTest(func() {
		if hooked.CompareAndSwap(false, true) {
			close(enteredHook)
			<-releaseHook
		}
	})
	defer cleanupHook()

	var (
		gotInfo *CollectionInfo
		gotErr  error
		wg      sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		gotInfo, gotErr = cache.GetCollectionInfo(ctx, db, "a", 0)
	}()

	<-enteredHook

	// Inside the two-lock window:
	// 1. AlterAlias(a -> B) commits in rootcoord.
	catMu.Lock()
	altered = true
	catMu.Unlock()
	// 2. Invalidation evicts old A and removes alias "a".
	cache.InvalidateCollectionMeta(ctx, db, "a", idA, true)
	// 3. Another caller refills A by real name (now without alias "a").
	refilledA, err := cache.GetCollectionInfo(ctx, db, "A", 0)
	require.NoError(t, err)
	require.Equal(t, idA, refilledA.CollID)
	require.Empty(t, refilledA.Aliases)

	// Release the paused alias lookup: shard validation must reject A because "a" is
	// no longer in A.Aliases, fall back to DescribeCollection("a"), and return B.
	close(releaseHook)
	wg.Wait()

	require.NoError(t, gotErr)
	require.NotNil(t, gotInfo)
	require.Equal(t, idB, gotInfo.CollID, "alias lookup after rebind must resolve to B, never newly refilled A")
	require.Equal(t, "B", gotInfo.Schema.GetName())
	assertCacheInvariants(t, cache)
}

func TestMetaCache_DisableEvictionThenLowerCapNoTornRead(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	const initialShardCap = 20 // lowWatermark(20) = 19

	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", initialShardCap*metaCacheShardCount),
	})

	ids := idsForShard(0, initialShardCap+250)
	byName := make(map[string]typeutil.UniqueID, len(ids))
	for i, id := range ids {
		byName[fmt.Sprintf("tear_%d", i)] = id
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			name := req.GetCollectionName()
			return makeDescribeResp("default", name, byName[name], 4), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	ctx := t.Context()
	for round := 0; round < 100; round++ {
		paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, fmt.Sprintf("%d", initialShardCap*metaCacheShardCount))
		paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")

		// Ensure shard 0 holds exactly initialShardCap entries before the race.
		shard := &cache.shards[0]
		for i := 0; i < initialShardCap; i++ {
			_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("tear_%d", i))
			require.NoError(t, err)
		}
		shard.mu.RLock()
		require.GreaterOrEqual(t, len(shard.collections), int(lowWatermark(initialShardCap)))
		shard.mu.RUnlock()

		triggerName := fmt.Sprintf("tear_%d", initialShardCap+round)
		startCh := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		// Operator sequence: disable eviction FIRST, then shrink maxCollections to 64 (1/shard).
		go func() {
			defer wg.Done()
			<-startCh
			paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "false")
			paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "64")
		}()

		// Concurrent fill on shard 0 must never observe torn (enabled=true, maxCollections=64).
		fillErrCh := make(chan error, 1)
		go func() {
			defer wg.Done()
			<-startCh
			_, fillErr := cache.GetCollectionID(ctx, "default", triggerName)
			fillErrCh <- fillErr
		}()

		close(startCh)
		wg.Wait()
		require.NoError(t, <-fillErrCh)

		shard.mu.RLock()
		gotLen := len(shard.collections)
		shard.mu.RUnlock()
		require.GreaterOrEqual(t, gotLen, int(lowWatermark(initialShardCap)),
			"round %d observed torn (evictionEnabled=true, maxCollections=64) and over-evicted to %d", round, gotLen)

		// Remove the extra entry so the next round starts cleanly at <= initialShardCap.
		cache.RemoveCollection(ctx, "default", triggerName)
	}
	assertCacheInvariants(t, cache)
}

func TestMetaCache_ConcurrentMetricsGaugeConsistency(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  "128", // 2 per shard
	})

	const totalColls = 200
	byName := make(map[string]typeutil.UniqueID, totalColls)
	for i := 0; i < totalColls; i++ {
		byName[fmt.Sprintf("gm_%d", i)] = typeutil.UniqueID(5000 + i)
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			name := req.GetCollectionName()
			return makeDescribeResp("default", name, byName[name], 4), nil
		},
	)
	root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
			return makeShowPartitionsResp(3, false), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for i := 0; i < 150; i++ {
				idx := rng.Intn(totalColls)
				name := fmt.Sprintf("gm_%d", idx)
				id := byName[name]
				switch rng.Intn(5) {
				case 0:
					_, _ = cache.GetCollectionID(ctx, "default", name)
				case 1:
					_, _ = cache.GetPartitionInfos(ctx, "default", name)
				case 2:
					cache.RemoveCollection(ctx, "default", name)
				case 3:
					cache.RemoveCollectionsByID(ctx, id)
				case 4:
					cache.RemovePartition(ctx, "default", id, name, "part_0")
				}
			}
		}(int64(200 + g))
	}
	wg.Wait()

	assertCacheInvariants(t, cache)
	nodeID := paramtable.GetStringNodeID()
	collGauge := testutil.ToFloat64(metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection))
	partGauge := testutil.ToFloat64(metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypePartition))
	require.Equal(t, float64(cache.totalEntries.Load()), collGauge, "collection entries gauge must match exact total after quiescing")
	require.Equal(t, float64(cache.totalPartEntries.Load()), partGauge, "partition entries gauge must match exact total after quiescing")
}

func TestS3FIFO_ScanResistanceHotHitRate(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	// 16 entries per shard (1024 total); 8 hot entries per shard (512 total) fit comfortably in Main.
	const (
		shardCap  = 16
		hotCount  = 512
		coldCount = 8000
	)
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", shardCap*metaCacheShardCount),
	})

	// Pre-assign exact 8 hot IDs per shard so every shard has identical hot pressure.
	hotNames := make([]string, 0, hotCount)
	name2ID := make(map[string]typeutil.UniqueID, hotCount+coldCount)
	for s := 0; s < metaCacheShardCount; s++ {
		for j, id := range idsForShard(s, hotCount/metaCacheShardCount) {
			name := fmt.Sprintf("hot_%d_%d", s, j)
			hotNames = append(hotNames, name)
			name2ID[name] = id
		}
	}
	nextID := typeutil.UniqueID(1_000_000)
	coldNames := make([]string, coldCount)
	for i := 0; i < coldCount; i++ {
		name := fmt.Sprintf("cold_%d", i)
		coldNames[i] = name
		name2ID[name] = nextID
		nextID++
	}

	var hotMisses atomic.Int64
	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			name := req.GetCollectionName()
			if len(name) >= 4 && name[:4] == "hot_" {
				hotMisses.Add(1)
			}
			return makeDescribeResp("default", name, name2ID[name], 4), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	ctx := t.Context()
	// Warm up hot set and touch each 3 times so they saturate freq and promote to Main.
	for _, name := range hotNames {
		_, err := cache.GetCollectionID(ctx, "default", name)
		require.NoError(t, err)
	}
	for round := 0; round < 3; round++ {
		for _, name := range hotNames {
			_, err := cache.GetCollectionID(ctx, "default", name)
			require.NoError(t, err)
		}
	}
	hotMisses.Store(0)

	// Interleave heavy one-hit cold scan with continuous hot reads.
	var hotReads int64
	for i, coldName := range coldNames {
		_, err := cache.GetCollectionID(ctx, "default", coldName)
		require.NoError(t, err)
		for k := 0; k < 2; k++ {
			hotName := hotNames[(i*2+k)%len(hotNames)]
			_, err := cache.GetCollectionID(ctx, "default", hotName)
			require.NoError(t, err)
			hotReads++
		}
	}

	hitRate := float64(hotReads-hotMisses.Load()) / float64(hotReads)
	require.Greater(t, hitRate, 0.98, "S3-FIFO hot hit rate under cold scan must exceed 98%%, got %.4f (misses=%d/%d)", hitRate, hotMisses.Load(), hotReads)
	require.LessOrEqual(t, int64(cache.CollectionCountForTest()), int64(shardCap*metaCacheShardCount))
	assertCacheInvariants(t, cache)
}

func TestMetaCache_CapacityLimitAndSelfEvictionGuard(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg

	t.Run("capacity limit with 95 percent hysteresis and dynamic rollback", func(t *testing.T) {
		const shardCap = 20 // lowWatermark = 19
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", shardCap*metaCacheShardCount),
		})

		ids := idsForShard(0, 30)
		byName := make(map[string]typeutil.UniqueID, len(ids))
		for i, id := range ids {
			byName[fmt.Sprintf("cap_%d", i)] = id
		}

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				return makeDescribeResp("default", req.GetCollectionName(), byName[req.GetCollectionName()], 4), nil
			},
		)
		root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
				return makeShowPartitionsResp(4, false), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		nodeID := paramtable.GetStringNodeID()
		capEvictCounter := metrics.ProxyMetaCacheEvictionsTotal.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection, metrics.MetaCacheEvictReasonCap)
		beforeEvicts := testutil.ToFloat64(capEvictCounter)

		ctx := t.Context()
		for i := 0; i < shardCap; i++ {
			_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("cap_%d", i))
			require.NoError(t, err)
		}
		// Cache partition list on cap_0 so we verify partitionCache is cleaned atomically on collection eviction.
		_, err = cache.GetPartitionInfos(ctx, "default", "cap_0")
		require.NoError(t, err)
		require.True(t, cache.HasPartitionCacheForTest(ids[0]))

		// Adding 21st entry triggers eviction down to 95% watermark (19).
		_, err = cache.GetCollectionID(ctx, "default", fmt.Sprintf("cap_%d", shardCap))
		require.NoError(t, err)
		require.Equal(t, int(lowWatermark(shardCap)), cache.CollectionCountForTest())
		require.Greater(t, testutil.ToFloat64(capEvictCounter), beforeEvicts)
		require.Equal(t, float64(lowWatermark(shardCap)), testutil.ToFloat64(metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection)))

		// Dynamic rollback: turning evictionEnabled=false immediately stops eviction.
		paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "false")
		for i := shardCap + 1; i < len(ids); i++ {
			_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("cap_%d", i))
			require.NoError(t, err)
		}
		require.Greater(t, cache.CollectionCountForTest(), shardCap)
		assertCacheInvariants(t, cache)
	})

	t.Run("minimum cap preserves newly written collection without self-eviction", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  "1", // clamps to 1 entry per shard
		})

		ids := idsForShard(0, 2)
		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				if req.GetCollectionName() == "first" {
					return makeDescribeResp("default", "first", ids[0], 16), nil
				}
				return makeDescribeResp("default", "second", ids[1], 16), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		id1, err := cache.GetCollectionID(t.Context(), "default", "first")
		require.NoError(t, err)
		require.Equal(t, ids[0], id1)
		require.Equal(t, 1, cache.CollectionCountForTest())

		id2, err := cache.GetCollectionID(t.Context(), "default", "second")
		require.NoError(t, err)
		require.Equal(t, ids[1], id2)
		require.Equal(t, 1, cache.CollectionCountForTest(), "newly inserted entry must be retained and previous entry evicted")
		_, secondAlive := cache.LiveLockedForTest(ids[1])
		require.True(t, secondAlive)
		assertCacheInvariants(t, cache)
	})
}

func TestMetaCache_ShardMapLowWatermarkShrink(t *testing.T) {
	t.Run("public InvalidateCollectionMeta shrinks maps and resets peak", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ids := idsForShard(0, mapShrinkMinPeak+10)
		for i, id := range ids {
			cache.SeedCollectionForTest("default", fmt.Sprintf("c_%d", i), id)
			cache.SeedPartitionCacheForTest(id, []*PartitionInfo{{Name: "_default", PartitionID: id + 100000}}, false)
		}

		shard := &cache.shards[0]
		shard.mu.RLock()
		require.Equal(t, len(ids), shard.peakCollLen)
		require.Equal(t, len(ids), shard.peakPartLen)
		shard.mu.RUnlock()

		// Remove via public InvalidateCollectionMeta down below peak/4.
		ctx := t.Context()
		for i := 100; i < len(ids); i++ {
			cache.InvalidateCollectionMeta(ctx, "default", fmt.Sprintf("c_%d", i), ids[i], false)
		}

		shard.mu.RLock()
		require.Equal(t, 100, len(shard.collections))
		require.Less(t, shard.peakCollLen, mapShrinkMinPeak, "peakCollLen must reset via public InvalidateCollectionMeta")
		require.Equal(t, 100, len(shard.partitionCache))
		require.Less(t, shard.peakPartLen, mapShrinkMinPeak, "peakPartLen must reset via public InvalidateCollectionMeta")
		shard.mu.RUnlock()

		// Verify all surviving 100 entries remain intact.
		for i := 0; i < 100; i++ {
			info, ok := cache.getCollection("default", fmt.Sprintf("c_%d", i), 0)
			require.True(t, ok)
			require.Equal(t, ids[i], info.CollID)
			require.True(t, cache.HasPartitionCacheForTest(ids[i]))
		}
		assertCacheInvariants(t, cache)
	})

	t.Run("public RemoveCollection and RemovePartition shrink maps", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ids := idsForShard(1, mapShrinkMinPeak+10)
		for i, id := range ids {
			cache.SeedCollectionForTest("default", fmt.Sprintf("r_%d", i), id)
			cache.SeedPartitionCacheForTest(id, []*PartitionInfo{{Name: "_default", PartitionID: id + 100000}}, false)
		}

		ctx := t.Context()
		// First half via RemoveCollection, remainder via RemovePartition.
		split := len(ids) / 2
		for i := 100; i < split; i++ {
			cache.RemoveCollection(ctx, "default", fmt.Sprintf("r_%d", i))
		}
		for i := split; i < len(ids); i++ {
			cache.RemovePartition(ctx, "default", ids[i], fmt.Sprintf("r_%d", i), "_default")
		}

		shard := &cache.shards[1]
		shard.mu.RLock()
		require.Equal(t, 100, len(shard.collections))
		require.Less(t, shard.peakCollLen, mapShrinkMinPeak, "peakCollLen must reset via public RemoveCollection/RemovePartition")
		require.Equal(t, 100, len(shard.partitionCache))
		require.Less(t, shard.peakPartLen, mapShrinkMinPeak, "peakPartLen must reset via public RemoveCollection/RemovePartition")
		shard.mu.RUnlock()
		assertCacheInvariants(t, cache)
	})
}

func TestMetaCache_FourLocalBugFixes(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg

	t.Run("fix1 HasDatabase survives collection eviction when dbInfo cached", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  "64", // 1 per shard
		})
		ids := idsForShard(0, 2)
		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeDatabaseResponse{
			Status: merr.Success(),
			DbID:   10,
			DbName: "tenant_db",
		}, nil).Once()
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				if req.GetCollectionName() == "c1" {
					return makeDescribeResp("tenant_db", "c1", ids[0], 2), nil
				}
				return makeDescribeResp("other_db", "c2", ids[1], 2), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ctx := t.Context()
		_, err = cache.GetDatabaseInfo(ctx, "tenant_db")
		require.NoError(t, err)
		_, err = cache.GetCollectionID(ctx, "tenant_db", "c1")
		require.NoError(t, err)

		// Evict c1 (the only collection in tenant_db) by inserting c2 into the same shard.
		_, err = cache.GetCollectionID(ctx, "other_db", "c2")
		require.NoError(t, err)
		require.False(t, cache.HasNameHintForTest("tenant_db", "c1"))
		require.True(t, cache.HasDatabase(ctx, "tenant_db"), "HasDatabase must remain true via dbInfo even after all collections in db are evicted")
	})

	t.Run("fix2 empty aliasInfo db bucket cleaned on eviction", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		cache.SeedCollectionForTest("db_alias", "c1", 101, "a1", "a2")
		cache.RemoveCollectionsByID(t.Context(), 101)

		cache.idxMu.RLock()
		_, exists := cache.aliasInfo["db_alias"]
		cache.idxMu.RUnlock()
		require.False(t, exists, "empty aliasInfo[db] map must be deleted on eviction")
	})

	t.Run("fix3 normalizeDBName across GetDatabaseInfo RemoveDatabaseInfo RemoveDatabase", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).Return(&rootcoordpb.DescribeDatabaseResponse{
			Status: merr.Success(),
			DbID:   1,
			DbName: "default",
		}, nil).Once()

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		ctx := t.Context()
		info1, err := cache.GetDatabaseInfo(ctx, "")
		require.NoError(t, err)
		// Second call with explicit "default" must hit cache (Once() verifies no 2nd RPC).
		info2, err := cache.GetDatabaseInfo(ctx, "default")
		require.NoError(t, err)
		require.Same(t, info1, info2)
		require.True(t, cache.HasDatabase(ctx, ""))
		require.True(t, cache.HasDatabase(ctx, "default"))

		// RemoveDatabaseInfo("") must remove "default" entry.
		cache.RemoveDatabaseInfo(ctx, "")
		require.False(t, cache.HasDBInfoForTest("default"))

		// Seed collection in default + dbInfo, then RemoveDatabase("") must evict both.
		cache.SeedDBInfoForTest("default", info1)
		cache.SeedCollectionForTest("default", "coll_in_default", 55)
		cache.RemoveDatabase(ctx, "")
		require.False(t, cache.HasDBInfoForTest("default"))
		require.False(t, cache.HasDatabase(ctx, "default"))
		require.Zero(t, cache.CollectionCountForTest())
	})

	t.Run("fix4 GetPartitionInfos records cache hit metric", func(t *testing.T) {
		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).Return(makeShowPartitionsResp(2, false), nil).Once()

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		cache.SeedCollectionForTest("default", "part_metric_coll", 77)
		nodeID := paramtable.GetStringNodeID()
		hitCounter := metrics.ProxyCacheStatsCounter.WithLabelValues(nodeID, "GetPartitionInfo", metrics.CacheHitLabel)
		before := testutil.ToFloat64(hitCounter)

		// First call: miss.
		_, err = cache.GetPartitionInfos(t.Context(), "default", "part_metric_coll")
		require.NoError(t, err)
		require.Equal(t, before, testutil.ToFloat64(hitCounter))

		// Second call: hit must increment ProxyCacheStatsCounter.
		_, err = cache.GetPartitionInfos(t.Context(), "default", "part_metric_coll")
		require.NoError(t, err)
		require.Equal(t, before+1, testutil.ToFloat64(hitCounter))
	})
}

func TestPartitionInfos_CompactFastPathAndLargePartitions(t *testing.T) {
	// <= 8 partitions: linear scan fast-path, no name2Idx map.
	small := make([]*PartitionInfo, 4)
	for i := range small {
		small[i] = &PartitionInfo{Name: fmt.Sprintf("p_%d", i), PartitionID: int64(10 + i)}
	}
	parsedSmall := ParsePartitionsInfo(small, false)
	require.Nil(t, parsedSmall.name2Idx, "small partition list (<=8) must not allocate name2Idx")
	info, ok := parsedSmall.getPartitionInfo("p_3")
	require.True(t, ok)
	require.Equal(t, int64(13), info.PartitionID)
	_, ok = parsedSmall.getPartitionInfo("missing")
	require.False(t, ok)
	m1 := parsedSmall.getName2ID()
	m2 := parsedSmall.getName2ID()
	require.Equal(t, int64(12), m1["p_2"])
	require.Equal(t, m1, m2)

	// > 8 partitions (64 partition-key partitions): uses name2Idx map.
	large := make([]*PartitionInfo, 64)
	for i := range large {
		large[i] = &PartitionInfo{Name: fmt.Sprintf("_default_%d", i), PartitionID: int64(100 + i)}
	}
	parsedLarge := ParsePartitionsInfo(large, true)
	require.NotNil(t, parsedLarge.name2Idx)
	require.Len(t, parsedLarge.IndexedPartitionNames, 64)
	require.Equal(t, "_default_63", parsedLarge.IndexedPartitionNames[63])
	info, ok = parsedLarge.getPartitionInfo("_default_42")
	require.True(t, ok)
	require.Equal(t, int64(142), info.PartitionID)
	require.Equal(t, int64(142), parsedLarge.getName2ID()["_default_42"])
}

func TestMetaCache_ConcurrentDDLAndEvictionRaceStress(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  "16", // extremely tight (1/shard)
	})

	// Simulated authoritative catalog state supporting drop + same-name recreate + rename + alias swap.
	type catalogEntry struct {
		id      typeutil.UniqueID
		db      string
		name    string
		aliases []string
	}
	var catMu sync.RWMutex
	var nextID typeutil.UniqueID = 100
	dbs := []string{"default", "db1", "db2"}
	names := []string{"c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"}
	byDBName := make(map[string]map[string]*catalogEntry)
	byID := make(map[typeutil.UniqueID]*catalogEntry)
	for _, db := range dbs {
		byDBName[db] = make(map[string]*catalogEntry)
		for i, name := range names {
			nextID++
			e := &catalogEntry{id: nextID, db: db, name: name, aliases: []string{fmt.Sprintf("alias_%d", i)}}
			byDBName[db][name] = e
			byID[e.id] = e
		}
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			catMu.RLock()
			defer catMu.RUnlock()
			var e *catalogEntry
			if req.GetCollectionID() != 0 {
				e = byID[req.GetCollectionID()]
			} else {
				db := normalizeDBName(req.GetDbName())
				if bucket := byDBName[db]; bucket != nil {
					e = bucket[req.GetCollectionName()]
					if e == nil {
						for _, cand := range bucket {
							for _, a := range cand.aliases {
								if a == req.GetCollectionName() {
									e = cand
									break
								}
							}
						}
					}
				}
			}
			if e == nil {
				return &milvuspb.DescribeCollectionResponse{
					Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionName())),
				}, nil
			}
			return makeDescribeResp(e.db, e.name, e.id, 6, e.aliases...), nil
		},
	)
	root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
			return makeShowPartitionsResp(12, false), nil
		},
	)
	root.EXPECT().DescribeDatabase(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *rootcoordpb.DescribeDatabaseRequest, _ ...grpc.CallOption) (*rootcoordpb.DescribeDatabaseResponse, error) {
			return &rootcoordpb.DescribeDatabaseResponse{
				Status: merr.Success(),
				DbID:   1,
				DbName: normalizeDBName(req.GetDbName()),
			}, nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Readers hammering collection & partition APIs concurrently.
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
				}
				db := dbs[rng.Intn(len(dbs))]
				name := names[rng.Intn(len(names))]
				switch rng.Intn(8) {
				case 0:
					_, _ = cache.GetCollectionID(ctx, db, name)
				case 1:
					_, _ = cache.GetCollectionSchema(ctx, db, name)
				case 2:
					_, _ = cache.GetCollectionInfo(ctx, db, name, 0)
				case 3:
					_, _ = cache.ResolveCollectionAlias(ctx, db, fmt.Sprintf("alias_%d", rng.Intn(len(names))))
				case 4:
					_, _ = cache.GetPartitionInfo(ctx, db, name, "part_1")
				case 5:
					_, _ = cache.GetPartitions(ctx, db, name)
				case 6:
					_, _ = cache.GetDatabaseInfo(ctx, db)
				case 7:
					_ = cache.HasDatabase(ctx, db)
				}
			}
		}(int64(g + 1))
	}

	// DDL mutators hammering Drop + Recreate + Rename + Alias + Partition + DropDB.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
				}
				db := dbs[rng.Intn(len(dbs))]
				idx := rng.Intn(len(names))
				name := names[idx]
				alias := fmt.Sprintf("alias_%d", idx)

				switch rng.Intn(7) {
				case 0:
					// Drop + same-name recreate with a new CollectionID.
					catMu.Lock()
					old := byDBName[db][name]
					nextID++
					fresh := &catalogEntry{id: nextID, db: db, name: name, aliases: []string{alias}}
					byDBName[db][name] = fresh
					byID[fresh.id] = fresh
					oldID := typeutil.UniqueID(0)
					if old != nil {
						oldID = old.id
						delete(byID, old.id)
					}
					catMu.Unlock()
					cache.InvalidateCollectionMeta(ctx, db, name, oldID, false)
				case 1:
					cache.RemoveCollection(ctx, db, name)
				case 2:
					cache.InvalidateCollectionMeta(ctx, db, alias, 0, true)
					cache.RemoveAliasHolders(ctx, db, alias)
				case 3:
					cache.RemoveAlias(ctx, db, alias)
				case 4:
					cache.RemovePartition(ctx, db, 0, name, "part_0")
				case 5:
					cache.RemoveDatabase(ctx, db)
				case 6:
					cache.RemoveDatabaseInfo(ctx, db)
				}
			}
		}(int64(100 + g))
	}

	time.Sleep(600 * time.Millisecond)
	close(stop)
	wg.Wait()

	assertCacheInvariants(t, cache)
}

func isTrimmerRunningForTest(m *MetaCache) bool {
	m.trimMu.Lock()
	defer m.trimMu.Unlock()
	return m.trimRunning
}

func maxShardLenForTest(m *MetaCache) int {
	maxLen := 0
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		if n := len(s.collections); n > maxLen {
			maxLen = n
		}
		s.mu.RUnlock()
	}
	return maxLen
}

func TestMetaCache_DynamicEnableEvictionTrimsAllShardsWithoutMiss(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "false",
		cfg.MetaCacheMaxCollections.Key:  "128", // 2 per shard
	})

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Zero idle goroutine before dynamic toggle.
	require.False(t, isTrimmerRunningForTest(cache))

	// Populate 20 collections into every single shard (1,280 total) while eviction is disabled.
	const perShard = 20
	for s := 0; s < metaCacheShardCount; s++ {
		for j, id := range idsForShard(s, perShard) {
			name := fmt.Sprintf("enable_s%d_%d", s, j)
			cache.SeedCollectionForTest("default", name, id)
			if j%2 == 0 {
				cache.SeedPartitionCacheForTest(id, []*PartitionInfo{{Name: "_default", PartitionID: id + 100000}}, false)
			}
		}
	}
	require.Equal(t, perShard*metaCacheShardCount, cache.CollectionCountForTest())
	require.False(t, isTrimmerRunningForTest(cache))

	// Dynamically enable eviction without issuing any GetCollection* miss.
	paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")

	require.Eventually(t, func() bool {
		return maxShardLenForTest(cache) <= 2 && !isTrimmerRunningForTest(cache)
	}, 5*time.Second, 10*time.Millisecond, "all 64 shards must converge to <= 2 without any cache miss and trimmer must self-terminate")

	require.LessOrEqual(t, cache.CollectionCountForTest(), 128)
	nodeID := paramtable.GetStringNodeID()
	require.Equal(t, float64(cache.totalEntries.Load()), testutil.ToFloat64(metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection)))
	require.Equal(t, float64(cache.totalPartEntries.Load()), testutil.ToFloat64(metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypePartition)))
	assertCacheInvariants(t, cache)
}

func TestMetaCache_DynamicLowerMaxCollectionsTrimsAllHotShardsWithoutMiss(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  "2048", // 32 per shard
	})

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Seed 30 collections per shard (1,920 total) and promote every entry into
	// Main with saturated freq=3 so trimming exercises multi-pass evictScanBudget.
	const perShard = 30
	for s := 0; s < metaCacheShardCount; s++ {
		for j, id := range idsForShard(s, perShard) {
			cache.SeedCollectionForTest("default", fmt.Sprintf("lower_s%d_%d", s, j), id)
		}
		shard := &cache.shards[s]
		shard.mu.Lock()
		for shard.smallQueue.Len() > 0 {
			elem := shard.smallQueue.Front()
			node := elem.Value.(*cacheNode)
			shard.smallQueue.Remove(elem)
			node.queueKind = queueMain
			node.freq.Store(s3fifoMaxFreq)
			node.elem = shard.mainQueue.PushBack(node)
		}
		shard.mu.Unlock()
	}
	require.Equal(t, perShard*metaCacheShardCount, cache.CollectionCountForTest())

	// Dynamically lower maxCollections without any subsequent read/write traffic.
	paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "128") // 2 per shard

	require.Eventually(t, func() bool {
		return maxShardLenForTest(cache) <= 2 && !isTrimmerRunningForTest(cache)
	}, 5*time.Second, 10*time.Millisecond, "all-hot 64 shards must converge to <= 2 across bounded passes without cache traffic")

	require.LessOrEqual(t, cache.CollectionCountForTest(), 128)
	nodeID := paramtable.GetStringNodeID()
	require.Equal(t, float64(cache.totalEntries.Load()), testutil.ToFloat64(metrics.ProxyMetaCacheEntries.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection)))
	assertCacheInvariants(t, cache)
}

func TestMetaCache_BoundedBatchTrimDoesNotStarveOtherShardReads(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg

	t.Run("single bounded batch caps evictions at evictBatchLimit", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  "128", // 2 per shard
		})

		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		const backlog = 512
		for i, id := range idsForShard(0, backlog) {
			cache.SeedCollectionForTest("default", fmt.Sprintf("batch_%d", i), id)
		}

		shard := &cache.shards[0]
		cache.idxMu.Lock()
		shard.mu.Lock()
		evicted, remaining := cache.evictShardBoundedLocked(shard, 0, evictBatchLimit, evictScanBudget)
		afterLen := len(shard.collections)
		shard.mu.Unlock()
		cache.idxMu.Unlock()

		require.Equal(t, evictBatchLimit, evicted, "single call must evict at most evictBatchLimit entries")
		require.True(t, remaining, "backlog above shardMaxEntries must report remaining=true")
		require.Equal(t, backlog-evictBatchLimit, afterLen)
		assertCacheInvariants(t, cache)
	})

	t.Run("large backlog trim via inline fill allows concurrent cross-shard reads", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "false",
			cfg.MetaCacheMaxCollections.Key:  "128", // 2 per shard
		})

		const backlog = 4096
		shard0IDs := idsForShard(0, backlog+1)
		triggerID := shard0IDs[backlog]
		triggerName := "shard0_trigger"

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				if req.GetCollectionName() == triggerName {
					return makeDescribeResp("default", triggerName, triggerID, 4), nil
				}
				return &milvuspb.DescribeCollectionResponse{
					Status: merr.Status(merr.WrapErrCollectionNotFound(req.GetCollectionName())),
				}, nil
			},
		).Maybe()

		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Register cleanup in LIFO order so any assertion failure first unblocks
		// barriers and stops readers, then Close() drains runTrimLoop, and only
		// after all goroutines exit clears testHookAfterTrimBatch.
		var cleanupHook func()
		defer func() {
			if cleanupHook != nil {
				cleanupHook()
			}
		}()
		defer cache.Close()

		// Seed 4,096 hot entries into shard 0 (all in Main with freq=3 so trim takes multiple batches).
		for i := 0; i < backlog; i++ {
			cache.SeedCollectionForTest("default", fmt.Sprintf("s0_%d", i), shard0IDs[i])
		}
		shard0 := &cache.shards[0]
		shard0.mu.Lock()
		for shard0.smallQueue.Len() > 0 {
			elem := shard0.smallQueue.Front()
			node := elem.Value.(*cacheNode)
			shard0.smallQueue.Remove(elem)
			node.queueKind = queueMain
			node.freq.Store(s3fifoMaxFreq)
			node.elem = shard0.mainQueue.PushBack(node)
		}
		shard0.mu.Unlock()

		// Seed 1 collection + alias into each of shards 1..15 (within cap 2, never evicted).
		type otherTarget struct {
			name  string
			alias string
			id    typeutil.UniqueID
		}
		others := make([]otherTarget, 0, 15)
		for s := 1; s <= 15; s++ {
			id := idsForShard(s, 1)[0]
			name := fmt.Sprintf("other_s%d", s)
			alias := fmt.Sprintf("other_alias_s%d", s)
			cache.SeedCollectionForTest("default", name, id, alias)
			others = append(others, otherTarget{name: name, alias: alias, id: id})
		}

		// Pause trimmer deterministically after batch 1 (while shard 0 still has > 2 entries)
		// to prove cross-shard name/alias reads progress freely DURING active backlog trimming.
		var batch1Hit atomic.Bool
		batch1Done := make(chan struct{})
		releaseBatch2 := make(chan struct{})
		var releaseOnce sync.Once
		releaseTrimmer := func() { releaseOnce.Do(func() { close(releaseBatch2) }) }
		defer releaseTrimmer()

		cleanupHook = cache.SetAfterTrimBatchHookForTest(func() {
			if batch1Hit.CompareAndSwap(false, true) {
				close(batch1Done)
				select {
				case <-releaseBatch2:
				case <-cache.stopCh:
				}
			}
		})

		// Continuously read other shards by name & alias (acquiring idxMu.RLock) while shard 0 trims.
		stopReaders := make(chan struct{})
		var stopReadersOnce sync.Once
		stopAllReaders := func() { stopReadersOnce.Do(func() { close(stopReaders) }) }
		var readHits atomic.Int64
		readErrCh := make(chan error, 4)
		var wg sync.WaitGroup
		defer func() {
			stopAllReaders()
			wg.Wait()
		}()
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				ctx := context.Background()
				for {
					select {
					case <-stopReaders:
						return
					default:
					}
					target := others[idx%len(others)]
					lookup := target.name
					if idx%2 == 1 {
						lookup = target.alias
					}
					info, err := cache.GetCollectionInfo(ctx, "default", lookup, 0)
					if err != nil || info == nil || info.CollID != target.id {
						select {
						case readErrCh <- fmt.Errorf("unexpected miss/mismatch for %s: err=%v", lookup, err):
						default:
						}
						return
					}
					readHits.Add(1)
					idx++
				}
			}(r)
		}

		// Enable eviction and trigger an inline fill on shard 0.
		paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")
		gotID, err := cache.GetCollectionID(t.Context(), "default", triggerName)
		require.NoError(t, err)
		require.Equal(t, triggerID, gotID)

		// Wait until batch 1 has run and trimmer is paused mid-trim, then prove
		// cross-shard reads make progress while shard 0 still has substantial backlog.
		select {
		case <-batch1Done:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "timed out waiting for trimmer batch 1")
		}
		shard0.mu.RLock()
		midTrimLen := len(shard0.collections)
		shard0.mu.RUnlock()
		require.Greater(t, midTrimLen, 2, "shard 0 must still be mid-trim when paused after batch 1")

		hitsAtPause := readHits.Load()
		require.Eventually(t, func() bool {
			return readHits.Load()-hitsAtPause >= 100
		}, 5*time.Second, 2*time.Millisecond, "cross-shard name/alias reads must progress while backlog trim is active")

		// Release batch 2+ and wait for shard 0 to converge down to 95% low watermark.
		releaseTrimmer()
		require.Eventually(t, func() bool {
			shard0.mu.RLock()
			n := len(shard0.collections)
			target := shard0.trimTarget
			shard0.mu.RUnlock()
			return n <= int(lowWatermark(2)) && target == 0 && !isTrimmerRunningForTest(cache)
		}, 10*time.Second, 10*time.Millisecond, "shard 0 backlog of 4096 hot entries must converge to low watermark")

		stopAllReaders()
		wg.Wait()
		select {
		case rErr := <-readErrCh:
			require.NoError(t, rErr)
		default:
		}
		assertCacheInvariants(t, cache)
	})
}

func TestMetaCache_TrimmerLifecycleNoGoroutineLeakAndConcurrentClose(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "false",
		cfg.MetaCacheMaxCollections.Key:  "100000",
	})

	mgr := paramtable.GetBaseTable().Manager()
	baseEnabledSubs := len(mgr.Dispatcher.Get(cfg.MetaCacheEvictionEnabled.Key))
	baseMaxSubs := len(mgr.Dispatcher.Get(cfg.MetaCacheMaxCollections.Key))

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			name := req.GetCollectionName()
			var id int64
			_, _ = fmt.Sscanf(name, "lc_%d", &id)
			return makeDescribeResp("default", name, id+1, 2), nil
		},
	).Maybe()

	for iter := 0; iter < 10; iter++ {
		func() {
			paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "false")
			paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "100000")

			cache, err := NewMetaCache(root)
			require.NoError(t, err)

			// LIFO cleanup guarantees workers stop, Close() drains runTrimLoop,
			// and only then the test hook is removed — even on early failure.
			var cleanupHook func()
			defer func() {
				if cleanupHook != nil {
					cleanupHook()
				}
			}()
			defer cache.Close()

			require.False(t, isTrimmerRunningForTest(cache), "new MetaCache must have zero idle trimmer goroutines")
			require.Len(t, mgr.Dispatcher.Get(cfg.MetaCacheEvictionEnabled.Key), baseEnabledSubs+1)
			require.Len(t, mgr.Dispatcher.Get(cfg.MetaCacheMaxCollections.Key), baseMaxSubs+1)

			// Seed entries across shards so dynamic config flips do real multi-batch trim work.
			for s := 0; s < 16; s++ {
				for j, id := range idsForShard(s, 80) {
					cache.SeedCollectionForTest("default", fmt.Sprintf("seed_%d_%d", s, j), id)
				}
			}

			// Deterministic barrier: wait until trimmer is actively mid-trim and at least
			// one fill has executed before racing duplicate Close() calls.
			var midTrimOnce atomic.Bool
			midTrimCh := make(chan struct{})
			cleanupHook = cache.SetAfterTrimBatchHookForTest(func() {
				if midTrimOnce.CompareAndSwap(false, true) {
					close(midTrimCh)
					<-cache.stopCh
				}
			})

			// Deterministically enter runTrimLoop and pause right after batch 1.
			paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "64")
			paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")
			select {
			case <-midTrimCh:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for trimmer batch 1")
			}

			stop := make(chan struct{})
			var stopOnce sync.Once
			stopWorkers := func() { stopOnce.Do(func() { close(stop) }) }
			fillStarted := make(chan struct{})
			var fillOnce atomic.Bool
			fillErrCh := make(chan error, 1)
			var wg sync.WaitGroup
			defer func() {
				stopWorkers()
				wg.Wait()
			}()

			// Goroutine 1: rapidly toggle dynamic config keys while trimmer is mid-flight.
			wg.Add(1)
			go func() {
				defer wg.Done()
				caps := []string{"64", "256", "1024"}
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					if i%2 == 0 {
						paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")
					} else {
						paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "false")
					}
					paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, caps[i%len(caps)])
				}
			}()

			// Goroutine 2: concurrent fills while config flips and Close() races.
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx := context.Background()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					if _, fillErr := cache.GetCollectionID(ctx, "default", fmt.Sprintf("lc_%d", i%32)); fillErr != nil {
						select {
						case fillErrCh <- fillErr:
						default:
						}
						return
					}
					if fillOnce.CompareAndSwap(false, true) {
						close(fillStarted)
					}
				}
			}()

			select {
			case <-fillStarted:
			case fErr := <-fillErrCh:
				require.NoError(t, fErr)
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for concurrent fill to start")
			}

			// Concurrently call Close() twice while trimmer is paused mid-flight and config toggles & fills are active.
			var closeWG sync.WaitGroup
			closeWG.Add(2)
			go func() {
				defer closeWG.Done()
				cache.Close()
			}()
			go func() {
				defer closeWG.Done()
				cache.Close()
			}()
			closeWG.Wait()

			stopWorkers()
			wg.Wait()

			select {
			case fErr := <-fillErrCh:
				require.NoError(t, fErr)
			default:
			}
			require.False(t, isTrimmerRunningForTest(cache), "trimmer must be stopped after Close()")
			require.Len(t, mgr.Dispatcher.Get(cfg.MetaCacheEvictionEnabled.Key), baseEnabledSubs,
				"Close() must unregister evictionEnabled watcher")
			require.Len(t, mgr.Dispatcher.Get(cfg.MetaCacheMaxCollections.Key), baseMaxSubs,
				"Close() must unregister maxCollections watcher")
			assertCacheInvariants(t, cache)
		}()
	}
}

type testDynamicConfigSource struct {
	mu   sync.RWMutex
	name string
	kvs  map[string]string
}

func (s *testDynamicConfigSource) GetConfigurations() (map[string]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]string, len(s.kvs))
	for k, v := range s.kvs {
		out[k] = v
	}
	return out, nil
}

func (s *testDynamicConfigSource) GetConfigurationByKey(key string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if v, ok := s.kvs[key]; ok {
		return v, nil
	}
	return "", config.ErrKeyNotFound
}

func (s *testDynamicConfigSource) GetPriority() int                    { return config.HighPriority }
func (s *testDynamicConfigSource) GetSourceName() string               { return s.name }
func (s *testDynamicConfigSource) SetEventHandler(config.EventHandler) {}
func (s *testDynamicConfigSource) SetManager(config.ConfigManager)     {}
func (s *testDynamicConfigSource) UpdateOptions(config.Options)        {}
func (s *testDynamicConfigSource) Close()                              {}

func TestMetaCache_EtcdCreateStaleConfigCacheStillTrimsAllShards(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg
	mgr := paramtable.GetBaseTable().Manager()

	// Ensure evictionEnabled is absent from runtime overlays (pure default "false").
	paramtable.Get().Reset(cfg.MetaCacheEvictionEnabled.Key)
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheMaxCollections.Key: "128", // 2 per shard
	})
	t.Cleanup(func() {
		paramtable.Get().Reset(cfg.MetaCacheEvictionEnabled.Key)
	})

	src := &testDynamicConfigSource{
		name: fmt.Sprintf("TestEtcdCreateSource_%d", time.Now().UnixNano()),
		kvs:  map[string]string{},
	}
	require.NoError(t, mgr.AddSource(src))

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Populate 10 collections into every shard (640 total) while evictionEnabled defaults to false.
	const perShard = 10
	for s := 0; s < metaCacheShardCount; s++ {
		for j, id := range idsForShard(s, perShard) {
			cache.SeedCollectionForTest("default", fmt.Sprintf("etcd_s%d_%d", s, j), id)
		}
	}
	require.Equal(t, perShard*metaCacheShardCount, cache.CollectionCountForTest())

	formattedKey := config.FormatKey(cfg.MetaCacheEvictionEnabled.Key)

	// Register an exact-key barrier handler AFTER cache.configHandler so that
	// EventDispatcher runs cache.configHandler BEFORE hitting this barrier, and
	// CANNOT reach Manager's prefix "" resetConfigCacheFunc until we release it.
	barrierHit := make(chan struct{})
	releaseBarrier := make(chan struct{})
	var barrierOnce atomic.Bool
	barrierHandler := config.NewHandler(
		fmt.Sprintf("test.etcd.create.barrier.%p", cache),
		func(*config.Event) {
			if barrierOnce.CompareAndSwap(false, true) {
				close(barrierHit)
				<-releaseBarrier
			}
		},
	)
	paramtable.Get().Watch(cfg.MetaCacheEvictionEnabled.Key, barrierHandler)
	t.Cleanup(func() {
		paramtable.Get().Unwatch(cfg.MetaCacheEvictionEnabled.Key, barrierHandler)
		src.mu.Lock()
		delete(src.kvs, formattedKey)
		src.mu.Unlock()
		mgr.OnEvent(&config.Event{
			EventSource: src.GetSourceName(),
			EventType:   config.DeleteType,
			Key:         formattedKey,
		})
	})

	// Reproduce exact EtcdSource.update() CREATE interleaving:
	// 1. Source snapshot publishes formattedKey="true" (keySourceMap NOT updated yet).
	src.mu.Lock()
	src.kvs[formattedKey] = "true"
	src.mu.Unlock()
	// 2. Pre-dispatch cache eviction runs.
	mgr.EvictCacheValueByFormat(formattedKey)
	// 3. Concurrent reader calls GetAsBool() before manager.updateEvent inserts keySourceMap ->
	//    re-caches stale default false into manager.configCache!
	require.False(t, cfg.MetaCacheEvictionEnabled.GetAsBool())
	cachedVal, hasCached := mgr.GetCachedValue(cfg.MetaCacheEvictionEnabled.Key)
	require.True(t, hasCached)
	require.Equal(t, false, cachedVal, "manager.configCache must be poisoned with stale false before OnEvent")

	// 4. Fire etcd CREATE event asynchronously; it updates keySourceMap, fires cache.configHandler,
	//    then blocks at barrierHandler BEFORE prefix resetConfigCacheFunc can clear stale false.
	eventDone := make(chan struct{})
	go func() {
		defer close(eventDone)
		mgr.OnEvent(&config.Event{
			EventSource: src.GetSourceName(),
			EventType:   config.CreateType,
			Key:         formattedKey,
			Value:       "true",
		})
	}()

	<-barrierHit
	// Confirm stale false is STILL sitting in manager.configCache while trimmer runs!
	cachedVal, hasCached = mgr.GetCachedValue(cfg.MetaCacheEvictionEnabled.Key)
	require.True(t, hasCached)
	require.Equal(t, false, cachedVal)

	// Even with stale false in configCache and zero subsequent cache misses, all 64 shards must converge!
	require.Eventually(t, func() bool {
		return maxShardLenForTest(cache) <= 2 && !isTrimmerRunningForTest(cache)
	}, 5*time.Second, 10*time.Millisecond, "all 64 shards must converge on first etcd CREATE despite stale false in configCache")

	close(releaseBarrier)
	<-eventDone
	require.LessOrEqual(t, cache.CollectionCountForTest(), 128)
	assertCacheInvariants(t, cache)
}

func TestMetaCache_CrossBatchPreservesLowWatermark(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg

	cases := []struct {
		name            string
		shardMaxEntries int64
		startEntries    int
		expectedTarget  int64
	}{
		{
			name:            "cap 1562 from 1563 converges to 1483",
			shardMaxEntries: 1562,
			startEntries:    1563,
			expectedTarget:  lowWatermark(1562), // 1483
		},
		{
			name:            "cap 100 from 164 converges to 95",
			shardMaxEntries: 100,
			startEntries:    164,
			expectedTarget:  lowWatermark(100), // 95
		},
		{
			name:            "cap 100 from 163 converges to 95",
			shardMaxEntries: 100,
			startEntries:    163,
			expectedTarget:  lowWatermark(100), // 95
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			saveMetaCacheParams(t, map[string]string{
				cfg.MetaCacheEvictionEnabled.Key: "true",
				cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", tc.shardMaxEntries*metaCacheShardCount),
			})

			root := mocks.NewMockMixCoordClient(t)
			cache, err := NewMetaCache(root)
			require.NoError(t, err)
			defer cache.Close()

			for i, id := range idsForShard(0, tc.startEntries) {
				cache.SeedCollectionForTest("default", fmt.Sprintf("wm_%d", i), id)
			}

			shard := &cache.shards[0]
			// Batch 1 evicts evictBatchLimit=64 entries and must retain trimTarget + remaining=true
			// even though len(shard.collections) is now <= shardMaxEntries.
			cache.idxMu.Lock()
			shard.mu.Lock()
			evicted1, rem1 := cache.evictShardBoundedLocked(shard, 0, evictBatchLimit, evictScanBudget)
			lenAfter1 := len(shard.collections)
			targetAfter1 := shard.trimTarget
			shard.mu.Unlock()
			cache.idxMu.Unlock()

			require.Equal(t, evictBatchLimit, evicted1)
			require.True(t, rem1, "must keep trimming across batches down to 95%% low watermark")
			require.Equal(t, tc.startEntries-evictBatchLimit, lenAfter1)
			require.Equal(t, tc.expectedTarget, targetAfter1)

			// Run remaining batches via scheduleTrim and assert convergence strictly to expectedTarget.
			cache.scheduleTrim()
			require.Eventually(t, func() bool {
				shard.mu.RLock()
				n := len(shard.collections)
				target := shard.trimTarget
				shard.mu.RUnlock()
				return int64(n) == tc.expectedTarget && target == 0 && !isTrimmerRunningForTest(cache)
			}, 5*time.Second, 5*time.Millisecond, "must converge strictly to 95%% low watermark %d and reset trimTarget", tc.expectedTarget)

			assertCacheInvariants(t, cache)
		})
	}
}

func TestMetaCache_SustainedReheatBetweenBatchesConverges(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg
	const (
		shardCap  = int64(512)
		startSize = 1024
	)
	expectedTarget := lowWatermark(shardCap) // 486
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", shardCap*metaCacheShardCount),
	})

	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	// Seed 1,024 entries into shard 0, all in Main with saturated freq=3.
	for i, id := range idsForShard(0, startSize) {
		cache.SeedCollectionForTest("default", fmt.Sprintf("reheat_%d", i), id)
	}
	shard := &cache.shards[0]
	shard.mu.Lock()
	for shard.smallQueue.Len() > 0 {
		elem := shard.smallQueue.Front()
		node := elem.Value.(*cacheNode)
		shard.smallQueue.Remove(elem)
		node.queueKind = queueMain
		node.freq.Store(s3fifoMaxFreq)
		node.elem = shard.mainQueue.PushBack(node)
	}
	shard.mu.Unlock()

	// Run bounded batches while re-heating EVERY surviving entry back to freq=3 between batches.
	const maxBatches = 100
	converged := false
	for batch := 0; batch < maxBatches; batch++ {
		cache.idxMu.Lock()
		shard.mu.Lock()
		_, remaining := cache.evictShardBoundedLocked(shard, 0, evictBatchLimit, evictScanBudget)
		// Re-heat all surviving entries to freq=3 before the next batch (worst-case re-heating).
		for _, node := range shard.collections {
			for k := uint32(0); k < s3fifoMaxFreq; k++ {
				node.touch()
			}
		}
		shard.mu.Unlock()
		cache.idxMu.Unlock()

		if !remaining {
			converged = true
			break
		}
	}

	require.True(t, converged, "sustained between-batch re-heating must still converge within bounded batches")
	shard.mu.RLock()
	require.Equal(t, int(expectedTarget), len(shard.collections))
	require.Zero(t, shard.trimTarget)
	require.Zero(t, shard.zeroEvictBatches)
	shard.mu.RUnlock()
	assertCacheInvariants(t, cache)
}

func TestMetaCache_EvictScanStepsStrictlyBounded(t *testing.T) {
	root := mocks.NewMockMixCoordClient(t)
	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	keepID := idsForShard(0, 1)[0]
	cache.SeedCollectionForTest("default", "only_keep", keepID)
	shard := &cache.shards[0]

	cache.idxMu.Lock()
	shard.mu.Lock()

	// Small queue with sole keepID: scanSteps must never exceed maxScanSteps.
	steps := evictScanBudget
	evicted, promoted := cache.evictOneFromSmallLocked(shard, keepID, minGhostCapacity, false, &steps, evictScanBudget)
	require.False(t, evicted)
	require.False(t, promoted)
	require.Equal(t, evictScanBudget, steps)

	steps = evictScanBudget - 1
	evicted, promoted = cache.evictOneFromSmallLocked(shard, keepID, minGhostCapacity, false, &steps, evictScanBudget)
	require.False(t, evicted)
	require.False(t, promoted)
	require.Equal(t, evictScanBudget, steps)

	// Move sole keepID to Main queue and verify identical strict bound.
	elem := shard.smallQueue.Front()
	node := elem.Value.(*cacheNode)
	shard.smallQueue.Remove(elem)
	node.queueKind = queueMain
	node.elem = shard.mainQueue.PushBack(node)

	steps = evictScanBudget
	evicted = cache.evictOneFromMainLocked(shard, keepID, false, &steps, evictScanBudget)
	require.False(t, evicted)
	require.Equal(t, evictScanBudget, steps)

	steps = evictScanBudget - 1
	evicted = cache.evictOneFromMainLocked(shard, keepID, false, &steps, evictScanBudget)
	require.False(t, evicted)
	require.Equal(t, evictScanBudget, steps)

	shard.mu.Unlock()
	cache.idxMu.Unlock()
}

func TestMetaCache_DynamicRaiseDisableZeroClearsStaleTrimState(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg

	scenarios := []struct {
		name      string
		midSwitch func()
	}{
		{
			name: "raise maxCollections directly from 64 to 4096",
			midSwitch: func() {
				paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "4096") // 64 per shard, lowWatermark=60
			},
		},
		{
			name: "disable eviction then raise to 4096 then re-enable",
			midSwitch: func() {
				paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "false")
				paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "4096")
				paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")
			},
		},
		{
			name: "zero maxCollections then restore to 4096",
			midSwitch: func() {
				paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "0")
				paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "4096")
			},
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			saveMetaCacheParams(t, map[string]string{
				cfg.MetaCacheEvictionEnabled.Key: "false",
				cfg.MetaCacheMaxCollections.Key:  "64", // 1 per shard
			})

			root := mocks.NewMockMixCoordClient(t)
			cache, err := NewMetaCache(root)
			require.NoError(t, err)

			var cleanupHook func()
			defer func() {
				if cleanupHook != nil {
					cleanupHook()
				}
			}()
			defer cache.Close()

			// Seed 128 collections into shard 0: batch 1 evicts 64 -> leaves 64 with trimTarget=1.
			for i, id := range idsForShard(0, 128) {
				cache.SeedCollectionForTest("default", fmt.Sprintf("raise_%d", i), id)
			}

			var pausedOnce atomic.Bool
			pausedAfterBatch1 := make(chan struct{})
			releaseBatch2 := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseBatch2) }) }
			defer release()

			cleanupHook = cache.SetAfterTrimBatchHookForTest(func() {
				if pausedOnce.CompareAndSwap(false, true) {
					close(pausedAfterBatch1)
					select {
					case <-releaseBatch2:
					case <-cache.stopCh:
					}
				}
			})

			// Start trimming with cap=1/shard and pause right after batch 1 (128 -> 64).
			paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")
			select {
			case <-pausedAfterBatch1:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for batch 1 pause")
			}

			shard0 := &cache.shards[0]
			shard0.mu.Lock()
			pausedLen := len(shard0.collections)
			pausedTarget := shard0.trimTarget
			// Simulate non-zero zeroEvictBatches accumulated before the dynamic switch.
			shard0.zeroEvictBatches = 2
			shard0.mu.Unlock()
			require.Equal(t, 64, pausedLen)
			require.Equal(t, int64(1), pausedTarget)

			// Apply the dynamic config switch while paused between batches, then release.
			sc.midSwitch()
			release()

			require.Eventually(t, func() bool {
				shard0.mu.RLock()
				target := shard0.trimTarget
				zeros := shard0.zeroEvictBatches
				shard0.mu.RUnlock()
				return target == 0 && zeros == 0 && !isTrimmerRunningForTest(cache)
			}, 5*time.Second, 5*time.Millisecond, "stale trimTarget and zeroEvictBatches must reset after dynamic switch")

			shard0.mu.RLock()
			remainingAfterRaise := len(shard0.collections)
			shard0.mu.RUnlock()
			require.GreaterOrEqual(t, remainingAfterRaise, int(lowWatermark(64)),
				"must preserve all entries within raised cap (got %d, want >= 60)", remainingAfterRaise)
			require.Equal(t, 64, remainingAfterRaise, "must perform zero unnecessary evictions after cap raised to 64/shard")

			// Subsequent dynamic cap reduction back to 64 (1/shard) must still converge to 1 without any fill.
			paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, "64")
			require.Eventually(t, func() bool {
				shard0.mu.RLock()
				n := len(shard0.collections)
				target := shard0.trimTarget
				shard0.mu.RUnlock()
				return n == 1 && target == 0 && !isTrimmerRunningForTest(cache)
			}, 5*time.Second, 5*time.Millisecond, "subsequent cap reduction to 64 must still converge to 1 without any fill")

			assertCacheInvariants(t, cache)
		})
	}
}

func TestMetaCache_TrimShardLockReReadsLatestPolicyAndGen(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	// Start at cap=200/shard (12800 total, lowWatermark=190).
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", 200*metaCacheShardCount),
	})

	ids := idsForShard(0, 170)
	byName := make(map[string]typeutil.UniqueID, len(ids))
	for i, id := range ids {
		byName[fmt.Sprintf("race_gen_%d", i)] = id
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			name := req.GetCollectionName()
			return makeDescribeResp("default", name, byName[name], 4), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)

	var cleanupHook func()
	defer func() {
		if cleanupHook != nil {
			cleanupHook()
		}
	}()
	defer cache.Close()

	// Seed 163 collections in shard 0 with stale trimTarget from an older generation
	// so runTrimLoop under (cap=200, gen=g) sees !needsTrim && hasTrimState == true
	// and enters the shard.mu.Lock() stale-cleanup path.
	for i := 0; i < 163; i++ {
		cache.SeedCollectionForTest("default", fmt.Sprintf("race_gen_%d", i), ids[i])
	}
	shard0 := &cache.shards[0]
	shard0.mu.Lock()
	shard0.trimTarget = 190
	shard0.trimGen = cache.trimGen.Load() + 999 // force mismatch with current gen g
	shard0.mu.Unlock()

	var pausedOnce atomic.Bool
	beforeLockHit := make(chan struct{})
	releaseBeforeLock := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseBeforeLock) }) }
	defer release()

	cleanupHook = cache.SetBeforeTrimShardLockHookForTest(func() {
		if pausedOnce.CompareAndSwap(false, true) {
			close(beforeLockHit)
			select {
			case <-releaseBeforeLock:
			case <-cache.stopCh:
			}
		}
	})

	// Trigger runTrimLoop under old (cap=200, gen=g) and pause right before shard0.mu.Lock().
	cache.scheduleTrim()
	select {
	case <-beforeLockHit:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for before-shard-lock hook")
	}

	// While runTrimLoop holds stale pre-lock snapshot (cap=200, gen=g):
	// 1. Dynamically lower maxCollections to 6400 (cap=100, wm=95, gen=g+1).
	paramtable.Get().Save(cfg.MetaCacheMaxCollections.Key, fmt.Sprintf("%d", 100*metaCacheShardCount))
	newGen := cache.trimGen.Load()
	// 2. Real inline fill adds the 164th entry and runs batch 1 (164 -> 100),
	//    writing (trimGen=g+1, trimTarget=95) on shard 0.
	_, err = cache.GetCollectionID(t.Context(), "default", "race_gen_163")
	require.NoError(t, err)

	shard0.mu.RLock()
	lenAfterFill := len(shard0.collections)
	genAfterFill := shard0.trimGen
	targetAfterFill := shard0.trimTarget
	shard0.mu.RUnlock()
	require.Equal(t, 100, lenAfterFill)
	require.Equal(t, newGen, genAfterFill)
	require.Equal(t, int64(95), targetAfterFill)

	// Release paused runTrimLoop: inside shard0.mu.Lock() it must re-read (cap=100, gen=g+1),
	// preserve (trimGen=g+1, trimTarget=95), never roll trimGen backward, and converge to 95
	// with zero subsequent fills.
	release()
	require.Eventually(t, func() bool {
		shard0.mu.RLock()
		n := len(shard0.collections)
		target := shard0.trimTarget
		gen := shard0.trimGen
		shard0.mu.RUnlock()
		return n == 95 && target == 0 && gen >= newGen && !isTrimmerRunningForTest(cache)
	}, 5*time.Second, 5*time.Millisecond, "stale pre-lock cleanup must not clobber newer gen trimTarget; shard must converge to 95")

	assertCacheInvariants(t, cache)
}

func TestMetaCache_SameGenDDLBelowTrimTargetClearsState(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", 100*metaCacheShardCount), // cap=100, wm=95
	})

	ids := idsForShard(0, 170)
	byName := make(map[string]typeutil.UniqueID, len(ids))
	for i, id := range ids {
		byName[fmt.Sprintf("ddl_wm_%d", i)] = id
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			name := req.GetCollectionName()
			return makeDescribeResp("default", name, byName[name], 4), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	for i := 0; i < 164; i++ {
		cache.SeedCollectionForTest("default", fmt.Sprintf("ddl_wm_%d", i), ids[i])
	}

	// Run batch 1 manually: 164 -> 100 with active trimTarget=95 at current trimGen.
	shard0 := &cache.shards[0]
	cache.idxMu.Lock()
	shard0.mu.Lock()
	evicted, rem := cache.evictShardBoundedLocked(shard0, 0, evictBatchLimit, evictScanBudget)
	lenAfter1 := len(shard0.collections)
	targetAfter1 := shard0.trimTarget
	shard0.mu.Unlock()
	cache.idxMu.Unlock()
	require.Equal(t, evictBatchLimit, evicted)
	require.True(t, rem)
	require.Equal(t, 100, lenAfter1)
	require.Equal(t, int64(95), targetAfter1)

	// Before batch 2, same-gen DDL drops 5 live collections down to 95 (<= trimTarget).
	removed := 0
	for i := 0; i < 164 && removed < 5; i++ {
		if len(cache.RemoveCollectionsByID(t.Context(), ids[i])) > 0 {
			removed++
		}
	}
	require.Equal(t, 5, removed)

	// Schedule trimmer: must see curLen==95 <= trimTarget==95 and clear stale trimTarget to 0.
	cache.scheduleTrim()
	require.Eventually(t, func() bool {
		shard0.mu.RLock()
		target := shard0.trimTarget
		zeros := shard0.zeroEvictBatches
		shard0.mu.RUnlock()
		return target == 0 && zeros == 0 && !isTrimmerRunningForTest(cache)
	}, 5*time.Second, 5*time.Millisecond, "same-gen DDL reaching low watermark must clear trimTarget")

	// Inserting 1 new collection (95 -> 96 <= 100) must NOT trigger unnecessary eviction.
	_, err = cache.GetCollectionID(t.Context(), "default", "ddl_wm_164")
	require.NoError(t, err)

	shard0.mu.RLock()
	finalLen := len(shard0.collections)
	finalTarget := shard0.trimTarget
	shard0.mu.RUnlock()
	require.Equal(t, 96, finalLen, "insert from 95 -> 96 (<= cap 100) must not trigger spurious eviction")
	require.Zero(t, finalTarget)
	assertCacheInvariants(t, cache)
}
