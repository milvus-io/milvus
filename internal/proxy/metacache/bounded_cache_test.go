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

		shard.mu.RLock()
		shardLen := len(shard.collections)
		_, keepAlive := shard.collections[ids[keepIdx]]
		shard.mu.RUnlock()

		require.Equal(t, int(lowWatermark(reducedShardCap)), shardLen, "all-hot Main queue must evict down to low watermark")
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
