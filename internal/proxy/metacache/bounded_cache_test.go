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
	"runtime"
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

	var sumEntries, sumBytes, sumPartEntries, sumPartBytes int64
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.RLock()
		require.Equal(t, len(s.collections), s.smallQueue.Len()+s.mainQueue.Len(), "shard %d queue count mismatch", i)
		require.Equal(t, len(s.partitionCache), s.partQueue.Len(), "shard %d partQueue count mismatch", i)
		var collBytes, smallBytes, partBytes int64
		for id, node := range s.collections {
			require.Equal(t, i, shardIndex(id))
			collBytes += node.estBytes
			if node.queueKind == queueSmall {
				smallBytes += node.estBytes
			}
		}
		for id, pn := range s.partitionCache {
			_, hasOwner := s.collections[id]
			require.True(t, hasOwner, "orphan partitionCache entry for collection %d in shard %d", id, i)
			partBytes += pn.estBytes
		}
		require.Equal(t, collBytes, s.usedCollBytes, "shard %d usedCollBytes mismatch", i)
		require.Equal(t, smallBytes, s.smallBytes, "shard %d smallBytes mismatch", i)
		require.Equal(t, partBytes, s.usedPartBytes, "shard %d usedPartBytes mismatch", i)
		sumEntries += int64(len(s.collections))
		sumBytes += s.usedCollBytes
		sumPartEntries += int64(len(s.partitionCache))
		sumPartBytes += s.usedPartBytes
		s.mu.RUnlock()
	}

	require.Equal(t, sumEntries, m.totalEntries.Load(), "totalEntries mismatch")
	require.Equal(t, sumBytes, m.totalUsedBytes.Load(), "totalUsedBytes mismatch")
	require.Equal(t, sumPartEntries, m.totalPartEntries.Load(), "totalPartEntries mismatch")
	require.Equal(t, sumPartBytes, m.totalPartBytes.Load(), "totalPartBytes mismatch")
}

func TestS3FIFO_PromotionAndGhostReinsertion(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	// 10 entries per shard -> 640 total; disable byte limit and TTL to test pure S3-FIFO count mechanics.
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "true",
		cfg.MetaCacheShadowMode.Key:      "false",
		cfg.MetaCacheMaxMemoryBytes.Key:  "0",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", 10*metaCacheShardCount),
		cfg.MetaCacheIdleTTL.Key:         "0",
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

	// Re-insert c_1 -> ghost hit must promote directly to Main queue!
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
		cfg.MetaCacheShadowMode.Key:      "false",
		cfg.MetaCacheMaxMemoryBytes.Key:  "0",
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", shardCap*metaCacheShardCount),
		cfg.MetaCacheIdleTTL.Key:         "0",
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

func TestMetaCache_DualLimitsAndPartitionPriorityEviction(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg

	t.Run("partition cache evicted before collection info on memory pressure", func(t *testing.T) {
		ids := idsForShard(0, 6)
		byName := make(map[string]typeutil.UniqueID)
		for i, id := range ids {
			byName[fmt.Sprintf("c_%d", i)] = id
		}

		// Estimate one 4-field collection (~1.9 KB) and one 64-partition PartitionInfos (~8.8 KB).
		// Give shard 0 a budget of 18 KB (18 KB * 64 total) so 3 collections (~5.7 KB) + 1 large
		// partition cache (~8.8 KB) fit, and adding a 2nd large partition cache (~23.3 KB > 18 KB)
		// triggers Step 1 partition-only eviction while preserving all 3 CollectionInfos!
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheShadowMode.Key:      "false",
			cfg.MetaCacheMaxMemoryBytes.Key:  fmt.Sprintf("%d", 18*1024*metaCacheShardCount),
			cfg.MetaCacheMaxCollections.Key:  "0",
			cfg.MetaCacheIdleTTL.Key:         "0",
		})

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				return makeDescribeResp("default", req.GetCollectionName(), byName[req.GetCollectionName()], 4), nil
			},
		)
		root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
				return makeShowPartitionsResp(64, false), nil
			},
		)

		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		ctx := t.Context()
		for i := 0; i < 3; i++ {
			_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("c_%d", i))
			require.NoError(t, err)
		}
		_, err = cache.GetPartitionInfos(ctx, "default", "c_0")
		require.NoError(t, err)
		require.True(t, cache.HasPartitionCacheForTest(ids[0]))

		// Loading c_1's 64-partition list exceeds 18 KB shard budget -> must evict c_0's partitionCache
		// first while keeping c_0's CollectionInfo intact!
		_, err = cache.GetPartitionInfos(ctx, "default", "c_1")
		require.NoError(t, err)

		require.False(t, cache.HasPartitionCacheForTest(ids[0]), "cold partitionCache must be degraded first")
		require.True(t, cache.HasPartitionCacheForTest(ids[1]), "newly fetched partitionCache must be retained")
		_, c0Alive := cache.LiveLockedForTest(ids[0])
		require.True(t, c0Alive, "c_0 CollectionInfo must survive partition priority eviction")
		require.Equal(t, 3, cache.CollectionCountForTest())

		// Now tighten budget so even CollectionInfos must be evicted via Step 2 S3-FIFO.
		paramtable.Get().Save(cfg.MetaCacheMaxMemoryBytes.Key, fmt.Sprintf("%d", 4*1024*metaCacheShardCount))
		_, err = cache.GetCollectionID(ctx, "default", "c_3")
		require.NoError(t, err)
		require.Less(t, cache.CollectionCountForTest(), 4, "Step 2 must evict whole collections when still over memory budget")
		_, c3Alive := cache.LiveLockedForTest(ids[3])
		require.True(t, c3Alive, "newly written collection must be preserved")
		assertCacheInvariants(t, cache)
	})

	t.Run("oversized single collection does not self-evict or loop", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheShadowMode.Key:      "false",
			cfg.MetaCacheMaxMemoryBytes.Key:  "64", // 1 byte per shard!
			cfg.MetaCacheMaxCollections.Key:  "64", // 1 entry per shard
			cfg.MetaCacheIdleTTL.Key:         "0",
		})

		root := mocks.NewMockMixCoordClient(t)
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(
			makeDescribeResp("default", "giant", 42, 64), nil,
		).Once()

		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		id, err := cache.GetCollectionID(t.Context(), "default", "giant")
		require.NoError(t, err)
		require.Equal(t, typeutil.UniqueID(42), id)
		require.Equal(t, 1, cache.CollectionCountForTest(), "newly inserted oversized entry must not self-evict")
		assertCacheInvariants(t, cache)
	})
}

func TestMetaCache_EstimateBytesDeterminismAndReasonableness(t *testing.T) {
	require.Zero(t, estimateCollectionBytes(nil))
	require.Zero(t, estimateSchemaBytes(nil))
	require.Zero(t, estimatePartitionsBytes(nil))

	smallSchema, err := NewSchemaInfo(makeDescribeResp("default", "small", 1, 4).Schema)
	require.NoError(t, err)
	wideSchema, err := NewSchemaInfo(makeDescribeResp("default", "wide", 2, 32).Schema)
	require.NoError(t, err)

	smallInfo := newCollectionInfo(makeDescribeResp("default", "small", 1, 4), smallSchema, false, "")
	wideInfo := newCollectionInfo(makeDescribeResp("default", "wide", 2, 32, "a1", "a2"), wideSchema, false, "")

	b1 := estimateCollectionBytes(smallInfo)
	b1Again := estimateCollectionBytes(smallInfo)
	b2 := estimateCollectionBytes(wideInfo)

	require.Equal(t, b1, b1Again, "estimateCollectionBytes must be deterministic")
	require.Greater(t, b1, int64(500))
	require.Greater(t, b2, b1*3, "wide 32-field collection must estimate significantly larger than 4-field collection")

	singlePart := parsePartitionsInfo([]*PartitionInfo{{Name: "_default", PartitionID: 1}}, false)
	multiPart := parsePartitionsInfo(func() []*PartitionInfo {
		out := make([]*PartitionInfo, 64)
		for i := range out {
			out[i] = &PartitionInfo{Name: fmt.Sprintf("_default_%d", i), PartitionID: int64(i + 1)}
		}
		return out
	}(), true)

	pbSingle := estimatePartitionsBytes(singlePart)
	pbMulti := estimatePartitionsBytes(multiPart)
	require.Equal(t, pbSingle, estimatePartitionsBytes(singlePart))
	require.Greater(t, pbSingle, int64(100))
	require.Less(t, pbSingle, int64(256))
	require.Greater(t, pbMulti, int64(8000))
}

func TestMetaCache_ShardMapLowWatermarkShrink(t *testing.T) {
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

	// Evict all but 100 entries (< peak/4).
	cache.idxMu.Lock()
	shard.mu.Lock()
	for _, id := range ids[100:] {
		cache.evictCollectionEntryLocked(shard, id, metrics.MetaCacheEvictReasonDDL)
	}
	require.True(t, shard.needsMapShrink())
	shard.maybeShrinkMapsLocked()
	require.Equal(t, 100, len(shard.collections))
	require.Equal(t, 100, shard.peakCollLen, "peakCollLen must reset after map rebuild shrink")
	require.Equal(t, 100, len(shard.partitionCache))
	require.Equal(t, 100, shard.peakPartLen, "peakPartLen must reset after map rebuild shrink")
	require.False(t, shard.needsMapShrink())
	shard.mu.Unlock()
	cache.idxMu.Unlock()

	// Verify all surviving 100 entries remain intact.
	for i := 0; i < 100; i++ {
		info, ok := cache.getCollection("default", fmt.Sprintf("c_%d", i), 0)
		require.True(t, ok)
		require.Equal(t, ids[i], info.CollID)
		require.True(t, cache.HasPartitionCacheForTest(ids[i]))
	}
	assertCacheInvariants(t, cache)
}

func TestMetaCache_IdleTTLEvictionAndCloseNoGoroutineLeak(t *testing.T) {
	cfg := &paramtable.Get().ProxyCfg

	t.Run("deterministic idle ttl sweep respects per-shard cap and hot touch", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheShadowMode.Key:      "false",
			cfg.MetaCacheMaxMemoryBytes.Key:  "0",
			cfg.MetaCacheMaxCollections.Key:  "0",
			cfg.MetaCacheIdleTTL.Key:         "60",
		})

		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)
		defer cache.Close()

		var fakeNow atomic.Int64
		fakeNow.Store(1000)
		cache.nowFunc = fakeNow.Load

		// Seed 80 entries into shard 0 at t=1000 (> maxTTLEvictPerShard=64).
		ids := idsForShard(0, 80)
		for i, id := range ids {
			cache.SeedCollectionForTest("default", fmt.Sprintf("c_%d", i), id)
		}

		// Touch the first 5 entries at t=1050 so they stay hot.
		fakeNow.Store(1050)
		for i := 0; i < 5; i++ {
			_, ok := cache.getCollection("default", fmt.Sprintf("c_%d", i), 0)
			require.True(t, ok)
		}

		// Advance clock to t=1070: 75 entries are idle (>= 60s), 5 are active (20s).
		fakeNow.Store(1070)
		cache.cleanupIdleOnce()
		// Round 1 evicts at most 64 entries from shard 0 -> 16 remain.
		require.Equal(t, 80-maxTTLEvictPerShard, cache.CollectionCountForTest())

		// Round 2 evicts the remaining 11 idle entries -> only 5 hot entries remain.
		cache.cleanupIdleOnce()
		require.Equal(t, 5, cache.CollectionCountForTest())
		for i := 0; i < 5; i++ {
			_, ok := cache.LiveLockedForTest(ids[i])
			require.True(t, ok, "hot entry %d must survive idle TTL", i)
		}
		assertCacheInvariants(t, cache)
	})

	t.Run("lazy start and background timer hot-reload and clean Close without goroutine leak", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "false",
			cfg.MetaCacheIdleTTL.Key:         "1800",
		})

		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		root := mocks.NewMockMixCoordClient(t)
		cache, err := NewMetaCache(root)
		require.NoError(t, err)

		// Default evictionEnabled=false must NOT start cleanupLoop goroutine.
		cache.cleanupMu.Lock()
		startedBefore := cache.cleanupStarted
		cache.cleanupMu.Unlock()
		require.False(t, startedBefore, "cleanupLoop must stay lazy while evictionEnabled is false")

		cache.SeedCollectionForTest("default", "idle_coll", 99)

		// Dynamically turn on eviction and set 1s idle TTL; config watcher must lazily start cleanupLoop.
		paramtable.Get().Save(cfg.MetaCacheIdleTTL.Key, "1")
		paramtable.Get().Save(cfg.MetaCacheEvictionEnabled.Key, "true")

		cache.cleanupMu.Lock()
		startedAfter := cache.cleanupStarted
		cache.cleanupMu.Unlock()
		require.True(t, startedAfter, "cleanupLoop must start on hot-reload when evictionEnabled && idleTTL > 0")

		require.Eventually(t, func() bool {
			return cache.CollectionCountForTest() == 0
		}, 4*time.Second, 50*time.Millisecond, "background cleanupLoop must evict idle entry after hot-reload")

		// Close twice to confirm idempotency and wait for cleanupLoop exit.
		cache.Close()
		cache.Close()

		require.Eventually(t, func() bool {
			runtime.GC()
			return runtime.NumGoroutine() <= baseGoroutines+1
		}, 2*time.Second, 20*time.Millisecond, "cleanupLoop goroutine must exit on Close()")
	})
}

func TestMetaCache_ShadowModeZeroRealEviction(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheEvictionEnabled.Key: "false",
		cfg.MetaCacheShadowMode.Key:      "true",
		cfg.MetaCacheMaxMemoryBytes.Key:  fmt.Sprintf("%d", 2048*metaCacheShardCount),
		cfg.MetaCacheMaxCollections.Key:  fmt.Sprintf("%d", 2*metaCacheShardCount),
		cfg.MetaCacheIdleTTL.Key:         "0",
	})

	ids := idsForShard(0, 12)
	byName := make(map[string]typeutil.UniqueID)
	for i, id := range ids {
		byName[fmt.Sprintf("sc_%d", i)] = id
	}

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			return makeDescribeResp("default", req.GetCollectionName(), byName[req.GetCollectionName()], 8), nil
		},
	)
	root.EXPECT().ShowPartitions(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *milvuspb.ShowPartitionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowPartitionsResponse, error) {
			return makeShowPartitionsResp(16, false), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	nodeID := paramtable.GetStringNodeID()
	shadowCollCounter := metrics.ProxyMetaCacheEvictionsTotal.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection, metrics.MetaCacheEvictReasonShadow)
	beforeShadowEvicts := testutil.ToFloat64(shadowCollCounter)

	ctx := t.Context()
	for i := 0; i < len(ids); i++ {
		_, err := cache.GetCollectionID(ctx, "default", fmt.Sprintf("sc_%d", i))
		require.NoError(t, err)
		_, err = cache.GetPartitionInfos(ctx, "default", fmt.Sprintf("sc_%d", i))
		require.NoError(t, err)
	}

	// Real cache must NOT evict ANY collection or partition in shadow mode!
	require.Equal(t, len(ids), cache.CollectionCountForTest(), "shadow mode must never evict real collections")
	for _, id := range ids {
		require.True(t, cache.HasPartitionCacheForTest(id), "shadow mode must never evict real partitions")
	}

	// Shadow eviction metric and estimated bytes gauge must reflect activity.
	afterShadowEvicts := testutil.ToFloat64(shadowCollCounter)
	require.Greater(t, afterShadowEvicts, beforeShadowEvicts, "shadow mode must report shadow evictions")
	estBytesGauge := metrics.ProxyMetaCacheEstimatedBytes.WithLabelValues(nodeID, metrics.MetaCacheTypeCollection)
	require.Greater(t, testutil.ToFloat64(estBytesGauge), float64(0))

	// Reading an entry evicted by shadow triggers shadow re-insertion without affecting real cache.
	_, ok := cache.getCollection("default", "sc_0", 0)
	require.True(t, ok)
	require.Equal(t, len(ids), cache.CollectionCountForTest())

	// Turning shadowMode off releases shadow state on next write.
	paramtable.Get().Save(cfg.MetaCacheShadowMode.Key, "false")
	cache.onShadowReadMiss(&cache.shards[0], ids[0], 100)
	cache.shards[0].mu.RLock()
	require.Nil(t, cache.shards[0].shadow)
	cache.shards[0].mu.RUnlock()
	assertCacheInvariants(t, cache)
}

func TestMetaCache_MaxConcurrentFillsAndContextCancel(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg
	saveMetaCacheParams(t, map[string]string{
		cfg.MetaCacheMaxConcurrentFills.Key: "2",
		cfg.MetaCacheFillTimeout.Key:        "10",
	})

	var active atomic.Int32
	var maxObserved atomic.Int32
	entered := make(chan struct{}, 6)
	release := make(chan struct{})

	root := mocks.NewMockMixCoordClient(t)
	root.EXPECT().DescribeCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
			cur := active.Add(1)
			for {
				prev := maxObserved.Load()
				if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
					break
				}
			}
			entered <- struct{}{}
			defer active.Add(-1)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return makeDescribeResp("default", req.GetCollectionName(), int64(len(req.GetCollectionName())+100), 2), nil
		},
	)

	cache, err := NewMetaCache(root)
	require.NoError(t, err)
	defer cache.Close()

	nodeID := paramtable.GetStringNodeID()
	throttledBefore := testutil.ToFloat64(metrics.ProxyMetaCacheFillThrottledTotal.WithLabelValues(nodeID))

	// Launch 2 fills that occupy all permits.
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		name := fmt.Sprintf("fill_active_%d", i)
		go func() {
			defer wg.Done()
			_, err := cache.GetCollectionID(t.Context(), "default", name)
			errs <- err
		}()
	}
	<-entered
	<-entered

	// Launch a 3rd fill whose context is canceled while waiting for a permit.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancelErr := make(chan error, 1)
	go func() {
		_, err := cache.GetCollectionID(cancelCtx, "default", "fill_canceled")
		cancelErr <- err
	}()

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metrics.ProxyMetaCacheFillThrottledTotal.WithLabelValues(nodeID)) > throttledBefore
	}, 2*time.Second, 10*time.Millisecond, "3rd concurrent fill must be throttled")

	cancel()
	require.ErrorIs(t, <-cancelErr, context.Canceled)

	// Launch 2 more fills that wait until release.
	for i := 0; i < 2; i++ {
		wg.Add(1)
		name := fmt.Sprintf("fill_queued_%d", i)
		go func() {
			defer wg.Done()
			_, err := cache.GetCollectionID(t.Context(), "default", name)
			errs <- err
		}()
	}

	// Ensure concurrency never exceeded 2 while blocked.
	time.Sleep(30 * time.Millisecond)
	require.LessOrEqual(t, maxObserved.Load(), int32(2))

	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.LessOrEqual(t, maxObserved.Load(), int32(2))
	require.Zero(t, cache.fillSem.inflight)
}

func TestMetaCache_FourLocalBugFixes(t *testing.T) {
	MockPublishedSchemaForTest(t)
	cfg := &paramtable.Get().ProxyCfg

	t.Run("fix1 HasDatabase survives collection eviction when dbInfo cached", func(t *testing.T) {
		saveMetaCacheParams(t, map[string]string{
			cfg.MetaCacheEvictionEnabled.Key: "true",
			cfg.MetaCacheMaxCollections.Key:  "64", // 1 per shard
			cfg.MetaCacheMaxMemoryBytes.Key:  "0",
			cfg.MetaCacheIdleTTL.Key:         "0",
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

		// Second call: hit must increment ProxyCacheStatsCounter!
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
		cfg.MetaCacheEvictionEnabled.Key:    "true",
		cfg.MetaCacheShadowMode.Key:         "false",
		cfg.MetaCacheMaxCollections.Key:     "16",    // extremely tight (1/shard)
		cfg.MetaCacheMaxMemoryBytes.Key:     "65536", // 64 KB total (1 KB/shard)
		cfg.MetaCacheIdleTTL.Key:            "1",     // aggressive TTL
		cfg.MetaCacheMaxConcurrentFills.Key: "16",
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

	// DDL mutators hammering Drop + Recreate + Rename + Alias + Partition + DropDB + TTL sweep.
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

				switch rng.Intn(8) {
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
				case 7:
					cache.cleanupIdleOnce()
				}
			}
		}(int64(100 + g))
	}

	time.Sleep(600 * time.Millisecond)
	close(stop)
	wg.Wait()

	assertCacheInvariants(t, cache)
}
