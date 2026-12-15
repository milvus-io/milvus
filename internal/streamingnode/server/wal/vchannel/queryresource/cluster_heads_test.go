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

package queryresource

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type countingMemChunkManager struct {
	*storage.LocalChunkManager
	reads  atomic.Int64
	ranges atomic.Int64
}

func newCountingLocalChunkManager(t *testing.T) *countingMemChunkManager {
	t.Helper()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	return &countingMemChunkManager{LocalChunkManager: cm}
}

func (c *countingMemChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	c.reads.Add(1)
	return c.LocalChunkManager.Read(ctx, filePath)
}

func (c *countingMemChunkManager) ReadAt(ctx context.Context, filePath string, off int64, length int64) ([]byte, error) {
	c.ranges.Add(1)
	return c.LocalChunkManager.ReadAt(ctx, filePath, off, length)
}

func writeTestVectorSnapshotArtifact(
	t *testing.T,
	ctx context.Context,
	cm storage.ChunkManager,
	partID int64,
	snapVer int64,
	rows []clusterutil.CentroidRow,
	hasSpecialGroup bool,
) *clusteringpb.ClusterSnapshotRef {
	t.Helper()
	prefix := fmt.Sprintf("%s/cluster_snapshot/1/%d/v1/101/1/%d-uuid", cm.RootPath(), partID, snapVer)
	centroidsPath := prefix + "/centroids.parquet"
	centroidsBytes, err := clusterparquet.MarshalCentroidsParquet(rows, snapVer, "L2", 2)
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, centroidsPath, centroidsBytes))

	perGroupCount := make(map[int64]int32)
	groupOrder := make([]int64, 0)
	flatFP32 := make([]float32, 0, len(rows)*2)
	for _, r := range rows {
		if _, seen := perGroupCount[r.GroupID]; !seen {
			groupOrder = append(groupOrder, r.GroupID)
		}
		perGroupCount[r.GroupID]++
		flatFP32 = append(flatFP32, r.Centroid...)
	}
	groups := make([]*clusteringpb.GroupState, 0, len(groupOrder)+1)
	for _, gid := range groupOrder {
		groups = append(groups, &clusteringpb.GroupState{
			GroupId:        gid,
			TotalCentroids: perGroupCount[gid],
		})
	}
	if hasSpecialGroup {
		groups = append(groups, &clusteringpb.GroupState{
			GroupId:        99,
			IsSpecialGroup: true,
			ContainsNull:   true,
		})
	}

	scope := &clusteringpb.ClusterScope{
		CollectionId: 1,
		PartitionId:  partID,
		Channel:      "v1",
		FieldId:      101,
	}
	snapProto := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        snapVer,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_FloatVector,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        "L2",
				Dim:               2,
				NumCentroids:      int32(len(rows)),
				CentroidsFile:     centroidsPath,
				CentroidsFileSize: int64(len(centroidsBytes)),
				HeadIndexVersion:  clusteringindex.DefaultHeadVersion(),
				HeadIndexParams:   map[string]string{"index_type": "HNSW", "M": "8", "efConstruction": "40"},
			},
		},
	}
	headFiles, err := clusteringindex.Build(ctx, cm, snapProto, flatFP32, prefix)
	require.NoError(t, err)
	snapProto.GetVector().HeadIndexFiles = headFiles

	validated, err := clusterutil.NewSnapshot(snapProto)
	require.NoError(t, err)
	snapBytes, err := validated.MarshalBinary()
	require.NoError(t, err)
	snapPath := prefix + "/snapshot"
	require.NoError(t, cm.Write(ctx, snapPath, snapBytes))

	return &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: snapVer,
		Path:    snapPath,
	}
}

func TestHeadSnapshotCachePinningZeroReDownloadAndUnpinnedLRUEviction(t *testing.T) {
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	centroidRows := []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{1, 0}},
		{GroupID: 10, ClusterLocalID: 2, Centroid: []float32{0, 1}},
	}
	ref1 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, centroidRows, false)
	ref2 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 2, centroidRows, false)
	ref3 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 3, centroidRows, false)

	// Cap unpinned LRU to 1 entry; pinned entries must NEVER be evicted!
	cache := newHeadSnapshotCache(cm, 1, 512<<20)
	defer cache.Close()

	cm.reads.Store(0)
	cm.ranges.Store(0)

	// 1. Acquire ref1 for View DV1 and again for View DV2 (Refs = 2): 0 re-download on DV2!
	b1a, err := cache.Acquire(ctx, ref1)
	require.NoError(t, err)
	readsAfterFirst := cm.reads.Load()
	rangesAfterFirst := cm.ranges.Load()
	require.Greater(t, readsAfterFirst, int64(0))
	require.Greater(t, rangesAfterFirst, int64(0))

	b1b, err := cache.Acquire(ctx, ref1)
	require.NoError(t, err)
	require.Same(t, b1a, b1b)
	require.Same(t, b1a.Head, b1b.Head)
	require.Equal(t, readsAfterFirst, cm.reads.Load(), "pinned snapshot across DataVersion bump must do 0 object reads")
	require.Equal(t, rangesAfterFirst, cm.ranges.Load(), "pinned snapshot across DataVersion bump must do 0 range reads")

	// 2. Acquire ref2 and ref3 while ref1 is still pinned (Refs=2). Release ref2 and ref3 -> ref2 evicted by ref3,
	// while pinned ref1 stays resident and usable!
	b2, err := cache.Acquire(ctx, ref2)
	require.NoError(t, err)
	b3, err := cache.Acquire(ctx, ref3)
	require.NoError(t, err)

	cache.Release(b2) // unpinnedLRU = [ref2]
	cache.Release(b3) // unpinnedLRU = [ref3], ref2 evicted & closed outside lock!

	cache.mu.Lock()
	require.Equal(t, 2, b1a.refs)
	require.Equal(t, 1, cache.unpinnedLRU.Len())
	_, hasRef2 := cache.items[b2.key]
	_, hasRef3 := cache.items[b3.key]
	cache.mu.Unlock()
	require.False(t, hasRef2, "oldest unpinned entry must be evicted when unpinnedLRU exceeds capacity")
	require.True(t, hasRef3, "newest unpinned entry must remain in unpinnedLRU")

	// 3. Drop both DV1 and DV2 leases on ref1 -> Refs drops to 0, moves into unpinnedLRU and evicts ref3.
	cache.Release(b1a)
	cache.Release(b1b)

	cache.mu.Lock()
	require.Equal(t, 0, b1a.refs)
	require.Equal(t, 1, cache.unpinnedLRU.Len())
	_, hasRef1 := cache.items[b1a.key]
	_, hasRef3After := cache.items[b3.key]
	cache.mu.Unlock()
	require.True(t, hasRef1)
	require.False(t, hasRef3After)
}

func TestHeadSnapshotCacheScalarFastPathZeroParquetOrHeadIO(t *testing.T) {
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	groups, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int64, []any{int64(10), int64(50)}, 2, 10, true,
	)
	require.NoError(t, err)
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 201}
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	snapPath := cm.RootPath() + "/cluster_snapshot/1/2/v1/201/1/1-uuid/snapshot"
	require.NoError(t, cm.Write(ctx, snapPath, raw))

	cache := newHeadSnapshotCache(cm, 8, 64<<20)
	defer cache.Close()

	cm.reads.Store(0)
	cm.ranges.Store(0)
	binding, err := cache.Acquire(ctx, &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: snapPath})
	require.NoError(t, err)
	require.Nil(t, binding.Head)
	require.Nil(t, binding.Topology)
	require.Zero(t, binding.Bytes)
	require.EqualValues(t, 1, cm.reads.Load(), "Scalar snapshot must read ONLY the single inline snapshot file")
	require.Zero(t, cm.ranges.Load(), "Scalar snapshot must issue 0 Parquet range reads")
	cache.Release(binding)
}

type blockingReadChunkManager struct {
	*countingMemChunkManager
	entered chan struct{}
	unblock chan struct{}
	once    atomic.Bool
}

func (b *blockingReadChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	if b.once.CompareAndSwap(false, true) {
		close(b.entered)
		select {
		case <-b.unblock:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.countingMemChunkManager.Read(ctx, filePath)
}

func TestHeadSnapshotCacheSingleflightCancellationDoesNotPoisonConcurrentLiveView(t *testing.T) {
	ctx := context.Background()
	baseCM := newCountingLocalChunkManager(t)
	ref := writeTestVectorSnapshotArtifact(t, ctx, baseCM, 2, 1, []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{1, 0}},
		{GroupID: 10, ClusterLocalID: 2, Centroid: []float32{0, 1}},
	}, false)

	blockingCM := &blockingReadChunkManager{
		countingMemChunkManager: baseCM,
		entered:                 make(chan struct{}),
		unblock:                 make(chan struct{}),
	}
	cache := newHeadSnapshotCache(blockingCM, 8, 64<<20)
	defer cache.Close()

	ctx1, cancel1 := context.WithCancel(ctx)
	defer cancel1()
	errCh1 := make(chan error, 1)
	go func() {
		_, err := cache.Acquire(ctx1, ref)
		errCh1 <- err
	}()

	// Wait until Caller 1 enters the singleflight snapshot Read.
	<-blockingCM.entered

	// Caller 2 (live preparing view) joins the same singleflight load.
	type acquireRes struct {
		binding *HeadSnapshotBinding
		err     error
	}
	resCh2 := make(chan acquireRes, 1)
	go func() {
		b, err := cache.Acquire(ctx, ref)
		resCh2 <- acquireRes{binding: b, err: err}
	}()

	// Wait until Caller 2 is registered as a waiter on the inflight entry.
	require.Eventually(t, func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		for _, call := range cache.inflight {
			return call.waiters == 2
		}
		return false
	}, 2_000_000_000, 5_000_000)

	// Cancel Caller 1 while Read is still blocked: Caller 1 must return context.Canceled immediately,
	// while the shared flight stays alive for Caller 2!
	cancel1()
	require.ErrorIs(t, <-errCh1, context.Canceled)

	close(blockingCM.unblock)
	got2 := <-resCh2
	require.NoError(t, got2.err, "canceling superseded view 1 must not poison live concurrent view 2")
	require.NotNil(t, got2.binding)
	require.NotNil(t, got2.binding.Head)

	cache.mu.Lock()
	require.Equal(t, 1, got2.binding.refs)
	cache.mu.Unlock()
	cache.Release(got2.binding)
}

func TestHeadSnapshotCacheValidatesAnalyzeVersionAndReferenceVersion(t *testing.T) {
	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)

	groups, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int64, []any{int64(10), int64(50)}, 2, 10, true,
	)
	require.NoError(t, err)
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "v1", FieldId: 201}
	snapGen1, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	})
	require.NoError(t, err)
	rawGen1, err := snapGen1.MarshalBinary()
	require.NoError(t, err)

	// Serve AnalyzeVersion=1 payload at an AnalyzeVersion=2 7-level snapshot path: must be rejected!
	mismatchedGenPath := cm.RootPath() + "/cluster_snapshot/1/2/v1/201/2/1-uuid/snapshot"
	require.NoError(t, cm.Write(ctx, mismatchedGenPath, rawGen1))

	cache := newHeadSnapshotCache(cm, 8, 64<<20)
	defer cache.Close()

	_, err = cache.Acquire(ctx, &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    mismatchedGenPath,
	})
	require.Error(t, err, "mismatched analyze_version between 7-level path and snapshot payload must fail validation")

	// Valid AnalyzeVersion=1 path succeeds, and requesting Version=2 against Version=1 path fails!
	validPath := cm.RootPath() + "/cluster_snapshot/1/2/v1/201/1/1-uuid/snapshot"
	require.NoError(t, cm.Write(ctx, validPath, rawGen1))
	binding, err := cache.Acquire(ctx, &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 1,
		Path:    validPath,
	})
	require.NoError(t, err)
	_, err = cache.Acquire(ctx, &clusteringpb.ClusterSnapshotRef{
		Scope:   scope,
		Version: 2,
		Path:    validPath,
	})
	require.Error(t, err, "mismatched ref.Version against cached snapshot path must be rejected")
	cache.Release(binding)
}

func TestHeadSnapshotCacheDynamicConfigRefreshEvictsUnpinnedEntries(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	require.NoError(t, cfg.Save(cfg.StreamingCfg.ClusterHeadCacheCapacity.Key, "4"))
	require.NoError(t, cfg.Save(cfg.StreamingCfg.ClusterHeadMaxMemoryMB.Key, "512"))
	t.Cleanup(func() {
		cfg.Reset(cfg.StreamingCfg.ClusterHeadCacheCapacity.Key)
		cfg.Reset(cfg.StreamingCfg.ClusterHeadMaxMemoryMB.Key)
	})

	ctx := context.Background()
	cm := newCountingLocalChunkManager(t)
	centroidRows := []clusterutil.CentroidRow{
		{GroupID: 10, ClusterLocalID: 1, Centroid: []float32{1, 0}},
		{GroupID: 10, ClusterLocalID: 2, Centroid: []float32{0, 1}},
	}
	ref1 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 1, centroidRows, false)
	ref2 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 2, centroidRows, false)
	ref3 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 3, centroidRows, false)
	ref4 := writeTestVectorSnapshotArtifact(t, ctx, cm, 2, 4, centroidRows, false)

	// Default module builder (no WithClusterHeadCacheLimits) follows refreshable paramtable settings dynamically.
	rawMod, err := NewClusterResourceModuleBuilder(nil, cm).NewRuntime()
	require.NoError(t, err)
	mod := rawMod.(*clusterViewModule)
	defer mod.Close()
	cache := mod.heads

	b1, err := cache.Acquire(ctx, ref1)
	require.NoError(t, err)
	b2, err := cache.Acquire(ctx, ref2)
	require.NoError(t, err)
	b3, err := cache.Acquire(ctx, ref3)
	require.NoError(t, err)
	b4Pinned, err := cache.Acquire(ctx, ref4)
	require.NoError(t, err)

	// Inflate b2 and b3 byte accounting to 1 MiB each so we can exercise dynamic MB ceiling lowering as well.
	b2.Bytes = 1 << 20
	b3.Bytes = 1 << 20

	cache.Release(b1)
	cache.Release(b2)
	cache.Release(b3)

	cache.mu.Lock()
	require.Equal(t, 3, cache.unpinnedLRU.Len())
	require.Equal(t, 1, b4Pinned.refs)
	cache.mu.Unlock()

	// 1. Dynamically lower ClusterHeadCacheCapacity from 4 -> 2: oldest unpinned ref1 is evicted immediately,
	//    while ref2, ref3 and pinned ref4 remain resident.
	require.NoError(t, cfg.Save(cfg.StreamingCfg.ClusterHeadCacheCapacity.Key, "2"))
	cache.mu.Lock()
	require.Equal(t, 2, cache.unpinnedLRU.Len())
	_, hasRef1 := cache.items[b1.key]
	_, hasRef2 := cache.items[b2.key]
	_, hasRef3 := cache.items[b3.key]
	_, hasRef4 := cache.items[b4Pinned.key]
	cache.mu.Unlock()
	require.False(t, hasRef1, "lowering ClusterHeadCacheCapacity at runtime must evict excess unpinned entries")
	require.True(t, hasRef2)
	require.True(t, hasRef3)
	require.True(t, hasRef4)

	// 2. Dynamically lower ClusterHeadMaxMemoryMB from 512 -> 1 (1 MiB): unpinnedBytes drops from 2 MiB -> 1 MiB,
	//    evicting ref2 while keeping newest unpinned ref3 and pinned ref4.
	require.NoError(t, cfg.Save(cfg.StreamingCfg.ClusterHeadMaxMemoryMB.Key, "1"))
	cache.mu.Lock()
	require.Equal(t, 1, cache.unpinnedLRU.Len())
	_, hasRef2AfterMB := cache.items[b2.key]
	_, hasRef3AfterMB := cache.items[b3.key]
	_, hasRef4AfterMB := cache.items[b4Pinned.key]
	cache.mu.Unlock()
	require.False(t, hasRef2AfterMB, "lowering ClusterHeadMaxMemoryMB at runtime must evict unpinned entries over byte ceiling")
	require.True(t, hasRef3AfterMB)
	require.True(t, hasRef4AfterMB)

	cache.Release(b4Pinned)
}
