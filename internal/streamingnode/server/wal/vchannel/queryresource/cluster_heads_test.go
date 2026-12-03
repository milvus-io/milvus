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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clusteringindex"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type blockedSnapshotRead struct {
	storage.ChunkManager
	key     string
	started chan struct{}
}

func (s *blockedSnapshotRead) Read(ctx context.Context, key string) ([]byte, error) {
	if key == s.key {
		close(s.started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.ChunkManager.Read(ctx, key)
}

func TestClusterHeadsRetainPinnedVersion(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	ref := func(p int64) *clusteringpb.ClusterSnapshotRef {
		scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: p, Channel: "ch", FieldId: 101}
		path := metautil.BuildClusterStatsSnapshotPath(cm.RootPath(), 1, p, "ch", 101, 7)
		return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 7, Path: path}
	}
	healthy, slow := ref(2), ref(3)
	store := &blockedSnapshotRead{ChunkManager: cm, key: slow.Path, started: make(chan struct{})}
	heads := clusterHeads{cm: store}
	t.Cleanup(heads.close)
	centroids := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{
		{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{0}}}},
		{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{9}}}},
	}}
	snapshot := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion: 1, Scope: healthy.Scope, Version: 7, DataType: schemapb.DataType_FloatVector,
		MetricType: "L2", Dim: 1, ClusterIds: []int64{1011, 1099}, ClusterGroupIds: []int64{19, 29},
		CentroidsFile: cm.RootPath() + "/keys.pb", CentroidsFileSize: int64(proto.Size(centroids)),
		ClusterCountFile: cm.RootPath() + "/counts.bin",
		HeadIndexVersion: clusteringindex.DefaultHeadVersion(), HeadIndexParams: map[string]string{"index_type": "FLAT"},
	}
	files, err := clusteringindex.Build(ctx, cm, snapshot, centroids, cm.RootPath()+"/head")
	require.NoError(t, err)
	snapshot.HeadIndexFiles = files
	bytes, err := proto.Marshal(snapshot)
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, healthy.Path, bytes))

	slowCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		heads.acquire(slowCtx, slow)
	}()
	<-store.started
	// An unrelated cold scope can load while this read is blocked.
	active := make(chan bool, 1)
	go func() {
		b, release := heads.acquire(ctx, healthy)
		if b != nil {
			release()
		}
		active <- b != nil
	}()
	select {
	case loaded := <-active:
		require.True(t, loaded)
	case <-time.After(10 * time.Second):
		t.Fatal("unrelated head load waited on a blocked scope")
	}
	cancel()
	<-finished
	old, releaseOld := heads.acquire(ctx, healthy)
	require.NotNil(t, old)
	newView, releaseNew := heads.acquire(ctx, healthy)
	require.Same(t, old, newView)
	releaseNew()
	heads.close()
	// The cache drops its reference at close. An in-flight pinned probe still owns one.
	labels, _, err := old.Head.Search(ctx, []byte{0, 0, 0, 0}, 1, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, labels)
	releaseOld()
	_, _, err = old.Head.Search(ctx, []byte{0, 0, 0, 0}, 1, 1)
	require.Error(t, err)
}

func TestClusterHeadsSharedIndexSurvivesEvictionAndReacquire(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	centroids := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{
		{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{0}}}},
		{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{9}}}},
	}}
	scopeFor := func(p int64) *clusteringpb.ClusterScope {
		return &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: p, Channel: "ch", FieldId: 101}
	}
	baseSnap := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion: 1, Scope: scopeFor(2), Version: 7, DataType: schemapb.DataType_FloatVector,
		MetricType: "L2", Dim: 1, ClusterIds: []int64{1011, 1099}, ClusterGroupIds: []int64{19, 29},
		CentroidsFile: cm.RootPath() + "/keys.pb", CentroidsFileSize: int64(proto.Size(centroids)),
		ClusterCountFile: cm.RootPath() + "/counts.bin",
		HeadIndexVersion: clusteringindex.DefaultHeadVersion(), HeadIndexParams: map[string]string{"index_type": "FLAT"},
	}
	sharedFiles, err := clusteringindex.Build(ctx, cm, baseSnap, centroids, cm.RootPath()+"/head_shared")
	require.NoError(t, err)
	otherFiles, err := clusteringindex.Build(ctx, cm, baseSnap, centroids, cm.RootPath()+"/head_other")
	require.NoError(t, err)

	writeSnap := func(part, ver int64, files []string) *clusteringpb.ClusterSnapshotRef {
		s := proto.Clone(baseSnap).(*clusteringpb.ClusterStatsSnapshot)
		s.Scope = scopeFor(part)
		s.Version = ver
		s.CentroidsVersion = 7
		s.HeadIndexFiles = files
		raw, mErr := proto.Marshal(s)
		require.NoError(t, mErr)
		path := metautil.BuildClusterStatsSnapshotPath(cm.RootPath(), 1, part, "ch", 101, ver)
		require.NoError(t, cm.Write(ctx, path, raw))
		return &clusteringpb.ClusterSnapshotRef{Scope: s.Scope, Version: ver, Path: path}
	}

	v7 := writeSnap(2, 7, sharedFiles)
	v8 := writeSnap(2, 8, sharedFiles) // count-only partial update sharing head_index_files
	other := writeSnap(3, 7, otherFiles)

	heads := clusterHeads{cm: cm, capacity: 1}
	t.Cleanup(heads.close)

	// Acquire v7 and keep it pinned as an active query, then evict v7 from the 1-entry LRU with other.
	b7, rel7 := heads.acquire(ctx, v7)
	require.NotNil(t, b7)
	bOther, relOther := heads.acquire(ctx, other)
	require.NotNil(t, bOther)
	relOther()

	// Release v7 so sharedHeadIndex drops to 0 refs and must be purged from byFiles before v8 loads.
	rel7()

	b8, rel8 := heads.acquire(ctx, v8)
	require.NotNil(t, b8)
	defer rel8()
	labels, _, err := b8.Head.Search(ctx, []byte{0, 0, 0, 0}, 1, 1)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, labels)
}

func TestClusterHeadsAsyncWarmupAndMemoryBudgetEviction(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	centroids := &clusteringpb.ClusteringCentroidsStats{Centroids: []*schemapb.VectorField{
		{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{0}}}},
		{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{9}}}},
	}}
	writeScope := func(part int64) *clusteringpb.ClusterSnapshotRef {
		scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: part, Channel: "ch", FieldId: 101}
		snap := &clusteringpb.ClusterStatsSnapshot{
			FormatVersion: 1, Scope: scope, Version: 7, DataType: schemapb.DataType_FloatVector,
			MetricType: "L2", Dim: 1, ClusterIds: []int64{1011, 1099}, ClusterGroupIds: []int64{19, 29},
			CentroidsFile: cm.RootPath() + "/keys.pb", CentroidsFileSize: int64(proto.Size(centroids)),
			ClusterCountFile: cm.RootPath() + "/counts.bin",
			HeadIndexVersion: clusteringindex.DefaultHeadVersion(), HeadIndexParams: map[string]string{"index_type": "FLAT"},
		}
		files, err := clusteringindex.Build(ctx, cm, snap, centroids, cm.RootPath()+"/head_p"+string(rune('0'+part)))
		require.NoError(t, err)
		snap.HeadIndexFiles = files
		raw, err := proto.Marshal(snap)
		require.NoError(t, err)
		path := metautil.BuildClusterStatsSnapshotPath(cm.RootPath(), 1, part, "ch", 101, 7)
		require.NoError(t, cm.Write(ctx, path, raw))
		return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 7, Path: path}
	}

	s1, s2 := writeScope(1), writeScope(2)
	// Budget 1 byte so at most 1 entry stays cached despite entry capacity=16.
	heads := clusterHeads{cm: cm, capacity: 16, maxBytes: 1}
	t.Cleanup(heads.close)

	// Cold tryAcquire returns nil immediately and warms asynchronously in the background.
	b, rel := heads.tryAcquire(ctx, s1)
	require.Nil(t, b)
	require.Nil(t, rel)
	require.Eventually(t, func() bool {
		b, rel = heads.tryAcquire(ctx, s1)
		if b != nil {
			rel()
			return true
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)

	// Loading s2 evicts s1 under the 1-byte maxBytes budget.
	b2, rel2 := heads.acquire(ctx, s2)
	require.NotNil(t, b2)
	rel2()
	heads.mu.Lock()
	require.Equal(t, 1, heads.cache.Len())
	heads.mu.Unlock()
}
