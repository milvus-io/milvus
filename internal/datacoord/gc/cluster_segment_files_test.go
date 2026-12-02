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

//go:build test

package gc

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func newClusterFileGC(t *testing.T) *GarbageCollector {
	t.Helper()
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	pool := conc.NewPool[struct{}](1)
	t.Cleanup(pool.Release)
	return &GarbageCollector{Meta: m, Option: GcOption{
		Cli:              storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
		RemoveObjectPool: pool,
		MissingTolerance: time.Hour,
	}}
}

func TestClusterSegmentFilesGCDropped(t *testing.T) {
	for _, version := range []int64{storage.StorageV1, storage.StorageV2} {
		t.Run(fmt.Sprintf("storage_%d", version), func(t *testing.T) {
			ctx := t.Context()
			gc := newClusterFileGC(t)
			cm := gc.Option.Cli
			rowKey := func(id, field int64) string {
				return metautil.BuildClusterStatsLogPath(cm.RootPath(), 10, 100, id, field, 90)
			}
			for _, key := range []string{rowKey(200, 101), rowKey(200, 102), rowKey(201, 101)} {
				require.NoError(t, cm.Write(ctx, key, []byte("data")))
			}
			entry := &datapb.Binlog{LogID: 90, EntriesNum: 5}
			seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 200, CollectionID: 10, PartitionID: 100, StorageVersion: version,
				ClusterFieldId: 101, ClusterGroupId: 7,
				ClusterStatsLogs: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{entry}}},
			})
			for _, other := range []string{
				rowKey(201, 101), rowKey(200, 102),
				metautil.BuildClusterStatsLogPath(cm.RootPath(), 11, 100, 200, 101, 90),
				metautil.BuildClusterStatsLogPath(cm.RootPath(), 10, 101, 200, 101, 90),
			} {
				entry.LogPath = other
				require.Error(t, gc.RemoveDroppedSegmentFiles(ctx, seg, nil))
				require.FileExists(t, rowKey(200, 101))
			}
			entry.LogPath = "" // compressed LogID-only representation
			require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, seg, nil))
			require.NoFileExists(t, rowKey(200, 101))
			require.NoError(t, gc.RemoveDroppedSegmentFiles(ctx, seg, nil))
			for _, keep := range []string{rowKey(200, 102), rowKey(201, 101)} {
				require.FileExists(t, keep)
			}
		})
	}
}

func TestClusterSegmentFilesGCOrphans(t *testing.T) {
	ctx := t.Context()
	gc := newClusterFileGC(t)
	m, cm := gc.Meta, gc.Option.Cli
	m.AddCollection(&meta.CollectionInfo{
		ID: 10, Partitions: []int64{100}, VChannelNames: []string{"ch"},
		Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_FloatVector}}},
	})
	m.DataViewManager = dataview.NewManager(m.Catalog.(dataview.Catalog), nil)
	_, err := m.DataViewManager.OnBootstrapCollection(ctx, dataview.BootstrapCollectionDataViewEvent{
		CollectionID: 10, VChannels: []string{"ch"},
		Segments: []dataview.LoadableSegment{{SegmentID: 3001, PartitionID: 100, VChannel: "ch"}},
	})
	require.NoError(t, err)
	pin, err := m.DataViewManager.Latest(ctx, 10)
	require.NoError(t, err)
	require.NotNil(t, pin)
	defer pin.Deref()
	next, err := m.DataViewManager.RecomputeNow(ctx, 10, m.LoadableProjection)
	require.NoError(t, err)
	require.NotEqual(t, pin.Version(), next)
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 10, 1))
	require.Contains(t, m.DataViewManager.ReferencedSegments(), int64(3001))
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 4003, CollectionID: 10, PartitionID: 100})))

	g := meta.NewTestGroup()
	g.Source, g.VChannel = model.SegmentChangeSourceClustering, "ch"
	cand := &clusteringpb.ClusterSnapshotRef{
		Scope:   &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 100, Channel: "ch", FieldId: 101},
		Version: 3, Path: metautil.BuildClusterStatsSnapshotPath(cm.RootPath(), 10, 100, "ch", 101, 3),
	}
	g.Cluster = &model.ClusterChangeState{
		Attempt: 1, CandidateSnapshot: cand, PublishedSnapshot: cand,
		InputDigest: strings.Repeat("a", 64), AwaitingOutputs: true,
	}
	require.NoError(t, m.AddSegmentChangeGroup(ctx, g))
	require.True(t, m.ClusterOutputReserved(1001))
	expect := make(map[string]bool)
	old := time.Now().Add(-2 * time.Hour)
	for _, tc := range []struct {
		id          int64
		keep, fresh bool
	}{
		{1001, true, false},  // active attempt, no SegmentInfo
		{3001, true, false},  // old DataView, no SegmentInfo
		{4001, false, false}, // abandoned output
		{4002, true, true},   // inside the missing-file tolerance
		{4003, true, false},  // registered SegmentInfo
	} {
		key := metautil.BuildClusterStatsLogPath(cm.RootPath(), 10, 100, tc.id, 101, 80)
		require.NoError(t, cm.Write(ctx, key, []byte("data")))
		if !tc.fresh {
			require.NoError(t, os.Chtimes(key, old, old))
		}
		expect[key] = tc.keep
	}
	dirty := metautil.BuildClusterStatsLogPath(cm.RootPath(), 10, 100, 5001, 101, 81) + ".unrelated"
	require.NoError(t, cm.Write(ctx, dirty, []byte("data")))
	require.NoError(t, os.Chtimes(dirty, old, old))
	expect[dirty] = true
	gc.RecycleUnusedBinlogFiles(ctx)
	for key, keep := range expect {
		found, err := cm.Exist(ctx, key)
		require.NoError(t, err)
		assert.Equal(t, keep, found, key)
	}

	pin.Deref()
	require.NoError(t, m.DataViewManager.GarbageCollect(ctx, 10, 1))
	require.NotContains(t, m.DataViewManager.ReferencedSegments(), int64(3001))
	require.NoError(t, m.AbortProducerChange(ctx, g, "test abort"))
	require.False(t, m.ClusterOutputReserved(1001))
	gc.RecycleUnusedBinlogFiles(ctx)
	for _, id := range []int64{1001, 3001} {
		require.NoFileExists(t, metautil.BuildClusterStatsLogPath(cm.RootPath(), 10, 100, id, 101, 80))
	}
}
