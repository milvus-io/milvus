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
	"math"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func headFixture(t *testing.T, dtype schemapb.DataType, metric string) (storage.ChunkManager, *clusteringpb.ClusterStatsSnapshot, []float32, []byte) {
	t.Helper()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	centroidsFP32 := []float32{1, 0, 0, 1, -1, 0}
	var queries []byte
	for _, values := range [][]float32{{1, 0}, {0, 1}, {-1, 0}} {
		switch dtype {
		case schemapb.DataType_FloatVector:
			queries = append(queries, typeutil.Float32ArrayToBytes(values)...)
		case schemapb.DataType_Float16Vector:
			queries = append(queries, typeutil.Float32ArrayToFloat16Bytes(values)...)
		case schemapb.DataType_BFloat16Vector:
			queries = append(queries, typeutil.Float32ArrayToBFloat16Bytes(values)...)
		}
	}
	groups := []*clusteringpb.GroupState{
		{GroupId: 17, TotalCentroids: 2},
		{GroupId: 29, TotalCentroids: 1},
	}
	snapshot := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:        7,
		AnalyzeVersion: 1,
		DataType:       dtype,
		Groups:         groups,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        metric,
				Dim:               2,
				NumCentroids:      3,
				CentroidsFile:     filepath.Join(root, "centroids.parquet"),
				CentroidsFileSize: 128,
				HeadIndexVersion:  DefaultHeadVersion(),
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
			},
		},
	}
	return cm, snapshot, centroidsFP32, queries
}

func TestHeadDirectBinarySetBitsetMaskAndLRUCache(t *testing.T) {
	ctx := context.Background()
	for _, dtype := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		for _, metric := range []string{"L2", "COSINE", "IP"} {
			t.Run(dtype.String()+"/"+metric, func(t *testing.T) {
				cm, snapshot, centroids, queries := headFixture(t, dtype, metric)
				root := cm.RootPath() + "//artifacts"
				scope := snapshot.GetScope()
				prefix := metautil.BuildClusterStatsSnapshotAttemptDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), snapshot.GetAnalyzeVersion(), snapshot.GetVersion(), "att1")
				files, err := Build(ctx, cm, snapshot, centroids, prefix)
				require.NoError(t, err)
				require.NotEmpty(t, files)
				for _, f := range files {
					require.True(t, metautil.IsClusterSnapshotAttemptArtifact(root, scope, snapshot.GetAnalyzeVersion(), snapshot.GetVersion(), "att1", f), f)
				}
				snapshot.GetVector().HeadIndexFiles = files

				cache := NewProcessHeadCache(2, 16*1024*1024)
				lease1, err := cache.Acquire(ctx, cm, snapshot)
				require.NoError(t, err)
				lease2, err := cache.Acquire(ctx, cm, snapshot)
				require.NoError(t, err)
				require.Same(t, lease1.Index(), lease2.Index())

				index := lease1.Index()
				unaligned := append([]byte{0}, queries...)
				labels, distances, err := index.Search(ctx, unaligned[1:], 3, 1)
				require.NoError(t, err)
				require.Equal(t, []int64{0, 1, 2}, labels)
				expected := float32(0)
				if metric == "COSINE" || metric == "IP" {
					expected = 1
				}
				for _, d := range distances {
					require.InDelta(t, expected, d, 1e-3)
				}

				// Mask slot 0 with disableBitset (0b001) -> query 0 routes away from slot 0.
				maskedLabels, _, err := index.SearchMasked(ctx, queries, 3, 1, []byte{0b001}, 3)
				require.NoError(t, err)
				require.NotEqual(t, int64(0), maskedLabels[0])
				require.Equal(t, int64(1), maskedLabels[1])
				require.Equal(t, int64(2), maskedLabels[2])

				lease1.Release()
				lease2.Release()
			})
		}
	}
}

func TestHeadRejectsInvalidArtifactsAndAutoOverridesSingleCentroidFlat(t *testing.T) {
	ctx := context.Background()
	cm, snapshot, centroids, queries := headFixture(t, schemapb.DataType_FloatVector, "L2")
	prefix := cm.RootPath() + "/attempt"
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"zero centroids":     func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().NumCentroids = 0 },
		"dimension":          func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().Dim++ },
		"engine version":     func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().HeadIndexVersion = math.MaxInt32 },
		"empty metric":       func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().MetricType = "" },
		"conflicting metric": func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().HeadIndexParams["metric_type"] = "COSINE" },
	} {
		t.Run(name, func(t *testing.T) {
			s := proto.Clone(snapshot).(*clusteringpb.ClusterStatsSnapshot)
			mutate(s)
			_, err := Build(ctx, cm, s, centroids, prefix)
			require.Error(t, err)
		})
	}

	// Single centroid configured as IVF_FLAT auto-normalizes to FLAT.
	s1 := proto.Clone(snapshot).(*clusteringpb.ClusterStatsSnapshot)
	s1.Groups = []*clusteringpb.GroupState{{GroupId: 17, TotalCentroids: 1}}
	s1.GetVector().NumCentroids = 1
	s1.GetVector().HeadIndexParams = map[string]string{"index_type": "IVF_FLAT", "nlist": "16"}
	files1, err := Build(ctx, cm, s1, []float32{1, 0}, prefix+"-single")
	require.NoError(t, err)
	require.Equal(t, "FLAT", s1.GetVector().GetHeadIndexParams()["index_type"])
	s1.GetVector().HeadIndexFiles = files1
	idx1, err := Load(ctx, cm, s1)
	require.NoError(t, err)
	idx1.Close()

	// NaN query and Inf centroid must fail.
	files, err := Build(ctx, cm, snapshot, centroids, prefix)
	require.NoError(t, err)
	snapshot.GetVector().HeadIndexFiles = files
	index, err := Load(ctx, cm, snapshot)
	require.NoError(t, err)
	defer index.Close()
	badQuery := append([]byte(nil), queries...)
	copy(badQuery, typeutil.Float32ToBytes(float32(math.NaN())))
	_, _, err = index.Search(ctx, badQuery, 3, 1)
	require.Error(t, err)

	badCentroids := []float32{float32(math.Inf(1)), 0, 0, 1, -1, 0}
	_, err = Build(ctx, cm, snapshot, badCentroids, prefix)
	require.Error(t, err)
}

func TestValidateClusterHeadSliceSizeAllowsAbove2GiBOn64Bit(t *testing.T) {
	require.Error(t, validateClusterHeadSliceSize(0))
	require.NoError(t, validateClusterHeadSliceSize(1))
	require.NoError(t, validateClusterHeadSliceSize(math.MaxInt32))
	if uint64(math.MaxInt) > math.MaxInt32 {
		require.NoError(t, validateClusterHeadSliceSize(uint64(math.MaxInt32)+1))
		require.NoError(t, validateClusterHeadSliceSize(6*1024*1024*1024))
		require.Error(t, validateClusterHeadSliceSize(uint64(math.MaxInt)+1))
	}
}
