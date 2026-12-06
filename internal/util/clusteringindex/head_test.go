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

func headFixture(t *testing.T, dtype schemapb.DataType, metric string) (storage.ChunkManager, *clusteringpb.ClusterStatsSnapshot, []byte, []byte) {
	t.Helper()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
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
	centroidsMCCN, err := clusterutil.MarshalCentroidsMCCN(3, 2, dtype, metric, queries)
	require.NoError(t, err)
	snapshot := &clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   clusterutil.SnapshotFormatVersion,
		Scope:           &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101},
		Version:         7,
		TopologyVersion: 7,
		DataType:        dtype,
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				MetricType:        metric,
				Dim:               2,
				ClusterIds:        []int64{1001, 11, 777777},
				ClusterGroupIds:   []int64{17, 29, 17},
				CentroidsFile:     filepath.Join(root, "centroids.bin"),
				CentroidsFileSize: int64(len(centroidsMCCN)),
				ClusterCountFile:  filepath.Join(root, "counts.bin"),
				HeadIndexVersion:  DefaultHeadVersion(),
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
			},
		},
	}
	require.NoError(t, cm.Write(context.Background(), snapshot.GetVector().CentroidsFile, centroidsMCCN))
	return cm, snapshot, centroidsMCCN, queries
}

func TestHeadDirectBinarySetStorageRoundTrip(t *testing.T) {
	ctx := context.Background()
	for _, dtype := range []schemapb.DataType{schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector} {
		for _, metric := range []string{"L2", "COSINE", "IP"} {
			t.Run(dtype.String()+"/"+metric, func(t *testing.T) {
				cm, snapshot, centroids, queries := headFixture(t, dtype, metric)
				root := cm.RootPath() + "//artifacts"
				scope := snapshot.GetScope()
				prefix := metautil.BuildClusterStatsSnapshotDir(root, scope.GetCollectionId(), scope.GetPartitionId(), scope.GetChannel(), scope.GetFieldId(), snapshot.GetVersion())
				files, err := Build(ctx, cm, snapshot, centroids, prefix)
				require.NoError(t, err)
				require.NotEmpty(t, files)
				for _, f := range files {
					require.True(t, metautil.IsClusterSnapshotArtifact(root, scope, snapshot.GetVersion(), f), f)
				}
				require.Empty(t, snapshot.GetVector().HeadIndexFiles)
				snapshot.GetVector().HeadIndexFiles = files
				index, err := Load(ctx, cm, snapshot)
				require.NoError(t, err)
				defer index.Close()
				snapshot.GetVector().ClusterIds[1], snapshot.GetVector().ClusterGroupIds[1] = 123, 999
				unaligned := append([]byte{0}, queries...)
				labels, distances, err := index.Search(ctx, unaligned[1:], 3, 1)
				require.NoError(t, err)
				require.Equal(t, []int64{0, 1, 2}, labels)
				expected := float32(0)
				if metric == "COSINE" || metric == "IP" {
					expected = 1
				}
				require.Equal(t, []float32{expected, expected, expected}, distances)
				require.Greater(t, index.ByteSize(), int64(0))
				_, _, err = index.Search(ctx, queries[:1], 3, 1)
				require.Error(t, err)
				_, _, err = index.Search(ctx, queries, math.MaxInt64, 3)
				require.Error(t, err)
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				_, _, err = index.Search(canceled, queries, 3, 1)
				require.ErrorIs(t, err, context.Canceled)
				index.Close()
				_, _, err = index.Search(ctx, queries, 3, 1)
				require.Error(t, err)
			})
		}
	}
}

func TestHeadRejectsInvalidArtifacts(t *testing.T) {
	ctx := context.Background()
	cm, snapshot, centroids, queries := headFixture(t, schemapb.DataType_FloatVector, "L2")
	prefix := cm.RootPath() + "/attempt"
	for name, mutate := range map[string]func(*clusteringpb.ClusterStatsSnapshot){
		"duplicate cluster":  func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterIds[0] = s.GetVector().ClusterIds[1] },
		"missing group":      func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().ClusterGroupIds = nil },
		"dtype":              func(s *clusteringpb.ClusterStatsSnapshot) { s.DataType = schemapb.DataType_BFloat16Vector },
		"dimension":          func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().Dim++ },
		"engine version":     func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().HeadIndexVersion = math.MaxInt32 },
		"empty metric":       func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().MetricType = "" },
		"conflicting metric": func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().HeadIndexParams["metric_type"] = "COSINE" },
		"size":               func(s *clusteringpb.ClusterStatsSnapshot) { s.GetVector().CentroidsFileSize++ },
	} {
		t.Run(name, func(t *testing.T) {
			s := proto.Clone(snapshot).(*clusteringpb.ClusterStatsSnapshot)
			mutate(s)
			_, err := Build(ctx, cm, s, centroids, prefix)
			require.Error(t, err)
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err := Build(canceled, cm, snapshot, centroids, prefix)
	require.ErrorIs(t, err, context.Canceled)
	_, err = Load(canceled, cm, snapshot)
	require.ErrorIs(t, err, context.Canceled)

	files, err := Build(ctx, cm, snapshot, centroids, prefix)
	require.NoError(t, err)
	snapshot.GetVector().HeadIndexFiles = files
	index, err := Load(ctx, cm, snapshot)
	require.NoError(t, err)
	defer index.Close()
	copy(queries, typeutil.Float32ToBytes(float32(math.NaN())))
	_, _, err = index.Search(ctx, queries, 3, 1)
	require.Error(t, err)
	badPayload := append([]byte(nil), queries...)
	copy(badPayload, typeutil.Float32ToBytes(float32(math.Inf(1))))
	badCentroids, err := clusterutil.MarshalCentroidsMCCN(3, 2, schemapb.DataType_FloatVector, "L2", badPayload)
	require.NoError(t, err)
	_, err = Build(ctx, cm, snapshot, badCentroids, prefix)
	require.Error(t, err)
	for _, blob := range [][]byte{nil, {0xff}} {
		require.NoError(t, cm.Write(ctx, files[0], blob))
		_, err = Load(ctx, cm, snapshot)
		require.Error(t, err)
	}
}
