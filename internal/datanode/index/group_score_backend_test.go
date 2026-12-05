//go:build cluster_backend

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

package index

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMeasureClusterScoreWorkerWithRegisteredBackend(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.KnowhereConfig.ClusterType.Key, analyzecgowrapper.TestClusterBackend()))
	defer params.Reset(params.KnowhereConfig.ClusterType.Key)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch", FieldId: 101}
	ref := &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, TopologyVersion: 1, Path: metautil.BuildClusterStatsSnapshotPath(root, 1, 2, "ch", 101, 1)}
	field := &schemapb.FieldSchema{FieldID: 101, Name: "v", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "1"}}}
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}

	mccnRaw, err := clusterutil.MarshalCentroidsMCCN(2, 1, field.DataType, "L2", typeutil.Float32ArrayToBytes([]float32{0, 10}))
	require.NoError(t, err)
	prefix := metautil.ClusterAttemptPrefix(root, 20, 1)
	countsRaw, err := clusterutil.MarshalClusterCounts([]int64{100, 1})
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, prefix+"centroids", mccnRaw))
	require.NoError(t, cm.Write(ctx, prefix+"cluster_counts", countsRaw))
	snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:   1,
		Version:         1,
		TopologyVersion: 1,
		Scope:           scope,
		DataType:        field.DataType,
		GroupLiveRows:   map[int64]int64{7: 101},
		Spec: &clusteringpb.ClusterStatsSnapshot_Vector{
			Vector: &clusteringpb.VectorClusterSpec{
				Dim:               1,
				MetricType:        "L2",
				ClusterIds:        []int64{101, 817},
				ClusterGroupIds:   []int64{7, 7},
				CentroidsFile:     prefix + "centroids",
				CentroidsFileSize: int64(len(mccnRaw)),
				HeadIndexVersion:  1,
				HeadIndexFiles:    []string{prefix + "head/fixture"},
				HeadIndexParams:   map[string]string{"index_type": "FLAT"},
				ClusterCountFile:  prefix + "cluster_counts",
			},
		},
	})
	require.NoError(t, err)
	raw, err := snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, ref.Path, raw))

	codec := storage.NewInsertCodecWithSchema(&etcdpb.CollectionMeta{ID: 1, Schema: schema})
	var refreshSegs []*datapb.CompactionSegmentBinlogs
	for i, n := range []int{100, 1} {
		segID := int64(i + 10)
		vals := make([]float32, n)
		membership := &clusterutil.VectorRowStats{ClusterIDs: make([]int64, n), Distances: make([]float32, n)}
		timestamps := make([]int64, n)
		for j := range vals {
			timestamps[j] = int64(j + 1)
			membership.ClusterIDs[j] = 101
			vals[j] = float32(i * 10)
		}
		logs, err := codec.Serialize(2, segID, &storage.InsertData{Data: map[int64]storage.FieldData{common.TimeStampField: &storage.Int64FieldData{Data: timestamps}, 101: &storage.FloatVectorFieldData{Dim: 1, Data: vals}}})
		require.NoError(t, err)
		require.Len(t, logs, 1)
		insertPath := metautil.BuildInsertLogPath(root, 1, 2, segID, 101, 3)
		require.NoError(t, cm.Write(ctx, insertPath, logs[0].Value))
		statsPath := metautil.BuildClusterStatsLogPath(root, 1, 2, segID, 101, 4)
		statsRaw, err := membership.MarshalBinary()
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, statsPath, statsRaw))
		refreshSegs = append(refreshSegs, &datapb.CompactionSegmentBinlogs{
			SegmentID:        segID,
			CollectionID:     1,
			PartitionID:      2,
			InsertChannel:    "ch",
			Level:            datapb.SegmentLevel_L2,
			ClusterGroupId:   7,
			ClusterFieldId:   101,
			FieldBinlogs:     []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 3, EntriesNum: int64(n)}}}},
			ClusterStatsLogs: []*datapb.FieldBinlog{{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 4, EntriesNum: int64(n)}}}},
		})
	}

	mgr := NewTaskManager(ctx)
	req := &workerpb.AnalyzeRequest{
		ClusterID:        "test",
		TaskID:           21,
		Version:          1,
		CollectionID:     1,
		PartitionID:      2,
		Channel:          "ch",
		FieldID:          101,
		Field:            field,
		FieldType:        field.DataType,
		Dim:              1,
		MetricType:       "L2",
		Mode:             clusteringpb.AnalyzeMode_MeasureClusterScore,
		ExpectedSnapshot: ref,
		ChangedGroupIds:  []int64{7},
		SampleRatio:      1.0,
		Schema:           schema,
		StorageConfig:    &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		SegmentStats: map[int64]*indexpb.SegmentStats{
			10: {ID: 10, NumRows: 100},
			11: {ID: 11, NumRows: 1},
		},
		RefreshSegments: refreshSegs,
	}
	owner := &AnalyzeTaskInfo{Version: 1}
	require.Nil(t, mgr.LoadOrStoreAnalyzeTask("test", 21, owner))
	task := NewAnalyzeTask(ctx, cancel, req, cm, mgr, owner, nil, taskcommon.Resource{Memory: 1})
	defer task.Reset()
	require.NoError(t, task.Execute(ctx))
	require.NoError(t, task.PostExecute(ctx))
	res := mgr.GetAnalyzeTaskInfo("test", 21)
	require.InDelta(t, 100.0/101.0, res.GroupScores[7], 1e-6)
}
