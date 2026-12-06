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
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestAnalyzeWorkerTrainAndAssignWithRegisteredBackend(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	require.NoError(t, params.Save(params.KnowhereConfig.ClusterType.Key, analyzecgowrapper.TestClusterBackend()))
	defer params.Reset(params.KnowhereConfig.ClusterType.Key)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	field := &schemapb.FieldSchema{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "1"}}}
	data := &storage.InsertData{Data: map[int64]storage.FieldData{common.TimeStampField: &storage.Int64FieldData{Data: []int64{1, 2, 3}}, 101: &storage.FloatVectorFieldData{Dim: 1, Data: []float32{1, 9, 11}}}}
	codec := storage.NewInsertCodecWithSchema(&etcdpb.CollectionMeta{ID: 1, Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{field}}})
	logs, err := codec.Serialize(2, 11, data)
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NoError(t, cm.Write(ctx, metautil.BuildInsertLogPath(root, 1, 2, 11, 101, 3), logs[0].Value))

	req := &workerpb.AnalyzeRequest{
		ClusterID:     "test",
		TaskID:        20,
		Version:       1,
		CollectionID:  1,
		PartitionID:   2,
		FieldID:       101,
		Field:         field,
		FieldType:     field.DataType,
		Dim:           1,
		NumClusters:   2,
		MetricType:       "L2",
		Mode:             clusteringpb.AnalyzeMode_VectorClusterTrain,
		TrainSampleRatio: 1.0,
		StorageConfig:    &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		SegmentStats:  map[int64]*indexpb.SegmentStats{11: {ID: 11, NumRows: 3, LogIDs: []int64{3}}},
	}
	manager := NewTaskManager(ctx)
	owner := &AnalyzeTaskInfo{Version: 1}
	require.Nil(t, manager.LoadOrStoreAnalyzeTask(req.ClusterID, req.TaskID, owner))
	task := NewAnalyzeTask(ctx, cancel, req, cm, manager, owner, nil, taskcommon.Resource{Memory: 1})
	defer task.Reset()
	require.NoError(t, task.Execute(ctx))
	require.NoError(t, task.PostExecute(ctx))
	result := manager.GetAnalyzeTaskInfo(req.ClusterID, req.TaskID)
	require.NotEmpty(t, result.CentroidsFile)

	mccnBytes, err := cm.Read(ctx, result.CentroidsFile)
	require.NoError(t, err)
	hdr, _, err := clusterutil.UnmarshalCentroidsMCCN(mccnBytes)
	require.NoError(t, err)
	require.EqualValues(t, 2, hdr.Count)
	require.EqualValues(t, 1, hdr.Dim)

	countsPath := path.Join(path.Dir(result.CentroidsFile), "cluster_counts.bin")
	countsBytes, err := cm.Read(ctx, countsPath)
	require.NoError(t, err)
	counts, err := clusterutil.UnmarshalVectorClusterCounts(countsBytes, 2)
	require.NoError(t, err)
	require.EqualValues(t, int64(3), counts[0]+counts[1])
}
