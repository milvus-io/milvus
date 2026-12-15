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
	"github.com/milvus-io/milvus/internal/util/clusterparquet"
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

func TestAnalyzeWorkerTrainAndAssignWithDefaultBackend(t *testing.T) {
	paramtable.Init()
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

	scope := &clusteringpb.ClusterScope{CollectionId: 1, PartitionId: 2, Channel: "ch1", FieldId: 101}
	candPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 1, 2, "ch1", 101, 1, 1, "attempt01")
	req := &workerpb.AnalyzeRequest{
		ClusterID:           "test",
		TaskID:              20,
		Version:             1,
		CollectionID:        1,
		PartitionID:         2,
		FieldID:             101,
		Field:               field,
		FieldType:           field.DataType,
		Dim:                 1,
		NumClusters:         2,
		MetricType:          "L2",
		TrainSampleRatio:    1.0,
		ClusterGroupIdBegin: 1000,
		PreferSegmentRows:   10,
		MaxSegmentRows:      20,
		MaxActiveGroups:     clusterutil.MaxActiveClusterGroups,
		CandidateSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candPath},
		StorageConfig:       &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		SegmentStats:        map[int64]*indexpb.SegmentStats{11: {ID: 11, NumRows: 3, LogIDs: []int64{3}}},
	}
	manager := NewTaskManager(ctx)
	owner := &AnalyzeTaskInfo{Version: 1}
	require.Nil(t, manager.LoadOrStoreAnalyzeTask(req.ClusterID, req.TaskID, owner))
	task := NewAnalyzeTask(ctx, cancel, req, cm, manager, owner, nil, taskcommon.Resource{Memory: 1})
	defer task.Reset()
	require.NoError(t, task.Execute(ctx))
	require.NoError(t, task.PostExecute(ctx))
	result := manager.GetAnalyzeTaskInfo(req.ClusterID, req.TaskID)
	require.NotNil(t, result.PublishedSnapshot)
	require.Equal(t, candPath, result.PublishedSnapshot.GetPath())
	require.NotEmpty(t, result.CentroidsFile)

	parquetBytes, err := cm.Read(ctx, result.CentroidsFile)
	require.NoError(t, err)
	meta, rows, err := clusterparquet.ReadCentroidsAll(ctx, clusterparquet.NewBytesReaderAtSeeker(parquetBytes))
	require.NoError(t, err)
	require.EqualValues(t, 2, meta.NumCentroids)
	require.EqualValues(t, 1, meta.Dim)
	require.Len(t, rows, 2)
}
