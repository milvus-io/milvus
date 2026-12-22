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

package datanode

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCreateQueryDropClusterRefreshTaskViaServices(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.storageFactory = NewChunkMgrFactory()
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	require.NoError(t, node.taskScheduler.Start())
	defer node.cancel()

	scope := &clusteringpb.ClusterScope{CollectionId: 11, PartitionId: 22, Channel: "ch_svc", FieldId: 101}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
		},
	}
	groups, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int64, []any{int64(10), int64(20), int64(30), int64(40)}, 2, 500, true,
	)
	require.NoError(t, err)
	v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_svc", 101, 1, 1, "att1")
	v1Snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	})
	require.NoError(t, err)
	v1Raw, err := v1Snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, v1Path, v1Raw))

	v2Path := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_svc", 101, 1, 2, "att2")
	refreshReq := &workerpb.ClusterRefreshRequest{
		ClusterID:          "cluster-svc",
		TaskId:             901,
		Version:            1,
		TaskSlot:           1,
		StorageConfig:      &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		Schema:             schema,
		MinInflightVersion: 1,
		ExpectedSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: v1Path},
		CandidateSnapshot:  &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: v2Path},
		SealedGroupDeltas:  map[int64]int64{500: 100, 501: 200},
		MaxSegmentRows:     1000,
		MaxActiveGroups:    clusterutil.MaxActiveClusterGroups,
		SplitGroupIdBegin:  600,
	}
	payload, err := proto.Marshal(refreshReq)
	require.NoError(t, err)
	props := map[string]string{
		taskcommon.ClusterIDKey: "cluster-svc",
		taskcommon.TaskIDKey:    "901",
		taskcommon.TypeKey:      taskcommon.ClusterStatsRefresh,
	}

	st, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: props, Payload: payload})
	require.NoError(t, merr.CheckRPCCall(st, err))

	require.Eventually(t, func() bool {
		qResp, qErr := node.QueryTask(ctx, &workerpb.QueryTaskRequest{Properties: props})
		if merr.CheckRPCCall(qResp, qErr) != nil {
			return false
		}
		var res workerpb.ClusterRefreshResult
		if proto.Unmarshal(qResp.GetPayload(), &res) != nil {
			return false
		}
		return res.GetState() == indexpb.JobState_JobStateFinished && res.GetPublishedSnapshot().GetPath() == v2Path
	}, 5*time.Second, 20*time.Millisecond)

	dropSt, err := node.DropTask(ctx, &workerpb.DropTaskRequest{Properties: props})
	require.NoError(t, merr.CheckRPCCall(dropSt, err))
}

func TestCreateClusterRefreshTask_IdentityReconcileAndNilStorageFactory(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	require.NoError(t, node.taskScheduler.Start())
	defer node.cancel()

	scope := &clusteringpb.ClusterScope{CollectionId: 11, PartitionId: 22, Channel: "ch_svc2", FieldId: 101}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true, Nullable: true},
		},
	}
	groups, ranges, err := clusterutil.BuildInitialScalarGroupsFromSamples(
		schemapb.DataType_Int64, []any{int64(10), int64(20)}, 1, 500, true,
	)
	require.NoError(t, err)
	v1Path := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_svc2", 101, 1, 1, "att1")
	v1Snap, err := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
		FormatVersion:  clusterutil.SnapshotFormatVersion,
		Scope:          scope,
		Version:        1,
		AnalyzeVersion: 1,
		DataType:       schemapb.DataType_Int64,
		Groups:         groups,
		Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: ranges}},
	})
	require.NoError(t, err)
	v1Raw, err := v1Snap.MarshalBinary()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, v1Path, v1Raw))

	v2Path := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_svc2", 101, 1, 2, "att2")
	// Leave ClusterID and TaskId empty in payload to verify backfill from properties.
	baseReq := &workerpb.ClusterRefreshRequest{
		Version:            1,
		TaskSlot:           1,
		StorageConfig:      &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		Schema:             schema,
		MinInflightVersion: 1,
		ExpectedSnapshot:   &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: v1Path},
		CandidateSnapshot:  &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 2, Path: v2Path},
		MaxSegmentRows:     1000,
		MaxActiveGroups:    clusterutil.MaxActiveClusterGroups,
		SplitGroupIdBegin:  600,
	}
	props := map[string]string{
		taskcommon.ClusterIDKey: "cluster-backfill",
		taskcommon.TaskIDKey:    "902",
		taskcommon.TypeKey:      taskcommon.ClusterStatsRefresh,
	}

	// 1. Nil storageFactory returns clean error status without panicking.
	node.storageFactory = nil
	payload, err := proto.Marshal(baseReq)
	require.NoError(t, err)
	st, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: props, Payload: payload})
	require.Error(t, merr.CheckRPCCall(st, err))

	// 2. Mismatched ClusterID or TaskId in payload is rejected fail-closed.
	node.storageFactory = NewChunkMgrFactory()
	badCluster := proto.Clone(baseReq).(*workerpb.ClusterRefreshRequest)
	badCluster.ClusterID = "other-cluster"
	badClusterPayload, err := proto.Marshal(badCluster)
	require.NoError(t, err)
	st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: props, Payload: badClusterPayload})
	require.Error(t, merr.CheckRPCCall(st, err))

	badTask := proto.Clone(baseReq).(*workerpb.ClusterRefreshRequest)
	badTask.TaskId = 9999
	badTaskPayload, err := proto.Marshal(badTask)
	require.NoError(t, err)
	st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: props, Payload: badTaskPayload})
	require.Error(t, merr.CheckRPCCall(st, err))

	// 3. Empty payload ClusterID/TaskId are backfilled from properties and QueryTask/DropTask locate the task.
	st, err = node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: props, Payload: payload})
	require.NoError(t, merr.CheckRPCCall(st, err))
	require.Eventually(t, func() bool {
		qResp, qErr := node.QueryTask(ctx, &workerpb.QueryTaskRequest{Properties: props})
		if merr.CheckRPCCall(qResp, qErr) != nil {
			return false
		}
		var res workerpb.ClusterRefreshResult
		if proto.Unmarshal(qResp.GetPayload(), &res) != nil {
			return false
		}
		return res.GetState() == indexpb.JobState_JobStateFinished && res.GetTaskId() == 902
	}, 5*time.Second, 20*time.Millisecond)
	dropSt, err := node.DropTask(ctx, &workerpb.DropTaskRequest{Properties: props})
	require.NoError(t, merr.CheckRPCCall(dropSt, err))
}

func TestCreateClusterStatsInitAnalyzeTask_RejectsWhenInsufficientDataNodeMemory(t *testing.T) {
	paramtable.Init()
	const giB = int64(1) << 30
	cpuMock := mockey.Mock(hardware.GetCPUNum).Return(8).Build()
	defer cpuMock.UnPatch()
	memMock := mockey.Mock(hardware.GetMemoryCount).Return(uint64(8 * giB)).Build()
	defer memMock.UnPatch()
	roleMock := mockey.Mock(paramtable.GetRole).Return(typeutil.DataNodeRole).Build()
	defer roleMock.UnPatch()

	origRatio := paramtable.Get().DataCoordCfg.ClusterIndexAnalyzeMaxMemoryRatio.SwapTempValue("0.50")
	defer paramtable.Get().DataCoordCfg.ClusterIndexAnalyzeMaxMemoryRatio.SwapTempValue(origRatio)
	origFactor := paramtable.Get().DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue("2")
	defer paramtable.Get().DataCoordCfg.TaskResourceAnalyzeMemoryFactor.SwapTempValue(origFactor)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := t.TempDir()
	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.storageFactory = NewChunkMgrFactory()
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	defer node.cancel()

	// Occupy 6 GiB of the 8 GiB DataNode capacity via an active external task -> only 2 GiB remains available.
	gate := make(chan struct{})
	defer close(gate)
	require.NoError(t, node.externalCollectionManager.SubmitTask("hold-6gib",
		&datapb.RefreshExternalCollectionTaskRequest{TaskID: 777, CollectionID: 100},
		taskcommon.Resource{CPU: 1, Memory: 6 * giB},
		func(context.Context) (*datapb.RefreshExternalCollectionTaskResponse, error) {
			<-gate
			return &datapb.RefreshExternalCollectionTaskResponse{}, nil
		}))

	scope := &clusteringpb.ClusterScope{CollectionId: 11, PartitionId: 22, Channel: "ch_mem", FieldId: 101}
	candPath := metautil.BuildClusterStatsSnapshotAttemptPath(root, 11, 22, "ch_mem", 101, 1, 1, "att_mem")
	// 40M * 128 * 4B = 20 GiB -> 10% = 2 GiB (< 50% of 8 GiB = 4 GiB) -> required memory = 2 GiB * 2 = 4 GiB (> 2 GiB available).
	analyzeReq := &workerpb.AnalyzeRequest{
		ClusterID:         "cluster-mem",
		TaskID:            950,
		Version:           1,
		CollectionID:      11,
		PartitionID:       22,
		FieldID:           101,
		FieldType:         schemapb.DataType_FloatVector,
		Dim:               128,
		NumClusters:       64,
		TrainSampleRatio:  0.10,
		MaxTrainSizeRatio: 0.50,
		TaskSlot:          1,
		StorageConfig:     &indexpb.StorageConfig{StorageType: "local", RootPath: root},
		CandidateSnapshot: &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: 1, Path: candPath},
		SegmentStats:      map[int64]*indexpb.SegmentStats{1: {ID: 1, NumRows: 41943040, ManifestPath: "files/insert_log/11/22/1/_metadata/manifest-1.avro"}},
	}
	payload, err := proto.Marshal(analyzeReq)
	require.NoError(t, err)
	props := taskcommon.NewProperties(map[string]string{
		taskcommon.ClusterIDKey: "cluster-mem",
		taskcommon.TaskIDKey:    strconv.FormatInt(950, 10),
		taskcommon.TypeKey:      taskcommon.Analyze,
	})
	props.AppendTaskResource(taskcommon.Resource{CPU: 1, Memory: 4 * giB})

	st, err := node.CreateTask(ctx, &workerpb.CreateTaskRequest{Properties: props, Payload: payload})
	err = merr.CheckRPCCall(st, err)
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrServiceMemoryLimitExceeded)
}
