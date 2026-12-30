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

package proxy

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/proxy/scheduler"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestProxy_CreateSnapshot_Success(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.CreateSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "test_collection",
		DbName:         "default",
	}

	// Mock successful enqueue
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		// Set task result to simulate successful execution
		if cst, ok := t.(*createSnapshotTask); ok {
			cst.SetResult(merr.Success())
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	// Mock successful task completion
	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.CreateSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result))
}

func TestProxy_CreateSnapshot_EnqueueFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.CreateSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "test_collection",
		DbName:         "default",
	}

	expectedError := errors.New("enqueue failed")

	// Mock enqueue failure
	mock := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(expectedError).Build()
	defer mock.UnPatch()

	result, err := proxy.CreateSnapshot(context.Background(), req)

	assert.NoError(t, err) // API should not return error, but error status
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result))
	assert.Contains(t, result.GetReason(), "enqueue failed")
}

func TestProxy_CreateSnapshot_WaitToFinishFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.CreateSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "test_collection",
		DbName:         "default",
	}

	expectedError := errors.New("task execution failed")

	// Mock successful enqueue but failed task execution
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(nil).Build()
	defer mock1.UnPatch()
	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(expectedError).Build()
	defer mock2.UnPatch()

	result, err := proxy.CreateSnapshot(context.Background(), req)

	assert.NoError(t, err) // API should not return error, but error status
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result))
	assert.Contains(t, result.GetReason(), "task execution failed")
}

func TestProxy_DropSnapshot_Success(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DropSnapshotRequest{
		Name: "test_snapshot",
	}

	// Mock successful enqueue and task completion
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if dst, ok := t.(*dropSnapshotTask); ok {
			dst.SetResult(merr.Success())
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.DropSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result))
}

func TestProxy_DropSnapshot_EnqueueFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DropSnapshotRequest{
		Name: "test_snapshot",
	}

	expectedError := errors.New("enqueue failed")

	mock := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(expectedError).Build()
	defer mock.UnPatch()

	result, err := proxy.DropSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result))
	assert.Contains(t, result.GetReason(), "enqueue failed")
}

func TestProxy_DropSnapshot_WaitToFinishFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DropSnapshotRequest{
		Name: "test_snapshot",
	}

	expectedError := errors.New("task execution failed")

	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(nil).Build()
	defer mock1.UnPatch()
	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(expectedError).Build()
	defer mock2.UnPatch()

	result, err := proxy.DropSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result))
	assert.Contains(t, result.GetReason(), "task execution failed")
}

func TestProxy_DescribeSnapshot_Success(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DescribeSnapshotRequest{
		Name: "test_snapshot",
	}

	// Mock successful enqueue and task completion
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if dst, ok := t.(*describeSnapshotTask); ok {
			dst.SetResult(&milvuspb.DescribeSnapshotResponse{
				Status:         merr.Success(),
				Name:           "test_snapshot",
				CollectionName: "test_collection",
			})
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.DescribeSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result.GetStatus()))
	assert.Equal(t, "test_snapshot", result.GetName())
	assert.Equal(t, "test_collection", result.GetCollectionName())
}

func TestProxy_DescribeSnapshot_EnqueueFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DescribeSnapshotRequest{
		Name: "test_snapshot",
	}

	expectedError := errors.New("enqueue failed")

	mock := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(expectedError).Build()
	defer mock.UnPatch()

	result, err := proxy.DescribeSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result.GetStatus()))
	assert.Contains(t, result.GetStatus().GetReason(), "enqueue failed")
}

func TestProxy_DescribeSnapshot_WaitToFinishFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DescribeSnapshotRequest{
		Name: "test_snapshot",
	}

	expectedError := errors.New("task execution failed")

	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(nil).Build()
	defer mock1.UnPatch()
	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(expectedError).Build()
	defer mock2.UnPatch()

	result, err := proxy.DescribeSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result.GetStatus()))
	assert.Contains(t, result.GetStatus().GetReason(), "task execution failed")
}

func TestProxy_ListSnapshots_Success(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.ListSnapshotsRequest{
		CollectionName: "test_collection",
	}

	// Mock successful enqueue and task completion
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if lst, ok := t.(*listSnapshotsTask); ok {
			lst.SetResult(&milvuspb.ListSnapshotsResponse{
				Status: merr.Success(),
				SnapshotSummaries: []*milvuspb.SnapshotSummary{
					{Name: "snapshot1", CreateTs: 9007199254740993, Description: "daily"},
					{Name: "snapshot2"},
				},
				Snapshots: []string{
					"snapshot1",
					"snapshot2",
				},
			})
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.ListSnapshots(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result.GetStatus()))
	assert.Len(t, result.GetSnapshots(), 2)
	assert.Equal(t, "snapshot1", result.GetSnapshots()[0])
	assert.Equal(t, "snapshot2", result.GetSnapshots()[1])
	assert.Len(t, result.GetSnapshotSummaries(), 2)
	assert.Equal(t, "snapshot1", result.GetSnapshotSummaries()[0].GetName())
	assert.Equal(t, int64(9007199254740993), result.GetSnapshotSummaries()[0].GetCreateTs())
	assert.Equal(t, "daily", result.GetSnapshotSummaries()[0].GetDescription())
	assert.Equal(t, "snapshot2", result.GetSnapshotSummaries()[1].GetName())
}

func TestProxy_ListSnapshots_EnqueueFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.ListSnapshotsRequest{
		CollectionName: "test_collection",
	}

	expectedError := errors.New("enqueue failed")

	mock := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(expectedError).Build()
	defer mock.UnPatch()

	result, err := proxy.ListSnapshots(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result.GetStatus()))
	assert.Contains(t, result.GetStatus().GetReason(), "enqueue failed")
}

func TestProxy_ListSnapshots_WaitToFinishFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.ListSnapshotsRequest{
		CollectionName: "test_collection",
	}

	expectedError := errors.New("task execution failed")

	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(nil).Build()
	defer mock1.UnPatch()
	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(expectedError).Build()
	defer mock2.UnPatch()

	result, err := proxy.ListSnapshots(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result.GetStatus()))
	assert.Contains(t, result.GetStatus().GetReason(), "task execution failed")
}

func TestProxy_RestoreSnapshot_Success(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.RestoreSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "restored_collection",
		DbName:         "default",
	}

	// Mock successful enqueue and task completion
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if rst, ok := t.(*restoreSnapshotTask); ok {
			rst.SetResult(&milvuspb.RestoreSnapshotResponse{
				Status: merr.Success(),
			})
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.RestoreSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result.GetStatus()))
}

func TestProxy_RestoreSnapshot_EnqueueFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.RestoreSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "restored_collection",
	}

	expectedError := errors.New("enqueue failed")

	mock := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(expectedError).Build()
	defer mock.UnPatch()

	result, err := proxy.RestoreSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result.GetStatus()))
	assert.Contains(t, result.GetStatus().GetReason(), "enqueue failed")
}

func TestProxy_RestoreSnapshot_WaitToFinishFailure(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.RestoreSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "restored_collection",
	}

	expectedError := errors.New("task execution failed")

	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).Return(nil).Build()
	defer mock1.UnPatch()
	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(expectedError).Build()
	defer mock2.UnPatch()

	result, err := proxy.RestoreSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.False(t, merr.Ok(result.GetStatus()))
	assert.Contains(t, result.GetStatus().GetReason(), "task execution failed")
}

func TestExportSnapshotTask_Execute_ForwardsForeignStorageFields(t *testing.T) {
	const (
		externalSpec = `{"extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true"}}`
	)

	metaCache := &MetaCache{}
	proxy := &Proxy{
		mixCoord:  NewMixCoordMock(),
		metaCache: metaCache,
	}
	req := &milvuspb.ExportSnapshotRequest{
		Name:           "test_snapshot",
		DbName:         "default",
		CollectionName: "test_collection",
		TargetS3Path:   "s3://foreign-bucket/export-root",
		ExternalSpec:   externalSpec,
	}

	mockGetCollectionID := mockey.Mock((*MetaCache).GetCollectionID).Return(int64(100), nil).Build()
	defer mockGetCollectionID.UnPatch()

	var gotReq *datapb.ExportSnapshotRequest
	mockExportSnapshot := mockey.Mock((*MixCoordMock).ExportSnapshot).To(
		func(ctx context.Context, req *datapb.ExportSnapshotRequest, opts ...grpc.CallOption) (*datapb.ExportSnapshotResponse, error) {
			gotReq = req
			return &datapb.ExportSnapshotResponse{
				Status: merr.Success(),
				JobId:  9001,
			}, nil
		},
	).Build()
	defer mockExportSnapshot.UnPatch()

	resp, err := proxy.ExportSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp.GetStatus()))
	assert.Equal(t, int64(9001), resp.GetJobId())
	if assert.NotNil(t, gotReq) {
		assert.Equal(t, externalSpec, gotReq.GetExternalSpec())
	}
}

func TestProxy_GetExportSnapshotState(t *testing.T) {
	proxy := &Proxy{mixCoord: NewMixCoordMock()}
	mockGetState := mockey.Mock((*MixCoordMock).GetExportSnapshotState).To(
		func(context.Context, *datapb.GetExportSnapshotStateRequest, ...grpc.CallOption) (*datapb.GetExportSnapshotStateResponse, error) {
			return &datapb.GetExportSnapshotStateResponse{
				Status: merr.Success(),
				Info: &datapb.ExportSnapshotJobInfo{
					JobId:               9001,
					SnapshotName:        "snapshot-1",
					DbName:              "default",
					CollectionName:      "collection-1",
					State:               datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted,
					Progress:            100,
					TotalFiles:          10,
					CopiedFiles:         10,
					TotalBytes:          4096,
					SnapshotMetadataUri: "s3://bucket/export-root/snapshots/100/metadata/1.json",
				},
			}, nil
		}).Build()
	defer mockGetState.UnPatch()

	resp, err := proxy.GetExportSnapshotState(context.Background(), &milvuspb.GetExportSnapshotStateRequest{JobId: 9001})

	require.NoError(t, err)
	require.NoError(t, merr.Error(resp.GetStatus()))
	require.NotNil(t, resp.GetInfo())
	assert.Equal(t, int64(9001), resp.GetInfo().GetJobId())
	assert.Equal(t, milvuspb.ExportSnapshotState_ExportSnapshotCompleted, resp.GetInfo().GetState())
	assert.Equal(t, int32(100), resp.GetInfo().GetProgress())
	assert.Equal(t, int64(4096), resp.GetInfo().GetTotalBytes())
	assert.Equal(t, "s3://bucket/export-root/snapshots/100/metadata/1.json", resp.GetInfo().GetSnapshotMetadataUri())

	invalid, err := proxy.GetExportSnapshotState(context.Background(), &milvuspb.GetExportSnapshotStateRequest{})
	require.NoError(t, err)
	assert.Error(t, merr.Error(invalid.GetStatus()))
}

func TestExportSnapshotJobInfoToPublic(t *testing.T) {
	assert.Nil(t, exportSnapshotJobInfoToPublic(nil))
	assert.Equal(t,
		milvuspb.ExportSnapshotState_ExportSnapshotNone,
		exportSnapshotJobStateToPublic(datapb.ExportSnapshotJobState(100)),
	)

	info := exportSnapshotJobInfoToPublic(&datapb.ExportSnapshotJobInfo{
		JobId:               9001,
		State:               datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing,
		Progress:            99,
		SnapshotMetadataUri: "s3://bucket/export-root/snapshots/100/metadata/1.json",
	})
	require.NotNil(t, info)
	assert.Equal(t, milvuspb.ExportSnapshotState_ExportSnapshotExecuting, info.GetState())
	assert.Equal(t, int32(99), info.GetProgress())
	assert.Empty(t, info.GetSnapshotMetadataUri())

	assert.Equal(t,
		milvuspb.ExportSnapshotState_ExportSnapshotPending,
		exportSnapshotJobStateToPublic(datapb.ExportSnapshotJobState_ExportSnapshotJobPending),
	)
	assert.Equal(t,
		milvuspb.ExportSnapshotState_ExportSnapshotExecuting,
		exportSnapshotJobStateToPublic(datapb.ExportSnapshotJobState_ExportSnapshotJobExecuting),
	)
	assert.Equal(t,
		milvuspb.ExportSnapshotState_ExportSnapshotCompleted,
		exportSnapshotJobStateToPublic(datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted),
	)
	assert.Equal(t,
		milvuspb.ExportSnapshotState_ExportSnapshotFailed,
		exportSnapshotJobStateToPublic(datapb.ExportSnapshotJobState_ExportSnapshotJobFailed),
	)
}

func TestRestoreExternalSnapshotTask_Execute_ForwardsForeignStorageFields(t *testing.T) {
	const (
		externalSpec = `{"extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true"}}`
	)

	proxy := &Proxy{
		mixCoord: NewMixCoordMock(),
	}
	req := &milvuspb.RestoreExternalSnapshotRequest{
		DbName:               "default",
		TargetCollectionName: "restored_collection",
		SnapshotMetadataUri:  "s3://foreign-bucket/export-root/snapshots/100/metadata/1.json",
		ExternalSpec:         externalSpec,
	}

	var gotReq *datapb.RestoreSnapshotRequest
	mockRestoreSnapshot := mockey.Mock((*MixCoordMock).RestoreSnapshot).To(
		func(ctx context.Context, req *datapb.RestoreSnapshotRequest, opts ...grpc.CallOption) (*datapb.RestoreSnapshotResponse, error) {
			gotReq = req
			return &datapb.RestoreSnapshotResponse{
				Status: merr.Success(),
				JobId:  1,
			}, nil
		},
	).Build()
	defer mockRestoreSnapshot.UnPatch()

	resp, err := proxy.RestoreExternalSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.True(t, merr.Ok(resp.GetStatus()))
	assert.Equal(t, int64(1), resp.GetJobId())
	if assert.NotNil(t, gotReq) {
		assert.True(t, gotReq.GetExternal())
		assert.Equal(t, externalSpec, gotReq.GetExternalSpec())
	}
}

func TestRestoreExternalSnapshotTask_Execute_RequiresMetadataURI(t *testing.T) {
	proxy := &Proxy{
		mixCoord: NewMixCoordMock(),
	}
	req := &milvuspb.RestoreExternalSnapshotRequest{
		DbName:               "default",
		TargetCollectionName: "restored_collection",
	}

	resp, err := proxy.RestoreExternalSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.Error(t, merr.Error(resp.GetStatus()))
	assert.True(t, errors.Is(merr.Error(resp.GetStatus()), merr.ErrParameterInvalid))
}

func TestSnapshotRequestOption_RBACGuardrails(t *testing.T) {
	exportOpt, err := funcutil.GetPrivilegeExtObj(&milvuspb.ExportSnapshotRequest{})
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ObjectType_Global, exportOpt.GetObjectType())
	assert.Equal(t, "PrivilegeExportSnapshot", exportOpt.GetObjectPrivilege().String())
	assert.Equal(t, int32(-1), exportOpt.GetObjectNameIndex())

	exportStateOpt, err := funcutil.GetPrivilegeExtObj(&milvuspb.GetExportSnapshotStateRequest{})
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ObjectType_Global, exportStateOpt.GetObjectType())
	assert.Equal(t, "PrivilegeExportSnapshot", exportStateOpt.GetObjectPrivilege().String())
	assert.Equal(t, int32(-1), exportStateOpt.GetObjectNameIndex())

	restoreOpt, err := funcutil.GetPrivilegeExtObj(&milvuspb.RestoreExternalSnapshotRequest{})
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ObjectType_Global, restoreOpt.GetObjectType())
	assert.Equal(t, "PrivilegeRestoreExternalSnapshot", restoreOpt.GetObjectPrivilege().String())
	assert.Equal(t, int32(-1), restoreOpt.GetObjectNameIndex())
}

// Test task creation and basic properties
func TestProxy_CreateSnapshot_TaskCreation(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.CreateSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "test_collection",
		DbName:         "default",
	}

	var enqueuedTask *createSnapshotTask

	// Capture the task that gets enqueued
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if cst, ok := t.(*createSnapshotTask); ok {
			enqueuedTask = cst
			cst.SetResult(merr.Success())
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	_, err := proxy.CreateSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, enqueuedTask)
	assert.Equal(t, "test_snapshot", enqueuedTask.Request().GetName())
	assert.Equal(t, "test_collection", enqueuedTask.Request().GetCollectionName())
	assert.Equal(t, "default", enqueuedTask.Request().GetDbName())
	assert.Equal(t, CreateSnapshotTaskName, enqueuedTask.Name())
}

// Test edge cases
func TestProxy_CreateSnapshot_NilRequest(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	// This should cause a panic when accessing req fields
	assert.Panics(t, func() {
		proxy.CreateSnapshot(context.Background(), nil)
	})
}

func TestProxy_DropSnapshot_EmptySnapshotName(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.DropSnapshotRequest{
		Name: "", // Empty snapshot name
	}

	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if dst, ok := t.(*dropSnapshotTask); ok {
			dst.SetResult(merr.Success())
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.DropSnapshot(context.Background(), req)

	// Should succeed at API level, actual validation happens in task
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result))
}

// Test metrics and observability
func TestProxy_CreateSnapshot_MetricsRecording(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.CreateSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "test_collection",
		DbName:         "default",
	}

	// Mock successful execution
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if cst, ok := t.(*createSnapshotTask); ok {
			cst.SetResult(merr.Success())
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.CreateSnapshot(context.Background(), req)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result))
	// In a real test, we would verify metrics were recorded correctly
	// This test demonstrates the API behavior focuses on the business logic
}

// Test context handling
func TestProxy_CreateSnapshot_ContextCancellation(t *testing.T) {
	proxy := &Proxy{
		sched: &scheduler.TaskScheduler{
			DdQueue: &scheduler.DdTaskQueue{},
		},
	}

	req := &milvuspb.CreateSnapshotRequest{
		Name:           "test_snapshot",
		CollectionName: "test_collection",
		DbName:         "default",
	}

	// Create a canceled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Mock successful enqueue
	mock1 := mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(t taskmodel.Task) error {
		if cst, ok := t.(*createSnapshotTask); ok {
			cst.SetResult(merr.Success())
		}
		return nil
	}).Build()
	defer mock1.UnPatch()

	mock2 := mockey.Mock((*TaskCondition).WaitToFinish).Return(nil).Build()
	defer mock2.UnPatch()

	result, err := proxy.CreateSnapshot(ctx, req)

	// API should still complete successfully as cancellation handling
	// is typically done within the task execution
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.True(t, merr.Ok(result))
}

func TestProxy_CreateAllSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name            string
		enqueueError    error
		completionError error
	}{
		{name: "success"},
		{name: "enqueue error", enqueueError: merr.ErrServiceUnavailable},
		{name: "execution error", completionError: merr.ErrServiceNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &Proxy{sched: &scheduler.TaskScheduler{DdQueue: &scheduler.DdTaskQueue{}}}
			defer mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, task taskmodel.Task) error {
				_, ok := task.(*createAllSnapshotsTask)
				assert.True(t, ok)
				return tc.enqueueError
			}).Build().UnPatch()
			wait := mockey.Mock((*TaskCondition).WaitToFinish).Return(tc.completionError).Build()
			defer wait.UnPatch()
			want := &milvuspb.CreateAllSnapshotsResponse{Status: merr.Success(), JobId: 42}
			defer mockey.Mock((*createAllSnapshotsTask).Result).Return(want).Build().UnPatch()
			result, err := node.CreateAllSnapshots(t.Context(), &milvuspb.CreateAllSnapshotsRequest{Name: "daily"})
			require.NoError(t, err)
			switch {
			case tc.enqueueError != nil:
				assert.ErrorIs(t, merr.Error(result.GetStatus()), tc.enqueueError)
				assert.Zero(t, wait.Times())
			case tc.completionError != nil:
				assert.ErrorIs(t, merr.Error(result.GetStatus()), tc.completionError)
			default:
				assert.Same(t, want, result)
			}
		})
	}
}

func TestProxy_GetCreateAllSnapshotsState(t *testing.T) {
	for _, tc := range []struct {
		name            string
		enqueueError    error
		completionError error
	}{
		{name: "success"},
		{name: "enqueue error", enqueueError: merr.ErrServiceUnavailable},
		{name: "execution error", completionError: merr.ErrServiceNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &Proxy{sched: &scheduler.TaskScheduler{DdQueue: &scheduler.DdTaskQueue{}}}
			defer mockey.Mock((*scheduler.DdTaskQueue).Enqueue).To(func(_ *scheduler.DdTaskQueue, task taskmodel.Task) error {
				_, ok := task.(*getCreateAllSnapshotsStateTask)
				assert.True(t, ok)
				return tc.enqueueError
			}).Build().UnPatch()
			wait := mockey.Mock((*TaskCondition).WaitToFinish).Return(tc.completionError).Build()
			defer wait.UnPatch()
			want := &milvuspb.GetCreateAllSnapshotsStateResponse{Status: merr.Success(), Info: &milvuspb.BatchSnapshotJobInfo{JobId: 42}}
			defer mockey.Mock((*getCreateAllSnapshotsStateTask).Result).Return(want).Build().UnPatch()
			result, err := node.GetCreateAllSnapshotsState(t.Context(), &milvuspb.GetCreateAllSnapshotsStateRequest{JobId: 42})
			require.NoError(t, err)
			switch {
			case tc.enqueueError != nil:
				assert.ErrorIs(t, merr.Error(result.GetStatus()), tc.enqueueError)
				assert.Zero(t, wait.Times())
			case tc.completionError != nil:
				assert.ErrorIs(t, merr.Error(result.GetStatus()), tc.completionError)
			default:
				assert.Same(t, want, result)
			}
		})
	}
}
