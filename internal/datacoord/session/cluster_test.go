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

package session

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func init() {
	paramtable.Init()
}

func TestCluster_createTask(t *testing.T) {
	t.Run("GetClient failed", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, errors.New("mock err"))
		c := NewCluster(mockNodeManager)

		err := c.(*cluster).createTask(1, &workerpb.CreateTaskRequest{}, nil)
		assert.Error(t, err)
	})

	t.Run("CreateTask rpc failed", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		c := NewCluster(mockNodeManager)

		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))
		err := c.(*cluster).createTask(1, &workerpb.CreateTaskRequest{}, nil)
		assert.Error(t, err)
	})

	t.Run("normal case", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		c := NewCluster(mockNodeManager)

		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)
		err := c.(*cluster).createTask(1, &workerpb.CreateTaskRequest{}, nil)
		assert.NoError(t, err)
	})
}

func TestNormalizeExternalCopyCreateError(t *testing.T) {
	t.Run("current unsupported error passes through", func(t *testing.T) {
		err := merr.Wrapf(merr.ErrServiceUnimplemented,
			"unrecognized task type '%s'", taskcommon.ExternalCopySegment)

		normalized := normalizeExternalCopyCreateError(err)

		assert.ErrorIs(t, normalized, merr.ErrServiceUnimplemented)
		assert.Equal(t, err.Error(), normalized.Error())
	})

	t.Run("legacy unsupported error is normalized", func(t *testing.T) {
		status := merr.Status(merr.WrapErrServiceInternalMsg(
			"unrecognized task type '%s', taskID=1001", taskcommon.ExternalCopySegment))
		err := merr.CheckRPCCall(status, nil)
		assert.ErrorIs(t, err, merr.ErrServiceInternal)

		normalized := normalizeExternalCopyCreateError(err)

		assert.ErrorIs(t, normalized, merr.ErrServiceUnimplemented)
		assert.NotErrorIs(t, normalized, merr.ErrServiceInternal)
		assert.Contains(t, normalized.Error(), "unrecognized task type 'ExternalCopySegment'")
	})

	t.Run("unrelated service internal error is preserved", func(t *testing.T) {
		err := merr.WrapErrServiceInternalMsg("STS refresh in cooldown")

		normalized := normalizeExternalCopyCreateError(err)

		assert.ErrorIs(t, normalized, merr.ErrServiceInternal)
		assert.NotErrorIs(t, normalized, merr.ErrServiceUnimplemented)
	})

	t.Run("other unknown task type is preserved", func(t *testing.T) {
		err := merr.WrapErrServiceInternalMsg("unrecognized task type 'FutureTask', taskID=1001")

		normalized := normalizeExternalCopyCreateError(err)

		assert.ErrorIs(t, normalized, merr.ErrServiceInternal)
		assert.NotErrorIs(t, normalized, merr.ErrServiceUnimplemented)
	})

	t.Run("nil passes through", func(t *testing.T) {
		assert.NoError(t, normalizeExternalCopyCreateError(nil))
	})
}

func TestCluster_queryTask(t *testing.T) {
	t.Run("GetClient failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(nil, errors.New("mock err"))
		c := NewCluster(mockNodeManager)
		result, err := c.(*cluster).queryTask(1, nil)
		assert.Error(t, err)
		assert.Nil(t, result)
	})

	t.Run("QueryTask rpc failed", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		c := NewCluster(mockNodeManager)

		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))

		result, err := c.(*cluster).queryTask(1, nil)
		assert.Error(t, err)
		assert.Nil(t, result)
	})

	t.Run("normal case", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		c := NewCluster(mockNodeManager)

		expectedResult := &workerpb.QueryTaskResponse{
			Status: merr.Success(),
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:  merr.Success(),
			Payload: payload,
		}, nil)

		result, err := c.(*cluster).queryTask(1, nil)
		assert.NoError(t, err)
		assert.NotNil(t, result)
	})
}

func TestCluster_dropTask(t *testing.T) {
	t.Run("GetClient failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(nil, errors.New("mock err"))
		c := NewCluster(mockNodeManager)
		err := c.(*cluster).dropTask(1, nil)
		assert.Error(t, err)
	})

	t.Run("DropTask rpc failed", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		c := NewCluster(mockNodeManager)

		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))
		err := c.(*cluster).dropTask(1, nil)
		assert.Error(t, err)
	})

	t.Run("normal case", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		c := NewCluster(mockNodeManager)

		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)
		err := c.(*cluster).dropTask(1, nil)
		assert.NoError(t, err)
	})
}

func TestCluster_QuerySlot(t *testing.T) {
	t.Run("normal case", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClientIDs().Return([]int64{1, 2})
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		mockClient.EXPECT().QuerySlot(mock.Anything, mock.Anything).Return(&datapb.QuerySlotResponse{
			Status:          merr.Success(),
			AvailableSlots:  5,
			TotalCpu:        16,
			AvailableCpu:    12,
			TotalMemory:     64 << 30,
			AvailableMemory: 40 << 30,
			Idle:            true,
		}, nil)

		// Test
		result := cluster.QuerySlot()
		assert.NotNil(t, result)
		assert.Len(t, result, 2)
		for _, slots := range result {
			assert.Equal(t, int64(5), slots.AvailableSlots)
			// Every dimension of the report must reach the scheduler, and reach
			// the field it was reported as.
			assert.Equal(t, int64(16), slots.TotalCPU)
			assert.Equal(t, int64(12), slots.AvailableCPU)
			assert.Equal(t, int64(64)<<30, slots.TotalMemory)
			assert.Equal(t, int64(40)<<30, slots.AvailableMemory)
			assert.True(t, slots.Idle)
		}
	})

	t.Run("client error", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client error
		mockNodeManager.EXPECT().GetClientIDs().Return([]int64{1})
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(nil, assert.AnError)

		// Test
		result := cluster.QuerySlot()
		assert.NotNil(t, result)
		assert.Empty(t, result)
	})
}

func TestCluster_Compaction(t *testing.T) {
	t.Run("create compaction", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.CreateCompaction(1, &datapb.CompactionPlan{}, 100, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("query compaction", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		expectedResult := &datapb.CompactionStateResponse{
			Results: []*datapb.CompactionPlanResult{
				{
					PlanID: 1,
					Segments: []*datapb.CompactionSegment{
						{
							SegmentID: 1,
							Deltalogs: []*datapb.FieldBinlog{{
								Binlogs: []*datapb.Binlog{{LogID: 10, LogPath: "files/insert_log/1/2/3/_delta/not-log-id-suffix"}},
							}},
						},
					},
				},
			},
		}
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryCompaction(1, &datapb.CompactionStateRequest{PlanID: 1})
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, int64(1), result.PlanID)
		assert.Equal(t, "files/insert_log/1/2/3/_delta/not-log-id-suffix", result.GetSegments()[0].GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
	})

	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{name: "nil", payload: nil},
		{name: "empty slice", payload: []byte{}},
	} {
		t.Run("query finished compaction without payload/"+tc.name, func(t *testing.T) {
			mockNodeManager := NewMockNodeManager(t)
			cluster := NewCluster(mockNodeManager)
			mockClient := mocks.NewMockDataNodeClient(t)
			mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
			properties := taskcommon.NewProperties(nil)
			properties.AppendTaskState(taskcommon.Finished)
			mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
				Status:     merr.Success(),
				Properties: properties,
				Payload:    tc.payload,
			}, nil)
			result, err := cluster.QueryCompaction(1, &datapb.CompactionStateRequest{PlanID: 10})
			assert.Nil(t, result)
			assert.ErrorIs(t, err, merr.ErrCompactionResultNotFound)
			assert.ErrorContains(t, err, "task 10")
		})

		t.Run("query failed compaction without payload/"+tc.name, func(t *testing.T) {
			mockNodeManager := NewMockNodeManager(t)
			cluster := NewCluster(mockNodeManager)
			mockClient := mocks.NewMockDataNodeClient(t)
			mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
			properties := taskcommon.NewProperties(nil)
			properties.AppendTaskState(taskcommon.Failed)
			mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
				Status:     merr.Success(),
				Properties: properties,
				Payload:    tc.payload,
			}, nil)
			result, err := cluster.QueryCompaction(1, &datapb.CompactionStateRequest{PlanID: 10})
			assert.NoError(t, err)
			assert.NotNil(t, result)
			assert.Equal(t, datapb.CompactionTaskState_failed, result.GetState())
		})
	}

	t.Run("drop compaction", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.DropCompaction(1, 1)
		assert.NoError(t, err)
	})
}

func TestCluster_Import(t *testing.T) {
	t.Run("create pre-import", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.CreatePreImport(1, &datapb.PreImportRequest{}, 1, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("create import", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.CreateImport(1, &datapb.ImportRequest{}, 1, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("query pre-import", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		expectedResult := &datapb.QueryPreImportResponse{}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryPreImport(1, &datapb.QueryPreImportRequest{})
		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("query import", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		expectedResult := &datapb.QueryImportResponse{}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryImport(1, &datapb.QueryImportRequest{})
		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("drop import", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.DropImport(1, 1)
		assert.NoError(t, err)
	})
}

func TestCluster_QueryReshard(t *testing.T) {
	t.Run("retry verdict overrides stale in-progress payload", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Retry)
		properties.AppendReason("state code: Abnormal: service not ready")
		payload, err := proto.Marshal(&datapb.QueryReshardTaskResponse{
			State: datapb.ImportTaskStateV2_InProgress,
		})
		assert.NoError(t, err)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		result, err := cluster.QueryReshard(1, &datapb.QueryReshardTaskRequest{TaskId: 1, RunId: 1})
		assert.NoError(t, err)
		assert.Equal(t, datapb.ImportTaskStateV2_Retry, result.GetState())
		assert.Equal(t, "state code: Abnormal: service not ready", result.GetReason())
	})

	t.Run("in-progress payload wins over in-progress verdict", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.InProgress)
		payload, err := proto.Marshal(&datapb.QueryReshardTaskResponse{
			State: datapb.ImportTaskStateV2_InProgress,
		})
		assert.NoError(t, err)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		result, err := cluster.QueryReshard(1, &datapb.QueryReshardTaskRequest{TaskId: 1, RunId: 1})
		assert.NoError(t, err)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, result.GetState())
	})

	t.Run("finished payload wins over finished verdict", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		payload, err := proto.Marshal(&datapb.QueryReshardTaskResponse{
			State: datapb.ImportTaskStateV2_Completed,
		})
		assert.NoError(t, err)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		result, err := cluster.QueryReshard(1, &datapb.QueryReshardTaskRequest{TaskId: 1, RunId: 1})
		assert.NoError(t, err)
		assert.Equal(t, datapb.ImportTaskStateV2_Completed, result.GetState())
	})

	t.Run("verdict used when payload state is none", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.InProgress)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Properties: properties,
		}, nil)

		result, err := cluster.QueryReshard(1, &datapb.QueryReshardTaskRequest{TaskId: 1, RunId: 1})
		assert.NoError(t, err)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, result.GetState())
	})
}

func TestCluster_QueryRefreshExternalCollectionTask(t *testing.T) {
	finished, err := proto.Marshal(&datapb.RefreshExternalCollectionTaskResponse{
		State: taskcommon.Finished, KeptSegments: []int64{23},
		UpdatedSegments: []*datapb.SegmentInfo{{ID: 42}},
	})
	require.NoError(t, err)
	stale, err := proto.Marshal(&datapb.RefreshExternalCollectionTaskResponse{State: taskcommon.InProgress})
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		state   string
		reason  string
		payload []byte
		wantErr bool
	}{
		{"worker gone", taskcommon.Retry.String(), "worker is not exist", nil, false},
		{"retry with stale payload", taskcommon.Retry.String(), "worker is not exist", stale, false},
		{"failure without payload", taskcommon.Failed.String(), "invalid manifest", nil, false},
		{"failure overrides stale result", taskcommon.Failed.String(), "invalid manifest", finished, false},
		{"in progress with stale result", taskcommon.InProgress.String(), "", finished, false},
		{"finished", taskcommon.Finished.String(), "", finished, false},
		{"finished without result", taskcommon.Finished.String(), "", nil, true},
		{"finished with invalid result", taskcommon.Finished.String(), "", []byte{0xff}, true},
		{"finished with stale result", taskcommon.Finished.String(), "", stale, true},
		{"unknown state", "unknown", "", finished, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nm := NewMockNodeManager(t)
			client := mocks.NewMockDataNodeClient(t)
			nm.EXPECT().GetClient(int64(1)).Return(client, nil)
			client.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
				Status:     merr.Success(),
				Properties: map[string]string{taskcommon.StateKey: tc.state, taskcommon.ReasonKey: tc.reason},
				Payload:    tc.payload,
			}, nil)
			result, err := NewCluster(nm).QueryRefreshExternalCollectionTask(1, 1001)
			if tc.wantErr {
				require.Error(t, err)
				require.Nil(t, result)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.state, result.GetState().String())
			require.Equal(t, tc.reason, result.GetFailReason())
			if result.GetState() == taskcommon.Finished {
				require.Equal(t, []int64{23}, result.GetKeptSegments())
				require.Len(t, result.GetUpdatedSegments(), 1)
				require.EqualValues(t, 42, result.GetUpdatedSegments()[0].GetID())
			} else {
				require.Empty(t, result.GetKeptSegments())
				require.Empty(t, result.GetUpdatedSegments())
			}
		})
	}
}

func TestCluster_QueryImportV3(t *testing.T) {
	t.Run("retry verdict overrides stale in-progress payload", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Retry)
		properties.AppendReason("worker is not exist")
		payload, err := proto.Marshal(&datapb.QueryImportTaskV3Response{
			State: datapb.ImportTaskStateV2_InProgress,
		})
		assert.NoError(t, err)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		result, err := cluster.QueryImportV3(1, &datapb.QueryImportTaskV3Request{TaskId: 1, RunId: 1})
		assert.NoError(t, err)
		assert.Equal(t, datapb.ImportTaskStateV2_Retry, result.GetState())
		assert.Equal(t, "worker is not exist", result.GetReason())
	})

	t.Run("in-progress payload wins over in-progress verdict", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.InProgress)
		payload, err := proto.Marshal(&datapb.QueryImportTaskV3Response{
			State: datapb.ImportTaskStateV2_InProgress,
		})
		assert.NoError(t, err)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		result, err := cluster.QueryImportV3(1, &datapb.QueryImportTaskV3Request{TaskId: 1, RunId: 1})
		assert.NoError(t, err)
		assert.Equal(t, datapb.ImportTaskStateV2_InProgress, result.GetState())
	})
}

func TestCluster_Index(t *testing.T) {
	t.Run("create index", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.CreateIndex(1, &workerpb.CreateJobRequest{}, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("query index", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		expectedResult := &workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_IndexJobResults{
				IndexJobResults: &workerpb.IndexJobResults{},
			},
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryIndex(1, &workerpb.QueryJobsRequest{TaskIDs: []int64{1}})
		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("query index failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Failed)
		expectedResult := &workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_IndexJobResults{
				IndexJobResults: &workerpb.IndexJobResults{
					Results: []*workerpb.IndexTaskInfo{
						{
							BuildID:    1,
							State:      commonpb.IndexState_Failed,
							FailReason: "mock reason",
						},
					},
				},
			},
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryIndex(1, &workerpb.QueryJobsRequest{TaskIDs: []int64{1}})
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, commonpb.IndexState_Failed, result.Results[0].State)
		assert.Equal(t, "mock reason", result.Results[0].FailReason)
	})

	t.Run("drop index", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.DropIndex(1, 1)
		assert.NoError(t, err)
	})
}

func TestCluster_Stats(t *testing.T) {
	t.Run("create stats", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.CreateStats(1, &workerpb.CreateStatsRequest{}, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("query stats", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		expectedResult := &workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_StatsJobResults{
				StatsJobResults: &workerpb.StatsResults{},
			},
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryStats(1, &workerpb.QueryJobsRequest{TaskIDs: []int64{1}})
		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("query stats failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Failed)
		expectedResult := &workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_StatsJobResults{
				StatsJobResults: &workerpb.StatsResults{
					Results: []*workerpb.StatsResult{
						{
							TaskID:     1,
							State:      taskcommon.Failed,
							FailReason: "mock reason",
						},
					},
				},
			},
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryStats(1, &workerpb.QueryJobsRequest{TaskIDs: []int64{1}})
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, taskcommon.Failed, result.Results[0].State)
		assert.Equal(t, "mock reason", result.Results[0].FailReason)
	})

	t.Run("drop stats", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.DropStats(1, 1)
		assert.NoError(t, err)
	})
}

func TestCluster_Analyze(t *testing.T) {
	t.Run("create analyze", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.CreateAnalyze(1, &workerpb.AnalyzeRequest{}, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("query analyze", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.InProgress)
		expectedResult := &workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_AnalyzeJobResults{
				AnalyzeJobResults: &workerpb.AnalyzeResults{},
			},
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryAnalyze(1, &workerpb.QueryJobsRequest{TaskIDs: []int64{1}})
		assert.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("query analyze failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Failed)
		expectedResult := &workerpb.QueryJobsV2Response{
			Result: &workerpb.QueryJobsV2Response_AnalyzeJobResults{
				AnalyzeJobResults: &workerpb.AnalyzeResults{
					Results: []*workerpb.AnalyzeResult{
						{
							TaskID:     1,
							State:      taskcommon.Failed,
							FailReason: "mock reason",
						},
					},
				},
			},
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		result, err := cluster.QueryAnalyze(1, &workerpb.QueryJobsRequest{TaskIDs: []int64{1}})
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, taskcommon.Failed, result.Results[0].State)
		assert.Equal(t, "mock reason", result.Results[0].FailReason)
	})

	t.Run("drop analyze", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.DropAnalyze(1, 1)
		assert.NoError(t, err)
	})
}

func TestCluster_CreateProperties(t *testing.T) {
	mockNodeManager := NewMockNodeManager(t)
	cluster := NewCluster(mockNodeManager)
	mockClient := mocks.NewMockDataNodeClient(t)
	mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

	// Set up common mock response
	successResponse := merr.Success()
	mockClient.EXPECT().CreateTask(mock.Anything, mock.MatchedBy(func(req *workerpb.CreateTaskRequest) bool {
		props := taskcommon.NewProperties(req.GetProperties())
		clusterID, err := props.GetClusterID()
		assert.NoError(t, err)
		taskID, err := props.GetTaskID()
		assert.NoError(t, err)
		taskType, err := props.GetTaskType()
		assert.NoError(t, err)
		_, err = props.GetTaskSlot()
		assert.NoError(t, err)

		// Verify basic properties
		assert.Equal(t, paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), clusterID)
		assert.NotEqual(t, int64(-1), taskID)

		// Verify specific properties based on task type
		switch taskType {
		case taskcommon.Compaction:
			assert.Equal(t, taskcommon.Compaction, taskType)
		case taskcommon.PreImport:
			assert.Equal(t, taskcommon.PreImport, taskType)
		case taskcommon.Import:
			assert.Equal(t, taskcommon.Import, taskType)
		case taskcommon.Index:
			assert.Equal(t, taskcommon.Index, taskType)
			rows := props.GetNumRows()
			assert.Greater(t, rows, int64(0))
			version := props.GetTaskVersion()
			assert.Greater(t, version, int64(0))
		case taskcommon.Stats:
			assert.Equal(t, taskcommon.Stats, taskType)
			rows := props.GetNumRows()
			assert.Greater(t, rows, int64(0))
			version := props.GetTaskVersion()
			assert.Greater(t, version, int64(0))
			subType := props.GetSubTaskType()
			assert.NotEmpty(t, subType)
		case taskcommon.Analyze:
			assert.Equal(t, taskcommon.Analyze, taskType)
			version := props.GetTaskVersion()
			assert.Greater(t, version, int64(0))
		default:
			t.Errorf("unexpected task type: %v", taskType)
		}

		return true
	})).Return(successResponse, nil)

	t.Run("CreateCompaction", func(t *testing.T) {
		req := &datapb.CompactionPlan{
			PlanID:    1,
			SlotUsage: 1,
		}
		err := cluster.CreateCompaction(1, req, 100, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("CreatePreImport", func(t *testing.T) {
		req := &datapb.PreImportRequest{
			TaskID: 1,
		}
		err := cluster.CreatePreImport(1, req, 1, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("CreateImport", func(t *testing.T) {
		req := &datapb.ImportRequest{
			TaskID: 1,
		}
		err := cluster.CreateImport(1, req, 1, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("CreateIndex", func(t *testing.T) {
		req := &workerpb.CreateJobRequest{
			BuildID:      1,
			TaskSlot:     1,
			NumRows:      1000,
			IndexVersion: 1,
		}
		err := cluster.CreateIndex(1, req, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("CreateStats", func(t *testing.T) {
		req := &workerpb.CreateStatsRequest{
			TaskID:      1,
			TaskSlot:    1,
			NumRows:     1000,
			TaskVersion: 1,
			SubJobType:  indexpb.StatsSubJob_Sort,
		}
		err := cluster.CreateStats(1, req, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("CreateAnalyze", func(t *testing.T) {
		req := &workerpb.AnalyzeRequest{
			TaskID:   1,
			TaskSlot: 1,
			Version:  1,
		}
		err := cluster.CreateAnalyze(1, req, taskcommon.Resource{})
		assert.NoError(t, err)
	})
}

func TestCluster_CreateProperties_CollectionLabels(t *testing.T) {
	const (
		knownCollectionID   int64 = 778899
		unknownCollectionID int64 = 112233
	)
	lookup := func(collectionID int64) (CollectionLabels, bool) {
		if collectionID != knownCollectionID {
			return CollectionLabels{}, false
		}
		return CollectionLabels{CollectionName: "docs", DatabaseID: 7, DatabaseName: "analytics"}, true
	}

	// Every task type that names a collection, so a new one that skips the
	// names fails here.
	creates := []struct {
		name   string
		create func(c Cluster, collectionID int64) error
	}{
		{"CreateCompaction", func(c Cluster, collectionID int64) error {
			return c.CreateCompaction(1, &datapb.CompactionPlan{PlanID: 1, SlotUsage: 1}, collectionID, taskcommon.Resource{})
		}},
		{"CreatePreImport", func(c Cluster, collectionID int64) error {
			return c.CreatePreImport(1, &datapb.PreImportRequest{TaskID: 1, CollectionID: collectionID}, 1, taskcommon.Resource{})
		}},
		{"CreateImport", func(c Cluster, collectionID int64) error {
			return c.CreateImport(1, &datapb.ImportRequest{TaskID: 1, CollectionID: collectionID}, 1, taskcommon.Resource{})
		}},
		{"CreatePreImportV3", func(c Cluster, collectionID int64) error {
			return c.CreatePreImportV3(1, &datapb.PreImportRequest{TaskID: 1, CollectionID: collectionID}, 1, taskcommon.Resource{})
		}},
		{"CreateReshard", func(c Cluster, collectionID int64) error {
			return c.CreateReshard(1, &datapb.ReshardTaskRequest{}, collectionID, taskcommon.Resource{})
		}},
		{"CreateImportV3", func(c Cluster, collectionID int64) error {
			return c.CreateImportV3(1, &datapb.ImportTaskV3Request{}, collectionID, taskcommon.Resource{})
		}},
		{"CreateIndex", func(c Cluster, collectionID int64) error {
			return c.CreateIndex(1, &workerpb.CreateJobRequest{BuildID: 1, CollectionID: collectionID}, taskcommon.Resource{})
		}},
		{"CreateStats", func(c Cluster, collectionID int64) error {
			return c.CreateStats(1, &workerpb.CreateStatsRequest{TaskID: 1, CollectionID: collectionID, SubJobType: indexpb.StatsSubJob_Sort}, taskcommon.Resource{})
		}},
		{"CreateAnalyze", func(c Cluster, collectionID int64) error {
			return c.CreateAnalyze(1, &workerpb.AnalyzeRequest{TaskID: 1, CollectionID: collectionID}, taskcommon.Resource{})
		}},
		{"CreateRefreshExternalCollectionTask", func(c Cluster, collectionID int64) error {
			return c.CreateRefreshExternalCollectionTask(1, &datapb.RefreshExternalCollectionTaskRequest{TaskID: 1, CollectionID: collectionID}, taskcommon.Resource{})
		}},
		{"CreateCopySegment", func(c Cluster, collectionID int64) error {
			return c.CreateCopySegment(1, &datapb.CopySegmentRequest{TaskID: 1}, collectionID, false, taskcommon.Resource{})
		}},
	}

	// sent dispatches one task and returns the properties the worker received.
	sent := func(t *testing.T, cluster func(NodeManager) Cluster, create func(Cluster, int64) error, collectionID int64) taskcommon.Properties {
		mockNodeManager := NewMockNodeManager(t)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		var props taskcommon.Properties
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *workerpb.CreateTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
				props = taskcommon.NewProperties(req.GetProperties())
				return merr.Success(), nil
			})
		require.NoError(t, create(cluster(mockNodeManager), collectionID))
		return props
	}
	withLookup := func(nm NodeManager) Cluster { return NewCluster(nm, WithCollectionLabels(lookup)) }

	for _, tc := range creates {
		t.Run(tc.name+"/known collection carries its names", func(t *testing.T) {
			props := sent(t, withLookup, tc.create, knownCollectionID)
			collectionID, err := props.GetCollectionID()
			assert.NoError(t, err)
			assert.Equal(t, knownCollectionID, collectionID)
			assert.Equal(t, "docs", props.GetCollectionName())
			assert.Equal(t, int64(7), props.GetDatabaseID())
			assert.Equal(t, "analytics", props.GetDatabaseName())
		})
	}

	assertNoNames := func(t *testing.T, props taskcommon.Properties, collectionID int64) {
		got, err := props.GetCollectionID()
		assert.NoError(t, err)
		assert.Equal(t, collectionID, got)
		assert.NotContains(t, props, taskcommon.CollectionNameKey)
		assert.NotContains(t, props, taskcommon.DatabaseIDKey)
		assert.NotContains(t, props, taskcommon.DatabaseNameKey)
	}

	t.Run("unknown collection keeps only its ID", func(t *testing.T) {
		assertNoNames(t, sent(t, withLookup, creates[0].create, unknownCollectionID), unknownCollectionID)
	})

	t.Run("cluster without a lookup keeps only the ID", func(t *testing.T) {
		withoutLookup := func(nm NodeManager) Cluster { return NewCluster(nm) }
		assertNoNames(t, sent(t, withoutLookup, creates[0].create, knownCollectionID), knownCollectionID)
	})
}

func TestCluster_QueryProperties(t *testing.T) {
	mockNodeManager := NewMockNodeManager(t)
	cluster := NewCluster(mockNodeManager)
	mockClient := mocks.NewMockDataNodeClient(t)
	mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

	// Set up common mock response
	expectedResponse := &workerpb.QueryTaskResponse{
		Status: merr.Success(),
		Properties: map[string]string{
			taskcommon.StateKey: taskcommon.Init.String(),
		},
	}
	mockClient.EXPECT().QueryTask(mock.Anything, mock.MatchedBy(func(req *workerpb.QueryTaskRequest) bool {
		props := taskcommon.NewProperties(req.GetProperties())
		clusterID, err := props.GetClusterID()
		assert.NoError(t, err)
		taskID, err := props.GetTaskID()
		assert.NoError(t, err)
		taskType, err := props.GetTaskType()
		assert.NoError(t, err)

		// Verify basic properties
		assert.Equal(t, paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), clusterID)
		assert.NotEqual(t, int64(0), taskID)

		// Verify specific properties based on task type
		switch taskType {
		case taskcommon.Compaction:
			assert.Equal(t, taskcommon.Compaction, taskType)
		case taskcommon.PreImport:
			assert.Equal(t, taskcommon.PreImport, taskType)
		case taskcommon.Import:
			assert.Equal(t, taskcommon.Import, taskType)
		case taskcommon.Index:
			assert.Equal(t, taskcommon.Index, taskType)
		case taskcommon.Stats:
			assert.Equal(t, taskcommon.Stats, taskType)
		case taskcommon.Analyze:
			assert.Equal(t, taskcommon.Analyze, taskType)
		default:
			t.Errorf("unexpected task type: %v", taskType)
		}

		return true
	})).Return(expectedResponse, nil)

	t.Run("QueryCompaction", func(t *testing.T) {
		req := &datapb.CompactionStateRequest{
			PlanID: 1,
		}
		_, err := cluster.QueryCompaction(1, req)
		assert.NoError(t, err)
	})

	t.Run("QueryPreImport", func(t *testing.T) {
		req := &datapb.QueryPreImportRequest{
			TaskID: 1,
		}
		_, err := cluster.QueryPreImport(1, req)
		assert.NoError(t, err)
	})

	t.Run("QueryImport", func(t *testing.T) {
		req := &datapb.QueryImportRequest{
			TaskID: 1,
		}
		_, err := cluster.QueryImport(1, req)
		assert.NoError(t, err)
	})

	t.Run("QueryIndex", func(t *testing.T) {
		req := &workerpb.QueryJobsRequest{
			TaskIDs: []int64{1},
		}
		_, err := cluster.QueryIndex(1, req)
		assert.NoError(t, err)
	})

	t.Run("QueryStats", func(t *testing.T) {
		req := &workerpb.QueryJobsRequest{
			TaskIDs: []int64{1},
		}
		_, err := cluster.QueryStats(1, req)
		assert.NoError(t, err)
	})

	t.Run("QueryAnalyze", func(t *testing.T) {
		req := &workerpb.QueryJobsRequest{
			TaskIDs: []int64{1},
		}
		_, err := cluster.QueryAnalyze(1, req)
		assert.NoError(t, err)
	})
}

func TestCluster_DropProperties(t *testing.T) {
	mockNodeManager := NewMockNodeManager(t)
	cluster := NewCluster(mockNodeManager)
	mockClient := mocks.NewMockDataNodeClient(t)
	mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

	// Set up common mock response
	successResponse := merr.Success()
	mockClient.EXPECT().DropTask(mock.Anything, mock.MatchedBy(func(req *workerpb.DropTaskRequest) bool {
		props := taskcommon.NewProperties(req.GetProperties())
		clusterID, err := props.GetClusterID()
		assert.NoError(t, err)
		taskID, err := props.GetTaskID()
		assert.NoError(t, err)
		taskType, err := props.GetTaskType()
		assert.NoError(t, err)

		// Verify basic properties
		assert.Equal(t, paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), clusterID)
		assert.NotEqual(t, int64(-1), taskID)

		// Verify specific properties based on task type
		switch taskType {
		case taskcommon.Compaction:
			assert.Equal(t, taskcommon.Compaction, taskType)
		case taskcommon.Import:
			assert.Equal(t, taskcommon.Import, taskType)
		case taskcommon.Index:
			assert.Equal(t, taskcommon.Index, taskType)
		case taskcommon.Stats:
			assert.Equal(t, taskcommon.Stats, taskType)
		case taskcommon.Analyze:
			assert.Equal(t, taskcommon.Analyze, taskType)
		default:
			t.Errorf("unexpected task type: %v", taskType)
		}

		return true
	})).Return(successResponse, nil)

	t.Run("DropCompaction", func(t *testing.T) {
		err := cluster.DropCompaction(1, 1)
		assert.NoError(t, err)
	})

	t.Run("DropImport", func(t *testing.T) {
		err := cluster.DropImport(1, 1)
		assert.NoError(t, err)
	})

	t.Run("DropIndex", func(t *testing.T) {
		err := cluster.DropIndex(1, 1)
		assert.NoError(t, err)
	})

	t.Run("DropStats", func(t *testing.T) {
		err := cluster.DropStats(1, 1)
		assert.NoError(t, err)
	})

	t.Run("DropAnalyze", func(t *testing.T) {
		err := cluster.DropAnalyze(1, 1)
		assert.NoError(t, err)
	})
}

func TestCluster_CopySegment(t *testing.T) {
	t.Run("create copy segment", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.MatchedBy(func(req *workerpb.CreateTaskRequest) bool {
			return req.GetProperties()[taskcommon.TypeKey] == taskcommon.CopySegment
		})).Return(merr.Success(), nil)

		// Test
		req := &datapb.CopySegmentRequest{
			TaskID:   123,
			TaskSlot: 1,
		}
		err := cluster.CreateCopySegment(1, req, 100, false, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("create external copy segment", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.MatchedBy(func(req *workerpb.CreateTaskRequest) bool {
			return req.GetProperties()[taskcommon.TypeKey] == taskcommon.ExternalCopySegment
		})).Return(merr.Success(), nil)

		req := &datapb.CopySegmentRequest{
			TaskID:   123,
			TaskSlot: 1,
		}
		err := cluster.CreateCopySegment(1, req, 100, true, taskcommon.Resource{})
		assert.NoError(t, err)
	})

	t.Run("create copy segment - get client error", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client error
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(nil, errors.New("failed to get client"))

		// Test
		req := &datapb.CopySegmentRequest{
			TaskID:   123,
			TaskSlot: 1,
		}
		err := cluster.CreateCopySegment(1, req, 100, false, taskcommon.Resource{})
		assert.Error(t, err)
	})

	t.Run("query copy segment - finished state", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response with Finished state
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Finished)
		expectedResult := &datapb.QueryCopySegmentResponse{
			State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			Reason: "",
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		req := &datapb.QueryCopySegmentRequest{
			TaskID: 123,
		}
		result, err := cluster.QueryCopySegment(1, req)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, result.State)
	})

	t.Run("query copy segment - in progress state", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response with InProgress state
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.InProgress)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    nil, // No payload for in-progress state
			Properties: properties,
		}, nil)

		// Test
		req := &datapb.QueryCopySegmentRequest{
			TaskID: 123,
		}
		result, err := cluster.QueryCopySegment(1, req)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, result.State)
	})

	t.Run("query copy segment - failed state", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response with Failed state
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Failed)
		expectedResult := &datapb.QueryCopySegmentResponse{
			State:  datapb.CopySegmentTaskState_CopySegmentTaskFailed,
			Reason: "copy failed",
		}
		payload, _ := proto.Marshal(expectedResult)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		// Test
		req := &datapb.QueryCopySegmentRequest{
			TaskID: 123,
		}
		result, err := cluster.QueryCopySegment(1, req)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, result.State)
		assert.Equal(t, "copy failed", result.Reason)
	})

	t.Run("query copy segment - init state", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)

		// Mock response with Init state
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Init)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    nil,
			Properties: properties,
		}, nil)

		// Test
		req := &datapb.QueryCopySegmentRequest{
			TaskID: 123,
		}
		result, err := cluster.QueryCopySegment(1, req)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskPending, result.State)
	})

	t.Run("query copy segment - get client error", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client error
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(nil, errors.New("failed to get client"))

		// Test
		req := &datapb.QueryCopySegmentRequest{
			TaskID: 123,
		}
		result, err := cluster.QueryCopySegment(1, req)
		assert.Error(t, err)
		assert.Nil(t, result)
	})

	t.Run("drop copy segment", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(merr.Success(), nil)

		// Test
		err := cluster.DropCopySegment(1, 123)
		assert.NoError(t, err)
	})

	t.Run("drop copy segment - get client error", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)

		// Mock client error
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(nil, errors.New("failed to get client"))

		// Test
		err := cluster.DropCopySegment(1, 123)
		assert.Error(t, err)
	})
}

func TestClusterCopySegmentSharedIndexCompatibility(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint(shared), func(t *testing.T) {
			manager := NewMockNodeManager(t)
			cluster := NewCluster(manager)
			client := mocks.NewMockDataNodeClient(t)
			manager.EXPECT().GetClient(int64(1)).Return(client, nil)
			client.EXPECT().QuerySlot(mock.Anything, mock.Anything).Return(&datapb.QuerySlotResponse{Status: merr.Success(), CopySegmentSharedIndexes: shared}, nil)
			definitions := []*datapb.CopySegmentTargetIndex{{IndexId: 100, IndexName: "idx", Properties: map[string]string{"M": "16"}}}
			req := &datapb.CopySegmentRequest{TaskID: 123, Targets: []*datapb.CopySegmentTarget{{SegmentId: 1}, {SegmentId: 2}}, TargetIndexes: definitions}
			client.EXPECT().CreateTask(mock.Anything, mock.Anything).Run(func(_ context.Context, wire *workerpb.CreateTaskRequest, _ ...grpc.CallOption) {
				decoded := &datapb.CopySegmentRequest{}
				require.NoError(t, proto.Unmarshal(wire.GetPayload(), decoded))
				if shared {
					require.True(t, proto.Equal(req, decoded))
					require.Empty(t, decoded.GetTargets()[0].GetTargetIndexes())
				} else {
					require.Empty(t, decoded.GetTargetIndexes())
					for _, target := range decoded.GetTargets() {
						require.True(t, proto.Equal(definitions[0], target.GetTargetIndexes()[0]))
					}
				}
			}).Return(merr.Success(), nil)
			require.NoError(t, cluster.CreateCopySegment(1, req, 300, false, taskcommon.Resource{}))
			require.Empty(t, req.GetTargets()[0].GetTargetIndexes(), "legacy expansion must not mutate the shared request")
		})
	}
}

func TestCopySegmentSharedDefinitionsPayloadSize(t *testing.T) {
	definitions := make([]*datapb.CopySegmentTargetIndex, 27)
	for i := range definitions {
		definitions[i] = &datapb.CopySegmentTargetIndex{IndexId: int64(i + 1), IndexName: fmt.Sprint(i), Properties: map[string]string{"params": strings.Repeat("x", 100*1024-128)}}
	}
	req := &datapb.CopySegmentRequest{TargetIndexes: definitions}
	legacy := &datapb.CopySegmentRequest{}
	for i := range 100 {
		req.Targets = append(req.Targets, &datapb.CopySegmentTarget{SegmentId: int64(i + 1)})
		legacy.Targets = append(legacy.Targets, &datapb.CopySegmentTarget{SegmentId: int64(i + 1), TargetIndexes: definitions})
	}
	sharedSize, legacySize := proto.Size(req), proto.Size(legacy)
	require.Less(t, sharedSize, 3*1024*1024)
	require.Greater(t, legacySize, paramtable.DefaultClientMaxSendSize)
	wire, err := proto.Marshal(req)
	require.NoError(t, err)
	require.Len(t, wire, sharedSize)
	t.Logf("100 segments, 27 definitions: shared=%d bytes, legacy=%d bytes", sharedSize, legacySize)
}

func TestQuerySlotResourceWireTags(t *testing.T) {
	descriptor := (&datapb.QuerySlotResponse{}).ProtoReflect().Descriptor()
	require.True(t, descriptor.ReservedRanges().Has(5))
	for name, number := range map[protoreflect.Name]protoreflect.FieldNumber{
		"copy_segment_shared_indexes": 4, "total_cpu": 6, "available_cpu": 7,
		"total_memory": 8, "available_memory": 9, "idle": 10,
	} {
		field := descriptor.Fields().ByName(name)
		require.NotNil(t, field, name)
		require.Equal(t, number, field.Number(), name)
	}
}

func TestCluster_PKIndexCompaction(t *testing.T) {
	clusterID := paramtable.Get().CommonCfg.ClusterPrefix.GetValue()

	t.Run("create", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(int64(1)).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.MatchedBy(func(req *workerpb.CreateTaskRequest) bool {
			props := taskcommon.NewProperties(req.GetProperties())
			taskID, err := props.GetTaskID()
			if err != nil {
				return false
			}
			slot, err := props.GetTaskSlot()
			if err != nil {
				return false
			}
			return req.GetProperties()[taskcommon.ClusterIDKey] == clusterID &&
				taskID == 77 && slot == 4 &&
				req.GetProperties()[taskcommon.TypeKey] == taskcommon.PKIndexCompaction
		})).Return(merr.Success(), nil)

		err := cluster.CreatePKIndexCompaction(1, &pkindexpb.CompactionRequest{TaskId: 77}, 4, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
		assert.NoError(t, err)
	})

	t.Run("create rpc failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))

		err := cluster.CreatePKIndexCompaction(1, &pkindexpb.CompactionRequest{TaskId: 77}, 4, taskcommon.Resource{CPU: 3, Memory: 99 << 20})
		assert.Error(t, err)
	})

	t.Run("query", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(int64(1)).Return(mockClient, nil)

		expected := &pkindexpb.CompactionResult{EntriesProcessed: 1234}
		payload, err := proto.Marshal(expected)
		assert.NoError(t, err)
		properties := taskcommon.NewProperties(nil)
		properties.AppendTaskState(taskcommon.Failed)
		properties.AppendReason("disk full")
		mockClient.EXPECT().QueryTask(mock.Anything, mock.MatchedBy(func(req *workerpb.QueryTaskRequest) bool {
			props := taskcommon.NewProperties(req.GetProperties())
			taskID, err := props.GetTaskID()
			return err == nil && taskID == 77 &&
				req.GetProperties()[taskcommon.ClusterIDKey] == clusterID &&
				req.GetProperties()[taskcommon.TypeKey] == taskcommon.PKIndexCompaction
		})).Return(&workerpb.QueryTaskResponse{
			Status:     merr.Success(),
			Payload:    payload,
			Properties: properties,
		}, nil)

		result, state, reason, err := cluster.QueryPKIndexCompaction(1, 77)
		assert.NoError(t, err)
		assert.Equal(t, taskcommon.Failed, state)
		assert.Equal(t, "disk full", reason)
		assert.Equal(t, int64(1234), result.GetEntriesProcessed())
	})

	t.Run("query without payload", func(t *testing.T) {
		query := func(state taskcommon.State, withState bool) (*pkindexpb.CompactionResult, taskcommon.State, error) {
			mockNodeManager := NewMockNodeManager(t)
			cluster := NewCluster(mockNodeManager)
			mockClient := mocks.NewMockDataNodeClient(t)
			mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
			properties := taskcommon.NewProperties(nil)
			if withState {
				properties.AppendTaskState(state)
			}
			mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(&workerpb.QueryTaskResponse{
				Status:     merr.Success(),
				Properties: properties,
			}, nil)
			result, got, _, err := cluster.QueryPKIndexCompaction(1, 77)
			return result, got, err
		}

		for _, state := range []taskcommon.State{taskcommon.Finished, taskcommon.Failed} {
			result, got, err := query(state, true)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "state without payload")
			assert.Nil(t, result)
			assert.Equal(t, taskcommon.None, got)
		}

		result, got, err := query(taskcommon.InProgress, true)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, taskcommon.InProgress, got)

		result, _, err = query(taskcommon.None, false)
		assert.Error(t, err)
		assert.Nil(t, result)
	})

	t.Run("query rpc failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().QueryTask(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))

		result, state, _, err := cluster.QueryPKIndexCompaction(1, 77)
		assert.Error(t, err)
		assert.Nil(t, result)
		assert.Equal(t, taskcommon.None, state)
	})

	t.Run("drop", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(int64(1)).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.MatchedBy(func(req *workerpb.DropTaskRequest) bool {
			props := taskcommon.NewProperties(req.GetProperties())
			taskID, err := props.GetTaskID()
			return err == nil && taskID == 77 &&
				req.GetProperties()[taskcommon.ClusterIDKey] == clusterID &&
				req.GetProperties()[taskcommon.TypeKey] == taskcommon.PKIndexCompaction
		})).Return(merr.Success(), nil)

		assert.NoError(t, cluster.DropPKIndexCompaction(1, 77))
	})

	t.Run("drop rpc failed", func(t *testing.T) {
		mockNodeManager := NewMockNodeManager(t)
		cluster := NewCluster(mockNodeManager)
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
		mockClient.EXPECT().DropTask(mock.Anything, mock.Anything).Return(nil, errors.New("mock err"))

		assert.Error(t, cluster.DropPKIndexCompaction(1, 77))
	})
}

func TestClusterDispatchSegmentRootedIndexes(t *testing.T) {
	const version = indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED
	manager := NewMockNodeManager(t)
	cluster := NewCluster(manager)
	client := mocks.NewMockDataNodeClient(t)
	manager.EXPECT().GetClient(int64(1)).Return(client, nil)

	build := &workerpb.CreateJobRequest{BuildID: 123, IndexStorePathVersion: version}
	client.EXPECT().CreateTask(mock.Anything, mock.Anything).Run(func(_ context.Context, wire *workerpb.CreateTaskRequest, _ ...grpc.CallOption) {
		decoded := &workerpb.CreateJobRequest{}
		require.NoError(t, proto.Unmarshal(wire.GetPayload(), decoded))
		require.True(t, proto.Equal(build, decoded))
	}).Return(merr.Success(), nil).Once()
	require.NoError(t, cluster.CreateIndex(1, build, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))

	restore := &datapb.CopySegmentRequest{
		TaskID:  124,
		Targets: []*datapb.CopySegmentTarget{{SegmentId: 1, IndexStorePathVersion: version.Enum()}},
	}
	client.EXPECT().CreateTask(mock.Anything, mock.Anything).Run(func(_ context.Context, wire *workerpb.CreateTaskRequest, _ ...grpc.CallOption) {
		decoded := &datapb.CopySegmentRequest{}
		require.NoError(t, proto.Unmarshal(wire.GetPayload(), decoded))
		require.True(t, proto.Equal(restore, decoded))
	}).Return(merr.Success(), nil).Once()
	require.NoError(t, cluster.CreateCopySegment(1, restore, 300, false, taskcommon.Resource{CPU: 1, Memory: 64 << 20}))
}

// captureCreateTaskProperties dispatches one Create* call against a mock client
// and returns the properties the worker would receive.
func captureCreateTaskProperties(t *testing.T, call func(Cluster) error) taskcommon.Properties {
	var sent taskcommon.Properties
	mockNodeManager := NewMockNodeManager(t)
	mockClient := mocks.NewMockDataNodeClient(t)
	mockNodeManager.EXPECT().GetClient(mock.Anything).Return(mockClient, nil)
	mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *workerpb.CreateTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
			sent = taskcommon.NewProperties(req.GetProperties())
			return merr.Success(), nil
		})
	assert.NoError(t, call(NewCluster(mockNodeManager)))
	return sent
}

// TestCluster_TaskResourcePropagation proves every Create* dispatch puts the
// resource it was handed into the CreateTask properties beside task_slot. The
// payload protos carry no resource fields, so this is the only channel.
func TestCluster_TaskResourcePropagation(t *testing.T) {
	cases := []struct {
		name     string
		resource taskcommon.Resource
		call     func(Cluster, taskcommon.Resource) error
	}{
		{"CreatePKIndexCompaction", taskcommon.Resource{CPU: 3, Memory: 99 << 20}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreatePKIndexCompaction(1, &pkindexpb.CompactionRequest{TaskId: 1, CollectionId: 100}, 4, r)
		}},
		{"CreateCompaction", taskcommon.Resource{CPU: 2, Memory: 1 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreateCompaction(1, &datapb.CompactionPlan{PlanID: 1, SlotUsage: 1}, 100, r)
		}},
		{"CreatePreImport", taskcommon.Resource{CPU: 3, Memory: 2 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreatePreImport(1, &datapb.PreImportRequest{TaskID: 1}, 1, r)
		}},
		{"CreateImport", taskcommon.Resource{CPU: 4, Memory: 3 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreateImport(1, &datapb.ImportRequest{TaskID: 1}, 1, r)
		}},
		{"CreateIndex", taskcommon.Resource{CPU: 5, Memory: 4 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreateIndex(1, &workerpb.CreateJobRequest{BuildID: 1, TaskSlot: 1, IndexVersion: 1}, r)
		}},
		{"CreateStats", taskcommon.Resource{CPU: 6, Memory: 5 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreateStats(1, &workerpb.CreateStatsRequest{
				TaskID: 1, TaskSlot: 1, TaskVersion: 1, SubJobType: indexpb.StatsSubJob_Sort,
			}, r)
		}},
		{"CreateAnalyze", taskcommon.Resource{CPU: 7, Memory: 6 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreateAnalyze(1, &workerpb.AnalyzeRequest{TaskID: 1, TaskSlot: 1, Version: 1}, r)
		}},
		{"CreateCopySegment", taskcommon.Resource{CPU: 8, Memory: 7 << 30}, func(c Cluster, r taskcommon.Resource) error {
			return c.CreateCopySegment(1, &datapb.CopySegmentRequest{TaskID: 1, TaskSlot: 1}, 100, false, r)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			props := captureCreateTaskProperties(t, func(c Cluster) error { return tc.call(c, tc.resource) })
			assert.Equal(t, strconv.FormatInt(tc.resource.CPU, 10), props[taskcommon.CPUKey])
			assert.Equal(t, strconv.FormatInt(tc.resource.Memory, 10), props[taskcommon.MemoryKey])

			// And the worker reads back exactly what was placed.
			got, err := props.GetTaskResource()
			assert.NoError(t, err)
			assert.Equal(t, tc.resource, got)
		})
	}
}

// TestCluster_ZeroTaskResourceIsExplicit pins that a zero estimate is still
// written, so a worker talking to a current coordinator never has to tell
// "priced at zero" apart from "key absent".
func TestCluster_ZeroTaskResourceIsExplicit(t *testing.T) {
	props := captureCreateTaskProperties(t, func(c Cluster) error {
		return c.CreateCompaction(1, &datapb.CompactionPlan{PlanID: 1}, 100, taskcommon.Resource{})
	})
	assert.Equal(t, "0", props[taskcommon.CPUKey])
	assert.Equal(t, "0", props[taskcommon.MemoryKey])
}

// TestCluster_RefreshExternalCollectionCarriesResource pins that the refresh
// task ships its estimate like every other task, so the DataNode books it.
func TestCluster_RefreshExternalCollectionCarriesResource(t *testing.T) {
	props := captureCreateTaskProperties(t, func(c Cluster) error {
		return c.CreateRefreshExternalCollectionTask(1, &datapb.RefreshExternalCollectionTaskRequest{
			TaskID: 1, CollectionID: 100,
		}, taskcommon.Resource{CPU: 1, Memory: 1 << 30})
	})
	assert.Equal(t, "1", props[taskcommon.CPUKey])
	assert.Equal(t, fmt.Sprint(int64(1)<<30), props[taskcommon.MemoryKey])
}

func TestCluster_SnapshotExportCopy(t *testing.T) {
	c := &cluster{}
	req := &datapb.SnapshotExportCopyRequest{TaskId: 17}
	defer mockey.Mock((*cluster).createTask).To(func(_ *cluster, nodeID int64, payload proto.Message, p taskcommon.Properties) error {
		assert.Equal(t, int64(5), nodeID)
		assert.Same(t, req, payload)
		typ, err := p.GetTaskType()
		require.NoError(t, err)
		assert.Equal(t, taskcommon.SnapshotExportCopy, typ)
		slots, err := p.GetTaskSlot()
		require.NoError(t, err)
		assert.Equal(t, max(req.GetTaskSlot(), 1), slots)
		gotResource, err := p.GetTaskResource()
		require.NoError(t, err)
		assert.Equal(t, taskcommon.Resource{CPU: 2, Memory: 64 << 20}, gotResource)
		return nil
	}).Build().UnPatch()
	for _, slots := range []int64{0, 1, 8} {
		req.TaskSlot = slots
		require.NoError(t, c.CreateSnapshotExportCopy(5, req, taskcommon.Resource{CPU: 2, Memory: 64 << 20}))
	}
	defer mockey.Mock((*cluster).dropTask).To(func(_ *cluster, nodeID int64, p taskcommon.Properties) error {
		assert.Equal(t, snapshotExportProperties(17), p)
		assert.EqualValues(t, 5, nodeID)
		return nil
	}).Build().UnPatch()
	require.NoError(t, c.DropSnapshotExportCopy(5, 17))
	wire := func(state datapb.ImportTaskStateV2, status *commonpb.Status) []byte {
		payload, err := proto.Marshal(&datapb.SnapshotExportCopyResponse{
			Status: status, TaskId: 17, State: state, Reason: "worker reason",
			CopiedFiles: 3, TotalFiles: 3, CopiedBytes: 42,
		})
		require.NoError(t, err)
		return payload
	}
	completed := wire(datapb.ImportTaskStateV2_Completed, merr.Success())
	for _, tc := range []struct {
		name     string
		state    string
		payload  []byte
		queryErr error
		wantErr  bool
	}{
		{"none", taskcommon.None.String(), nil, nil, false},
		{"queued ignores payload", taskcommon.Init.String(), []byte{0xff}, nil, false},
		{"retry", taskcommon.Retry.String(), nil, nil, false},
		{"running without payload", taskcommon.InProgress.String(), nil, nil, false},
		{"running empty payload", taskcommon.InProgress.String(), []byte{}, nil, false},
		{"progress", taskcommon.InProgress.String(), wire(datapb.ImportTaskStateV2_InProgress, merr.Success()), nil, false},
		{"completed", taskcommon.Finished.String(), completed, nil, false},
		{"failed without payload", taskcommon.Failed.String(), nil, nil, false},
		{"failed payload", taskcommon.Failed.String(), wire(datapb.ImportTaskStateV2_Failed, merr.Success()), nil, false},
		{"transport", taskcommon.Init.String(), nil, context.DeadlineExceeded, true},
		{"missing state", "", completed, nil, true},
		{"invalid state", "invalid", completed, nil, true},
		{"missing completion", taskcommon.Finished.String(), nil, nil, true},
		{"malformed", taskcommon.Finished.String(), []byte{0xff}, nil, true},
		{"worker missing", taskcommon.Finished.String(), wire(datapb.ImportTaskStateV2_Completed, merr.Status(merr.ErrImportSysFailed)), nil, true},
		{"running with completion", taskcommon.InProgress.String(), completed, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			properties := taskcommon.NewProperties(nil)
			properties.AppendReason("manager reason")
			if tc.state != "" {
				properties[taskcommon.StateKey] = tc.state
			}
			defer mockey.Mock((*cluster).queryTask).Return(&workerpb.QueryTaskResponse{
				Status: merr.Success(), Properties: properties, Payload: tc.payload,
			}, tc.queryErr).Build().UnPatch()
			response, err := c.QuerySnapshotExportCopy(5, 17)
			if tc.wantErr {
				require.Error(t, err)
				if tc.queryErr != nil {
					require.ErrorIs(t, err, tc.queryErr)
				}
				if tc.name == "worker missing" {
					require.ErrorIs(t, err, merr.ErrImportSysFailed)
				}
				return
			}
			require.NoError(t, err)
			state, err := properties.GetTaskState()
			require.NoError(t, err)
			assert.Equal(t, int64(17), response.GetTaskId())
			assert.NoError(t, merr.Error(response.GetStatus()))
			if tc.name == "progress" || tc.name == "completed" || tc.name == "failed payload" || tc.name == "running with completion" {
				want := &datapb.SnapshotExportCopyResponse{}
				require.NoError(t, proto.Unmarshal(tc.payload, want))
				assert.Equal(t, want.GetState(), response.GetState())
				assert.EqualValues(t, 42, response.GetCopiedBytes())
				assert.EqualValues(t, 3, response.GetCopiedFiles())
				assert.EqualValues(t, 3, response.GetTotalFiles())
				assert.Equal(t, "worker reason", response.GetReason())
			} else {
				assert.Equal(t, taskcommon.ToImportState(state), response.GetState())
				assert.Zero(t, response.GetCopiedFiles())
				assert.Equal(t, "manager reason", response.GetReason())
			}
		})
	}
}

func TestCopyAttemptTransport(t *testing.T) {
	mockey.PatchConvey("generic task RPCs carry the copy attempt, including a payload-free query", t, func() {
		cli := &cluster{}
		verify := func(node int64, properties taskcommon.Properties) {
			require.EqualValues(t, 42, node)
			id, err := properties.GetTaskID()
			require.NoError(t, err)
			require.EqualValues(t, 101, id)
			require.EqualValues(t, 7, properties.GetTaskVersion())
		}
		mockey.Mock((*cluster).queryTask).To(func(_ *cluster, node int64, p taskcommon.Properties) (*workerpb.QueryTaskResponse, error) {
			verify(node, p)
			p.AppendTaskState(taskcommon.InProgress)
			return &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: p}, nil
		}).Build()
		drop := mockey.Mock((*cluster).dropTask).To(func(_ *cluster, node int64, p taskcommon.Properties) error {
			verify(node, p)
			return merr.ErrServiceUnavailable
		}).Build()
		response, err := cli.QueryCopySegment(42, &datapb.QueryCopySegmentRequest{TaskID: 101, TaskVersion: 7})
		require.NoError(t, err)
		require.EqualValues(t, 7, response.GetTaskVersion())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskInProgress, response.GetState())
		require.ErrorIs(t, cli.DropCopySegmentAttempt(42, &datapb.DropCopySegmentRequest{TaskID: 101, TaskVersion: 7}), merr.ErrServiceUnavailable)
		require.Equal(t, 1, drop.Times())
	})
}

func TestCopyAttemptQueryPayload(t *testing.T) {
	mockey.PatchConvey("typed results preserve the worker version and never invent a failure on a malformed reply", t, func() {
		cli := &cluster{}
		req := &datapb.QueryCopySegmentRequest{TaskID: 101, TaskVersion: 7}
		props := taskcommon.NewProperties(nil)
		props.AppendTaskVersion(6)
		response := &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: props}
		query := mockey.Mock((*cluster).queryTask).Return(response, nil).Build()
		_, err := cli.QueryCopySegment(42, req)
		require.Error(t, err)
		props.AppendTaskState(taskcommon.Init)
		result, err := cli.QueryCopySegment(42, req)
		require.NoError(t, err)
		require.EqualValues(t, 6, result.GetTaskVersion())
		props.AppendTaskState(taskcommon.InProgress)
		response.Payload = []byte{0xff}
		_, err = cli.QueryCopySegment(42, req)
		require.Error(t, err)
		payload := &datapb.QueryCopySegmentResponse{TaskVersion: 5, State: datapb.CopySegmentTaskState_CopySegmentTaskInProgress}
		response.Payload, err = proto.Marshal(payload)
		require.NoError(t, err)
		_, err = cli.QueryCopySegment(42, req)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		props.AppendTaskVersion(5)
		result, err = cli.QueryCopySegment(42, req)
		require.NoError(t, err)
		require.True(t, proto.Equal(payload, result))
		payload.TaskVersion = 0
		response.Payload, err = proto.Marshal(payload)
		require.NoError(t, err)
		result, err = cli.QueryCopySegment(42, req)
		require.NoError(t, err)
		require.EqualValues(t, 5, result.GetTaskVersion())
		payload.TaskVersion = 5
		props.AppendTaskState(taskcommon.Failed)
		payload.State = datapb.CopySegmentTaskState_CopySegmentTaskFailed
		payload.FailureStatus = merr.Status(merr.ErrDataIntegrity)
		response.Payload, err = proto.Marshal(payload)
		require.NoError(t, err)
		result, err = cli.QueryCopySegment(42, req)
		require.NoError(t, err)
		require.EqualValues(t, 5, result.GetTaskVersion())
		require.ErrorIs(t, merr.Error(result.GetFailureStatus()), merr.ErrDataIntegrity)
		response.Payload = nil
		props.AppendReason("legacy copy failure")
		result, err = cli.QueryCopySegment(42, req)
		require.NoError(t, err)
		require.Nil(t, result.GetFailureStatus())
		require.Equal(t, "legacy copy failure", result.GetReason())
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, result.GetState())
		props.AppendTaskState(taskcommon.Finished)
		_, err = cli.QueryCopySegment(42, req)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		query.Return(nil, merr.ErrNodeNotFound)
		_, err = cli.QueryCopySegment(42, req)
		require.ErrorIs(t, err, merr.ErrNodeNotFound)
	})
}

func TestCluster_PKUniqueTasks(t *testing.T) {
	t.Run("Create sets Hummer properties and rejects non-positive slot", func(t *testing.T) {
		mockClient := mocks.NewMockDataNodeClient(t)
		mockNodeManager := NewMockNodeManager(t)
		mockNodeManager.EXPECT().GetClient(int64(7)).Return(mockClient, nil).Maybe()

		c := NewCluster(mockNodeManager, WithCollectionLabels(func(collectionID int64) (CollectionLabels, bool) {
			if collectionID == 42 {
				return CollectionLabels{CollectionName: "coll_pk", DatabaseID: 9, DatabaseName: "db_pk"}, true
			}
			return CollectionLabels{}, false
		}))

		// Non-positive slot must be rejected before RPC.
		err := c.CreatePKScanSort(7, &pkindexpb.PKScanSortRequest{TaskId: 10, CollectionId: 42, RunId: 1}, 0, taskcommon.Resource{CPU: 2, Memory: 1 << 30})
		assert.ErrorIs(t, err, merr.ErrServiceInternal)

		var gotProps []taskcommon.Properties
		mockClient.EXPECT().CreateTask(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, req *workerpb.CreateTaskRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
				require.NotEmpty(t, req.GetPayload())
				gotProps = append(gotProps, taskcommon.NewProperties(req.GetProperties()))
				return merr.Success(), nil
			}).Times(3)

		res := taskcommon.Resource{CPU: 2, Memory: 256 << 20}
		require.NoError(t, c.CreatePKScanSort(7, &pkindexpb.PKScanSortRequest{TaskId: 101, CollectionId: 42, RunId: 2}, 8, res))
		require.NoError(t, c.CreatePKPlanSplit(7, &pkindexpb.PKPlanSplitRequest{TaskId: 102, CollectionId: 42}, 3, 1, res))
		require.NoError(t, c.CreatePKRangeMerge(7, &pkindexpb.PKRangeMergeRequest{TaskId: 103, CollectionId: 42, RunId: 4}, 8, res))

		require.Len(t, gotProps, 3)
		wantTypes := []taskcommon.Type{taskcommon.PKScanSort, taskcommon.PKPlanSplit, taskcommon.PKRangeMerge}
		wantIDs := []int64{101, 102, 103}
		wantRuns := []int64{2, 3, 4}
		wantSlots := []int64{8, 1, 8}
		for i, p := range gotProps {
			tt, err := p.GetTaskType()
			require.NoError(t, err)
			assert.Equal(t, wantTypes[i], tt)
			id, err := p.GetTaskID()
			require.NoError(t, err)
			assert.Equal(t, wantIDs[i], id)
			assert.Equal(t, wantRuns[i], p.GetTaskVersion())
			slot, err := p.GetTaskSlot()
			require.NoError(t, err)
			assert.Equal(t, wantSlots[i], slot)
			assert.Equal(t, "42", p[taskcommon.CollectionIDKey])
			assert.Equal(t, "coll_pk", p[taskcommon.CollectionNameKey])
			assert.Equal(t, "9", p[taskcommon.DatabaseIDKey])
			assert.Equal(t, "db_pk", p[taskcommon.DatabaseNameKey])
			gotRes, err := p.GetTaskResource()
			require.NoError(t, err)
			assert.Equal(t, res, gotRes)
		}
	})

	t.Run("Query normalizes Hummer missing task, empty Failed payload, Retry, and Finished", func(t *testing.T) {
		mockey.PatchConvey("QueryPKUniqueTask states", t, func() {
			cli := &cluster{}
			var nextResp *workerpb.QueryTaskResponse
			var nextErr error
			mockey.Mock((*cluster).queryTask).To(func(_ *cluster, _ int64, _ taskcommon.Properties) (*workerpb.QueryTaskResponse, error) {
				return nextResp, nextErr
			}).Build()

			// Hummer unknown task error -> taskcommon.None, nil error.
			nextResp = nil
			nextErr = merr.WrapErrServiceInternalMsg("task '501' not found, cluster=by-dev")
			res, state, reason, err := cli.QueryPKScanSort(7, 501)
			require.NoError(t, err)
			assert.Nil(t, res)
			assert.Equal(t, taskcommon.None, state)
			assert.Contains(t, reason, "not found")

			// Hummer deleted task error -> taskcommon.None, nil error.
			nextErr = merr.WrapErrServiceInternalMsg("task '502' deleted, cluster=by-dev")
			splitRes, state, reason, err := cli.QueryPKPlanSplit(7, 502)
			require.NoError(t, err)
			assert.Nil(t, splitRes)
			assert.Equal(t, taskcommon.None, state)
			assert.Contains(t, reason, "deleted")

			// Unrelated RPC error stays an error.
			nextErr = merr.ErrNodeNotFound
			_, _, _, err = cli.QueryPKRangeMerge(7, 503)
			assert.ErrorIs(t, err, merr.ErrNodeNotFound)

			// Retry state returns nil payload cleanly.
			nextErr = nil
			props := taskcommon.NewProperties(nil)
			props.AppendTaskState(taskcommon.Retry)
			props.AppendReason("worker restarted")
			nextResp = &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: props}
			res, state, reason, err = cli.QueryPKScanSort(7, 501)
			require.NoError(t, err)
			assert.Nil(t, res)
			assert.Equal(t, taskcommon.Retry, state)
			assert.Equal(t, "worker restarted", reason)

			// Failed with empty payload (Hummer restart after TaskStateFailed) -> (nil, Failed, reason, nil).
			props = taskcommon.NewProperties(nil)
			props.AppendTaskState(taskcommon.Failed)
			props.AppendReason("payload stripped by hummer")
			nextResp = &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: props}
			mergeRes, state, reason, err := cli.QueryPKRangeMerge(7, 503)
			require.NoError(t, err)
			assert.Nil(t, mergeRes)
			assert.Equal(t, taskcommon.Failed, state)
			assert.Equal(t, "payload stripped by hummer", reason)

			// Failed with typed payload (code 704, non-retriable).
			dupPayload, marshalErr := proto.Marshal(&pkindexpb.PKRangeMergeResult{
				Status:    merr.Status(merr.WrapErrDuplicatePrimaryKeyMsg("dup key 7")),
				Retriable: false,
			})
			require.NoError(t, marshalErr)
			nextResp = &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: props, Payload: dupPayload}
			mergeRes, state, _, err = cli.QueryPKRangeMerge(7, 503)
			require.NoError(t, err)
			require.NotNil(t, mergeRes)
			assert.Equal(t, taskcommon.Failed, state)
			assert.Equal(t, merr.Code(merr.ErrDuplicatePrimaryKey), mergeRes.GetStatus().GetCode())
			assert.False(t, mergeRes.GetRetriable())

			// Finished without payload must error.
			props = taskcommon.NewProperties(nil)
			props.AppendTaskState(taskcommon.Finished)
			nextResp = &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: props}
			_, _, _, err = cli.QueryPKPlanSplit(7, 502)
			assert.ErrorIs(t, err, merr.ErrServiceInternal)

			// Finished with valid payload.
			splitPayload, marshalErr := proto.Marshal(&pkindexpb.PKPlanSplitResult{
				Status:            merr.Success(),
				SplitKeys:         [][]byte{[]byte("m")},
				EffectiveReducers: 2,
			})
			require.NoError(t, marshalErr)
			nextResp = &workerpb.QueryTaskResponse{Status: merr.Success(), Properties: props, Payload: splitPayload}
			splitRes, state, _, err = cli.QueryPKPlanSplit(7, 502)
			require.NoError(t, err)
			assert.Equal(t, taskcommon.Finished, state)
			assert.Equal(t, int32(2), splitRes.GetEffectiveReducers())
			assert.Equal(t, [][]byte{[]byte("m")}, splitRes.GetSplitKeys())
		})
	})

	t.Run("Drop dispatches correct task types", func(t *testing.T) {
		mockey.PatchConvey("DropPKUniqueTask", t, func() {
			cli := &cluster{}
			var dropped []taskcommon.Type
			mockey.Mock((*cluster).dropTask).To(func(_ *cluster, node int64, p taskcommon.Properties) error {
				assert.Equal(t, int64(7), node)
				tt, err := p.GetTaskType()
				require.NoError(t, err)
				dropped = append(dropped, tt)
				return nil
			}).Build()
			require.NoError(t, cli.DropPKScanSort(7, 1))
			require.NoError(t, cli.DropPKPlanSplit(7, 2))
			require.NoError(t, cli.DropPKRangeMerge(7, 3))
			assert.Equal(t, []taskcommon.Type{taskcommon.PKScanSort, taskcommon.PKPlanSplit, taskcommon.PKRangeMerge}, dropped)
		})
	})
}
