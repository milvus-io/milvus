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

package task

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type cancelTaskKind string

const (
	kindMix        cancelTaskKind = "Mix"
	kindL0         cancelTaskKind = "L0"
	kindClustering cancelTaskKind = "Clustering"
	kindBump       cancelTaskKind = "BumpSchemaVersion"
)

func allCancelTaskKinds() []cancelTaskKind {
	return []cancelTaskKind{kindMix, kindL0, kindClustering, kindBump}
}

func newTestCancelSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:    "test_coll",
		Version: 2,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		},
	}
}

func buildCancelTestTask(
	t *testing.T,
	kind cancelTaskKind,
	protoTask *datapb.CompactionTask,
	mt *MockCompactionMeta,
	taskMeta *CompactionTaskMeta,
	alloc allocator.Allocator,
	analyzeSched globalTask.GlobalScheduler,
	analyzeMeta *analyze.AnalyzeMeta,
) CompactionTask {
	t.Helper()
	switch kind {
	case kindMix:
		protoTask.Type = datapb.CompactionType_MixCompaction
		return NewMixCompactionTask(protoTask, alloc, mt, taskMeta, index.NewTestVersionManager())
	case kindL0:
		protoTask.Type = datapb.CompactionType_Level0DeleteCompaction
		return NewL0CompactionTask(protoTask, alloc, mt, taskMeta)
	case kindClustering:
		protoTask.Type = datapb.CompactionType_ClusteringCompaction
		protoTask.ClusteringKeyField = &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
		return NewClusteringCompactionTask(protoTask, alloc, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, analyzeSched, index.NewTestVersionManager())
	case kindBump:
		protoTask.Type = datapb.CompactionType_BumpSchemaVersionCompaction
		return NewBumpSchemaVersionTask(protoTask, alloc, mt, taskMeta, index.NewTestVersionManager())
	default:
		t.Fatalf("unknown kind: %s", kind)
		return nil
	}
}

func stubBuildRequestForCancel(t *testing.T, kind cancelTaskKind, mt *MockCompactionMeta, alloc *allocator.MockAllocator) {
	t.Helper()
	seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            200,
		CollectionID:  1,
		PartitionID:   10,
		InsertChannel: "ch-cancel",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L1,
		NumOfRows:     100,
		Binlogs:       []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 1)},
	})
	l0Seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID:            200,
		CollectionID:  1,
		PartitionID:   10,
		InsertChannel: "ch-cancel",
		State:         commonpb.SegmentState_Flushed,
		Level:         datapb.SegmentLevel_L0,
		Deltalogs:     []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 1)},
	})

	switch kind {
	case kindMix:
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(seg).Maybe()
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(1000), int64(21000), nil).Maybe()
	case kindL0:
		mt.EXPECT().CompactionContext().Return(context.Background()).Maybe()
		mt.EXPECT().UnpublishedSegmentMembers(mock.Anything, int64(1)).Return(typeutil.NewUniqueSet()).Maybe()
		mt.EXPECT().SelectSegments(mock.Anything, mock.Anything, mock.Anything).Return([]*meta.SegmentInfo{seg}).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(l0Seg).Maybe()
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(1000), int64(21000), nil).Maybe()
	case kindClustering:
		mt.EXPECT().CompactionStorageRoot().Return("files").Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(seg).Maybe()
		mt.EXPECT().GetSegmentInfos(mock.Anything).Return([]*meta.SegmentInfo{seg}).Maybe()
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(1000), int64(21000), nil).Maybe()
	case kindBump:
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(seg).Maybe()
		alloc.EXPECT().AllocID(mock.Anything).Return(int64(1001), nil).Maybe()
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(1000), int64(21000), nil).Maybe()
	}
}

func TestCompactionTasks_CreateTaskOnWorker_CanceledEntry(t *testing.T) {
	paramtable.Init()

	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind), func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)
			cluster := session.NewMockCluster(t)

			nodeID := int64(meta.NullNodeID)
			if kind == kindClustering {
				// Clustering with stale prev NodeID > 0 must restore executing + prevNodeID
				// so globalTaskScheduler tracks Query + confirmed DropTaskOnWorkerWithError.
				nodeID = 77
			}
			// CreateCompaction must NEVER be invoked on a canceled task.
			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        101,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        nodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, taskMeta, nil, nil, nil)

			tk.(globalTask.Cancelable).Cancel()
			tk.CreateTaskOnWorker(1, cluster, taskcommon.Resource{})

			if kind == kindClustering {
				require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
				require.Equal(t, int64(77), tk.GetTaskProto().GetNodeID())
				require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
			} else {
				require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
				require.Equal(t, CanceledChannelDropReason, tk.GetTaskProto().GetFailReason())
				require.Equal(t, taskcommon.Failed, tk.GetTaskState())
			}
		})
	}
}

func TestCompactionTasks_CreateTaskOnWorker_CancelDuringRPC(t *testing.T) {
	paramtable.Init()

	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind)+"/definite_reject_fails", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)

			catalog := mocks.NewGenericCatalog(t)
			// Phase 1 persists dispatch intent (pipelining, 9) BEFORE CreateCompaction.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_pipelining && ct.GetNodeID() == 9
			})).Return(nil).Once()
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_failed && ct.GetNodeID() == meta.NullNodeID
			})).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        201,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        meta.NullNodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, taskMeta, alloc, nil, nil)

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
					tk.(globalTask.Cancelable).Cancel()
					return merr.WrapErrNodeNotFound(9)
				}).Once()

			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, taskcommon.Failed, tk.GetTaskState())
		})

		t.Run(string(kind)+"/ambiguous_error_keeps_persisted_executing_and_nodeID", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)

			catalog := mocks.NewGenericCatalog(t)
			// Phase 1 persists dispatch intent (pipelining, 9) BEFORE CreateCompaction;
			// after Cancel + ambiguous error, promotes to (executing, 9) for Query + Drop.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_pipelining && ct.GetNodeID() == 9
			})).Return(nil).Once()
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_executing && ct.GetNodeID() == 9
			})).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        202,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        meta.NullNodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, taskMeta, alloc, nil, nil)

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
				RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
					tk.(globalTask.Cancelable).Cancel()
					return context.DeadlineExceeded
				}).Once()

			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		})

		t.Run(string(kind)+"/pre_dispatch_save_fails_never_sends_create_rpc", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)

			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_pipelining && ct.GetNodeID() == 11
			})).Return(errors.New("etcd transient")).Once()
			if kind == kindClustering {
				// Clustering's defer retryOnError also attempts to persist incremented RetryTimes.
				catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
					return ct.GetState() == datapb.CompactionTaskState_pipelining && ct.GetRetryTimes() == 1
				})).Return(errors.New("etcd transient")).Once()
			}
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        203,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        meta.NullNodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, taskMeta, alloc, nil, nil)

			// CreateCompaction MUST NOT be invoked when pre-dispatch save fails.
			cluster := session.NewMockCluster(t)

			tk.CreateTaskOnWorker(11, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
			require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
		})
	}
}

func TestCompactionTasks_QueryTaskOnWorker_Canceled(t *testing.T) {
	paramtable.Init()

	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind)+"/executing_keeps_polling", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        301,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        5,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(5), &datapb.CompactionStateRequest{PlanID: 301}).
				Return(&datapb.CompactionPlanResult{PlanID: 301, State: datapb.CompactionTaskState_executing}, nil).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(5), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		})

		for _, workerState := range []datapb.CompactionTaskState{
			datapb.CompactionTaskState_completed,
			datapb.CompactionTaskState_timeout,
			datapb.CompactionTaskState_failed,
		} {
			t.Run(string(kind)+"/terminal_"+workerState.String()+"_skips_commit_and_fails", func(t *testing.T) {
				mt := NewMockCompactionMeta(t)
				mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				// Note: CompleteCompactionMutation / UpdateSegmentsInfo / SavePartitionStats are NOT expected
				// so any attempt to commit business results will immediately fail the test!
				catalog := mocks.NewGenericCatalog(t)
				catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
					return ct.GetState() == datapb.CompactionTaskState_failed
				})).Return(nil).Once()
				taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

				tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
					PlanID:        302,
					CollectionID:  1,
					PartitionID:   10,
					Channel:       "ch-cancel",
					State:         datapb.CompactionTaskState_executing,
					NodeID:        5,
					InputSegments: []int64{200},
					RetryTimes:    0,
				}, mt, taskMeta, nil, nil, nil)
				tk.(globalTask.Cancelable).Cancel()

				res := &datapb.CompactionPlanResult{
					PlanID: 302,
					State:  workerState,
					Segments: []*datapb.CompactionSegment{
						{SegmentID: 9001, NumOfRows: 100},
					},
				}
				if workerState == datapb.CompactionTaskState_failed {
					// Simulate retryable worker error for Clustering to prove no requeue happens when canceled.
					res.FailStatus = merr.Status(merr.WrapErrIoFailed("test", errors.New("transient io")))
				}
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QueryCompaction(int64(5), &datapb.CompactionStateRequest{PlanID: 302}).Return(res, nil).Once()

				tk.QueryTaskOnWorker(cluster)
				require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState(),
					"canceled terminal worker result (%s) must always persist failed, never timeout/completed", workerState.String())
				require.Equal(t, taskcommon.Failed, tk.GetTaskState(),
					"GetTaskState must be Failed (never Retry) so globalTaskScheduler calls DropTaskOnWorker")
				require.Equal(t, int64(5), tk.GetTaskProto().GetNodeID())
			})
		}

		t.Run(string(kind)+"/transient_query_error_keeps_executing_and_nodeID", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        303,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        5,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(5), &datapb.CompactionStateRequest{PlanID: 303}).
				Return(nil, errors.New("temporary rpc error")).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(5), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		})

		t.Run(string(kind)+"/node_not_found_fails", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        304,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        5,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(5), &datapb.CompactionStateRequest{PlanID: 304}).
				Return(nil, merr.WrapErrNodeNotFound(5)).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, taskcommon.Failed, tk.GetTaskState())
		})

		t.Run(string(kind)+"/result_not_found_drops_and_fails", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        305,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        5,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(5), &datapb.CompactionStateRequest{PlanID: 305}).
				Return(nil, merr.WrapErrCompactionResultNotFound("305")).Once()
			cluster.EXPECT().DropCompaction(int64(5), int64(305)).Return(nil).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, taskcommon.Failed, tk.GetTaskState())
		})

		t.Run(string(kind)+"/terminal_save_error_keeps_executing", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).Return(errors.New("etcd write error")).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        306,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-cancel",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        5,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(5), &datapb.CompactionStateRequest{PlanID: 306}).
				Return(&datapb.CompactionPlanResult{PlanID: 306, State: datapb.CompactionTaskState_completed}, nil).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState(),
				"must stay executing until failed state is durably saved, avoiding premature DropTaskOnWorker")
		})
	}
}

func TestCompactionTasks_DropTaskOnWorker_SkipsNonPositiveNodeID(t *testing.T) {
	paramtable.Init()
	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind), func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			cluster := session.NewMockCluster(t)
			// DropCompaction is NOT expected; calling it would fail the mock.
			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:  401,
				Channel: "ch-cancel",
				State:   datapb.CompactionTaskState_failed,
				NodeID:  meta.NullNodeID,
			}, mt, nil, nil, nil, nil)
			tk.DropTaskOnWorker(cluster)
		})
	}
}

type fakeAnalyzeGlobalTask struct {
	id    int64
	state taskcommon.State
}

func (f *fakeAnalyzeGlobalTask) GetTaskID() int64                                               { return f.id }
func (f *fakeAnalyzeGlobalTask) GetTaskType() taskcommon.Type                                   { return taskcommon.Analyze }
func (f *fakeAnalyzeGlobalTask) GetTaskState() taskcommon.State                                 { return f.state }
func (f *fakeAnalyzeGlobalTask) GetTaskSlot() int64                                             { return 1 }
func (f *fakeAnalyzeGlobalTask) GetTaskResource() taskcommon.Resource                           { return taskcommon.Resource{} }
func (f *fakeAnalyzeGlobalTask) GetTaskVersion() int64                                          { return 1 }
func (f *fakeAnalyzeGlobalTask) SetTaskTime(taskcommon.TimeType, time.Time)                     {}
func (f *fakeAnalyzeGlobalTask) GetTaskTime(taskcommon.TimeType) time.Time                      { return time.Time{} }
func (f *fakeAnalyzeGlobalTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {}
func (f *fakeAnalyzeGlobalTask) QueryTaskOnWorker(session.Cluster)                              {}
func (f *fakeAnalyzeGlobalTask) DropTaskOnWorker(session.Cluster)                               {}

func TestClusteringCompactionTask_CanceledAnalyzingAndCleanMissingStats(t *testing.T) {
	paramtable.Init()

	t.Run("analyzing waits for analyzeScheduler then fails", func(t *testing.T) {
		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		catalog := mocks.NewGenericCatalog(t)
		catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
			return ct.GetState() == datapb.CompactionTaskState_failed
		})).Return(nil).Once()
		taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

		cluster := session.NewMockCluster(t)
		analyzeSched := globalTask.NewGlobalTaskScheduler(context.Background(), cluster)
		defer analyzeSched.Stop()

		analyzeTask := &fakeAnalyzeGlobalTask{id: 888, state: taskcommon.InProgress}
		analyzeSched.Enqueue(analyzeTask)

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        501,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-cancel",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: 888,
			InputSegments: []int64{200},
		}, nil, mt, taskMeta, nil, nil, nil, nil, nil, analyzeSched, index.NewTestVersionManager())
		tk.Cancel()

		// While analyzeScheduler still tracks analyzeTask 888, parent stays analyzing.
		tk.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CompactionTaskState_analyzing, tk.GetTaskProto().GetState())

		// Once analyzeScheduler finishes and removes analyzeTask 888, parent transitions to failed.
		analyzeSched.RemoveTask(888)
		tk.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		require.Equal(t, taskcommon.Failed, tk.GetTaskState())
	})

	t.Run("analyzing fallback via analyzeMeta when analyzeScheduler is nil", func(t *testing.T) {
		ctx := context.Background()
		catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, catalog)
		require.NoError(t, err)
		taskMeta, err := NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)

		require.NoError(t, analyzeMeta.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID: 1,
			PartitionID:  10,
			FieldID:      101,
			SegmentIDs:   []int64{200},
			TaskID:       889,
			State:        indexpb.JobState_JobStateInProgress,
		}))

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		cluster := session.NewMockCluster(t)

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        5011,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-cancel",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_analyzing,
			NodeID:        meta.NullNodeID,
			AnalyzeTaskID: 889,
			InputSegments: []int64{200},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, nil, index.NewTestVersionManager())
		tk.Cancel()

		// Still in progress -> remains analyzing.
		tk.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CompactionTaskState_analyzing, tk.GetTaskProto().GetState())

		// Analyze task reaches terminal state -> parent transitions to failed.
		require.NoError(t, analyzeMeta.FinishTask(889, &workerpb.AnalyzeResult{
			TaskID: 889,
			State:  indexpb.JobState_JobStateFinished,
		}))
		tk.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
	})

	t.Run("Clean converges cleanly when no partition stats files were written", func(t *testing.T) {
		ctx := context.Background()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, catalog)
		require.NoError(t, err)
		taskMeta, err := NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, catalog)
		require.NoError(t, err)
		psCleaner := partitionstats.NewPartitionStatsCleaner(cm, catalog, analyzeMeta, psMeta)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{200}, false).Return().Times(2)

		// Case 1: With real PartitionStatsCleaner and non-existent partition stats files.
		tk1 := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        502,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-cancel",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_failed,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{200},
		}, nil, mt, taskMeta, nil, nil, psMeta, psCleaner, nil, nil, index.NewTestVersionManager())
		require.True(t, tk1.Clean())
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk1.GetTaskProto().GetState())

		// Case 2: With nil PartitionStatsCleaner (e.g. minimal/unit-constructed task).
		tk2 := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:        503,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-cancel",
			Type:          datapb.CompactionType_ClusteringCompaction,
			State:         datapb.CompactionTaskState_failed,
			NodeID:        meta.NullNodeID,
			InputSegments: []int64{200},
		}, nil, mt, taskMeta, nil, nil, psMeta, nil, nil, nil, index.NewTestVersionManager())
		require.True(t, tk2.Clean())
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk2.GetTaskProto().GetState())
	})
}

func TestCompactionTasks_DropTaskOnWorkerWithError_RetryAndNodeNotFound(t *testing.T) {
	paramtable.Init()
	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind), func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:  410,
				Channel: "ch-drop-err",
				State:   datapb.CompactionTaskState_failed,
				NodeID:  12,
			}, mt, nil, nil, nil, nil)

			dc := tk.(globalTask.DropConfirmable)
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().DropCompaction(int64(12), int64(410)).Return(context.DeadlineExceeded).Once()
			cluster.EXPECT().DropCompaction(int64(12), int64(410)).Return(merr.WrapErrNodeNotFound(12)).Once()

			require.Error(t, dc.DropTaskOnWorkerWithError(cluster), "transient Drop error must be returned so scheduler retries")
			require.NoError(t, dc.DropTaskOnWorkerWithError(cluster), "ErrNodeNotFound must be treated as confirmed drop")
		})
	}
}

func TestCompactionTasks_QueryTransientErrorNeverResetsNodeAndTracksCancel(t *testing.T) {
	paramtable.Init()
	for _, kind := range []cancelTaskKind{kindMix, kindL0, kindClustering} {
		t.Run(string(kind)+"/transient_error_keeps_executing_and_nodeID", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        610,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-query-transient",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        15,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)

			cluster := session.NewMockCluster(t)
			// Step 1: Query fails transiently while !IsCanceled() -> MUST keep (executing, 15),
			// never resetting to (pipelining, -1) or leaking worker 15.
			cluster.EXPECT().QueryCompaction(int64(15), &datapb.CompactionStateRequest{PlanID: 610}).
				Return(nil, errors.New("network blip")).Once()
			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(15), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
			require.Equal(t, int64(15), tk.(DispatchedNodeTracker).LastDispatchedNodeID())

			// Step 2: Cancel arrives; next Query confirms worker finished -> Failed -> confirmed Drop(15)
			// clears persisted NodeID to NullNodeID.
			tk.(globalTask.Cancelable).Cancel()
			cluster.EXPECT().QueryCompaction(int64(15), &datapb.CompactionStateRequest{PlanID: 610}).
				Return(&datapb.CompactionPlanResult{PlanID: 610, State: datapb.CompactionTaskState_completed}, nil).Once()
			cluster.EXPECT().DropCompaction(int64(15), int64(610)).Return(nil).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetTerminalState())
			require.Equal(t, taskcommon.Failed, tk.GetTaskState())
			require.NoError(t, tk.(globalTask.DropConfirmable).DropTaskOnWorkerWithError(cluster))
			require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
			require.Equal(t, int64(0), tk.(DispatchedNodeTracker).LastDispatchedNodeID())
		})

		t.Run(string(kind)+"/canceled_create_restores_last_dispatched_nodeID", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_executing && ct.GetNodeID() == 15
			})).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        611,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-last-node",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        15,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			// Simulate proto NodeID reset to -1 while lastDispatchedNodeID still remembers 15.
			tk.SetTask(tk.ShadowClone(SetState(datapb.CompactionTaskState_pipelining), SetNodeID(meta.NullNodeID)))
			tk.(globalTask.Cancelable).Cancel()

			cluster := session.NewMockCluster(t)
			tk.CreateTaskOnWorker(meta.NullNodeID, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(15), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		})
	}
}

func TestClusteringCompactionTask_ResubmitConfirmsPrevNodeDropBeforeCreate(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	kv := meta.NewMetaMemoryKV()
	taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
	require.NoError(t, err)

	mt := NewMockCompactionMeta(t)
	alloc := allocator.NewMockAllocator(t)
	stubBuildRequestForCancel(t, kindClustering, mt, alloc)

	tk := NewClusteringCompactionTask(&datapb.CompactionTask{
		PlanID:             615,
		CollectionID:       1,
		PartitionID:        10,
		Channel:            "ch-cluster-drop-gate",
		Type:               datapb.CompactionType_ClusteringCompaction,
		State:              datapb.CompactionTaskState_pipelining,
		NodeID:             7,
		RetryTimes:         1,
		InputSegments:      []int64{200},
		Schema:             newTestCancelSchema(),
		ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
	}, alloc, mt, taskMeta, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())

	cluster := session.NewMockCluster(t)
	// Attempt 1: Query(7) returns failed, DropCompaction(7) times out -> must NOT overwrite NodeID=9,
	// must NOT call CreateCompaction(9), and must NOT burn RetryTimes.
	cluster.EXPECT().QueryCompaction(int64(7), &datapb.CompactionStateRequest{PlanID: 615}).
		Return(&datapb.CompactionPlanResult{PlanID: 615, State: datapb.CompactionTaskState_failed}, nil).Twice()
	cluster.EXPECT().DropCompaction(int64(7), int64(615)).Return(context.DeadlineExceeded).Once()
	tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
	require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
	require.Equal(t, int64(7), tk.GetTaskProto().GetNodeID())
	require.Equal(t, int32(1), tk.GetTaskProto().GetRetryTimes())

	// Attempt 2: DropCompaction(7) succeeds -> clears NodeID, then persists intent & dispatches CreateCompaction(9).
	cluster.EXPECT().DropCompaction(int64(7), int64(615)).Return(nil).Once()
	cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
	tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
	require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
	require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())
}

func TestClusteringCompactionTask_ConcurrentProcessAnalyzingVsCancelQuery(t *testing.T) {
	paramtable.Init()
	for iter := 0; iter < 10; iter++ {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)
		taskMeta, err := NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)

		analyzeID := int64(9500 + iter)
		planID := int64(9600 + iter)
		require.NoError(t, analyzeMeta.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID:  1,
			PartitionID:   10,
			FieldID:       101,
			SegmentIDs:    []int64{200},
			TaskID:        analyzeID,
			Version:       42,
			State:         indexpb.JobState_JobStateFinished,
			CentroidsFile: "centroids.bin",
		}))

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(&meta.CollectionInfo{}, nil).Maybe()

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             planID,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-analyze-race",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_analyzing,
			NodeID:             meta.NullNodeID,
			AnalyzeTaskID:      analyzeID,
			InputSegments:      []int64{200},
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, handler, nil, index.NewTestVersionManager())

		cluster := session.NewMockCluster(t)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_ = tk.Process()
		}()
		go func() {
			defer wg.Done()
			<-start
			tk.Cancel()
			tk.QueryTaskOnWorker(cluster)
		}()
		close(start)
		wg.Wait()

		finalProto := tk.GetTaskProto()
		if finalProto.GetState() == datapb.CompactionTaskState_pipelining {
			// If Process() won the race before Cancel(), AnalyzeVersion must have been updated atomically.
			require.Equal(t, int64(42), finalProto.GetAnalyzeVersion())
		} else {
			// If Cancel() + QueryTaskOnWorker won, Process() MUST NOT overwrite failed back to pipelining.
			require.Equal(t, datapb.CompactionTaskState_failed, finalProto.GetState())
			// Running Process() again after Cancel() must stay failed.
			require.True(t, tk.Process())
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		}
	}
}

func TestClusteringCompactionTask_SlowGetCollectionNeverOverwritesConcurrentDoCompact(t *testing.T) {
	paramtable.Init()
	cases := []struct {
		name           string
		getCollErr     error
		expectCanceled bool
	}{
		{
			name:           "collection_not_found_cooperatively_cancels",
			getCollErr:     merr.WrapErrCollectionNotFound(1),
			expectCanceled: true,
		},
		{
			name:           "ordinary_error_at_max_retry_does_not_fail_executing",
			getCollErr:     errors.New("rootcoord timeout"),
			expectCanceled: false,
		},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kindClustering, mt, alloc)

			getCollEntered := make(chan struct{})
			getCollRelease := make(chan struct{})
			handler := meta.NewNMockHandler(t)
			handler.EXPECT().GetCollection(mock.Anything, int64(1)).RunAndReturn(func(context.Context, int64) (*meta.CollectionInfo, error) {
				close(getCollEntered)
				<-getCollRelease
				return nil, tc.getCollErr
			}).Once()

			planID := int64(9700 + idx)
			tk := NewClusteringCompactionTask(&datapb.CompactionTask{
				PlanID:             planID,
				CollectionID:       1,
				PartitionID:        10,
				Channel:            "ch-getcoll-race",
				Type:               datapb.CompactionType_ClusteringCompaction,
				State:              datapb.CompactionTaskState_pipelining,
				NodeID:             meta.NullNodeID,
				RetryTimes:         3, // at maxRetryTimes so naive retryOnError would immediately write failed
				InputSegments:      []int64{200},
				Schema:             newTestCancelSchema(),
				ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			}, alloc, mt, taskMeta, nil, nil, nil, nil, handler, nil, index.NewTestVersionManager())

			procDone := make(chan bool, 1)
			go func() {
				procDone <- tk.Process()
			}()

			<-getCollEntered

			// Concurrent CreateTaskOnWorker dispatches to node 9 and transitions pipelining -> executing!
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())

			// Now release stale GetCollection error.
			close(getCollRelease)
			finished := <-procDone
			require.False(t, finished, "stale Process() error must not finish an actively executing task")
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())
			require.Equal(t, tc.expectCanceled, tk.IsCanceled())

			if tc.expectCanceled {
				// QueryTaskOnWorker waits for DN terminal -> fails -> confirmed Drop(9).
				cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
					Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_completed}, nil).Once()
				cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()
				tk.QueryTaskOnWorker(cluster)
				require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
				require.NoError(t, tk.DropTaskOnWorkerWithError(cluster))
			}
		})
	}
}

func TestCompactionTasks_QueryTimeoutPromotesToFailedWhenCancelRaces(t *testing.T) {
	paramtable.Init()
	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind), func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

			var tk CompactionTask
			catalog := mocks.NewGenericCatalog(t)
			catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
				RunAndReturn(mocks.OnSaved(func(_ context.Context, ct *datapb.CompactionTask) error {
					if ct.GetState() == datapb.CompactionTaskState_timeout {
						// Cancel arrives right as timeout is being persisted!
						tk.(globalTask.Cancelable).Cancel()
					}
					return nil
				})).Times(2)
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk = buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        620,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-timeout-race",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        8,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(8), &datapb.CompactionStateRequest{PlanID: 620}).
				Return(&datapb.CompactionPlanResult{PlanID: 620, State: datapb.CompactionTaskState_timeout}, nil).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState(),
				"timeout colliding with Cancel must immediately promote to failed")
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetTerminalState(),
				"timeout -> failed promotion must sync TerminalState to failed")
			require.NotEmpty(t, tk.GetTaskProto().GetFailReason())
			require.Equal(t, taskcommon.Failed, tk.GetTaskState())
		})
	}
}

func TestClusteringCompactionTask_ProcessNeverFailsEarlyAndCleanPreservesPublishedStats(t *testing.T) {
	paramtable.Init()

	t.Run("executing clustering never fails early on GetCollection error or dropped collection", func(t *testing.T) {
		ctx := context.Background()
		catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		taskMeta, err := NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(nil, errors.New("rootcoord blip")).Times(5)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(nil, nil).Once()

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             630,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-cluster-proc",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_executing,
			NodeID:             9,
			InputSegments:      []int64{200},
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_Int64},
		}, nil, mt, taskMeta, nil, nil, nil, nil, handler, nil, index.NewTestVersionManager())

		// 5 consecutive GetCollection errors (> maxRetryTimes=3) MUST NOT fail an executing task.
		for i := 0; i < 5; i++ {
			require.False(t, tk.Process())
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.False(t, tk.IsCanceled())
		}

		// Collection dropped (nil) -> cooperatively cancels instead of failing early while DN is executing.
		require.False(t, tk.Process())
		require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
		require.True(t, tk.IsCanceled())
	})

	t.Run("Clean in failed state never deletes already published partition stats", func(t *testing.T) {
		ctx := context.Background()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		catalog := datacoord.NewCatalog(meta.NewMetaMemoryKV(), "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, catalog)
		require.NoError(t, err)
		taskMeta, err := NewCompactionTaskMeta(ctx, catalog)
		require.NoError(t, err)
		psMeta, err := partitionstats.NewPartitionStatsMeta(ctx, catalog)
		require.NoError(t, err)
		psCleaner := partitionstats.NewPartitionStatsCleaner(cm, catalog, analyzeMeta, psMeta)

		// Publish partition stats for planID 631 (simulating SavePartitionStatsAndVersion succeeded,
		// followed by UpdateAndSaveTaskMeta(completed) failing and task reaching Clean in State=failed).
		require.NoError(t, psMeta.SavePartitionStatsAndVersion(&datapb.PartitionStatsInfo{
			CollectionID: 1,
			PartitionID:  10,
			VChannel:     "ch-cluster-pub-clean",
			Version:      631,
			SegmentIDs:   []int64{300},
		}, 631))

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Once()
		mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{200}, false).Return().Once()

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:         631,
			CollectionID:   1,
			PartitionID:    10,
			Channel:        "ch-cluster-pub-clean",
			Type:           datapb.CompactionType_ClusteringCompaction,
			State:          datapb.CompactionTaskState_failed,
			NodeID:         meta.NullNodeID,
			InputSegments:  []int64{200},
			ResultSegments: []int64{300},
		}, nil, mt, taskMeta, nil, analyzeMeta, psMeta, psCleaner, nil, nil, index.NewTestVersionManager())

		require.True(t, tk.Clean())
		require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
		require.Equal(t, datapb.CompactionTaskState_completed, tk.GetTaskProto().GetTerminalState())
		require.Empty(t, tk.GetTaskProto().GetFailReason(), "published completed promotion must clear FailReason")
		require.NotNil(t, psMeta.GetPartitionStats(1, 10, "ch-cluster-pub-clean", 631),
			"published partition stats MUST NOT be deleted by failed Clean()")
		require.Equal(t, int64(631), psMeta.GetCurrentPartitionStatsVersion(1, 10, "ch-cluster-pub-clean"))
	})
}

func TestClusteringCompactionTask_DropPrevNodeBeforeBuildAndOnBuildExhaustion(t *testing.T) {
	paramtable.Init()

	t.Run("prevNode Drop timeout returns before BuildCompactionRequest without burning retries", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		// Neither GetHealthySegment nor AllocN is mocked: if BuildCompactionRequest
		// were called before DropCompaction(7), the strict mock would panic/fail!
		mt := NewMockCompactionMeta(t)
		alloc := allocator.NewMockAllocator(t)

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             640,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-drop-before-build",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_pipelining,
			NodeID:             7,
			RetryTimes:         3, // at maxRetryTimes boundary
			InputSegments:      []int64{200},
			Schema:             newTestCancelSchema(),
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		}, alloc, mt, taskMeta, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryCompaction(int64(7), &datapb.CompactionStateRequest{PlanID: 640}).
			Return(&datapb.CompactionPlanResult{PlanID: 640, State: datapb.CompactionTaskState_failed}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(7), int64(640)).Return(context.DeadlineExceeded).Once()

		tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
		require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
		require.Equal(t, int64(7), tk.GetTaskProto().GetNodeID())
		require.Equal(t, int32(3), tk.GetTaskProto().GetRetryTimes())
	})

	t.Run("prevNode Drop confirmed and cleared before terminal Build failure exhausts retries", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().CompactionStorageRoot().Return("files").Once()
		// Segment missing causes BuildCompactionRequest to fail while RetryTimes is already at max (3).
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(nil).Once()
		alloc := allocator.NewMockAllocator(t)

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             641,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-drop-before-build-fail",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_pipelining,
			NodeID:             7,
			RetryTimes:         3,
			InputSegments:      []int64{200},
			Schema:             newTestCancelSchema(),
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		}, alloc, mt, taskMeta, nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())

		cluster := session.NewMockCluster(t)
		// QueryCompaction(7) + DropCompaction(7) MUST run and succeed BEFORE Build fails and marks task failed.
		cluster.EXPECT().QueryCompaction(int64(7), &datapb.CompactionStateRequest{PlanID: 641}).
			Return(&datapb.CompactionPlanResult{PlanID: 641, State: datapb.CompactionTaskState_failed}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(7), int64(641)).Return(nil).Once()

		tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
		require.False(t, tk.HasPendingWorkerDrop(), "node 7 must be dropped and cleared before failing")
	})
}

func TestClusteringCompactionTask_ReverseInterleave_ProcessFailVsBlockedDispatch(t *testing.T) {
	paramtable.Init()

	t.Run("doCompact blocked in Build never overwrites concurrent Process failed or calls CreateCompaction", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		seg := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:            200,
			CollectionID:  1,
			PartitionID:   10,
			InsertChannel: "ch-rev-compact",
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L1,
			NumOfRows:     100,
			Binlogs:       []*datapb.FieldBinlog{meta.GetFieldBinlogIDs(100, 1)},
		})
		mt := NewMockCompactionMeta(t)
		mt.EXPECT().CompactionStorageRoot().Return("files").Once()
		mt.EXPECT().GetHealthySegment(mock.Anything, int64(200)).Return(seg).Once()
		mt.EXPECT().GetSegmentInfos([]int64{200}).Return([]*meta.SegmentInfo{seg}).Maybe()

		buildEntered := make(chan struct{})
		buildRelease := make(chan struct{})
		alloc := allocator.NewMockAllocator(t)
		alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(int64) (int64, int64, error) {
			close(buildEntered)
			<-buildRelease
			return 1000, 21000, nil
		}).Once()

		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(nil, merr.WrapErrCollectionNotFound(1)).Once()

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             645,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-rev-compact",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_pipelining,
			NodeID:             meta.NullNodeID,
			RetryTimes:         3,
			InputSegments:      []int64{200},
			Schema:             newTestCancelSchema(),
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
		}, alloc, mt, taskMeta, nil, nil, nil, nil, handler, nil, index.NewTestVersionManager())

		// Strict cluster mock: CreateCompaction MUST NOT be called!
		cluster := session.NewMockCluster(t)

		createDone := make(chan struct{})
		go func() {
			defer close(createDone)
			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
		}()

		<-buildEntered

		// While doCompact is blocked inside BuildCompactionRequest, Process() sees
		// pipelining + ErrCollectionNotFound and transitions the task to failed!
		require.True(t, tk.Process())
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())

		// Release BuildCompactionRequest -> doCompact must observe state!=pipelining under stateMu
		// and abort without overwriting failed -> executing or calling CreateCompaction!
		close(buildRelease)
		<-createDone

		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
		require.Equal(t, int64(0), tk.LastDispatchedNodeID())
	})

	t.Run("doAnalyze raced with concurrent Process failed marks AnalyzeTask failed and never enqueues", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		realCatalog := datacoord.NewCatalog(kv, "")
		taskMeta, err := NewCompactionTaskMeta(ctx, realCatalog)
		require.NoError(t, err)
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, realCatalog)
		require.NoError(t, err)

		addEntered := make(chan struct{})
		addRelease := make(chan struct{})
		var addPatch *mockey.Mocker
		addPatch = mockey.Mock((*analyze.AnalyzeMeta).AddAnalyzeTask).To(func(m *analyze.AnalyzeMeta, at *indexpb.AnalyzeTask) error {
			addPatch.UnPatch()
			close(addEntered)
			<-addRelease
			return m.AddAnalyzeTask(at)
		}).Build()
		defer addPatch.UnPatch()

		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(nil, merr.WrapErrCollectionNotFound(1)).Once()

		mt := NewMockCompactionMeta(t)
		// Strict mock scheduler: Enqueue MUST NOT be called!
		analyzeSched := globalTask.NewMockGlobalScheduler(t)

		tk := NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             646,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-rev-analyze",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_pipelining,
			NodeID:             meta.NullNodeID,
			AnalyzeTaskID:      6460,
			RetryTimes:         3,
			InputSegments:      []int64{200},
			Schema:             newTestCancelSchema(),
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, handler, analyzeSched, index.NewTestVersionManager())

		createDone := make(chan struct{})
		go func() {
			defer close(createDone)
			tk.CreateTaskOnWorker(9, session.NewMockCluster(t), taskcommon.Resource{})
		}()

		<-addEntered

		// Concurrent Process() marks task failed before doAnalyze commits analyzing.
		require.True(t, tk.Process())
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())

		close(addRelease)
		<-createDone

		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		at := analyzeMeta.GetTask(6460)
		require.NotNil(t, at)
		require.Equal(t, indexpb.JobState_JobStateFailed, at.GetState(), "aborted AnalyzeTask must be marked JobStateFailed without enqueueing")
	})
}

func TestCompactionTasks_DropConfirmableRetriesClearNodeIDWithoutDuplicateDropRPC(t *testing.T) {
	paramtable.Init()
	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind), func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			catalog := mocks.NewGenericCatalog(t)
			// Attempt 1: clearing NodeID fails in etcd -> must return error so scheduler retries.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetNodeID() == meta.NullNodeID
			})).Return(errors.New("etcd write timeout")).Once()
			// Attempt 2: clearing NodeID succeeds -> returns nil and clears tracking.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetNodeID() == meta.NullNodeID
			})).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:  650,
				Channel: "ch-drop-clear-retry",
				State:   datapb.CompactionTaskState_failed,
				NodeID:  14,
			}, mt, taskMeta, nil, nil, nil)

			// DropCompaction RPC MUST be invoked ONLY ONCE across both attempts!
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().DropCompaction(int64(14), int64(650)).Return(nil).Once()

			dc := tk.(globalTask.DropConfirmable)
			require.Error(t, dc.DropTaskOnWorkerWithError(cluster), "etcd failure clearing NodeID must return error for scheduler retry")
			require.Equal(t, int64(14), tk.GetTaskProto().GetNodeID())
			require.True(t, tk.(globalTask.PendingWorkerDropChecker).HasPendingWorkerDrop())

			require.NoError(t, dc.DropTaskOnWorkerWithError(cluster), "second attempt must retry meta clear without duplicate DropCompaction RPC")
			require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
			require.False(t, tk.(globalTask.PendingWorkerDropChecker).HasPendingWorkerDrop())
		})
	}
}

func TestCompactionTasks_CancelDuringPreDispatchSaveSkipsCreateAndReverts(t *testing.T) {
	paramtable.Init()

	for _, kind := range allCancelTaskKinds() {
		t.Run(string(kind)+"/create_compaction_skipped_on_cancel_during_save", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)

			var tk CompactionTask
			catalog := mocks.NewGenericCatalog(t)
			// Inject Cancel() while Phase 1 pre-dispatch Save(pipelining, 9) is in flight!
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_pipelining && ct.GetNodeID() == 9
			})).RunAndReturn(mocks.OnSaved(func(context.Context, *datapb.CompactionTask) error {
				tk.(globalTask.Cancelable).Cancel()
				return nil
			})).Once()
			// Revert Save(failed, NullNodeID) must run immediately; CreateCompaction MUST NOT be called!
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_failed && ct.GetNodeID() == meta.NullNodeID
			})).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			tk = buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        660,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-save-cancel-barrier",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        meta.NullNodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, taskMeta, alloc, nil, nil)

			// Strict cluster mock: CreateCompaction MUST NOT be called (0 times)!
			cluster := session.NewMockCluster(t)
			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})

			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetTerminalState())
			require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
			require.Equal(t, int64(0), tk.(DispatchedNodeTracker).LastDispatchedNodeID())
			require.False(t, tk.(globalTask.PendingWorkerDropChecker).HasPendingWorkerDrop())
		})
	}

	t.Run("Clustering/doAnalyze_skipped_on_cancel_during_analyzing_save", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		realCatalog := datacoord.NewCatalog(kv, "")
		analyzeMeta, err := analyze.NewAnalyzeMeta(ctx, realCatalog)
		require.NoError(t, err)

		var tk *ClusteringCompactionTask
		taskCatalog := mocks.NewGenericCatalog(t)
		taskCatalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
			return ct.GetState() == datapb.CompactionTaskState_analyzing && ct.GetAnalyzeTaskID() == 6610
		})).RunAndReturn(mocks.OnSaved(func(context.Context, *datapb.CompactionTask) error {
			tk.Cancel()
			return nil
		})).Once()
		taskCatalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
			return ct.GetState() == datapb.CompactionTaskState_failed && ct.GetNodeID() == meta.NullNodeID
		})).Return(nil).Once()
		taskMeta := NewCompactionTaskMetaOverCatalog(taskCatalog)

		mt := NewMockCompactionMeta(t)
		// Strict mock scheduler: analyzeScheduler.Enqueue MUST NOT be called (0 times)!
		analyzeSched := globalTask.NewMockGlobalScheduler(t)

		tk = NewClusteringCompactionTask(&datapb.CompactionTask{
			PlanID:             661,
			CollectionID:       1,
			PartitionID:        10,
			Channel:            "ch-analyze-save-barrier",
			Type:               datapb.CompactionType_ClusteringCompaction,
			State:              datapb.CompactionTaskState_pipelining,
			NodeID:             0,
			AnalyzeTaskID:      6610,
			InputSegments:      []int64{200},
			Schema:             newTestCancelSchema(),
			ClusteringKeyField: &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, IsClusteringKey: true},
		}, nil, mt, taskMeta, nil, analyzeMeta, nil, nil, nil, analyzeSched, index.NewTestVersionManager())

		tk.CreateTaskOnWorker(9, session.NewMockCluster(t), taskcommon.Resource{})
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
		at := analyzeMeta.GetTask(6610)
		require.NotNil(t, at)
		require.Equal(t, indexpb.JobState_JobStateFailed, at.GetState())
	})
}

func TestCompactionTasks_CanceledResultNotFoundCallsDropOnceThroughScheduler(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)

	for idx, kind := range allCancelTaskKinds() {
		t.Run(string(kind), func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			taskMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

			planID := int64(670 + idx)
			const nodeID int64 = 8
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{}).Maybe()
			cluster.EXPECT().QueryCompaction(nodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				Return(nil, merr.WrapErrCompactionResultNotFound("lost")).Once()
			// DropCompaction MUST be invoked EXACTLY ONCE across QueryTaskOnWorker + DropTaskOnWorkerWithError!
			cluster.EXPECT().DropCompaction(nodeID, planID).Return(nil).Once()

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        planID,
				TriggerID:     7,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-single-drop",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        nodeID,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
			sched.Enqueue(tk)
			sched.Start()
			defer sched.Stop()

			remover := sched.(globalTask.PendingTaskRemover)
			require.Eventually(t, func() bool {
				return !remover.HasTask(planID)
			}, 5*time.Second, 5*time.Millisecond)

			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())

			// Verify persisted KV also cleared NodeID to NullNodeID.
			reloadedMeta, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			tasks := reloadedMeta.GetCompactionTasksByTriggerID(7)
			require.Len(t, tasks, 1)
			require.Equal(t, datapb.CompactionTaskState_failed, tasks[0].GetState())
			require.Equal(t, int64(meta.NullNodeID), tasks[0].GetNodeID())
		})

		t.Run(string(kind)+"/retry_after_first_failed_save_error_still_drops_once", func(t *testing.T) {
			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

			planID := int64(680 + idx)
			const nodeID int64 = 8
			catalog := mocks.NewGenericCatalog(t)
			// Tick 1: PromoteCanceledFailed save fails transiently AFTER DropCompaction succeeded.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_failed
			})).Return(errors.New("etcd blip")).Once()
			// Tick 2: PromoteCanceledFailed save succeeds.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_failed
			})).Return(nil).Once()
			// DropTaskOnWorkerWithError clears NodeID to NullNodeID.
			catalog.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetNodeID() == meta.NullNodeID
			})).Return(nil).Once()
			taskMeta := NewCompactionTaskMetaOverCatalog(catalog)

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(nodeID, &datapb.CompactionStateRequest{PlanID: planID}).
				Return(nil, merr.WrapErrCompactionResultNotFound("lost")).Twice()
			// DropCompaction MUST be called EXACTLY ONCE across both Query retries AND DropTaskOnWorkerWithError!
			cluster.EXPECT().DropCompaction(nodeID, planID).Return(nil).Once()

			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        planID,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-single-drop-save-retry",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        nodeID,
				InputSegments: []int64{200},
			}, mt, taskMeta, nil, nil, nil)
			tk.(globalTask.Cancelable).Cancel()

			// Tick 1: Drop succeeds, failed save errors -> keeps executing with workerDropConfirmed=true.
			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())

			// Tick 2: Query returns ErrCompactionResultNotFound again -> skips duplicate DropCompaction, persists failed.
			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())

			// Tick 3: DropTaskOnWorkerWithError skips duplicate DropCompaction and clears NodeID.
			require.NoError(t, tk.(globalTask.DropConfirmable).DropTaskOnWorkerWithError(cluster))
			require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
		})
	}
}

func TestCompactionTasks_TwoPhaseDispatch_PrevNodeVerificationAndAdoption(t *testing.T) {
	paramtable.Init()

	for idx, kind := range allCancelTaskKinds() {
		t.Run(string(kind)+"/crash_after_intent_save_before_create_retries_healthy_task", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			planID := int64(710 + idx)

			// Process 1: Persisted (pipelining, NodeID=9) right before crash (CreateCompaction never sent).
			cat1 := datacoord.NewCatalog(kv, "")
			tm1, err := NewCompactionTaskMeta(ctx, cat1)
			require.NoError(t, err)
			persisted := &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              11,
				CollectionID:           1,
				PartitionID:            10,
				Channel:                "ch-intent-crash",
				State:                  datapb.CompactionTaskState_pipelining,
				NodeID:                 9,
				InputSegments:          []int64{200},
				Schema:                 newTestCancelSchema(),
				Pos:                    &msgpb.MsgPosition{Timestamp: 100},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7000, End: 7010},
			}
			_ = buildCancelTestTask(t, kind, persisted, NewMockCompactionMeta(t), tm1, nil, nil, nil)
			require.NoError(t, tm1.SaveCompactionTask(ctx, persisted))

			// Process 2: Reload from KV; persisted state must still be pipelining + NodeID=9.
			cat2 := datacoord.NewCatalog(kv, "")
			tm2, err := NewCompactionTaskMeta(ctx, cat2)
			require.NoError(t, err)
			reloaded := tm2.GetCompactionTasksByTriggerID(11)
			require.Len(t, reloaded, 1)
			require.Equal(t, datapb.CompactionTaskState_pipelining, reloaded[0].GetState())
			require.Equal(t, int64(9), reloaded[0].GetNodeID())

			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)
			tk := buildCancelTestTask(t, kind, reloaded[0], mt, tm2, alloc, nil, nil)

			// Node 9 never received plan -> returns bare failed -> Drop(9) confirmed -> clears NodeID
			// -> dispatches cleanly to Node 10 (never permanently failed!).
			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_failed}, nil).Once()
			cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()
			cluster.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

			tk.CreateTaskOnWorker(10, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(10), tk.GetTaskProto().GetNodeID())
		})

		t.Run(string(kind)+"/ambiguous_create_timeout_undelivered_retries_and_succeeds", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)

			planID := int64(720 + idx)
			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        planID,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-ambig-retry",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        meta.NullNodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, tm, alloc, nil, nil)

			cluster := session.NewMockCluster(t)
			// Attempt 1: CreateCompaction(9) times out ambiguously -> keeps (pipelining, 9) for verification.
			cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
				Return(context.DeadlineExceeded).Once()
			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.Init, tk.GetTaskState())

			// Attempt 2: Node 9 reports bare failed (never delivered) -> Drop(9) -> clears NodeID -> dispatches to 10!
			cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_failed}, nil).Once()
			cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()
			cluster.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			tk.CreateTaskOnWorker(10, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(10), tk.GetTaskProto().GetNodeID())
		})

		t.Run(string(kind)+"/ambiguous_create_timeout_but_worker_accepted_adopts_without_double_dispatch", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt, alloc)

			planID := int64(730 + idx)
			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        planID,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-ambig-adopt",
				State:         datapb.CompactionTaskState_pipelining,
				NodeID:        meta.NullNodeID,
				InputSegments: []int64{200},
				Schema:        newTestCancelSchema(),
				Pos:           &msgpb.MsgPosition{Timestamp: 100},
			}, mt, tm, alloc, nil, nil)

			cluster := session.NewMockCluster(t)
			// Attempt 1: CreateCompaction(9) timed out on RPC, but Node 9 actually accepted it.
			cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
				Return(context.DeadlineExceeded).Once()
			tk.CreateTaskOnWorker(9, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())

			// Attempt 2: QueryCompaction(9) returns executing -> MUST adopt (executing, 9) and NEVER call CreateCompaction(10)!
			cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_executing}, nil).Once()
			tk.CreateTaskOnWorker(10, cluster, taskcommon.Resource{})
			require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk.GetTaskState())
		})

		t.Run(string(kind)+"/confirmed_executing_task_real_worker_failed_still_fails", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)

			mt := NewMockCompactionMeta(t)
			mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

			planID := int64(740 + idx)
			tk := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:        planID,
				CollectionID:  1,
				PartitionID:   10,
				Channel:       "ch-real-fail",
				State:         datapb.CompactionTaskState_executing,
				NodeID:        9,
				InputSegments: []int64{200},
			}, mt, tm, nil, nil, nil)

			cluster := session.NewMockCluster(t)
			cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_failed}, nil).Once()

			tk.QueryTaskOnWorker(cluster)
			require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
			require.Equal(t, taskcommon.Failed, tk.GetTaskState())
		})

		t.Run(string(kind)+"/phase2_executing_save_failure_independent_reload_adopts_completed_without_double_dispatch", func(t *testing.T) {
			ctx := context.Background()
			kv := meta.NewMetaMemoryKV()
			realCat1 := datacoord.NewCatalog(kv, "")

			// Intercept catalog: allow Phase 1 (pipelining + NodeID=9), fail Phase 2 (executing + NodeID=9).
			wrappedCat := mocks.NewGenericCatalog(t)
			wrappedCat.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_pipelining && ct.GetNodeID() == 9
			})).RunAndReturn(mocks.OnSaved(func(ctx context.Context, ct *datapb.CompactionTask) error {
				return realCat1.Update(ctx, metastore.SaveCompactionTask(ct))
			})).Once()
			wrappedCat.EXPECT().Update(mock.Anything, matchCompactionSave(func(ct *datapb.CompactionTask) bool {
				return ct.GetState() == datapb.CompactionTaskState_executing && ct.GetNodeID() == 9
			})).Return(errors.New("etcd blip on phase2 executing save")).Once()
			tm1 := NewCompactionTaskMetaOverCatalog(wrappedCat)

			mt1 := NewMockCompactionMeta(t)
			mt1.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt1.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			alloc1 := allocator.NewMockAllocator(t)
			stubBuildRequestForCancel(t, kind, mt1, alloc1)

			planID := int64(750 + idx)
			tk1 := buildCancelTestTask(t, kind, &datapb.CompactionTask{
				PlanID:                 planID,
				TriggerID:              12,
				CollectionID:           1,
				PartitionID:            10,
				Channel:                "ch-phase2-reload",
				State:                  datapb.CompactionTaskState_pipelining,
				NodeID:                 meta.NullNodeID,
				InputSegments:          []int64{200},
				Schema:                 newTestCancelSchema(),
				Pos:                    &msgpb.MsgPosition{Timestamp: 100},
				PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7500, End: 7510},
			}, mt1, tm1, alloc1, nil, nil)

			cluster1 := session.NewMockCluster(t)
			cluster1.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
			tk1.CreateTaskOnWorker(9, cluster1, taskcommon.Resource{})
			// In-memory promoted to executing even though Phase 2 KV save failed.
			require.Equal(t, datapb.CompactionTaskState_executing, tk1.GetTaskProto().GetState())

			// Process 2: Simulate crash + independent KV reload -> KV still holds (pipelining, NodeID=9).
			tm2, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
			require.NoError(t, err)
			reloaded := tm2.GetCompactionTasksByTriggerID(12)
			require.Len(t, reloaded, 1)
			require.Equal(t, datapb.CompactionTaskState_pipelining, reloaded[0].GetState())
			require.Equal(t, int64(9), reloaded[0].GetNodeID())

			mt2 := NewMockCompactionMeta(t)
			mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
			mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			tk2 := buildCancelTestTask(t, kind, reloaded[0], mt2, tm2, nil, nil, nil)

			// Strict cluster2: Node 9 already completed the plan -> VerifyPrevWorker adopts (executing, 9)
			// with ZERO calls to CreateCompaction!
			cluster2 := session.NewMockCluster(t)
			cluster2.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
				Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_completed}, nil).Once()

			verifier := tk2.(globalTask.PrevWorkerVerifier)
			require.True(t, verifier.HasPrevWorkerToVerify())
			require.True(t, verifier.VerifyPrevWorker(cluster2))
			require.Equal(t, datapb.CompactionTaskState_executing, tk2.GetTaskProto().GetState())
			require.Equal(t, int64(9), tk2.GetTaskProto().GetNodeID())
			require.Equal(t, taskcommon.InProgress, tk2.GetTaskState())
		})

		t.Run(string(kind)+"/P2-1_r8_phase2_save_failure_real_FailStatus_vs_bare_failed_vs_completed_through_scheduler", func(t *testing.T) {
			paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
			defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
			paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
			defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

			// Subcase A: Real worker failure with non-retryable FailStatus -> adopted into
			// runningTasks, QueryTaskOnWorker persists failure reason, DropCompaction confirms,
			// 0 re-dispatches to CreateCompaction!
			t.Run("non_retryable_FailStatus_adopted_preserves_reason_0_redispatch", func(t *testing.T) {
				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()
				realCat := datacoord.NewCatalog(kv, "")
				planID := int64(760 + idx)

				// Persist Phase 1 intent (simulating Phase 2 executing save failure + crash).
				tm1, err := NewCompactionTaskMeta(ctx, realCat)
				require.NoError(t, err)
				persisted := &datapb.CompactionTask{
					PlanID:                 planID,
					TriggerID:              13,
					CollectionID:           1,
					PartitionID:            10,
					Channel:                "ch-p2-1-real-fail",
					State:                  datapb.CompactionTaskState_pipelining,
					NodeID:                 9,
					InputSegments:          []int64{200},
					Schema:                 newTestCancelSchema(),
					Pos:                    &msgpb.MsgPosition{Timestamp: 100},
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7600, End: 7610},
				}
				_ = buildCancelTestTask(t, kind, persisted, NewMockCompactionMeta(t), tm1, nil, nil, nil)
				require.NoError(t, tm1.SaveCompactionTask(ctx, persisted))

				// Independent reload.
				tm2, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
				require.NoError(t, err)
				reloaded := tm2.GetCompactionTasksByTriggerID(13)
				require.Len(t, reloaded, 1)

				mt2 := NewMockCompactionMeta(t)
				mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				tk2 := buildCancelTestTask(t, kind, reloaded[0], mt2, tm2, nil, nil, nil)

				failStatus := merr.Status(merr.WrapErrIllegalCompactionPlan("corrupt input binlog"))
				// Strict cluster: ample slots exist, yet CreateCompaction MUST NEVER be called!
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
					10: {NodeID: 10, AvailableSlots: 8},
				}).Maybe()
				// Call 1: VerifyPrevWorker observes non-retryable FailStatus -> adopts (executing, 9).
				// Call 2: QueryTaskOnWorker observes non-retryable FailStatus -> persists failed + reason.
				cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
					Return(&datapb.CompactionPlanResult{
						PlanID:     planID,
						State:      datapb.CompactionTaskState_failed,
						FailStatus: failStatus,
					}, nil).Twice()
				cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()

				sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
				sched.Enqueue(tk2)
				sched.Start()
				defer sched.Stop()

				remover := sched.(globalTask.PendingTaskRemover)
				require.Eventually(t, func() bool {
					return !remover.HasTask(planID)
				}, 5*time.Second, 10*time.Millisecond)

				require.Equal(t, datapb.CompactionTaskState_failed, tk2.GetTaskProto().GetState())
				require.Contains(t, tk2.GetTaskProto().GetFailReason(), "corrupt input binlog")
				require.Equal(t, int64(meta.NullNodeID), tk2.GetTaskProto().GetNodeID())
			})

			// Subcase B: Bare failed (FailStatus == nil, worker never had plan) -> VerifyPrevWorker
			// confirms Drop(9), clears NodeID, and scheduler dispatches cleanly to Node 10!
			t.Run("bare_failed_nil_FailStatus_drops_and_redispatches", func(t *testing.T) {
				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()
				realCat := datacoord.NewCatalog(kv, "")
				planID := int64(770 + idx)

				tm1, err := NewCompactionTaskMeta(ctx, realCat)
				require.NoError(t, err)
				persisted := &datapb.CompactionTask{
					PlanID:                 planID,
					TriggerID:              14,
					CollectionID:           1,
					PartitionID:            10,
					Channel:                "ch-p2-1-bare-fail",
					State:                  datapb.CompactionTaskState_pipelining,
					NodeID:                 9,
					InputSegments:          []int64{200},
					Schema:                 newTestCancelSchema(),
					Pos:                    &msgpb.MsgPosition{Timestamp: 100},
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7700, End: 7710},
				}
				_ = buildCancelTestTask(t, kind, persisted, NewMockCompactionMeta(t), tm1, nil, nil, nil)
				require.NoError(t, tm1.SaveCompactionTask(ctx, persisted))

				tm2, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
				require.NoError(t, err)
				reloaded := tm2.GetCompactionTasksByTriggerID(14)
				require.Len(t, reloaded, 1)

				mt2 := NewMockCompactionMeta(t)
				mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				alloc2 := allocator.NewMockAllocator(t)
				stubBuildRequestForCancel(t, kind, mt2, alloc2)
				tk2 := buildCancelTestTask(t, kind, reloaded[0], mt2, tm2, alloc2, nil, nil)

				dispatched := make(chan struct{})
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
					10: {NodeID: 10, AvailableSlots: 8},
				}).Maybe()
				cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
					Return(&datapb.CompactionPlanResult{
						PlanID: planID,
						State:  datapb.CompactionTaskState_failed,
					}, nil).Once()
				cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()
				cluster.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).
					RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
						close(dispatched)
						return nil
					}).Once()
				cluster.EXPECT().QueryCompaction(int64(10), &datapb.CompactionStateRequest{PlanID: planID}).
					Return(&datapb.CompactionPlanResult{PlanID: planID, State: datapb.CompactionTaskState_executing}, nil).Maybe()

				sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
				sched.Enqueue(tk2)
				sched.Start()
				defer sched.Stop()

				select {
				case <-dispatched:
				case <-time.After(5 * time.Second):
					t.Fatal("timed out waiting for redispatch after bare failed cleared prevNodeID")
				}
				require.Eventually(t, func() bool {
					return tk2.GetTaskProto().GetState() == datapb.CompactionTaskState_executing &&
						tk2.GetTaskProto().GetNodeID() == 10
				}, 5*time.Second, 10*time.Millisecond)
			})

			// Subcase C: Worker already completed on prevNodeID -> scheduler adopts without
			// CreateCompaction, runs QueryTaskOnWorker to handle result, and confirms Drop(9)!
			t.Run("completed_adopted_through_scheduler_commits_and_drops_0_redispatch", func(t *testing.T) {
				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()
				realCat := datacoord.NewCatalog(kv, "")
				planID := int64(780 + idx)

				tm1, err := NewCompactionTaskMeta(ctx, realCat)
				require.NoError(t, err)
				persisted := &datapb.CompactionTask{
					PlanID:                 planID,
					TriggerID:              15,
					CollectionID:           1,
					PartitionID:            10,
					Channel:                "ch-p2-1-completed-adopt",
					State:                  datapb.CompactionTaskState_pipelining,
					NodeID:                 9,
					InputSegments:          []int64{200},
					Schema:                 newTestCancelSchema(),
					Pos:                    &msgpb.MsgPosition{Timestamp: 100},
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7800, End: 7810},
				}
				_ = buildCancelTestTask(t, kind, persisted, NewMockCompactionMeta(t), tm1, nil, nil, nil)
				require.NoError(t, tm1.SaveCompactionTask(ctx, persisted))

				tm2, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
				require.NoError(t, err)
				reloaded := tm2.GetCompactionTasksByTriggerID(15)
				require.Len(t, reloaded, 1)

				mt2 := NewMockCompactionMeta(t)
				mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
				if kind == kindL0 {
					mt2.EXPECT().CompactionContext().Return(ctx).Maybe()
					mt2.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
					mt2.EXPECT().RecomputeCompactionDataView(mock.Anything, mock.Anything).Return().Once()
				} else {
					mt2.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
						Return([]*meta.SegmentInfo{}, nil).Once()
					if kind != kindClustering {
						mt2.EXPECT().RecomputeCompactionDataView(mock.Anything, mock.Anything).Return().Once()
					}
				}
				tk2 := buildCancelTestTask(t, kind, reloaded[0], mt2, tm2, nil, nil, nil)

				// Strict cluster: 0 CreateCompaction calls; VerifyPrevWorker adopts completed,
				// QueryTaskOnWorker processes completed result, DropCompaction(9) confirms!
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QuerySlot().Return(map[int64]*session.WorkerSlots{
					10: {NodeID: 10, AvailableSlots: 8},
				}).Maybe()
				completedResult := &datapb.CompactionPlanResult{
					PlanID: planID,
					State:  datapb.CompactionTaskState_completed,
					Segments: []*datapb.CompactionSegment{
						{SegmentID: 7801, NumOfRows: 100},
					},
				}
				cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
					Return(completedResult, nil).Twice()
				cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()

				sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
				sched.Enqueue(tk2)
				sched.Start()
				defer sched.Stop()

				remover := sched.(globalTask.PendingTaskRemover)
				require.Eventually(t, func() bool {
					return !remover.HasTask(planID)
				}, 5*time.Second, 10*time.Millisecond)

				state := tk2.GetTaskProto().GetState()
				require.True(t,
					state == datapb.CompactionTaskState_meta_saved ||
						state == datapb.CompactionTaskState_indexing ||
						state == datapb.CompactionTaskState_statistic ||
						state == datapb.CompactionTaskState_completed,
					"adopted completed plan must advance to post-result state, got %s", state)
				require.Equal(t, int64(meta.NullNodeID), tk2.GetTaskProto().GetNodeID())
			})
		})
	}

	t.Run("Clustering/P2-1_r9_retry_2_of_3_confirms_drop_then_dispatches_3rd_retry_without_double_count", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
		mt.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
			Return([]*meta.SegmentInfo{}, nil).Once()
		alloc := allocator.NewMockAllocator(t)
		stubBuildRequestForCancel(t, kindClustering, mt, alloc)

		const planID int64 = 795
		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-clustering-retry-2of3",
			State:         datapb.CompactionTaskState_executing,
			NodeID:        9,
			RetryTimes:    2,
			InputSegments: []int64{200},
			Schema:        newTestCancelSchema(),
		}, mt, tm, alloc, nil, nil).(*ClusteringCompactionTask)
		tk.maxRetryTimes = 3

		retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
			return map[int64]*session.WorkerSlots{
				10: {NodeID: 10, AvailableSlots: 16},
			}
		}).Maybe()
		// Node 9 reports retryable OOM at RetryTimes=2/3 -> QueryTaskOnWorker confirms Drop(9),
		// atomically persists (pipelining, NullNodeID, RetryTimes=3), then scheduler dispatches
		// the approved 3rd retry directly to Node 10 where it completes!
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:     planID,
				State:      datapb.CompactionTaskState_failed,
				FailStatus: retryableOOM,
			}, nil).Once()
		var retryTimesAtDispatch atomic.Int32
		cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()
		cluster.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
				retryTimesAtDispatch.Store(tk.GetTaskProto().GetRetryTimes())
				return nil
			}).Once()
		cluster.EXPECT().QueryCompaction(int64(10), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:   planID,
				State:    datapb.CompactionTaskState_completed,
				Segments: []*datapb.CompactionSegment{{SegmentID: 7951, NumOfRows: 100}},
			}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(10), planID).Return(nil).Once()

		sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
		sched.Enqueue(tk)
		sched.Start()
		defer sched.Stop()

		remover := sched.(globalTask.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(planID)
		}, 5*time.Second, 10*time.Millisecond)

		require.Equal(t, int32(3), retryTimesAtDispatch.Load(), "3rd retry must dispatch with RetryTimes=3")
		require.Equal(t, int32(0), tk.GetTaskProto().GetRetryTimes(), "advancing to statistic resets RetryTimes atomically")
		require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
	})

	t.Run("Clustering/P2-1_r9_repeated_create_timeout_with_worker_OOM_bounds_RetryTimes_and_terminates", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		alloc := allocator.NewMockAllocator(t)
		stubBuildRequestForCancel(t, kindClustering, mt, alloc)

		const planID int64 = 796
		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-clustering-timeout-oom",
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			RetryTimes:    0,
			InputSegments: []int64{200},
			Schema:        newTestCancelSchema(),
		}, mt, tm, alloc, nil, nil).(*ClusteringCompactionTask)
		tk.maxRetryTimes = 2

		retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
		var createCalls atomic.Int32
		var dropCalls atomic.Int32
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
			return map[int64]*session.WorkerSlots{
				9: {NodeID: 9, AvailableSlots: 16},
			}
		}).Maybe()
		// Every CreateCompaction times out on RPC while the worker actually accepts
		// and quickly fails with retryable OOM! VerifyPrevWorker MUST adopt the
		// real FailStatus so QueryTaskOnWorker increments RetryTimes 0->1->2 and
		// terminates as failed on the 3rd OOM (3 total creates, never infinite).
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
				createCalls.Add(1)
				return context.DeadlineExceeded
			}).Times(3)
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:     planID,
				State:      datapb.CompactionTaskState_failed,
				FailStatus: retryableOOM,
			}, nil).Times(6) // 2 queries per attempt: VerifyPrevWorker + QueryTaskOnWorker
		cluster.EXPECT().DropCompaction(int64(9), planID).
			RunAndReturn(func(int64, int64) error {
				dropCalls.Add(1)
				return nil
			}).Times(3)

		sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
		sched.Enqueue(tk)
		sched.Start()
		defer sched.Stop()

		remover := sched.(globalTask.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(planID)
		}, 5*time.Second, 10*time.Millisecond)

		require.Equal(t, int32(3), createCalls.Load(), "must attempt initial + 2 retries and never loop infinitely")
		require.Equal(t, int32(3), dropCalls.Load())
		require.Equal(t, int32(2), tk.GetTaskProto().GetRetryTimes())
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		require.Contains(t, tk.GetTaskProto().GetFailReason(), "mem allocate failed")
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
	})

	t.Run("Clustering/P2-1_r10_sub1a_retry_2_of_3_OOM_drop_timeout_skips_Query_and_dispatches_3rd_retry", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
		mt.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
			Return([]*meta.SegmentInfo{}, nil).Once()
		alloc := allocator.NewMockAllocator(t)
		stubBuildRequestForCancel(t, kindClustering, mt, alloc)

		const planID int64 = 797
		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-clustering-oom-drop-timeout",
			State:         datapb.CompactionTaskState_executing,
			NodeID:        9,
			RetryTimes:    2,
			InputSegments: []int64{200},
			Schema:        newTestCancelSchema(),
		}, mt, tm, alloc, nil, nil).(*ClusteringCompactionTask)
		tk.maxRetryTimes = 3

		retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
		var drop9Attempts atomic.Int32
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
			return map[int64]*session.WorkerSlots{
				10: {NodeID: 10, AvailableSlots: 16},
			}
		}).Maybe()
		// Strict .Once() on QueryCompaction(9): after requeue persists and Drop(9)
		// times out (having deleted DN entry), VerifyPrevWorker MUST skip Query(9)
		// (never failing early on bare failed) and only confirm idempotent Drop(9)!
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:     planID,
				State:      datapb.CompactionTaskState_failed,
				FailStatus: retryableOOM,
			}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(9), planID).RunAndReturn(func(int64, int64) error {
			if drop9Attempts.Add(1) == 1 {
				return context.DeadlineExceeded
			}
			return nil
		}).Times(2)
		var retryTimesAtDispatch atomic.Int32
		cluster.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
				retryTimesAtDispatch.Store(tk.GetTaskProto().GetRetryTimes())
				return nil
			}).Once()
		cluster.EXPECT().QueryCompaction(int64(10), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:   planID,
				State:    datapb.CompactionTaskState_completed,
				Segments: []*datapb.CompactionSegment{{SegmentID: 7971, NumOfRows: 100}},
			}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(10), planID).Return(nil).Once()

		sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
		sched.Enqueue(tk)
		sched.Start()
		defer sched.Stop()

		remover := sched.(globalTask.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(planID)
		}, 5*time.Second, 10*time.Millisecond)

		require.Equal(t, int32(2), drop9Attempts.Load())
		require.Equal(t, int32(3), retryTimesAtDispatch.Load(), "must not double-count RetryTimes after Drop timeout")
		require.Equal(t, int32(0), tk.GetTaskProto().GetRetryTimes(), "advancing to statistic resets RetryTimes atomically")
		require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
	})

	t.Run("Clustering/P2-1_r10_sub1b_pre_clear_restart_recovers_counted_requeue_and_dispatches_3rd_retry", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		realCat := datacoord.NewCatalog(kv, "")

		const planID int64 = 798
		// Intercept Process 1 catalog: allow first requeue save (pipelining, NodeID=9, RetryTimes=3, marker),
		// fail the second save (clearing NodeID to NullNodeID) to simulate crash right after Drop!
		failingCat := mocks.NewGenericCatalog(t)
		failingCat.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).RunAndReturn(realCat.List).Maybe()
		var clearSaveFailed atomic.Bool
		failingCat.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).RunAndReturn(mocks.OnSaved(func(ctx context.Context, task *datapb.CompactionTask) error {
			if task.GetState() == datapb.CompactionTaskState_pipelining && task.GetNodeID() == meta.NullNodeID {
				clearSaveFailed.Store(true)
				return merr.WrapErrIoFailed("etcd", errors.New("crash before NodeID clear"))
			}
			return realCat.Update(ctx, metastore.SaveCompactionTask(task))
		})).Maybe()

		tm1, err := NewCompactionTaskMeta(ctx, failingCat)
		require.NoError(t, err)
		mt1 := NewMockCompactionMeta(t)
		mt1.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt1.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

		tk1 := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              28,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-clustering-pre-clear-restart",
			State:                  datapb.CompactionTaskState_executing,
			NodeID:                 9,
			RetryTimes:             2,
			InputSegments:          []int64{200},
			Schema:                 newTestCancelSchema(),
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 7980, End: 7990},
		}, mt1, tm1, nil, nil, nil).(*ClusteringCompactionTask)
		tk1.maxRetryTimes = 3

		retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
		cluster1 := session.NewMockCluster(t)
		cluster1.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:     planID,
				State:      datapb.CompactionTaskState_failed,
				FailStatus: retryableOOM,
			}, nil).Once()
		cluster1.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()

		tk1.QueryTaskOnWorker(cluster1)
		require.True(t, clearSaveFailed.Load(), "clear NodeID save must have been attempted and failed")

		// Process 2: Independent KV reload sees (pipelining, NodeID=9, RetryTimes=3, clusteringRetryRequeueMarker).
		tm2, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		reloaded := tm2.GetCompactionTasksByTriggerID(28)
		require.Len(t, reloaded, 1)
		require.Equal(t, datapb.CompactionTaskState_pipelining, reloaded[0].GetState())
		require.Equal(t, int64(9), reloaded[0].GetNodeID())
		require.Equal(t, int32(3), reloaded[0].GetRetryTimes())
		require.Equal(t, clusteringRetryRequeueMarker, reloaded[0].GetFailReason())

		mt2 := NewMockCompactionMeta(t)
		mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
		mt2.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
			Return([]*meta.SegmentInfo{}, nil).Once()
		alloc2 := allocator.NewMockAllocator(t)
		stubBuildRequestForCancel(t, kindClustering, mt2, alloc2)

		tk2 := buildCancelTestTask(t, kindClustering, reloaded[0], mt2, tm2, alloc2, nil, nil).(*ClusteringCompactionTask)
		tk2.maxRetryTimes = 3

		// Strict cluster2: 0 QueryCompaction calls on node 9! Confirms idempotent Drop(9),
		// clears NodeID, dispatches 3rd retry to node 10, and completes!
		cluster2 := session.NewMockCluster(t)
		cluster2.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
			return map[int64]*session.WorkerSlots{
				10: {NodeID: 10, AvailableSlots: 16},
			}
		}).Maybe()
		var retryTimesAtDispatch atomic.Int32
		cluster2.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()
		cluster2.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
				retryTimesAtDispatch.Store(tk2.GetTaskProto().GetRetryTimes())
				return nil
			}).Once()
		cluster2.EXPECT().QueryCompaction(int64(10), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:   planID,
				State:    datapb.CompactionTaskState_completed,
				Segments: []*datapb.CompactionSegment{{SegmentID: 7981, NumOfRows: 100}},
			}, nil).Once()
		cluster2.EXPECT().DropCompaction(int64(10), planID).Return(nil).Once()

		sched2 := globalTask.NewGlobalTaskScheduler(ctx, cluster2)
		sched2.Enqueue(tk2)
		sched2.Start()
		defer sched2.Stop()

		remover := sched2.(globalTask.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(planID)
		}, 5*time.Second, 10*time.Millisecond)

		require.Equal(t, int32(3), retryTimesAtDispatch.Load(), "recovered 3rd retry must dispatch with RetryTimes=3")
		require.Equal(t, int32(0), tk2.GetTaskProto().GetRetryTimes(), "advancing to statistic resets RetryTimes atomically")
		require.Equal(t, datapb.CompactionTaskState_statistic, tk2.GetTaskProto().GetState())
		require.Equal(t, int64(meta.NullNodeID), tk2.GetTaskProto().GetNodeID())
	})

	t.Run("Clustering/P2-1_r10_sub2_rolling_upgrade_from_HEAD_KV_shape_does_not_double_count_RetryTimes", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

		for _, tc := range []struct {
			name             string
			planID           int64
			triggerID        int64
			initialRetry     int32
			expectedEndRetry int32
		}{
			{name: "RetryTimes_3_of_3_runs_3rd_retry", planID: 799, triggerID: 29, initialRetry: 3, expectedEndRetry: 3},
			{name: "RetryTimes_2_of_3_preserves_2", planID: 800, triggerID: 30, initialRetry: 2, expectedEndRetry: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()

				// Write legacy HEAD KV shape: (pipelining, NodeID=9, FailReason="", RetryTimes=initialRetry).
				tm1, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
				require.NoError(t, err)
				require.NoError(t, tm1.SaveCompactionTask(ctx, &datapb.CompactionTask{
					PlanID:                 tc.planID,
					TriggerID:              tc.triggerID,
					CollectionID:           1,
					PartitionID:            10,
					Channel:                "ch-clustering-head-upgrade",
					Type:                   datapb.CompactionType_ClusteringCompaction,
					State:                  datapb.CompactionTaskState_pipelining,
					NodeID:                 9,
					RetryTimes:             tc.initialRetry,
					FailReason:             "",
					InputSegments:          []int64{200},
					Schema:                 newTestCancelSchema(),
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 8000, End: 8010},
				}))

				// Independent reload under new PR binary.
				tm2, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
				require.NoError(t, err)
				reloaded := tm2.GetCompactionTasksByTriggerID(tc.triggerID)
				require.Len(t, reloaded, 1)

				mt2 := NewMockCompactionMeta(t)
				mt2.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt2.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				mt2.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Maybe()
				mt2.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
					Return([]*meta.SegmentInfo{}, nil).Once()
				alloc2 := allocator.NewMockAllocator(t)
				stubBuildRequestForCancel(t, kindClustering, mt2, alloc2)

				tk2 := buildCancelTestTask(t, kindClustering, reloaded[0], mt2, tm2, alloc2, nil, nil).(*ClusteringCompactionTask)
				tk2.maxRetryTimes = 3

				retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
					return map[int64]*session.WorkerSlots{
						10: {NodeID: 10, AvailableSlots: 16},
					}
				}).Maybe()
				// Legacy node 9 still holds retryable OOM FailStatus -> Case C confirms Drop(9),
				// clears NodeID WITHOUT incrementing RetryTimes again, and dispatches to node 10!
				cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: tc.planID}).
					Return(&datapb.CompactionPlanResult{
						PlanID:     tc.planID,
						State:      datapb.CompactionTaskState_failed,
						FailStatus: retryableOOM,
					}, nil).Once()
				var retryTimesAtDispatch atomic.Int32
				cluster.EXPECT().DropCompaction(int64(9), tc.planID).Return(nil).Once()
				cluster.EXPECT().CreateCompaction(int64(10), mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
					func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
						retryTimesAtDispatch.Store(tk2.GetTaskProto().GetRetryTimes())
						return nil
					}).Once()
				cluster.EXPECT().QueryCompaction(int64(10), &datapb.CompactionStateRequest{PlanID: tc.planID}).
					Return(&datapb.CompactionPlanResult{
						PlanID:   tc.planID,
						State:    datapb.CompactionTaskState_completed,
						Segments: []*datapb.CompactionSegment{{SegmentID: 8001, NumOfRows: 100}},
					}, nil).Once()
				cluster.EXPECT().DropCompaction(int64(10), tc.planID).Return(nil).Once()

				sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
				sched.Enqueue(tk2)
				sched.Start()
				defer sched.Stop()

				remover := sched.(globalTask.PendingTaskRemover)
				require.Eventually(t, func() bool {
					return !remover.HasTask(tc.planID)
				}, 5*time.Second, 10*time.Millisecond)

				require.Equal(t, tc.expectedEndRetry, retryTimesAtDispatch.Load(), "rolling upgrade must not double-count RetryTimes")
				require.Equal(t, int32(0), tk2.GetTaskProto().GetRetryTimes(), "advancing to statistic resets RetryTimes atomically")
				require.Equal(t, datapb.CompactionTaskState_statistic, tk2.GetTaskProto().GetState())
				require.Equal(t, int64(meta.NullNodeID), tk2.GetTaskProto().GetNodeID())
			})
		}
	})

	t.Run("Clustering/P2-1_r10_sub3_repeated_undelivered_create_timeouts_bare_failed_bounds_RetryTimes", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key, "10")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskScheduleInterval.Key)
		paramtable.Get().Save(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.TaskRetryBackoffInterval.Key)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		alloc := allocator.NewMockAllocator(t)
		stubBuildRequestForCancel(t, kindClustering, mt, alloc)

		const planID int64 = 801
		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-clustering-undelivered-timeout",
			State:         datapb.CompactionTaskState_pipelining,
			NodeID:        meta.NullNodeID,
			RetryTimes:    0,
			InputSegments: []int64{200},
			Schema:        newTestCancelSchema(),
		}, mt, tm, alloc, nil, nil).(*ClusteringCompactionTask)
		tk.maxRetryTimes = 2

		var createCalls atomic.Int32
		var dropCalls atomic.Int32
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QuerySlot().RunAndReturn(func() map[int64]*session.WorkerSlots {
			return map[int64]*session.WorkerSlots{
				9: {NodeID: 9, AvailableSlots: 16},
			}
		}).Maybe()
		// Every CreateCompaction times out before reaching the worker, so QueryCompaction
		// returns bare failed (FailStatus == nil). Case B confirms Drop(9), increments
		// RetryTimes 0 -> 1 -> 2, and terminates as failed on the 3rd undelivered timeout!
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
				createCalls.Add(1)
				return context.DeadlineExceeded
			}).Times(3)
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID: planID,
				State:  datapb.CompactionTaskState_failed,
			}, nil).Times(3)
		cluster.EXPECT().DropCompaction(int64(9), planID).
			RunAndReturn(func(int64, int64) error {
				dropCalls.Add(1)
				return nil
			}).Times(3)

		sched := globalTask.NewGlobalTaskScheduler(ctx, cluster)
		sched.Enqueue(tk)
		sched.Start()
		defer sched.Stop()

		remover := sched.(globalTask.PendingTaskRemover)
		require.Eventually(t, func() bool {
			return !remover.HasTask(planID)
		}, 5*time.Second, 10*time.Millisecond)

		require.Equal(t, int32(3), createCalls.Load(), "must attempt initial + 2 retries and never loop infinitely")
		require.Equal(t, int32(3), dropCalls.Load())
		require.Equal(t, int32(2), tk.GetTaskProto().GetRetryTimes())
		require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
		require.Equal(t, "clustering compaction dispatch failed: worker has no plan", tk.GetTaskProto().GetFailReason())
		require.Equal(t, int64(meta.NullNodeID), tk.GetTaskProto().GetNodeID())
	})

	t.Run("Clustering/P2-1_r10_concurrent_Process_never_resets_RetryTimes_incremented_by_QueryTaskOnWorker", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()

		enteredGetColl := make(chan struct{})
		releaseGetColl := make(chan struct{})
		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).RunAndReturn(func(context.Context, int64) (*meta.CollectionInfo, error) {
			close(enteredGetColl)
			<-releaseGetColl
			return &meta.CollectionInfo{ID: 1}, nil
		}).Once()

		const planID int64 = 802
		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:        planID,
			CollectionID:  1,
			PartitionID:   10,
			Channel:       "ch-clustering-concurrent-process",
			State:         datapb.CompactionTaskState_executing,
			NodeID:        9,
			RetryTimes:    2,
			InputSegments: []int64{200},
			Schema:        newTestCancelSchema(),
		}, mt, tm, nil, nil, nil).(*ClusteringCompactionTask)
		tk.handler = handler
		tk.maxRetryTimes = 3

		retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:     planID,
				State:      datapb.CompactionTaskState_failed,
				FailStatus: retryableOOM,
			}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()

		processDone := make(chan bool, 1)
		go func() {
			processDone <- tk.Process()
		}()

		// Wait until Process() is blocked inside handler.GetCollection.
		<-enteredGetColl

		// Concurrently run QueryTaskOnWorker: transitions executing -> (pipelining, NullNodeID, RetryTimes=3).
		tk.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
		require.Equal(t, int32(3), tk.GetTaskProto().GetRetryTimes())

		// Release Process() -> must NOT wipe RetryTimes back to 0!
		close(releaseGetColl)
		require.False(t, <-processDone)
		require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
		require.Equal(t, int32(3), tk.GetTaskProto().GetRetryTimes(),
			"concurrent Process() must never reset RetryTimes incremented by QueryTaskOnWorker")
	})

	t.Run("Clustering/P2-1_r11_processAnalyzing_post_lock_gap_never_wipes_new_round_RetryTimes", func(t *testing.T) {
		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		cat := datacoord.NewCatalog(kv, "")
		tm, err := NewCompactionTaskMeta(ctx, cat)
		require.NoError(t, err)
		am, err := analyze.NewAnalyzeMeta(ctx, cat)
		require.NoError(t, err)

		const (
			planID    int64 = 803
			analyzeID int64 = 8803
		)
		require.NoError(t, am.AddAnalyzeTask(&indexpb.AnalyzeTask{
			CollectionID:  1,
			PartitionID:   10,
			FieldID:       102,
			TaskID:        analyzeID,
			Version:       1,
			State:         indexpb.JobState_JobStateFinished,
			CentroidsFile: "centroids/8803",
		}))

		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		alloc := allocator.NewMockAllocator(t)
		stubBuildRequestForCancel(t, kindClustering, mt, alloc)

		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(&meta.CollectionInfo{ID: 1}, nil).Once()

		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              34,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-clustering-analyze-gap",
			State:                  datapb.CompactionTaskState_analyzing,
			NodeID:                 meta.NullNodeID,
			AnalyzeTaskID:          analyzeID,
			AnalyzeVersion:         0,
			RetryTimes:             2,
			InputSegments:          []int64{200},
			Schema:                 newTestCancelSchema(),
			ClusteringKeyField:     &schemapb.FieldSchema{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector},
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 8030, End: 8040},
		}, mt, tm, alloc, nil, am).(*ClusteringCompactionTask)
		tk.handler = handler
		tk.maxRetryTimes = 3

		// Pause Process() in the EXACT post-lock gap right AFTER processAnalyzing()
		// atomically persists (pipelining, AnalyzeVersion=1, RetryTimes=0) and
		// releases stateMu, BEFORE Process() finishes!
		advancedAndUnlocked := make(chan struct{})
		releaseProcess := make(chan struct{})
		var origProcessAnalyzing func(*ClusteringCompactionTask) (bool, error)
		defer mockey.Mock((*ClusteringCompactionTask).processAnalyzing).Origin(&origProcessAnalyzing).To(
			func(task *ClusteringCompactionTask) (bool, error) {
				updated, err := origProcessAnalyzing(task)
				if task == tk {
					close(advancedAndUnlocked)
					<-releaseProcess
				}
				return updated, err
			},
		).Build().UnPatch()

		processDone := make(chan bool, 1)
		go func() {
			processDone <- tk.Process()
		}()

		<-advancedAndUnlocked
		// Immediately after processAnalyzing(), state is pipelining and RetryTimes is atomically 0.
		require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
		require.Equal(t, int32(0), tk.GetTaskProto().GetRetryTimes())
		require.Equal(t, int64(1), tk.GetTaskProto().GetAnalyzeVersion())

		// While old Process() is paused after releasing stateMu, drive a FULL new round:
		// dispatch to node 9 -> worker returns retryable OOM -> RetryTimes becomes 1 in pipelining!
		retryableOOM := merr.Status(merr.SegcoreError(2034, "mem allocate failed"))
		cluster := session.NewMockCluster(t)
		cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:     planID,
				State:      datapb.CompactionTaskState_failed,
				FailStatus: retryableOOM,
			}, nil).Once()
		cluster.EXPECT().DropCompaction(int64(9), planID).Return(nil).Once()

		tk.CreateTaskOnWorker(9, cluster, tk.GetTaskResource())
		require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
		tk.QueryTaskOnWorker(cluster)
		require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
		require.Equal(t, int32(1), tk.GetTaskProto().GetRetryTimes())

		// Resume old Process() -> MUST NOT wipe the new round's RetryTimes=1 back to 0!
		close(releaseProcess)
		require.False(t, <-processDone)
		require.Equal(t, datapb.CompactionTaskState_pipelining, tk.GetTaskProto().GetState())
		require.Equal(t, int32(1), tk.GetTaskProto().GetRetryTimes(),
			"old Process() must never wipe new round RetryTimes=1 after processAnalyzing released stateMu")

		reloadedTM, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		tasks := reloadedTM.GetCompactionTasksByTriggerID(34)
		require.Len(t, tasks, 1)
		require.Equal(t, int32(1), tasks[0].GetRetryTimes())
	})

	t.Run("Clustering/P2-2_r11_cancel_after_Phase1_dispatch_marker_replaces_marker_with_CanceledChannelDropReason", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			cancelAt    string // "during_save", "during_create_reject", "after_phase1_before_query"
			planID      int64
			expectedErr error
		}{
			{name: "cancel_during_phase1_save", cancelAt: "during_save", planID: 804},
			{name: "cancel_during_create_definite_reject", cancelAt: "during_create_reject", planID: 805, expectedErr: merr.WrapErrParameterInvalidMsg("invalid")},
			{name: "cancel_after_phase1_before_recheck", cancelAt: "after_phase1_before_query", planID: 806},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()
				realCat := datacoord.NewCatalog(kv, "")

				var tk *ClusteringCompactionTask
				cat := mocks.NewGenericCatalog(t)
				cat.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).RunAndReturn(realCat.List).Maybe()
				var canceledOnce atomic.Bool
				cat.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).RunAndReturn(mocks.OnSaved(func(ctx context.Context, p *datapb.CompactionTask) error {
					err := realCat.Update(ctx, metastore.SaveCompactionTask(p))
					if err == nil && tc.cancelAt == "during_save" &&
						p.GetFailReason() == clusteringDispatchIntentMarker &&
						canceledOnce.CompareAndSwap(false, true) && tk != nil {
						tk.Cancel()
					}
					return err
				})).Maybe()

				tm, err := NewCompactionTaskMeta(ctx, cat)
				require.NoError(t, err)
				mt := NewMockCompactionMeta(t)
				mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				mt.EXPECT().GetHealthySegment(mock.Anything, mock.Anything).Return(&meta.SegmentInfo{
					SegmentInfo: &datapb.SegmentInfo{ID: 200, State: commonpb.SegmentState_Flushed},
				}).Maybe()
				mt.EXPECT().UpdateSegmentsInfo(mock.Anything, mock.Anything).Return(nil).Maybe()
				mt.EXPECT().SetSegmentsCompacting(mock.Anything, []int64{200}, false).Return().Once()
				alloc := allocator.NewMockAllocator(t)
				stubBuildRequestForCancel(t, kindClustering, mt, alloc)

				tk = buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
					PlanID:                 tc.planID,
					CollectionID:           1,
					PartitionID:            10,
					Channel:                "ch-clustering-marker-cancel",
					State:                  datapb.CompactionTaskState_pipelining,
					NodeID:                 meta.NullNodeID,
					InputSegments:          []int64{200},
					Schema:                 newTestCancelSchema(),
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: tc.planID * 10, End: tc.planID*10 + 5},
				}, mt, tm, alloc, nil, nil).(*ClusteringCompactionTask)

				cluster := session.NewMockCluster(t)
				switch tc.cancelAt {
				case "during_save":
					// CreateCompaction must NOT be called because Cancel() happened during Phase 1 Save.
					tk.CreateTaskOnWorker(9, cluster, tk.GetTaskResource())
				case "during_create_reject":
					cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
						RunAndReturn(func(int64, *datapb.CompactionPlan, int64, taskcommon.Resource) error {
							tk.Cancel()
							return tc.expectedErr
						}).Once()
					tk.CreateTaskOnWorker(9, cluster, tk.GetTaskResource())
				case "after_phase1_before_query":
					// CreateCompaction times out leaving (pipelining, 9, clusteringDispatchIntentMarker),
					// then Cancel() arrives -> CreateTaskOnWorker(NullNodeID) clears marker into executing
					// -> QueryTaskOnWorker sees failed -> PromoteCanceledFailed writes CanceledChannelDropReason.
					cluster.EXPECT().CreateCompaction(int64(9), mock.Anything, mock.Anything, mock.Anything).
						Return(context.DeadlineExceeded).Once()
					tk.CreateTaskOnWorker(9, cluster, tk.GetTaskResource())
					require.Equal(t, clusteringDispatchIntentMarker, tk.GetTaskProto().GetFailReason())

					tk.Cancel()
					tk.CreateTaskOnWorker(globalTask.NullNodeID, cluster, taskcommon.Resource{})
					require.Equal(t, datapb.CompactionTaskState_executing, tk.GetTaskProto().GetState())
					require.Empty(t, tk.GetTaskProto().GetFailReason(), "internal marker must be cleared on transition to executing")

					cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: tc.planID}).
						Return(&datapb.CompactionPlanResult{PlanID: tc.planID, State: datapb.CompactionTaskState_failed}, nil).Once()
					tk.QueryTaskOnWorker(cluster)
				}

				require.Equal(t, datapb.CompactionTaskState_failed, tk.GetTaskProto().GetState())
				require.Equal(t, CanceledChannelDropReason, tk.GetTaskProto().GetFailReason(),
					"failed state must carry CanceledChannelDropReason, never an internal marker")
				require.False(t, IsInternalFailReasonMarker(tk.GetTaskProto().GetFailReason()))

				require.True(t, tk.Clean())
				require.Equal(t, datapb.CompactionTaskState_cleaned, tk.GetTaskProto().GetState())
				require.Equal(t, CanceledChannelDropReason, tk.GetTaskProto().GetFailReason(),
					"cleaned state must carry CanceledChannelDropReason, never an internal marker")
			})
		}
	})

	t.Run("Clustering/P2_r12_delayed_Query_processMetaSaved_never_wipes_statistic_RetryTimes", func(t *testing.T) {
		origSort := Params.DataCoordCfg.EnableSortCompaction.SwapTempValue("true")
		defer Params.DataCoordCfg.EnableSortCompaction.SwapTempValue(origSort)

		ctx := context.Background()
		kv := meta.NewMetaMemoryKV()
		tm, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)

		const (
			planID    int64 = 807
			tmpSegID  int64 = 8071
			outSegID  int64 = 8072
			triggerID int64 = 35
		)
		mt := NewMockCompactionMeta(t)
		mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
		mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
		mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
		mt.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
			Return([]*meta.SegmentInfo{}, nil).Once()
		mt.EXPECT().GetSegment(mock.Anything, tmpSegID).Return(&meta.SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: tmpSegID, State: commonpb.SegmentState_Flushed, NumOfRows: 100},
		}).Maybe()
		mt.EXPECT().GetCompactionTo(tmpSegID).Return([]*meta.SegmentInfo{{
			SegmentInfo: &datapb.SegmentInfo{ID: outSegID, State: commonpb.SegmentState_Flushed, NumOfRows: 100},
		}}, true).Maybe()

		handler := meta.NewNMockHandler(t)
		handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(&meta.CollectionInfo{ID: 1}, nil).Times(2)

		tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
			PlanID:                 planID,
			TriggerID:              triggerID,
			CollectionID:           1,
			PartitionID:            10,
			Channel:                "ch-clustering-metasaved-race",
			State:                  datapb.CompactionTaskState_executing,
			NodeID:                 9,
			InputSegments:          []int64{200},
			Schema:                 newTestCancelSchema(),
			PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 8070, End: 8080},
		}, mt, tm, nil, nil, nil).(*ClusteringCompactionTask)
		tk.handler = handler
		tk.maxRetryTimes = 3

		// Intercept ONLY the first processMetaSaved call (from QueryTaskOnWorker)
		// right BEFORE it executes, while Process() runs freely through the real
		// processMetaSaved() and then hits a retryable stats read error!
		queryEnteredProcessMetaSaved := make(chan struct{})
		releaseQueryProcessMetaSaved := make(chan struct{})
		var interceptedQuery atomic.Bool
		var origProcessMetaSaved func(*ClusteringCompactionTask) (bool, error)
		defer mockey.Mock((*ClusteringCompactionTask).processMetaSaved).Origin(&origProcessMetaSaved).To(
			func(task *ClusteringCompactionTask) (bool, error) {
				if task == tk && interceptedQuery.CompareAndSwap(false, true) {
					close(queryEnteredProcessMetaSaved)
					<-releaseQueryProcessMetaSaved
				}
				return origProcessMetaSaved(task)
			},
		).Build().UnPatch()

		defer mockey.Mock((*ClusteringCompactionTask).regeneratePartitionStats).Return(
			merr.WrapErrIoFailed("partition_stats", errors.New("transient read failure")),
		).Build().UnPatch()

		cluster := session.NewMockCluster(t)
		cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: planID}).
			Return(&datapb.CompactionPlanResult{
				PlanID:   planID,
				State:    datapb.CompactionTaskState_completed,
				Segments: []*datapb.CompactionSegment{{SegmentID: tmpSegID, NumOfRows: 100}},
			}, nil).Once()

		// Step 1: QueryTaskOnWorker saves meta_saved and pauses before processMetaSaved().
		queryDone := make(chan struct{})
		go func() {
			defer close(queryDone)
			tk.QueryTaskOnWorker(cluster)
		}()
		<-queryEnteredProcessMetaSaved
		require.Equal(t, datapb.CompactionTaskState_meta_saved, tk.GetTaskProto().GetState())

		// Step 2: Process() advances meta_saved -> statistic (RetryTimes=0).
		require.False(t, tk.Process())
		require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
		require.Equal(t, int32(0), tk.GetTaskProto().GetRetryTimes())

		// Step 3: Second Process() runs processStats() -> regeneratePartitionStats fails with
		// retryable error -> persists RetryTimes=1 in KV while remaining in statistic.
		require.False(t, tk.Process())
		require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
		require.Equal(t, int32(1), tk.GetTaskProto().GetRetryTimes())

		// Step 4: Release old QueryTaskOnWorker's processMetaSaved() -> must be a no-op
		// because cur.GetState() != meta_saved; RetryTimes MUST remain 1 in memory and KV!
		close(releaseQueryProcessMetaSaved)
		<-queryDone

		require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
		require.Equal(t, int32(1), tk.GetTaskProto().GetRetryTimes(),
			"delayed QueryTaskOnWorker processMetaSaved must never reset statistic RetryTimes to 0")

		reloadedTM, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
		require.NoError(t, err)
		tasks := reloadedTM.GetCompactionTasksByTriggerID(triggerID)
		require.Len(t, tasks, 1)
		require.Equal(t, datapb.CompactionTaskState_statistic, tasks[0].GetState())
		require.Equal(t, int32(1), tasks[0].GetRetryTimes(),
			"KV must retain statistic RetryTimes=1 after delayed Query processMetaSaved")
	})

	t.Run("Clustering/P2_r13_delayed_Query_processMetaSaved_error_never_pollutes_or_fails_advanced_statistic_stage", func(t *testing.T) {
		for _, tc := range []struct {
			name               string
			planID             int64
			tmpSegID           int64
			outSegID           int64
			triggerID          int64
			initialRetryTimes  int32
			runSecondStatsFail bool
			expectedRetryTimes int32
		}{
			{
				name:               "retryable_error_does_not_add_extra_RetryTimes_to_statistic",
				planID:             808,
				tmpSegID:           8081,
				outSegID:           8082,
				triggerID:          36,
				initialRetryTimes:  0,
				runSecondStatsFail: true,
				expectedRetryTimes: 1,
			},
			{
				name:               "exhausted_meta_saved_budget_does_not_overwrite_statistic_to_failed",
				planID:             809,
				tmpSegID:           8091,
				outSegID:           8092,
				triggerID:          37,
				initialRetryTimes:  3, // == maxRetryTimes
				runSecondStatsFail: false,
				expectedRetryTimes: 0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				origSort := Params.DataCoordCfg.EnableSortCompaction.SwapTempValue("true")
				defer Params.DataCoordCfg.EnableSortCompaction.SwapTempValue(origSort)

				ctx := context.Background()
				kv := meta.NewMetaMemoryKV()
				realCat := datacoord.NewCatalog(kv, "")

				var failFirstStatisticSave atomic.Bool
				failFirstStatisticSave.Store(true)
				cat := mocks.NewGenericCatalog(t)
				cat.EXPECT().List(mock.Anything, metastore.CompactionTaskType, mock.Anything, mock.Anything).RunAndReturn(realCat.List).Maybe()
				cat.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).RunAndReturn(mocks.OnSaved(func(ctx context.Context, p *datapb.CompactionTask) error {
					if p.GetState() == datapb.CompactionTaskState_statistic && failFirstStatisticSave.CompareAndSwap(true, false) {
						return merr.WrapErrIoFailed("etcd", errors.New("transient save failure on processMetaSaved"))
					}
					return realCat.Update(ctx, metastore.SaveCompactionTask(p))
				})).Maybe()

				tm, err := NewCompactionTaskMeta(ctx, cat)
				require.NoError(t, err)

				mt := NewMockCompactionMeta(t)
				mt.EXPECT().GetCompactionChangeGroup(mock.Anything).Return(nil, nil).Maybe()
				mt.EXPECT().GetProducerChangeGroup(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
				mt.EXPECT().ValidateSegmentStateBeforeCompleteCompactionMutation(mock.Anything).Return(nil).Once()
				mt.EXPECT().CompleteCompactionMutation(mock.Anything, mock.Anything, mock.Anything).
					Return([]*meta.SegmentInfo{}, nil).Once()
				if tc.runSecondStatsFail {
					mt.EXPECT().GetSegment(mock.Anything, tc.tmpSegID).Return(&meta.SegmentInfo{
						SegmentInfo: &datapb.SegmentInfo{ID: tc.tmpSegID, State: commonpb.SegmentState_Flushed, NumOfRows: 100},
					}).Maybe()
					mt.EXPECT().GetCompactionTo(tc.tmpSegID).Return([]*meta.SegmentInfo{{
						SegmentInfo: &datapb.SegmentInfo{ID: tc.outSegID, State: commonpb.SegmentState_Flushed, NumOfRows: 100},
					}}, true).Maybe()
				}

				handler := meta.NewNMockHandler(t)
				getCollTimes := 1
				if tc.runSecondStatsFail {
					getCollTimes = 2
				}
				handler.EXPECT().GetCollection(mock.Anything, int64(1)).Return(&meta.CollectionInfo{ID: 1}, nil).Times(getCollTimes)

				tk := buildCancelTestTask(t, kindClustering, &datapb.CompactionTask{
					PlanID:                 tc.planID,
					TriggerID:              tc.triggerID,
					CollectionID:           1,
					PartitionID:            10,
					Channel:                "ch-clustering-r13-metasaved-err",
					State:                  datapb.CompactionTaskState_executing,
					NodeID:                 9,
					RetryTimes:             tc.initialRetryTimes,
					InputSegments:          []int64{200},
					Schema:                 newTestCancelSchema(),
					PreAllocatedSegmentIDs: &datapb.IDRange{Begin: tc.planID * 10, End: tc.planID*10 + 9},
				}, mt, tm, nil, nil, nil).(*ClusteringCompactionTask)
				tk.handler = handler
				tk.maxRetryTimes = 3

				// Pause QueryTaskOnWorker right AFTER its processMetaSaved() returns the
				// transient KV error and BEFORE retryOnErrorIfState runs!
				queryHitErr := make(chan struct{})
				releaseQueryErr := make(chan struct{})
				var origProcessMetaSaved func(*ClusteringCompactionTask) (bool, error)
				defer mockey.Mock((*ClusteringCompactionTask).processMetaSaved).Origin(&origProcessMetaSaved).To(
					func(task *ClusteringCompactionTask) (bool, error) {
						updated, err := origProcessMetaSaved(task)
						if task == tk && err != nil {
							close(queryHitErr)
							<-releaseQueryErr
						}
						return updated, err
					},
				).Build().UnPatch()

				if tc.runSecondStatsFail {
					defer mockey.Mock((*ClusteringCompactionTask).regeneratePartitionStats).Return(
						merr.WrapErrIoFailed("partition_stats", errors.New("transient stats failure")),
					).Build().UnPatch()
				}

				cluster := session.NewMockCluster(t)
				cluster.EXPECT().QueryCompaction(int64(9), &datapb.CompactionStateRequest{PlanID: tc.planID}).
					Return(&datapb.CompactionPlanResult{
						PlanID:   tc.planID,
						State:    datapb.CompactionTaskState_completed,
						Segments: []*datapb.CompactionSegment{{SegmentID: tc.tmpSegID, NumOfRows: 100}},
					}, nil).Once()

				queryDone := make(chan struct{})
				go func() {
					defer close(queryDone)
					tk.QueryTaskOnWorker(cluster)
				}()
				<-queryHitErr
				require.Equal(t, datapb.CompactionTaskState_meta_saved, tk.GetTaskProto().GetState())

				// Inspector.Process() advances meta_saved -> statistic (RetryTimes=0).
				require.False(t, tk.Process())
				require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
				require.Equal(t, int32(0), tk.GetTaskProto().GetRetryTimes())

				if tc.runSecondStatsFail {
					// Second Process() hits transient stats failure -> statistic/1.
					require.False(t, tk.Process())
					require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState())
					require.Equal(t, int32(1), tk.GetTaskProto().GetRetryTimes())
				}

				// Release old QueryTaskOnWorker error path -> retryOnErrorIfState MUST be a no-op!
				close(releaseQueryErr)
				<-queryDone

				require.Equal(t, datapb.CompactionTaskState_statistic, tk.GetTaskProto().GetState(),
					"delayed Query processMetaSaved error must never overwrite advanced statistic state")
				require.Equal(t, tc.expectedRetryTimes, tk.GetTaskProto().GetRetryTimes(),
					"delayed Query processMetaSaved error must never alter advanced stage RetryTimes")

				reloadedTM, err := NewCompactionTaskMeta(ctx, datacoord.NewCatalog(kv, ""))
				require.NoError(t, err)
				tasks := reloadedTM.GetCompactionTasksByTriggerID(tc.triggerID)
				require.Len(t, tasks, 1)
				require.Equal(t, datapb.CompactionTaskState_statistic, tasks[0].GetState())
				require.Equal(t, tc.expectedRetryTimes, tasks[0].GetRetryTimes())
			})
		}
	})
}

func matchCompactionSave(pred func(*datapb.CompactionTask) bool) any {
	return mock.MatchedBy(func(a metastore.UpdateAction) bool {
		if a.Type == metastore.ActionDelete {
			return false
		}
		ct, ok := a.Entry.(*datapb.CompactionTask)
		return ok && pred(ct)
	})
}
