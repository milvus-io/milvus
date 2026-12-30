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

package compaction

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func TestCompactionUnavailableResult(t *testing.T) {
	for _, typ := range []datapb.CompactionType{
		datapb.CompactionType_MixCompaction,
		datapb.CompactionType_SortCompaction,
		datapb.CompactionType_Level0DeleteCompaction,
		datapb.CompactionType_ClusteringCompaction,
		datapb.CompactionType_ClusterShuffleCompaction,
		datapb.CompactionType_BumpSchemaVersionCompaction,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			newTask := func(mt meta.CompactionMeta, compactionTaskMeta *ctask.CompactionTaskMeta) ctask.CompactionTask {
				p := &datapb.CompactionTask{
					PlanID: 10, NodeID: 20, Type: typ,
					State:      datapb.CompactionTaskState_executing,
					RetryTimes: 1, FailReason: "previous reason",
				}
				switch typ {
				case datapb.CompactionType_Level0DeleteCompaction:
					return ctask.NewL0CompactionTask(p, nil, mt, compactionTaskMeta)
				case datapb.CompactionType_ClusteringCompaction:
					return ctask.NewClusteringCompactionTask(p, nil, mt, compactionTaskMeta, nil, nil, nil, nil, nil, nil, nil)
				case datapb.CompactionType_ClusterShuffleCompaction:
					return ctask.NewClusterShuffleTask(p, nil, mt, compactionTaskMeta, nil, nil)
				case datapb.CompactionType_BumpSchemaVersionCompaction:
					return ctask.NewBumpSchemaVersionTask(p, nil, mt, compactionTaskMeta, nil)
				default:
					return ctask.NewMixCompactionTask(p, nil, mt, compactionTaskMeta, nil)
				}
			}
			query := &datapb.CompactionStateRequest{PlanID: 10}
			lostResult := merr.WrapErrCompactionResultNotFound("terminal task has no payload")

			t.Run("drop then reset without changing retry metadata", func(t *testing.T) {
				mt := ctask.NewDefaultMockCompactionMeta(t)
				catalog := mocks.NewGenericCatalog(t)
				cluster := session.NewMockCluster(t)
				task := newTask(mt, ctask.NewCompactionTaskMetaOverCatalog(catalog))
				dropped := false
				cluster.EXPECT().QueryCompaction(int64(20), query).Return(nil, lostResult).Once()
				cluster.EXPECT().DropCompaction(int64(20), int64(10)).Run(func(int64, int64) {
					dropped = true
				}).Return(nil).Once()
				expected := task.ShadowClone(ctask.SetState(datapb.CompactionTaskState_pipelining), ctask.SetNodeID(meta.NullNodeID))
				catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
					Run(mocks.RunSaved(func(_ context.Context, saved *datapb.CompactionTask) {
						require.True(t, dropped)
						require.True(t, proto.Equal(expected, saved))
					})).Return(nil).Once()

				task.QueryTaskOnWorker(cluster)
				require.True(t, proto.Equal(expected, task.GetTaskProto()))
				require.Equal(t, taskcommon.Init, task.GetTaskState())
			})

			t.Run("drop failure keeps original task", func(t *testing.T) {
				mt := ctask.NewDefaultMockCompactionMeta(t)
				catalog := mocks.NewGenericCatalog(t)
				cluster := session.NewMockCluster(t)
				task := newTask(mt, ctask.NewCompactionTaskMetaOverCatalog(catalog))
				original := task.ShadowClone()
				cluster.EXPECT().QueryCompaction(int64(20), query).Return(nil, lostResult).Once()
				// Even a non-retriable drop error must not fail a clustering task.
				cluster.EXPECT().DropCompaction(int64(20), int64(10)).
					Return(merr.WrapErrServiceInternalMsg("drop failed")).Once()

				task.QueryTaskOnWorker(cluster)
				require.True(t, proto.Equal(original, task.GetTaskProto()))
				catalog.AssertNotCalled(t, "SaveCompactionTask", mock.Anything, mock.Anything)
			})
		})
	}
}

func TestMixCompactionDeletedErrorAfterSaveFailure(t *testing.T) {
	mt := ctask.NewDefaultMockCompactionMeta(t)
	catalog := mocks.NewGenericCatalog(t)
	cluster := session.NewMockCluster(t)
	task := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 10, NodeID: 20, Type: datapb.CompactionType_MixCompaction,
		State:      datapb.CompactionTaskState_executing,
		RetryTimes: 1, FailReason: "previous reason",
	}, nil, mt, ctask.NewCompactionTaskMetaOverCatalog(catalog), nil)
	original := task.ShadowClone()
	expected := task.ShadowClone(ctask.SetState(datapb.CompactionTaskState_pipelining), ctask.SetNodeID(meta.NullNodeID))
	query := &datapb.CompactionStateRequest{PlanID: 10}
	cluster.EXPECT().QueryCompaction(int64(20), query).
		Return(nil, merr.WrapErrCompactionResultNotFound("terminal task has no payload")).Once()
	cluster.EXPECT().DropCompaction(int64(20), int64(10)).Return(nil).Once()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
		Return(merr.WrapErrServiceUnavailableMsg("meta unavailable")).Once()

	task.QueryTaskOnWorker(cluster)
	require.True(t, proto.Equal(original, task.GetTaskProto()))

	// Model Hummer's reported deleted response as a generic query error.
	// This does not assert a particular Hummer error code or the DataNode protocol.
	cluster.EXPECT().QueryCompaction(int64(20), query).
		Return(nil, merr.WrapErrServiceInternalMsg("task 10 deleted")).Once()
	catalog.EXPECT().Update(mock.Anything, mocks.SaveOf(metastore.CompactionTaskType)).
		Run(mocks.RunSaved(func(_ context.Context, saved *datapb.CompactionTask) {
			require.True(t, proto.Equal(expected, saved))
		})).Return(nil).Once()

	task.QueryTaskOnWorker(cluster)
	require.True(t, proto.Equal(expected, task.GetTaskProto()))
	require.Equal(t, taskcommon.Init, task.GetTaskState())
	cluster.AssertNumberOfCalls(t, "DropCompaction", 1)
}

func TestClusterShuffleRetryRefreshesRouteSnapshotFromDataView(t *testing.T) {
	ctx := context.Background()
	mt, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	mt.ChunkManager = storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	dv := dataview.NewManager(mt.Catalog, nil)
	mt.DataViewManager = dv

	ckField := &schemapb.FieldSchema{FieldID: 101, Name: "ck", DataType: schemapb.DataType_Int64, IsClusteringKey: true}
	schema := &schemapb.CollectionSchema{
		Name: "retry_shuffle_coll",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			ckField,
		},
	}
	mt.AddCollection(&meta.CollectionInfo{
		ID:            10,
		Schema:        schema,
		Partitions:    []int64{20},
		VChannelNames: []string{"ch-1"},
	})
	_, err = dv.OnCreateCollection(ctx, dataview.CreateCollectionDataViewEvent{CollectionID: 10, VChannels: []string{"ch-1"}})
	require.NoError(t, err)
	require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 20, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1, IsSorted: true, NumOfRows: 200,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 200}}}},
	})))
	_, err = dv.RecomputeNow(ctx, 10, mt.LoadableProjection)
	require.NoError(t, err)

	scope := &clusteringpb.ClusterScope{CollectionId: 10, PartitionId: 20, Channel: "ch-1", FieldId: 101}
	writeSnap := func(ver int64) *clusteringpb.ClusterSnapshotRef {
		path := metautil.BuildClusterStatsSnapshotAttemptPath(mt.ChunkManager.RootPath(), 10, 20, "ch-1", 101, 1, ver, "att")
		rng := &clusteringpb.ScalarGroupRange{GroupId: 501}
		snap, sErr := clusterutil.NewSnapshot(&clusteringpb.ClusterStatsSnapshot{
			FormatVersion:  clusterutil.SnapshotFormatVersion,
			Scope:          scope,
			Version:        ver,
			AnalyzeVersion: 1,
			DataType:       schemapb.DataType_Int64,
			Groups:         []*clusteringpb.GroupState{{GroupId: 500, IsNullGroup: true}, {GroupId: 501, ScalarRange: rng}},
			Spec:           &clusteringpb.ClusterStatsSnapshot_Scalar{Scalar: &clusteringpb.ScalarClusterSpec{Ranges: []*clusteringpb.ScalarGroupRange{rng}}},
		})
		require.NoError(t, sErr)
		raw, mErr := snap.MarshalBinary()
		require.NoError(t, mErr)
		require.NoError(t, mt.ChunkManager.Write(ctx, path, raw))
		return &clusteringpb.ClusterSnapshotRef{Scope: scope, Version: ver, Path: path}
	}
	v1 := writeSnap(1)
	v2 := writeSnap(2)
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, nil, v1))
	require.NoError(t, dv.UpdateClusterStatsSnapshot(ctx, v1, v2))

	taskMeta, err := ctask.NewCompactionTaskMeta(ctx, mt.Catalog)
	require.NoError(t, err)
	shuffleTask := ctask.NewClusterShuffleTask(&datapb.CompactionTask{
		PlanID:             77,
		NodeID:             20,
		Type:               datapb.CompactionType_ClusterShuffleCompaction,
		State:              datapb.CompactionTaskState_executing,
		CollectionID:       10,
		PartitionID:        20,
		Channel:            "ch-1",
		InputSegments:      []int64{1001},
		Schema:             schema,
		ClusteringKeyField: ckField,
		RouteSnapshot:      v1,
		PreAllocatedSegmentIDs: &datapb.IDRange{
			Begin: 8000,
			End:   8005,
		},
	}, newMock0Allocator(t), mt, taskMeta, nil, index.NewTestVersionManager())
	require.NoError(t, taskMeta.SaveCompactionTask(ctx, shuffleTask.GetTaskProto()))

	// Simulate worker lost result -> drops & requeues to pipelining, and next CreateTaskOnWorker refreshes RouteSnapshot to v2!
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QueryCompaction(int64(20), &datapb.CompactionStateRequest{PlanID: 77}).
		Return(nil, merr.WrapErrCompactionResultNotFound("terminal task has no payload")).Once()
	cluster.EXPECT().DropCompaction(int64(20), int64(77)).Return(nil).Once()
	shuffleTask.QueryTaskOnWorker(cluster)
	require.Equal(t, datapb.CompactionTaskState_pipelining, shuffleTask.GetTaskProto().GetState())

	var dispatchedRouteVer int64
	cluster.EXPECT().CreateCompaction(int64(21), mock.MatchedBy(func(plan *datapb.CompactionPlan) bool {
		dispatchedRouteVer = plan.GetRouteSnapshot().GetVersion()
		return dispatchedRouteVer == 2
	}), int64(10), mock.Anything).Return(nil).Once()
	shuffleTask.CreateTaskOnWorker(21, cluster, shuffleTask.GetTaskResource())
	require.EqualValues(t, 2, dispatchedRouteVer)
	require.EqualValues(t, 2, shuffleTask.GetTaskProto().GetRouteSnapshot().GetVersion())
}
