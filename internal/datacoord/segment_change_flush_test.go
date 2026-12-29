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

package datacoord

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/coordinator/snmanager"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newStreamingFlushTestWithRows(t *testing.T, rows int64) (*Server, *datapb.SaveBinlogPathsRequest) {
	t.Helper()
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	parent := newIndexLineageSegment(1, rows, commonpb.SegmentState_Growing)
	s, scalar := newIndexReadinessTestServer([]*datapb.SegmentInfo{parent}, nil)
	s.flushCh = make(chan UniqueID, 1024)
	trigger := compaction.NewMockTrigger(t)
	trigger.EXPECT().TriggerCompaction(mock.Anything, mock.Anything).Return(0, nil).Maybe()
	s.compactionTrigger = trigger
	s.allocator = meta.NewMockAllocator(t)
	scalar.FieldID, scalar.IndexName = 20, "scalar_index"
	scalar.IndexParams = []*commonpb.KeyValuePair{{Key: "index_type", Value: "STL_SORT"}}
	collection := s.meta.GetCollection(1)
	collection.VChannelNames = []string{"lineage_channel"}
	for _, field := range parent.Binlogs {
		for _, binlog := range field.Binlogs {
			binlog.LogPath = ""
		}
	}
	m, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	m.AddCollection(collection)
	m.IndexCatalog = s.indexMeta
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(parent)))
	manager := dataview.NewManager(m.Catalog, nil)
	m.DataViewManager = manager
	_, err = manager.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{CollectionID: 1, VChannels: collection.VChannelNames})
	require.NoError(t, err)
	s.meta, s.dataViewManager = m, manager
	owner := mockey.Mock((*snmanager.StreamingNodeManager).GetLatestWALLocated).To(func(*snmanager.StreamingNodeManager, context.Context, string) (int64, error) { return 1, nil }).Build()
	t.Cleanup(func() { owner.UnPatch() })
	return s, &datapb.SaveBinlogPathsRequest{
		Base:         &commonpb.MsgBase{SourceID: 1},
		CollectionID: 1, PartitionID: 1, SegmentID: 1, Channel: "lineage_channel", SegLevel: datapb.SegmentLevel_L1,
		Flushed: true, WithFullBinlogs: true, Field2BinlogPaths: parent.Binlogs,
		CheckPoints: []*datapb.CheckPoint{{SegmentID: 1, NumOfRows: rows, Position: &msgpb.MsgPosition{ChannelName: "lineage_channel", Timestamp: 100}}},
	}
}

func TestStreamingFlushPublishesOriginalSegment(t *testing.T) {
	for _, sortEnabled := range []string{"true", "false"} {
		t.Run("sort="+sortEnabled, func(t *testing.T) {
			s, req := newStreamingFlushTestWithRows(t, 2000)
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, sortEnabled)
			ctx := t.Context()
			before, err := s.dataViewManager.Latest(ctx, req.CollectionID)
			require.NoError(t, err)
			defer before.Deref()
			for i := 0; i < 2; i++ {
				status, err := s.SaveBinlogPaths(ctx, proto.CloneOf(req))
				require.NoError(t, merr.CheckRPCCall(status, err))
				version, err := dataview.ParseFlushResult(status)
				require.NoError(t, err)
				require.Equal(t, before.Version().GetStreamingVersion()+1, version.GetStreamingVersion())
				require.True(t, proto.Equal(version, s.meta.GetSegment(ctx, req.SegmentID).GetSealedAtDataVersion()))
				view, err := s.dataViewManager.Get(ctx, req.CollectionID, version)
				require.NoError(t, err)
				require.Equal(t, version.GetStreamingVersion(), view.DataView().GetShards()[0].GetRequiredStreamingVersion())
				require.Equal(t, []int64{req.SegmentID}, view.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
				view.Deref()
				require.Nil(t, s.meta.GetSegmentChangeGroup(ctx, req.CollectionID, req.SegmentID))
				require.True(t, s.meta.RetainsGrowingSource(req.CollectionID, version))
				projection, err := s.meta.LoadableProjection(ctx, req.CollectionID, nil)
				require.NoError(t, err)
				require.Len(t, projection, 1)
				require.Equal(t, req.SegmentID, projection[0].SegmentID)
			}
		})
	}
}

func TestStreamingFlushSortReplacesPublishedSourceOnCompactAxis(t *testing.T) {
	s, req := newStreamingFlushTestWithRows(t, 2000)
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")
	ctx := t.Context()
	old, err := s.dataViewManager.Latest(ctx, 1)
	require.NoError(t, err)
	status, err := s.SaveBinlogPaths(ctx, req)
	require.NoError(t, merr.CheckRPCCall(status, err))
	seal, err := dataview.ParseFlushResult(status)
	require.NoError(t, err)
	require.Empty(t, s.meta.SegmentChangeL0Channels(nil))
	completeStreamingTestSort(t, s, req, &datapb.CompactionSegment{SegmentID: 2, NumOfRows: 2000, IsSorted: true, InsertLogs: req.Field2BinlogPaths})
	group := s.meta.GetSegmentChangeGroup(ctx, 1, 1000)
	require.NotNil(t, group)
	require.Equal(t, model.SegmentChangeSourceSortCompaction, group.Source)
	inspector := newSegmentChangeInspector(ctx, s.meta, s.allocator)
	defer inspector.Stop()
	inspector.checkAllGroups(ctx)
	view, err := s.dataViewManager.Latest(ctx, 1)
	require.NoError(t, err)
	require.True(t, proto.Equal(seal, view.Version()))
	require.Equal(t, []int64{1}, view.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
	view.Deref()
	addIndexServingTask(s, 2, 10, commonpb.IndexState_Finished)
	s.indexMeta.Indexes[1][20] = &model.Index{CollectionID: 1, FieldID: 10, IndexID: 20}
	addIndexServingTask(s, 2, 20, commonpb.IndexState_Finished)
	inspector.checkAllGroups(ctx)
	inspector.checkAllGroups(ctx)
	latest, err := s.dataViewManager.Latest(ctx, 1)
	require.NoError(t, err)
	defer latest.Deref()
	require.Equal(t, seal.GetStreamingVersion(), latest.Version().GetStreamingVersion())
	require.Greater(t, latest.Version().GetCompactVersion(), seal.GetCompactVersion())
	require.Equal(t, seal.GetStreamingVersion(), latest.DataView().GetShards()[0].GetRequiredStreamingVersion())
	require.Equal(t, []int64{2}, latest.DataView().GetShards()[0].GetPartitions()[0].GetSegmentIds())
	require.Equal(t, commonpb.SegmentState_Dropped, s.meta.GetSegment(ctx, 1).GetState())
	require.NoError(t, s.dataViewManager.GarbageCollect(ctx, 1, 1))
	require.True(t, s.meta.RetainsGrowingSource(1, seal), "a pre-flush view can still read A as growing")
	old.Deref()
	require.NoError(t, s.dataViewManager.GarbageCollect(ctx, 1, 1))
	require.False(t, s.meta.RetainsGrowingSource(1, seal))
}

func completeStreamingTestSort(t *testing.T, s *Server, req *datapb.SaveBinlogPathsRequest, output *datapb.CompactionSegment) {
	t.Helper()
	_, err := s.meta.CompleteCompactionMutation(t.Context(), &datapb.CompactionTask{
		PlanID: 1000, CollectionID: 1, PartitionID: 1, Channel: req.Channel, InputSegments: []int64{1},
		Type: datapb.CompactionType_SortCompaction, Schema: s.meta.GetCollection(1).Schema,
	}, &datapb.CompactionPlanResult{Segments: []*datapb.CompactionSegment{output}})
	require.NoError(t, err)
}

func TestSortIndexProgressBeforeReclaim(t *testing.T) {
	for _, state := range []model.SegmentChangeState{model.SegmentChangeStateAborted, model.SegmentChangeStateFailed} {
		t.Run(state.String(), func(t *testing.T) {
			s, req := newStreamingFlushTestWithRows(t, 2000)
			ctx := t.Context()
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")
			status, err := s.SaveBinlogPaths(ctx, req)
			require.NoError(t, merr.CheckRPCCall(status, err))
			completeStreamingTestSort(t, s, req, &datapb.CompactionSegment{SegmentID: 2, NumOfRows: 2000, IsSorted: true, InsertLogs: req.Field2BinlogPaths})
			addIndexServingTask(s, 1, 10, commonpb.IndexState_Finished)
			index := s.indexMeta.Indexes[1][10]
			checkProgress := func(id int64, pending int64) {
				t.Helper()
				stats := s.selectSegmentIndexesStats(ctx, 1)
				require.Contains(t, stats, id)
				info := &indexpb.IndexInfo{IndexID: index.IndexID}
				s.completeIndexInfo(info, index, stats, true, 0)
				require.EqualValues(t, 2000, info.GetTotalRows())
				require.Equal(t, pending, info.GetPendingIndexRows())
				if pending == 0 {
					require.Equal(t, commonpb.IndexState_Finished, info.GetState())
				}
			}
			checkProgress(2, 2000)
			g := s.meta.GetSegmentChangeGroup(ctx, 1, 1000)
			g.State = state
			require.NoError(t, s.meta.UpdateSegmentChangeGroup(ctx, g))
			require.Equal(t, commonpb.SegmentState_Flushed, s.meta.GetSegment(ctx, 2).GetState())
			checkProgress(1, 0)
			require.NoError(t, s.meta.ReclaimSegmentChangeGroup(ctx, g))
			checkProgress(1, 0)
		})
	}
}

// A rolling upgrade can replace a writer that reported full arrays between
// two checkpoints. The final seal has neither arrays nor a fresh checkpoint.
func TestStreamingFlushManifestLogs(t *testing.T) {
	s, req := newStreamingFlushTestWithRows(t, 0)
	ctx := t.Context()
	const id = 2
	req.SegmentID, req.StorageVersion, req.Flushed = id, 3, false
	req.CheckPoints[0].SegmentID = id
	req.CheckPoints[0].NumOfRows = 10
	req.CheckPoints[0].Position.MsgID = []byte{2}
	req.StartPositions = []*datapb.SegmentStartPosition{{SegmentID: id, StartPosition: &msgpb.MsgPosition{ChannelName: req.Channel, Timestamp: 20, MsgID: []byte{1}}}}
	req.ManifestPath = `{"base_path":"files/insert_log/1/1/2","ver":1}`
	req.Field2BinlogPaths = []*datapb.FieldBinlog{{FieldID: 7, ChildFields: []int64{20}, Format: "parquet", Binlogs: []*datapb.Binlog{{EntriesNum: 10, LogID: 77, MemorySize: 300}}}}
	req.Stats = &datapb.Statistics{InsertBinlogCount: 1, InsertBinlogSize: 300, TimestampFrom: 20, TimestampTo: 100}
	parent := &datapb.SegmentInfo{
		ID: id, CollectionID: 1, PartitionID: 1, State: commonpb.SegmentState_Growing,
		StorageVersion: 3, InsertChannel: req.Channel, Level: datapb.SegmentLevel_L1,
	}
	require.NoError(t, s.meta.AddSegment(ctx, meta.NewSegmentInfo(parent)))
	save := func() *commonpb.Status {
		t.Helper()
		status, err := s.SaveBinlogPaths(ctx, proto.CloneOf(req))
		require.NoError(t, merr.CheckRPCCall(status, err))
		return status
	}
	save()
	first := s.meta.GetSegment(ctx, id)
	// Older StreamingNodes resume the same growing segment using this
	// layout and these logs as the prefix of their next full report.
	require.Len(t, first.GetBinlogs(), 1)
	require.EqualValues(t, 77, first.GetBinlogs()[0].GetBinlogs()[0].GetLogID())
	require.EqualValues(t, 10, first.GetNumOfRows())
	require.Equal(t, []string{"parquet"}, first.GetStats().GetFormats())
	require.Len(t, first.GetStats().GetLoadResource().GetColumnGroups(), 1)

	req.ManifestPath = `{"base_path":"files/insert_log/1/1/2","ver":2}`
	req.Stats = proto.CloneOf(first.GetStats())
	req.Stats.InsertBinlogCount, req.Stats.InsertBinlogSize = 2, 600
	req.Stats.LoadResource.ColumnGroups[0].MemorySize = 600
	req.Stats.TimestampTo = 200
	req.Field2BinlogPaths, req.StartPositions = nil, nil
	req.CheckPoints[0].NumOfRows, req.CheckPoints[0].Position.Timestamp = 20, 200
	req.CheckPoints[0].Position.MsgID = []byte{3}
	save()
	require.Empty(t, s.meta.GetSegment(ctx, id).GetBinlogs())
	req.CheckPoints, req.Flushed = nil, true
	sealed, err := dataview.ParseFlushResult(save())
	require.NoError(t, err)
	got := s.meta.GetSegment(ctx, id)
	require.Equal(t, commonpb.SegmentState_Flushed, got.GetState())
	require.EqualValues(t, 20, got.GetNumOfRows())
	require.EqualValues(t, 20, got.GetTransformStartAfterTimetick())
	require.EqualValues(t, 20, got.GetStartPosition().GetTimestamp())
	require.EqualValues(t, 200, got.GetDmlPosition().GetTimestamp())
	require.Equal(t, req.GetManifestPath(), got.GetManifestPath())
	require.True(t, proto.Equal(req.Stats, got.Stats))
	replay, err := dataview.ParseFlushResult(save())
	require.NoError(t, err)
	require.True(t, proto.Equal(sealed, replay))
}
