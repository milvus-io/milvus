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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/gc"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSegmentChangeMixSortChain(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(map[bool]string{false: "rows", true: "empty"}[empty], func(t *testing.T) {
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableCompaction, "true")
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")
			m, task, result := seedMixProducer(t)
			result.Segments[0].IsSorted = false
			_, err := m.CompleteCompactionMutation(t.Context(), task, result)
			require.NoError(t, err)
			inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
			inspector.checkAllGroups(t.Context())
			require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(t.Context(), 10, 5000).State)
			// Existing groups must finish sorting after opt-out.
			require.NoError(t, Params.Save(Params.DataCoordCfg.SegmentChangeEnabled.Key, "false"))
			ci := compaction.NewSegmentChangeTestInspector(t, m, meta.NewMockAllocator(t))
			sortPlan := proto.Clone(task).(*datapb.CompactionTask)
			sortPlan.PlanID = 5001
			sortPlan.Type = datapb.CompactionType_SortCompaction
			sortPlan.InputSegments = []int64{1001}
			require.True(t, m.GroupSortCandidates(10)[1001])
			sortTask, err := ci.AdmitCompactionTaskForTest(sortPlan)
			require.NoError(t, err)
			sortResult := proto.Clone(result).(*datapb.CompactionPlanResult)
			sortResult.PlanID = 5001
			sortResult.Segments[0].SegmentID = 1101
			sortResult.Segments[0].IsSorted = true
			if empty {
				sortResult.Segments[0].NumOfRows = 0
				sortResult.Segments[0].InsertLogs = nil
			}
			_, err = m.CompleteCompactionMutation(t.Context(), sortPlan, sortResult)
			require.NoError(t, err)
			g := m.GetSegmentChangeGroup(t.Context(), 10, 5000)
			require.Equal(t, []int64{1001}, g.InitialSegmentIDs)
			require.Equal(t, []int64{1101}, g.NewSegmentIDs)
			require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 1001).GetState())
			require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2001).GetState())
			_, err = m.CompleteCompactionMutation(t.Context(), task, result)
			require.NoError(t, err, "root replay must use the original result identity")
			_, err = m.CompleteCompactionMutation(t.Context(), sortPlan, sortResult)
			require.NoError(t, err, "sort replay must use its durable group lineage")
			sortTask.QueryTaskOnWorker(session.NewMockCluster(t))
			require.True(t, sortTask.Process(), "materialized inner sorts release the planning budget before group publication")
			require.True(t, sortTask.Clean())
			require.Equal(t, model.SegmentChangeStateStaged, m.GetSegmentChangeGroup(t.Context(), 10, 5000).State)
			forged := g.Clone()
			forged.NewSegmentIDs = []int64{9999}
			require.ErrorIs(t, m.UpdateSegmentChangeGroup(t.Context(), forged), merr.ErrDataIntegrity)
			// Reload the real catalog before publishing the replacement output.
			recovered := reloadSegmentChangeMeta(t, m)
			restored, err := (compaction.NewSegmentChangeTestInspector(t, recovered, meta.NewMockAllocator(t))).RecoverCompactionTaskForTest(sortPlan)
			require.NoError(t, err)
			restored.QueryTaskOnWorker(session.NewMockCluster(t))
			inspector = newSegmentChangeInspector(t.Context(), recovered, meta.NewMockAllocator(t))
			inspector.checkAllGroups(t.Context())
			inspector.checkAllGroups(t.Context())
			require.Equal(t, model.SegmentChangeStateCommitted, recovered.GetSegmentChangeGroup(t.Context(), 10, 5000).State)
			require.Equal(t, commonpb.SegmentState_Dropped, recovered.GetSegment(t.Context(), 2001).GetState())
			require.True(t, restored.Process())
		})
	}
}

func TestSegmentChangeImportSubgroupsWaitForFence(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeGroupMaxMembers, "1")
	m, _, _ := seedMixProducer(t)
	for _, id := range []int64{1001, 1002} {
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed,
			IsImporting: true, IsSorted: true, NumOfRows: 10, Binlogs: []*datapb.FieldBinlog{{FieldID: 2}},
		})))
	}
	s := &Server{meta: m}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 8000, CollectionID: 10, Vchannels: []string{"ch-1"}}}
	meta.DrainStatsBuildChForTest()
	t.Cleanup(func() { meta.DrainStatsBuildChForTest() })
	groups, handled, err := s.stageImportGroups(t.Context(), job, "ch-1", []int64{1001, 1002}, 0, model.SegmentChangeSourceImportJob)
	require.True(t, handled)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.ElementsMatch(t, []int64{1001, 1002}, meta.DrainStatsBuildChForTest())
	require.Equal(t, groups[0].GroupID, groups[1].PreviousGroupID)
	sortTask := ctask.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 9001, CollectionID: 10, PartitionID: 100, Channel: "ch-1", Type: datapb.CompactionType_SortCompaction,
		InputSegments: []int64{1001}, Schema: readinessVectorSchema(), CollectionTtl: int64(time.Hour),
	}, meta.NewMockAllocator(t), m, newSegmentChangeTaskMeta(t, m), index.NewTestVersionManager())
	plan, err := sortTask.BuildCompactionRequest()
	require.NoError(t, err)
	require.Zero(t, plan.GetCollectionTtl(), "preparation must not expire rows using provisional import timestamps")
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	for _, g := range groups {
		require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(t.Context(), 10, g.GroupID).State)
		require.True(t, m.GetSegment(t.Context(), g.NewSegmentIDs[0]).GetIsInvisible())
	}
	beforeAck := m.GetSegmentChangeGroup(t.Context(), 10, groups[0].GroupID)
	beforeAck.CreateTS = time.Now().Add(-2 * time.Hour).Unix()
	require.False(t, inspector.stagingTimedOut(beforeAck), "a durable WAL ack may arrive after this timestamp")
	inspector.tryPublish(t.Context(), beforeAck)
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(t.Context(), 10, groups[0].GroupID).State)
	// The preparation survives restart and opt-out without publishing before WAL.
	recovered := reloadSegmentChangeMeta(t, m)
	require.NoError(t, recovered.ReconcileSegmentChangeGroups(t.Context(), nil, liveSegmentChangeCollection))
	require.NoError(t, Params.Save(Params.DataCoordCfg.SegmentChangeEnabled.Key, "false"))
	s.meta = recovered
	groups, handled, err = s.stageImportGroups(t.Context(), job, "ch-1", nil, 9000, model.SegmentChangeSourceImportJob)
	require.True(t, handled)
	require.NoError(t, err)
	require.ErrorIs(t, recovered.PublishGroup(t.Context(), groups[1], meta.NewMockAllocator(t)), merr.ErrServiceUnavailable)
	handled, err = s.stageImportChangeFromSource(t.Context(), job, "ch-1", nil, 9000, model.SegmentChangeSourceImportJob)
	require.True(t, handled)
	require.NoError(t, err, "the callback publishes READY subgroups in order")
	for _, g := range groups {
		require.Equal(t, model.SegmentChangeStateCommitted, recovered.GetSegmentChangeGroup(t.Context(), 10, g.GroupID).State)
		require.Equal(t, uint64(9000), recovered.GetSegment(t.Context(), g.NewSegmentIDs[0]).GetCommitTimestamp())
	}
}

func TestSegmentChangeImportPublishesCommitTransformCursor(t *testing.T) {
	for _, source := range []model.SegmentChangeSource{model.SegmentChangeSourceImportJob, model.SegmentChangeSourceCDCReplicated} {
		t.Run(source.String(), func(t *testing.T) {
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
			m, _, _ := seedMixProducerWithTransformStarts(t, map[string]uint64{"ch-1": 100})
			require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed,
				IsImporting: true, IsSorted: true, NumOfRows: 10, Binlogs: []*datapb.FieldBinlog{{FieldID: 2}},
			})))
			s := &Server{meta: m, allocator: meta.NewMockAllocator(t)}
			job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 8000, CollectionID: 10, Vchannels: []string{"ch-1"}}}
			groups, handled, err := s.stageImportGroups(t.Context(), job, "ch-1", []int64{1001}, 0, source)
			require.True(t, handled)
			require.NoError(t, err)
			inspector := newSegmentChangeInspector(t.Context(), m, s.allocator)
			defer inspector.Stop()
			inspector.checkAllGroups(t.Context())
			require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(t.Context(), 10, groups[0].GroupID).State)
			require.Zero(t, m.GetSegment(t.Context(), 1001).GetTransformStartAfterTimetick())
			g := m.GetSegmentChangeGroup(t.Context(), 10, groups[0].GroupID)
			g.CommitTS = 200
			require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), g))
			// Replay the inspector's pre-ACK snapshot after the WAL fence is durable.
			inspector.evaluateStaged(t.Context(), groups[0])
			require.Equal(t, g.CommitTS, m.GetSegmentChangeGroup(t.Context(), 10, g.GroupID).CommitTS)
			conflict := g.Clone()
			conflict.CommitTS++
			require.ErrorIs(t, m.UpdateSegmentChangeGroup(t.Context(), conflict), merr.ErrDataIntegrity)
			before, err := m.DataViewManager.Latest(t.Context(), 10)
			require.NoError(t, err)
			defer before.Deref()
			failure := mockey.Mock((*kvcatalog.Catalog).Update).Return(context.DeadlineExceeded).Build()
			t.Cleanup(func() { failure.UnPatch() })
			failedCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
			err = m.PublishGroup(failedCtx, g, s.allocator)
			cancel()
			failure.UnPatch()
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Zero(t, m.GetSegment(t.Context(), 1001).GetCommitTimestamp())
			require.Zero(t, m.GetSegment(t.Context(), 1001).GetTransformStartAfterTimetick())
			require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
			afterFailure, err := m.DataViewManager.Latest(t.Context(), 10)
			require.NoError(t, err)
			require.True(t, proto.Equal(before.DataView(), afterFailure.DataView()), "failed catalog write must not expose the projected import cursor")
			afterFailure.Deref()
			handled, err = s.stageImportChangeFromSource(t.Context(), job, "ch-1", nil, 200, source)
			require.True(t, handled)
			require.NoError(t, err)
			require.EqualValues(t, 200, m.GetSegment(t.Context(), 1001).GetTransformStartAfterTimetick())
			ref, err := m.DataViewManager.Latest(t.Context(), 10)
			require.NoError(t, err)
			defer ref.Deref()
			found := false
			for _, shard := range ref.DataView().GetShards() {
				for _, partition := range shard.GetPartitions() {
					for i, id := range partition.GetSegmentIds() {
						if id == 1001 {
							require.EqualValues(t, 200, partition.GetSegmentTransformStartAfterTimeticks()[i])
							found = true
						}
					}
				}
			}
			require.True(t, found)
		})
	}
}

func TestSegmentChangeImportCommittedFenceCannotBeAbandoned(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, _, _ := seedMixProducer(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 10, Binlogs: []*datapb.FieldBinlog{{FieldID: 2}}})))
	s := &Server{meta: m}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 8000, CollectionID: 10}}
	_, err := s.stageImportChange(t.Context(), job, "ch-1", []int64{1001}, 9000)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	g := m.ProducerChangeGroup(model.SegmentChangeSourceImportJob, 8000, "ch-1")
	g.CreateTS = time.Now().Add(-2 * time.Hour).Unix()
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	require.False(t, inspector.stagingTimedOut(g))
	aborted := g.Clone()
	aborted.State = model.SegmentChangeStateAborted
	require.ErrorIs(t, m.UpdateSegmentChangeGroup(t.Context(), aborted), merr.ErrDataIntegrity)
	seg := m.GetSegment(t.Context(), 1001)
	require.NoError(t, metastore.DropSegment(t.Context(), m.Catalog, seg.SegmentInfo))
	recovered := reloadSegmentChangeMeta(t, m)
	require.ErrorIs(t, recovered.ReconcileSegmentChangeGroups(t.Context(), nil, liveSegmentChangeCollection), merr.ErrDataIntegrity)
}

func TestSegmentChangeImportCallbackPublishesPreparedGroups(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	callbacks, _, result := newImportCommitCallbackTest(t)
	m, _, _ := seedMixProducer(t)
	m.DataViewManager = nil
	m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: readinessVectorSchema(), VChannelNames: []string{"v1", "v2"}})
	for id, channel := range map[int64]string{10: "v1", 11: "v1", 20: "v2"} {
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 100, PartitionID: 1, InsertChannel: channel, State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 10,
			Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: id, TimestampTo: 100}}}},
		})))
	}
	callbacks.meta = m
	callbacks.ddl = newDDLCallbacks(callbacks)
	job := callbacks.importMeta.GetJob(t.Context(), 1)
	require.NoError(t, callbacks.prepareImportPublication(t.Context(), job))
	missing := mockey.Mock((*meta.Meta).GetSegmentChangeGroup).Return((*model.SegmentChangeGroup)(nil)).Build()
	require.ErrorIs(t, callbacks.prepareImportPublication(t.Context(), job), merr.ErrServiceUnavailable)
	missing.UnPatch()
	for _, g := range m.GetSegmentChangeGroupsByCollection(t.Context(), 100) {
		require.True(t, g.AwaitCommitFence)
		require.Zero(t, g.CommitTS)
	}
	require.NoError(t, Params.Save(Params.DataCoordCfg.SegmentChangeEnabled.Key, "false"))
	require.NoError(t, callbacks.ddl.CommitImportV2AckCallback(t.Context(), result),
		"READY import groups publish in the ack callback without an inspector tick")
	require.Equal(t, internalpb.ImportJobState_Completed, callbacks.importMeta.GetJob(t.Context(), 1).GetState())
	for id, ts := range map[int64]uint64{10: 200, 11: 200, 20: 300} {
		require.Equal(t, ts, m.GetSegment(t.Context(), id).GetCommitTimestamp())
		require.False(t, m.GetSegment(t.Context(), id).GetIsInvisible())
	}
}

func TestSegmentChangeImportSchemaMismatchBeforeCommit(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_broadcast", true: "broadcast_started"}[started], func(t *testing.T) {
			setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
			s, _, _ := newImportCommitCallbackTest(t)
			m, _, _ := seedMixProducer(t)
			m.DataViewManager = nil
			schema := readinessVectorSchema()
			schema.Version = 2
			m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: schema, VChannelNames: []string{"v1", "v2"}})
			for id, channel := range map[int64]string{10: "v1", 11: "v1", 20: "v2"} {
				require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
					ID: id, CollectionID: 100, PartitionID: 1, InsertChannel: channel, State: commonpb.SegmentState_Flushed,
					IsImporting: true, IsSorted: true, NumOfRows: 10, SchemaVersion: 1,
					Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: id}}}},
				})))
			}
			s.meta = m
			if started {
				require.NoError(t, s.importMeta.UpdateJob(t.Context(), 1, bulkimport.UpdateJobCommitBroadcastStarted))
			}
			job := s.importMeta.GetJob(t.Context(), 1)
			require.ErrorIs(t, s.prepareImportPublication(t.Context(), job), merr.ErrImportSysFailed)
			job = s.importMeta.GetJob(t.Context(), 1)
			if started {
				require.Equal(t, internalpb.ImportJobState_Uncommitted, job.GetState())
				require.True(t, job.GetCommitBroadcastStarted())
			} else {
				require.Equal(t, internalpb.ImportJobState_Failed, job.GetState())
				require.NoError(t, m.AbortFailedImportGroups(t.Context(), 1))
				require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 10).GetState())
			}
		})
	}
}

func TestSegmentChangeCDCImportPublishesReadyGroupWithoutInspectorTick(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, _, _ := seedMixProducer(t)
	m.DataViewManager = nil
	m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: readinessVectorSchema(), VChannelNames: []string{"v1"}})
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, PartitionID: 1, InsertChannel: "v1", State: commonpb.SegmentState_Flushed,
		IsImporting: true, IsSorted: true, NumOfRows: 10,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 10, TimestampTo: 100}}}},
	})))
	s := &Server{meta: m, allocator: meta.NewMockAllocator(t)}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 100}}
	handled, err := s.stageImportChangeFromSource(t.Context(), job, "v1", []int64{10}, 200, model.SegmentChangeSourceCDCReplicated)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, model.SegmentChangeStateCommitted, m.ProducerChangeGroup(model.SegmentChangeSourceCDCReplicated, 1, "v1").State)
	require.False(t, m.GetSegment(t.Context(), 10).GetIsInvisible())
}

func TestSegmentChangeCDCImportWaitsForUnreadyGroup(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.EnableSortCompaction, "true")
	m, _, _ := seedMixProducer(t)
	m.DataViewManager = nil
	m.AddCollection(&meta.CollectionInfo{ID: 100, Schema: readinessVectorSchema(), VChannelNames: []string{"v1"}})
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, PartitionID: 1, InsertChannel: "v1", State: commonpb.SegmentState_Flushed,
		IsImporting: true, NumOfRows: 10,
		Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 10, TimestampTo: 100}}}},
	})))
	s := &Server{meta: m, allocator: meta.NewMockAllocator(t)}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 1, CollectionID: 100}}
	handled, err := s.stageImportChangeFromSource(t.Context(), job, "v1", []int64{10}, 200, model.SegmentChangeSourceCDCReplicated)
	require.True(t, handled)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, model.SegmentChangeStateStaged, m.ProducerChangeGroup(model.SegmentChangeSourceCDCReplicated, 1, "v1").State)
	require.True(t, m.GetSegment(t.Context(), 10).GetIsInvisible())
}

func TestSegmentChangeSchemaBumpReplacement(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, task, result := seedMixProducer(t)
	task.Type = datapb.CompactionType_BumpSchemaVersionCompaction
	task.InputSegments = []int64{2001}
	task.PreAllocatedSegmentIDs = &datapb.IDRange{Begin: 1101, End: 1102}
	result.Segments[0].SegmentID = 1101
	result.Segments[0].StorageVersion = 3
	result.Segments[0].Manifest = packed.MarshalManifestPath("/private/tmp/bump/10/100/1101", 1)
	bt := ctask.NewBumpSchemaVersionTask(task, meta.NewMockAllocator(t), m, newSegmentChangeTaskMeta(t, m), index.NewTestVersionManager())
	require.NoError(t, bt.SaveSegmentMeta(result))
	require.False(t, bt.Process())
	require.True(t, m.GetSegment(t.Context(), 1101).GetIsInvisible())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2001).GetState())
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	require.True(t, bt.Process())
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 2001).GetState())
	require.False(t, m.GetSegment(t.Context(), 1101).GetIsInvisible())
}

func TestSegmentChangeSortRegistrationRecovery(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, task, result := seedMixProducer(t)
	result.Segments[0].IsSorted = false
	_, err := m.CompleteCompactionMutation(t.Context(), task, result)
	require.NoError(t, err)
	// A chunked registration persisted the new lineage but not the new member
	// or the retirement of its invisible sort input.
	g := m.GetSegmentChangeGroup(t.Context(), 10, 5000)
	g.NewSegmentIDs = []int64{1101}
	g.SortJobs = map[int64]model.SegmentChangeSortJob{5001: {InputSegmentID: 1001, OutputSegmentID: 1101}}
	require.NoError(t, m.Catalog.Update(t.Context(), metastore.SaveSegmentChangeGroup(g)))
	recovered := reloadSegmentChangeMeta(t, m)
	require.NoError(t, recovered.ReconcileSegmentChangeGroups(t.Context(), nil, liveSegmentChangeCollection))
	require.Equal(t, model.SegmentChangeStateFailed, recovered.GetSegmentChangeGroup(t.Context(), 10, 5000).State)
	require.Equal(t, commonpb.SegmentState_Dropped, recovered.GetSegment(t.Context(), 1001).GetState())
	require.Equal(t, commonpb.SegmentState_Flushed, recovered.GetSegment(t.Context(), 2001).GetState())
}

type stubSegmentChangeAllocator struct {
	allocator.Allocator
	ts atomic.Uint64
}

func (a *stubSegmentChangeAllocator) AllocTimestamp(context.Context) (uint64, error) {
	return a.ts.Add(1), nil
}

func TestSegmentChangeCopyPublication(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, _, result := seedMixProducer(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7000,
	})))
	task := copysegment.CreateTestCopyTask(10, 1001)
	copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	require.NoError(t, copyMeta.AddTask(t.Context(), task))
	resp := &datapb.QueryCopySegmentResponse{State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, SegmentResults: []*datapb.CopySegmentResult{{SegmentId: 1001, ImportedRows: 84, Binlogs: result.Segments[0].InsertLogs}}}

	// Missing or legacy parent jobs must not stage new copy SegmentChangeGroups.
	require.ErrorContains(t, copysegment.SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, nil), "not found")
	require.Nil(t, m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), ""))

	// Pre-existing persisted SegmentChangeSourceCopySegment groups still recover
	// cleanly and committed groups survive late failed-task cleanup.
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
		meta.UpdateBinlogsOperator(1001, result.Segments[0].InsertLogs, nil, nil, nil),
		meta.UpdateStatusOperator(1001, commonpb.SegmentState_Flushed),
	))
	_, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
		GroupID: task.GetTaskId(), SourceJobID: task.GetTaskId(),
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1001}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), "")
	require.NotNil(t, g)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
	require.NoError(t, copyMeta.UpdateTask(t.Context(), task.GetTaskId(), copysegment.UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress), copysegment.UpdateCopyTaskCleanup(true)))
	ct := task.(*copysegment.Task)
	ct.CreateTaskOnWorker(1, nil, taskcommon.Resource{CPU: 1, Memory: 64 << 20})
	ct.QueryTaskOnWorker(nil)
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, ct.GetState(), "accepted files must not be copied again after worker/task-state loss")
	inspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, g.GroupID).State)
	require.Equal(t, uint64(7000), m.GetSegment(t.Context(), 1001).GetCommitTimestamp(), "file copying must preserve source row/delete timestamps")
	require.NoError(t, copysegment.SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, nil), "lost task-meta response must not reset published members")
	require.NoError(t, copyMeta.UpdateTask(t.Context(), task.GetTaskId(), copysegment.UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskFailed), copysegment.UpdateCopyTaskCleanup(true)))
	(&copysegment.Inspector{Ctx: t.Context(), Meta: m}).ProcessFailed(task)
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1001).GetState(), "late task failure cannot withdraw a committed group")
	require.NoError(t, copysegment.CleanupRejectedCopy(t.Context(), task, m, copyMeta))
	require.False(t, copyMeta.GetTask(t.Context(), task.GetTaskId()).GetCleanupRequired())
}

func newLegacyCopySegmentChangeMeta(t *testing.T) (*meta.Meta, []*datapb.FieldBinlog) {
	t.Helper()
	catalog := kvcatalog.NewCatalog(meta.NewMetaMemoryKV(), "")
	m, err := meta.NewMeta(t.Context(), catalog, nil, meta.NewMetaStoreWithCollections(catalog, 10), nil, meta.NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	m.AddCollection(&meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-1"}})
	require.NoError(t, m.UpdateChannelCheckpoint(t.Context(), "ch-1", &msgpb.MsgPosition{
		ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1},
	}))
	manager := dataview.NewManager(m.Catalog, m.LoadableProjection)
	m.DataViewManager = manager
	_, err = manager.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{
		CollectionID:    10,
		VChannels:       []string{"ch-1"},
		TransformStarts: map[string]uint64{"ch-1": 1000},
	})
	require.NoError(t, err)
	_, err = manager.RecomputeNow(t.Context(), 10, m.LoadableProjection)
	require.NoError(t, err)
	logs := []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 11, EntriesNum: 84}}}}
	return m, logs
}

func reloadLegacyCopySegmentChangeMeta(t *testing.T, old *meta.Meta) *meta.Meta {
	t.Helper()
	m, err := meta.NewMeta(t.Context(), old.Catalog, nil, meta.NewMetaStoreWithCollections(old.Catalog, 10), nil, meta.NoDomainMetas)
	require.NoError(t, err)
	t.Cleanup(m.CloseManifestCommitExecutor)
	m.AddCollection(&meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-1"}})
	return m
}

func TestSegmentChangeLegacyCopyCheckerAbortsReadyGroupBeforePublish(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, insertLogs := newLegacyCopySegmentChangeMeta(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7000,
	})))
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
		meta.UpdateBinlogsOperator(1001, insertLogs, nil, nil, nil),
	))

	task := copysegment.CreateTestCopyTask(10, 1001)
	copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)
	legacyJob := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             task.GetJobId(),
			CollectionId:      10,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			IdMappings:        task.GetIdMappings(),
		},
	}
	require.NoError(t, copyMeta.AddJob(t.Context(), legacyJob))
	require.NoError(t, copyMeta.AddTask(t.Context(), task))

	// Stage and advance the legacy copy group to READY, then run Checker before
	// segmentChangeInspector's publish tick: Checker must abort the READY group
	// before exposing Failed so the segment never becomes visible.
	group1, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
		GroupID: task.GetTaskId(), SourceJobID: task.GetTaskId(),
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1001}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	readyGroup1 := group1.Clone()
	readyGroup1.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), readyGroup1))
	require.Equal(t, model.SegmentChangeStateReady, m.GetSegmentChangeGroup(t.Context(), 10, task.GetTaskId()).State)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())

	scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})

	oldInterval := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
	defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldInterval)
	checker := copysegment.NewCopySegmentChecker(t.Context(), m, nil, nil, copyMeta)
	checkerDone := make(chan struct{})
	go func() {
		defer close(checkerDone)
		checker.Start()
	}()
	stopChecker := func() {
		checker.Close()
		<-checkerDone
	}
	defer stopChecker()

	require.Eventually(t, func() bool {
		job := copyMeta.GetJob(t.Context(), task.GetJobId())
		return job != nil && job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed
	}, 5*time.Second, 10*time.Millisecond)

	// Even if segmentChangeInspector runs now, the aborted group cannot publish 1001 visible.
	scInspector.checkAllGroups(t.Context())
	if seg := m.GetSegment(t.Context(), 1001); seg != nil {
		require.True(t, seg.GetIsInvisible() || seg.GetState() == commonpb.SegmentState_Dropped,
			"aborted legacy copy group must never become visible after job failure")
	}

	// Verify already-Committed group is preserved if Checker fails the job concurrently.
	// Commit group 2002 before adding job 200 to copyMeta so Checker's background loop
	// only observes job 200 after the group is already Committed.
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1002, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7001,
	})))
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
		meta.UpdateBinlogsOperator(1002, insertLogs, nil, nil, nil),
	))
	task2 := copysegment.CreateTestCopyTask(10, 1002).(*copysegment.Task)
	task2.Task.Load().TaskId = 2002
	task2.Task.Load().JobId = 200
	_, staged2, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
		GroupID: 2002, SourceJobID: 2002,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1002}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged2)
	scInspector.checkAllGroups(t.Context())
	scInspector.checkAllGroups(t.Context())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 2002).State)

	job2 := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId:             200,
			CollectionId:      10,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			IdMappings:        task2.GetIdMappings(),
		},
	}
	require.NoError(t, copyMeta.AddTask(t.Context(), task2))
	require.NoError(t, copyMeta.AddJob(t.Context(), job2))

	require.Eventually(t, func() bool {
		job := copyMeta.GetJob(t.Context(), 200)
		return job != nil && job.GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed
	}, 5*time.Second, 10*time.Millisecond)
	(&copysegment.Inspector{Ctx: t.Context(), Meta: m, CopyMeta: copyMeta}).ProcessFailed(task2)
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1002).GetState(),
		"already-committed group must not be withdrawn by ProcessFailed")
}

type stubLostCopyCluster struct {
	session.Cluster
}

func (s *stubLostCopyCluster) QueryCopySegment(nodeID int64, _ *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	return nil, merr.WrapErrNodeNotFound(nodeID)
}

func TestSegmentChangeLegacyCopyCommittedSurvivesCleanerAndRestart(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, insertLogs := newLegacyCopySegmentChangeMeta(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1003, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7002,
	})))
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
		meta.UpdateBinlogsOperator(1003, insertLogs, nil, nil, nil),
	))

	task := copysegment.CreateTestCopyTask(10, 1003).(*copysegment.Task)
	task.Task.Load().TaskId = 3002
	task.Task.Load().JobId = 300
	task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
	copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)

	_, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
		GroupID: 3002, SourceJobID: 3002,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1003}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)

	scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
	scInspector.checkAllGroups(t.Context())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 3002).State)
	require.False(t, m.GetSegment(t.Context(), 1003).GetIsInvisible())
	require.False(t, m.GetSegment(t.Context(), 1003).GetIsImporting())

	job := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 300, CollectionId: 10,
			State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
			CreatesCollection: false,
			IdMappings:        task.GetIdMappings(),
		},
	}
	require.NoError(t, copyMeta.AddTask(t.Context(), task))
	require.NoError(t, copyMeta.AddJob(t.Context(), job))

	// Run real segmentChangeCleaner: COMMITTED copy group must be retained while
	// task 3002 still exists under Failed job 300.
	cleaner := &segmentChangeCleaner{mt: m, copyMeta: copyMeta}
	cleaner.clean(t.Context(), m.GetSegmentChangeGroupsByCollection(t.Context(), 10))
	require.NotNil(t, m.GetSegmentChangeGroup(t.Context(), 10, 3002),
		"cleaner must retain COMMITTED copy group while task still exists under a Failed job")

	// Repeated inspector sweeps after cleaner runs must keep committed segment 1003 Flushed.
	oldInterval := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
	defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldInterval)
	csInspector := copysegment.NewCopySegmentInspector(t.Context(), m, copyMeta, nil, nil)
	inspDone := make(chan struct{})
	go func() {
		defer close(inspDone)
		csInspector.Start()
	}()
	time.Sleep(50 * time.Millisecond)
	csInspector.Close()
	<-inspDone
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1003).GetState())

	// Simulate coordinator restart from persisted catalog, run cleaner + inspector again.
	reloadedMeta := reloadLegacyCopySegmentChangeMeta(t, m)
	reloadedCopyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), reloadedMeta.Catalog, reloadedMeta, nil, nil, nil)
	require.NoError(t, err)
	reloadedCleaner := &segmentChangeCleaner{mt: reloadedMeta, copyMeta: reloadedCopyMeta}
	reloadedCleaner.clean(t.Context(), reloadedMeta.GetSegmentChangeGroupsByCollection(t.Context(), 10))
	require.NotNil(t, reloadedMeta.GetSegmentChangeGroup(t.Context(), 10, 3002))

	reloadedTask := reloadedCopyMeta.GetTask(t.Context(), 3002)
	require.NotNil(t, reloadedTask)
	(&copysegment.Inspector{Ctx: t.Context(), Meta: reloadedMeta, CopyMeta: reloadedCopyMeta}).ProcessFailed(reloadedTask)
	require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1003).GetState())
}

type faultInjectCatalog struct {
	metastore.GenericCatalog
	onUpdate func(context.Context, ...metastore.UpdateAction) error
}

func (c *faultInjectCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if c.onUpdate != nil {
		if err := c.onUpdate(ctx, actions...); err != nil {
			return err
		}
	}
	return c.GenericCatalog.Update(ctx, actions...)
}

func assertRecoveredDataViewHasChannelAndSegments(t *testing.T, catalog metastore.GenericCatalog, collID int64, channel string, expectedSegIDs []int64) {
	t.Helper()
	views, err := metastore.ListDataViews(t.Context(), catalog)
	require.NoError(t, err)
	require.NotEmpty(t, views, "expected persisted DataViews after startup recovery")
	var foundView *viewpb.DataViewOfCollection
	for _, view := range views {
		if view.GetCollectionId() != collID {
			continue
		}
		if foundView == nil ||
			view.GetDataVersion().GetStreamingVersion() > foundView.GetDataVersion().GetStreamingVersion() ||
			(view.GetDataVersion().GetStreamingVersion() == foundView.GetDataVersion().GetStreamingVersion() &&
				view.GetDataVersion().GetCompactVersion() > foundView.GetDataVersion().GetCompactVersion()) {
			foundView = view
		}
	}
	require.NotNil(t, foundView, "expected recovered DataView for collection %d", collID)
	var (
		foundChannel bool
		actualSegIDs []int64
	)
	for _, shard := range foundView.GetShards() {
		if shard.GetVchannel() == channel {
			foundChannel = true
		}
		for _, part := range shard.GetPartitions() {
			actualSegIDs = append(actualSegIDs, part.GetSegmentIds()...)
		}
	}
	require.True(t, foundChannel, "expected channel %s in recovered DataView for collection %d", channel, collID)
	require.ElementsMatch(t, expectedSegIDs, actualSegIDs)
}

func runStartupLegacyCopyRecovery(t *testing.T, reloadedMeta *meta.Meta) (copysegment.CopySegmentMeta, dataview.Manager) {
	t.Helper()
	svr := &Server{
		ctx:     t.Context(),
		catalog: reloadedMeta.Catalog,
		dataViewCollectionRecoveryValidator: func(context.Context, int64) (bool, error) {
			return true, nil
		},
	}
	listedViews, err := metastore.ListDataViews(t.Context(), reloadedMeta.Catalog)
	require.NoError(t, err)
	copyMeta, manager, err := svr.recoverCopyMetaAndDataViews(
		reloadedMeta,
		domainMetas{},
		nil,
		func() ([]*viewpb.DataViewOfCollection, error) { return listedViews, nil },
	)
	require.NoError(t, err)
	return copyMeta, manager
}

func TestSegmentChangeLegacyPartialRestoreFailedJobDropsL1BeforeQueryRecovery(t *testing.T) {
	t.Run("partial_308_l1_visible_l0_importing_fenced_before_first_recovery", func(t *testing.T) {
		// Models a 3.0.8 partial restore failure: finishJob already cleared IsImporting
		// on L1 (making it Flushed & visible without a SegmentChangeGroup), then L0
		// delete publication failed and the timed-out job marked the task Failed before
		// upgrade. Real Server.recoverCopyMetaAndDataViews fences both before DataView
		// recovery so the very first recovery view excludes both L1 and L0.
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1010, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsImporting: false, IsInvisible: false, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7010,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1010, insertLogs, nil, nil, nil),
		))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1011, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
			IsImporting: true, IsInvisible: false, NumOfRows: 10,
		})))

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)

		mappings := []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: 1010, PartitionId: 100},
			{SourceSegmentId: 2, TargetSegmentId: 1011, PartitionId: 100},
		}
		failedTask := copysegment.CreateTestCopyTask(10, 1010).(*copysegment.Task)
		failedTask.Task.Load().TaskId = 3010
		failedTask.Task.Load().JobId = 310
		failedTask.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskFailed
		failedTask.Task.Load().IdMappings = mappings
		failedJob := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 310, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings:        mappings,
			},
		}
		require.NoError(t, copyMeta.AddTask(t.Context(), failedTask))
		require.NoError(t, copyMeta.AddJob(t.Context(), failedJob))

		// Simulate upgrade/restart via the REAL production recovery entry point.
		reloadedMeta := reloadLegacyCopySegmentChangeMeta(t, m)
		_, _ = runStartupLegacyCopyRecovery(t, reloadedMeta)
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 10, "ch-1", nil)

		unindexedPatch := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).Return([]int64{}).Build()
		defer unindexedPatch.UnPatch()

		handler := &ServerHandler{s: &Server{
			ctx:  t.Context(),
			meta: reloadedMeta,
			domainMetas: domainMetas{
				indexMeta:          &index.IndexMeta{},
				partitionStatsMeta: &partitionstats.PartitionStatsMeta{PartitionStatsInfos: map[string]map[int64]*partitionstats.PartitionStatsInfo{}},
			},
		}}

		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1010).GetState())
		require.False(t, reloadedMeta.GetSegment(t.Context(), 1010).GetIsImporting())
		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1011).GetState())
		require.False(t, reloadedMeta.GetSegment(t.Context(), 1011).GetIsImporting())

		// The very first query recovery view (before Inspector timer ever fires) must be empty.
		first := handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch-1", CollectionID: 10})
		require.Empty(t, first.GetFlushedSegmentIds(), "partial 3.0.8 L1 must not be exposed to first query recovery")
		require.Empty(t, first.GetLevelZeroSegmentIds())
	})

	t.Run("two_tasks_reverse_order_l1_write_failure_preserves_l0_then_restart_fences_both", func(t *testing.T) {
		// Models a 3.0.8 job still Executing after both L1 and L0 were made visible
		// (tasks Completed, no SegmentChangeGroup), where the L0 task has a lower ID
		// than the L1 task. Failing ONLY the L1 drop write must NOT drop L0 first,
		// and restarting between the two writes must fence both before first recovery.
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1020, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsImporting: false, IsInvisible: false, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7020,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1020, insertLogs, nil, nil, nil),
		))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1021, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
			IsImporting: false, IsInvisible: false, NumOfRows: 10,
		})))

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)

		// L0 task has lower ID (3009) than L1 task (3010) to exercise reverse task order.
		l0Task := copysegment.CreateTestCopyTask(10, 1021).(*copysegment.Task)
		l0Task.Task.Load().TaskId = 3009
		l0Task.Task.Load().JobId = 311
		l0Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		l1Task := copysegment.CreateTestCopyTask(10, 1020).(*copysegment.Task)
		l1Task.Task.Load().TaskId = 3010
		l1Task.Task.Load().JobId = 311
		l1Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted

		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 311, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings:        append(l0Task.GetIdMappings(), l1Task.GetIdMappings()...),
			},
		}
		require.NoError(t, copyMeta.AddTask(t.Context(), l0Task))
		require.NoError(t, copyMeta.AddTask(t.Context(), l1Task))
		require.NoError(t, copyMeta.AddJob(t.Context(), job))

		// Fail ONLY the L1 (1020) segment drop write during Inspector cleanup;
		// L0 (1021) writes are allowed to pass through to prove L0 is never attempted.
		var l1FailAttempts atomic.Int32
		var origUpdate func(*kvcatalog.Catalog, context.Context, ...metastore.UpdateAction) error
		l1FailPatch := mockey.Mock((*kvcatalog.Catalog).Update).Origin(&origUpdate).To(
			func(c *kvcatalog.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
				for _, action := range actions {
					if seg, ok := action.Entry.(*datapb.SegmentInfo); ok && seg.GetID() == 1020 {
						l1FailAttempts.Add(1)
						return merr.ErrServiceUnavailable
					}
				}
				return origUpdate(c, callCtx, actions...)
			},
		).Build()

		oldInterval := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
		defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldInterval)
		csInspector := copysegment.NewCopySegmentInspector(t.Context(), m, copyMeta, nil, nil)
		inspDone := make(chan struct{})
		go func() {
			defer close(inspDone)
			csInspector.Start()
		}()
		require.Eventually(t, func() bool { return l1FailAttempts.Load() > 0 }, 2*time.Second, 10*time.Millisecond)
		csInspector.Close()
		<-inspDone
		l1FailPatch.UnPatch()

		// Because L1 drop failed, L0 MUST NOT have been dropped ahead of L1.
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1020).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1021).GetState(),
			"L0 must remain intact whenever any non-L0 target of the legacy job fails to drop")

		// Simulate restart after interrupted cleanup via REAL Server.recoverCopyMetaAndDataViews.
		reloadedMeta := reloadLegacyCopySegmentChangeMeta(t, m)
		_, _ = runStartupLegacyCopyRecovery(t, reloadedMeta)
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 10, "ch-1", nil)

		unindexedPatch := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).Return([]int64{}).Build()
		defer unindexedPatch.UnPatch()

		handler := &ServerHandler{s: &Server{
			ctx:  t.Context(),
			meta: reloadedMeta,
			domainMetas: domainMetas{
				indexMeta:          &index.IndexMeta{},
				partitionStatsMeta: &partitionstats.PartitionStatsMeta{PartitionStatsInfos: map[string]map[int64]*partitionstats.PartitionStatsInfo{}},
			},
		}}
		first := handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch-1", CollectionID: 10})
		require.Empty(t, first.GetFlushedSegmentIds(), "first query recovery after restart must not expose L1")
		require.Empty(t, first.GetLevelZeroSegmentIds())
		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1020).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1021).GetState())
	})

	t.Run("compacted_l1_descendant_preserves_independent_l0_on_restart", func(t *testing.T) {
		// Models 3.0.8 mix compaction A,B -> C before Executing job saved Completed:
		// A (1030) and B (1031) are already Dropped, their compaction descendant C (1033)
		// is Flushed, and independent L0 (1032) still holds deletes that apply to C.
		// Startup fencing and Inspector must preserve L0 (1032) while C is alive.
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		for _, id := range []int64{1030, 1031} {
			require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: id, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
				State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1,
				IsImporting: false, IsInvisible: false, IsSorted: true, NumOfRows: 42,
			})))
		}
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1033, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			CompactionFrom: []int64{1030, 1031},
			IsImporting:    false, IsInvisible: false, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7033,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1033, insertLogs, nil, nil, nil),
		))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1032, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
			IsImporting: false, IsInvisible: false, NumOfRows: 10,
			Binlogs: insertLogs,
		})))

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)

		l1Task := copysegment.CreateTestCopyTask(10, 1030).(*copysegment.Task)
		l1Task.Task.Load().TaskId = 3012
		l1Task.Task.Load().JobId = 312
		l1Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		l1Task.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: 1030, PartitionId: 100},
			{SourceSegmentId: 2, TargetSegmentId: 1031, PartitionId: 100},
		}
		l0Task := copysegment.CreateTestCopyTask(10, 1032).(*copysegment.Task)
		l0Task.Task.Load().TaskId = 3013
		l0Task.Task.Load().JobId = 312
		l0Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 312, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: false,
				IdMappings:        append(l1Task.GetIdMappings(), l0Task.GetIdMappings()...),
			},
		}
		require.NoError(t, copyMeta.AddTask(t.Context(), l1Task))
		require.NoError(t, copyMeta.AddTask(t.Context(), l0Task))
		require.NoError(t, copyMeta.AddJob(t.Context(), job))

		reloadedMeta := reloadLegacyCopySegmentChangeMeta(t, m)
		reloadedCopyMeta, _ := runStartupLegacyCopyRecovery(t, reloadedMeta)
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 10, "ch-1", []int64{1033})

		// Independent L0 (1032) must remain Flushed & active alongside compaction descendant C (1033).
		require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1033).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1032).GetState())
		require.False(t, reloadedMeta.GetSegment(t.Context(), 1032).GetIsImporting())

		// Even after Checker marks job Failed and Inspector sweeps, L0 (1032) stays preserved while C is alive.
		require.NoError(t, reloadedCopyMeta.UpdateJobStateAndReleaseRef(t.Context(), 312,
			copysegment.UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed)))
		require.NoError(t, copysegment.FenceLegacyUpgradeTargets(t.Context(), reloadedMeta, reloadedCopyMeta))
		require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1032).GetState())

		unindexedPatch := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).Return([]int64{}).Build()
		defer unindexedPatch.UnPatch()
		handler := &ServerHandler{s: &Server{
			ctx:  t.Context(),
			meta: reloadedMeta,
			domainMetas: domainMetas{
				indexMeta:          &index.IndexMeta{},
				partitionStatsMeta: &partitionstats.PartitionStatsMeta{PartitionStatsInfos: map[string]map[int64]*partitionstats.PartitionStatsInfo{}},
			},
		}}
		vchan := handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch-1", CollectionID: 10})
		require.Equal(t, []int64{1033}, vchan.GetFlushedSegmentIds())
		require.Equal(t, []int64{1032}, vchan.GetLevelZeroSegmentIds(),
			"query recovery must retain L0 deletes alongside live compaction descendant C")
	})

	t.Run("two_hop_compaction_with_gcd_intermediate_preserves_l0_on_sweep_and_restart", func(t *testing.T) {
		// Models A (1034), B (1035) -> C (1036) -> D (1037) with independent Flushed
		// L0 (1038), followed by GC removing intermediate C (1036) so GetCompactionTo
		// from A/B no longer reaches D. Both repeated Inspector/fencing sweeps and
		// restart must retain L0 (1038) alongside D (1037) in query recovery.
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		for _, id := range []int64{1034, 1035} {
			require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: id, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
				State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1,
				IsImporting: false, IsInvisible: false, IsSorted: true, NumOfRows: 42,
			})))
		}
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1036, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Dropped, Level: datapb.SegmentLevel_L1,
			CompactionFrom: []int64{1034, 1035},
			IsImporting:    false, IsInvisible: false, IsSorted: true, NumOfRows: 84,
		})))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1037, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			CompactionFrom: []int64{1036},
			IsImporting:    false, IsInvisible: false, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7037,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1037, insertLogs, nil, nil, nil),
		))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1038, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0,
			IsImporting: false, IsInvisible: false, NumOfRows: 10, Binlogs: insertLogs,
		})))

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)
		l1Task := copysegment.CreateTestCopyTask(10, 1034).(*copysegment.Task)
		l1Task.Task.Load().TaskId = 3014
		l1Task.Task.Load().JobId = 316
		l1Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		l1Task.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 1, TargetSegmentId: 1034, PartitionId: 100},
			{SourceSegmentId: 2, TargetSegmentId: 1035, PartitionId: 100},
		}
		l0Task := copysegment.CreateTestCopyTask(10, 1038).(*copysegment.Task)
		l0Task.Task.Load().TaskId = 3015
		l0Task.Task.Load().JobId = 316
		l0Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 316, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobFailed,
				CreatesCollection: false,
				IdMappings:        append(l1Task.GetIdMappings(), l0Task.GetIdMappings()...),
			},
		}
		require.NoError(t, copyMeta.AddTask(t.Context(), l1Task))
		require.NoError(t, copyMeta.AddTask(t.Context(), l0Task))
		require.NoError(t, copyMeta.AddJob(t.Context(), job))

		// Simulate GC removing intermediate C (1036), breaking A/B -> C compactionTo links.
		require.NoError(t, m.DropSegment(t.Context(), 1036))
		require.Nil(t, m.GetSegment(t.Context(), 1036))
		childrenA, _ := m.GetCompactionTo(1034)
		require.Empty(t, childrenA)

		// Subsequent Inspector/fencing sweep must still preserve L0 (1038) alongside D (1037).
		require.NoError(t, copysegment.FenceLegacyUpgradeTargets(t.Context(), m, copyMeta))
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1037).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 1038).GetState())

		// Restart and run real startup recovery; both D and L0 must remain query-recoverable.
		reloadedMeta := reloadLegacyCopySegmentChangeMeta(t, m)
		_, _ = runStartupLegacyCopyRecovery(t, reloadedMeta)
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 10, "ch-1", []int64{1037})

		unindexedPatch := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).Return([]int64{}).Build()
		defer unindexedPatch.UnPatch()
		handler := &ServerHandler{s: &Server{
			ctx:  t.Context(),
			meta: reloadedMeta,
			domainMetas: domainMetas{
				indexMeta:          &index.IndexMeta{},
				partitionStatsMeta: &partitionstats.PartitionStatsMeta{PartitionStatsInfos: map[string]map[int64]*partitionstats.PartitionStatsInfo{}},
			},
		}}
		vchan := handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch-1", CollectionID: 10})
		require.Equal(t, []int64{1037}, vchan.GetFlushedSegmentIds())
		require.Equal(t, []int64{1038}, vchan.GetLevelZeroSegmentIds(),
			"query recovery must retain L0 deletes alongside D even after intermediate C was GC'd")
	})

	t.Run("committed_l1_preserves_sibling_l0_only_task_and_all_partitions_l0", func(t *testing.T) {
		setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		// Committed L1 (1040) on partition 100.
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1040, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7040,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1040, insertLogs, nil, nil, nil),
		))
		// Sibling L0-only task owns: matching partition L0 (1041), all-partitions L0 (1042),
		// and unrelated partition 200 L0 (1043), all Flushed with IsImporting=true (no group).
		for _, seg := range []*datapb.SegmentInfo{
			{ID: 1041, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0, IsImporting: true, NumOfRows: 10, Binlogs: insertLogs},
			{ID: 1042, CollectionID: 10, PartitionID: common.AllPartitionsID, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0, IsImporting: true, NumOfRows: 10, Binlogs: insertLogs},
			{ID: 1043, CollectionID: 10, PartitionID: 200, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L0, IsImporting: true, NumOfRows: 10, Binlogs: insertLogs},
		} {
			require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(seg)))
		}

		// Commit Task 3020's L1 publication group.
		_, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
			GroupID: 3020, SourceJobID: 3020,
			Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1040}, PreserveMemberTimestamps: true,
		}, true)
		require.NoError(t, err)
		require.True(t, staged)
		scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
		scInspector.checkAllGroups(t.Context())
		require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 3020).State)

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)
		l1Task := copysegment.CreateTestCopyTask(10, 1040).(*copysegment.Task)
		l1Task.Task.Load().TaskId = 3020
		l1Task.Task.Load().JobId = 313
		l1Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		l0Task := copysegment.CreateTestCopyTask(10, 1041).(*copysegment.Task)
		l0Task.Task.Load().TaskId = 3021
		l0Task.Task.Load().JobId = 313
		l0Task.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		l0Task.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{
			{SourceSegmentId: 11, TargetSegmentId: 1041, PartitionId: 100},
			{SourceSegmentId: 12, TargetSegmentId: 1042, PartitionId: common.AllPartitionsID},
			{SourceSegmentId: 13, TargetSegmentId: 1043, PartitionId: 200},
		}
		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 313, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: false,
				IdMappings:        append(l1Task.GetIdMappings(), l0Task.GetIdMappings()...),
			},
		}
		require.NoError(t, copyMeta.AddTask(t.Context(), l1Task))
		require.NoError(t, copyMeta.AddTask(t.Context(), l0Task))
		require.NoError(t, copyMeta.AddJob(t.Context(), job))

		reloadedMeta := reloadLegacyCopySegmentChangeMeta(t, m)
		reloadedCopyMeta, _ := runStartupLegacyCopyRecovery(t, reloadedMeta)
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 10, "ch-1", []int64{1040})

		// Matching partition L0 (1041) and all-partitions L0 (1042) must be preserved
		// with IsImporting cleared; unrelated partition 200 L0 (1043) must be Dropped.
		require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1040).GetState())
		require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1041).GetState())
		require.False(t, reloadedMeta.GetSegment(t.Context(), 1041).GetIsImporting())
		require.Equal(t, commonpb.SegmentState_Flushed, reloadedMeta.GetSegment(t.Context(), 1042).GetState())
		require.False(t, reloadedMeta.GetSegment(t.Context(), 1042).GetIsImporting())
		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1043).GetState())
		require.False(t, reloadedMeta.GetSegment(t.Context(), 1043).GetIsImporting())

		unindexedPatch := mockey.Mock((*index.IndexMeta).GetUnindexedSegments).Return([]int64{}).Build()
		defer unindexedPatch.UnPatch()
		handler := &ServerHandler{s: &Server{
			ctx:  t.Context(),
			meta: reloadedMeta,
			domainMetas: domainMetas{
				indexMeta:          &index.IndexMeta{},
				partitionStatsMeta: &partitionstats.PartitionStatsMeta{PartitionStatsInfos: map[string]map[int64]*partitionstats.PartitionStatsInfo{}},
			},
		}}
		vchan := handler.GetQueryVChanPositions(&meta.ChannelMeta{Name: "ch-1", CollectionID: 10})
		require.Equal(t, []int64{1040}, vchan.GetFlushedSegmentIds())
		require.ElementsMatch(t, []int64{1041, 1042}, vchan.GetLevelZeroSegmentIds(),
			"committed L1 must keep both its partition L0 and all-partitions L0 active")

		// Once committed L1 (1040) is dropped, its dependent L0s can be cleanly retired.
		require.NoError(t, reloadedMeta.UpdateSegmentsInfo(t.Context(),
			meta.UpdateStatusOperator(1040, commonpb.SegmentState_Dropped)))
		require.NoError(t, copysegment.FenceLegacyUpgradeTargets(t.Context(), reloadedMeta, reloadedCopyMeta))
		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1041).GetState())
		require.Equal(t, commonpb.SegmentState_Dropped, reloadedMeta.GetSegment(t.Context(), 1042).GetState())
	})

	t.Run("cross_collection_partial_failure_and_initial_dataview_build_failure_retry", func(t *testing.T) {
		catalog := kvcatalog.NewCatalog(meta.NewMetaMemoryKV(), "")
		m, err := meta.NewMeta(t.Context(), catalog, nil, meta.NewMetaStoreWithCollections(catalog, 10, 11), nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(m.CloseManifestCommitExecutor)
		m.AddCollection(&meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-1"}})
		m.AddCollection(&meta.CollectionInfo{ID: 11, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-2"}})
		require.NoError(t, m.UpdateChannelCheckpoint(t.Context(), "ch-1", &msgpb.MsgPosition{
			ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1},
		}))
		require.NoError(t, m.UpdateChannelCheckpoint(t.Context(), "ch-2", &msgpb.MsgPosition{
			ChannelName: "ch-2", Timestamp: 1000, MsgID: []byte{2},
		}))

		logs := []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 11, EntriesNum: 84}}}}
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1050, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsImporting: false, IsInvisible: false, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7050,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(), meta.UpdateBinlogsOperator(1050, logs, nil, nil, nil)))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1051, CollectionID: 11, PartitionID: 101, InsertChannel: "ch-2",
			State: commonpb.SegmentState_Flushed, Level: datapb.SegmentLevel_L1,
			IsImporting: false, IsInvisible: false, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7051,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(), meta.UpdateBinlogsOperator(1051, logs, nil, nil, nil)))

		// Seed a stale persisted DataView for collection 10 that still includes 1050.
		oldMgr := dataview.NewManager(m.Catalog, m.LoadableProjection)
		_, err = oldMgr.OnCreateCollection(t.Context(), dataview.CreateCollectionDataViewEvent{
			CollectionID:    10,
			VChannels:       []string{"ch-1"},
			TransformStarts: map[string]uint64{"ch-1": 1000},
		})
		require.NoError(t, err)
		_, err = oldMgr.RecomputeNow(t.Context(), 10, m.LoadableProjection)
		require.NoError(t, err)
		assertRecoveredDataViewHasChannelAndSegments(t, m.Catalog, 10, "ch-1", []int64{1050})

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)
		for _, tc := range []struct {
			jobID, taskID, collID, segID, partID int64
		}{
			{314, 3030, 10, 1050, 100},
			{315, 3031, 11, 1051, 101},
		} {
			tk := copysegment.CreateTestCopyTask(tc.collID, tc.segID).(*copysegment.Task)
			tk.Task.Load().TaskId = tc.taskID
			tk.Task.Load().JobId = tc.jobID
			tk.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
			tk.Task.Load().IdMappings = []*datapb.CopySegmentIDMapping{{SourceSegmentId: 1, TargetSegmentId: tc.segID, PartitionId: tc.partID}}
			jb := &copysegment.Job{
				CopySegmentJob: &datapb.CopySegmentJob{
					JobId: tc.jobID, CollectionId: tc.collID,
					State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
					CreatesCollection: false,
					IdMappings:        tk.GetIdMappings(),
				},
			}
			require.NoError(t, copyMeta.AddTask(t.Context(), tk))
			require.NoError(t, copyMeta.AddJob(t.Context(), jb))
		}

		// Reload from catalog and inject:
		// 1) First drop of collection 11's segment 1051 fails after collection 10's 1050 already dropped.
		// 2) First DataView creation for collection 11 fails so RecoverManager omits it;
		//    reconcileLegacyCopyDataViews must detect Latest(11)==nil and force retry.
		var (
			failSeg1051Once atomic.Bool
			failDV11Once    atomic.Bool
		)
		failSeg1051Once.Store(true)
		failDV11Once.Store(true)
		faultCat := &faultInjectCatalog{
			GenericCatalog: m.Catalog,
			onUpdate: func(_ context.Context, actions ...metastore.UpdateAction) error {
				for _, action := range actions {
					if seg, ok := action.Entry.(*datapb.SegmentInfo); ok && seg.GetID() == 1051 {
						if failSeg1051Once.CompareAndSwap(true, false) {
							return merr.ErrServiceUnavailable
						}
					}
					if dv, ok := action.Entry.(*viewpb.DataViewOfCollection); ok && dv.GetCollectionId() == 11 {
						if failDV11Once.CompareAndSwap(true, false) {
							return merr.ErrServiceUnavailable
						}
					}
				}
				return nil
			},
		}
		reloadedMeta, err := meta.NewMeta(t.Context(), faultCat, nil, meta.NewMetaStoreWithCollections(faultCat, 10, 11), nil, meta.NoDomainMetas)
		require.NoError(t, err)
		t.Cleanup(reloadedMeta.CloseManifestCommitExecutor)
		reloadedMeta.AddCollection(&meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-1"}})
		reloadedMeta.AddCollection(&meta.CollectionInfo{ID: 11, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-2"}})

		_, _ = runStartupLegacyCopyRecovery(t, reloadedMeta)
		require.False(t, failSeg1051Once.Load(), "cross-collection fencing retry must have been exercised")
		require.False(t, failDV11Once.Load(), "initial DataView build failure retry must have been exercised")

		// Both collection 10 (whose stale DataView had 1050 before retry!) and
		// collection 11 (whose initial DataView build failed once!) must have
		// confirmed DataViews with their expected channels and zero legacy segments.
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 10, "ch-1", nil)
		assertRecoveredDataViewHasChannelAndSegments(t, reloadedMeta.Catalog, 11, "ch-2", nil)
	})
}

func TestSegmentChangeLegacyCopyWorkerLossAndLateSyncAbortSiblingGroup(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")

	t.Run("lost_worker_aborts_sibling_ready_group", func(t *testing.T) {
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1004, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7003,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1004, insertLogs, nil, nil, nil),
		))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1005, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Importing, IsImporting: true,
		})))

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)

		taskA := copysegment.CreateTestCopyTask(10, 1004).(*copysegment.Task)
		taskA.Task.Load().TaskId = 4001
		taskA.Task.Load().JobId = 400
		taskA.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		taskB := copysegment.CreateTestCopyTask(10, 1005).(*copysegment.Task)
		taskB.Ctx = t.Context()
		taskB.Meta = m
		taskB.CopyMeta = copyMeta
		taskB.Task.Load().TaskId = 4002
		taskB.Task.Load().JobId = 400
		taskB.Task.Load().NodeId = 99
		taskB.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskInProgress

		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 400, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: false,
				IdMappings:        append(taskA.GetIdMappings(), taskB.GetIdMappings()...),
			},
		}
		require.NoError(t, copyMeta.AddJob(t.Context(), job))
		require.NoError(t, copyMeta.AddTask(t.Context(), taskA))
		require.NoError(t, copyMeta.AddTask(t.Context(), taskB))

		// Sibling task A has a READY group waiting for segmentChangeInspector.
		groupA, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
			GroupID: 4001, SourceJobID: 4001,
			Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1004}, PreserveMemberTimestamps: true,
		}, true)
		require.NoError(t, err)
		require.True(t, staged)
		readyA := groupA.Clone()
		readyA.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), readyA))

		// Task B reports lost worker BEFORE any Checker tick runs: task fails
		// without blocking on Meta.groupMu or prematurely exposing Failed job.
		taskB.QueryTaskOnWorker(&stubLostCopyCluster{})
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(t.Context(), 4002).GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copyMeta.GetJob(t.Context(), 400).GetState())

		// Checker aborts sibling group 4001 before transitioning job 400 to Failed.
		oldInterval := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
		defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldInterval)
		checker := copysegment.NewCopySegmentChecker(t.Context(), m, nil, nil, copyMeta)
		checkerDone := make(chan struct{})
		go func() {
			defer close(checkerDone)
			checker.Start()
		}()
		require.Eventually(t, func() bool {
			return copyMeta.GetJob(t.Context(), 400).GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed
		}, 2*time.Second, 10*time.Millisecond)
		checker.Close()
		<-checkerDone

		// Sibling group 4001 was already aborted so segmentChangeInspector cannot publish 1004.
		scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
		scInspector.checkAllGroups(t.Context())
		if seg := m.GetSegment(t.Context(), 1004); seg != nil {
			require.True(t, seg.GetIsInvisible() || seg.GetState() == commonpb.SegmentState_Dropped,
				"sibling READY group must be aborted before Checker exposes Failed job")
		}
	})

	t.Run("late_sync_aborts_sibling_ready_group", func(t *testing.T) {
		m, insertLogs := newLegacyCopySegmentChangeMeta(t)
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1006, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7004,
		})))
		require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
			meta.UpdateBinlogsOperator(1006, insertLogs, nil, nil, nil),
		))
		require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: 1007, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
			State: commonpb.SegmentState_Importing, IsImporting: true,
		})))

		copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)

		taskA := copysegment.CreateTestCopyTask(10, 1006).(*copysegment.Task)
		taskA.Task.Load().TaskId = 4003
		taskA.Task.Load().JobId = 401
		taskA.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskCompleted
		taskB := copysegment.CreateTestCopyTask(10, 1007).(*copysegment.Task)
		taskB.Ctx = t.Context()
		taskB.Meta = m
		taskB.CopyMeta = copyMeta
		taskB.Task.Load().TaskId = 4004
		taskB.Task.Load().JobId = 401
		taskB.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskInProgress

		job := &copysegment.Job{
			CopySegmentJob: &datapb.CopySegmentJob{
				JobId: 401, CollectionId: 10,
				State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
				CreatesCollection: false,
				IdMappings:        append(taskA.GetIdMappings(), taskB.GetIdMappings()...),
			},
		}
		require.NoError(t, copyMeta.AddJob(t.Context(), job))
		require.NoError(t, copyMeta.AddTask(t.Context(), taskA))
		require.NoError(t, copyMeta.AddTask(t.Context(), taskB))

		groupA, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
			GroupID: 4003, SourceJobID: 4003,
			Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1006}, PreserveMemberTimestamps: true,
		}, true)
		require.NoError(t, err)
		require.True(t, staged)
		readyA := groupA.Clone()
		readyA.State = model.SegmentChangeStateReady
		require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), readyA))

		// Late completion sync on task B rejects legacy job BEFORE any Checker tick runs:
		// task fails without blocking on Meta.groupMu or prematurely exposing Failed job.
		syncErr := copysegment.SyncCopySegmentTask(t.Context(), taskB, &datapb.QueryCopySegmentResponse{
			TaskID: 4004,
			State:  datapb.CopySegmentTaskState_CopySegmentTaskCompleted,
			SegmentResults: []*datapb.CopySegmentResult{
				{SegmentId: 1007, ImportedRows: 10},
			},
		}, copyMeta, m, nil)
		require.ErrorIs(t, syncErr, merr.ErrServiceInternal)
		require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskFailed, copyMeta.GetTask(t.Context(), 4004).GetState())
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copyMeta.GetJob(t.Context(), 401).GetState())

		// Checker aborts sibling group 4003 before transitioning job 401 to Failed.
		oldInterval := Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue("0.01")
		defer Params.DataCoordCfg.CopySegmentCheckInterval.SwapTempValue(oldInterval)
		checker := copysegment.NewCopySegmentChecker(t.Context(), m, nil, nil, copyMeta)
		checkerDone := make(chan struct{})
		go func() {
			defer close(checkerDone)
			checker.Start()
		}()
		require.Eventually(t, func() bool {
			return copyMeta.GetJob(t.Context(), 401).GetState() == datapb.CopySegmentJobState_CopySegmentJobFailed
		}, 2*time.Second, 10*time.Millisecond)
		checker.Close()
		<-checkerDone

		// Sibling group 4003 was already aborted so segmentChangeInspector cannot publish 1006.
		scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
		scInspector.checkAllGroups(t.Context())
		if seg := m.GetSegment(t.Context(), 1006); seg != nil {
			require.True(t, seg.GetIsInvisible() || seg.GetState() == commonpb.SegmentState_Dropped,
				"sibling READY group must be aborted before Checker exposes Failed job")
		}
	})
}

func TestSegmentChangeLegacyCopyReclaimTimeoutAllowsShutdownWithInFlightQuery(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	oldScheduleInterval := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
	defer Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(oldScheduleInterval)

	oldTimeout := segmentChangeReclaimTimeout
	segmentChangeReclaimTimeout = 80 * time.Millisecond
	t.Cleanup(func() { segmentChangeReclaimTimeout = oldTimeout })

	m, insertLogs := newLegacyCopySegmentChangeMeta(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1008, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7005,
	})))
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
		meta.UpdateBinlogsOperator(1008, insertLogs, nil, nil, nil),
	))
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1009, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true,
	})))

	copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)

	// Persist an ABORTED legacy copy group (the exact state left after Checker's
	// bounded AbortProducerChange times out on a persistent catalog failure).
	group, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
		GroupID: 5001, SourceJobID: 5001,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1008}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	aborted := group.Clone()
	aborted.State = model.SegmentChangeStateAborted
	aborted.FailReason = "copy job failed"
	require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), aborted))

	// Another copy task is InProgress on GlobalTaskScheduler and will call
	// resumeCopyPublication -> Meta.ProducerChangeGroup (acquiring Meta.groupMu.RLock).
	otherTask := copysegment.CreateTestCopyTask(10, 1009).(*copysegment.Task)
	otherTask.Ctx = t.Context()
	otherTask.Meta = m
	otherTask.CopyMeta = copyMeta
	otherTask.Task.Load().TaskId = 5002
	otherTask.Task.Load().JobId = 501
	otherTask.Task.Load().NodeId = 10
	otherTask.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	otherJob := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 501, CollectionId: 10,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: true,
			IdMappings:        otherTask.GetIdMappings(),
		},
	}
	require.NoError(t, copyMeta.AddJob(t.Context(), otherJob))
	require.NoError(t, copyMeta.AddTask(t.Context(), otherTask))

	// Fail all catalog writes so ReclaimSegmentChangeGroup retries until deadline.
	reclaimEntered := make(chan struct{})
	var enteredOnce atomic.Bool
	var origUpdate func(*kvcatalog.Catalog, context.Context, ...metastore.UpdateAction) error
	catPatch := mockey.Mock((*kvcatalog.Catalog).Update).Origin(&origUpdate).To(
		func(c *kvcatalog.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
			if enteredOnce.CompareAndSwap(false, true) {
				close(reclaimEntered)
			}
			return merr.ErrServiceUnavailable
		},
	).Build()
	defer catPatch.UnPatch()

	// Use a context that is NOT canceled before scheduler.Stop() returns — matching
	// DataCoord Server.Stop() ordering (globalScheduler.Stop before segmentChangeInspector.Stop).
	scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
	reclaimDone := make(chan struct{})
	go func() {
		defer close(reclaimDone)
		scInspector.checkAllGroups(t.Context())
	}()

	select {
	case <-reclaimEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("segmentChangeInspector did not enter ReclaimSegmentChangeGroup")
	}

	// Start scheduler with an in-flight copy query contending on Meta.groupMu.RLock,
	// then call Stop() while catalog writes continue failing.
	sched := task.NewGlobalTaskScheduler(t.Context(), &stubLostCopyCluster{})
	sched.Enqueue(otherTask)
	sched.Start()
	time.Sleep(25 * time.Millisecond)

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		sched.Stop()
	}()

	select {
	case <-reclaimDone:
	case <-time.After(2 * time.Second):
		t.Fatal("segmentChangeInspector.checkAllGroups did not exit within bounded reclaim timeout")
	}
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("globalTaskScheduler.Stop deadlocked waiting behind segmentChangeInspector reclaim")
	}
}

type stubGCHandler struct {
	meta.Handler
}

func (s *stubGCHandler) ListLoadedSegments(context.Context) ([]int64, error) {
	return nil, nil
}

type stubSignalDataViewGC struct {
	entered chan struct{}
	once    sync.Once
}

func (s *stubSignalDataViewGC) GarbageCollect(context.Context, int64, int) error {
	s.once.Do(func() { close(s.entered) })
	return nil
}

type stubPausedFailCopyCluster struct {
	session.Cluster
	onQuery func(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error)
}

func (s *stubPausedFailCopyCluster) QueryCopySegment(nodeID int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
	return s.onQuery(nodeID, in)
}

func (s *stubPausedFailCopyCluster) DropCopySegment(int64, int64) error {
	return nil
}

type stubProbeSchedulerTask struct {
	id    int64
	polls atomic.Int32
	times *taskcommon.Times
}

func (s *stubProbeSchedulerTask) GetTaskID() int64               { return s.id }
func (s *stubProbeSchedulerTask) GetTaskType() taskcommon.Type   { return taskcommon.CopySegment }
func (s *stubProbeSchedulerTask) GetTaskState() taskcommon.State { return taskcommon.InProgress }
func (s *stubProbeSchedulerTask) GetTaskSlot() int64             { return 1 }

func (s *stubProbeSchedulerTask) GetTaskResource() taskcommon.Resource {
	return taskcommon.Resource{CPU: 1}
}

func (s *stubProbeSchedulerTask) SetTaskTime(t taskcommon.TimeType, tm time.Time) {
	s.times.SetTaskTime(t, tm)
}

func (s *stubProbeSchedulerTask) GetTaskTime(t taskcommon.TimeType) time.Time {
	return t.GetTaskTime(s.times)
}

func (s *stubProbeSchedulerTask) GetTaskVersion() int64                                          { return 0 }
func (s *stubProbeSchedulerTask) CreateTaskOnWorker(int64, session.Cluster, taskcommon.Resource) {}
func (s *stubProbeSchedulerTask) QueryTaskOnWorker(session.Cluster)                              { s.polls.Add(1) }
func (s *stubProbeSchedulerTask) DropTaskOnWorker(session.Cluster)                               {}

func TestSegmentChangeShutdownCancelsReadyPublisherBeforeJoiningScheduler(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	oldScheduleInterval := Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue("10")
	defer Params.DataCoordCfg.TaskScheduleInterval.SwapTempValue(oldScheduleInterval)

	m, insertLogs := newLegacyCopySegmentChangeMeta(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1012, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7012,
	})))
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(),
		meta.UpdateBinlogsOperator(1012, insertLogs, nil, nil, nil),
	))
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1013, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Importing, IsImporting: true,
	})))

	copyMeta, err := copysegment.NewCopySegmentMeta(t.Context(), m.Catalog, m, nil, nil, nil)
	require.NoError(t, err)

	// Stage a READY group whose PublishSegmentChangeGroup will hold Meta.groupMu
	// while retrying UpdateAtomic until the inspector context is canceled.
	group, staged, err := m.StageAdmittedChange(t.Context(), &model.SegmentChangeGroup{
		GroupID: 5010, SourceJobID: 5010,
		Source: model.SegmentChangeSourceCopySegment, CollectionID: 10, NewSegmentIDs: []int64{1012}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	ready := group.Clone()
	ready.State = model.SegmentChangeStateReady
	require.NoError(t, m.UpdateSegmentChangeGroup(t.Context(), ready))

	// A legacy copy task has an in-flight QueryCopySegment RPC that will return
	// Failed while PublishSegmentChangeGroup holds Meta.groupMu. Because legacy
	// task failure defers group abort to Checker, GlobalScheduler must not stall
	// unrelated tasks even without calling Server.Stop().
	legacyTask := copysegment.CreateTestCopyTask(10, 1013).(*copysegment.Task)
	legacyTask.Ctx = t.Context()
	legacyTask.Meta = m
	legacyTask.CopyMeta = copyMeta
	legacyTask.Task.Load().TaskId = 5011
	legacyTask.Task.Load().JobId = 510
	legacyTask.Task.Load().NodeId = 10
	legacyTask.Task.Load().State = datapb.CopySegmentTaskState_CopySegmentTaskInProgress
	legacyJob := &copysegment.Job{
		CopySegmentJob: &datapb.CopySegmentJob{
			JobId: 510, CollectionId: 10,
			State:             datapb.CopySegmentJobState_CopySegmentJobExecuting,
			CreatesCollection: false,
			IdMappings:        legacyTask.GetIdMappings(),
		},
	}
	require.NoError(t, copyMeta.AddJob(t.Context(), legacyJob))
	require.NoError(t, copyMeta.AddTask(t.Context(), legacyTask))

	queryEntered := make(chan struct{})
	releaseQuery := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseQuery) }) }
	var queryOnce sync.Once
	cluster := &stubPausedFailCopyCluster{
		onQuery: func(_ int64, in *datapb.QueryCopySegmentRequest) (*datapb.QueryCopySegmentResponse, error) {
			queryOnce.Do(func() {
				close(queryEntered)
				<-releaseQuery
			})
			return &datapb.QueryCopySegmentResponse{
				TaskID: in.GetTaskID(),
				State:  datapb.CopySegmentTaskState_CopySegmentTaskFailed,
				Reason: "worker failed",
			}, nil
		},
	}

	probeTask := &stubProbeSchedulerTask{id: 5012, times: taskcommon.NewTimes()}
	sched := task.NewGlobalTaskScheduler(t.Context(), cluster)
	sched.Enqueue(legacyTask)
	sched.Enqueue(probeTask)
	sched.Start()

	// Start a real GarbageCollector whose meta worker contends on the locks held
	// by PublishSegmentChangeGroup ahead of GlobalScheduler.Stop() inside real Server.Stop().
	idxMeta, err := index.NewIndexMeta(t.Context(), m.Catalog, nil)
	require.NoError(t, err)
	gcEnteredSweep := make(chan struct{})
	gcInst := gc.NewGarbageCollector(m, &stubGCHandler{}, gc.GcOption{
		Enabled:       true,
		CheckInterval: 10 * time.Millisecond,
		ScanInterval:  time.Hour,
		Cli:           storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir())),
		IndexMeta:     idxMeta,
		DataViewGC:    &stubSignalDataViewGC{entered: gcEnteredSweep},
	})

	scInspector := newSegmentChangeInspector(t.Context(), m, &stubSegmentChangeAllocator{})
	svr := &Server{
		ctx:                    t.Context(),
		meta:                   m,
		garbageCollector:       gcInst,
		globalScheduler:        sched,
		segmentChangeInspector: scInspector,
		serverLoopCancel:       func() {},
	}
	svr.stateCode.Store(commonpb.StateCode_Healthy)

	var fallbackStopOnce sync.Once
	fallbackCleanup := func() {
		release()
		fallbackStopOnce.Do(func() {
			scInspector.Cancel()
			gcInst.Close()
			sched.Stop()
			scInspector.Stop()
		})
	}

	// Pause the worker QueryCopySegment RPC in flight first.
	select {
	case <-queryEntered:
	case <-time.After(2 * time.Second):
		fallbackCleanup()
		t.Fatal("scheduler did not enter in-flight QueryCopySegment RPC")
	}

	// Fail UpdateAtomic so PublishSegmentChangeGroup retries while holding Meta.groupMu.
	publishHoldingLock := make(chan struct{})
	var publishOnce sync.Once
	var origUpdateAtomic func(*kvcatalog.Catalog, context.Context, ...metastore.UpdateAction) error
	atomicPatch := mockey.Mock((*kvcatalog.Catalog).UpdateAtomic).Origin(&origUpdateAtomic).To(
		func(c *kvcatalog.Catalog, callCtx context.Context, actions ...metastore.UpdateAction) error {
			publishOnce.Do(func() { close(publishHoldingLock) })
			return merr.ErrServiceUnavailable
		},
	).Build()
	defer func() {
		fallbackCleanup()
		atomicPatch.UnPatch()
	}()

	scInspector.Start()
	select {
	case <-publishHoldingLock:
	case <-time.After(2 * time.Second):
		t.Fatal("segmentChangeInspector did not enter UpdateAtomic retry loop")
	}

	// Release the in-flight worker failure RPC while PublishSegmentChangeGroup
	// still holds Meta.groupMu, WITHOUT calling Server.Stop().
	pollsBefore := probeTask.polls.Load()
	release()
	require.Eventually(t, func() bool {
		return copyMeta.GetTask(t.Context(), 5011).GetState() == datapb.CopySegmentTaskState_CopySegmentTaskFailed
	}, 2*time.Second, 10*time.Millisecond, "legacy task failure callback must complete without waiting on Meta.groupMu")
	require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobExecuting, copyMeta.GetJob(t.Context(), 510).GetState(),
		"legacy job failure and group abort must be deferred to Checker")
	require.Eventually(t, func() bool {
		return probeTask.polls.Load() >= pollsBefore+2
	}, 5*time.Second, 10*time.Millisecond, "unrelated GlobalScheduler tasks must keep polling while Meta.groupMu is held")

	// Start GC and wait until its meta worker enters its sweep (contending on
	// PublishGroup's locks), then invoke the REAL production Server.Stop() entry point.
	gcInst.Start()
	select {
	case <-gcEnteredSweep:
	case <-time.After(2 * time.Second):
		t.Fatal("GarbageCollector did not enter meta sweep")
	}

	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- svr.Stop()
	}()
	select {
	case err := <-shutdownDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Server.Stop deadlocked joining GC/scheduler with in-flight worker failure and READY publisher")
	}
}

func TestSegmentChangeExternalRefreshMembership(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	const origin uint64 = 123
	m, _, _ := seedMixProducerWithTransformStarts(t, map[string]uint64{"ch-1": origin})
	m.GetCollection(10).Schema = readinessExternalSchema()
	m.GetCollection(10).Partitions = []int64{100}
	incoming := &datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, NumOfRows: 84, StorageVersion: 3, ManifestPath: packed.MarshalManifestPath("/private/tmp/external/10/100/1001", 1),
		Binlogs: []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1001, EntriesNum: 84}}}},
	}
	nudges := 0
	patch := mockey.Mock(meta.NotifySegmentIndexBuild).To(func(...UniqueID) { nudges++ }).Build()
	err := externalrefresh.ApplySegmentUpdateWithGroupForTest(t.Context(), m, 10, 8000, []int64{2001, 2002}, []int64{2002}, []*datapb.SegmentInfo{incoming})
	patch.UnPatch()
	require.NoError(t, err, "registration retains the job for asynchronous publication")
	require.Zero(t, nudges, "the refreshed source/spec is not visible when the group is registered")
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
	require.Equal(t, origin, m.GetSegment(t.Context(), 1001).GetTransformStartAfterTimetick())
	require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(t.Context(), 2001).GetState())
	require.NoError(t, m.UpdateSegmentsInfo(t.Context(), func(pack *meta.UpdateSegmentPack) bool {
		pack.Get(1001).JsonKeyStats = map[int64]*datapb.JsonKeyStats{2: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}}
		return true
	}))
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, 8000).State)
	require.ElementsMatch(t, []int64{1001, 2002}, segmentChangeViewIDs(t, m))
	require.NoError(t, Params.Save(Params.DataCoordCfg.SegmentChangeEnabled.Key, "false"))
	require.NoError(t, externalrefresh.ApplySegmentUpdateWithGroupForTest(t.Context(), m, 10, 8000, []int64{2001, 2002}, []int64{2002}, []*datapb.SegmentInfo{incoming}))
}

func TestSegmentChangeExternalRefreshMixedPatchKeepsLegacyApply(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	const origin uint64 = 123
	m, _, _ := seedMixProducerWithTransformStarts(t, map[string]uint64{"ch-1": origin})
	m.GetCollection(10).Schema = readinessExternalSchema()
	m.GetCollection(10).Partitions = []int64{100}
	patch := &datapb.SegmentInfo{
		ID: 2002, CollectionID: 10, NumOfRows: 42,
		ManifestPath: packed.MarshalManifestPath("/private/tmp/external/10/100/2002", 2),
		Binlogs:      []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 2002, EntriesNum: 42}}}},
	}
	newSegment := &datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, NumOfRows: 84,
		ManifestPath:   packed.MarshalManifestPath("/private/tmp/external/10/100/1001", 1),
		StorageVersion: 3,
		Binlogs:        []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: 1001, EntriesNum: 84}}}},
	}
	require.NoError(t, externalrefresh.ApplySegmentUpdateWithGroupForTest(t.Context(), m, 10, 8000,
		[]int64{2001, 2002}, nil, []*datapb.SegmentInfo{patch, newSegment}))
	require.Nil(t, m.ProducerChangeGroup(model.SegmentChangeSourceExternalRefresh, 8000, ""))
	require.Equal(t, commonpb.SegmentState_Dropped, m.GetSegment(t.Context(), 2001).GetState())
	require.Equal(t, patch.ManifestPath, m.GetSegment(t.Context(), 2002).GetManifestPath())
	require.False(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
	for _, id := range []int64{1001, 2002} {
		require.Equal(t, origin, m.GetSegment(t.Context(), id).GetTransformStartAfterTimetick())
	}
}

func TestSegmentChangeClusteringPublication(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, task, result := seedMixProducer(t)
	statsMeta, err := partitionstats.NewPartitionStatsMeta(t.Context(), m.Catalog)
	require.NoError(t, err)
	m.PartitionStats = statsMeta
	task.Type = datapb.CompactionType_ClusteringCompaction
	task.State = datapb.CompactionTaskState_indexing
	task.ResultSegments = []int64{1001}
	task.TmpSegments = []int64{1001}
	output := meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed,
		IsInvisible: true, CreatedByCompaction: true, NumOfRows: 84, IsSorted: true, Level: datapb.SegmentLevel_L2, Binlogs: result.Segments[0].InsertLogs,
	})
	require.NoError(t, m.AddSegment(t.Context(), output))
	ct := ctask.NewClusteringCompactionTask(task, meta.NewMockAllocator(t), m, newSegmentChangeTaskMeta(t, m), nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
	require.NoError(t, ct.CompleteTaskForTest())
	require.Equal(t, datapb.CompactionTaskState_indexing, ct.GetTaskProto().GetState())
	require.Empty(t, statsMeta.ListAllPartitionStatsInfos())
	require.ElementsMatch(t, []int64{2001, 2002}, segmentChangeViewIDs(t, m))
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	g := m.GetSegmentChangeGroup(t.Context(), 10, 5000)
	require.Equal(t, model.SegmentChangeStateCommitted, g.State)
	require.Equal(t, []int64{1001}, segmentChangeViewIDs(t, m))
	require.Equal(t, int64(5000), m.GetSegment(t.Context(), 1001).GetPartitionStatsVersion())
	infos, err := metastore.ListValues[*datapb.PartitionStatsInfo](t.Context(), m.Catalog, metastore.PartitionStatsInfoType, nil)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	require.Equal(t, []int64{1001}, infos[0].GetSegmentIDs())
	version, err := metastore.GetCurrentPartitionStatsVersion(t.Context(), m.Catalog, 10, 100, "ch-1")
	require.NoError(t, err)
	require.Equal(t, int64(5000), version)
	require.NoError(t, ct.CompleteTaskForTest())
	require.Equal(t, datapb.CompactionTaskState_completed, ct.GetTaskProto().GetState())
}

func TestSegmentChangeClusteringEmptyStats(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, task, _ := seedMixProducer(t)
	statsMeta, err := partitionstats.NewPartitionStatsMeta(t.Context(), m.Catalog)
	require.NoError(t, err)
	m.PartitionStats = statsMeta
	task.Type = datapb.CompactionType_ClusteringCompaction
	task.State = datapb.CompactionTaskState_indexing
	task.ResultSegments = []int64{1001}
	task.TmpSegments = []int64{1001}
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Dropped, IsInvisible: true, Level: datapb.SegmentLevel_L2})))
	ct := ctask.NewClusteringCompactionTask(task, meta.NewMockAllocator(t), m, newSegmentChangeTaskMeta(t, m), nil, nil, nil, nil, nil, nil, index.NewTestVersionManager())
	require.NoError(t, ct.CompleteTaskForTest())
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	infos, err := metastore.ListValues[*datapb.PartitionStatsInfo](t.Context(), m.Catalog, metastore.PartitionStatsInfoType, nil)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	require.Empty(t, infos[0].GetSegmentIDs(), "zero-row results are not partition stats members")
	require.Empty(t, segmentChangeViewIDs(t, m))
	require.NoError(t, ct.CompleteTaskForTest())
	require.True(t, ct.Clean())
	infos, err = metastore.ListValues[*datapb.PartitionStatsInfo](t.Context(), m.Catalog, metastore.PartitionStatsInfoType, nil)
	require.NoError(t, err)
	require.Len(t, infos, 1)
}

func TestSegmentChangeImportFence(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	m, _, _ := seedMixProducer(t)
	require.NoError(t, m.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1001, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1",
		State: commonpb.SegmentState_Flushed, IsImporting: true, NumOfRows: 10, IsSorted: true, Binlogs: []*datapb.FieldBinlog{{FieldID: 2}},
	})))
	s := &Server{meta: m}
	job := &bulkimport.Job{ImportJob: &datapb.ImportJob{JobID: 8000, CollectionID: 10}}
	staged, err := s.stageImportChange(t.Context(), job, "ch-1", []int64{1001}, 9000)
	require.True(t, staged)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
	require.Zero(t, m.GetSegment(t.Context(), 1001).GetCommitTimestamp())
	require.NoError(t, Params.Save(Params.DataCoordCfg.SegmentChangeEnabled.Key, "false"))
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
	inspector.checkAllGroups(t.Context())
	inspector.checkAllGroups(t.Context())
	staged, err = s.stageImportChange(t.Context(), job, "ch-1", nil, 9000)
	require.True(t, staged)
	require.NoError(t, err)
	require.Equal(t, uint64(9000), m.GetSegment(t.Context(), 1001).GetCommitTimestamp())
	require.False(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
}
