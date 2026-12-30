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
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/compaction"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/externalrefresh"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/partitionstats"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	kvcatalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
	require.NoError(t, copysegment.SyncCopySegmentTask(context.TODO(), task, resp, copyMeta, m, nil))
	g := m.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), "")
	require.NotNil(t, g)
	require.True(t, g.PreserveMemberTimestamps)
	require.True(t, m.GetSegment(t.Context(), 1001).GetIsInvisible())
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, copyMeta.GetTask(t.Context(), task.GetTaskId()).GetState())
	require.NoError(t, copyMeta.UpdateTask(t.Context(), task.GetTaskId(), copysegment.UpdateCopyTaskState(datapb.CopySegmentTaskState_CopySegmentTaskInProgress), copysegment.UpdateCopyTaskCleanup(true)))
	ct := task.(*copysegment.Task)
	ct.CreateTaskOnWorker(1, session.NewMockCluster(t), taskcommon.Resource{CPU: 1, Memory: 64 << 20})
	ct.QueryTaskOnWorker(session.NewMockCluster(t))
	require.Equal(t, datapb.CopySegmentTaskState_CopySegmentTaskCompleted, ct.GetState(), "accepted files must not be copied again after worker/task-state loss")
	inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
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

// gatedCatalog holds its first Update until release is closed, as a slow etcd write would.
type gatedCatalog struct {
	metastore.GenericCatalog
	once             sync.Once
	entered, release chan struct{}
}

func (c *gatedCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	c.once.Do(func() {
		close(c.entered)
		<-c.release
	})
	return c.GenericCatalog.Update(ctx, actions...)
}

// A listing that overlaps a publication covers the 84 rows once, whether or
// not the replacements name the segments they replace in CompactionFrom.
func TestGetSegmentsByStatesDuringPublication(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	for _, tc := range []struct {
		name    string
		groupID int64
		stage   func(t *testing.T) *meta.Meta
	}{
		{"mix_compaction", 5000, func(t *testing.T) *meta.Meta {
			m, task, result := seedMixProducer(t)
			_, err := m.CompleteCompactionMutation(t.Context(), task, result)
			require.NoError(t, err)
			return m
		}},
		{"external_refresh", 8000, func(t *testing.T) *meta.Meta {
			m, _, _ := seedMixProducerWithTransformStarts(t, map[string]uint64{"ch-1": 123})
			m.GetCollection(10).Schema = readinessExternalSchema()
			m.GetCollection(10).Partitions = []int64{100}
			require.NoError(t, externalrefresh.ApplySegmentUpdateWithGroupForTest(t.Context(), m, 10, 8000, []int64{2001, 2002}, nil, []*datapb.SegmentInfo{{
				ID: 1001, CollectionID: 10, NumOfRows: 84, StorageVersion: 3, ManifestPath: packed.MarshalManifestPath("/private/tmp/external/10/100/1001", 1),
				Binlogs: []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogID: 1001, EntriesNum: 84}}}},
			}}))
			require.NoError(t, m.UpdateSegmentsInfo(t.Context(), func(pack *meta.UpdateSegmentPack) bool {
				pack.Get(1001).JsonKeyStats = map[int64]*datapb.JsonKeyStats{2: {JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion}}
				return true
			}))
			return m
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.stage(t)
			gate := &gatedCatalog{GenericCatalog: m.Catalog, entered: make(chan struct{}), release: make(chan struct{})}
			inspector := newSegmentChangeInspector(t.Context(), m, meta.NewMockAllocator(t))
			inspector.evaluateStaged(t.Context(), m.GetSegmentChangeGroup(t.Context(), 10, tc.groupID))
			m.Catalog = gate
			published := make(chan struct{})
			go func() {
				defer close(published)
				inspector.checkAllGroups(t.Context())
			}()
			<-gate.entered

			server := &Server{meta: m}
			server.handler = newServerHandler(server)
			server.stateCode.Store(commonpb.StateCode_Healthy)
			listed := make(chan *datapb.GetSegmentsByStatesResponse)
			go func() {
				resp, _ := server.GetSegmentsByStates(context.Background(), &datapb.GetSegmentsByStatesRequest{
					CollectionID: 10, PartitionID: -1, States: []commonpb.SegmentState{commonpb.SegmentState_Flushed},
				})
				listed <- resp
			}()
			// Let the listing read whatever it can before the write lands.
			time.Sleep(50 * time.Millisecond)
			close(gate.release)
			resp := <-listed
			<-published

			require.NoError(t, merr.Error(resp.GetStatus()))
			var rows int64
			for _, id := range resp.GetSegments() {
				rows += m.GetSegment(t.Context(), id).GetNumOfRows()
			}
			require.EqualValues(t, 84, rows, "listed %v", resp.GetSegments())
			require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(t.Context(), 10, tc.groupID).State)
		})
	}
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

func TestLegacyCopyBeforeFirstDataView(t *testing.T) {
	for _, tc := range []struct {
		name         string
		partition    int64
		keepBase     bool
		bootstrap    bool
		noCheckpoint bool
		dropped      bool
	}{
		{name: "retry first view without a copy cursor", partition: 100, bootstrap: true},
		{name: "waiting for a checkpoint", partition: 100, bootstrap: true, noCheckpoint: true},
		{name: "dropped collection", partition: 100, bootstrap: true, dropped: true},
		{name: "partial publication", partition: 100},
		{name: "retained partition deletes", partition: 100, keepBase: true},
		{name: "retained collection deletes", partition: common.AllPartitionsID, keepBase: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			kv := meta.NewMetaMemoryKV()
			catalog := kvcatalog.NewCatalog(kv, "")
			collection := &meta.CollectionInfo{ID: 10, Schema: readinessVectorSchema(), VChannelNames: []string{"ch-1"}}
			m, err := meta.NewMeta(ctx, catalog, nil, meta.NewMetaStoreWithCollections(catalog, 10), nil, meta.NoDomainMetas)
			require.NoError(t, err)
			t.Cleanup(m.CloseManifestCommitExecutor)
			m.AddCollection(collection)
			if !tc.noCheckpoint {
				require.NoError(t, m.UpdateChannelCheckpoint(ctx, "ch-1", &msgpb.MsgPosition{ChannelName: "ch-1", Timestamp: 1000, MsgID: []byte{1}}))
			}
			for _, id := range []int64{11, 12} {
				if id == 12 && !tc.keepBase {
					continue
				}
				base := &datapb.SegmentInfo{
					ID: id, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L1,
					State: commonpb.SegmentState_Flushed, IsSorted: true, NumOfRows: 10, TransformStartAfterTimetick: 100,
					Binlogs: []*datapb.FieldBinlog{{FieldID: 2, Binlogs: []*datapb.Binlog{{LogID: id + 100, EntriesNum: 10}}}},
				}
				if tc.bootstrap {
					base.TransformStartAfterTimetick, base.IsImporting = 0, true
				}
				if id == 12 {
					// Its immediate parent was collected before the upgrade.
					base.CreatedByCompaction, base.CompactionFrom = true, []int64{90}
				}
				require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(base)))
			}
			if tc.bootstrap {
				_, err = transformFrontierBounds(ctx, m, nil, 10)
				require.ErrorIs(t, err, merr.ErrServiceNotReady)
			} else {
				// An earlier restart may have admitted a partially published base.
				m.DataViewManager, err = dataview.RecoverManager(ctx, catalog, liveSegmentChangeCollection,
					m.LoadableProjection, []int64{10}, map[int64][]string{10: collection.VChannelNames},
					dataview.WithFrontierProjector(func(ctx context.Context, id int64) (map[string]uint64, error) {
						return transformFrontierBounds(ctx, m, nil, id)
					}))
				require.NoError(t, err)
				require.Contains(t, segmentChangeViewIDs(t, m), int64(11))
			}
			deltas := []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 901, EntriesNum: 1, TimestampFrom: 110, TimestampTo: 110}}}}
			require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID: 21, CollectionID: 10, PartitionID: tc.partition, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L0,
				State: commonpb.SegmentState_Importing, IsImporting: true, Deltalogs: deltas,
			})))
			mappings := []*datapb.CopySegmentIDMapping{{TargetSegmentId: 11, PartitionId: 100}, {TargetSegmentId: 21, PartitionId: tc.partition}}
			require.NoError(t, catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
				JobId: 100, CollectionId: 10, State: datapb.CopySegmentJobState_CopySegmentJobExecuting, IdMappings: mappings,
			}), metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
				TaskId: 1001, JobId: 100, CollectionId: 10, State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, IdMappings: mappings,
			})))

			store := meta.NewMetaStoreWithCollections(catalog, 10)
			store.PutCollection(collection)
			s := &Server{
				ctx: ctx, kv: kv, catalog: catalog, metaStore: store, broker: broker.NewCoordinatorBroker(nil),
				dataViewCollectionRecoveryValidator: func(context.Context, int64) (bool, error) { return !tc.dropped, nil },
			}
			var saves atomic.Int32
			if !tc.keepBase {
				defer mockey.Mock((*kvcatalog.Catalog).Update).When(func(c *kvcatalog.Catalog, ctx context.Context, actions ...metastore.UpdateAction) bool {
					return c == catalog && writesDataView(ctx, actions...) && saves.Add(1) == 1
				}).Return(merr.ErrServiceUnavailable).Build().UnPatch()
			}
			require.NoError(t, s.initMeta(storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))))
			t.Cleanup(s.meta.CloseManifestCommitExecutor)
			require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, s.copySegmentMeta.GetJob(ctx, 100).GetState())
			require.Equal(t, commonpb.SegmentState_Dropped, s.meta.GetSegment(ctx, 11).GetState())
			if !tc.keepBase {
				view, err := s.meta.DataViewManager.Latest(ctx, 10)
				require.NoError(t, err)
				if tc.dropped || tc.noCheckpoint {
					require.Nil(t, view)
					require.Zero(t, saves.Load())
					return
				}
				require.GreaterOrEqual(t, saves.Load(), int32(2))
				require.NotNil(t, view)
				view.Deref()
				require.Empty(t, segmentChangeViewIDs(t, s.meta))
				require.Equal(t, commonpb.SegmentState_Dropped, s.meta.GetSegment(ctx, 21).GetState())
				require.Empty(t, s.legacyCopyL0IDs)
				return
			}
			require.Equal(t, []int64{12}, segmentChangeViewIDs(t, s.meta))
			require.Equal(t, []int64{21}, s.legacyCopyL0IDs[10])
			require.False(t, s.meta.GetSegment(ctx, 21).GetIsImporting())
			s.UpdateStateCode(commonpb.StateCode_Healthy)
			for _, mode := range []types.QueryViewIndexMode{types.QueryViewIndexFull, types.QueryViewIndexResolveLocally, types.QueryViewIndexMetadataOnly} {
				results, _, err := s.GetQueryViewSegmentLoadInfos(ctx, 10, []int64{12}, mode)
				require.NoError(t, err)
				require.Len(t, results, 1)
				if mode == types.QueryViewIndexMetadataOnly {
					require.NoError(t, merr.Error(results[0].GetStatus()))
				} else {
					require.ErrorIs(t, merr.Error(results[0].GetStatus()), merr.ErrServiceNotReady)
					require.Nil(t, results[0].GetLoadInfo())
				}
			}
			// Publish compaction after capturing the old base. The same batch
			// must not combine that base with the newly retired L0.
			func() {
				defer mockey.Mock((*index.IndexMeta).GetQueryViewIndexSnapshot).To(
					func(_ *index.IndexMeta, _ int64, ids []int64, capture func(int64, func())) ([]*model.Index, map[int64]map[int64]*model.SegmentIndex) {
						capture(ids[0], func() {})
						require.NoError(t, s.meta.UpdateSegmentsInfo(ctx, meta.AddBinlogsOperator(12, nil, nil, deltas, nil),
							meta.UpdateStatusOperator(21, commonpb.SegmentState_Dropped)))
						return nil, nil
					},
				).Build().UnPatch()
				results, _, err := s.GetQueryViewSegmentLoadInfos(ctx, 10, []int64{12}, types.QueryViewIndexFull)
				require.NoError(t, err)
				require.ErrorIs(t, merr.Error(results[0].GetStatus()), merr.ErrServiceNotReady)
				require.Nil(t, results[0].GetLoadInfo())
			}()
			results, _, err := s.GetQueryViewSegmentLoadInfos(ctx, 10, []int64{12}, types.QueryViewIndexFull)
			require.NoError(t, err)
			require.NoError(t, merr.Error(results[0].GetStatus()))
			require.NotEmpty(t, results[0].GetLoadInfo().GetDeltalogs())
		})
	}
}

func TestLegacyCopyViewIgnoresUnrelatedPendingCompaction(t *testing.T) {
	m := compactionAdmissionMeta(t)
	m.Segments.SetSegment(1, admissionSegment(1))
	before := admissionRecompute(t, m, 1)
	m.Segments.SetSegment(3, admissionSegment(3, 1, 2))
	admissionRetire(m, 1)
	_, err := m.DataViewManager.RecomputeNow(t.Context(), 1, m.LoadableProjection)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	s := &Server{ctx: t.Context()}
	require.NoError(t, s.checkLegacyCopyView(m.DataViewManager, m, 1, []string{"v1"}, typeutil.NewUniqueSet(11)))
	ids, after := admissionView(t, m)
	require.Equal(t, []int64{1}, ids)
	require.Equal(t, before, after)
	// A stale view containing an actually retired target must still fail.
	require.ErrorIs(t, s.checkLegacyCopyView(m.DataViewManager, m, 1, []string{"v1"}, typeutil.NewUniqueSet(1)), merr.ErrServiceUnavailable)
}

func TestLegacyCopyCommittedGroupSurvivesRecovery(t *testing.T) {
	setSegmentChangeTestParam(t, &Params.DataCoordCfg.SegmentChangeEnabled, "true")
	ctx := t.Context()
	m, _, result := seedMixProducer(t)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1003, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", State: commonpb.SegmentState_Flushed,
		IsImporting: true, IsSorted: true, NumOfRows: 84, CommitTimestamp: 7002, Binlogs: result.Segments[0].InsertLogs,
	})))
	_, staged, err := m.StageAdmittedChange(ctx, &model.SegmentChangeGroup{
		GroupID: 3002, SourceJobID: 3002, Source: model.SegmentChangeSourceCopySegment, CollectionID: 10,
		NewSegmentIDs: []int64{1003}, PreserveMemberTimestamps: true,
	}, true)
	require.NoError(t, err)
	require.True(t, staged)
	newSegmentChangeInspector(ctx, m, &compactionCheckBenchmarkAllocator{}).checkAllGroups(ctx)
	require.Equal(t, model.SegmentChangeStateCommitted, m.GetSegmentChangeGroup(ctx, 10, 3002).State)
	require.NoError(t, m.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 1004, CollectionID: 10, PartitionID: 100, InsertChannel: "ch-1", Level: datapb.SegmentLevel_L0,
		State: commonpb.SegmentState_Importing, IsImporting: true,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 901, EntriesNum: 1}}}},
	})))
	mappings := []*datapb.CopySegmentIDMapping{
		{SourceSegmentId: 1, TargetSegmentId: 1003, PartitionId: 100},
		{SourceSegmentId: 2, TargetSegmentId: 1004, PartitionId: 100},
	}
	require.NoError(t, m.Catalog.Update(ctx, metastore.SaveCopySegmentJob(&datapb.CopySegmentJob{
		JobId: 300, CollectionId: 10, State: datapb.CopySegmentJobState_CopySegmentJobExecuting, IdMappings: mappings,
	}), metastore.SaveCopySegmentTask(&datapb.CopySegmentTask{
		TaskId: 3002, JobId: 300, CollectionId: 10, State: datapb.CopySegmentTaskState_CopySegmentTaskCompleted, IdMappings: mappings,
	})))
	for range 2 {
		m = reloadSegmentChangeMeta(t, m)
		copies, err := copysegment.NewCopySegmentMeta(ctx, m.Catalog, m, nil, nil, nil)
		require.NoError(t, err)
		recovery, err := copysegment.RecoverLegacyCopyJobs(ctx, m, copies)
		require.NoError(t, err)
		require.Empty(t, recovery.Retired)
		require.Equal(t, []int64{1004}, recovery.L0IDs[10])
		require.Equal(t, datapb.CopySegmentJobState_CopySegmentJobFailed, copies.GetJob(ctx, 300).GetState())
		cleaner := &segmentChangeCleaner{mt: m, copyMeta: copies}
		cleaner.clean(ctx, m.GetSegmentChangeGroupsByCollection(ctx, 10))
		require.NotNil(t, m.GetSegmentChangeGroup(ctx, 10, 3002))
		require.Equal(t, commonpb.SegmentState_Flushed, m.GetSegment(ctx, 1003).GetState())
	}
}
