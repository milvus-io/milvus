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
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	kvstreamingnode "github.com/milvus-io/milvus/internal/metastore/kv/streamingnode"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestL0PrivatePrefixPublication(t *testing.T) {
	paramtable.Init()
	cfg := paramtable.Get()
	key := cfg.ProxyCfg.PKUpdateEnabled.Key
	require.NoError(t, cfg.Save(key, "true"))
	defer cfg.Reset(key)
	for _, mode := range []string{"hit", "fast", "retry"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			mt, dm, err := newMemoryMetaWithCompactionTask(t)
			require.NoError(t, err)
			const ch = "p1_100v0"
			add := func(id, part int64, level datapb.SegmentLevel, start, cursor uint64, bf int64) {
				s := &datapb.SegmentInfo{
					ID:                          id,
					CollectionID:                100,
					PartitionID:                 part,
					InsertChannel:               ch,
					Level:                       level,
					State:                       commonpb.SegmentState_Flushed,
					StartPosition:               &msgpb.MsgPosition{Timestamp: start},
					DmlPosition:                 &msgpb.MsgPosition{Timestamp: start},
					TransformStartAfterTimetick: cursor,
				}
				if level == datapb.SegmentLevel_L0 {
					s.Deltalogs = []*datapb.FieldBinlog{
						{Binlogs: []*datapb.Binlog{{LogID: 1000 + id, EntriesNum: 1, MemorySize: 4096, LogSize: 2048, TimestampFrom: start, TimestampTo: start}}},
					}
				} else if bf > 0 {
					s.Statslogs = []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{LogID: 1000 + id, LogSize: bf, MemorySize: bf}}}}
					s.Stats = &datapb.Statistics{StatsBinlogSize: bf}
				}
				require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(s)))
			}
			add(10, 1, datapb.SegmentLevel_L0, 120, 0, 0)
			add(11, common.AllPartitionsID, datapb.SegmentLevel_L0, 250, 0, 0)
			if mode != "fast" {
				add(20, 1, datapb.SegmentLevel_L1, 60, 50, 256*mib)
			}
			add(21, 2, datapb.SegmentLevel_L1, 80, 50, 0)
			add(22, 3, datapb.SegmentLevel_L1, 80, 50, 512*mib)
			add(23, 1, datapb.SegmentLevel_L1, 200, 50, 512*mib)
			add(24, 2, datapb.SegmentLevel_L1, 80, 220, 512*mib)
			add(25, 2, datapb.SegmentLevel_L1, 80, 0, 0)
			add(26, 1, datapb.SegmentLevel_L1, 90, 200, 512*mib)
			alloc := allocator.NewMockAllocator(t)
			build := func(id int64, through uint64) *L0CompactionTask {
				return NewL0CompactionTask(&datapb.CompactionTask{
					PlanID:            id,
					CollectionID:      100,
					PartitionID:       common.AllPartitionsID,
					Channel:           ch,
					Type:              datapb.CompactionType_Level0DeleteCompaction,
					State:             datapb.CompactionTaskState_pipelining,
					InputSegments:     []int64{id},
					L0DispatchThrough: through,
				}, alloc, mt, dm.compactionTaskMeta)
			}
			prefix := build(10, 200)
			require.NoError(t, prefix.SaveTaskMeta())
			cluster := session.NewMockCluster(t)
			res := prefix.GetTaskResource()
			if mode == "fast" {
				require.Equal(t, taskresource.L0Compaction(4096, 0), res)
			} else {
				require.Equal(t, taskresource.L0Compaction(4096, 256*mib), res)
				alloc.EXPECT().AllocN(int64(2)).Return(1000, 1002, nil).Once()
				results := &datapb.CompactionPlanResult{PlanID: 10, State: datapb.CompactionTaskState_completed}
				_, err = prefix.validateL0Result(results)
				require.ErrorContains(t, err, "missing L0 target 20")
				results.Segments = []*datapb.CompactionSegment{{SegmentID: 20}, {SegmentID: 21, Deltalogs: []*datapb.FieldBinlog{{FieldID: 99}}}}
				_, err = prefix.validateL0Result(results)
				require.Error(t, err)
				results.Segments = results.Segments[:1]
				for i := 0; i < 2; i++ {
					out, err := prefix.validateL0Result(results)
					require.NoError(t, err)
					require.Len(t, out, 4)
					require.Len(t, results.Segments, 1)
					require.Len(t, results.Segments[:2][1].Deltalogs, 1)
				}
				var createErr error
				if mode == "retry" {
					createErr = merr.ErrServiceUnavailable
				}
				cluster.EXPECT().CreateCompaction(int64(9), mock.MatchedBy(func(p *datapb.CompactionPlan) bool {
					return len(p.SegmentBinlogs) == 2 && p.SegmentBinlogs[0].SegmentID == 10 && p.SegmentBinlogs[1].SegmentID == 20
				}), int64(100), res).Return(createErr).Once()
				if mode == "hit" {
					cluster.EXPECT().QueryCompaction(int64(9), mock.Anything).Return(results, nil).Once()
				}
			}
			prefix.CreateTaskOnWorker(9, cluster, res)
			if mode == "retry" {
				require.Equal(t, datapb.CompactionTaskState_pipelining, prefix.GetTaskProto().GetState())
				require.NoError(t, mt.UpdateSegmentsInfo(ctx, meta.AdvanceL0TransformCursor(20, 200)))
				res = prefix.GetTaskResource()
				require.Equal(t, taskresource.L0Compaction(4096, 0), res)
				prefix.CreateTaskOnWorker(9, cluster, res)
			}
			if mode == "hit" {
				prefix.QueryTaskOnWorker(cluster)
			}
			require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 10).GetState())
			for id, want := range map[int64]uint64{21: 200, 22: 200, 23: 50, 24: 220, 25: 0, 26: 200} {
				s := mt.GetSegment(ctx, id)
				require.Equal(t, want, s.GetTransformStartAfterTimetick(), "cursor %d", id)
				require.Empty(t, s.GetDeltalogs())
			}
			if mode != "fast" {
				require.EqualValues(t, 200, mt.GetSegment(ctx, 20).GetTransformStartAfterTimetick())
			}
			next := build(11, 300)
			targets, _, err := next.SelectFlushedSegment()
			require.NoError(t, err)
			expected := 6
			if mode != "fast" {
				expected++
			}
			require.Len(t, targets, expected)
			_, err = next.validateL0Result(&datapb.CompactionPlanResult{PlanID: 11})
			require.ErrorContains(t, err, "missing L0 target")
		})
	}
}

func TestL0DispatchLogIDAllocation(t *testing.T) {
	a := allocator.NewMockAllocator(t)
	a.EXPECT().AllocN(int64(2000)).Return(1000, 3000, nil).Once()
	r, err := PreAllocateL0BinlogIDs(a, 1000)
	require.NoError(t, err)
	require.EqualValues(t, 2000, r.End-r.Begin)
	for _, n := range []int{-1, 0, 1 << 31} {
		_, err = PreAllocateL0BinlogIDs(a, n)
		require.Error(t, err)
	}
}

func TestL0RepollsWorkerOnCatalogFailure(t *testing.T) {
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	for _, s := range []*datapb.SegmentInfo{
		{
			ID:            10,
			StartPosition: &msgpb.MsgPosition{Timestamp: 90},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: 100},
			CollectionID:  100,
			PartitionID:   1,
			InsertChannel: "p1_100v0",
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
		},
		{
			ID:                          20,
			CollectionID:                100,
			PartitionID:                 1,
			InsertChannel:               "p1_100v0",
			Level:                       datapb.SegmentLevel_L1,
			State:                       commonpb.SegmentState_Flushed,
			TransformStartAfterTimetick: 50,
		},
	} {
		require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(s)))
	}
	plan := &datapb.CompactionTask{
		PlanID:            1,
		Type:              datapb.CompactionType_Level0DeleteCompaction,
		State:             datapb.CompactionTaskState_executing,
		CollectionID:      100,
		PartitionID:       1,
		Channel:           "p1_100v0",
		InputSegments:     []int64{10},
		L0DispatchThrough: 200,
		NodeID:            9,
	}
	task := NewL0CompactionTask(plan, nil, mt, dm.compactionTaskMeta)
	require.NoError(t, task.SaveTaskMeta())
	result := &datapb.CompactionPlanResult{
		PlanID: 1,
		State:  datapb.CompactionTaskState_completed,
		Segments: []*datapb.CompactionSegment{
			{
				SegmentID: 20,
				Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 999, EntriesNum: 1, TimestampFrom: 100, TimestampTo: 100}}}},
			},
		},
	}
	cluster := session.NewMockCluster(t)
	cluster.EXPECT().QueryCompaction(int64(9), mock.Anything).Return(result, nil).Twice()
	failure := merr.WrapErrServiceUnavailableMsg("injected publication failure")
	patch := mockey.Mock(mockey.GetMethod(mt.Catalog, "Update")).Return(failure).Build()
	task.QueryTaskOnWorker(cluster)
	patch.UnPatch()
	require.Equal(t, datapb.CompactionTaskState_executing, task.GetTaskProto().GetState())
	require.Empty(t, mt.GetSegment(t.Context(), 20).GetDeltalogs())
	require.Equal(t, commonpb.SegmentState_Flushed, mt.GetSegment(t.Context(), 10).GetState())
	task.QueryTaskOnWorker(cluster)
	require.Equal(t, datapb.CompactionTaskState_completed, task.GetTaskProto().GetState())
	require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(t.Context(), 10).GetState())
	require.Len(t, mt.GetSegment(t.Context(), 20).GetDeltalogs(), 1)
}

func TestL0RejectsIncompleteResults(t *testing.T) {
	mt, _, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	for _, id := range []int64{20, 21, 23} {
		cursor := uint64(50)
		if id == 23 {
			cursor = 200
		}
		require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:                          id,
			CollectionID:                100,
			PartitionID:                 1,
			InsertChannel:               "p1_100v0",
			Level:                       datapb.SegmentLevel_L1,
			State:                       commonpb.SegmentState_Flushed,
			TransformStartAfterTimetick: cursor,
		})))
	}
	require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, PartitionID: 1, InsertChannel: "p1_100v0",
		Level: datapb.SegmentLevel_L0, State: commonpb.SegmentState_Flushed,
		StartPosition: &msgpb.MsgPosition{Timestamp: 100},
		DmlPosition:   &msgpb.MsgPosition{Timestamp: 200},
	})))
	task := NewL0CompactionTask(&datapb.CompactionTask{
		PlanID: 1, CollectionID: 100, PartitionID: 1, Channel: "p1_100v0",
		InputSegments: []int64{10}, L0DispatchThrough: 200,
	}, nil, mt, nil)
	for _, ids := range [][]int64{{20}, {20, 20}, {20, 22}} {
		r := &datapb.CompactionPlanResult{PlanID: 1}
		for _, id := range ids {
			r.Segments = append(r.Segments, &datapb.CompactionSegment{SegmentID: id})
		}
		_, err = task.validateL0Result(r)
		require.Error(t, err)
	}
	_, err = task.validateL0Result(&datapb.CompactionPlanResult{PlanID: 1, Segments: []*datapb.CompactionSegment{{SegmentID: 20}, {SegmentID: 21}}})
	require.NoError(t, err)
}

func TestL0MissingMaterializationBoundary(t *testing.T) {
	mt, _, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	mt.StreamingNodeCatalog = kvstreamingnode.NewCataLog(nil)
	defer mockey.Mock(mockey.GetMethod(mt.StreamingNodeCatalog, "GetVChannelBase")).Return(&streamingpb.VChannelMeta{}, nil).Build().UnPatch()
	get := mockey.Mock((*meta.Meta).GetSegment).Return(nil).Build()
	defer get.UnPatch()
	task := &L0CompactionTask{meta: mt}
	task.taskProto.Store(&datapb.CompactionTask{CollectionID: 100, Channel: "p1_100v0", InputSegments: []int64{1, 2, 3}})
	u, err := task.transformCursorUpdates(t.Context(), []*datapb.CompactionSegment{{SegmentID: 10}})
	require.NoError(t, err)
	require.Empty(t, u)
	require.Zero(t, get.Times())
}

type countL0Requests struct {
	*meta.Meta
	plain, healthy int
}

func (m *countL0Requests) GetSegment(ctx context.Context, id int64) *meta.SegmentInfo {
	m.plain++
	return m.Meta.GetSegment(ctx, id)
}

func (m *countL0Requests) GetHealthySegment(ctx context.Context, id int64) *meta.SegmentInfo {
	m.healthy++
	return m.Meta.GetHealthySegment(ctx, id)
}

func TestL0PartitionInputs(t *testing.T) {
	cfg := paramtable.Get()
	key := cfg.ProxyCfg.PKUpdateEnabled.Key
	require.NoError(t, cfg.Save(key, "true"))
	defer cfg.Reset(key)
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	const ch = "p1_100v0"
	plan := &datapb.CompactionTask{
		PlanID:            200,
		Type:              datapb.CompactionType_Level0DeleteCompaction,
		State:             datapb.CompactionTaskState_pipelining,
		CollectionID:      100,
		PartitionID:       -1,
		Channel:           ch,
		L0DispatchThrough: 100,
		Pos:               &msgpb.MsgPosition{Timestamp: 100},
	}
	for id := int64(1); id <= 12; id++ {
		seg := &datapb.SegmentInfo{
			ID:            id,
			CollectionID:  100,
			PartitionID:   id%2 + 1,
			InsertChannel: ch,
			State:         commonpb.SegmentState_Flushed,
			Level:         datapb.SegmentLevel_L0,
			StartPosition: &msgpb.MsgPosition{Timestamp: 25},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: 70},
		}
		if id > 10 {
			seg.Level = datapb.SegmentLevel_L1
			seg.PartitionID = 3
		} else {
			plan.InputSegments = append(plan.InputSegments, id)
		}
		require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(seg)))
	}
	cc := &countL0Requests{Meta: mt}
	task := NewL0CompactionTask(plan, nil, cc, dm.compactionTaskMeta)
	_ = task.GetTaskResource()
	require.Equal(t, 10, cc.healthy)
	require.Zero(t, cc.plain)
	req, err := task.BuildCompactionRequest()
	require.NoError(t, err)
	require.Len(t, req.GetSegmentBinlogs(), 10)
	require.Equal(t, 20, cc.healthy)
	require.Zero(t, cc.plain)
	out, err := task.validateL0Result(&datapb.CompactionPlanResult{PlanID: 200})
	require.NoError(t, err)
	require.Len(t, out, 2)
	require.Equal(t, 10, cc.plain)
	targets, _, err := task.SelectFlushedSegment()
	require.NoError(t, err)
	require.Empty(t, targets)
}

func TestL0ScopeGuards(t *testing.T) {
	cfg := paramtable.Get()
	k := cfg.ProxyCfg.PKUpdateEnabled.Key
	require.NoError(t, cfg.Save(k, "true"))
	defer cfg.Reset(k)
	for _, mode := range []string{
		"ok",
		"lost-mode",
		"wrong-level",
		"wrong-channel",
		"wrong-collection",
		"wrong-partition",
		"global-in-private",
		"zero",
		"private-in-global",
	} {
		t.Run(mode, func(t *testing.T) {
			mt, dm, err := newMemoryMetaWithCompactionTask(t)
			require.NoError(t, err)
			const ch = "p1_100v0"
			seg := &datapb.SegmentInfo{
				ID:            10,
				CollectionID:  100,
				PartitionID:   1,
				InsertChannel: ch,
				Level:         datapb.SegmentLevel_L0,
				State:         commonpb.SegmentState_Flushed,
				StartPosition: &msgpb.MsgPosition{Timestamp: 10},
				DmlPosition:   &msgpb.MsgPosition{Timestamp: 20},
			}
			plan := &datapb.CompactionTask{
				PlanID:            10,
				Type:              datapb.CompactionType_Level0DeleteCompaction,
				State:             datapb.CompactionTaskState_pipelining,
				CollectionID:      100,
				PartitionID:       1,
				Channel:           ch,
				InputSegments:     []int64{10},
				L0DispatchThrough: 20,
			}
			switch mode {
			case "lost-mode":
				plan.L0DispatchThrough = 0
			case "wrong-level":
				seg.Level = datapb.SegmentLevel_L1
			case "wrong-channel":
				seg.InsertChannel = "p2_100v1"
			case "wrong-collection":
				seg.CollectionID = 101
			case "wrong-partition":
				seg.PartitionID = 2
			case "global-in-private":
				seg.PartitionID = -1
			case "zero":
				seg.PartitionID = 0
			case "private-in-global":
				plan.PartitionID = -1
			}
			require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(seg)))
			task := NewL0CompactionTask(plan, nil, mt, dm.compactionTaskMeta)
			req, err := task.BuildCompactionRequest()
			if mode == "ok" || mode == "private-in-global" {
				require.NoError(t, err)
				require.Len(t, req.SegmentBinlogs, 1)
			} else {
				require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
				require.Nil(t, req)
			}
		})
	}
}

func TestL0PersistedBoundaries(t *testing.T) {
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	const ch = "p1_100v0"
	for _, id := range []int64{90, 101} {
		seg := &datapb.SegmentInfo{
			ID:            id,
			CollectionID:  100,
			PartitionID:   1,
			InsertChannel: ch,
			Level:         datapb.SegmentLevel_L1,
			State:         commonpb.SegmentState_Flushed,
			StartPosition: &msgpb.MsgPosition{Timestamp: uint64(id)},
			DmlPosition:   &msgpb.MsgPosition{Timestamp: uint64(id)},
		}
		require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(seg)))
	}
	for _, c := range []struct {
		pos, through uint64
		n            int
	}{{80, 100, -1}, {110, 100, -1}, {100, 100, 1}, {0, 100, 1}, {math.MaxUint64, 100, 2}, {80, 0, 0}, {110, 0, 2}} {
		p := &datapb.CompactionTask{
			PlanID:            3,
			Type:              datapb.CompactionType_Level0DeleteCompaction,
			CollectionID:      100,
			PartitionID:       1,
			Channel:           ch,
			InputSegments:     []int64{10},
			L0DispatchThrough: c.through,
			Pos:               &msgpb.MsgPosition{Timestamp: c.pos},
		}
		task := NewL0CompactionTask(p, nil, mt, dm.compactionTaskMeta)
		targets, _, err := task.targetSegments(nil, nil)
		if c.n < 0 {
			require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
			continue
		}
		require.NoError(t, err)
		require.Len(t, targets, c.n)
	}
}

func TestL0PendingUpdateLookup(t *testing.T) {
	mt, _, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	const ch = "p1_100v0"
	for i := int64(1); i <= 12; i++ {
		seg := &datapb.SegmentInfo{
			ID:            i,
			CollectionID:  100,
			PartitionID:   1,
			InsertChannel: ch,
			Level:         datapb.SegmentLevel_L0,
			State:         commonpb.SegmentState_Flushed,
			Deltalogs:     []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: i, UpdateKeys: 1}}}},
		}
		if i == 1 {
			seg.Level = datapb.SegmentLevel_L1
		}
		if i == 2 {
			seg.Deltalogs[0].Binlogs[0].UpdateKeys = 0
		}
		require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(seg)))
		require.Equal(t, i >= 3, meta.HasPendingL0Updates(t.Context(), mt, 100, ch))
	}
	require.False(t, meta.HasPendingL0Updates(t.Context(), mt, 101, ch))
	require.False(t, meta.HasPendingL0Updates(t.Context(), mt, 100, "other"))
}

func TestL0InputAndRetirement(t *testing.T) {
	cfg := paramtable.Get()
	key := cfg.ProxyCfg.PKUpdateEnabled.Key
	require.NoError(t, cfg.Save(key, "true"))
	defer cfg.Reset(key)
	for _, mode := range []string{"drop", "covered", "bad-range"} {
		t.Run(mode, func(t *testing.T) {
			const ch = "p1_100v0"
			ctx := t.Context()
			mt, dm, err := newMemoryMetaWithCompactionTask(t)
			require.NoError(t, err)
			s := &datapb.SegmentInfo{
				ID:            1,
				CollectionID:  100,
				PartitionID:   -1,
				InsertChannel: ch,
				State:         commonpb.SegmentState_Flushed,
				Level:         datapb.SegmentLevel_L0,
				StartPosition: &msgpb.MsgPosition{Timestamp: 50},
				DmlPosition:   &msgpb.MsgPosition{Timestamp: 100},
				Deltalogs: []*datapb.FieldBinlog{
					{
						Binlogs: []*datapb.Binlog{{
							LogID:         400,
							EntriesNum:    20,
							UpdateKeys:    20,
							MemorySize:    64 << 20,
							LogSize:       32 << 20,
							TimestampFrom: 50,
							TimestampTo:   100,
						}},
					},
				},
			}
			if mode == "bad-range" {
				s.DmlPosition.Timestamp = 120
				s.Deltalogs[0].Binlogs[0].TimestampTo = 120
			}
			if mode == "covered" {
				s.PartitionID = 1
			}
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(s)))
			for i := int64(1); i <= 2; i++ {
				v := &datapb.SegmentInfo{
					ID:                          10 + i,
					CollectionID:                100,
					PartitionID:                 i,
					InsertChannel:               ch,
					State:                       commonpb.SegmentState_Flushed,
					Level:                       datapb.SegmentLevel_L1,
					StartPosition:               &msgpb.MsgPosition{Timestamp: 10},
					DmlPosition:                 &msgpb.MsgPosition{Timestamp: 30},
					TransformStartAfterTimetick: 40,
				}
				if mode == "covered" {
					v.TransformStartAfterTimetick = 100
				}
				if mode == "bad-range" {
					v.StartPosition.Timestamp = 110
					v.DmlPosition.Timestamp = 115
				}
				require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(v)))
			}
			p := &datapb.CompactionTask{
				PlanID:            200,
				Type:              datapb.CompactionType_Level0DeleteCompaction,
				State:             datapb.CompactionTaskState_pipelining,
				CollectionID:      100,
				PartitionID:       -1,
				Channel:           ch,
				InputSegments:     []int64{1},
				L0DispatchThrough: 100,
				Pos:               &msgpb.MsgPosition{Timestamp: 100},
			}
			task := NewL0CompactionTask(p, nil, mt, dm.compactionTaskMeta)

			if mode == "bad-range" {
				req, err := task.BuildCompactionRequest()
				require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
				require.Nil(t, req)
				_, err = task.validateL0Result(&datapb.CompactionPlanResult{PlanID: 200})
				require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
				return
			}
			targets, _, err := task.SelectFlushedSegment()
			require.NoError(t, err)
			if mode == "covered" {
				require.Empty(t, targets)
				require.EqualValues(t, 128<<20, task.GetTaskResource().Memory)
				req, err := task.BuildCompactionRequest()
				require.NoError(t, err)
				require.EqualValues(t, 64<<20, req.GetReadBasisBytes())
				return
			}
			require.Len(t, targets, 2)
			require.NoError(t, mt.DropPartitionSegmentsInChannel(ctx, ch, []int64{1}))
			require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 11).GetState())
			require.NotNil(t, mt.GetHealthySegment(ctx, 1))
			result := func(ids ...int64) *datapb.CompactionPlanResult {
				r := &datapb.CompactionPlanResult{PlanID: 200}
				for _, id := range ids {
					r.Segments = append(r.Segments, &datapb.CompactionSegment{SegmentID: id, Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogID: 500 + id}}}}})
				}
				return r
			}
			both := result(11, 12)
			for range 2 {
				out, err := task.validateL0Result(both)
				require.NoError(t, err)
				require.Len(t, out, 1)
				require.EqualValues(t, 12, out[0].GetSegmentID())
				require.Equal(t, both, result(11, 12))
			}
			_, err = task.validateL0Result(result(12))
			require.NoError(t, err)
			for _, ids := range [][]int64{{11, 11, 12}, {12, 12}, {11}, {12, 99}, {1, 12}} {
				_, err = task.validateL0Result(result(ids...))
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
			for i := int64(20); i <= 25; i++ {
				extra := &datapb.SegmentInfo{
					ID:            i,
					CollectionID:  100,
					PartitionID:   1,
					InsertChannel: ch,
					Level:         datapb.SegmentLevel_L1,
					State:         commonpb.SegmentState_Dropped,
					StartPosition: &msgpb.MsgPosition{Timestamp: 10},
				}
				switch i {
				case 20:
					extra.InsertChannel = "another"
				case 21:
					extra.CollectionID = 888
				case 22:
					extra.Level = datapb.SegmentLevel_L0
				case 23:
					extra.StartPosition.Timestamp = 100
				case 24:
					extra.IsImporting = true
				case 25:
					extra.PartitionID = 0
				}
				require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(extra)))
				_, err = task.validateL0Result(result(i, 12))
				require.ErrorIs(t, err, merr.ErrDataIntegrity, "extra ID %d", i)
			}
			require.NoError(t, mt.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
				ID:            13,
				CollectionID:  100,
				PartitionID:   2,
				InsertChannel: ch,
				Level:         datapb.SegmentLevel_L1,
				State:         commonpb.SegmentState_Flushed,
				StartPosition: &msgpb.MsgPosition{Timestamp: 20},
			})))
			_, err = task.validateL0Result(both)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			out, err := task.validateL0Result(result(11, 12, 13))
			require.NoError(t, err)
			require.Len(t, out, 2)
			require.NoError(t, task.SaveSegmentMeta(out))
			require.Empty(t, mt.GetSegment(ctx, 11).GetDeltalogs())
			require.Equal(t, commonpb.SegmentState_Dropped, mt.GetSegment(ctx, 1).GetState())
			require.Len(t, mt.GetSegment(ctx, 12).GetDeltalogs(), 1)
			require.EqualValues(t, 100, mt.GetSegment(ctx, 12).GetTransformStartAfterTimetick())
			require.Equal(t, both, result(11, 12))
		})
	}
}

func TestL0EffectiveInput(t *testing.T) {
	for _, c := range []struct {
		start, end, commit, through uint64
		valid                       bool
	}{
		{50, 100, 0, 100, true},
		{101, 120, 0, 100, false},
		{0, 90, 0, 100, false},
		{60, 59, 0, 100, false},
		{111, 120, 90, 100, true},
		{50, 70, 101, 100, false},
		{0, 0, 0, 0, true},
	} {
		src := meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID:              1,
			CollectionID:    2,
			PartitionID:     3,
			InsertChannel:   "ch",
			Level:           datapb.SegmentLevel_L0,
			StartPosition:   &msgpb.MsgPosition{Timestamp: c.start},
			DmlPosition:     &msgpb.MsgPosition{Timestamp: c.end},
			CommitTimestamp: c.commit,
		})
		plan := &datapb.CompactionTask{
			CollectionID:      2,
			PartitionID:       3,
			Channel:           "ch",
			L0DispatchThrough: c.through,
			Pos:               &msgpb.MsgPosition{Timestamp: ^uint64(0)},
		}
		err := validateL0Input(plan, src)
		if c.valid {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, merr.ErrIllegalCompactionPlan)
		}
	}
}

func TestL0DroppedPrivateScope(t *testing.T) {
	mt, dm, err := newMemoryMetaWithCompactionTask(t)
	require.NoError(t, err)
	for _, data := range []struct {
		id, part int64
		dropped  bool
	}{{1, 1, false}, {11, 1, true}, {12, 2, true}, {13, 2, false}} {
		seg := &datapb.SegmentInfo{
			ID:                          data.id,
			CollectionID:                100,
			PartitionID:                 data.part,
			InsertChannel:               "ch",
			Level:                       datapb.SegmentLevel_L1,
			State:                       commonpb.SegmentState_Flushed,
			StartPosition:               &msgpb.MsgPosition{Timestamp: 10},
			DmlPosition:                 &msgpb.MsgPosition{Timestamp: 50},
			TransformStartAfterTimetick: 40,
		}
		if data.id == 1 {
			seg.Level = datapb.SegmentLevel_L0
		}
		if data.dropped {
			seg.State = commonpb.SegmentState_Dropped
		}
		require.NoError(t, mt.AddSegment(t.Context(), meta.NewSegmentInfo(seg)))
	}
	for _, part := range []int64{-1, 1} {
		p := &datapb.CompactionTask{
			PlanID:            22,
			Type:              datapb.CompactionType_Level0DeleteCompaction,
			CollectionID:      100,
			PartitionID:       part,
			Channel:           "ch",
			InputSegments:     []int64{1},
			L0DispatchThrough: 100,
		}
		task := NewL0CompactionTask(p, nil, mt, dm.compactionTaskMeta)
		res := &datapb.CompactionPlanResult{PlanID: 22, Segments: []*datapb.CompactionSegment{{SegmentID: 11}}}
		out, err := task.validateL0Result(res)
		require.NoError(t, err)
		if part == 1 {
			require.Empty(t, out)
		} else {
			require.Len(t, out, 1)
			require.EqualValues(t, 13, out[0].GetSegmentID())
		}
		res.Segments[0].SegmentID = 12
		_, err = task.validateL0Result(res)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
}
