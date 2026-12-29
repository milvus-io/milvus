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

package importv2

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
)

func TestImportManager(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	manager := NewTaskManager()
	task1 := &ImportTask{
		ImportTaskV2: &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       2,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_Pending,
		},
		ctx:    ctx,
		cancel: cancel,
	}
	manager.Add(task1)
	manager.Add(task1)
	res := manager.Get(task1.GetTaskID())
	assert.Equal(t, task1, res)

	task2 := &ImportTask{
		ImportTaskV2: &datapb.ImportTaskV2{
			JobID:        1,
			TaskID:       8,
			CollectionID: 3,
			SegmentIDs:   []int64{5, 6},
			NodeID:       7,
			State:        datapb.ImportTaskStateV2_Completed,
		},
		ctx:    ctx,
		cancel: cancel,
	}
	manager.Add(task2)

	tasks := manager.GetBy()
	assert.Equal(t, 2, len(tasks))
	tasks = manager.GetBy(WithStates(datapb.ImportTaskStateV2_Completed))
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, task2.GetTaskID(), tasks[0].GetTaskID())

	// check idempotency
	manager.Add(task2)
	tasks = manager.GetBy(WithStates(datapb.ImportTaskStateV2_Completed))
	assert.Equal(t, 1, len(tasks))
	assert.Equal(t, task2.GetTaskID(), tasks[0].GetTaskID())
	assert.True(t, task2 == tasks[0])

	manager.Update(task1.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed))
	task := manager.Get(task1.GetTaskID())
	assert.Equal(t, datapb.ImportTaskStateV2_Failed, task.GetState())

	manager.Remove(task1.GetTaskID())
	tasks = manager.GetBy()
	assert.Equal(t, 1, len(tasks))
	manager.Remove(10)
	tasks = manager.GetBy()
	assert.Equal(t, 1, len(tasks))
}

func TestImportManager_L0(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	t.Run("l0 preimport", func(t *testing.T) {
		manager := NewTaskManager()
		task := &L0PreImportTask{
			PreImportTask: &datapb.PreImportTask{
				JobID:        1,
				TaskID:       2,
				CollectionID: 3,
				NodeID:       7,
				State:        datapb.ImportTaskStateV2_Pending,
				FileStats: []*datapb.ImportFileStats{{
					TotalRows: 50,
				}},
			},
			ctx:    ctx,
			cancel: cancel,
		}
		manager.Add(task)
		res := manager.Get(task.GetTaskID())
		assert.Equal(t, task, res)

		reason := "mock reason"
		manager.Update(task.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed),
			UpdateReason(reason), UpdateFileStat(0, &datapb.ImportFileStats{
				TotalRows: 100,
			}))

		res = manager.Get(task.GetTaskID())
		assert.Equal(t, datapb.ImportTaskStateV2_Failed, res.GetState())
		assert.Equal(t, reason, res.GetReason())
		assert.Equal(t, int64(100), res.(*L0PreImportTask).GetFileStats()[0].GetTotalRows())
	})

	t.Run("l0 import", func(t *testing.T) {
		manager := NewTaskManager()
		task := &L0ImportTask{
			ImportTaskV2: &datapb.ImportTaskV2{
				JobID:        1,
				TaskID:       2,
				CollectionID: 3,
				SegmentIDs:   []int64{5, 6},
				NodeID:       7,
				State:        datapb.ImportTaskStateV2_Pending,
			},
			segmentsInfo: map[int64]*datapb.ImportSegmentInfo{
				10: {ImportedRows: 50},
			},
			ctx:    ctx,
			cancel: cancel,
		}
		manager.Add(task)
		res := manager.Get(task.GetTaskID())
		assert.Equal(t, task, res)

		reason := "mock reason"
		manager.Update(task.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_Failed),
			UpdateReason(reason), UpdateSegmentInfo(&datapb.ImportSegmentInfo{
				SegmentID:    10,
				ImportedRows: 100,
			}))

		res = manager.Get(task.GetTaskID())
		assert.Equal(t, datapb.ImportTaskStateV2_Failed, res.GetState())
		assert.Equal(t, reason, res.GetReason())
		assert.Equal(t, int64(100), res.(*L0ImportTask).GetSegmentsInfo()[0].GetImportedRows())
	})
}

func TestUpdateSegmentInfoRefreshesStatsOnMerge(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	task := &ImportTask{
		ImportTaskV2: &datapb.ImportTaskV2{TaskID: 1},
		segmentsInfo: map[int64]*datapb.ImportSegmentInfo{},
		ctx:          ctx,
		cancel:       cancel,
	}

	// A segment fed by multiple import files: each NewImportSegmentInfo ships the
	// segment's cumulative Statistics (Publish() is cumulative per segment), so a
	// later file's snapshot supersedes the earlier one. The merge must refresh
	// Stats to the latest info, like ImportedRows — not freeze the first.
	UpdateSegmentInfo(&datapb.ImportSegmentInfo{
		SegmentID:    10,
		ImportedRows: 50,
		Stats:        &datapb.Statistics{InsertBinlogSize: 100, InsertBinlogCount: 1},
	})(task)
	UpdateSegmentInfo(&datapb.ImportSegmentInfo{
		SegmentID:    10,
		ImportedRows: 120,
		ManifestPath: "latest",
		Stats:        &datapb.Statistics{InsertBinlogSize: 250, InsertBinlogCount: 3},
	})(task)

	// An older file can finish reporting after a newer snapshot.
	UpdateSegmentInfo(&datapb.ImportSegmentInfo{
		SegmentID: 10, ImportedRows: 50, ManifestPath: "older",
		Binlogs: []*datapb.FieldBinlog{{FieldID: 101}},
	})(task)
	got := task.segmentsInfo[10]
	assert.Len(t, got.GetBinlogs(), 1)
	assert.Equal(t, "latest", got.GetManifestPath())
	assert.EqualValues(t, 120, got.GetImportedRows())
	assert.EqualValues(t, 250, got.GetStats().GetInsertBinlogSize(), "stats must reflect the latest cumulative snapshot")
	assert.EqualValues(t, 3, got.GetStats().GetInsertBinlogCount())
}

// The task map stores a Clone on every Update, while the goroutines started by
// Execute keep running against the context of the task that was originally
// added. Remove cancels whatever the map holds, so Clone must carry that same
// context forward -- a derived one would leave DropImport unable to stop the
// import that is actually in flight.
func TestTaskManagerRemoveCancelsRunningTask(t *testing.T) {
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	ctx3, cancel3 := context.WithCancel(context.Background())
	ctx4, cancel4 := context.WithCancel(context.Background())

	cases := []struct {
		task Task
		ctx  context.Context
	}{
		{
			task: &ImportTask{
				ImportTaskV2: &datapb.ImportTaskV2{TaskID: 1, State: datapb.ImportTaskStateV2_Pending},
				ctx:          ctx1,
				cancel:       cancel1,
			},
			ctx: ctx1,
		},
		{
			task: &L0ImportTask{
				ImportTaskV2: &datapb.ImportTaskV2{TaskID: 2, State: datapb.ImportTaskStateV2_Pending},
				ctx:          ctx2,
				cancel:       cancel2,
			},
			ctx: ctx2,
		},
		{
			task: &PreImportTask{
				PreImportTask: &datapb.PreImportTask{TaskID: 3, State: datapb.ImportTaskStateV2_Pending},
				ctx:           ctx3,
				cancel:        cancel3,
			},
			ctx: ctx3,
		},
		{
			task: &L0PreImportTask{
				PreImportTask: &datapb.PreImportTask{TaskID: 4, State: datapb.ImportTaskStateV2_Pending},
				ctx:           ctx4,
				cancel:        cancel4,
			},
			ctx: ctx4,
		},
	}

	manager := NewTaskManager()
	for _, c := range cases {
		manager.Add(c.task)
		// Execute's first statement, which replaces the map entry with a clone.
		manager.Update(c.task.GetTaskID(), UpdateState(datapb.ImportTaskStateV2_InProgress))
	}

	for _, c := range cases {
		manager.Remove(c.task.GetTaskID())
		select {
		case <-c.ctx.Done():
		default:
			assert.Failf(t, "running task was not canceled",
				"task %d is still running after Remove", c.task.GetTaskID())
		}
	}
}

func TestTaskManagerFailureCancelsReadersAndKeepsOriginalReason(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := NewTaskManager()
	task := &ImportTask{
		ImportTaskV2: &datapb.ImportTaskV2{TaskID: 1, State: datapb.ImportTaskStateV2_InProgress},
		ctx:          ctx, cancel: cancel,
	}
	manager.Add(task)
	siblingExited := make(chan struct{})
	go func() {
		defer close(siblingExited)
		<-ctx.Done()
		manager.Update(1, UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason(ctx.Err().Error()))
	}()
	manager.Update(1, UpdateState(datapb.ImportTaskStateV2_Failed), UpdateReason("source object is corrupt"))
	<-siblingExited
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
	assert.Equal(t, "source object is corrupt", manager.Get(1).GetReason())
	// Late completion cannot revive the canceled task either.
	manager.Update(1, UpdateState(datapb.ImportTaskStateV2_Completed))
	assert.Equal(t, datapb.ImportTaskStateV2_Failed, manager.Get(1).GetState())
}

func TestManifestImportLegacyPoll(t *testing.T) {
	info := &datapb.ImportSegmentInfo{SegmentID: 7, ImportedRows: 20, ManifestPath: storagev2.MarshalManifestPath("files/insert_log/1/2/7", 3), Stats: &datapb.Statistics{
		InsertBinlogCount: 4, TimestampFrom: 100, TimestampTo: 200, LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{
			{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 480},
			{GroupId: 101, FieldIds: []int64{101}, MemorySize: 2048},
		}},
	}}
	orig := proto.CloneOf(info)
	task := &ImportTask{
		req:          &datapb.ImportRequest{StorageVersion: storage.StorageV3},
		segmentsInfo: map[int64]*datapb.ImportSegmentInfo{7: info}, allocator: allocator.NewLocalAllocator(71, 73),
	}
	require.True(t, storage.CanUseManifestImport(info))
	for range 2 {
		legacy, err := task.LegacySegmentsInfo()
		require.NoError(t, err)
		require.Len(t, legacy, 1)
		require.Len(t, legacy[0].Binlogs, 2)
		for i, fb := range legacy[0].Binlogs {
			require.Len(t, fb.Binlogs, 1)
			l := fb.Binlogs[0]
			require.EqualValues(t, 71+i, l.GetLogID())
			require.Empty(t, l.GetLogPath())
			require.EqualValues(t, 20, l.EntriesNum)
			require.EqualValues(t, 100, l.TimestampFrom)
			require.EqualValues(t, 200, l.TimestampTo)
			require.Equal(t, info.Stats.LoadResource.ColumnGroups[i].MemorySize, l.MemorySize)
		}
		require.True(t, proto.Equal(orig, task.GetSegmentsInfo()[0]))
	}
	partial := &datapb.ImportSegmentInfo{SegmentID: 7, ImportedRows: 10, Binlogs: []*datapb.FieldBinlog{{FieldID: 100}}}
	task.segmentsInfo[7] = partial
	UpdateSegmentInfo(info)(task)
	UpdateSegmentInfo(partial)(task)
	require.True(t, proto.Equal(orig, task.GetSegmentsInfo()[0]))
	for _, change := range []func(*datapb.ImportSegmentInfo){
		func(s *datapb.ImportSegmentInfo) { s.ManifestPath = "" },
		func(s *datapb.ImportSegmentInfo) { s.Stats = nil },
		func(s *datapb.ImportSegmentInfo) { s.Stats.DeltaBinlogCount = 1 },
		func(s *datapb.ImportSegmentInfo) { s.Stats.LoadResource = nil },
		func(s *datapb.ImportSegmentInfo) { s.Stats.TimestampFrom = 0 },
	} {
		legacy := proto.CloneOf(info)
		change(legacy)
		require.False(t, storage.CanUseManifestImport(legacy))
	}
}

func TestManifestPartialImportLegacyPoll(t *testing.T) {
	info := &datapb.ImportSegmentInfo{
		SegmentID: 7, ManifestPath: storagev2.MarshalManifestPath("segments/7", 1),
		Binlogs: []*datapb.FieldBinlog{{FieldID: 100, Binlogs: []*datapb.Binlog{{EntriesNum: 3}, {EntriesNum: 5, LogID: 17}}}},
	}
	task := &ImportTask{
		req:          &datapb.ImportRequest{StorageVersion: storage.StorageV3},
		segmentsInfo: map[int64]*datapb.ImportSegmentInfo{7: info}, allocator: allocator.NewLocalAllocator(71, 72),
	}
	legacy, err := task.LegacySegmentsInfo()
	require.NoError(t, err)
	require.EqualValues(t, 71, legacy[0].Binlogs[0].Binlogs[0].LogID)
	require.EqualValues(t, 17, legacy[0].Binlogs[0].Binlogs[1].LogID)
	require.Zero(t, info.Binlogs[0].Binlogs[0].LogID)
}
