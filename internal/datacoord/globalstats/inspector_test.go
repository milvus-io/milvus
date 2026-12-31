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

package globalstats

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	ctask "github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type taskCatalog struct {
	metastore.GenericCatalog
	failFirst bool
	persisted bool
	attempts  []*datapb.CompactionTask
}

func (c *taskCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	record := actions[0].Entry.(*datapb.CompactionTask)
	c.attempts = append(c.attempts, proto.Clone(record).(*datapb.CompactionTask))
	fail := c.failFirst && len(c.attempts) == 1
	if !fail || c.persisted {
		if err := c.GenericCatalog.Update(ctx, actions...); err != nil {
			return err
		}
	}
	if fail {
		return context.DeadlineExceeded
	}
	return nil
}

func TestGlobalStatsInspector(t *testing.T) {
	paramtable.Init()
	cfg := &paramtable.Get().DataCoordCfg
	for _, tc := range []struct {
		name      string
		key       string
		value     string
		failSave  bool
		persisted bool
	}{
		{name: "count refresh", key: cfg.GlobalStatsCompactionMaxDiffNum.Key, value: "4"},
		{name: "interval refresh selects channel", key: cfg.GlobalStatsCompactionMaxInterval.Key, value: "15"},
		{name: "retry failed save", key: cfg.GlobalStatsCompactionMaxDiffNum.Key, value: "4", failSave: true},
		{name: "retry lost save response", key: cfg.GlobalStatsCompactionMaxDiffNum.Key, value: "4", failSave: true, persisted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			for key, value := range map[string]string{
				cfg.EnableCompaction.Key:                 "true",
				cfg.EnableAutoCompaction.Key:             "true",
				cfg.GlobalStatsCompactionMaxDiffNum.Key:  "5",
				cfg.GlobalStatsCompactionMaxInterval.Key: "3600",
			} {
				old := paramtable.GetBaseTable().Get(key)
				require.NoError(t, paramtable.Get().Save(key, value))
				t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(key, old)) })
			}
			kv := meta.NewMetaMemoryKV()
			catalog := datacoord.NewCatalog(kv, "")
			key := model.GlobalStatsKey{CollectionID: 10, VChannel: "channel", FieldID: 100, GlobalID: 1}
			info := &model.GlobalStatsInfo{
				Key: key, Format: "map", Version: 1, TruncateTT: 100,
				LastCompactionTime: time.Now().Add(-20 * time.Second).Unix(),
				Partitions: []model.GlobalStatsPartition{
					{PartitionID: 20, Diffs: model.GlobalStatsDiffs{
						model.GlobalStatsCompaction: {
							295191302: {FileIDs: []int64{295191302}, DmlTs: 101},
							800:       {FileIDs: []int64{800}},
							801:       {FileIDs: []int64{801}, DmlTs: 200},
						},
						model.GlobalStatsSegment: {2292282492: {FileIDs: []int64{2292282492}, DmlTs: 101}},
					}},
					{PartitionID: 21, Diffs: model.GlobalStatsDiffs{
						model.GlobalStatsSegment: {4288308202: {FileIDs: []int64{4288308202}, DmlTs: 101}},
					}},
				},
			}
			require.NoError(t, catalog.Update(ctx, meta.GlobalStatsSnapshotActions(info)...))
			store := meta.NewMetaStoreWithCollections(catalog, 10)
			store.PutCollection(&meta.CollectionInfo{ID: 10, Partitions: []int64{20, 21}})
			mt, err := meta.NewMeta(ctx, catalog, nil, store, nil, meta.NoDomainMetas)
			require.NoError(t, err)
			require.NoError(t, mt.RecoverGlobalStats(ctx))
			t.Cleanup(mt.CloseManifestCommitExecutor)
			mt.MetaStore.PutCollection(&meta.CollectionInfo{ID: 10, State: etcdpb.CollectionState_CollectionCreated, Partitions: []int64{20, 21}})
			require.NoError(t, catalog.Update(ctx, metastore.SaveCompactionTask(&datapb.CompactionTask{
				PlanID: 295191302, TriggerID: 7, CollectionID: 10, PartitionID: 20, Channel: "channel",
				Type: datapb.CompactionType_MixCompaction, State: datapb.CompactionTaskState_completed,
				TerminalState: datapb.CompactionTaskState_completed, InputSegments: []int64{90},
			})))
			writes := &taskCatalog{GenericCatalog: catalog, failFirst: tc.failSave, persisted: tc.persisted}
			taskMeta, err := ctask.NewCompactionTaskMeta(ctx, writes)
			require.NoError(t, err)
			scheduler := task.NewMockGlobalScheduler(t)
			scheduler.EXPECT().Enqueue(mock.Anything).Run(func(scheduled task.Task) {
				require.Equal(t, taskcommon.GlobalStats, scheduled.GetTaskType())
				require.Equal(t, taskcommon.Init, scheduled.GetTaskState())
				require.Equal(t, taskMeta.ActiveGlobalStatsTasks()[key].GetPlanID(), scheduled.GetTaskID())
			}).Once()
			alloc := allocator.NewMockAllocator(t)
			alloc.EXPECT().AllocN(int64(4)).Return(100, 104, nil).Once()
			m := NewInspector(mt, taskMeta, alloc, scheduler)
			m.inspect(ctx)
			require.Empty(t, writes.attempts)
			require.NoError(t, paramtable.Get().Save(tc.key, tc.value))
			require.NoError(t, paramtable.Get().Save(cfg.EnableAutoCompaction.Key, "false"))
			m.inspect(ctx)
			require.Empty(t, writes.attempts)
			require.NoError(t, paramtable.Get().Save(cfg.EnableAutoCompaction.Key, "true"))
			m.inspect(ctx)
			require.Len(t, writes.attempts, 1)
			if tc.failSave {
				scheduler.AssertNotCalled(t, "Enqueue", mock.Anything)
				require.Empty(t, taskMeta.ActiveGlobalStatsTasks())
			}
			record := writes.attempts[0]
			require.Zero(t, record.PartitionID)
			require.Len(t, record.GetGlobalStatsCompaction().GetPartitions(), 2)
			plan := record.GetGlobalStatsCompaction()
			var files []int64
			timestamps := make(map[int64]uint64)
			for _, diff := range plan.Partitions[0].InputDiffs {
				files = append(files, diff.FileIds...)
				for _, id := range diff.FileIds {
					timestamps[id] = diff.DmlTs
				}
			}
			require.Contains(t, files, int64(295191302))
			require.Contains(t, files, int64(800))
			require.Contains(t, files, int64(801))
			require.EqualValues(t, 0, timestamps[800])
			require.EqualValues(t, 200, timestamps[801])
			require.EqualValues(t, 101, timestamps[295191302])
			_, err = model.GlobalStatsCompactionFromProto(record.PlanID, record.Channel, plan)
			require.NoError(t, err)
			require.Equal(t, datapb.CompactionType_GlobalStatsCompaction, record.Type)
			m.inspect(ctx)
			if tc.failSave {
				require.Len(t, writes.attempts, 2)
				require.True(t, proto.Equal(writes.attempts[0], writes.attempts[1]), "same plan and file IDs")
			} else {
				require.Len(t, writes.attempts, 1)
			}
			require.Empty(t, m.pending)

			recovered, err := ctask.NewCompactionTaskMeta(ctx, catalog)
			require.NoError(t, err)
			require.NoError(t, paramtable.Get().Save(cfg.GlobalStatsCompactionMaxDiffNum.Key, "1"))
			m = NewInspector(mt, recovered, alloc, scheduler)
			m.inspect(ctx) // The recovered plan reserves the entire Global.

			require.NoError(t, paramtable.Get().Save(cfg.EnableAutoCompaction.Key, "false"))
			runCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			scheduler.EXPECT().Enqueue(mock.Anything).Run(func(scheduled task.Task) {
				require.Equal(t, record.PlanID, scheduled.GetTaskID())
				cancel()
			}).Once()
			m.Run(runCtx)
		})
	}
}
