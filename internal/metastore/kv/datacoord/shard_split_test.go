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

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestShardSplitCatalogLifecycleAndCAS(t *testing.T) {
	ctx := context.Background()
	c, _ := newEtcdRecordCatalog(t)

	// Missing active/task lookup returns nil, nil.
	active, err := c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.Nil(t, active)
	gotTask, err := c.GetShardSplitTask(ctx, 73, 10)
	require.NoError(t, err)
	require.Nil(t, gotTask)

	task := &datapb.ShardSplitTaskInfo{
		CollectionId:    73,
		TaskId:          10,
		SourceVchannel:  "p0_73v0",
		TargetVchannels: []string{"p1_73v1", "p2_73v2"},
		State:           datapb.ShardSplitTaskState_ShardSplitPreparing,
	}
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, task))
	// Idempotent retry of same initial save succeeds via exact root readback.
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, task))

	// A concurrent second task for the same collection is rejected by the active pointer CAS.
	other := proto.CloneOf(task)
	other.TaskId = 11
	require.Error(t, c.SaveShardSplitTask(ctx, nil, other))

	latest, err := c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.True(t, proto.Equal(task, latest))
	gotTask, err = c.GetShardSplitTask(ctx, 73, 10)
	require.NoError(t, err)
	require.True(t, proto.Equal(task, gotTask))

	// Transition Preparing -> Compacting with CAS; stale previous fails.
	compacting := proto.CloneOf(task)
	compacting.State = datapb.ShardSplitTaskState_ShardSplitCompacting
	require.NoError(t, c.SaveShardSplitTask(ctx, task, compacting))
	require.NoError(t, c.SaveShardSplitTask(ctx, task, compacting)) // idempotent replay
	require.Error(t, c.SaveShardSplitTask(ctx, task, other))

	all, err := c.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.True(t, proto.Equal(compacting, all[0]))

	// Transition to Done removes the active pointer while retaining the task record.
	done := proto.CloneOf(compacting)
	done.State = datapb.ShardSplitTaskState_ShardSplitDone
	require.NoError(t, c.SaveShardSplitTask(ctx, compacting, done))
	latest, err = c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.Nil(t, latest)
	gotTask, err = c.GetShardSplitTask(ctx, 73, 10)
	require.NoError(t, err)
	require.Equal(t, datapb.ShardSplitTaskState_ShardSplitDone, gotTask.GetState())

	// A new task can now take the active slot and be dropped via DropShardSplitTask.
	require.NoError(t, c.SaveShardSplitTask(ctx, nil, other))
	require.NoError(t, c.DropShardSplitTask(ctx, other))
	// Idempotent drop succeeds once key is gone.
	require.NoError(t, c.DropShardSplitTask(ctx, other))
	latest, err = c.ActiveShardSplit(ctx, 73)
	require.NoError(t, err)
	require.Nil(t, latest)

	// DropCollectionShardSplitTasks sweeps all task records for the collection.
	require.NoError(t, c.DropCollectionShardSplitTasks(ctx, 73))
	all, err = c.ListShardSplitTasks(ctx)
	require.NoError(t, err)
	require.Empty(t, all)
}

func TestActiveSplitRecoveryRejectsInvalidPointer(t *testing.T) {
	c, _ := newEtcdRecordCatalog(t)
	ctx := t.Context()

	// Empty source vchannel is rejected on SaveShardSplitTask.
	require.ErrorIs(t, c.SaveShardSplitTask(ctx, nil, &datapb.ShardSplitTaskInfo{
		CollectionId: 8,
		TaskId:       1,
		State:        datapb.ShardSplitTaskState_ShardSplitPreparing,
	}), merr.ErrParameterInvalid)

	require.NoError(t, c.MetaKv.Save(ctx, splitActiveKey(8, "p0_8v0"), "invalid-task-id"))
	_, err := c.ActiveShardSplit(ctx, 8)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, c.MetaKv.Save(ctx, splitActiveKey(8, "p0_8v0"), "9"))
	_, err = c.ActiveShardSplit(ctx, 8)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)

	// Active pointer key mismatch with persisted task source_vchannel is rejected.
	mismatched := &datapb.ShardSplitTaskInfo{
		CollectionId:    8,
		TaskId:          9,
		SourceVchannel:  "p1_8v1",
		TargetVchannels: []string{"p2_8v2", "p3_8v3"},
		State:           datapb.ShardSplitTaskState_ShardSplitPreparing,
	}
	raw, err := proto.Marshal(mismatched)
	require.NoError(t, err)
	require.NoError(t, c.MetaKv.Save(ctx, "datacoord-meta/shard-split-task/8/9", string(raw)))
	_, err = c.ActiveShardSplit(ctx, 8)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// Multiple active pointers under the same collection are rejected while single-split-per-collection is enforced.
	require.NoError(t, c.MetaKv.Save(ctx, splitActiveKey(8, "p1_8v1"), "10"))
	_, err = c.ActiveShardSplit(ctx, 8)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	// DropCollectionShardSplitTasks cleans up both active and task prefixes.
	require.NoError(t, c.DropCollectionShardSplitTasks(ctx, 8))
	got, err := c.ActiveShardSplit(ctx, 8)
	require.NoError(t, err)
	require.Nil(t, got)
}
