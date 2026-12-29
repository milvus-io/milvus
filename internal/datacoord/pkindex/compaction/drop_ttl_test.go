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
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestMakePlanDroppedPartitionsFullVsPartial(t *testing.T) {
	cfg := testConfig()
	// Full compaction: 4 L0s only -> first == 0 && last == len(gs)-1.
	fullManifest := &pkindexpb.Manifest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "v",
		Version:            4,
		SstBasePath:        "base",
		CheckpointTimeTick: tsoutil.ComposeTS(5000, 0),
		Ssts:               []*pkindexpb.SSTRef{ref(4, 0, 1), ref(3, 0, 1), ref(2, 0, 1), ref(1, 0, 1)},
		DroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 30, DropTimeTick: 100},
			{PartitionId: 10, DropTimeTick: 200},
		},
	}
	p, ok := makePlan(fullManifest, cfg)
	require.True(t, ok)
	assert.True(t, p.dropTombstones)
	assert.Equal(t, []int64{10, 30}, p.droppedPartitionIDs)
	assert.Equal(t, []int64{10, 30}, p.retiredPartitions)
	assert.Equal(t, fullManifest.GetCheckpointTimeTick(), p.planCheckpointTimeTick)

	// Partial compaction: 4 L0s in front of a large bottom run -> ruleL0 picks only L0s.
	partialManifest := &pkindexpb.Manifest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           "v",
		Version:            5,
		SstBasePath:        "base",
		CheckpointTimeTick: tsoutil.ComposeTS(5000, 0),
		Ssts:               []*pkindexpb.SSTRef{ref(5, 0, 1), ref(4, 0, 1), ref(3, 0, 1), ref(2, 0, 1), ref(1, 10, 1000)},
		DroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 10, DropTimeTick: 200},
		},
	}
	p, ok = makePlan(partialManifest, cfg)
	require.True(t, ok)
	assert.False(t, p.dropTombstones)
	assert.Equal(t, []int64{10}, p.droppedPartitionIDs, "partial compaction still strips dropped partition entries to tombstones")
	assert.Empty(t, p.retiredPartitions, "partial compaction must NOT retire dropped partition markers")
	assert.Zero(t, p.planCheckpointTimeTick)
}

func TestSafeExpireBeforeUs(t *testing.T) {
	cp := tsoutil.ComposeTS(10_000, 5)
	tsoHigher := tsoutil.ComposeTS(12_000, 1)
	tsoLower := tsoutil.ComposeTS(8_000, 9)

	assert.Equal(t, int64(10_000_000), safeExpireBeforeUs(cp, tsoHigher))
	assert.Equal(t, int64(8_000_000), safeExpireBeforeUs(cp, tsoLower))
	assert.Equal(t, int64(0), safeExpireBeforeUs(0, tsoHigher))
	assert.Equal(t, int64(0), safeExpireBeforeUs(cp, 0))
}

func TestInspectorAllocTSCalledOnlyAfterMakePlanAndHandlesFailure(t *testing.T) {
	t.Run("idle manifest does not burn TSO RPC", func(t *testing.T) {
		idle := &pkindexpb.Manifest{
			CollectionId: 1, IndexId: 2, Vchannel: "v", Version: 1, SstBasePath: "base",
			CheckpointTimeTick: tsoutil.ComposeTS(10_000, 0),
			Ssts:               []*pkindexpb.SSTRef{ref(1, 0, 1)},
		}
		committer := &fakeCommitter{current: idle}
		sched := task.NewMockGlobalScheduler(t)
		insp := newTestInspector(t, testConfig(), committer, sched)
		var tsCalls atomic.Int32
		insp.SetTimestampAllocator(func(context.Context) (uint64, error) {
			tsCalls.Add(1)
			return tsoutil.ComposeTS(12_000, 0), nil
		})
		insp.ManifestChanged(context.Background(), idle)
		insp.inspect(time.Now())
		assert.Zero(t, tsCalls.Load())
	})

	t.Run("makePlan true calls allocTS and sets min(checkpoint, TSO)", func(t *testing.T) {
		m := fourL0()
		m.CheckpointTimeTick = tsoutil.ComposeTS(10_000, 0)
		committer := &fakeCommitter{current: m}
		sched := task.NewMockGlobalScheduler(t)
		insp := newTestInspector(t, testConfig(), committer, sched)
		var tsCalls atomic.Int32
		insp.SetTimestampAllocator(func(context.Context) (uint64, error) {
			tsCalls.Add(1)
			return tsoutil.ComposeTS(9_000, 0), nil
		})
		var enqueued *Task
		sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { enqueued = tk.(*Task) }).Once()
		insp.ManifestChanged(context.Background(), m)
		insp.inspect(time.Now())
		require.NotNil(t, enqueued)
		assert.EqualValues(t, 1, tsCalls.Load())
		assert.EqualValues(t, 9_000_000, enqueued.expireBeforeUs)
	})

	t.Run("allocTS failure aborts launch without falling back to wall clock", func(t *testing.T) {
		m := fourL0()
		m.CheckpointTimeTick = tsoutil.ComposeTS(10_000, 0)
		committer := &fakeCommitter{current: m}
		sched := task.NewMockGlobalScheduler(t)
		insp := newTestInspector(t, testConfig(), committer, sched)
		insp.SetTimestampAllocator(func(context.Context) (uint64, error) {
			return 0, errors.New("tso unavailable")
		})
		insp.ManifestChanged(context.Background(), m)
		insp.inspect(time.Now())
		assert.Zero(t, insp.table.len())
	})
}
