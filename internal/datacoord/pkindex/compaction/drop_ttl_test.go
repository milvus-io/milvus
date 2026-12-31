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
	const grace7d = defaultTTLPurgeGrace
	require.Equal(t, 7*24*time.Hour, grace7d)

	// Realistic epoch timestamps (> 7 days).
	baseMs := int64(1_700_000_000_000)
	cp := tsoutil.ComposeTS(baseMs, 5)
	tsoHigher := tsoutil.ComposeTS(baseMs+2_000, 1)
	tsoLower := tsoutil.ComposeTS(baseMs-2_000, 9)

	// 7-day grace subtraction picks min(checkpoint, TSO) - 7d.
	assert.Equal(t, baseMs*1000-grace7d.Microseconds(), safeExpireBeforeUs(cp, tsoHigher, grace7d))
	assert.Equal(t, (baseMs-2_000)*1000-grace7d.Microseconds(), safeExpireBeforeUs(cp, tsoLower, grace7d))

	// grace == 0 returns exact min physical microseconds.
	assert.Equal(t, baseMs*1000, safeExpireBeforeUs(cp, tsoHigher, 0))
	assert.Equal(t, (baseMs-2_000)*1000, safeExpireBeforeUs(cp, tsoLower, 0))

	// Negative grace safely disables TTL purge (returns 0).
	assert.Equal(t, int64(0), safeExpireBeforeUs(cp, tsoHigher, -time.Microsecond))
	assert.Equal(t, int64(0), safeExpireBeforeUs(cp, tsoHigher, -time.Hour))

	// Zero checkpoint or zero TSO disables TTL purge.
	assert.Equal(t, int64(0), safeExpireBeforeUs(0, tsoHigher, grace7d))
	assert.Equal(t, int64(0), safeExpireBeforeUs(cp, 0, grace7d))

	// Boundary checks around minUs <= graceUs vs minUs == graceUs + 1.
	exactGraceMs := grace7d.Milliseconds()
	ttExactGrace := tsoutil.ComposeTS(exactGraceMs, 0)
	ttBelowGrace := tsoutil.ComposeTS(exactGraceMs-1, 0)
	assert.Equal(t, int64(0), safeExpireBeforeUs(ttBelowGrace, ttBelowGrace, grace7d))
	assert.Equal(t, int64(0), safeExpireBeforeUs(ttExactGrace, ttExactGrace, grace7d))

	// minUs == graceUs + 1 us (using sub-millisecond grace so minUs - graceUs == 1).
	tt10s := tsoutil.ComposeTS(10_000, 0) // 10_000_000 us
	assert.Equal(t, int64(1), safeExpireBeforeUs(tt10s, tt10s, 10*time.Second-time.Microsecond))
	assert.Equal(t, int64(0), safeExpireBeforeUs(tt10s, tt10s, 10*time.Second))
	assert.Equal(t, int64(0), safeExpireBeforeUs(tt10s, tt10s, 10*time.Second+time.Microsecond))
}

func TestInspectorAllocTSCalledOnlyAfterMakePlanAndHandlesFailure(t *testing.T) {
	newInspectorWithTS := func(committer *fakeCommitter, sched *task.MockGlobalScheduler, allocTS TimestampAllocator) *Inspector {
		cfg := testConfig()
		return New(context.Background(), func() Config { return cfg }, (&fakeAlloc{next: 100}).AllocN, allocTS, committer, sched)
	}

	t.Run("idle manifest does not burn TSO RPC", func(t *testing.T) {
		idle := &pkindexpb.Manifest{
			CollectionId: 1, IndexId: 2, Vchannel: "v", Version: 1, SstBasePath: "base",
			CheckpointTimeTick: tsoutil.ComposeTS(10_000, 0),
			Ssts:               []*pkindexpb.SSTRef{ref(1, 0, 1)},
		}
		committer := &fakeCommitter{current: idle}
		sched := task.NewMockGlobalScheduler(t)
		var tsCalls atomic.Int32
		insp := newInspectorWithTS(committer, sched, func(context.Context) (uint64, error) {
			tsCalls.Add(1)
			return tsoutil.ComposeTS(12_000, 0), nil
		})
		insp.ManifestChanged(context.Background(), idle)
		insp.inspect(time.Now())
		assert.Zero(t, tsCalls.Load())
	})

	t.Run("makePlan true calls allocTS and sets min(checkpoint, TSO) - 7d grace", func(t *testing.T) {
		baseMs := int64(1_700_000_000_000)
		m := fourL0()
		m.CheckpointTimeTick = tsoutil.ComposeTS(baseMs, 0)
		committer := &fakeCommitter{current: m}
		sched := task.NewMockGlobalScheduler(t)
		var tsCalls atomic.Int32
		insp := newInspectorWithTS(committer, sched, func(context.Context) (uint64, error) {
			tsCalls.Add(1)
			return tsoutil.ComposeTS(baseMs-1_000, 0), nil
		})
		var enqueued *Task
		sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { enqueued = tk.(*Task) }).Once()
		insp.ManifestChanged(context.Background(), m)
		insp.inspect(time.Now())
		require.NotNil(t, enqueued)
		assert.EqualValues(t, 1, tsCalls.Load())
		assert.EqualValues(t, (baseMs-1_000)*1000-defaultTTLPurgeGrace.Microseconds(), enqueued.expireBeforeUs)
	})

	t.Run("early timestamp below 7d grace sets expireBeforeUs to 0 without underflow", func(t *testing.T) {
		m := fourL0()
		m.CheckpointTimeTick = tsoutil.ComposeTS(10_000, 0)
		committer := &fakeCommitter{current: m}
		sched := task.NewMockGlobalScheduler(t)
		insp := newInspectorWithTS(committer, sched, func(context.Context) (uint64, error) {
			return tsoutil.ComposeTS(9_000, 0), nil
		})
		var enqueued *Task
		sched.EXPECT().Enqueue(mock.Anything).Run(func(tk task.Task) { enqueued = tk.(*Task) }).Once()
		insp.ManifestChanged(context.Background(), m)
		insp.inspect(time.Now())
		require.NotNil(t, enqueued)
		assert.Zero(t, enqueued.expireBeforeUs)
	})

	t.Run("allocTS failure aborts launch without falling back to wall clock", func(t *testing.T) {
		m := fourL0()
		m.CheckpointTimeTick = tsoutil.ComposeTS(10_000, 0)
		committer := &fakeCommitter{current: m}
		sched := task.NewMockGlobalScheduler(t)
		insp := newInspectorWithTS(committer, sched, func(context.Context) (uint64, error) {
			return 0, errors.New("tso unavailable")
		})
		insp.ManifestChanged(context.Background(), m)
		insp.inspect(time.Now())
		assert.Zero(t, insp.table.len())
	})
}
