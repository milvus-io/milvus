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

package l0materializer

import (
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestFlushBarrierL0Materialization(t *testing.T) {
	for _, scope := range []string{"", "v1"} {
		t.Run(map[string]string{"": "pchannel", "v1": "vchannel"}[scope], func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 0)
			m.materializeMaxRows, m.materializeMaxBytes = 100, 4096
			m.SetMaterializeUpperBound(0)
			b := &moduleapi.FlushBarrier{}
			m.runtime.FlushBarrier = b
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			observeDelete(t, m, 90)
			b.BlockAfter(scope, 1, 100)
			trackFlush(t, m, tracker, 100)
			observeDelete(t, m, 110)
			trackFlush(t, m, tracker, 120)
			m.SetMaterializeUpperBound(math.MaxUint64)
			require.Len(t, *tasks, 1)
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
			require.EqualValues(t, 100, m.MaterializedTimeTick())
			require.Len(t, *batches, 1)
			require.Len(t, (*batches)[0].Entries, 1)
			require.EqualValues(t, 90, (*batches)[0].Entries[0].TimeTick)
			require.Len(t, *tasks, 2)
			require.ErrorIs(t, (*tasks)[1].Execute(t.Context()), nodescheduler.ErrDelay)
			b.Release(scope, 1)
			require.NoError(t, (*tasks)[1].Execute(t.Context()))
			require.EqualValues(t, 120, tracker.CompletedPoint().TimeTick)
			require.Len(t, *batches, 2)
			require.EqualValues(t, 110, (*batches)[1].Entries[0].TimeTick)
		})
	}
}

func TestFencedCapacityProbeRetriesAfterRelease(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	b := &moduleapi.FlushBarrier{}
	m.runtime.FlushBarrier = b
	b.BlockAfter("v1", 1, 100)
	observeDelete(t, m, 110)
	require.Len(t, *tasks, 1)
	require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), nodescheduler.ErrDelay)
	require.Zero(t, m.capacityProbeThrough)
	require.Empty(t, *batches)
	b.Release("v1", 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.EqualValues(t, 110, m.MaterializedTimeTick())
}

func TestPressureOnlyPromotesAdmittedWork(t *testing.T) {
	promoted := map[*moduleapi.DataTaskPriority]bool{}
	defer mockey.Mock((*moduleapi.DataTaskPriority).Promote).To(func(p *moduleapi.DataTaskPriority) { promoted[p] = true }).Build().UnPatch()
	m, tasks, _ := testMaterializer(t, 0)
	m.materializeMaxBytes = 4096
	observeDelete(t, m, 100)
	m.PromoteThrough(100)
	require.Empty(t, *tasks)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	trackFlush(t, m, tracker, 110)
	first := (*tasks)[0].(*materializeTask)
	require.Empty(t, promoted)
	trackFlush(t, m, tracker, 120)
	m.PromoteThrough(120)
	require.True(t, promoted[&first.priority])
	require.NoError(t, first.Execute(t.Context()))
	second := (*tasks)[1].(*materializeTask)
	require.True(t, promoted[&second.priority])
	require.NoError(t, second.Execute(t.Context()))
	trackFlush(t, m, tracker, 130)
	later := (*tasks)[2].(*materializeTask)
	require.False(t, promoted[&later.priority])
	require.NoError(t, later.Execute(t.Context()))
}

func TestExplicitFlushSeparatesQueuedDeletesWithoutFence(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxBytes, m.materializeMaxRows = 4096, 100
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	m.SetMaterializeUpperBound(0)
	observeDelete(t, m, 90)
	trackFlush(t, m, tracker, 100)
	observeDelete(t, m, 110)
	trackFlush(t, m, tracker, 120)
	m.SetMaterializeUpperBound(math.MaxUint64)
	for i, tt := range []uint64{100, 120} {
		require.NoError(t, (*tasks)[i].Execute(t.Context()))
		require.Equal(t, tt, tracker.CompletedPoint().TimeTick)
		require.Len(t, (*batches)[i].Entries, 1)
		require.Equal(t, tt-10, (*batches)[i].Entries[0].GetTimeTick())
	}
}

func TestBarrierClampsAdmittedBacklogAndResumesGoal(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxBytes, m.materializeMaxRows = 4096, 100
	m.runtime.FlushBarrier = &moduleapi.FlushBarrier{}
	m.runtime.FlushBarrier.BlockPChannelAfter(1, 100)
	observeDelete(t, m, 90)
	observeDelete(t, m, 110)
	m.RequestBacklogThrough(110)
	require.False(t, m.SyncMaterializeUpperBound(0, 0))
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.EqualValues(t, 100, m.MaterializedTimeTick())
	require.EqualValues(t, 110, m.activeGoal)
	require.Len(t, (*batches)[0].Entries, 1)
	require.Len(t, *tasks, 2)
	require.ErrorIs(t, (*tasks)[1].Execute(t.Context()), nodescheduler.ErrDelay)
	m.runtime.FlushBarrier.ReleasePChannel(1)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.EqualValues(t, 110, m.MaterializedTimeTick())
	require.Zero(t, m.activeGoal)
}

func TestBacklogContinuationHonorsLateSyncUpCut(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxRows, m.materializeMaxBytes = 2, 4096
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	for _, tt := range []uint64{70, 80, 90} {
		observeDelete(t, m, tt)
	}
	// Model a backlog goal already admitted through 110 before the explicit
	// request reaches the consumer. The first read stops at its two-row cap.
	m.requestedThrough = 110
	m.RequestBacklogThrough(110)
	require.Len(t, *tasks, 1)
	m.onMaterialized = func(through uint64) {
		if through != 80 {
			return
		}
		raw := message.NewCreateSnapshotMessageBuilderV2().WithVChannel("v1").
			WithHeader(&message.CreateSnapshotMessageHeader{}).WithBody(&message.CreateSnapshotMessageBody{}).
			MustBuildMutable().WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(99)).
			IntoImmutableMessage(walimplstest.NewTestMessageID(100))
		require.False(t, message.IsAckBarrier(raw))
		owner := tracker.Track(raw)
		defer owner.Release()
		handle := owner.Clone()
		defer handle.Release()
		m.reader.(*walsummary.Manager).ObserveMessage(t.Context(), raw)
		m.RequestFlush(handle)
		m.ObserveMessage(raw)
		observeDelete(t, m, 110)
	}
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.EqualValues(t, 80, m.MaterializedTimeTick())
	require.Equal(t, 1, tracker.Pending())
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.EqualValues(t, 100, m.MaterializedTimeTick())
	require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
	require.EqualValues(t, 110, m.activeGoal)
	require.Len(t, *batches, 2)
	require.Len(t, (*batches)[1].Entries, 1)
	require.EqualValues(t, 90, (*batches)[1].Entries[0].GetTimeTick())
	require.Len(t, *tasks, 3)
	require.NoError(t, (*tasks)[2].Execute(t.Context()))
	require.Len(t, *batches, 3)
	require.Len(t, (*batches)[2].Entries, 1)
	require.EqualValues(t, 110, (*batches)[2].Entries[0].GetTimeTick())
	require.EqualValues(t, 110, m.MaterializedTimeTick())
	require.Zero(t, m.activeGoal)
	require.False(t, m.HasPendingMaterializeTask())
}
