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
	"context"
	"fmt"
	"io"
	"math"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func testMaterializer(t *testing.T, initial uint64, writeErrors ...*error) (*L0Materializer, *[]nodescheduler.Task, *[]MaterializeRequest) {
	t.Helper()
	scheduler := nodescheduler.New(1)
	t.Cleanup(scheduler.Close)
	tasks := []nodescheduler.Task{}
	patch := mockey.Mock(mockey.GetMethod(scheduler, "Submit")).To(func(task nodescheduler.Task, _ ...nodescheduler.Option) nodescheduler.TaskHandle {
		tasks = append(tasks, task)
		return nil
	}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	batches := []MaterializeRequest{}
	writer := &SyncMaterializer{}
	patchWriter := mockey.Mock((*SyncMaterializer).Materialize).To(func(_ *SyncMaterializer, _ context.Context, req MaterializeRequest) error {
		batches = append(batches, req)
		if len(writeErrors) > 0 {
			return *writeErrors[0]
		}
		return nil
	}).Build()
	t.Cleanup(func() { patchWriter.UnPatch() })
	m := New(Config{
		VChannel: "v1", MaterializedTimeTick: initial,
		Reader: walsummary.NewManager(walsummary.ManagerConfig{}), Materializer: writer,
		Runtime: moduleapi.Runtime{Scheduler: scheduler}, MaterializeMaxBytes: 1,
	})
	return m, &tasks, &batches
}

func deleteMessage(vc string, timetick uint64) message.ImmutableMessage {
	mutableMsg := message.NewDeleteMessageBuilderV1().
		WithVChannel(vc).
		WithHeader(&message.DeleteMessageHeader{
			CollectionId: 1,
			Rows:         1,
		}).
		WithBody(&msgpb.DeleteRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete},
			CollectionID: 1,
			PartitionID:  10,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{int64(timetick)}}}},
			Timestamps:   []uint64{timetick},
		}).
		MustBuildMutable()
	return mutableMsg.WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
}

func observeDelete(t *testing.T, log *L0Materializer, timetick uint64) {
	t.Helper()
	msg := deleteMessage(log.vchannel, timetick)
	owner := message.NewOwnedImmutableMessage(msg, nil)
	log.reader.(*walsummary.Manager).ObserveMessage(context.Background(), msg)
	log.ObserveMessage(msg)
	owner.Release()
}

func observeBarrier(t *testing.T, log *L0Materializer, timetick uint64) {
	t.Helper()
	mutableMsg := message.NewManualFlushMessageBuilderV2().
		WithVChannel(log.vchannel).
		WithHeader(&message.ManualFlushMessageHeader{}).
		WithBody(&message.ManualFlushMessageBody{}).
		MustBuildMutable()
	msg := mutableMsg.WithTimeTick(timetick).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(timetick))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(timetick + 1)))
	owner := message.NewOwnedImmutableMessage(msg, nil)
	log.reader.(*walsummary.Manager).ObserveMessage(context.Background(), msg)
	log.ObserveMessage(msg)
	owner.Release()
}

func TestWindowReadsSharedHotTailAndCaps(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxRows = 1
	observeDelete(t, m, 100)
	observeDelete(t, m, 200)
	observeBarrier(t, m, 300)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(100), m.MaterializedTimeTick())
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(300), m.MaterializedTimeTick())
	require.Len(t, *batches, 2)
	require.Len(t, (*batches)[1].Entries, 1)
	require.False(t, m.HasPendingMaterializeTask())
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Len(t, *batches, 2, "completed task cannot duplicate output")
}

func TestL1BoundAndCompletionWakeup(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	m.materializeMaxRows = 10
	m.materializeMaxBytes = 1 << 20
	m.SetMaterializeUpperBound(150)
	observeDelete(t, m, 100)
	observeBarrier(t, m, 200)
	requestFlush(t, m, 200)
	require.Empty(t, *tasks, "explicit completion must wait for all earlier L1 commits")
	m.SetMaterializeUpperBound(199)
	require.Empty(t, *tasks)
	require.True(t, m.SetMaterializeUpperBound(300))
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(200), m.MaterializedTimeTick())
	require.False(t, m.HasPendingMaterializeTask())
}

func recoveryBarrier(tt uint64) message.ImmutableMessage {
	return message.NewRecoveryBarrierMessageBuilderV2().WithVChannel("").
		WithHeader(&message.RecoveryBarrierMessageHeader{}).WithBody(&message.RecoveryBarrierMessageBody{}).MustBuildMutable().
		WithTimeTick(tt).WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt - 1))).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func recoveredMaterializer(t *testing.T) (*L0Materializer, *[]nodescheduler.Task, *[]MaterializeRequest) {
	t.Helper()
	m, tasks, batches := testMaterializer(t, 50)
	// Summary can contain Delete@100 before checkpoint@200. Recovery restores
	// M only: replaying a RecoveryBarrier must discover that older Delete.
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	summary := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1", Term: 1, Store: walsummary.NewStore(cm, "p1", 1), Runtime: m.runtime})
	source := New(Config{VChannel: "v1", Reader: summary})
	observeDelete(t, source, 100)
	require.Empty(t, *tasks)
	summary.RequestFlushThrough(100)
	for i := 0; i < len(*tasks); i++ {
		require.NoError(t, (*tasks)[i].Execute(context.Background()))
	}
	require.Len(t, summary.Manifest().GetChunks(), 1)
	restored := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1", Term: 2, Store: walsummary.NewStore(cm, "p1", 2)})
	require.NoError(t, restored.Restore(context.Background()))
	m.reader = restored
	*tasks = nil
	require.Equal(t, uint64(50), m.requestedThrough)
	return m, tasks, batches
}

func TestRecoveryRequestsBacklogOnlyAfterBarrier(t *testing.T) {
	m, tasks, batches := recoveredMaterializer(t)
	m.materializeMaxRows = 10
	m.materializeMaxBytes = 1 << 20
	msg := recoveryBarrier(250)
	m.reader.(*walsummary.Manager).ObserveMessage(context.Background(), msg)
	m.ObserveMessage(msg)
	require.Empty(t, *tasks, "recovery barrier alone does not force a small batch")
	m.RequestBacklogThrough(250)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(250), m.MaterializedTimeTick())
	require.Len(t, *batches, 1)
	require.Equal(t, uint64(100), (*batches)[0].Entries[0].GetTimeTick())
}

func TestReaderFailureAndIncompleteCoverageCannotCommit(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	observeDelete(t, m, 100)
	read := mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{}, context.DeadlineExceeded).Build()
	require.Error(t, (*tasks)[0].Execute(context.Background()))
	require.Zero(t, m.MaterializedTimeTick())
	require.Len(t, *tasks, 1)
	read.Return(walsummary.TransformBatch{}, nil)
	require.ErrorIs(t, (*tasks)[0].Execute(context.Background()), nodescheduler.ErrDelay)
	require.Empty(t, *batches)
	read.UnPatch()
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(100), m.MaterializedTimeTick())
}

func TestOutputFailureRetriesWithoutAdvancing(t *testing.T) {
	outputError := context.DeadlineExceeded
	m, tasks, _ := testMaterializer(t, 0, &outputError)
	observeDelete(t, m, 100)
	require.Error(t, (*tasks)[0].Execute(context.Background()))
	require.Zero(t, m.MaterializedTimeTick())
	require.Len(t, *tasks, 1)
	outputError = nil
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(100), m.MaterializedTimeTick())
}

func TestMissingWiringAndRetractedBound(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	observeDelete(t, m, 100)
	reader := m.reader
	m.reader = nil
	require.Error(t, (*tasks)[0].Execute(context.Background()))
	m.reader = reader
	m.materializer = nil
	require.Error(t, (*tasks)[0].Execute(context.Background()))
	m.SetMaterializeUpperBound(0)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.False(t, m.HasPendingMaterializeTask())
	require.Zero(t, m.MaterializedTimeTick())
}

func TestObservationClassificationAndEmptyWindows(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 100)
	observeBarrier(t, m, 50)
	require.Empty(t, *tasks)
	insert := message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(&message.InsertMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.InsertRequest{CollectionID: 1}).MustBuildMutable().WithTimeTick(150).IntoImmutableMessage(walimplstest.NewTestMessageID(150))
	m.ObserveMessage(insert)
	require.Empty(t, *tasks)
	foreign := message.NewManualFlushMessageBuilderV2().WithVChannel("v2").WithHeader(&message.ManualFlushMessageHeader{}).
		WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(200).IntoImmutableMessage(walimplstest.NewTestMessageID(200))
	m.ObserveMessage(foreign)
	require.Empty(t, *tasks)
	observeBarrier(t, m, 300)
	require.Empty(t, *tasks)
	requestFlush(t, m, 300)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(300), m.MaterializedTimeTick())
	require.Empty(t, *batches)
	require.False(t, m.SetMaterializeUpperBound(math.MaxUint64))
}

func TestConcurrentObservationDuringTaskCompletion(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	m.SetMaterializeUpperBound(100)
	observeDelete(t, m, 100)
	entered, release := make(chan struct{}), make(chan struct{})
	m.onMaterialized = func(tt uint64) {
		if tt == 100 {
			close(entered)
			<-release
		}
	}
	done := make(chan error, 1)
	go func() { done <- (*tasks)[0].Execute(context.Background()) }()
	<-entered
	observeDelete(t, m, 200)
	m.SetMaterializeUpperBound(200)
	close(release)
	require.NoError(t, <-done)
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(200), m.MaterializedTimeTick())
	require.False(t, m.HasPendingMaterializeTask())
}

func TestCapacityLeavesSmallTailAndIgnoresBarriers(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxRows = 2
	m.materializeMaxBytes = 34
	observeDelete(t, m, 200)
	observeBarrier(t, m, 250)
	require.Empty(t, *tasks)
	observeDelete(t, m, 300)
	require.Len(t, *tasks, 1)
	// Arrivals during a capacity task cannot make it drain a small remainder.
	observeDelete(t, m, 400)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(300), m.MaterializedTimeTick())
	require.Len(t, *batches, 1)
	require.Len(t, *tasks, 1, "the pending tail is exact")
	require.False(t, m.HasPendingMaterializeTask())
	require.Equal(t, uint64(400), m.capacityCheckedSafe)
	stats := mockey.Mock((*walsummary.Manager).TransformStats).Build()
	defer stats.UnPatch()
	observeBarrier(t, m, 450)
	m.SetMaterializeUpperBound(500)
	require.Zero(t, stats.Times(), "barriers do not rescan a closed prefix")
	require.Len(t, *tasks, 1, "barriers do not cause a probe")
	observeDelete(t, m, 500)
	require.Equal(t, 1, stats.Times())
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(500), m.MaterializedTimeTick())
}

func TestCapacityUsesSafeDeleteBytes(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	m.materializeMaxRows = 100
	m.materializeMaxBytes = 1
	m.SetMaterializeUpperBound(99)
	observeDelete(t, m, 100)
	observeBarrier(t, m, 200)
	require.Empty(t, *tasks, "Delete beyond L does not count toward capacity")
	require.True(t, m.SetMaterializeUpperBound(100))
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(100), m.MaterializedTimeTick())
	m.SetMaterializeUpperBound(math.MaxUint64)
	require.Len(t, *tasks, 1, "empty interval does not meet byte capacity")
}

func TestForcedGoalDoesNotChaseNewSmallTail(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		t.Run(map[bool]string{false: "backlog", true: "explicit"}[explicit], func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 0)
			m.materializeMaxRows = 2
			m.materializeMaxBytes = 34
			m.SetMaterializeUpperBound(0)
			for _, tt := range []uint64{200, 300, 400} {
				observeDelete(t, m, tt)
			}
			if explicit {
				requestFlush(t, m, 400)
			} else {
				m.RequestBacklogThrough(400)
			}
			require.Empty(t, *tasks)
			m.SetMaterializeUpperBound(math.MaxUint64)
			require.Len(t, *tasks, 1)
			observeDelete(t, m, 500)
			require.NoError(t, (*tasks)[0].Execute(context.Background()))
			require.Equal(t, uint64(300), m.MaterializedTimeTick())
			require.Len(t, *tasks, 2)
			require.NoError(t, (*tasks)[1].Execute(context.Background()))
			require.Equal(t, uint64(400), m.MaterializedTimeTick())
			require.Len(t, *batches, 2)
			require.Len(t, (*batches)[1].Entries, 1, "forced goal includes a small tail")
			require.Len(t, *tasks, 2, "no pending tail probe")
			require.Len(t, *batches, 2, "new small arrivals do not extend the captured goal")
			require.False(t, m.HasPendingMaterializeTask())
		})
	}
}

func flushMessage(tt uint64) message.ImmutableMessage {
	return message.NewManualFlushMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().
		WithTimeTick(tt).WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt - 1))).IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func requestFlush(t *testing.T, m *L0Materializer, tt uint64) {
	t.Helper()
	owner := message.NewOwnedImmutableMessage(flushMessage(tt), nil)
	handle := owner.Clone()
	m.RequestFlush(handle)
	handle.Release()
	owner.Release()
}

func trackFlush(t *testing.T, m *L0Materializer, tracker *messageack.Tracker, tt uint64) {
	t.Helper()
	raw := flushMessage(tt)
	owner := tracker.Track(raw)
	retained := owner.Clone()
	m.reader.(*walsummary.Manager).ObserveMessage(context.Background(), raw)
	m.RequestFlush(retained)
	m.ObserveMessage(raw)
	retained.Release()
	owner.Release()
}

func TestFlushHandlesReleaseOnlyCoveredPrefixAfterDirtyCallback(t *testing.T) {
	outputErr := context.DeadlineExceeded
	m, tasks, _ := testMaterializer(t, 0, &outputErr)
	m.materializeMaxRows = 2
	m.materializeMaxBytes = 34
	m.SetMaterializeUpperBound(0)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	observeDelete(t, m, 100)
	trackFlush(t, m, tracker, 120)
	observeDelete(t, m, 150)
	observeDelete(t, m, 200)
	trackFlush(t, m, tracker, 250)
	m.SetMaterializeUpperBound(math.MaxUint64)
	require.Len(t, *tasks, 1)
	require.Error(t, (*tasks)[0].Execute(context.Background()))
	require.Zero(t, tracker.CompletedPoint().TimeTick, "failed output cannot release Flush")
	require.Len(t, m.pendingFlushes, 2)
	m.onMaterialized = func(tt uint64) {
		require.Less(t, tracker.CompletedPoint().TimeTick, tt, "install dirty metadata before releasing handles")
	}
	outputErr = nil
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(120), tracker.CompletedPoint().TimeTick)
	require.Len(t, m.pendingFlushes, 1, "only covered requests release after a partial batch")
	require.Len(t, *tasks, 2)
	outputErr = context.Canceled
	require.Error(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(120), tracker.CompletedPoint().TimeTick, "cancellation leaves unfinished work replayable")
	outputErr = nil
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(250), tracker.CompletedPoint().TimeTick)
	require.Empty(t, m.pendingFlushes)
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
}

func TestFlushWaitsForMetadataCallback(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	m.materializeMaxRows = 10
	m.materializeMaxBytes = 1 << 20
	observeDelete(t, m, 100)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	trackFlush(t, m, tracker, 200)
	entered, release := make(chan struct{}), make(chan struct{})
	m.onMaterialized = func(tt uint64) {
		if tt == 200 {
			close(entered)
			<-release
		}
	}
	done := make(chan error, 1)
	go func() { done <- (*tasks)[0].Execute(context.Background()) }()
	<-entered
	// Output is complete, but metadata is still being installed. Later Flush
	// arrival must neither release this request early nor extend its active goal.
	trackFlush(t, m, tracker, 250)
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	close(release)
	require.NoError(t, <-done)
	require.Equal(t, uint64(200), tracker.CompletedPoint().TimeTick)
	require.Len(t, m.pendingFlushes, 1)
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(250), tracker.CompletedPoint().TimeTick)
	require.Empty(t, m.pendingFlushes)
}

func TestFlushReplayAfterPersistedMNeedsNoNewOutput(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 200)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	trackFlush(t, m, tracker, 200)
	require.Equal(t, uint64(200), tracker.CompletedPoint().TimeTick)
	require.Empty(t, m.pendingFlushes)
	require.Empty(t, *tasks)
	require.Empty(t, *batches)
}

func TestFastForwardCannotCompleteUnmaterializedFlush(t *testing.T) {
	for _, capacity := range []bool{false, true} {
		t.Run(map[bool]string{false: "flush", true: "capacity-probe"}[capacity], func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 0)
			if !capacity {
				m.materializeMaxBytes = 1 << 20
			}
			observeDelete(t, m, 100)
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			trackFlush(t, m, tracker, 200)
			if capacity {
				stats := mockey.Mock((*walsummary.Manager).TransformStats).Return(walsummary.TransformStats{UpperBytes: 100, LastTimeTick: 100}).Build()
				defer stats.UnPatch()
			}
			read := mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{
				FastForwardTimeTick: 100, CoveredThrough: 200, ReadableThrough: 200,
			}, nil).Build()
			defer read.UnPatch()
			require.ErrorContains(t, (*tasks)[0].Execute(context.Background()), "precedes summary fast-forward")
			require.Zero(t, m.MaterializedTimeTick())
			require.Zero(t, tracker.CompletedPoint().TimeTick)
			require.Empty(t, m.pendingFlushes)
			require.False(t, m.HasPendingMaterializeTask())
			require.Empty(t, *batches)
		})
	}
}

func TestFlushCompletesReadyPrefixBeforeLaterBlockedRequests(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxBytes = 1 << 20
	m.SetMaterializeUpperBound(99)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	for _, tt := range []uint64{100, 120, 200} {
		trackFlush(t, m, tracker, tt)
	}
	require.Empty(t, *tasks)
	require.True(t, m.SetMaterializeUpperBound(150))
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, uint64(120), m.MaterializedTimeTick())
	require.Equal(t, uint64(120), tracker.CompletedPoint().TimeTick)
	require.Len(t, m.pendingFlushes, 1)
	require.Len(t, *tasks, 1, "blocked later request does not poll")
	require.True(t, m.SetMaterializeUpperBound(200))
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(context.Background()))
	require.Equal(t, uint64(200), tracker.CompletedPoint().TimeTick)
	require.Empty(t, m.pendingFlushes)
	require.Empty(t, *batches, "empty coverage completes without physical L0 output")
}

// TaskHandle.Wait reports completion only. Preserve Execute's result while
// letting the real scheduler decide whether to retry the task.
type observedMaterializeTask struct {
	*materializeTask
	attempts int
	err      error
}

func (t *observedMaterializeTask) Execute(ctx context.Context) error {
	t.attempts++
	t.err = t.materializeTask.Execute(ctx)
	return t.err
}

func TestTerminalMaterializationStopsScheduler(t *testing.T) {
	for _, tc := range []struct {
		name    string
		batch   walsummary.TransformBatch
		readErr error
		want    error
		probe   bool
	}{
		{name: "retired history", batch: walsummary.TransformBatch{FastForwardTimeTick: 50, CoveredThrough: 100}, want: merr.ErrDataIntegrity},
		{name: "corrupt chunk", readErr: merr.Wrap(walsummary.ErrStoreCorrupted, "read chunk"), want: walsummary.ErrStoreCorrupted},
		{name: "missing chunk", readErr: merr.Wrap(merr.ErrIoKeyNotFound, "read chunk"), want: merr.ErrIoKeyNotFound},
		{name: "missing chunk during probe", readErr: merr.ErrIoKeyNotFound, want: merr.ErrIoKeyNotFound, probe: true},
		{name: "truncated chunk", readErr: io.ErrUnexpectedEOF, want: io.ErrUnexpectedEOF},
		{name: "truncated chunk during probe", readErr: io.ErrUnexpectedEOF, want: io.ErrUnexpectedEOF, probe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := mockey.Mock((*walsummary.Manager).ReadTransform).Return(tc.batch, tc.readErr).Build()
			defer read.UnPatch()
			scheduler := nodescheduler.New(1)
			defer scheduler.Close()
			tracker := messageack.NewTracker(utility.WALCheckpoint{TimeTick: 10}, nil, nil)
			first := tracker.Track(flushMessage(100))
			second := tracker.Track(flushMessage(120))
			var reported []error
			var poisonedBeforeReport bool
			m := New(Config{
				VChannel: "v1", Reader: walsummary.NewManager(walsummary.ManagerConfig{}),
				Runtime: moduleapi.Runtime{Scheduler: scheduler},
				OnFatal: func(err error) {
					poisonedBeforeReport = first.IsPoisoned() && second.IsPoisoned()
					reported = append(reported, err)
				},
			})
			for _, owner := range []message.OwnedImmutableMessage{first, second} {
				handle := owner.Clone()
				m.RequestFlush(handle)
				handle.Release()
			}
			// Releasing the last clone invokes this callback synchronously.
			var releasedOutsideLocks bool
			first.RegisterExclusiveCallback(func() {
				if m.mu.TryLock() {
					m.mu.Unlock()
					if m.materializeMu.TryLock() {
						m.materializeMu.Unlock()
						releasedOutsideLocks = true
					}
				}
			})
			if tc.probe {
				// Probe an uncertain prefix while both Flush requests wait on L1.
				m.SetMaterializeUpperBound(90)
				defer mockey.Mock((*walsummary.Manager).TransformStats).Return(walsummary.TransformStats{
					UpperBytes: m.materializeMaxBytes, LastTimeTick: 80,
				}).Build().UnPatch()
			}
			m.mu.Lock()
			m.requestedThrough = 120
			task := m.scheduleLocked()
			m.mu.Unlock()
			require.NotNil(t, task)
			require.Equal(t, tc.probe, task.capacity)
			observed := &observedMaterializeTask{materializeTask: task}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			handle := scheduler.Submit(observed)
			waitErr := handle.Wait(ctx)
			require.NoErrorf(t, waitErr, "ReadTransform calls: %d", read.Times())
			require.Equal(t, 1, observed.attempts)
			require.Equal(t, 1, read.Times())
			require.ErrorIs(t, observed.err, tc.want)
			require.True(t, errors.Is(observed.err, tc.want))
			require.ErrorIs(t, m.terminalErr, tc.want)
			require.False(t, errors.Is(observed.err, nodescheduler.ErrDelay))
			require.True(t, task.done.Load())
			require.True(t, releasedOutsideLocks)
			require.True(t, poisonedBeforeReport)
			require.Len(t, reported, 1)
			require.ErrorIs(t, reported[0], tc.want)
			require.True(t, first.IsPoisoned())
			require.True(t, second.IsPoisoned())
			first.Release()
			second.Release()
			require.EqualValues(t, 10, tracker.CompletedPoint().TimeTick)
			require.Empty(t, m.pendingFlushes)
			require.False(t, m.HasPendingMaterializeTask())
			require.Zero(t, m.MaterializedTimeTick())

			later := tracker.Track(flushMessage(150))
			dispatch := later.Clone()
			m.RequestFlush(dispatch)
			require.True(t, dispatch.IsPoisoned())
			dispatch.Release()
			m.ObserveMessage(later.Message())
			later.Release()
			m.RequestBacklogThrough(150)
			require.Empty(t, m.pendingFlushes)
			require.False(t, m.HasPendingMaterializeTask())
			require.NoError(t, task.Execute(ctx))
			require.Len(t, reported, 1)
			require.Equal(t, 1, read.Times())
			require.EqualValues(t, 10, tracker.CompletedPoint().TimeTick)
		})
	}
}

func TestCanceledMaterializationPreservesFlush(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.onFatal = func(err error) { t.Fatalf("unexpected fatal error on cancellation: %v", err) }
	m.materializeMaxBytes = 4096
	observeDelete(t, m, 100)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	owner := tracker.Track(flushMessage(120))
	dispatch := owner.Clone()
	m.reader.(*walsummary.Manager).ObserveMessage(t.Context(), owner.Message())
	m.RequestFlush(dispatch)
	m.ObserveMessage(owner.Message())
	dispatch.Release()
	require.Len(t, *tasks, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	func() {
		defer mockey.Mock((*walsummary.Manager).ReadTransform).To(func(context.Context, string, uint64, uint64, walsummary.ReadLimits) (walsummary.TransformBatch, error) {
			cancel()
			return walsummary.TransformBatch{}, walsummary.ErrStoreCorrupted
		}).Build().UnPatch()
		err := (*tasks)[0].Execute(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, errors.Is(err, nodescheduler.ErrDelay))
	}()
	require.False(t, owner.IsPoisoned())
	require.NoError(t, m.terminalErr)
	owner.Release()
	require.Len(t, m.pendingFlushes, 1)
	require.True(t, m.HasPendingMaterializeTask())
	require.Empty(t, *batches)
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Len(t, *batches, 1)
	require.EqualValues(t, 120, tracker.CompletedPoint().TimeTick)
	require.False(t, m.HasPendingMaterializeTask())
}

func TestTerminalMaterializationWithoutFlush(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		backlog bool
	}{
		{"capacity", merr.ErrDataIntegrity, false},
		{"backlog", walsummary.ErrStoreCorrupted, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, tasks, _ := testMaterializer(t, 0)
			if tc.backlog {
				m.materializeMaxBytes = 4096
			}
			var calls int
			m.onFatal = func(err error) {
				calls++
				require.ErrorIs(t, err, tc.err)
				require.True(t, m.materializeMu.TryLock())
				m.materializeMu.Unlock()
				require.True(t, m.mu.TryLock())
				m.mu.Unlock()
				require.Zero(t, m.MaterializedTimeTick())
				require.False(t, m.HasPendingMaterializeTask())
				owner := message.NewOwnedImmutableMessage(flushMessage(120), nil)
				defer owner.Release()
				handle := owner.Clone()
				defer handle.Release()
				m.RequestFlush(handle)
				require.True(t, handle.IsPoisoned())
			}
			observeDelete(t, m, 100)
			if tc.backlog {
				require.Empty(t, *tasks)
				m.RequestBacklogThrough(100)
			}
			require.Len(t, *tasks, 1)
			require.Empty(t, m.pendingFlushes)
			defer mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{}, tc.err).Build().UnPatch()
			err := (*tasks)[0].Execute(t.Context())
			require.ErrorIs(t, err, tc.err)
			require.False(t, errors.Is(err, nodescheduler.ErrDelay))
			require.Equal(t, 1, calls)
			observeDelete(t, m, 130)
			m.RequestBacklogThrough(130)
			require.Len(t, *tasks, 1)
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.Equal(t, 1, calls)
			_, first := m.markTerminal(merr.ErrIoKeyNotFound)
			require.False(t, first)
			require.ErrorIs(t, m.terminalErr, tc.err)
		})
	}
}

func TestOutputUnexpectedEOFRetries(t *testing.T) {
	outputErr := io.ErrUnexpectedEOF
	m, tasks, batches := testMaterializer(t, 0, &outputErr)
	m.onFatal = func(err error) { t.Fatalf("unexpected fatal write error: %v", err) }
	m.materializeMaxBytes = 4096
	observeDelete(t, m, 100)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	trackFlush(t, m, tracker, 120)
	require.Len(t, *tasks, 1)
	err := (*tasks)[0].Execute(t.Context())
	require.True(t, errors.Is(err, nodescheduler.ErrDelay))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, m.terminalErr)
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	outputErr = nil
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Len(t, *batches, 2)
	require.EqualValues(t, 120, tracker.CompletedPoint().TimeTick)
}

func TestCapacitySkipsUnchangedSafePrefix(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	stats := mockey.Mock((*walsummary.Manager).TransformStats).Build()
	defer stats.UnPatch()
	m.SetMaterializeUpperBound(80)
	observeBarrier(t, m, 100)
	require.Equal(t, 2, stats.Times())
	for tt := uint64(110); tt <= 200; tt += 10 {
		observeDelete(t, m, tt)
		observeBarrier(t, m, tt+1)
	}
	require.Equal(t, 2, stats.Times())
	require.Empty(t, *tasks)
	require.True(t, m.SetMaterializeUpperBound(200))
	require.Equal(t, 3, stats.Times())
	require.Len(t, *tasks, 1)
}

func TestCapacitySkipsBarrierOnlyAdvances(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	stats := mockey.Mock((*walsummary.Manager).TransformStats).Build()
	defer stats.UnPatch()
	observeBarrier(t, m, 50)
	require.Equal(t, 2, stats.Times())
	m.SetMaterializeUpperBound(100)
	observeBarrier(t, m, 150)
	m.SetMaterializeUpperBound(125)
	m.SetMaterializeUpperBound(math.MaxUint64)
	observeBarrier(t, m, 200)
	require.Equal(t, 2, stats.Times())
	require.Equal(t, uint64(200), m.capacityCheckedSafe)
	require.Empty(t, *tasks)
	observeDelete(t, m, 210)
	require.Equal(t, 3, stats.Times())
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Equal(t, uint64(210), m.capacityCheckedSafe)
}

func TestCapacityFindsRecoveredDeleteBeyondBound(t *testing.T) {
	m, tasks, batches := recoveredMaterializer(t)
	stats := mockey.Mock((*walsummary.Manager).TransformStats).Build()
	defer stats.UnPatch()
	m.SetMaterializeUpperBound(80)
	msg := recoveryBarrier(250)
	m.reader.(*walsummary.Manager).ObserveMessage(t.Context(), msg)
	m.ObserveMessage(msg)
	require.Equal(t, 2, stats.Times())
	require.Equal(t, uint64(100), m.lastMutationTimeTick)
	observeBarrier(t, m, 300)
	require.Equal(t, 2, stats.Times())
	require.Empty(t, *tasks)
	require.True(t, m.SetMaterializeUpperBound(250))
	require.Equal(t, 3, stats.Times())
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Len(t, *batches, 1)
	require.Equal(t, uint64(100), (*batches)[0].Entries[0].GetTimeTick())
}

func TestCapacityTailAtMaxTimeTick(t *testing.T) {
	m, tasks, _ := testMaterializer(t, 0)
	msg := recoveryBarrier(math.MaxUint64)
	m.reader.(*walsummary.Manager).ObserveMessage(t.Context(), msg)
	m.ObserveMessage(msg)
	require.True(t, m.summaryTailChecked)
	require.Equal(t, uint64(math.MaxUint64), m.capacityCheckedSafe)
	require.Zero(t, m.lastMutationTimeTick)
	require.Empty(t, *tasks)
}

func BenchmarkL0MaterializerObserveMessage(b *testing.B) {
	const width, chunks = 64, 128
	scheduler := nodescheduler.New(1)
	b.Cleanup(scheduler.Close)
	runtime := moduleapi.Runtime{Scheduler: scheduler}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(b.TempDir()))
	summary := walsummary.NewManager(walsummary.ManagerConfig{
		PChannel: "p1", Term: 1, Store: walsummary.NewStore(cm, "p1", 1), Runtime: runtime,
	})
	// Replay immutable messages against already readable Summary history.
	// Exclude message construction, upload and scheduler setup from the timer.
	var deletes, barriers []message.ImmutableMessage
	for range chunks {
		for i := range width {
			msg := deleteMessage(fmt.Sprintf("v%d", i), uint64(len(deletes)+1))
			summary.ObserveMessage(b.Context(), msg)
			deletes = append(deletes, msg)
		}
		summary.RequestFlushThrough(uint64(len(deletes)))
		barriers = append(barriers, recoveryBarrier(uint64(width*chunks+len(barriers)+1)))
	}
	require.Eventually(b, func() bool { return !summary.HasPendingWork() }, time.Minute, time.Millisecond)
	require.Len(b, summary.Manifest().GetChunks(), chunks)
	summary.ObserveMessage(b.Context(), barriers[len(barriers)-1])
	for _, tc := range []struct {
		name     string
		messages []message.ImmutableMessage
	}{
		{"barrier_fanout", barriers},
		{"subthreshold_delete", deletes},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var consumers [width]*L0Materializer
			pos := len(tc.messages)
			for b.Loop() {
				if pos == len(tc.messages) {
					b.StopTimer()
					for i := range consumers {
						consumers[i] = New(Config{VChannel: fmt.Sprintf("v%d", i), Reader: summary, Runtime: runtime, MaterializeMaxBytes: math.MaxUint64})
						if tc.name == "barrier_fanout" {
							consumers[i].ObserveMessage(deletes[len(deletes)-width+i])
						}
					}
					pos = 0
					b.StartTimer()
				}
				msg := tc.messages[pos]
				if msg.VChannel() == "" {
					for _, m := range consumers {
						m.ObserveMessage(msg)
					}
				} else {
					consumers[pos%width].ObserveMessage(msg)
				}
				pos++
			}
		})
	}
}

func TestIdleRequiresQuietChannelAndSafeRows(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	p := Policy{MaxRows: 100, MaxIdleTime: 10 * time.Minute, MinRowNumFromIdle: 3}
	m.policy = func() Policy { return p }
	now := time.Now().Truncate(time.Millisecond)
	old := tsoutil.ComposeTSByTime(now.Add(-time.Hour))
	recent := tsoutil.ComposeTSByTime(now)
	m.SetMaterializeUpperBound(old + 3)
	for i := uint64(1); i <= 5; i++ {
		observeDelete(t, m, old+i)
	}
	observeDelete(t, m, recent)
	m.EvaluatePolicy(now.Add(p.MaxIdleTime - time.Millisecond))
	require.Empty(t, *tasks, "a recent delete beyond L still prevents idle")
	now = now.Add(p.MaxIdleTime)
	m.EvaluatePolicy(now)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Len(t, *batches, 1)
	require.Len(t, (*batches)[0].Entries, 3)
	require.Zero(t, m.backlogThrough)
	require.Zero(t, m.activeGoal)
	for _, bound := range []uint64{old + 4, old + 5} {
		m.SetMaterializeUpperBound(bound)
		m.EvaluatePolicy(now)
		require.Len(t, *tasks, 1, "small L1 advances must accumulate")
	}
	m.SetMaterializeUpperBound(recent)
	m.EvaluatePolicy(now)
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.Len(t, *batches, 2)
	require.Len(t, (*batches)[1].Entries, 3)
}

func TestIdleRefreshAndNewArrival(t *testing.T) {
	require.True(t, Policy{}.admits(0, 1, true))
	require.False(t, Policy{}.admits(100, 0, true))
	require.False(t, Policy{}.admits(0, 0, true))
	m, tasks, batches := testMaterializer(t, 0)
	p := Policy{}
	m.policy = func() Policy { return p }
	observeDelete(t, m, 100)
	now := time.Now()
	m.EvaluatePolicy(now)
	require.Empty(t, *tasks)
	p.MaxIdleTime = time.Minute
	m.EvaluatePolicy(now)
	require.Len(t, *tasks, 1)
	observeDelete(t, m, tsoutil.ComposeTSByTime(now))
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Empty(t, *batches, "recheck idle after queuing")
	m.EvaluatePolicy(now.Add(time.Minute))
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.Len(t, *batches, 1)
	require.Zero(t, (*batches)[0].MaxRows)
	require.EqualValues(t, defaultMaterializeMaxBytes, (*batches)[0].MaxBytes)
}

func TestDurablePrefixProbeReusedByCapacityAndIdle(t *testing.T) {
	for _, idle := range []bool{false, true} {
		t.Run(map[bool]string{true: "idle", false: "capacity"}[idle], func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 99)
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
			summary := walsummary.NewManager(walsummary.ManagerConfig{PChannel: "p1", Term: 1, Store: walsummary.NewStore(cm, "p1", 1), Runtime: m.runtime})
			source := New(Config{VChannel: "v1", Reader: summary})
			for tt := uint64(1); tt <= 100; tt++ {
				observeDelete(t, source, tt)
			}
			summary.RequestFlushThrough(100)
			for i := 0; i < len(*tasks); i++ {
				require.NoError(t, (*tasks)[i].Execute(t.Context()))
			}
			require.Len(t, summary.Manifest().Chunks, 1)
			*tasks = nil
			m.reader = summary
			p := Policy{MaxRows: 100, MaxBytes: 1 << 20, MaxIdleTime: time.Minute, MinRowNumFromIdle: 100}
			if idle {
				p.MaxRows = 101
			}
			m.policy = func() Policy { return p }
			var read func(*walsummary.Manager, context.Context, string, uint64, uint64, walsummary.ReadLimits) (walsummary.TransformBatch, error)
			patch := mockey.Mock((*walsummary.Manager).ReadTransform).Origin(&read).To(func(manager *walsummary.Manager, ctx context.Context, vc string, after, through uint64, limits walsummary.ReadLimits) (walsummary.TransformBatch, error) {
				if through == 101 {
					require.EqualValues(t, 100, limits.MaxRows)
					require.Equal(t, p.MaxBytes, limits.MaxBytes)
				}
				return read(manager, ctx, vc, after, through, limits)
			}).Build()
			defer patch.UnPatch()
			observeBarrier(t, m, 101)
			m.EvaluatePolicy(time.Now())
			require.Len(t, *tasks, 1)
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.EqualValues(t, 101, m.probeThrough)
			require.EqualValues(t, 1, m.probeRows)
			require.Positive(t, m.probeBytes)
			m.EvaluatePolicy(time.Now())
			for tt := uint64(102); tt <= 150; tt++ {
				observeDelete(t, m, tt)
				m.EvaluatePolicy(time.Now())
			}
			require.Len(t, *tasks, 1)
			require.Equal(t, 1, patch.Times())
			require.Empty(t, *batches)
			// Lower the other threshold. Both admission paths share the same proof.
			if idle {
				p.MaxRows = 50
			} else {
				p.MinRowNumFromIdle = 50
			}
			m.EvaluatePolicy(time.Now())
			require.Len(t, *tasks, 2)
			require.NoError(t, (*tasks)[1].Execute(t.Context()))
			require.Len(t, *batches, 1)
			require.Len(t, (*batches)[0].Entries, 50)
			require.Equal(t, 2, patch.Times(), "only the actual output rereads the proven prefix")
			require.Zero(t, m.probeThrough)
			require.Zero(t, m.probeBytes)
			require.Zero(t, m.probeRows)
		})
	}
}

func TestCapacityTighteningInvalidatesCheckedPrefix(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	p := Policy{MaxRows: 10, MaxBytes: 1 << 20}
	m.policy = func() Policy { return p }
	observeDelete(t, m, 100)
	observeDelete(t, m, 200)
	require.Empty(t, *tasks)
	require.EqualValues(t, 200, m.capacityCheckedSafe)
	// Tightening MaxRows while safe stays unchanged still triggers via EvaluatePolicy.
	p.MaxRows = 3
	m.EvaluatePolicy(time.Now())
	require.Empty(t, *tasks)
	p.MaxRows = 2
	m.EvaluatePolicy(time.Now())
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Len(t, *batches, 1)
	require.EqualValues(t, 200, m.MaterializedTimeTick())
}

func TestCapacityRefreshWhileQueued(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	policy := Policy{MaxRows: 1}
	m.policy = func() Policy { return policy }
	observeDelete(t, m, 100)
	require.Len(t, *tasks, 1)
	policy.MaxRows = 0
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Empty(t, *batches)
	require.Zero(t, m.probeThrough)
	policy.MaxBytes = 1
	m.EvaluatePolicy(time.Now())
	require.Len(t, *tasks, 2)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.Len(t, *batches, 1)
}

func TestIdleProbeFencedAndRechecked(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.policy = func() Policy { return Policy{MaxRows: 10, MaxIdleTime: time.Minute, MinRowNumFromIdle: 2} }
	barrier := &moduleapi.FlushBarrier{}
	m.runtime.FlushBarrier = barrier
	observeDelete(t, m, 100)
	observeDelete(t, m, 200)
	m.EvaluatePolicy(time.Now())
	require.Len(t, *tasks, 1)
	barrier.BlockAfter("v1", 1, 150)
	require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), nodescheduler.ErrDelay)
	require.Zero(t, m.probeThrough)
	require.Empty(t, *batches)
	barrier.Release("v1", 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.EqualValues(t, 200, m.MaterializedTimeTick())
	require.Len(t, *batches, 1)
}

func TestPartialProbeRequiresCoverageAndCountsWholeEntries(t *testing.T) {
	m, _, _ := testMaterializer(t, 0)
	observeDelete(t, m, 100)
	observeDelete(t, m, 200)
	limits := Policy{MaxBytes: 25}
	ready, _, _, err := m.checkAdmission(t.Context(), 0, 200, walsummary.TransformStats{UpperBytes: 50}, limits, false)
	require.NoError(t, err)
	require.True(t, ready, "next entry cannot fit in the byte budget")
	ready, _, _, err = m.checkAdmission(t.Context(), 0, 300, walsummary.TransformStats{UpperRows: 3}, Policy{MaxRows: 3}, false)
	require.ErrorIs(t, err, nodescheduler.ErrDelay)
	require.False(t, ready)
}

func TestIdleProbeByteBoundedPaging(t *testing.T) {
	t.Run("default_byte_bound_when_capacity_disabled", func(t *testing.T) {
		m, _, _ := testMaterializer(t, 0)
		observeDelete(t, m, 100)
		var seen []walsummary.ReadLimits
		var read func(*walsummary.Manager, context.Context, string, uint64, uint64, walsummary.ReadLimits) (walsummary.TransformBatch, error)
		patch := mockey.Mock((*walsummary.Manager).ReadTransform).Origin(&read).To(func(manager *walsummary.Manager, ctx context.Context, vc string, after, through uint64, limits walsummary.ReadLimits) (walsummary.TransformBatch, error) {
			seen = append(seen, limits)
			return read(manager, ctx, vc, after, through, limits)
		}).Build()
		defer patch.UnPatch()

		ready, size, rows, err := m.checkAdmission(t.Context(), 0, 100, walsummary.TransformStats{UpperRows: 2}, Policy{MinRowNumFromIdle: 2}, true)
		require.NoError(t, err)
		require.False(t, ready)
		require.EqualValues(t, 1, rows)
		require.Positive(t, size)
		require.Equal(t, []walsummary.ReadLimits{{MaxRows: 2, MaxBytes: defaultMaterializeMaxBytes}}, seen)
	})

	t.Run("pages_under_byte_limit_until_admitted_or_covered", func(t *testing.T) {
		m, _, _ := testMaterializer(t, 0)
		observeDelete(t, m, 100)
		observeDelete(t, m, 200)
		observeDelete(t, m, 300)
		var seen []walsummary.ReadLimits
		var read func(*walsummary.Manager, context.Context, string, uint64, uint64, walsummary.ReadLimits) (walsummary.TransformBatch, error)
		patch := mockey.Mock((*walsummary.Manager).ReadTransform).Origin(&read).To(func(manager *walsummary.Manager, ctx context.Context, vc string, after, through uint64, limits walsummary.ReadLimits) (walsummary.TransformBatch, error) {
			seen = append(seen, limits)
			return read(manager, ctx, vc, after, through, limits)
		}).Build()
		defer patch.UnPatch()

		// Each entry fits individually under 25 bytes, so 3 entries require 3 pages.
		ready, size, rows, err := m.checkAdmission(t.Context(), 0, 300, walsummary.TransformStats{UpperRows: 3}, Policy{MaxBytes: 25, MinRowNumFromIdle: 3}, true)
		require.NoError(t, err)
		require.True(t, ready)
		require.EqualValues(t, 3, rows)
		require.Positive(t, size)
		require.Equal(t, []walsummary.ReadLimits{
			{MaxRows: 3, MaxBytes: 25},
			{MaxRows: 2, MaxBytes: 25},
			{MaxRows: 1, MaxBytes: 25},
		}, seen)

		// Below-threshold prefix still accumulates exact counts across all pages.
		seen = nil
		ready, exactSize, exactRows, err := m.checkAdmission(t.Context(), 0, 300, walsummary.TransformStats{UpperRows: 4}, Policy{MaxBytes: 25, MinRowNumFromIdle: 4}, true)
		require.NoError(t, err)
		require.False(t, ready)
		require.EqualValues(t, 3, exactRows)
		require.Equal(t, size, exactSize)
		require.Len(t, seen, 3)

		// Unreadable suffix delays rather than caching an incomplete prefix.
		ready, _, _, err = m.checkAdmission(t.Context(), 0, 400, walsummary.TransformStats{UpperRows: 4}, Policy{MaxBytes: 25, MinRowNumFromIdle: 4}, true)
		require.ErrorIs(t, err, nodescheduler.ErrDelay)
		require.False(t, ready)
	})

	t.Run("propagates_read_and_fast_forward_errors", func(t *testing.T) {
		m, _, _ := testMaterializer(t, 0)
		patchErr := mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{}, io.ErrUnexpectedEOF).Build()
		_, _, _, err := m.checkAdmission(t.Context(), 0, 100, walsummary.TransformStats{UpperRows: 2}, Policy{MinRowNumFromIdle: 2}, true)
		patchErr.UnPatch()
		require.True(t, isTerminalMaterializeError(err))

		patchFF := mockey.Mock((*walsummary.Manager).ReadTransform).Return(walsummary.TransformBatch{FastForwardTimeTick: 50}, nil).Build()
		_, _, _, err = m.checkAdmission(t.Context(), 0, 100, walsummary.TransformStats{UpperRows: 2}, Policy{MinRowNumFromIdle: 2}, true)
		patchFF.UnPatch()
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	})
}
