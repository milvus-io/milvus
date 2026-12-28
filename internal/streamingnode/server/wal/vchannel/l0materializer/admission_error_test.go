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
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestWALMaterializerSchedulesWithAdmissionCharge(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1<<20)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	walObserve(m, tracker, walUpsert(100))
	charge := m.pendingBytes
	require.Positive(t, charge)
	// Scheduling must not re-read an evicted projection or consult decryption.
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).Return((*message.InsertOrUpsertProjection)(nil), merr.ErrIoPermissionDenied).Build()
	m.RequestPersistThrough(100)
	require.Zero(t, patch.Times())
	patch.UnPatch()
	require.Len(t, *tasks, 1)
	require.Zero(t, m.pendingBytes)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
}

func TestWALMaterializerAdmissionErrorDrainsQueuedHandles(t *testing.T) {
	for _, active := range []bool{false, true} {
		name := "queued"
		if active {
			name = "active-and-queued"
		}
		t.Run(name, func(t *testing.T) {
			m, tasks, _ := testWALMaterializer(t, 0, 1<<20)
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			finalized := make(map[uint64]bool)
			var original func(message.ImmutableMessage, func(bool)) message.OwnedImmutableMessage
			ownership := mockey.Mock(message.NewOwnedImmutableMessageWithFinalizer).Origin(&original).To(func(msg message.ImmutableMessage, cb func(bool)) message.OwnedImmutableMessage {
				return original(msg, func(poisoned bool) {
					_, exists := finalized[msg.TimeTick()]
					require.False(t, exists, "each handle must finalize exactly once")
					finalized[msg.TimeTick()] = poisoned
					cb(poisoned)
				})
			}).Build()
			defer ownership.UnPatch()
			if active {
				walObserve(m, tracker, walUpsert(100))
				m.RequestPersistThrough(100)
				require.Len(t, *tasks, 1)
			}
			walObserve(m, tracker, walUpsert(110))
			if active {
				walObserve(m, tracker, walFlush(120))
			}
			owner := tracker.Track(walUpsert(130))
			retained := owner.Clone()
			injected := merr.Wrap(merr.ErrIoPermissionDenied, "projection denied")
			patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(context.Context, message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
				return nil, injected
			}).Build()
			err := m.ObserveMessage(context.Background(), retained)
			patch.UnPatch()
			require.ErrorIs(t, err, injected)
			require.True(t, retained.IsPoisoned(), "caller still owns the dispatch handle")
			retained.Release()
			owner.Release()
			require.Empty(t, m.pending)
			require.Zero(t, m.pendingBytes)
			require.True(t, finalized[110])
			require.True(t, finalized[130])
			m.RequestPersistThrough(130)
			if active {
				require.True(t, finalized[120])
				_, done := finalized[100]
				require.False(t, done, "active task keeps its own earlier batch")
				require.NoError(t, (*tasks)[0].Execute(t.Context()))
				require.False(t, finalized[100])
				require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
				require.Len(t, *tasks, 1, "failed queued work cannot be scheduled")
			} else {
				require.Empty(t, *tasks)
				require.Zero(t, tracker.CompletedPoint().TimeTick)
			}
			later := tracker.Track(walUpsert(140))
			dispatch := later.Clone()
			require.ErrorIs(t, m.ObserveMessage(context.Background(), dispatch), injected)
			dispatch.Release()
			later.Release()
			require.True(t, finalized[140])
			successful := tracker.Track(walFlush(150))
			successful.Release()
			candidate, _ := tracker.CheckpointThrough(150)
			require.Less(t, candidate.TimeTick, uint64(110), "later completion cannot cross poison")
			require.Nil(t, m.task)
		})
	}
}

// Admission runs under the VChannel module lock, while task completion takes
// that lock from OnMaterialized. Failure cleanup must not wait for the task.
func TestWALMaterializerAdmissionErrorWhileCompletionWaits(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1<<20)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	walObserve(m, tracker, walUpsert(100))
	m.RequestPersistThrough(100)
	walObserve(m, tracker, walUpsert(110))
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	m.onMaterialized = func(uint64) { close(entered); <-release }
	completed := make(chan error, 1)
	go func() { completed <- (*tasks)[0].Execute(t.Context()) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("active task did not reach completion")
	}
	injected := merr.Wrap(merr.ErrIoPermissionDenied, "projection denied")
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).Return((*message.InsertOrUpsertProjection)(nil), injected).Build()
	defer patch.UnPatch()
	owner := tracker.Track(walUpsert(120))
	dispatch := owner.Clone()
	require.ErrorIs(t, m.ObserveMessage(context.Background(), dispatch), injected)
	dispatch.Release()
	owner.Release()
	require.Empty(t, m.pending)
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	release <- struct{}{}
	select {
	case err := <-completed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("active task could not complete after admission failure")
	}
	require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
	require.Len(t, *tasks, 1)
}

func TestWALMaterializerExecutionDecodeFailurePoisonsWithoutPanic(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1<<20)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	walObserve(m, tracker, walUpsert(100))
	m.RequestPersistThrough(100)
	walObserve(m, tracker, walUpsert(110))
	require.Len(t, *tasks, 1)
	injected := merr.Wrap(merr.ErrIoPermissionDenied, "decryption unavailable after admission")
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).Return((*message.InsertOrUpsertProjection)(nil), injected).Build()
	defer patch.UnPatch()
	require.NotPanics(t, func() { require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), injected) })
	require.Positive(t, patch.Times(), "failure remains active during Execute")
	require.ErrorIs(t, m.terminalErr, injected)
	require.Nil(t, m.task)
	require.Empty(t, m.pending)
	require.Zero(t, m.pendingBytes)
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	require.ErrorIs(t, (*tasks)[0].Execute(t.Context()), injected, "terminal task is not rerun")
}

func TestWALMaterializerExecutionCancellationRetainsHandles(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1<<20)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	walObserve(m, tracker, walUpsert(100))
	m.RequestPersistThrough(100)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(got context.Context, _ message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
		require.Same(t, ctx, got)
		cancel()
		return nil, got.Err()
	}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, (*tasks)[0].Execute(ctx), context.Canceled)
	require.NoError(t, m.terminalErr)
	require.NotNil(t, m.task)
	require.Zero(t, tracker.CompletedPoint().TimeTick)
	patch.UnPatch()
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.EqualValues(t, 100, tracker.CompletedPoint().TimeTick)
}

func TestWALMaterializerAdmissionCancellationPreservesPending(t *testing.T) {
	m, tasks, _ := testWALMaterializer(t, 0, 1<<20)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	walObserve(m, tracker, walUpsert(100))
	previousBytes := m.pendingBytes
	owner := tracker.Track(walUpsert(110))
	retained := owner.Clone()
	defer owner.Release()
	defer retained.Release()
	ctx, cancel := context.WithCancel(t.Context())
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(got context.Context, _ message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
		require.Same(t, ctx, got)
		cancel()
		<-got.Done()
		return nil, got.Err()
	}).Build()
	err := m.ObserveMessage(ctx, retained)
	patch.UnPatch()
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, m.terminalErr)
	require.EqualValues(t, 100, m.observed)
	require.Equal(t, previousBytes, m.pendingBytes)
	require.Len(t, m.pending, 1)
	require.False(t, retained.IsPoisoned())
	require.False(t, m.pending[0].IsPoisoned())
	// The same message can be observed by a live context; cancellation was not
	// recorded as coverage or a permanent payload failure.
	require.NoError(t, m.ObserveMessage(t.Context(), retained))
	require.EqualValues(t, 110, m.observed)
	m.RequestPersistThrough(110)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
}
