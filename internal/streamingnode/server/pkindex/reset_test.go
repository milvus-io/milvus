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

package pkindex

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
)

func TestResetEmptiesIndexAndHandoverCommitsResetTimeTick(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx, created, err := ch.OpenIndex(ctx, IndexSpec{
		VChannel:       "v0",
		CollectionID:   testCollectionID,
		IndexID:        testIndexID,
		PKDataType:     schemapb.DataType_Int64,
		EnableTimeTick: 5,
	})
	require.NoError(t, err)
	require.True(t, created)

	// Truncate before EnableTimeTick is ignored.
	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 6}))
	require.NoError(t, ch.ResetIndex(ctx, "v0", 4))
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))

	// Commit key 1 at checkpoint 10.
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 10, idx.LastCommittedTimeTick())
	require.NotEmpty(t, env.client.manifest("v0").SSTs)
	entries, err := os.ReadDir(idx.sstStore.dir)
	require.NoError(t, err)
	require.NotEmpty(t, entries, "committed SST link must exist before Reset")

	// Truncate at <= LastCommittedTimeTick is ignored.
	require.NoError(t, ch.ResetIndex(ctx, "v0", 10))
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))

	// Truncate at 15 empties the engine in place, removes old local SST links,
	// and schedules a reset flush.
	require.NoError(t, ch.ResetIndex(ctx, "v0", 15))
	assert.Zero(t, partitionOf(t, idx, 1))
	assert.True(t, idx.dirty())
	assert.True(t, inHeap(ch, idx))
	entries, err = os.ReadDir(idx.sstStore.dir)
	require.NoError(t, err)
	assert.Empty(t, entries, "Reset must remove obsolete local SST hard links")

	// Before lastObserved reaches 15, handover waits (does not commit early).
	ch.ObserveTimeTick(14, WALTailSnapshot{})
	committed, err := idx.Handover(ctx)
	require.NoError(t, err)
	assert.False(t, committed)

	// Once lastObserved reaches 15, handover commits ResetTimeTick=15 even with 0 SSTs.
	ch.ObserveTimeTick(15, WALTailSnapshot{})
	ch.step(farFuture)
	assert.EqualValues(t, 15, idx.LastCommittedTimeTick())
	m := env.client.manifest("v0")
	assert.EqualValues(t, 15, m.CheckpointTimeTick)
	assert.Empty(t, m.SSTs)
	reqs := env.client.requestList()
	require.NotEmpty(t, reqs)
	assert.EqualValues(t, 15, reqs[len(reqs)-1].ResetTimeTick)
	assert.False(t, idx.dirty())
}

func TestResetDuringInFlightHandoverDiscardsStaleCommit(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, asyncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	entered := make(chan struct{}, 1)
	block := make(chan struct{})
	env.client.set(func(c *fakeCommitter) {
		c.commitEntered = entered
		c.commitBlock = block
	})

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 10}))
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)
	<-entered

	// Truncate runs while CommitFlush for tt=10 is in flight.
	require.NoError(t, ch.ResetIndex(ctx, "v0", 20))
	assert.Zero(t, partitionOf(t, idx, 1))

	// Release the in-flight CommitFlush; it must NOT install key 1 back or advance LastCommittedTimeTick.
	close(block)
	require.Eventually(t, func() bool { return !idx.schedule.isRunning() }, waitTimeout, time.Millisecond)
	assert.Zero(t, partitionOf(t, idx, 1), "stale handover must not resurrect truncated keys")
	assert.EqualValues(t, 0, idx.LastCommittedTimeTick())
	assert.True(t, idx.dirty())
	entries, err := os.ReadDir(idx.sstStore.dir)
	require.NoError(t, err)
	assert.Empty(t, entries, "discarded handover must remove its local SST hard links")

	// Next handover commits the reset cleanly.
	env.client.set(func(c *fakeCommitter) {
		c.commitEntered = nil
		c.commitBlock = nil
	})
	ch.ObserveTimeTick(20, WALTailSnapshot{})
	committed, err := idx.Handover(ctx)
	require.NoError(t, err)
	assert.True(t, committed)
	assert.EqualValues(t, 20, idx.LastCommittedTimeTick())
	assert.Empty(t, env.client.manifest("v0").SSTs)
}

func TestPrepareCleansLocalLinksOnConcurrentReset(t *testing.T) {
	ctx := context.Background()

	t.Run("ErrNotFrozen on later generation cleans already-linked SSTs", func(t *testing.T) {
		var bumpOnAlloc atomic.Bool
		var targetIdx *Index
		env := newTestEnv(t, syncScheduler{})
		origAlloc := env.mgr.cfg.AllocID
		env.mgr.cfg.AllocID = func(ctx context.Context) (int64, error) {
			if bumpOnAlloc.CompareAndSwap(true, false) && targetIdx != nil {
				targetIdx.sstStore.mu.Lock()
				targetIdx.sstStore.resetEpoch++
				targetIdx.sstStore.mu.Unlock()
			}
			return origAlloc(ctx)
		}
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		targetIdx = idx

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 10}))
		ch.ObserveTimeTick(10, WALTailSnapshot{})
		_, err := idx.eng.RotateGeneration(ctx)
		require.NoError(t, err)
		gens := idx.eng.FrozenGenerations()
		require.Len(t, gens, 1)

		// Seed pending with a real frozen gen followed by a gen dropped by Reset.
		// resetEpoch advances inside StageFrozen(gens[0]), so gens[0] gets hard-linked
		// into local before gens[1] hits engine.ErrNotFrozen.
		p := &pendingHandover{
			gens:    []engine.Generation{gens[0], gens[0] + 100},
			covered: 10,
			epoch:   idx.resetEpoch(),
		}
		idx.pending.Store(p)
		bumpOnAlloc.Store(true)

		next, err := idx.prepare(ctx)
		require.NoError(t, err)
		assert.Nil(t, next)
		assert.Nil(t, idx.pending.Load())
		entries, err := os.ReadDir(idx.sstStore.dir)
		if !os.IsNotExist(err) {
			require.NoError(t, err)
			assert.Empty(t, entries, "already-linked SSTs from earlier generation must be removed on reset")
		}
	})

	t.Run("linkStaged error after concurrent Reset cancels cleanly and cleans local links", func(t *testing.T) {
		var allocCalls atomic.Int32
		var targetIdx *Index
		blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(blockerFile, []byte("x"), 0o600))

		env := newTestEnv(t, syncScheduler{})
		origAlloc := env.mgr.cfg.AllocID
		env.mgr.cfg.AllocID = func(ctx context.Context) (int64, error) {
			n := allocCalls.Add(1)
			if n == 2 && targetIdx != nil {
				// Simulate Reset advancing resetEpoch and invalidating staging/link target
				// after gen 1 has already been linked into local.
				targetIdx.sstStore.mu.Lock()
				targetIdx.sstStore.resetEpoch++
				targetIdx.sstStore.mu.Unlock()
				targetIdx.sstStore.dir = filepath.Join(blockerFile, "sst")
			}
			return origAlloc(ctx)
		}
		ch := env.channel(0)
		idx := env.add(ch, "v0")
		targetIdx = idx
		origDir := idx.sstStore.dir

		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 1), TimeTick: 10}))
		_, err := idx.eng.RotateGeneration(ctx)
		require.NoError(t, err)
		require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(10, 2), TimeTick: 11}))
		_, err = idx.eng.RotateGeneration(ctx)
		require.NoError(t, err)
		ch.ObserveTimeTick(11, WALTailSnapshot{})
		gens := idx.eng.FrozenGenerations()
		require.Len(t, gens, 2)

		p := &pendingHandover{
			gens:    gens,
			covered: 11,
			epoch:   idx.resetEpoch(),
		}
		idx.pending.Store(p)

		next, err := idx.prepare(ctx)
		require.NoError(t, err, "linkStaged error caused by concurrent Reset must cancel cleanly without error")
		assert.Nil(t, next)
		assert.Nil(t, idx.pending.Load())
		entries, err := os.ReadDir(origDir)
		if !os.IsNotExist(err) {
			require.NoError(t, err)
			assert.Empty(t, entries, "already-linked SST from first generation must be removed when linkStaged fails on reset")
		}
	})
}

func TestWaitObservedWakesOnTimeTickOpenOrClose(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(10)

	t.Run("wakes when lastObserved passes tt", func(t *testing.T) {
		done := make(chan error, 1)
		go func() { done <- ch.WaitObserved(ctx, "v0", 20) }()
		ch.ObserveTimeTick(20, WALTailSnapshot{})
		select {
		case err := <-done:
			t.Fatalf("woke too early at tt == 20: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		ch.ObserveTimeTick(21, WALTailSnapshot{})
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(waitTimeout):
			t.Fatal("WaitObserved did not wake after ObserveTimeTick(21)")
		}
	})

	t.Run("wakes only when matching Index EnableTimeTick >= tt", func(t *testing.T) {
		done := make(chan error, 1)
		go func() { done <- ch.WaitObserved(ctx, "v1", 30) }()
		time.Sleep(20 * time.Millisecond)
		// Older index (EnableTimeTick 25 < 30) must NOT wake WaitObserved("v1", 30).
		_, _, err := ch.OpenIndex(ctx, IndexSpec{
			VChannel:       "v1",
			CollectionID:   testCollectionID,
			IndexID:        testIndexID,
			PKDataType:     schemapb.DataType_Int64,
			EnableTimeTick: 25,
		})
		require.NoError(t, err)
		select {
		case err := <-done:
			t.Fatalf("woke prematurely on older index EnableTimeTick=25: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		require.True(t, ch.DetachIndex("v1", testIndexID))
		require.NoError(t, ch.DropIndex(ctx, "v1", testIndexID))

		// Newer index (EnableTimeTick 30 >= 30) wakes immediately.
		_, _, err = ch.OpenIndex(ctx, IndexSpec{
			VChannel:       "v1",
			CollectionID:   testCollectionID,
			IndexID:        testIndexID + 1,
			PKDataType:     schemapb.DataType_Int64,
			EnableTimeTick: 30,
		})
		require.NoError(t, err)
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(waitTimeout):
			t.Fatal("WaitObserved did not wake after OpenIndex")
		}
	})

	t.Run("empty vchannel waits strictly for lastObserved > tt", func(t *testing.T) {
		done := make(chan error, 1)
		go func() { done <- ch.WaitObserved(ctx, "", 40) }()
		time.Sleep(20 * time.Millisecond)
		// Opening an index on another vchannel at EnableTimeTick=45 must NOT wake vchannel=="".
		_, _, err := ch.OpenIndex(ctx, IndexSpec{
			VChannel:       "v3",
			CollectionID:   testCollectionID,
			IndexID:        testIndexID + 2,
			PKDataType:     schemapb.DataType_Int64,
			EnableTimeTick: 45,
		})
		require.NoError(t, err)
		select {
		case err := <-done:
			t.Fatalf("vchannel=='' woke early on OpenIndex: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		ch.ObserveTimeTick(41, WALTailSnapshot{})
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(waitTimeout):
			t.Fatal("WaitObserved('') did not wake after ObserveTimeTick(41)")
		}
	})

	t.Run("wakes on volatile TimeTick when lastObserved equals barrier without moving lastObserved", func(t *testing.T) {
		ch.ObserveTimeTick(50, WALTailSnapshot{})
		done := make(chan error, 1)
		go func() { done <- ch.WaitObserved(ctx, "", 50) }()
		select {
		case err := <-done:
			t.Fatalf("woke too early at persisted tt == 50: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		ch.observeVolatileTimeTick(51)
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(waitTimeout):
			t.Fatal("WaitObserved('') did not wake after observeVolatileTimeTick(51)")
		}
		assert.Equal(t, uint64(50), ch.LastObserved(), "volatile TimeTick must not move persisted lastObserved")
		assert.Equal(t, uint64(51), ch.ObservedTimeTick())
	})

	t.Run("wakes with ErrClosed on Close", func(t *testing.T) {
		ch2 := env.openChannel(10)
		done := make(chan error, 1)
		go func() { done <- ch2.WaitObserved(ctx, "v2", 50) }()
		time.Sleep(20 * time.Millisecond)
		ch2.Close()
		select {
		case err := <-done:
			assert.ErrorIs(t, err, engine.ErrClosed)
		case <-time.After(waitTimeout):
			t.Fatal("WaitObserved did not wake after Close")
		}
	})
}
