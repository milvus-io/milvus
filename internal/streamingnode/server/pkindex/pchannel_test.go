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
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
)

// TestIndexCreatedBeforeStartWaitsForTheRecovery checks that an Index opened
// before Start is not ready until the recovery marks it, does not hand over,
// and that an Index opened after Start is ready at once.
func TestIndexCreatedBeforeStartWaitsForTheRecovery(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.recoveredChannel(0, "v0")
	v0 := ch.get("v0")
	assert.False(t, v0.Ready())
	insert(t, ch, v0, 10, 1)
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	assert.True(t, inHeap(ch, v0), "a dirty Index holds LastAcked back while it waits")
	assert.Empty(t, picks(ch, farFuture), "no handover before ready")

	ch.start(false)
	assert.False(t, v0.Ready(), "Start does not mark an existing Index, the recovery does")
	v1, created, err := ch.OpenIndex(context.Background(), IndexSpec{VChannel: "v1", CollectionID: testCollectionID, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	require.NoError(t, err)
	require.True(t, created)
	assert.True(t, v1.Ready(), "a collection created after Start is ready at once")

	v0.MarkReady(context.Background())
	assert.True(t, v0.Ready())
	assert.Equal(t, []*Index{v0}, picks(ch, farFuture))
	assert.Empty(t, env.fatalList())
}

func TestAddOfAnExistingIndexReportsNotCreated(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	insert(t, ch, idx, 10, 1)

	_, created, err := ch.OpenIndex(context.Background(), IndexSpec{VChannel: "v0", CollectionID: testCollectionID, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	require.NoError(t, err)
	assert.False(t, created, "a caller that rolls back must not remove the Index in use")
	assert.Same(t, idx, ch.get("v0"))
	assert.EqualValues(t, 10, partitionOf(t, idx, 1))

	// Opening a different index ID while one is still attached fails.
	_, _, err = ch.OpenIndex(context.Background(), IndexSpec{VChannel: "v0", CollectionID: testCollectionID, IndexID: testIndexID + 1, PKDataType: schemapb.DataType_Int64})
	require.Error(t, err)
}

func TestDropRemovesTheLocalFiles(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	insert(t, ch, idx, 10, 1)
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)
	require.DirExists(t, idx.sstStore.dir)

	require.NoError(t, ch.DropIndex(context.Background(), "v0", 0))
	assert.Nil(t, ch.get("v0"))
	assert.NoDirExists(t, filepath.Join(env.root, "v0"))
	require.NoError(t, ch.DropIndex(context.Background(), "v0", 0), "a drop of a vchannel with no Index is a no-op")

	idx = env.add(ch, "v0")
	assert.Zero(t, partitionOf(t, idx, 1), "the old key is gone")
	assert.Empty(t, env.fatalList())
}

func TestDropOfAClosedChannelFails(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	env.add(ch, "v0")
	ch.Close()

	err := ch.DropIndex(context.Background(), "v0", 0)
	require.ErrorIs(t, err, engine.ErrClosed)
	assert.DirExists(t, filepath.Join(env.root, "v0"))
}

func TestRemoveWaitsForARunningHandover(t *testing.T) {
	env := newTestEnv(t, asyncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	entered := make(chan struct{}, 1)
	block := make(chan struct{})
	env.client.set(func(c *fakeCommitter) {
		c.commitEntered = entered
		c.commitBlock = block
	})
	insert(t, ch, idx, 1, 1)
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)
	<-entered

	removed := make(chan struct{})
	go func() {
		ch.remove(context.Background(), "v0")
		close(removed)
	}()
	select {
	case <-removed:
		t.Fatal("Remove returned while the handover runs")
	case <-time.After(200 * time.Millisecond):
	}
	close(block)
	select {
	case <-removed:
	case <-time.After(waitTimeout):
		t.Fatal("Remove did not return after the handover ended")
	}
	assert.Nil(t, ch.get("v0"))
	assert.False(t, idx.schedule.isRunning())
}

func TestClosedChannelAndIndex(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	dec, dt, err := ch.Lookup("v0")
	require.NoError(t, err)
	assert.Same(t, idx.Decider(), dec)
	assert.Equal(t, schemapb.DataType_Int64, dt)

	dec, dt, err = ch.Lookup("no-such-vchannel")
	require.NoError(t, err)
	assert.Nil(t, dec)
	assert.Zero(t, dt)

	ch.Close()

	_, _, err = ch.Lookup("v0")
	assert.True(t, errors.Is(err, engine.ErrClosed))
	_, _, err = ch.OpenIndex(context.Background(), IndexSpec{VChannel: "v1", CollectionID: testCollectionID, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	assert.True(t, errors.Is(err, engine.ErrClosed))
	_, err = idx.Decider().Decide(context.Background(), insertRequest(1))
	assert.True(t, errors.Is(err, engine.ErrClosed))
	assert.True(t, errors.Is(err, pkroot.ErrUnavailable))
	assert.Nil(t, ch.get("v0"))
}

func TestManagerCloseClosesChannels(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	env.add(ch, "v0")
	env.mgr.Close()
	assert.Nil(t, ch.get("v0"))
	closed := env.channel(0)
	_, _, err := closed.OpenIndex(context.Background(), IndexSpec{VChannel: "v0", CollectionID: testCollectionID, IndexID: testIndexID, PKDataType: schemapb.DataType_Int64})
	assert.True(t, errors.Is(err, engine.ErrClosed))
}

func TestFencedCommitStopsTheHandovers(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{errors.Wrap(ErrFenced, "v0")} })
	insert(t, ch, idx, 1, 1)
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)

	assert.Empty(t, env.fatalList(), "fenced handover must not call OnFatal")
	assert.True(t, idx.schedule.stopped.Load())
	assert.Len(t, idx.eng.FrozenGenerations(), 1, "the generations stay frozen")
	assert.Equal(t, uint64(0), ch.LastAcked(), "checkpoint constraint stays pinned after fencing")
	// the Index keeps serving writes until Seal, but it does not hand over again
	insert(t, ch, idx, 2, 2)
	ch.ObserveTimeTick(20, WALTailSnapshot{})
	assert.True(t, idx.dirty())
	assert.Equal(t, uint64(0), ch.LastAcked())
	assert.Empty(t, picks(ch, farFuture))
	assert.EqualValues(t, 2, partitionOf(t, idx, 2))
}

func TestRejectedCommitIsFatal(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	env.client.set(func(c *fakeCommitter) { c.commitErrs = []error{errors.Wrap(ErrRejected, "duplicate table")} })
	insert(t, ch, idx, 1, 1)
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)

	err := env.waitFatal()
	assert.True(t, errors.Is(err, ErrRejected))
	assert.True(t, idx.schedule.stopped.Load())
	assert.Zero(t, idx.schedule.failures, "no retry is scheduled")
	assert.Len(t, idx.eng.FrozenGenerations(), 1, "the generations stay frozen")
	assert.Empty(t, picks(ch, farFuture))
	assert.Len(t, env.client.requestList(), 1)
}

// dropLocalSSTFiles makes the local SST files of idx missing on this node.
func dropLocalSSTFiles(t *testing.T, idx *Index) {
	require.NoError(t, os.RemoveAll(idx.sstStore.dir))
	idx.sstStore.mu.Lock()
	idx.sstStore.installedPaths = nil
	idx.sstStore.mu.Unlock()
}

func TestMissingObjectIsFatal(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	insert(t, ch, idx, 1, 1)
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	ch.step(farFuture)
	require.EqualValues(t, 10, idx.LastCommittedTimeTick())

	// the next install needs the first tables, which are gone everywhere
	dropLocalSSTFiles(t, idx)
	env.store.missing.Store(true)
	insert(t, ch, idx, 2, 2)
	ch.ObserveTimeTick(20, WALTailSnapshot{})
	ch.step(farFuture)

	err := env.waitFatal()
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted))
	assert.True(t, idx.schedule.stopped.Load())
}

func TestObserveTimeTickOnlyMovesLastObservedForward(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(7)
	assert.EqualValues(t, 7, ch.LastObserved(), "the seed is the global checkpoint")
	ch.ObserveTimeTick(20, WALTailSnapshot{})
	assert.EqualValues(t, 20, ch.LastObserved())
	ch.ObserveTimeTick(15, WALTailSnapshot{})
	assert.EqualValues(t, 20, ch.LastObserved(), "never goes back")
}

func TestObserveTimeTickAdvancesWaitUntilOfIdleVChannels(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")

	idx.Decider().WaitUntil(10)
	_, err := idx.Decider().Decide(ctx, dedup.DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{0}})
	var waitErr *dedup.WaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(10), waitErr.TimeTick)

	ch.ObserveTimeTick(9, WALTailSnapshot{})
	_, err = idx.Decider().Decide(ctx, dedup.DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{0}})
	require.ErrorAs(t, err, &waitErr)

	ch.ObserveTimeTick(10, WALTailSnapshot{})
	intent, err := idx.Decider().Decide(ctx, dedup.DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{0}})
	require.NoError(t, err)
	intent.NotAppended()
}

func TestManagerApplyAddsADirtiedIndexToTheHeap(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	idx := env.add(ch, "v0")
	ch.ObserveTimeTick(10, WALTailSnapshot{})
	assert.EqualValues(t, 10, ch.LastAcked(), "a clean Index follows lastObserved")

	require.NoError(t, ch.Apply(ctx, "v0", Write{Puts: puts(1, 1), TimeTick: 11}))
	ch.ObserveTimeTick(12, WALTailSnapshot{})
	assert.EqualValues(t, 0, ch.lastAckedUnclamped(), "a dirty Index holds LastAcked at its last commit")
	assert.Contains(t, ch.dirtyIndexes(), idx)

	require.NoError(t, ch.Apply(ctx, "no-such-vchannel", Write{Puts: puts(1, 1), TimeTick: 11}), "a vchannel without an Index is ignored")
}

// TestManagerApplyIgnoresADroppedIndex: the observe looks the Index up and
// then writes it. A DropCollection in between closes the Index, and the
// write is moot: Apply reports no error, so lastObserved keeps moving. A
// closed Index that is still attached reports the closed engine.
func TestManagerApplyIgnoresADroppedIndex(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, syncScheduler{})
	ch := env.channel(0)
	dropped := env.add(ch, "v0")
	require.NoError(t, ch.DropIndex(ctx, "v0", 0))
	require.NoError(t, ch.apply(ctx, dropped, Write{Puts: puts(1, 1), TimeTick: 5}))

	closed := env.add(ch, "v1")
	closed.Close(ctx)
	err := ch.Apply(ctx, "v1", Write{Puts: puts(1, 1), TimeTick: 5})
	require.True(t, errors.Is(err, engine.ErrClosed), "%v", err)
}

// TestConcurrentStartAndClose exercises racing Start and Close calls under
// -race to ensure driverDone synchronization is race-free and Close never
// returns before a started driver exits.
func TestConcurrentStartAndClose(t *testing.T) {
	env := newTestEnv(t, syncScheduler{})
	for i := 0; i < 50; i++ {
		ch := env.openChannel(0)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			ch.Start()
		}()
		go func() {
			defer wg.Done()
			ch.Close()
		}()
		wg.Wait()
	}
}
