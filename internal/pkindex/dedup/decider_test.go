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

package dedup

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
	"github.com/milvus-io/milvus/pkg/v3/common"
)

func newTestDecider(t *testing.T, cfg ...Config) (*decider, *MemoryEngine) {
	t.Helper()
	eng := NewMemoryEngine()
	var c Config
	if len(cfg) > 0 {
		c = cfg[0]
	}
	d := New("v0", eng, c).(*decider)
	t.Cleanup(func() {
		d.Close()
		eng.Close()
	})
	return d, eng
}

func decideInsert(t *testing.T, d Decider, ids ...int64) (*WriteIntent, []PK) {
	t.Helper()
	return decideInsertInPartition(t, d, 10, ids...)
}

func decideInsertInPartition(t *testing.T, d Decider, partID int64, ids ...int64) (*WriteIntent, []PK) {
	t.Helper()
	var partIDs []int64
	if len(ids) > 0 {
		partIDs = []int64{partID}
	}
	intent, err := d.Decide(context.Background(), DecideRequest{
		Kind:         KindPut,
		PKs:          int64PKs(ids...),
		PartitionIDs: partIDs,
	})
	require.NoError(t, err)
	return intent, intent.CompanionDeletePKs()
}

func requirePartition(t *testing.T, eng *MemoryEngine, id int64, want int64) {
	t.Helper()
	values, err := eng.MultiGet(context.Background(), [][]byte{Int64PK(id).Encode()})
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.NotNil(t, values[0])
	entry, err := codec.DecodePKEntry(values[0])
	require.NoError(t, err)
	require.Equal(t, want, entry.PartitionID)
}

func int64PKs(ids ...int64) []PK {
	out := make([]PK, len(ids))
	for i, id := range ids {
		out[i] = Int64PK(id)
	}
	return out
}

func TestAutocommitInsert(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Empty(t, intent.CompanionDeletePKs())
	assert.Nil(t, intent.MatchedIndices())
	intent.Appended(10)

	// Before observe applies tt=10, the in-flight set answers for keys 1 and 2.
	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(2, 3), PartitionIDs: []int64{10, 20}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(2), intent2.CompanionDeletePKs())
	intent2.Appended(20)

	// After observe applies both writes, the engine answers and the in-flight set is empty.
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 10, int64PKs(1, 2), nil))
	require.NoError(t, ObservePartitionForTest(ctx, d, 20, 101, 20, int64PKs(2, 3), int64PKs(2)))
	assert.Equal(t, 0, InflightLenForTest(d))

	intent3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2, 3, 4), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1, 2, 3), intent3.CompanionDeletePKs())
	intent3.NotAppended()
}

func TestAutocommitInsertEmptyPKs(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	intent, err := d.Decide(ctx, DecideRequest{})
	require.NoError(t, err)
	assert.Empty(t, intent.CompanionDeletePKs())
	intent.Appended(10)
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestAutocommitInsertNotAppended(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	intent.NotAppended()
	assert.Equal(t, 0, InflightLenForTest(d))

	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Empty(t, intent2.CompanionDeletePKs())
	intent2.NotAppended()
}

func TestDecideRequestValidation(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	// Missing PartitionIDs for non-empty KindPut.
	_, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 2)})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errPartitionCountMismatch))

	// Wrong PartitionIDs length (neither 1 nor len(PKs)).
	_, err = d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 2, 3), PartitionIDs: []int64{10, 20}})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errPartitionCountMismatch))

	// Non-empty PartitionIDs for empty PKs.
	_, err = d.Decide(ctx, DecideRequest{Kind: KindPut, PartitionIDs: []int64{10}})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errPartitionCountMismatch))

	// Invalid WriteKind.
	_, err = d.Decide(ctx, DecideRequest{Kind: WriteKind(99), PKs: int64PKs(1)})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errInvalidWriteKind))

	// Duplicate PKs in request: returns errDuplicatePK without leaking or deadlocking.
	_, err = d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 2, 1), PartitionIDs: []int64{10}})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errDuplicatePK))
	assert.Equal(t, 0, InflightLenForTest(d))

	_, err = d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2, 1), PartitionID: 10})
	require.Error(t, err)
	assert.True(t, errors.Is(err, errDuplicatePK))
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestDecidePutMultiPartitionAndOverwrites(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	// Multi-partition Put batch: pk1->P10, pk2->P20, pk3->P10.
	put1, err := d.Decide(ctx, DecideRequest{
		Kind:         KindPut,
		PKs:          int64PKs(1, 2, 3),
		PartitionIDs: []int64{10, 20, 10},
	})
	require.NoError(t, err)
	assert.Empty(t, put1.CompanionDeletePKs())
	put1.Appended(10)

	// Overwrite pk1 from P10 to P20 while both writes are still in-flight!
	put2, err := d.Decide(ctx, DecideRequest{
		Kind:         KindPut,
		PKs:          int64PKs(1),
		PartitionIDs: []int64{20},
	})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1), put2.CompanionDeletePKs())
	put2.Appended(20)

	// Delete on P10: must see pk1's NEWEST predecessor P20 (not older P10), so only pk3 matches!
	delP10, err := d.Decide(ctx, DecideRequest{
		Kind:        KindDelete,
		PKs:         int64PKs(1, 2, 3),
		PartitionID: 10,
	})
	require.NoError(t, err)
	assert.Equal(t, []int{2}, delP10.MatchedIndices())
	delP10.NotAppended()

	// Delete on P20: matches pk1 (index 0) and pk2 (index 1).
	delP20, err := d.Decide(ctx, DecideRequest{
		Kind:        KindDelete,
		PKs:         int64PKs(1, 2, 3),
		PartitionID: 20,
	})
	require.NoError(t, err)
	assert.Equal(t, []int{0, 1}, delP20.MatchedIndices())
	delP20.NotAppended()
}

func TestDecideDeleteMatchingAndCommitSubset(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	// Put pk1 (P10) and pk2 (P20) into engine via observe; keep pk4 (P10) in-flight.
	putEng1, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	putEng1.Appended(10)
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 10, int64PKs(1), nil))

	putEng2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(2), PartitionIDs: []int64{20}})
	require.NoError(t, err)
	putEng2.Appended(11)
	require.NoError(t, ObservePartitionForTest(ctx, d, 11, 101, 20, int64PKs(2), nil))

	putInf4, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(4), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	putInf4.Appended(12)

	// 1. 0-match Delete (pk2 in P20, pk3 absent): aborts immediately in Decide!
	zeroDel, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(2, 3), PartitionID: 10})
	require.NoError(t, err)
	assert.Nil(t, zeroDel.MatchedIndices())
	assert.Equal(t, 1, InflightLenForTest(d), "only putInf4 stays in-flight; 0-match delete aborted immediately")
	assert.Panics(t, func() { zeroDel.Appended(15) })
	// Fresh 0-match intent can call NotAppended cleanly.
	zeroDel2, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(2, 3), PartitionID: 10})
	require.NoError(t, err)
	zeroDel2.NotAppended()

	// 2. Partial-match Delete([pk1(P10), pk2(P20), pk3(absent), pk4(P10)], P10): matches [0, 3].
	partialDel, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2, 3, 4), PartitionID: 10})
	require.NoError(t, err)
	assert.Equal(t, []int{0, 3}, partialDel.MatchedIndices())
	assert.Equal(t, 5, InflightLenForTest(d)) // putInf4 + 4 pending keys of partialDel

	partialDel.Appended(20)
	// commitSubset must immediately drop unmatched pk2 and pk3, keeping only putInf4 (pk4@12) + partialDel (pk1@20, pk4@20).
	assert.Equal(t, 3, InflightLenForTest(d))

	// Unmatched pk2 is untouched in P20 and still matches a Delete on P20.
	delP20, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(2), PartitionID: 20})
	require.NoError(t, err)
	assert.Equal(t, []int{0}, delP20.MatchedIndices())
	delP20.NotAppended()

	// 3. While partialDel (pk1@20, pk4@20) is in-flight (not yet observed):
	//    - Another Delete(pk1, P10) sees KindDelete predecessor -> 0 matches (does NOT fall through to engine!).
	//    - A new Put(pk1, P20) sees KindDelete predecessor -> empty CompanionDeletePKs!
	dupDel, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 4), PartitionID: 10})
	require.NoError(t, err)
	assert.Nil(t, dupDel.MatchedIndices())
	dupDel.NotAppended()

	present1, err := PresentForTest(ctx, d, Int64PK(1))
	require.NoError(t, err)
	assert.False(t, present1)

	rePut, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 4), PartitionIDs: []int64{20}})
	require.NoError(t, err)
	assert.Empty(t, rePut.CompanionDeletePKs())
	rePut.NotAppended()

	// Observe putInf4@12 and partialDel@20 -> engine tombstones pk1 & pk4, inflight empties.
	require.NoError(t, ObservePartitionForTest(ctx, d, 12, 102, 10, int64PKs(4), nil))
	require.NoError(t, ObservePartitionForTest(ctx, d, 20, 0, 0, nil, int64PKs(1, 4)))
	assert.Equal(t, 0, InflightLenForTest(d))

	afterDel, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 2, 4), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(2), afterDel.CompanionDeletePKs())
	afterDel.NotAppended()
}

func TestCommitSubsetWhenObserveAlreadyPassedTT(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	put1, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2), PartitionIDs: []int64{10, 20}})
	require.NoError(t, err)
	put1.Appended(10)
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 10, int64PKs(1), nil))
	require.NoError(t, ObservePartitionForTest(ctx, d, 11, 101, 20, int64PKs(2), nil))

	// Partial match: pk1 matches P10, pk2 is in P20 (unmatched).
	delIntent, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2), PartitionID: 10})
	require.NoError(t, err)
	assert.Equal(t, []int{0}, delIntent.MatchedIndices())

	// Observe(20, [pk1]) runs BEFORE delIntent.Appended(20).
	require.NoError(t, ObservePartitionForTest(ctx, d, 20, 0, 0, nil, int64PKs(1)))
	assert.Equal(t, 2, InflightLenForTest(d))

	// commitSubset sees tt <= s.observed and must clean BOTH matched pk1 AND unmatched pk2!
	delIntent.Appended(20)
	assert.Equal(t, 0, InflightLenForTest(d))

	// pk2 must still match Delete on P20.
	del2, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(2), PartitionID: 20})
	require.NoError(t, err)
	assert.Equal(t, []int{0}, del2.MatchedIndices())
	del2.NotAppended()
}

func TestDecideDeleteCorruptedValue(t *testing.T) {
	ctx := context.Background()
	d, eng := newTestDecider(t)

	// Write a legacy 17B SegmentID+PartitionID value (corrupted under 9B format).
	badVal := make([]byte, 17)
	badVal[0] = 0x01
	require.NoError(t, eng.Write(ctx, []engine.Mutation{{Key: Int64PK(1).Encode(), Value: badVal}}))

	_, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1), PartitionID: 10})
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted))
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestAppendedZeroTimeTickPanics(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Panics(t, func() { intent.Appended(0) })
}

func TestInsertAfterAnUnregisteredDelete(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	intent.Appended(10)
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 10, int64PKs(1), nil))

	// A replicated delete bypasses Decide; until observe applies it, a later
	// put still sees key 1 in the engine and gets a harmless companion delete.
	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1), intent2.CompanionDeletePKs())
	intent2.NotAppended()

	// Once observe applies the delete, the engine removes key 1.
	require.NoError(t, ObserveForTest(ctx, d, 20, 0, nil, int64PKs(1)))
	intent3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Empty(t, intent3.CompanionDeletePKs())
	intent3.NotAppended()
}

func TestIntentResolvedOnce(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	intent.NotAppended()
	assert.Panics(t, func() { intent.Appended(10) })
	assert.Panics(t, func() { intent.NotAppended() })
}

func TestNotReadyWaits(t *testing.T) {
	ctx := context.Background()
	ready := make(chan struct{})
	d, _ := newTestDecider(t, Config{Ready: ready})

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	var waitErr *WaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(0), waitErr.TimeTick)
	assert.Equal(t, 0, InflightLenForTest(d))

	waited := make(chan error, 1)
	go func() { waited <- waitErr.Wait(ctx) }()

	close(ready)
	require.NoError(t, <-waited)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	intent.NotAppended()
}

func TestDecideAfterClose(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	d.Close()

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.Error(t, err)
	assert.True(t, errors.Is(err, engine.ErrClosed))
}

func TestDecideClosedWhileWaitingInWaitAhead(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	first, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)

	secondErr := make(chan error, 1)
	go func() {
		_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
		secondErr <- err
	}()
	require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)

	d.Close()
	first.Appended(10)

	err = <-secondErr
	require.Error(t, err)
	assert.True(t, errors.Is(err, engine.ErrClosed))
	assert.Equal(t, 1, InflightLenForTest(d))
}

func TestDecideCtxCanceledConcurrentlyWithAheadDone(t *testing.T) {
	var multiGetCalled atomic.Bool
	hook := &hookEngine{
		RW: NewMemoryEngine(),
		beforeMultiGet: func() {
			multiGetCalled.Store(true)
		},
	}
	d := New("v0", hook, Config{}).(*decider)
	defer d.Close()

	first, err := d.Decide(context.Background(), DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	multiGetCalled.Store(false)

	waitCtx, cancel := context.WithCancel(context.Background())
	secondErr := make(chan error, 1)
	go func() {
		_, err := d.Decide(waitCtx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1), PartitionID: 10})
		secondErr <- err
	}()
	require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)

	cancel()
	first.NotAppended()

	err = <-secondErr
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, multiGetCalled.Load(), "canceled Decide must not probe engine")
	require.Eventually(t, func() bool { return InflightLenForTest(d) == 0 }, time.Second, time.Millisecond)
}

func TestDecideReturnsProbeError(t *testing.T) {
	ctx := context.Background()
	d, eng := newTestDecider(t)
	boom := errors.New("probe failed")
	eng.getErr = boom

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.Error(t, err)
	assert.True(t, errors.Is(err, boom))
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestWaitUntil(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	WaitUntilForTest(d, 100)

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	var waitErr *WaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(100), waitErr.TimeTick)
	assert.Equal(t, 0, InflightLenForTest(d))

	waited := make(chan error, 1)
	go func() { waited <- waitErr.Wait(ctx) }()

	ObserveTimeTickForTest(d, 99)
	select {
	case err := <-waited:
		t.Fatalf("Wait returned early at tt=99: %v", err)
	case <-time.After(10 * time.Millisecond):
	}

	ObserveTimeTickForTest(d, 100)
	require.NoError(t, <-waited)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	intent.NotAppended()
}

func TestWaitErrorWaitCancelAndClose(t *testing.T) {
	ready := make(chan struct{})
	d, _ := newTestDecider(t, Config{Ready: ready})
	WaitUntilForTest(d, 50)

	_, err := d.Decide(context.Background(), DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
	var waitErr *WaitError
	require.ErrorAs(t, err, &waitErr)

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, waitErr.Wait(cancelCtx), context.Canceled)

	d.Close()
	err = waitErr.Wait(context.Background())
	assert.True(t, errors.Is(err, engine.ErrClosed))
}

func TestWaitUntilAfterTheCheck(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []WriteKind{KindPut, KindDelete} {
		d, _ := newTestDecider(t)

		first, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1), PartitionIDs: []int64{10}})
		require.NoError(t, err)

		secondErr := make(chan error, 1)
		go func() {
			req := DecideRequest{Kind: kind, PKs: int64PKs(1), PartitionIDs: []int64{10}, PartitionID: 10}
			_, err := d.Decide(ctx, req)
			secondErr <- err
		}()
		require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)

		// WaitUntil rises while second is queued behind first.
		WaitUntilForTest(d, 200)
		first.Appended(10)

		var waitErr *WaitError
		require.ErrorAs(t, <-secondErr, &waitErr)
		assert.Equal(t, uint64(200), waitErr.TimeTick)
		// Only first remains in-flight; second aborted its own registration.
		assert.Equal(t, 1, InflightLenForTest(d))
	}
}

func TestSameKeyDecisionsAreSerialized(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	var mu sync.Mutex
	var order []int

	first, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7), PartitionIDs: []int64{10}})
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		second, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7), PartitionIDs: []int64{10}})
		require.NoError(t, err)
		mu.Lock()
		order = append(order, 2)
		mu.Unlock()
		assert.Equal(t, int64PKs(7), second.CompanionDeletePKs())
		second.Appended(20)
	}()

	require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)
	mu.Lock()
	order = append(order, 1)
	mu.Unlock()
	first.Appended(10)

	wg.Wait()
	assert.Equal(t, []int{1, 2}, order)
}

func TestDecideAllPartitionsDelete(t *testing.T) {
	ctx := context.Background()
	d, eng := newTestDecider(t)

	// Seed pk1 in P10 (engine), pk2 in P20 (engine), pk3 in P30 (in-flight), pk4 tombstoned in-flight.
	put1, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 4), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	put1.Appended(10)
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 10, int64PKs(1, 4), nil))

	put2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(2), PartitionIDs: []int64{20}})
	require.NoError(t, err)
	put2.Appended(11)
	require.NoError(t, ObservePartitionForTest(ctx, d, 11, 101, 20, int64PKs(2), nil))

	put3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(3), PartitionIDs: []int64{30}})
	require.NoError(t, err)
	put3.Appended(12)

	// Tombstone pk4 in-flight via AllPartitions KindDelete.
	del4, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(4), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Equal(t, []int{0}, del4.MatchedIndices())
	del4.Appended(13)

	// 1. 0-match AllPartitions Delete: absent pk99 + in-flight tombstoned pk4 -> immediate abort!
	zeroDel, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(4, 99), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Nil(t, zeroDel.MatchedIndices())
	assert.Equal(t, 2, InflightLenForTest(d), "only put3(pk3@12) and del4(pk4@13) stay in-flight; 0-match aborted immediately")
	assert.Panics(t, func() { zeroDel.Appended(14) })

	zeroDel2, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(4, 99), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	zeroDel2.NotAppended()

	// 2. Partial-match AllPartitions Delete across multiple partitions + in-flight + absent + tombstoned:
	//    pk1 (engine P10), pk99 (absent), pk2 (engine P20), pk4 (in-flight tombstoned), pk3 (in-flight P30)
	//    -> matches indices [0, 2, 4].
	partialDel, err := d.Decide(ctx, DecideRequest{
		Kind:        KindDelete,
		PKs:         int64PKs(1, 99, 2, 4, 3),
		PartitionID: common.AllPartitionsID,
	})
	require.NoError(t, err)
	assert.Equal(t, []int{0, 2, 4}, partialDel.MatchedIndices())
	partialDel.Appended(20)
	// commitSubset keeps only matched [1, 2, 3] and drops unmatched [99, 4];
	// remaining entries: put3(pk3@12) + del4(pk4@13) + partialDel(pk1@20, pk2@20, pk3@20) = 5.
	assert.Equal(t, 5, InflightLenForTest(d))

	// 3. Subsequent AllPartitions Delete on [1, 2, 3] sees in-flight KindDelete -> 0-match.
	dupDel, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1, 2, 3), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Nil(t, dupDel.MatchedIndices())
	dupDel.NotAppended()

	// 4. Subsequent KindPut (both Upsert and RejectOnConflict Insert) on [1, 2, 3]
	//    sees in-flight KindDelete shadowing both engine (1, 2) and in-flight KindPut (3).
	rePut, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 2, 3), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	assert.Empty(t, rePut.CompanionDeletePKs())
	rePut.NotAppended()

	reInsert, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1, 2, 3), PartitionIDs: []int64{10}, RejectOnConflict: true})
	require.NoError(t, err)
	assert.Empty(t, reInsert.ConflictIndices())
	reInsert.NotAppended()

	// 5. AllPartitions Delete does not decode engine values (presence-only check, matching KindPut).
	rawVal := []byte{0x01, 0x02}
	require.NoError(t, eng.Write(ctx, []engine.Mutation{{Key: Int64PK(77).Encode(), Value: rawVal}}))
	rawDel, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(77), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Equal(t, []int{0}, rawDel.MatchedIndices())
	rawDel.NotAppended()

	// Observe all committed writes and verify inflight empties completely.
	require.NoError(t, ObservePartitionForTest(ctx, d, 12, 102, 30, int64PKs(3), nil))
	require.NoError(t, ObservePartitionForTest(ctx, d, 13, 0, 0, nil, int64PKs(4)))
	require.NoError(t, ObservePartitionForTest(ctx, d, 20, 0, 0, nil, int64PKs(1, 2, 3)))
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestAllPartitionsDeleteSerializesWithConcurrentInsert(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	// Case 1: Insert holds lock on pk=1; concurrent AllPartitions Delete waits, then sees pk=1 present!
	ins, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(1), PartitionIDs: []int64{10}, RejectOnConflict: true})
	require.NoError(t, err)

	delMatched := make(chan []int, 1)
	go func() {
		delIntent, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1), PartitionID: common.AllPartitionsID})
		if err != nil {
			t.Error(err)
			close(delMatched)
			return
		}
		delMatched <- delIntent.MatchedIndices()
		delIntent.Appended(20)
	}()
	require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)

	ins.Appended(10)
	assert.Equal(t, []int{0}, <-delMatched)

	// Case 2: AllPartitions Delete on existing pk=2 holds lock; concurrent RejectOnConflict Insert
	// waits, then sees KindDelete shadowing engine and succeeds with 0 conflicts!
	put2, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(2), PartitionIDs: []int64{10}})
	require.NoError(t, err)
	put2.Appended(30)
	require.NoError(t, ObservePartitionForTest(ctx, d, 30, 100, 10, int64PKs(2), nil))

	del2, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(2), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	require.Equal(t, []int{0}, del2.MatchedIndices())

	insConflicts := make(chan []int, 1)
	go func() {
		reIns, err := d.Decide(ctx, DecideRequest{Kind: KindPut, PKs: int64PKs(2), PartitionIDs: []int64{20}, RejectOnConflict: true})
		if err != nil {
			t.Error(err)
			close(insConflicts)
			return
		}
		insConflicts <- reIns.ConflictIndices()
		reIns.Appended(41)
	}()
	require.Eventually(t, func() bool { return InflightLenForTest(d) >= 2 }, time.Second, time.Millisecond)

	del2.Appended(40)
	assert.Empty(t, <-insConflicts, "Insert waiting behind AllPartitions Delete must see KindDelete and have zero conflicts")
}

func TestAllPartitionsDeleteWaitsWhenNotReadyOrWaitUntil(t *testing.T) {
	ctx := context.Background()
	ready := make(chan struct{})
	d, _ := newTestDecider(t, Config{Ready: ready})
	WaitUntilForTest(d, 50)

	_, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1), PartitionID: common.AllPartitionsID})
	var waitErr *WaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(50), waitErr.TimeTick)
	assert.Equal(t, 0, InflightLenForTest(d))

	waited := make(chan error, 1)
	go func() { waited <- waitErr.Wait(ctx) }()
	close(ready)
	ObserveTimeTickForTest(d, 50)
	require.NoError(t, <-waited)

	intent, err := d.Decide(ctx, DecideRequest{Kind: KindDelete, PKs: int64PKs(1), PartitionID: common.AllPartitionsID})
	require.NoError(t, err)
	assert.Nil(t, intent.MatchedIndices())
	intent.NotAppended()
}

func TestRejectOnConflictImmediateAbortAndLifecycle(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	// Seed keys 10, 30 into engine via observe.
	seed, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(10, 30), PartitionIDs: []int64{1}, RejectOnConflict: true})
	require.NoError(t, err)
	assert.Empty(t, seed.ConflictIndices())
	assert.Empty(t, seed.CompanionDeletePKs())
	seed.Appended(10)
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 1, int64PKs(10, 30), nil))
	require.Equal(t, 0, InflightLenForTest(d))

	// Put [5, 10, 20, 30, 40] with RejectOnConflict=true -> conflicts at [1, 3], immediately aborted.
	intent, err := d.Decide(ctx, DecideRequest{
		Kind:             KindPut,
		PKs:              int64PKs(5, 10, 20, 30, 40),
		PartitionIDs:     []int64{1},
		RejectOnConflict: true,
	})
	require.NoError(t, err)
	assert.Equal(t, []int{1, 3}, intent.ConflictIndices())
	assert.Empty(t, intent.CompanionDeletePKs())
	assert.Equal(t, 0, InflightLenForTest(d), "conflict rejection must immediately release all PKs via abort()")

	// Appended panics on rejectedConflict intent; NotAppended is a safe no-op once.
	assert.Panics(t, func() { intent.Appended(20) })

	intent2, err := d.Decide(ctx, DecideRequest{
		Kind:             KindPut,
		PKs:              int64PKs(5, 10),
		PartitionIDs:     []int64{1},
		RejectOnConflict: true,
	})
	require.NoError(t, err)
	assert.Equal(t, []int{1}, intent2.ConflictIndices())
	assert.NotPanics(t, func() { intent2.NotAppended() })
	assert.Panics(t, func() { intent2.NotAppended() }, "second resolve must still panic")

	// Non-conflicting key 5 from the rejected batch was NOT persisted and can now succeed.
	okIntent, err := d.Decide(ctx, DecideRequest{
		Kind:             KindPut,
		PKs:              int64PKs(5),
		PartitionIDs:     []int64{1},
		RejectOnConflict: true,
	})
	require.NoError(t, err)
	assert.Empty(t, okIntent.ConflictIndices())
	okIntent.Appended(30)
}

func TestRejectOnConflictInflightDeleteShadowsEngine(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	// Put key 10 in partition 1 and observe into engine.
	seed, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(10), PartitionIDs: []int64{1}})
	require.NoError(t, err)
	seed.Appended(10)
	require.NoError(t, ObservePartitionForTest(ctx, d, 10, 100, 1, int64PKs(10), nil))

	// Single-partition delete of key 10 committed in inflightSet (not yet observed).
	delIntent, err := d.Decide(ctx, DecideRequest{
		Kind:        KindDelete,
		PKs:         int64PKs(10),
		PartitionID: 1,
	})
	require.NoError(t, err)
	require.Equal(t, []int{0}, delIntent.MatchedIndices())
	delIntent.Appended(20)

	// Re-insert key 10 with RejectOnConflict=true before observe runs:
	// KindDelete in inflightSet shadows engine -> zero conflict!
	reinsert, err := d.Decide(ctx, DecideRequest{
		Kind:             KindPut,
		PKs:              int64PKs(10),
		PartitionIDs:     []int64{2},
		RejectOnConflict: true,
	})
	require.NoError(t, err)
	assert.Empty(t, reinsert.ConflictIndices())
	reinsert.Appended(30)
}

func TestRejectOnConflictConcurrentSamePKFIFO(t *testing.T) {
	ctx := context.Background()

	t.Run("writer 1 commits -> writer 2 rejects and releases lock", func(t *testing.T) {
		d, _ := newTestDecider(t)
		w1, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7), PartitionIDs: []int64{1}, RejectOnConflict: true})
		require.NoError(t, err)
		require.Empty(t, w1.ConflictIndices())

		w2Done := make(chan *WriteIntent, 1)
		go func() {
			w2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7), PartitionIDs: []int64{1}, RejectOnConflict: true})
			require.NoError(t, err)
			w2Done <- w2
		}()
		require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)

		w1.Appended(10)
		w2 := <-w2Done
		assert.Equal(t, []int{0}, w2.ConflictIndices())
		assert.Equal(t, 1, InflightLenForTest(d), "only committed w1 remains; w2 aborted immediately")
	})

	t.Run("writer 1 aborts -> writer 2 succeeds", func(t *testing.T) {
		d, _ := newTestDecider(t)
		w1, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7), PartitionIDs: []int64{1}, RejectOnConflict: true})
		require.NoError(t, err)

		w2Done := make(chan *WriteIntent, 1)
		go func() {
			w2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7), PartitionIDs: []int64{1}, RejectOnConflict: true})
			require.NoError(t, err)
			w2Done <- w2
		}()
		require.Eventually(t, func() bool { return InflightLenForTest(d) == 2 }, time.Second, time.Millisecond)

		w1.NotAppended()
		w2 := <-w2Done
		assert.Empty(t, w2.ConflictIndices())
		w2.Appended(20)
		assert.Equal(t, 1, InflightLenForTest(d))
	})
}
