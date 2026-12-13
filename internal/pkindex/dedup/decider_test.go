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
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/engine"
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
	intent, err := d.Decide(context.Background(), DecideRequest{PKs: int64PKs(ids...)})
	require.NoError(t, err)
	return intent, intent.CompanionDeletePKs()
}

func requireSegment(t *testing.T, eng *MemoryEngine, id int64, want int64) {
	t.Helper()
	values, err := eng.MultiGet(context.Background(), [][]byte{Int64PK(id).Encode()})
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.NotNil(t, values[0])
	entry, err := codec.DecodePKEntry(values[0])
	require.NoError(t, err)
	require.Equal(t, want, entry.SegmentID)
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

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2)})
	require.NoError(t, err)
	assert.Empty(t, intent.CompanionDeletePKs())
	intent.Appended(10)

	// Before observe applies tt=10, the in-flight set answers for keys 1 and 2.
	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(2, 3)})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(2), intent2.CompanionDeletePKs())
	intent2.Appended(20)

	// After observe applies both writes, the engine answers and the in-flight set is empty.
	require.NoError(t, ObserveForTest(ctx, d, 10, 100, int64PKs(1, 2), nil))
	require.NoError(t, ObserveForTest(ctx, d, 20, 101, int64PKs(2, 3), int64PKs(2)))
	assert.Equal(t, 0, InflightLenForTest(d))

	intent3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1, 2, 3, 4)})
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

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.NotAppended()
	assert.Equal(t, 0, InflightLenForTest(d))

	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	assert.Empty(t, intent2.CompanionDeletePKs())
	intent2.NotAppended()
}

func TestAutocommitInsertInDoubt(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.InDoubt(50)

	// Until observe passes 50, key 1 counts as present.
	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1), intent2.CompanionDeletePKs())
	intent2.NotAppended()

	// TimeTick 49 does not clear it; TimeTick 50 does.
	ObserveTimeTickForTest(d, 49)
	assert.Equal(t, 1, InflightLenForTest(d))
	ObserveTimeTickForTest(d, 50)
	assert.Equal(t, 0, InflightLenForTest(d))

	intent3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	assert.Empty(t, intent3.CompanionDeletePKs())
	intent3.NotAppended()
}

func TestInDoubtBelowObserved(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	ObserveTimeTickForTest(d, 100)
	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.InDoubt(90)
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestInDoubtZeroTimeTickPanics(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	assert.Panics(t, func() { intent.InDoubt(0) })
}

func TestInsertAfterAnUnregisteredDelete(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.Appended(10)
	require.NoError(t, ObserveForTest(ctx, d, 10, 100, int64PKs(1), nil))

	// Autocommit delete bypasses Decide; until observe applies it, a later
	// insert still sees key 1 in the engine and gets a harmless companion delete.
	intent2, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	assert.Equal(t, int64PKs(1), intent2.CompanionDeletePKs())
	intent2.NotAppended()

	// Once observe applies the delete, the engine removes key 1.
	require.NoError(t, ObserveForTest(ctx, d, 20, 0, nil, int64PKs(1)))
	intent3, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	assert.Empty(t, intent3.CompanionDeletePKs())
	intent3.NotAppended()
}

func TestIntentResolvedOnce(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.NotAppended()
	assert.Panics(t, func() { intent.Appended(10) })
	assert.Panics(t, func() { intent.NotAppended() })
}

func TestNotReadyWaits(t *testing.T) {
	ctx := context.Background()
	ready := make(chan struct{})
	d, _ := newTestDecider(t, Config{Ready: ready})

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	var waitErr *WaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(0), waitErr.TimeTick)
	assert.Equal(t, 0, InflightLenForTest(d))

	waited := make(chan error, 1)
	go func() { waited <- waitErr.Wait(ctx) }()

	close(ready)
	require.NoError(t, <-waited)

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.NotAppended()
}

func TestDecideAfterClose(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	d.Close()

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.Error(t, err)
	assert.True(t, errors.Is(err, engine.ErrClosed))
}

func TestDecideReturnsProbeError(t *testing.T) {
	ctx := context.Background()
	d, eng := newTestDecider(t)
	boom := errors.New("probe failed")
	eng.getErr = boom

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.Error(t, err)
	assert.True(t, errors.Is(err, boom))
	assert.Equal(t, 0, InflightLenForTest(d))
}

func TestWaitUntil(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)
	WaitUntilForTest(d, 100)

	_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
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

	intent, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)
	intent.NotAppended()
}

func TestWaitErrorWaitCancelAndClose(t *testing.T) {
	ready := make(chan struct{})
	d, _ := newTestDecider(t, Config{Ready: ready})
	WaitUntilForTest(d, 50)

	_, err := d.Decide(context.Background(), DecideRequest{PKs: int64PKs(1)})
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
	d, _ := newTestDecider(t)

	first, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
	require.NoError(t, err)

	secondErr := make(chan error, 1)
	go func() {
		_, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(1)})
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

func TestSameKeyDecisionsAreSerialized(t *testing.T) {
	ctx := context.Background()
	d, _ := newTestDecider(t)

	var mu sync.Mutex
	var order []int

	first, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7)})
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		second, err := d.Decide(ctx, DecideRequest{PKs: int64PKs(7)})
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
