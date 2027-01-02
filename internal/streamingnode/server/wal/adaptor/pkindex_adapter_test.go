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

package adaptor

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func newTestPKIndexAdapter(
	t *testing.T,
	pchannel string,
	stateFn func(string) (snpkindex.VChannelState, bool),
) (*pkIndexWALAdapter, *snpkindex.Recovery) {
	t.Helper()
	ctx := context.Background()
	env := snpkindex.NewFakeEnv(t, t.TempDir())
	rec, err := snpkindex.Recover(ctx, env.Manager, snpkindex.RecoveryParam{
		PChannelConfig: snpkindex.PChannelConfig{
			PChannel:      types.PChannelInfo{Name: pchannel, Term: 1},
			Seed:          10,
			VChannelState: stateFn,
			OnFatal:       func(err error) { t.Errorf("unexpected fatal error: %v", err) },
		},
		Tail: func() snpkindex.WALTailSnapshot { return snpkindex.WALTailSnapshot{} },
	})
	require.NoError(t, err)
	require.NoError(t, rec.Run(ctx))
	t.Cleanup(func() { rec.Close(ctx) })
	return newPKIndexWALAdapter(rec), rec
}

func adapterTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "adapter_test_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
}

func immCreatePKIndexMsg(vchannel string, colID, indexID int64, tt uint64) message.ImmutableMessage {
	return message.NewCreateIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.CreateIndexMessageHeader{
			CollectionId: colID,
			FieldId:      100,
			IndexId:      indexID,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.CreateIndexMessageBody{}).
		MustBuildMutable().
		WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func immDropPKIndexMsg(vchannel string, colID int64, indexIDs []int64, tt uint64) message.ImmutableMessage {
	return message.NewDropIndexMessageBuilderV2().
		WithVChannel(vchannel).
		WithHeader(&message.DropIndexMessageHeader{
			CollectionId: colID,
			IndexIds:     indexIDs,
			IndexType:    common.KVIndexType,
		}).
		WithBody(&message.DropIndexMessageBody{}).
		MustBuildMutable().
		WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func immTimeTickMsg(_ string, tt uint64) message.ImmutableMessage {
	return message.NewTimeTickMessageBuilderV1().
		WithHeader(&message.TimeTickMessageHeader{}).
		WithBody(&msgpb.TimeTickMsg{Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_TimeTick, Timestamp: tt}}).
		WithAllVChannel().
		MustBuildMutable().
		WithTimeTick(tt).
		WithLastConfirmed(walimplstest.NewTestMessageID(int64(tt))).
		IntoImmutableMessage(walimplstest.NewTestMessageID(int64(tt)))
}

func TestPKIndexWALAdapterPendingEnableWaitAndObserveOpen(t *testing.T) {
	const (
		pchannel = "adapter-pending-open-p0"
		vchannel = "adapter-pending-open-p0_1v0"
		colID    = int64(1)
		indexID  = int64(200)
	)
	var mu sync.Mutex
	curState := snpkindex.VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		Schema:      adapterTestSchema(),
	}
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		mu.Lock()
		defer mu.Unlock()
		return curState, true
	})

	ctx := context.Background()
	adapter.OnCreateIndexPending(vchannel, indexID, 50)

	_, ok, err := adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *pendingEnableWaitError
	require.ErrorAs(t, err, &waitErr)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- waitErr.Wait(ctx)
	}()
	select {
	case err := <-waitDone:
		t.Fatalf("Wait returned before observe decided: %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	// Simulate vchannel observe enabling the index at tt=50, then pkindex observe running.
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: indexID, CheckpointTimeTick: 50}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, indexID, 50)); after != nil {
		after(ctx)
	}

	require.NoError(t, <-waitDone)
	target, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, schemapb.DataType_Int64, target.PKDataType)
	assert.NotNil(t, target.Decider)
}

func TestPKIndexWALAdapterPendingEnableWaitAndObserveReject(t *testing.T) {
	const (
		pchannel = "adapter-pending-reject-p0"
		vchannel = "adapter-pending-reject-p0_1v0"
		colID    = int64(1)
		indexID  = int64(200)
	)
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		return snpkindex.VChannelState{
			EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN,
			Schema:      adapterTestSchema(),
		}, true
	})

	ctx := context.Background()
	adapter.OnCreateIndexPending(vchannel, indexID, 50)

	_, ok, err := adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *pendingEnableWaitError
	require.ErrorAs(t, err, &waitErr)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- waitErr.Wait(ctx)
	}()

	// Observe sees CreateIndex at 50 (not enabled) and advances past 50.
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, indexID, 50)); after != nil {
		after(ctx)
	}
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 51))

	require.NoError(t, <-waitDone)
	_, ok, err = adapter.Lookup(vchannel)
	require.NoError(t, err)
	assert.False(t, ok, "rejected CreateIndex must let writes pass through")
}

func TestPKIndexWALAdapterRapidCreateDropCreateBeforeObserve(t *testing.T) {
	const (
		pchannel = "adapter-rapid-recreate-p0"
		vchannel = "adapter-rapid-recreate-p0_1v0"
		colID    = int64(1)
	)
	var mu sync.Mutex
	curState := snpkindex.VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		Schema:      adapterTestSchema(),
	}
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		mu.Lock()
		defer mu.Unlock()
		return curState, true
	})

	ctx := context.Background()
	// 1. Append Create(200, 50) -> Drop(200, 55) -> Create(201, 60) all BEFORE observe sees 50.
	adapter.OnCreateIndexPending(vchannel, 200, 50)
	adapter.OnDropIndexAppended(vchannel, []int64{200}, 55)
	adapter.OnCreateIndexPending(vchannel, 201, 60)

	// Stale DropIndex([200], 56) must NOT clear newer pending Create(201, 60).
	adapter.OnDropIndexAppended(vchannel, []int64{200}, 56)

	_, ok, err := adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *pendingEnableWaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(60), waitErr.tt)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- waitErr.Wait(ctx)
	}()

	// 2. Observe processes CreateIndex(200, 50): idx=200 opens briefly,
	//    WaitObserved(vch, 60) must NOT wake, and a fresh Lookup must hide idx=200 and still wait on 60!
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: 200, CheckpointTimeTick: 50}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, 200, 50)); after != nil {
		after(ctx)
	}
	select {
	case err := <-waitDone:
		t.Fatalf("Wait woke prematurely on dropped index 200: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	_, ok, err = adapter.Lookup(vchannel)
	require.False(t, ok, "dropped index 200 must be hidden from Lookup")
	require.ErrorAs(t, err, &waitErr)

	// 3. Observe processes DropIndex(200, 55) -> CreateIndex(201, 60): wakes waiters and exposes 201.
	mu.Lock()
	curState.PKIndex = nil
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immDropPKIndexMsg(vchannel, colID, []int64{200}, 55)); after != nil {
		after(ctx)
	}
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: 201, CheckpointTimeTick: 60}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, 201, 60)); after != nil {
		after(ctx)
	}

	require.NoError(t, <-waitDone)
	target201, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.NotNil(t, target201.Decider)
}

func TestPKIndexWALAdapterRapidCreateDropWithoutSecondCreateAndBoundedDropMap(t *testing.T) {
	const (
		pchannel = "adapter-drop-bounded-p0"
		vchannel = "adapter-drop-bounded-p0_1v0"
		colID    = int64(1)
	)
	var mu sync.Mutex
	curState := snpkindex.VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		Schema:      adapterTestSchema(),
	}
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		mu.Lock()
		defer mu.Unlock()
		return curState, true
	})
	ctx := context.Background()

	// DropCollection on non-pkindex vchannels must never leak entries into a.dropped.
	for i := 0; i < 10; i++ {
		adapter.OnDropIndexAppended("non-pkindex-vch", nil, uint64(10+i))
	}
	adapter.mu.Lock()
	assert.Empty(t, adapter.dropped)
	adapter.mu.Unlock()

	// Rapid Create(200, 50) -> Drop(200, 55) before observe sees 50.
	adapter.OnCreateIndexPending(vchannel, 200, 50)
	adapter.OnDropIndexAppended(vchannel, []int64{200}, 55)

	// Lookup while idx == nil must NOT clear a.dropped (lastObserved <= 55).
	_, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	assert.False(t, ok)
	adapter.mu.Lock()
	assert.Contains(t, adapter.dropped, vchannel)
	adapter.mu.Unlock()

	// Observe opens 200 at 50 before seeing Drop at 55: Lookup MUST still hide 200!
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: 200, CheckpointTimeTick: 50}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, 200, 50)); after != nil {
		after(ctx)
	}
	_, ok, err = adapter.Lookup(vchannel)
	require.NoError(t, err)
	assert.False(t, ok, "dropped index 200 must remain hidden until lastObserved > 55")

	// Observe detaches 200 at 55 and advances persisted TimeTick to 56 -> lazy prune removes barrier.
	mu.Lock()
	curState.PKIndex = nil
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immDropPKIndexMsg(vchannel, colID, []int64{200}, 55)); after != nil {
		after(ctx)
	}
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 56))
	// Calling OnDropIndexAppended on another non-pkindex vchannel lazily prunes expired dropped entries.
	adapter.OnDropIndexAppended("other-vch", nil, 57)
	adapter.mu.Lock()
	assert.Empty(t, adapter.dropped)
	adapter.mu.Unlock()
}

func TestPKIndexWALAdapterOnPromoteBarrier(t *testing.T) {
	const (
		pchannel = "adapter-promote-p0"
		vchannel = "adapter-promote-p0_1v0"
		colID    = int64(1)
	)
	var mu sync.Mutex
	curState := snpkindex.VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		Schema:      adapterTestSchema(),
	}
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		mu.Lock()
		defer mu.Unlock()
		return curState, true
	})
	ctx := context.Background()

	// Replicated CreateIndex(200, 100) + promotion at 105 before observe reaches 100.
	adapter.OnCreateIndexPending(vchannel, 200, 100)
	adapter.OnPromote(105)

	_, ok, err := adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *pendingEnableWaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, "", waitErr.vchannel)
	assert.Equal(t, uint64(105), waitErr.tt)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- waitErr.Wait(ctx)
	}()

	// Opening index at tt=100 alone must NOT release promoteTT=105 barrier (replicated DML at 102 may follow!).
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: 200, CheckpointTimeTick: 100}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, 200, 100)); after != nil {
		after(ctx)
	}
	select {
	case err := <-waitDone:
		t.Fatalf("promote barrier woke early on OpenIndex before lastObserved > 105: %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	// Advancing lastObserved past 105 releases the promotion barrier and Lookup sees idx=200.
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 106))
	require.NoError(t, <-waitDone)
	target, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.NotNil(t, target.Decider)
}

func TestPKIndexWALAdapterConcurrentLookupNeverBypassesBarriers(t *testing.T) {
	ctx := context.Background()

	t.Run("pending create barrier", func(t *testing.T) {
		const (
			pchannel = "adapter-race-pending-p0"
			vchannel = "adapter-race-pending-p0_1v0"
			colID    = int64(1)
		)
		var mu sync.Mutex
		curState := snpkindex.VChannelState{
			EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
			Schema:      adapterTestSchema(),
		}
		adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
			if vch != vchannel {
				return snpkindex.VChannelState{}, false
			}
			mu.Lock()
			defer mu.Unlock()
			return curState, true
		})

		const (
			writers = 8
			rounds  = 30
		)
		for round := range rounds {
			baseTT := uint64(100 + round*10)
			indexID := int64(200 + round)
			adapter.OnCreateIndexPending(vchannel, indexID, baseTT)

			start := make(chan struct{})
			errs := make(chan error, writers)
			var wg sync.WaitGroup
			for range writers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for range 16 {
						target, ok, err := adapter.Lookup(vchannel)
						if err != nil {
							var waitErr *pendingEnableWaitError
							if !assert.ErrorAs(t, err, &waitErr) {
								errs <- err
								return
							}
							continue
						}
						if !ok || target.Decider == nil {
							errs <- assert.AnError
							return
						}
					}
				}()
			}

			close(start)
			mu.Lock()
			curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: indexID, CheckpointTimeTick: baseTT}
			mu.Unlock()
			if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, indexID, baseTT)); after != nil {
				after(ctx)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err, "concurrent Lookup bypassed pending CreateIndex barrier in round %d", round)
			}

			// Drop the index before the next round so the next CreateIndex opens fresh.
			dropTT := baseTT + 5
			adapter.OnDropIndexAppended(vchannel, []int64{indexID}, dropTT)
			mu.Lock()
			curState.PKIndex = nil
			mu.Unlock()
			if after := rec.ObserveMessage(ctx, immDropPKIndexMsg(vchannel, colID, []int64{indexID}, dropTT)); after != nil {
				after(ctx)
			}
			rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, dropTT+1))
		}
	})

	t.Run("promote barrier", func(t *testing.T) {
		const (
			pchannel = "adapter-race-promote-p0"
			vchannel = "adapter-race-promote-p0_1v0"
			colID    = int64(1)
			indexID  = int64(300)
		)
		var mu sync.Mutex
		curState := snpkindex.VChannelState{
			EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
			Schema:      adapterTestSchema(),
		}
		adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
			if vch != vchannel {
				return snpkindex.VChannelState{}, false
			}
			mu.Lock()
			defer mu.Unlock()
			return curState, true
		})

		adapter.OnPromote(105)
		mu.Lock()
		curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: indexID, CheckpointTimeTick: 100}
		mu.Unlock()
		if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, indexID, 100)); after != nil {
			after(ctx)
		}

		const writers = 8
		start := make(chan struct{})
		errs := make(chan error, writers)
		var wg sync.WaitGroup
		for range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range 32 {
					target, ok, err := adapter.Lookup(vchannel)
					if err != nil {
						var waitErr *pendingEnableWaitError
						if !assert.ErrorAs(t, err, &waitErr) {
							errs <- err
							return
						}
						continue
					}
					if !ok || target.Decider == nil {
						errs <- assert.AnError
						return
					}
				}
			}()
		}
		close(start)
		rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 106))
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err, "concurrent Lookup bypassed promoteTT barrier")
		}
	})
}

func TestPKIndexWALAdapterVolatileTimeTickUnblocksEqualPersistedBarrier(t *testing.T) {
	const (
		pchannel = "adapter-volatile-unblock-p0"
		vchannel = "adapter-volatile-unblock-p0_1v0"
	)
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(string) (snpkindex.VChannelState, bool) {
		return snpkindex.VChannelState{}, false
	})

	ctx := context.Background()
	adapter.OnPromote(100)
	// Persisted TimeTick lands at exactly the promotion barrier tt=100.
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 100))

	_, ok, err := adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *pendingEnableWaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(100), waitErr.tt)

	waitDone := make(chan error, 1)
	go func() { waitDone <- waitErr.Wait(ctx) }()
	select {
	case err := <-waitDone:
		t.Fatalf("Wait woke before volatile TimeTick passed 100: %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	// Next tick on an idle PChannel is volatile; it must unblock WaitObserved and Lookup
	// without advancing persisted LastObserved past 100.
	rec.ObserveVolatileTimeTick(101)
	require.NoError(t, <-waitDone)
	_, ok, err = adapter.Lookup(vchannel)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Equal(t, uint64(100), rec.Manager().LastObserved())
	assert.Equal(t, uint64(101), rec.Manager().ObservedTimeTick())
}

func TestPKIndexWALAdapterObserveBarrierAndStep2To3Fallthrough(t *testing.T) {
	const (
		pchannel = "adapter-barrier-p0"
		vchannel = "adapter-barrier-p0_1v0"
		colID    = int64(1)
		indexID  = int64(300)
	)
	var mu sync.Mutex
	curState := snpkindex.VChannelState{
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER,
		Schema:      adapterTestSchema(),
	}
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		mu.Lock()
		defer mu.Unlock()
		return curState, true
	})
	ctx := context.Background()

	// Non-PKIndex collection must not insert into a.barriers.
	adapter.OnObserveBarrier("non-pkindex-vch", 40)
	adapter.mu.Lock()
	assert.Empty(t, adapter.barriers)
	adapter.mu.Unlock()

	// Step 2 -> Step 3 fallthrough:
	// CreateIndex(300) pending at tt=50, TruncateCollection armed barrier at tt=60.
	adapter.OnCreateIndexPending(vchannel, indexID, 50)
	adapter.OnObserveBarrier(vchannel, 60)

	// Observe opens index 300 at tt=50 (so Step 2 clears pending[vchannel]),
	// but observedTT is still 50 <= 60. Step 2 must NOT early-return: Step 3
	// must still return a wait error waiting strictly for observedTT > 60.
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: indexID, CheckpointTimeTick: 50}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, indexID, 50)); after != nil {
		after(ctx)
	}

	_, ok, err := adapter.Lookup(vchannel)
	require.False(t, ok, "Lookup must fall through Step 2 to Step 3 barrier when observedTT <= barrierTT")
	var waitErr *observeBarrierWaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, vchannel, waitErr.vchannel)
	assert.Equal(t, uint64(60), waitErr.tt)
	assert.Equal(t, "primary key index observe barrier is pending on vchannel "+vchannel, waitErr.Error())

	waitDone := make(chan error, 1)
	go func() { waitDone <- waitErr.Wait(ctx) }()

	// Observe reaches exactly tt=60 (still <= 60): Wait must NOT wake prematurely.
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 60))
	select {
	case err := <-waitDone:
		t.Fatalf("Wait woke prematurely at observedTT==barrierTT (60): %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	// Observe advances strictly past 60 (to 61): Wait wakes and Lookup returns active target.
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 61))
	require.NoError(t, <-waitDone)
	target, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.NotNil(t, target.Decider)

	// Barrier entry was lazily pruned by Lookup.
	adapter.mu.Lock()
	assert.Empty(t, adapter.barriers)
	adapter.mu.Unlock()

	// OnDropIndexAppended prunes expired barriers and drop-all clears matching barrier.
	adapter.OnObserveBarrier(vchannel, 70)
	adapter.mu.Lock()
	assert.Equal(t, uint64(70), adapter.barriers[vchannel])
	adapter.mu.Unlock()
	adapter.OnDropIndexAppended(vchannel, nil, 75)
	adapter.mu.Lock()
	assert.Empty(t, adapter.barriers)
	adapter.mu.Unlock()
}

func TestPKIndexWALAdapterBackfillingAndDeferredSecondaryActivation(t *testing.T) {
	const (
		pchannel = "adapter-backfill-p0"
		vchannel = "adapter-backfill-p0_1v0"
		colID    = int64(1)
		indexID  = int64(400)
	)
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		return snpkindex.VChannelState{Schema: adapterTestSchema()}, true
	})
	ctx := context.Background()

	// 1. OnBackfillPrepared arms Backfilling target immediately before observe catches up.
	adapter.OnBackfillPrepared(vchannel, indexID, 50)
	target, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, target.Backfilling)
	assert.Nil(t, target.Decider)

	// 2. Pin set by observe keeps Backfilling active even after observedTT > 50.
	rec.Manager().SetBackfillPin(vchannel, snpkindex.BackfillPin{
		CollectionID: colID,
		IndexID:      indexID,
		CutTimeTick:  50,
	})
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 60))
	target, ok, err = adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, target.Backfilling)
	assert.Nil(t, target.Decider)

	// 3. Deferred CDC secondary activation: ActivateTimeTick=70 recorded on pin
	//    while observedTT advances to 100 (> 70). Lookup MUST return
	//    deferredActivationWaitError whose Wait blocks (no busy spin!) until
	//    promotion or pin removal.
	require.True(t, rec.Manager().SetBackfillPinActivateTimeTick(vchannel, indexID, 70))
	rec.ObserveMessage(ctx, immTimeTickMsg(pchannel, 100))

	_, ok, err = adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *deferredActivationWaitError
	require.ErrorAs(t, err, &waitErr)
	assert.Equal(t, uint64(70), waitErr.tt)

	waitDone := make(chan error, 1)
	go func() { waitDone <- waitErr.Wait(ctx) }()
	select {
	case werr := <-waitDone:
		t.Fatalf("WaitBackfillActivation woke prematurely while pin was still deferred: %v", werr)
	case <-time.After(20 * time.Millisecond):
	}

	// Open and promote backfilling index -> wakes WaitBackfillActivation immediately!
	_, err = rec.Manager().OpenBackfillIndex(ctx, snpkindex.IndexSpec{
		VChannel:       vchannel,
		CollectionID:   colID,
		IndexID:        indexID,
		PKDataType:     schemapb.DataType_Int64,
		EnableTimeTick: 50,
	})
	require.NoError(t, err)
	_, err = rec.Manager().PromoteBackfillIndex(ctx, vchannel, indexID, 70)
	require.NoError(t, err)

	require.NoError(t, <-waitDone)
	target, ok, err = adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)
	assert.False(t, target.Backfilling)
	assert.NotNil(t, target.Decider)

	// 4. OnDropIndexAppended clears backfilling state cleanly.
	const vch2 = "adapter-backfill-p0_2v0"
	adapter.OnBackfillPrepared(vch2, 401, 110)
	adapter.OnDropIndexAppended(vch2, []int64{401}, 115)
	_, ok, err = adapter.Lookup(vch2)
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestPKIndexWALAdapterConcurrentLookupVsPromoteDeferredActivationNeverBypassesDecider(t *testing.T) {
	const (
		pchannel = "adapter-race-deferred-p0"
		vchannel = "adapter-race-deferred-p0_1v0"
		colID    = int64(1)
	)
	adapter, rec := newTestPKIndexAdapter(t, pchannel, func(vch string) (snpkindex.VChannelState, bool) {
		if vch != vchannel {
			return snpkindex.VChannelState{}, false
		}
		return snpkindex.VChannelState{Schema: adapterTestSchema()}, true
	})
	ctx := context.Background()

	const (
		writers = 8
		rounds  = 30
	)
	for round := range rounds {
		cutTT := uint64(100 + round*20)
		actTT := cutTT + 5
		indexID := int64(500 + round)

		rec.Manager().SetBackfillPin(vchannel, snpkindex.BackfillPin{
			CollectionID:     colID,
			IndexID:          indexID,
			CutTimeTick:      cutTT,
			ActivateTimeTick: actTT,
		})
		_, err := rec.Manager().OpenBackfillIndex(ctx, snpkindex.IndexSpec{
			VChannel:       vchannel,
			CollectionID:   colID,
			IndexID:        indexID,
			PKDataType:     schemapb.DataType_Int64,
			EnableTimeTick: cutTT,
		})
		require.NoError(t, err)

		start := make(chan struct{})
		errs := make(chan error, writers)
		var wg sync.WaitGroup
		for range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range 64 {
					target, ok, err := adapter.Lookup(vchannel)
					if err != nil {
						var waitErr *deferredActivationWaitError
						if !assert.ErrorAs(t, err, &waitErr) {
							errs <- err
							return
						}
						continue
					}
					if !ok || target.Backfilling || target.Decider == nil {
						errs <- assert.AnError
						return
					}
				}
			}()
		}

		close(start)
		_, err = rec.Manager().PromoteBackfillIndex(ctx, vchannel, indexID, actTT)
		require.NoError(t, err)
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err, "concurrent Lookup bypassed Decider during deferred CDC secondary promotion in round %d", round)
		}

		// Clean up promoted index before next round.
		require.NoError(t, rec.Manager().DropIndex(ctx, vchannel, indexID))
	}
}
