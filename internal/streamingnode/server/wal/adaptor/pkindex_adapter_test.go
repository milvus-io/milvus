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
	return newPKIndexWALAdapter(rec, func(err error) { t.Errorf("unexpected adapter fatal: %v", err) }), rec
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
			IndexType:    common.PrimaryKeyIndexType,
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
			IndexType:    common.PrimaryKeyIndexType,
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
		EverWritten: streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_UNKNOWN,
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
	adapter.OnCreateIndexAppended(ctx, vchannel, colID, indexID, schemapb.DataType_Int64, 50, curState.EverWritten)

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
	curState.EverWritten = streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER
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
	adapter.OnCreateIndexAppended(ctx, vchannel, colID, indexID, schemapb.DataType_Int64, 50,
		streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_WRITTEN)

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
	// 1. CreateIndex(200, tt=50) opens immediately on NEVER.
	adapter.OnCreateIndexAppended(ctx, vchannel, colID, 200, schemapb.DataType_Int64, 50,
		streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER)
	target200, ok, err := adapter.Lookup(vchannel)
	require.NoError(t, err)
	require.True(t, ok)

	// 2. DropIndex(200, tt=55) hides 200 immediately before observe detaches it.
	adapter.OnDropIndexAppended(vchannel, []int64{200})
	_, ok, err = adapter.Lookup(vchannel)
	require.NoError(t, err)
	assert.False(t, ok)

	// 3. CreateIndex(201, tt=60) before observe detaches 200 must defer to pending wait.
	adapter.OnCreateIndexAppended(ctx, vchannel, colID, 201, schemapb.DataType_Int64, 60,
		streamingpb.VChannelWriteHistory_VCHANNEL_WRITE_HISTORY_NEVER)
	_, ok, err = adapter.Lookup(vchannel)
	require.False(t, ok)
	var waitErr *pendingEnableWaitError
	require.ErrorAs(t, err, &waitErr)

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- waitErr.Wait(ctx)
	}()
	// WaitObserved must NOT wake prematurely on the old index 200 (EnableTimeTick=50 < 60).
	select {
	case err := <-waitDone:
		t.Fatalf("Wait returned prematurely while old index 200 is still attached: %v", err)
	case <-time.After(15 * time.Millisecond):
	}

	// 4. Observe processes CreateIndex(200, 50) -> DropIndex(200, 55) -> CreateIndex(201, 60).
	mu.Lock()
	curState.PKIndex = &streamingpb.PKIndexOfVChannel{IndexId: 200, CheckpointTimeTick: 50}
	mu.Unlock()
	if after := rec.ObserveMessage(ctx, immCreatePKIndexMsg(vchannel, colID, 200, 50)); after != nil {
		after(ctx)
	}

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
	assert.NotSame(t, target200.Decider, target201.Decider, "Lookup must return the newly opened index 201")
}
