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

package walsummary

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestUpsertTxnSummaryRequiresEveryInsertedResult(t *testing.T) {
	for _, complete := range []bool{false, true} {
		txnCtx := message.TxnContext{TxnID: 1}
		begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(1).IntoImmutableMessage(rmq.NewRmqID(1))
		builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
		result := &messagespb.IdempotentInsertResult{RowOffsets: []uint32{0}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}}
		upsert := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{}).WithBody(&message.UpsertMessageBody{Rows: &message.InsertRows{PrimaryKeys: result.Ids, RequestRowMapping: &messagespb.RequestRowMapping{RowOffsets: result.RowOffsets}}}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(2).IntoImmutableMessage(rmq.NewRmqID(2))
		builder.Add(upsert)
		header := &message.InsertMessageHeader{CollectionId: 1}
		if complete {
			message.SetInsertHeaderIdempotentInsertResult(header, result)
		}
		insert := message.NewInsertMessageBuilderV1().WithVChannel("v1").WithHeader(header).WithBody(&msgpb.InsertRequest{}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(3).IntoImmutableMessage(rmq.NewRmqID(3))
		builder.Add(insert)
		commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("key").WithHeader(&message.CommitTxnMessageHeader{BodyCnt: 2}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(4).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(4))
		txnMsg, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
		require.NoError(t, err)
		keys, fact, err := insertSummaryOf(context.Background(), txnMsg)
		require.NoError(t, err)
		require.NotNil(t, fact)
		if complete {
			require.Equal(t, "key", keys.GetKey())
			require.Len(t, fact.GetIds().GetIntId().GetData(), 2)
		} else {
			require.Empty(t, keys.GetKey())
			require.Nil(t, fact.GetIds())
		}
	}
}

func TestUpsertSummaryRejectsMalformedMetadataWithoutProgress(t *testing.T) {
	base := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("bad-metadata").WithHeader(&message.UpsertMessageHeader{}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
	raw := message.WithTestMessageBody(base, []byte{0xff}).WithTimeTick(100).WithLastConfirmed(rmq.NewRmqID(90)).IntoImmutableMessage(rmq.NewRmqID(100))
	_, _, _, err := insertResultOf(context.Background(), raw)
	require.Error(t, err)
	manager, _ := newTestManagerWithStore(t)
	require.NoError(t, manager.Restore(context.Background()))
	manager.InitLastAcked(50)
	manager.ObserveMessage(context.Background(), raw)
	require.Error(t, manager.terminalErr)
	require.Equal(t, uint64(50), manager.LastAcked())
	require.Empty(t, manager.pending)
}

func TestUpsertSummaryPersistsBothEffectsAtOnePosition(t *testing.T) {
	ctx := context.Background()
	manager, store := newTestManagerWithStore(t)
	require.NoError(t, manager.Restore(ctx))
	manager.InitLastAcked(50)
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	raw := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("replace-7").
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1, DeleteRows: 1}).
		WithBody(&message.UpsertMessageBody{Rows: &message.InsertRows{PrimaryKeys: ids, RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1}}}, RequestRowMapping: &messagespb.RequestRowMapping{RowOffsets: []uint32{2}}}, DeleteEffects: []*messagespb.UpsertDeleteEffect{{KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: ids}, Scope: &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}}}}}).MustBuildMutable().WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(90)).IntoImmutableMessage(walimplstest.NewTestMessageID(100))
	manager.ObserveMessage(ctx, raw)
	require.Equal(t, uint64(50), manager.LastAcked(), "Summary persistence independently pins the recovery prefix")
	require.NoError(t, persistSummary(ctx, manager))
	require.Equal(t, uint64(100), manager.LastAcked())
	require.Len(t, manager.Manifest().GetChunks(), 1)

	// Read the existing chunk format directly, then reopen under a new term.
	sections, _, err := store.ReadChunk(ctx, 0, 1)
	require.NoError(t, err)
	require.Len(t, sections["v1"].Inserts, 1)
	require.Len(t, sections["v1"].Idempotency, 1)
	recovered := newTestManager(t, nextTermStore(store), 1<<30)
	require.NoError(t, recovered.Restore(ctx))
	retained, err := recovered.ReadIdempotencyEntries(ctx, "v1", 0, 100)
	require.NoError(t, err)
	require.Len(t, retained.Inserts, 1)
	require.Equal(t, uint64(100), retained.Inserts[0].GetSourceTimetick())
	require.True(t, proto.Equal(messageIDProto(raw.MessageID()), retained.Inserts[0].GetSourceMessageId()))
	require.True(t, proto.Equal(messageIDProto(raw.LastConfirmedMessageID()), retained.Inserts[0].GetLastConfirmedMessageId()))
	require.True(t, proto.Equal(ids, retained.Inserts[0].GetIds()))
	require.Len(t, retained.Idempotency, 1)
	require.Equal(t, "replace-7", retained.Idempotency[0].GetKey())
	require.Equal(t, []uint32{2}, retained.Idempotency[0].GetRowOffsets())
	transforms, err := recovered.ReadTransform(ctx, "v1", 0, 100, ReadLimits{})
	require.NoError(t, err)
	require.Len(t, transforms.Entries, 1)
	require.Equal(t, raw.TimeTick(), transforms.Entries[0].GetTimeTick())
	blocks := transforms.Entries[0].GetDelete().GetBlocks()
	require.Len(t, blocks, 1)
	require.Equal(t, int64(-1), blocks[0].GetPartitionId())
	require.True(t, proto.Equal(ids, blocks[0].GetPrimaryKeys()))
}

func TestInsertV2SummaryRestoresOriginalResult(t *testing.T) {
	ctx := t.Context()
	manager, store := newTestManagerWithStore(t)
	require.NoError(t, manager.Restore(ctx))
	manager.InitLastAcked(50)
	ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}}
	original := message.NewInsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("insert-7").
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1}).
		WithBody(&message.InsertMessageBody{Rows: &message.InsertRows{PrimaryKeys: ids, RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1}}}, RequestRowMapping: &messagespb.RequestRowMapping{RowOffsets: []uint32{2}}}}).
		MustBuildMutable().WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(90)).IntoImmutableMessage(walimplstest.NewTestMessageID(100))
	manager.ObserveMessage(ctx, original)
	require.NoError(t, persistSummary(ctx, manager))
	recovered := newTestManager(t, nextTermStore(store), 1<<30)
	require.NoError(t, recovered.Restore(ctx))
	retained, err := recovered.ReadIdempotencyEntries(ctx, "v1", 0, 100)
	require.NoError(t, err)
	require.Len(t, retained.Inserts, 1)
	require.Equal(t, uint64(100), retained.Inserts[0].GetSourceTimetick())
	require.True(t, proto.Equal(messageIDProto(original.MessageID()), retained.Inserts[0].GetSourceMessageId()))
	require.True(t, proto.Equal(messageIDProto(original.LastConfirmedMessageID()), retained.Inserts[0].GetLastConfirmedMessageId()))
	require.True(t, proto.Equal(ids, retained.Inserts[0].GetIds()))
	require.Len(t, retained.Idempotency, 1)
	require.Equal(t, "insert-7", retained.Idempotency[0].GetKey())
	require.Equal(t, []uint32{2}, retained.Idempotency[0].GetRowOffsets())
	transforms, err := recovered.ReadTransform(ctx, "v1", 0, 100, ReadLimits{})
	require.NoError(t, err)
	require.Empty(t, transforms.Entries)
}

func TestReplicatedRowWriteSummaryRestoresOriginalResult(t *testing.T) {
	for _, upsert := range []bool{false, true} {
		t.Run(fmt.Sprint(upsert), func(t *testing.T) {
			ctx := t.Context()
			manager, store := newTestManagerWithStore(t)
			require.NoError(t, manager.Restore(ctx))
			manager.InitLastAcked(50)
			rows := &message.InsertRows{
				PrimaryKeys:       &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{7}}}},
				RowIdsEncoding:    &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1}}},
				RequestRowMapping: &messagespb.RequestRowMapping{RowOffsets: []uint32{2}},
			}
			var msg message.MutableMessage
			if upsert {
				msg = message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("source-key").WithHeader(&message.UpsertMessageHeader{CollectionId: 1}).WithBody(&message.UpsertMessageBody{Rows: rows}).MustBuildMutable()
			} else {
				msg = message.NewInsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("source-key").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1}).WithBody(&message.InsertMessageBody{Rows: rows}).MustBuildMutable()
			}
			msg = msg.WithReplicateHeader(&message.ReplicateHeader{ClusterID: "source", VChannel: "v1", TimeTick: 10, MessageID: walimplstest.NewTestMessageID(10), LastConfirmedMessageID: walimplstest.NewTestMessageID(9)})
			manager.ObserveMessage(ctx, msg.WithTimeTick(100).WithLastConfirmed(walimplstest.NewTestMessageID(90)).IntoImmutableMessage(walimplstest.NewTestMessageID(100)))
			require.NoError(t, persistSummary(ctx, manager))
			recovered := newTestManager(t, nextTermStore(store), 1<<30)
			require.NoError(t, recovered.Restore(ctx))
			retained, err := recovered.ReadIdempotencyEntries(ctx, "v1", 0, 100)
			require.NoError(t, err)
			require.Len(t, retained.Idempotency, 1)
			require.Equal(t, "source-key", retained.Idempotency[0].GetKey())
			require.Equal(t, []uint32{2}, retained.Idempotency[0].GetRowOffsets())
			require.Len(t, retained.Inserts, 1)
			require.Equal(t, []int64{7}, retained.Inserts[0].GetIds().GetIntId().GetData())
		})
	}
}

func TestSummaryDeleteEffectReadFailureDoesNotPublishCoverage(t *testing.T) {
	var fatal error
	manager := NewManager(ManagerConfig{OnFatal: func(err error) { fatal = err }})
	manager.InitLastAcked(10)
	injected := merr.Wrap(merr.ErrIoPermissionDenied, "delete effects denied")
	// Unlike result decoding, this runs for keyless writes too.
	patch := mockey.Mock(messageutil.RangeDeleteEffects).Return(injected).Build()
	defer patch.UnPatch()
	raw := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{DeleteRows: 1}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable().WithTimeTick(20).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(20))
	manager.ObserveMessage(t.Context(), raw)
	require.ErrorIs(t, fatal, injected)
	require.Empty(t, manager.pending)
	require.EqualValues(t, 10, manager.LastAcked())
	require.Less(t, manager.readableThrough, uint64(20))
	require.Less(t, manager.lastObserved, uint64(20))
	for _, size := range []int{0, 1024} {
		snapshot, err := manager.ReadIdempotencyRecovery(t.Context(), idempotencyview.RetentionConfig{MaxSize: size}, time.Now())
		require.ErrorIs(t, err, injected)
		require.Nil(t, snapshot, "a failed Summary cannot publish a partial recovery snapshot")
	}
}

func BenchmarkUpsertSummaryDeleteEffects(b *testing.B) {
	const count = 100000
	keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: make([]int64, count)}}}
	rowIDs := make([]int64, count)
	for i := range rowIDs {
		rowIDs[i] = int64(i + 1)
		keys.GetIntId().Data[i] = int64(i % 50000)
	}
	raw := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, DeleteRows: count}).WithBody(&message.UpsertMessageBody{
		Rows:          &message.InsertRows{PrimaryKeys: keys, RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}}},
		DeleteEffects: []*messagespb.UpsertDeleteEffect{{Scope: &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}}, KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: keys}}},
	}).MustBuildMutable().WithTimeTick(100).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(100))
	// Measure conversion with a warm projection, independently of column decode.
	if _, err := message.ReadInsertOrUpsertProjection(b.Context(), raw); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		manager := NewManager(ManagerConfig{})
		manager.ObserveMessage(b.Context(), raw)
		if manager.terminalErr != nil || len(manager.pending) != 1 {
			b.Fatalf("Summary did not stage the replacement: %v", manager.terminalErr)
		}
	}
}

func TestSummaryReadsOnlyNeededPayloads(t *testing.T) {
	for _, test := range []struct {
		name                        string
		key                         string
		deletes                     uint64
		restored, durable, readable uint64
		terminal, wantDecode        bool
	}{
		{name: "keyless insert fact"},
		{name: "keyed result needed", key: "key", wantDecode: true},
		{name: "keyless delete needed", deletes: 1, wantDecode: true},
		{name: "restored and dispatched", key: "key", deletes: 1, restored: 100, readable: 100},
		{name: "durable and dispatched", key: "key", deletes: 1, durable: 100, readable: 100},
		{name: "restored still needs dispatch", deletes: 1, restored: 100, readable: 50, wantDecode: true},
		{name: "dispatched still needs staging", key: "key", deletes: 1, readable: 100, wantDecode: true},
		{name: "already terminal", key: "key", deletes: 1, terminal: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			manager, _ := newTestManagerWithStore(t)
			manager.restoredTimeTick, manager.readableThrough = test.restored, test.readable
			manager.durableFrontiers["v1"] = test.durable
			injected := merr.Wrap(merr.ErrIoPermissionDenied, "payload cannot be decrypted")
			if test.terminal {
				manager.terminalErr = injected
			}
			fatal := 0
			manager.cfg.OnFatal = func(err error) { require.ErrorIs(t, err, injected); fatal++ }
			raw := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey(message.IdempotencyKey(test.key)).
				WithHeader(&message.UpsertMessageHeader{CollectionId: 1, DeleteRows: test.deletes}).WithBody(&message.UpsertMessageBody{}).
				MustBuildMutable().WithTimeTick(100).WithLastConfirmed(rmq.NewRmqID(90)).IntoImmutableMessage(rmq.NewRmqID(100))
			patch := mockey.Mock(message.ReadInsertOrUpsertProjection).Return((*message.InsertOrUpsertProjection)(nil), injected).Build()
			defer patch.UnPatch()
			manager.ObserveMessage(t.Context(), raw)
			if test.wantDecode {
				require.Positive(t, patch.Times())
				require.ErrorIs(t, manager.terminalErr, injected)
				require.Equal(t, 1, fatal)
				require.Empty(t, manager.pending)
			} else {
				require.Zero(t, patch.Times())
				require.Zero(t, fatal)
				if test.name == "keyless insert fact" {
					require.Len(t, manager.pending, 1)
					require.NotNil(t, manager.pending[0].insert)
					require.Nil(t, manager.pending[0].insert.Ids)
					require.Empty(t, manager.pending[0].idempotency.Key)
					require.EqualValues(t, 100, manager.readableThrough)
				}
			}
		})
	}
}

func TestSummaryKeylessTxnSkipsBodyResults(t *testing.T) {
	txnCtx := message.TxnContext{TxnID: 1}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(1).IntoImmutableMessage(rmq.NewRmqID(1))
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	body := message.NewInsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("body-key").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1}).WithBody(&message.InsertMessageBody{}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(2).IntoImmutableMessage(rmq.NewRmqID(2))
	builder.Add(body)
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CommitTxnMessageHeader{BodyCnt: 1}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable().WithTxnContext(txnCtx).WithTimeTick(3).WithLastConfirmed(rmq.NewRmqID(1)).IntoImmutableMessage(rmq.NewRmqID(3))
	txnMsg, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).Return((*message.InsertOrUpsertProjection)(nil), merr.ErrIoPermissionDenied).Build()
	defer patch.UnPatch()
	keys, fact, err := insertSummaryOf(t.Context(), txnMsg)
	require.NoError(t, err)
	require.NotNil(t, fact)
	require.Nil(t, fact.Ids)
	require.Empty(t, keys.Key)
	require.Zero(t, patch.Times())
	_, _, hasInsert, err := insertResultOf(t.Context(), body)
	require.True(t, hasInsert)
	require.ErrorIs(t, err, merr.ErrIoPermissionDenied, "a standalone keyed body still needs its result")
}

func TestSummaryRechecksCoverageAfterUnlockedDecode(t *testing.T) {
	manager, _ := newTestManagerWithStore(t)
	manager.readableThrough = 100
	manager.cfg.OnFatal = func(error) { t.Fatal("covered decode failure must not disable WAL") }
	raw := message.NewInsertMessageBuilderV2().WithVChannel("v1").WithIdempotencyKey("key").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1}).WithBody(&message.InsertMessageBody{}).MustBuildMutable().WithTimeTick(100).WithLastConfirmed(rmq.NewRmqID(90)).IntoImmutableMessage(rmq.NewRmqID(100))
	patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(context.Context, message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
		// A background publication covers this message while decryption is in
		// flight. Taking the lock also proves decoding does not hold it.
		manager.mu.Lock()
		manager.durableFrontiers["v1"] = 100
		manager.mu.Unlock()
		return nil, merr.ErrIoPermissionDenied
	}).Build()
	defer patch.UnPatch()
	manager.ObserveMessage(t.Context(), raw)
	require.Equal(t, 1, patch.Times())
	require.NoError(t, manager.terminalErr)
	require.Empty(t, manager.pending)
	require.EqualValues(t, 100, manager.lastObserved)
}

func TestCanceledDeleteProjectionCanRetry(t *testing.T) {
	manager := NewManager(ManagerConfig{OnFatal: func(error) { t.Fatal("cancellation must not report a terminal error") }})
	raw := newTestDeleteMessage(t, "v1", 20, 10, 1)
	func() {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		defer mockey.Mock(messageutil.RangeDeleteEffects).To(func(context.Context, message.ImmutableMessage, func(int64, *schemapb.IDs)) error {
			cancel()
			return merr.ErrIoPermissionDenied
		}).Build().UnPatch()
		require.ErrorIs(t, manager.ObserveForRecovery(ctx, raw), context.Canceled)
		manager.ObserveMessage(ctx, raw)
	}()
	require.NoError(t, manager.terminalErr)
	require.Empty(t, manager.pending)
	require.Zero(t, manager.readableThrough)
	require.NoError(t, manager.ObserveForRecovery(t.Context(), raw))
	require.Len(t, manager.pending, 1)
	require.EqualValues(t, 20, manager.readableThrough)
}
