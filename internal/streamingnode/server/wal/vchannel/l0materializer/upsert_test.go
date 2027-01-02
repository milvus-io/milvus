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

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

func walUpsert(tt uint64) message.ImmutableMessage {
	return message.NewUpsertMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1, DeleteRows: 1}).
		WithBody(upsertfixture.Body(&msgpb.InsertRequest{Version: msgpb.InsertDataVersion_ColumnBased, CollectionID: 1, PartitionID: 10, NumRows: 1, FieldsData: []*schemapb.FieldData{{
			FieldId: 101, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: 32768, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, 32768)}},
			}},
		}}}, &msgpb.DeleteRequest{CollectionID: 1, PartitionID: -1, NumRows: 1, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"key"}}}}})).MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
}

func TestUpsertChargesOnlyDeletes(t *testing.T) {
	for _, transaction := range []bool{false, true} {
		name := "autocommit"
		if transaction {
			name = "transaction"
		}
		t.Run(name, func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 0)
			m.materializeMaxBytes = 4096
			upsert := walUpsert(100)
			raw := upsert
			if transaction {
				raw = walTxn(t, upsert)
			}
			tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			owner := tracker.Track(raw)
			summary := m.reader.(*walsummary.Manager)
			summary.ObserveMessage(t.Context(), raw)
			m.ObserveMessage(raw)
			owner.Release()
			require.Greater(t, raw.EstimateSize(), 4096)
			stats := summary.TransformStats("v1", 0, raw.TimeTick())
			require.Positive(t, stats.Bytes)
			require.Less(t, stats.Bytes, m.materializeMaxBytes)
			require.Empty(t, *tasks)
			require.Zero(t, tracker.Pending())
			require.Empty(t, m.pendingFlushes)
			m.RequestBacklogThrough(raw.TimeTick())
			require.Len(t, *tasks, 1)
			require.NoError(t, (*tasks)[0].Execute(context.Background()))
			require.Equal(t, raw.TimeTick(), tracker.CompletedPoint().TimeTick)
			require.Len(t, *batches, 1)
			entry := (*batches)[0].Entries[0]
			require.Equal(t, raw.TimeTick(), entry.GetTimeTick())
			require.Equal(t, int64(-1), entry.GetDelete().GetBlocks()[0].GetPartitionId())
			require.Equal(t, []string{"key"}, entry.GetDelete().GetBlocks()[0].GetPrimaryKeys().GetStrId().GetData())
			require.Empty(t, m.pendingFlushes)
		})
	}
}

func TestSummaryReaderMaterializerConsumesUpsert(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	raw := walTxn(t, walUpsert(100))
	summary := m.reader.(*walsummary.Manager)
	summary.ObserveMessage(context.Background(), raw)
	m.ObserveMessage(raw)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(context.Background()))
	require.Equal(t, raw.TimeTick(), m.MaterializedTimeTick())
	require.Len(t, *batches, 1)
	entry := (*batches)[0].Entries[0]
	require.Equal(t, raw.TimeTick(), entry.GetTimeTick())
	require.Equal(t, []string{"key"}, entry.GetDelete().GetBlocks()[0].GetPrimaryKeys().GetStrId().GetData())
}

func walDelete(tt uint64) message.ImmutableMessage {
	return walDeleteOn("v1", tt)
}

func walDeleteOn(vchannel string, tt uint64) message.ImmutableMessage {
	return message.NewDeleteMessageBuilderV1().WithVChannel(vchannel).WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).WithBody(&msgpb.DeleteRequest{CollectionID: 1, PartitionID: 10, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}, Timestamps: []uint64{tt}}).MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
}

func walFlush(vc string, tt uint64) message.ImmutableMessage {
	return message.NewManualFlushMessageBuilderV2().WithVChannel(vc).WithHeader(&message.ManualFlushMessageHeader{}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(tt).WithLastConfirmed(rmq.NewRmqID(int64(tt - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
}

func walTxn(t *testing.T, children ...message.ImmutableMessage) message.ImmutableMessage {
	txnContext := message.TxnContext{TxnID: 1}
	id := rmq.NewRmqID(1)
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(1).WithLastConfirmed(id).IntoImmutableMessage(id)
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	for _, child := range children {
		builder.Add(child)
	}
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(300).WithLastConfirmed(id).IntoImmutableMessage(rmq.NewRmqID(300))
	txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return txn
}

func TestWholeTxnAndEmptyTxn(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.ObserveMessage(walTxn(t))
	require.Zero(t, m.requestedThrough)
	raw := walTxn(t, walDelete(100), walDelete(200))
	m.reader.(*walsummary.Manager).ObserveMessage(t.Context(), raw)
	m.ObserveMessage(raw)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Len(t, *batches, 1)
	require.Len(t, (*batches)[0].Entries, 1)
	require.Len(t, (*batches)[0].Entries[0].GetDelete().GetBlocks(), 2)
	require.Equal(t, raw.TimeTick(), m.MaterializedTimeTick())
}

// Regression for #57799. Small packed int64 keys hit the row threshold
// several times inside a single pending Summary section.
func TestRepeatedSmallINT64UpsertsAdmitByRows(t *testing.T) {
	m, tasks, batches := testMaterializer(t, 0)
	m.materializeMaxBytes = defaultMaterializeMaxBytes
	summary := m.reader.(*walsummary.Manager)
	const rows = 2000
	ids := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for round := 0; round < 2; round++ {
		for i := 1; i <= defaultMaterializeMaxRows/rows; i++ {
			tick := uint64(round*defaultMaterializeMaxRows/rows + i + 10)
			insert := &msgpb.InsertRequest{Version: msgpb.InsertDataVersion_ColumnBased, CollectionID: 1, PartitionID: 10, NumRows: rows, RowIDs: ids}
			del := &msgpb.DeleteRequest{CollectionID: 1, PartitionID: -1, NumRows: rows, PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}}
			raw := message.NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(&message.UpsertMessageHeader{CollectionId: 1, DeleteRows: rows}).WithBody(upsertfixture.Body(insert, del)).MustBuildMutable().WithTimeTick(tick).WithLastConfirmed(rmq.NewRmqID(int64(tick - 1))).IntoImmutableMessage(rmq.NewRmqID(int64(tick)))
			require.NoError(t, summary.ObserveForRecovery(t.Context(), raw))
			m.ObserveMessage(raw)
			if i < defaultMaterializeMaxRows/rows {
				require.Len(t, *tasks, round)
			}
		}
		stats := summary.TransformStats("v1", m.MaterializedTimeTick(), m.requestedThrough)
		require.EqualValues(t, defaultMaterializeMaxRows, stats.Rows)
		require.Less(t, stats.UpperBytes, uint64(defaultMaterializeMaxBytes))
		require.Len(t, *tasks, round+1)
		require.NoError(t, (*tasks)[round].Execute(t.Context()))
		require.Len(t, *batches, round+1)
		require.Len(t, (*batches)[round].Entries, defaultMaterializeMaxRows/rows)
		require.False(t, m.HasPendingMaterializeTask())
	}
}
