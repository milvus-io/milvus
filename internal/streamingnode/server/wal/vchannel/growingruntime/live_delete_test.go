package growingruntime

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestLiveDeletePreservesCachedBody(t *testing.T) {
	for _, times := range [][]uint64{nil, {11, 12, 13}} {
		r := newRuntime()
		require.True(t, r.addSegment(newGrowingSegment(nil, 1, 10)))
		msg := newLiveDeleteMessage([]int64{7, 7, 8}, times)
		body := message.MustAsImmutableDeleteMessageV1(msg).MustBody()
		before := proto.Clone(body)
		patch := mockey.Mock((*growingSegment).applyDelete).To(func(_ *growingSegment, _ context.Context, keys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
			require.Equal(t, 3, keys.Len())
			for i, want := range []int64{7, 7, 8} {
				require.Equal(t, want, keys.Get(i).GetValue())
			}
			require.Equal(t, []uint64{100, 100, 100}, timestamps)
			return nil
		}).Build()
		err := r.applyLiveMutationMessage(t.Context(), msg)
		calls := patch.Times()
		patch.UnPatch()
		r.Close()
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.True(t, proto.Equal(before, body), "execution must not mutate cached PKs or timestamps")
	}
}

func TestLiveUpsertDeleteEffects(t *testing.T) {
	for _, transactional := range []bool{false, true} {
		t.Run(map[bool]string{false: "autocommit", true: "txn"}[transactional], func(t *testing.T) {
			r := newRuntime()
			defer r.Close()
			require.True(t, r.addSegment(newGrowingSegment(nil, 1, 10)))
			require.True(t, r.addSegment(newGrowingSegment(nil, 2, 20)))
			upsert := newLiveUpsertDeleteMessage(3)
			body := message.MustAsImmutableUpsertMessageV2(upsert).MustBody()
			before := proto.Clone(body)
			msg := upsert
			if transactional {
				msg = liveDeleteTxn(t, newLiveVarcharDeleteMessage(), upsert)
			}
			var visited []int64
			patch := mockey.Mock((*growingSegment).applyDelete).To(func(s *growingSegment, _ context.Context, keys storage.PrimaryKeys, timestamps []typeutil.Timestamp) error {
				visited = append(visited, s.segmentID)
				for _, timestamp := range timestamps {
					require.Equal(t, msg.TimeTick(), timestamp)
				}
				if keys.Get(0).GetValue() == "first" {
					require.True(t, transactional)
					require.Len(t, visited, 1, "transaction bodies retain source order")
					require.Equal(t, int64(1), s.segmentID)
				} else if keys.Len() == 2 {
					require.Equal(t, int64(1), s.segmentID, "partition-scoped effect")
					require.Equal(t, "same", keys.Get(0).GetValue())
					require.Equal(t, "same", keys.Get(1).GetValue(), "duplicate occurrences survive")
				} else {
					require.Equal(t, "all", keys.Get(0).GetValue())
				}
				return nil
			}).Build()
			defer patch.UnPatch()
			require.NoError(t, r.applyLiveMutationMessage(t.Context(), msg))
			if transactional {
				require.Equal(t, int64(1), visited[0])
				visited = visited[1:]
			}
			require.Equal(t, int64(1), visited[0])
			require.ElementsMatch(t, []int64{1, 2}, visited[1:], "all-partitions effect")
			require.True(t, proto.Equal(before, body))
		})
	}
}

func TestLiveDeleteFailureBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name       string
		msg        message.ImmutableMessage
		applyError error
		wantCalls  int
	}{
		{name: "late_validation", msg: newLiveUpsertDeleteMessage(4)},
		{name: "txn_late_validation", msg: liveDeleteTxn(t, newLiveUpsertDeleteMessage(4), newLiveVarcharDeleteMessage())},
		{name: "txn_valid_prefix", msg: liveDeleteTxn(t, newLiveVarcharDeleteMessage(), newLiveUpsertDeleteMessage(4)), wantCalls: 1},
		{name: "apply", msg: newLiveUpsertDeleteMessage(3), applyError: context.Canceled, wantCalls: 1},
		{name: "txn_apply", msg: liveDeleteTxn(t, newLiveUpsertDeleteMessage(3), newLiveVarcharDeleteMessage()), applyError: context.Canceled, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuntime()
			defer r.Close()
			require.True(t, r.addSegment(newGrowingSegment(nil, 1, 10)))
			patch := mockey.Mock((*growingSegment).applyDelete).Return(tc.applyError).Build()
			defer patch.UnPatch()
			err := r.applyLiveMutationMessage(t.Context(), tc.msg)
			if tc.applyError == nil {
				require.ErrorContains(t, err, "Upsert delete row count differs")
			} else {
				require.ErrorIs(t, err, tc.applyError)
			}
			require.Equal(t, tc.wantCalls, patch.Times(), "invalid effects must not apply; apply errors must stop subsequent effects and bodies")
		})
	}
}

func BenchmarkLiveDeleteInt64(b *testing.B) {
	keys := make([]int64, 100000)
	timestamps := make([]uint64, len(keys))
	for i := range keys {
		keys[i], timestamps[i] = int64(i), 99
	}
	msg := newLiveDeleteMessage(keys, timestamps)
	// Warm the immutable body cache; measure execution allocations, not decoding.
	message.MustAsImmutableDeleteMessageV1(msg).MustBody()
	r := newRuntime()
	defer r.Close()
	r.addSegment(newGrowingSegment(nil, 1, 10))
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := r.applyLiveMutationMessage(ctx, msg); err != nil {
			b.Fatal(err)
		}
	}
}

func newLiveDeleteMessage(keys []int64, timestamps []uint64) message.ImmutableMessage {
	return message.NewDeleteMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: uint64(len(keys))}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: 1, PartitionID: 10, NumRows: int64(len(keys)),
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}},
			Timestamps:  timestamps,
		}).MustBuildMutable().WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(100))
}

func newLiveVarcharDeleteMessage() message.ImmutableMessage {
	return message.NewDeleteMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: 1, PartitionID: 10, NumRows: 1,
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"first"}}}},
			Timestamps:  []uint64{1},
		}).MustBuildMutable().WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(100))
}

func newLiveUpsertDeleteMessage(deleteRows uint64) message.ImmutableMessage {
	keys := func(values ...string) *schemapb.IDs {
		return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: values}}}
	}
	return message.NewUpsertMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.UpsertMessageHeader{
			CollectionId: 1, DeleteRows: deleteRows,
			Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
		}).WithBody(&message.UpsertMessageBody{
		Rows: &message.InsertRows{PrimaryKeys: keys("new"), RowIdsEncoding: &message.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1}}}},
		DeleteEffects: []*messagespb.UpsertDeleteEffect{
			{Scope: &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: 10}, KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: keys("same", "same")}},
			{Scope: &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}}, KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: keys("all")}},
		},
	}).MustBuildMutable().WithTimeTick(101).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(101))
}

func liveDeleteTxn(t testing.TB, bodies ...message.ImmutableMessage) message.ImmutableMessage {
	t.Helper()
	txnContext := message.TxnContext{TxnID: 1}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(99).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(99))
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{BodyCnt: uint64(len(bodies))}).WithBody(&message.CommitTxnMessageBody{}).
		MustBuildMutable().WithTxnContext(txnContext).WithTimeTick(200).
		WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(200))
	builder := message.NewImmutableTxnMessageBuilder(message.MustAsImmutableBeginTxnMessageV2(begin))
	for _, body := range bodies {
		builder.Add(body)
	}
	txn, err := builder.Build(message.MustAsImmutableCommitTxnMessageV2(commit))
	require.NoError(t, err)
	return txn
}
