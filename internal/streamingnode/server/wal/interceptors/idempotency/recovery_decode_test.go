package idempotency

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

func TestReplicatedRecoveryDefersProjectionUntilKeyedCommit(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		t.Run(map[bool]string{false: "keyless", true: "keyed"}[keyed], func(t *testing.T) {
			txn := message.TxnContext{TxnID: 42, Keepalive: message.TxnKeepaliveInfinite}
			begin := withTestReplicateHeader(message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable().WithTxnContext(txn)).WithTimeTick(10).WithLastConfirmed(newTestMessageID(9)).IntoImmutableMessage(newTestMessageID(10))
			body := withTestReplicateHeader(upsertForTest("v1").WithTxnContext(txn))
			mapUpsert(body, 0)
			cipherHeader, err := message.EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 1, SafeKey: []byte("key")})
			require.NoError(t, err)
			body.Properties().ToRawMap()["_ch"] = cipherHeader
			immutable := body.WithTimeTick(11).WithLastConfirmed(newTestMessageID(9)).IntoImmutableMessage(newTestMessageID(11))
			metrics := metricsutil.NewScanMetrics(types.PChannelInfo{}).NewScannerMetrics()
			buffer := utility.NewTxnBuffer(mlog.With(), metrics)
			buffer.HandleImmutableMessages([]message.ImmutableMessage{begin, immutable}, 11)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			patch := mockey.Mock(message.ReadInsertOrUpsertProjection).To(func(got context.Context, _ message.BasicMessage) (*message.InsertOrUpsertProjection, error) {
				require.Equal(t, ctx.Done(), got.Done())
				cancel()
				<-got.Done()
				return nil, got.Err()
			}).Build()
			defer patch.UnPatch()
			impl := newIdempotencyInterceptorWithParam(WindowConfig{MaxSize: 1 << 20}, &interceptors.InterceptorBuildParam{Context: ctx, ShardManager: noopTestShardManager{}, InitialRecoverSnapshot: &recovery.RecoverySnapshot{TxnBuffer: buffer}})
			defer impl.Close()
			require.Zero(t, patch.Times(), "WAL construction must not decode an unfinished transaction")
			commit := withTestReplicateHeader(newKeyedCommit(txn, 1))
			if !keyed {
				commit = commit.WithoutIdempotencyKey()
			}
			calls := 0
			_, err = impl.DoAppend(ctx, commit, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				calls++
				return newTestMessageID(12), nil
			})
			if keyed {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, patch.Times())
				require.Zero(t, calls)
			} else {
				require.NoError(t, err)
				require.Zero(t, patch.Times())
				require.Equal(t, 1, calls)
				result, err := impl.txnInsertResultBuffers.BuildIfComplete(t.Context(), commit, 1)
				require.NoError(t, err)
				require.Nil(t, result, "successful keyless Commit must release deferred bodies")
			}
		})
	}
}
