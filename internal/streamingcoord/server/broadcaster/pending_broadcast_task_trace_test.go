//go:build test

package broadcaster

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/mock_metastore"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	internaltypes "github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/idalloc"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type traceCaptureWALAccesser struct {
	streaming.WALAccesser
	traceID trace.TraceID
}

func (w *traceCaptureWALAccesser) AppendMessages(ctx context.Context, msgs ...message.MutableMessage) types.AppendResponses {
	w.traceID = trace.SpanContextFromContext(ctx).TraceID()
	resps := types.NewAppendResponseN(len(msgs))
	resps.FillAllError(errors.New("append failed"))
	return resps
}

func TestPendingBroadcastTaskExecuteRestoresTraceContextFromMessage(t *testing.T) {
	originTraceID, err := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	require.NoError(t, err)
	originSpanID, err := trace.SpanIDFromHex("0102030405060708")
	require.NoError(t, err)
	originCtx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: originTraceID,
		SpanID:  originSpanID,
	}))

	msg := createNewBroadcastMsg([]string{"v1", "v2"}).WithBroadcastID(100)
	message.InjectTraceContext(originCtx, msg)
	proto := createNewWaitAckBroadcastTaskFromMessage(
		msg,
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
		[]byte{0x00, 0x00},
	)
	task := newBroadcastTaskFromProto(proto, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())

	wal := &traceCaptureWALAccesser{}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(oldWAL)

	err = newPendingBroadcastTask(task).Execute(context.Background())
	assert.ErrorIs(t, err, errBroadcastTaskIsNotDone)
	assert.Equal(t, originTraceID, wal.traceID)
}

func TestPendingBroadcastTaskSuppressesAppendAfterTombstoneOrWaitAck(t *testing.T) {
	for _, state := range []streamingpb.BroadcastTaskState{
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK,
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE,
		streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE,
	} {
		bitmap := []byte{0x00, 0x00}
		if state == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK {
			bitmap = []byte{0x01, 0x01}
		}
		msg := createNewBroadcastMsg([]string{"v1", "v2"}).WithBroadcastID(101)
		proto := createNewWaitAckBroadcastTaskFromMessage(msg, state, bitmap)
		task := newBroadcastTaskFromProto(proto, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
		task.SetLogger(mlog.With())

		filtered, suppressed := task.FilterPendingMessages(msg.SplitIntoMutableMessage())
		require.Empty(t, filtered, state.String())
		require.Equal(t, state != streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_WAIT_ACK, suppressed, state.String())
		require.Nil(t, newPendingBroadcastTask(task), state.String())

		wal := &traceCaptureWALAccesser{}
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(wal)
		err := (&pendingBroadcastTask{broadcastTask: task}).Execute(context.Background())
		streaming.SetWALForTest(oldWAL)
		require.NoError(t, err, state.String())
		require.False(t, wal.traceID.IsValid(), "suppressed task in %s must not append to WAL", state)
	}
}

func TestBroadcastTaskManagerTryWithResourceKeysContentionAndSuccess(t *testing.T) {
	bm := newBroadcastTaskManagerForTest(t)
	meta := mock_metastore.NewMockStreamingCoordCataLog(t)
	meta.EXPECT().SaveBroadcastTask(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	rc := idalloc.NewMockRootCoordClient(t)
	f := syncutil.NewFuture[internaltypes.MixCoordClient]()
	f.Set(rc)
	resource.InitForTest(resource.OptStreamingCatalog(meta), resource.OptMixCoordClient(f))
	mb := mock_balancer.NewMockBalancer(t)
	mb.EXPECT().ReplicateRole().Return(replicateutil.RolePrimary).Maybe()
	mb.EXPECT().WatchChannelAssignments(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, _ balancer.WatchChannelAssignmentsCallback) error {
		<-ctx.Done()
		return ctx.Err()
	}).Maybe()
	balance.ResetBalancer()
	balance.Register(mb)

	key := message.NewExclusiveCollectionNameResourceKey("default", "c")

	// Canceled context fails fast without locking.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	apiCanceled, acquired, err := bm.TryWithResourceKeys(canceledCtx, key)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, acquired)
	require.Nil(t, apiCanceled)

	api1, acquired, err := bm.TryWithResourceKeys(context.Background(), key)
	require.NoError(t, err)
	require.True(t, acquired)
	require.NotNil(t, api1)

	// Contended TryWithResourceKeys returns (nil, false, nil) immediately without blocking.
	api2, acquired, err := bm.TryWithResourceKeys(context.Background(), key)
	require.NoError(t, err)
	require.False(t, acquired)
	require.Nil(t, api2)

	api1.Close()
	api3, acquired, err := bm.TryWithResourceKeys(context.Background(), key)
	require.NoError(t, err)
	require.True(t, acquired)
	require.NotNil(t, api3)
	api3.Close()
}
