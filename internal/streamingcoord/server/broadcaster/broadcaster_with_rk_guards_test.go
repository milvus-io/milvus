package broadcaster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	streamingserviceinterceptor "github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// TestBroadcastLeavesGuardsWithTheTaskWhenTheAckWaitFails pins who owns the resource
// key locks when Broadcast fails AFTER the task is registered.
//
// The two failure classes look identical to the caller and must not be handled
// identically: a failure before registration leaves the guards with the caller, whose
// deferred Close() releases them, while a failure after it leaves them with the task,
// which keeps broadcasting in the background and releases them from its ack callback
// on another goroutine. Releasing them twice hands the same collection to a second
// DDL mid-broadcast and unlocks a key the task no longer holds.
func TestBroadcastLeavesGuardsWithTheTaskWhenTheAckWaitFails(t *testing.T) {
	bm := newBroadcastTaskManagerForTest(t)
	collKey := message.NewExclusiveCollectionNameResourceKey("db1", "coll1")

	// Hold the WAL append open so the registered task cannot ack, and therefore
	// cannot release the guards, while the assertions below run.
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAppends := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAppends)

	operator := mock_streaming.NewMockWALAccesser(t)
	operator.EXPECT().ControlChannel().Return("by-dev-rootcoord-dml_0_vcchan").Maybe()
	appendFn := func(ctx context.Context, msgs ...message.MutableMessage) types.AppendResponses {
		<-release
		resps := types.AppendResponses{Responses: make([]types.AppendResponse, len(msgs))}
		for idx := range msgs {
			resps.Responses[idx] = types.AppendResponse{
				AppendResult: &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(int64(idx + 1)),
					TimeTick:  uint64(time.Now().UnixMilli()),
				},
			}
		}
		return resps
	}
	operator.EXPECT().AppendMessages(mock.Anything, mock.Anything).RunAndReturn(appendFn).Maybe()
	// A new broadcast also goes to the control channel: one more message per append.
	operator.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(appendFn).Maybe()
	streaming.SetWALForTest(operator)

	guards := bm.resourceKeyLocker.Lock(collKey)
	api := &broadcasterWithRK{broadcaster: bm, broadcastID: 1, controlChannel: "by-dev-rootcoord-dml_0_vcchan", guards: guards}

	// Registration happens before the scheduler is ever asked to wait, so an
	// already-canceled context reproduces the real failure -- a request that times
	// out while its broadcast is still collecting acks -- without a race.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := api.Broadcast(ctx, newImportMsgWithKey("k1"))
	require.Error(t, err)
	require.False(t, IsBroadcastTaskNotCreated(err))

	// The task was registered and owns the guards.
	task, ok := bm.getBroadcastTaskByID(1)
	require.True(t, ok)
	require.Same(t, guards, task.guards)
	require.Nil(t, api.guards)

	// So the caller's deferred Close() must leave the lock where it is.
	api.Close()
	_, err = bm.resourceKeyLocker.FastLock(collKey)
	require.ErrorIs(t, err, errFastLockFailed)

	// The task releases it once, when it finishes acking.
	releaseAppends()
	require.Eventually(t, func() bool {
		g, err := bm.resourceKeyLocker.FastLock(collKey)
		if err != nil {
			return false
		}
		g.Unlock()
		return true
	}, 10*time.Second, 10*time.Millisecond)
}

// TestUnreplicableBroadcastRejectsReplicableMessage pins that a broadcast api from
// WithUnreplicableResourceKeys only accepts unreplicable messages, and that the
// rejection leaves the guards with the caller so Close() releases them.
func TestUnreplicableBroadcastRejectsReplicableMessage(t *testing.T) {
	locker := newResourceKeyLocker()
	key := message.NewExclusiveClusterResourceKey()
	b := &broadcasterWithRK{
		broadcaster:    &broadcastTaskManager{},
		broadcastID:    1,
		controlChannel: "by-dev-rootcoord-dml_0_vcchan",
		unreplicable:   true,
		guards:         locker.Lock(key),
	}

	_, err := b.Broadcast(context.Background(), createNewBroadcastMsg([]string{"v1"}))
	require.Error(t, err)
	b.Close()

	guards, err := locker.FastLock(key)
	require.NoError(t, err, "the caller's Close() must release the resource key")
	guards.Unlock()
}

func TestBroadcast_PreRegistrationOnShutdownWrapsAsRetryableServiceUnavailable(t *testing.T) {
	locker := newResourceKeyLocker()
	collKey := message.NewExclusiveCollectionNameResourceKey("db1", "coll1")
	guards := locker.Lock(collKey)

	bm := &broadcastTaskManager{
		lifetime: typeutil.NewLifetime(),
		mu:       &sync.Mutex{},
		tasks:    map[uint64]*broadcastTask{},
	}
	bm.lifetime.SetState(typeutil.LifetimeStateStopped)

	api := &broadcasterWithRK{
		broadcaster:    bm,
		broadcastID:    1,
		controlChannel: "by-dev-rootcoord-dml_0_vcchan",
		guards:         guards,
	}

	_, err := api.Broadcast(context.Background(), createNewBroadcastMsg([]string{"v1"}, collKey))
	require.Error(t, err)
	require.True(t, errors.Is(err, merr.ErrServiceUnavailable))
	require.Equal(t, merr.Code(merr.ErrServiceUnavailable), merr.Code(err))
	require.True(t, merr.IsRetryableErr(err))
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	require.True(t, IsBroadcastTaskNotCreated(err))
	require.True(t, status.AsStreamingError(err).IsOnShutdown())
	require.Empty(t, bm.tasks)

	// Coordinator gRPC wire round-trip via merr.Status -> merr.Error preserves
	// retriable ErrServiceUnavailable so Proxy grpcclient can retry and fail over.
	st := merr.Status(err)
	require.Equal(t, merr.Code(merr.ErrServiceUnavailable), st.GetCode())
	require.True(t, st.GetRetriable())
	decoded := merr.Error(st)
	require.True(t, merr.IsRetryableErr(decoded))
	require.True(t, errors.Is(decoded, merr.ErrServiceUnavailable))
	require.Equal(t, merr.SystemError, merr.GetErrorType(decoded))

	// Streaming gRPC server interceptor still extracts the inner StreamingError
	// and preserves STREAMING_CODE_ON_SHUTDOWN on the streamingpb wire.
	interceptor := streamingserviceinterceptor.NewServiceUnaryServerInterceptor()
	_, grpcErr := interceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: streamingpb.StreamingCoordBroadcastService_Broadcast_FullMethodName},
		func(ctx context.Context, req interface{}) (interface{}, error) {
			return nil, err
		},
	)
	require.Error(t, grpcErr)
	wireErr := status.ConvertStreamingError("Broadcast", grpcErr)
	require.True(t, status.AsStreamingError(wireErr).IsOnShutdown())

	// Resource key locks were already released before returning; Close is a no-op.
	api.Close()
	nextGuards, lockErr := locker.FastLock(collKey)
	require.NoError(t, lockErr)
	nextGuards.Unlock()
}

func TestBroadcast_PostRegistrationSchedulerShutdownNotWrapped(t *testing.T) {
	paramtable.Init()
	logger := mlog.With()
	scheduler := newBroadcasterScheduler(nil, logger)
	scheduler.Close()

	locker := newResourceKeyLocker()
	collKey := message.NewExclusiveCollectionNameResourceKey("db1", "coll1")
	guards := locker.Lock(collKey)

	bm := &broadcastTaskManager{
		lifetime:           typeutil.NewLifetime(),
		ctx:                context.Background(),
		mu:                 &sync.Mutex{},
		tasks:              map[uint64]*broadcastTask{},
		schemaTasks:        newSchemaTaskIndex(),
		idempotencyIndex:   newIdempotencyIndex(),
		metrics:            newBroadcasterMetrics(),
		broadcastScheduler: scheduler,
	}
	bm.SetLogger(logger)

	api := &broadcasterWithRK{
		broadcaster:    bm,
		broadcastID:    2,
		controlChannel: "by-dev-rootcoord-dml_0_vcchan",
		guards:         guards,
	}

	_, err := api.Broadcast(context.Background(), createNewBroadcastMsg([]string{"v1"}, collKey))
	require.Error(t, err)
	require.False(t, IsBroadcastTaskNotCreated(err))
	require.True(t, status.AsStreamingError(err).IsOnShutdown())
	require.False(t, merr.IsRetryableErr(err))
	require.False(t, errors.Is(err, merr.ErrServiceUnavailable))
}

func TestBroadcast_CanceledContextNotWrapped(t *testing.T) {
	paramtable.Init()
	logger := mlog.With()
	ownerMsg := newImportMsgWithKey("canceled-wait-owner").WithBroadcastID(10)
	ownerTask := newBroadcastTaskFromBroadcastMessage(ownerMsg, newBroadcasterMetrics(), nil)

	locker := newResourceKeyLocker()
	collKey := message.NewExclusiveCollectionNameResourceKey("db1", "coll1")
	guards := locker.Lock(collKey)

	bm := &broadcastTaskManager{
		lifetime:         typeutil.NewLifetime(),
		ctx:              context.Background(),
		mu:               &sync.Mutex{},
		tasks:            map[uint64]*broadcastTask{10: ownerTask},
		idempotencyIndex: newIdempotencyIndex(),
	}
	bm.SetLogger(logger)
	bm.idempotencyIndex.Add(ownerTask.IdempotencyScope(), 10)

	api := &broadcasterWithRK{
		broadcaster:    bm,
		broadcastID:    11,
		controlChannel: "by-dev-rootcoord-dml_0_vcchan",
		guards:         guards,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := api.Broadcast(ctx, newImportMsgWithKey("canceled-wait-owner"))
	require.Error(t, err)
	require.True(t, errors.Is(err, context.Canceled))
	require.False(t, merr.IsRetryableErr(err))
	require.False(t, errors.Is(err, merr.ErrServiceUnavailable))
	require.False(t, status.AsStreamingError(err).IsOnShutdown())

	api.Close()
	nextGuards, lockErr := locker.FastLock(collKey)
	require.NoError(t, lockErr)
	nextGuards.Unlock()
}

func TestBroadcast_PreRegistrationCanceledContextNotWrapped(t *testing.T) {
	for _, tc := range []struct {
		name    string
		makeCtx func() (context.Context, context.CancelFunc)
		wantErr error
	}{
		{
			name: "canceled",
			makeCtx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "deadline_exceeded",
			makeCtx: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			},
			wantErr: context.DeadlineExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			locker := newResourceKeyLocker()
			collKey := message.NewExclusiveCollectionNameResourceKey("db1", "coll1")
			guards := locker.Lock(collKey)

			bm := &broadcastTaskManager{
				lifetime: typeutil.NewLifetime(),
				mu:       &sync.Mutex{},
				tasks:    map[uint64]*broadcastTask{},
			}
			bm.lifetime.SetState(typeutil.LifetimeStateStopped)

			api := &broadcasterWithRK{
				broadcaster:    bm,
				broadcastID:    12,
				controlChannel: "by-dev-rootcoord-dml_0_vcchan",
				guards:         guards,
			}

			ctx, cancel := tc.makeCtx()
			defer cancel()
			_, err := api.Broadcast(ctx, createNewBroadcastMsg([]string{"v1"}, collKey))
			require.Error(t, err)
			require.True(t, errors.Is(err, tc.wantErr))
			require.True(t, IsBroadcastTaskNotCreated(err))
			require.False(t, merr.IsRetryableErr(err))
			require.False(t, errors.Is(err, merr.ErrServiceUnavailable))
			require.False(t, status.AsStreamingError(err).IsOnShutdown())
			require.Empty(t, bm.tasks)

			api.Close()
			nextGuards, lockErr := locker.FastLock(collKey)
			require.NoError(t, lockErr)
			nextGuards.Unlock()
		})
	}
}
