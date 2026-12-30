package redo

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type testTxnManager struct{}

func (m *testTxnManager) RecoverDone() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func TestRedoInterceptorWaitUntilGrowingSegmentReadyReturnsUnrecoverableForDroppedCollectionOrPartition(t *testing.T) {
	paramtable.Init()
	resource.InitForTest(t)

	tests := []struct {
		name       string
		vchannels  map[string]moduleapi.VChannelWritePathRecoveryState
		collection int64
		partition  int64
	}{
		{
			name:       "collection not found",
			vchannels:  map[string]moduleapi.VChannelWritePathRecoveryState{},
			collection: 1,
			partition:  2,
		},
		{
			name: "partition not found",
			vchannels: map[string]moduleapi.VChannelWritePathRecoveryState{
				"test-vchannel": {
					VChannel:     "test-vchannel",
					CollectionID: 1,
					PartitionIDs: []int64{2},
				},
			},
			collection: 1,
			partition:  3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shardManager := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
				ChannelInfo: types.PChannelInfo{Name: "test-channel", Term: 1},
				WAL:         syncutil.NewFuture[wal.WAL](),
				InitialRecoverSnapshot: &recovery.RecoverySnapshot{
					WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
						VChannels:       tt.vchannels,
						GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{},
					},
					Checkpoint: &recovery.WALCheckpoint{TimeTick: 100},
				},
				TxnManager: &testTxnManager{},
			})
			defer shardManager.Close()

			interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
				ShardManager: shardManager,
			})
			defer interceptor.Close()

			msg := message.NewInsertMessageBuilderV1().
				WithVChannel("test-vchannel").
				WithHeader(&messagespb.InsertMessageHeader{
					CollectionId: tt.collection,
					Partitions: []*messagespb.PartitionSegmentAssignment{
						{PartitionId: tt.partition, Rows: 1},
					},
				}).
				WithBody(&msgpb.InsertRequest{}).
				MustBuildMutable()

			msgID, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				t.Fatal("append should not be called when collection or partition is already dropped")
				return nil, nil
			})
			require.Nil(t, msgID)
			require.Error(t, err)
			require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		})
	}
}

func TestRedoInterceptorWaitRequiredRetriesOutsideAppend(t *testing.T) {
	interceptor := &redoAppendInterceptor{writerDone: make(chan struct{})}
	defer interceptor.Close()

	suspended := 0
	waited := 0
	attempts := 0
	ctx := interceptors.WithAppendWait(context.Background(), func(wait func() error) error {
		suspended++
		return wait()
	})
	msg := message.NewDeleteMessageBuilderV1().
		WithVChannel("test-vchannel").
		WithHeader(&messagespb.DeleteMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.DeleteRequest{}).
		MustBuildMutable()

	msgID, err := interceptor.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		attempts++
		if attempts == 1 {
			return nil, &WaitRequiredError{
				Wait: func(context.Context) error {
					waited++
					return nil
				},
			}
		}
		return walimplstest.NewTestMessageID(7), nil
	})
	require.NoError(t, err)
	require.Equal(t, walimplstest.NewTestMessageID(7), msgID)
	require.Equal(t, 2, attempts)
	require.Equal(t, 1, waited)
	require.Equal(t, 1, suspended)
}

func TestRedoInterceptorWaitRequiredRespectsCallerCancelAndGracefulClose(t *testing.T) {
	msg := message.NewDeleteMessageBuilderV1().
		WithVChannel("test-vchannel").
		WithHeader(&messagespb.DeleteMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.DeleteRequest{}).
		MustBuildMutable()

	t.Run("caller canceled", func(t *testing.T) {
		interceptor := &redoAppendInterceptor{writerDone: make(chan struct{})}
		defer interceptor.Close()

		callerCtx, cancel := context.WithCancel(context.Background())
		ctx := WithCallerContext(callerCtx)
		// Detach outer ctx from caller cancel, matching WAL append behavior.
		walCtx := context.WithValue(context.Background(), callerContextKey{}, callerCtx)
		_ = ctx

		started := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := interceptor.DoAppend(walCtx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				return nil, &WaitRequiredError{
					Wait: func(wctx context.Context) error {
						close(started)
						<-wctx.Done()
						return wctx.Err()
					},
				}
			})
			done <- err
		}()
		<-started
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})

	t.Run("writer stopped", func(t *testing.T) {
		writerDone := make(chan struct{})
		interceptor := &redoAppendInterceptor{writerDone: writerDone}
		defer interceptor.Close()

		started := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				return nil, &WaitRequiredError{
					Wait: func(wctx context.Context) error {
						close(started)
						<-wctx.Done()
						return wctx.Err()
					},
				}
			})
			done <- err
		}()
		<-started
		close(writerDone)
		err := <-done
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
	})

	t.Run("caller canceled even when Wait returns nil", func(t *testing.T) {
		interceptor := &redoAppendInterceptor{writerDone: make(chan struct{})}
		defer interceptor.Close()

		callerCtx, cancel := context.WithCancel(context.Background())
		walCtx := context.WithValue(context.Background(), callerContextKey{}, callerCtx)
		attempts := 0
		_, err := interceptor.DoAppend(walCtx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			attempts++
			return nil, &WaitRequiredError{
				Wait: func(context.Context) error {
					cancel()
					return nil
				},
			}
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, attempts)
	})

	t.Run("writer stopped even when Wait returns nil", func(t *testing.T) {
		writerDone := make(chan struct{})
		interceptor := &redoAppendInterceptor{writerDone: writerDone}
		defer interceptor.Close()

		attempts := 0
		_, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			attempts++
			return nil, &WaitRequiredError{
				Wait: func(context.Context) error {
					close(writerDone)
					return nil
				},
			}
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
		require.Equal(t, 1, attempts)
	})

	t.Run("writer already stopped before wait", func(t *testing.T) {
		writerDone := make(chan struct{})
		close(writerDone)
		interceptor := &redoAppendInterceptor{writerDone: writerDone}
		defer interceptor.Close()

		waited := false
		_, err := interceptor.DoAppend(context.Background(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return nil, &WaitRequiredError{
				Wait: func(context.Context) error {
					waited = true
					return nil
				},
			}
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
		require.False(t, waited)
	})
}

func TestRedoInterceptorResolvesReplicatedSplitTargetAndAdmitsFlush(t *testing.T) {
	const (
		localSrc  = "sec_p0_10v0"
		localT0   = "sec_p1_10v1"
		localT1   = "sec_p2_10v2"
		remoteSrc = "pri_p0_10v0"
		remoteT1  = "pri_p2_10v2"
	)

	shardMgr := mock_shards.NewMockShardManager(t)
	preparingState := splitstate.State{
		VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		Split: &streamingpb.VChannelSplitState{
			SplitTaskId:     77,
			SourceVchannel:  localSrc,
			TargetVchannels: []string{localT0, localT1},
		},
	}
	shardMgr.EXPECT().SplitState(localSrc).Return(preparingState)

	allocReady := make(chan struct{})
	shardMgr.EXPECT().WaitUntilGrowingSegmentReady(shards.PartitionUniqueKey{
		CollectionID:        10,
		PartitionID:         20,
		SplitTargetVchannel: localT1,
	}).Return(allocReady, nil).Once()

	interceptor := NewInterceptorBuilder().Build(&interceptors.InterceptorBuildParam{
		ShardManager: shardMgr,
	})
	defer interceptor.Close()

	msg := message.NewUpsertMessageBuilderV2().
		WithVChannel(localSrc).
		WithSplitTarget(&message.SplitTarget{Ordinal: 1, Vchannel: remoteT1}).
		WithHeader(&message.UpsertMessageHeader{
			CollectionId: 10,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 20, Rows: 1}},
		}).
		WithBody(&message.UpsertMessageBody{}).
		MustBuildMutable().
		WithReplicateHeader(&message.ReplicateHeader{
			ClusterID:              "primary",
			VChannel:               remoteSrc,
			TimeTick:               50,
			MessageID:              walimplstest.NewTestMessageID(1),
			LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
		})

	waitedOutside := make(chan struct{})
	ctx := interceptors.WithAppendWait(t.Context(), func(wait func() error) error {
		close(waitedOutside)
		return wait()
	})
	done := make(chan error, 1)
	go func() {
		_, err := interceptor.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			return walimplstest.NewTestMessageID(2), nil
		})
		done <- err
	}()
	<-waitedOutside
	close(allocReady)
	require.NoError(t, <-done)

	// Flush with _st passes through redo without waiting on growing segment readiness.
	flushMsg := message.NewFlushMessageBuilderV2().
		WithVChannel(localSrc).
		WithSplitTarget(&message.SplitTarget{Vchannel: localT1}).
		WithHeader(&message.FlushMessageHeader{CollectionId: 10, PartitionId: 20, SegmentId: 300}).
		WithBody(&message.FlushMessageBody{}).
		MustBuildMutable()
	id, err := interceptor.DoAppend(t.Context(), flushMsg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
		return walimplstest.NewTestMessageID(3), nil
	})
	require.NoError(t, err)
	require.Equal(t, walimplstest.NewTestMessageID(3), id)
}
