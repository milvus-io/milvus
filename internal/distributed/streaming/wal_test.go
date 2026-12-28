package streaming

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/producer"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/mock_client"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_consumer"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_handler"
	streamingcoordclient "github.com/milvus-io/milvus/internal/streamingcoord/client"
	streamingnodehandler "github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	vChannel1 = "by-dev-rootcoord-dml_1"
	vChannel2 = "by-dev-rootcoord-dml_2"
	vChannel3 = "by-dev-rootcoord-dml_3"
)

func createMockWAL(t *testing.T) (
	*walAccesserImpl,
	*mock_client.MockClient,
	*mock_client.MockBroadcastService,
	*mock_handler.MockHandlerClient,
) {
	coordClient := mock_client.NewMockClient(t)
	coordClient.EXPECT().Close().Return().Maybe()
	broadcastServce := mock_client.NewMockBroadcastService(t)
	broadcastServce.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, bmm message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			bmm = bmm.WithBroadcastID(1)
			result := make(map[string]*types.AppendResult)
			for idx, msg := range bmm.SplitIntoMutableMessage() {
				result[msg.VChannel()] = &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(int64(idx)),
					TimeTick:  uint64(time.Now().UnixMilli()),
				}
			}
			return &types.BroadcastAppendResult{
				AppendResults: result,
			}, nil
		}).Maybe()
	broadcastServce.EXPECT().Ack(mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	coordClient.EXPECT().Broadcast().Return(broadcastServce).Maybe()
	handler := mock_handler.NewMockHandlerClient(t)
	c := mock_consumer.NewMockConsumer(t)
	handler.EXPECT().CreateConsumer(mock.Anything, mock.Anything).Return(c, nil).Maybe()
	handler.EXPECT().Close().Return().Maybe()

	w := &walAccesserImpl{
		lifetime:              typeutil.NewLifetime(),
		streamingCoordClient:  coordClient,
		handlerClient:         handler,
		producerMutex:         sync.Mutex{},
		producers:             make(map[string]*producer.ResumableProducer),
		appendExecutionPool:   conc.NewPool[struct{}](10),
		dispatchExecutionPool: conc.NewPool[struct{}](10),
	}
	return w, coordClient, broadcastServce, handler
}

func TestWAL(t *testing.T) {
	ctx := context.Background()
	w, _, _, handler := createMockWAL(t)

	available := make(chan struct{})
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().IsAvailable().RunAndReturn(func() bool {
		select {
		case <-available:
			return false
		default:
			return true
		}
	})
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{
		MessageID: walimplstest.NewTestMessageID(1),
		TimeTick:  10,
		TxnCtx: &message.TxnContext{
			TxnID:     1,
			Keepalive: 10 * time.Second,
		},
	}, nil)
	p.EXPECT().Available().Return(available)
	p.EXPECT().Close().Return()

	handler.EXPECT().CreateProducer(mock.Anything, mock.Anything).Return(p, nil)
	result, err := w.RawAppend(ctx, newInsertMessage(vChannel1))
	assert.NoError(t, err)
	assert.NotNil(t, result)

	resp := w.AppendMessages(ctx,
		newInsertMessage(vChannel1),
		newInsertMessage(vChannel2),
		newInsertMessage(vChannel2),
		newInsertMessage(vChannel3),
		newInsertMessage(vChannel3),
		newInsertMessage(vChannel3),
	)
	assert.NoError(t, resp.UnwrapFirstError())

	cnt := atomic.NewInt32(0)
	p.EXPECT().Append(mock.Anything, mock.Anything).Unset()
	p.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, mm message.MutableMessage) (*types.AppendResult, error) {
			if mm.MessageType() == message.MessageTypeInsert {
				cnt.Inc()
				if cnt.Load() == 1 {
					return nil, status.NewTransactionExpired("")
				}
			}
			return &types.AppendResult{
				MessageID: walimplstest.NewTestMessageID(1),
				TimeTick:  10,
				TxnCtx: &message.TxnContext{
					TxnID:     1,
					Keepalive: 10 * time.Second,
				},
			}, nil
		})
	resp = w.AppendMessages(ctx,
		newInsertMessage(vChannel2),
		newInsertMessage(vChannel2),
		newInsertMessage(vChannel3),
		newInsertMessage(vChannel3),
		newInsertMessage(vChannel3),
	)
	assert.NoError(t, resp.UnwrapFirstError())

	w.Close()

	w.Local().GetMetricsIfLocal(ctx)

	resp = w.AppendMessages(ctx, newInsertMessage(vChannel1))
	assert.Error(t, resp.UnwrapFirstError())
}

func TestWALControlChannelCompatibility(t *testing.T) {
	w := &walAccesserImpl{ctx: t.Context()}
	patch := mockey.Mock(cchannel.Get).Return("p0_vcchan", nil).Build()
	defer patch.UnPatch()
	require.Equal(t, "p0_vcchan", w.ControlChannel())
	patch.Return("", context.Canceled)
	require.PanicsWithValue(t, context.Canceled, func() { w.ControlChannel() })
}

func TestReleaseWithBlockedControlChannelLoader(t *testing.T) {
	// The node owns the catalog loader. Closing an accessor must release its
	// in-flight replication request even while the node waits for the binding.
	entered := make(chan struct{})
	defer mockey.Mock(cchannel.Get).To(func(ctx context.Context) (string, error) {
		close(entered)
		<-ctx.Done()
		return "", ctx.Err()
	}).Build().UnPatch()
	cli, _ := kvfactory.GetEtcdAndPath()
	w := newWALAccesser(cli)
	old := singleton
	singleton = w
	defer func() { singleton = old }()
	require.True(t, w.lifetime.Add(typeutil.LifetimeStateWorking))
	waiter := make(chan error, 1)
	go func() {
		_, err := w.getControlChannel(context.Background())
		w.lifetime.Done()
		waiter <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("replication request did not reach the control channel loader")
	}
	require.NoError(t, Release())
	require.ErrorIs(t, <-waiter, context.Canceled)
}

func TestReleaseTimeout(t *testing.T) {
	oldTimeout := releaseTimeout
	oldSingleton := singleton
	releaseTimeout = 10 * time.Millisecond
	defer func() {
		releaseTimeout = oldTimeout
		singleton = oldSingleton
	}()

	coordClient := mock_client.NewMockClient(t)
	closeDone := make(chan struct{})
	coordClient.EXPECT().Close().Run(func() {
		close(closeDone)
	}).Return()
	handler := mock_handler.NewMockHandlerClient(t)
	handler.EXPECT().Close().Return().Maybe()
	w := &walAccesserImpl{
		lifetime:             typeutil.NewLifetime(),
		streamingCoordClient: coordClient,
		handlerClient:        handler,
		producerMutex:        sync.Mutex{},
		producers:            make(map[string]*producer.ResumableProducer),
	}
	assert.True(t, w.lifetime.Add(typeutil.LifetimeStateWorking))
	singleton = w

	start := time.Now()
	err := Release()
	assert.ErrorIs(t, err, ErrWALReleaseTimeout)
	assert.Less(t, time.Since(start), time.Second)

	w.lifetime.Done()
	assert.Eventually(t, func() bool {
		select {
		case <-closeDone:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)
}

type resolvePChannelInfoTestClient struct {
	streamingcoordclient.Client
}

type resolvePChannelInfoAssignment struct {
	streamingcoordclient.AssignmentService
}

func newResolvePChannelInfoTestClient(
	t *testing.T,
	assignments *types.VersionedStreamingNodeAssignments,
	err error,
) streamingcoordclient.Client {
	t.Helper()

	assignment := &resolvePChannelInfoAssignment{}
	client := &resolvePChannelInfoTestClient{}
	getAssignmentsMock := mockey.Mock((*resolvePChannelInfoAssignment).GetLatestAssignments).Return(assignments, err).Build()
	t.Cleanup(func() { getAssignmentsMock.UnPatch() })
	assignmentMock := mockey.Mock((*resolvePChannelInfoTestClient).Assignment).Return(assignment).Build()
	t.Cleanup(func() { assignmentMock.UnPatch() })
	closeMock := mockey.Mock((*resolvePChannelInfoTestClient).Close).Return().Build()
	t.Cleanup(func() { closeMock.UnPatch() })
	return client
}

func TestResolvePChannelInfoByVChannel(t *testing.T) {
	const (
		pchannel = "by-dev-rootcoord-dml_0"
		vchannel = "by-dev-rootcoord-dml_0_100v0"
	)

	t.Run("matched assignment", func(t *testing.T) {
		w := &walAccesserImpl{
			lifetime: typeutil.NewLifetime(),
			streamingCoordClient: newResolvePChannelInfoTestClient(t, &types.VersionedStreamingNodeAssignments{
				Assignments: map[int64]types.StreamingNodeAssignment{
					100: {
						Channels: map[string]types.PChannelInfo{
							pchannel: {
								Name:       pchannel,
								Term:       88,
								AccessMode: types.AccessModeRW,
							},
						},
					},
				},
			}, nil),
		}
		defer w.Close()

		pchannelInfo, err := w.ResolvePChannelInfo(context.Background(), vchannel)
		assert.NoError(t, err)
		assert.Equal(t, pchannel, pchannelInfo.Name)
		assert.Equal(t, int64(88), pchannelInfo.Term)
	})

	t.Run("missing assignment", func(t *testing.T) {
		w := &walAccesserImpl{
			lifetime: typeutil.NewLifetime(),
			streamingCoordClient: newResolvePChannelInfoTestClient(t, &types.VersionedStreamingNodeAssignments{
				Assignments: map[int64]types.StreamingNodeAssignment{
					100: {
						Channels: map[string]types.PChannelInfo{},
					},
				},
			}, nil),
		}
		defer w.Close()

		pchannelInfo, err := w.ResolvePChannelInfo(context.Background(), vchannel)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), pchannel)
		assert.Zero(t, pchannelInfo)
	})

	t.Run("closed accesser", func(t *testing.T) {
		w, _, _, _ := createMockWAL(t)
		w.Close()

		pchannelInfo, err := w.ResolvePChannelInfo(context.Background(), vchannel)
		assert.ErrorIs(t, err, ErrWALAccesserClosed)
		assert.Zero(t, pchannelInfo)
	})
}

func TestWaitForPChannelInfo(t *testing.T) {
	newWAL := func(t *testing.T) (*walAccesserImpl, *mock_client.MockAssignmentService) {
		w, coord, _, _ := createMockWAL(t)
		w.ctx, w.cancel = context.WithCancel(t.Context())
		service := mock_client.NewMockAssignmentService(t)
		coord.EXPECT().Assignment().Return(service)
		return w, service
	}
	snapshot := func(terms map[string]int64) *types.VersionedStreamingNodeAssignments {
		nodes := make(map[int64]types.StreamingNodeAssignment)
		for name, term := range terms {
			nodes[int64(len(nodes))] = types.StreamingNodeAssignment{
				Channels: map[string]types.PChannelInfo{name: {Name: name, Term: term}},
			}
		}
		return &types.VersionedStreamingNodeAssignments{Assignments: nodes}
	}

	t.Run("ready without watching", func(t *testing.T) {
		w, service := newWAL(t)
		defer w.Close()
		service.EXPECT().TryGetLatestAssignments().Return(snapshot(map[string]int64{"a": 7}), nil).Once()
		infos, err := w.WaitForPChannelInfo(t.Context(), []string{"a"}, func(context.Context, func(context.Context) error) error {
			t.Fatal("ready writers should not suspend the caller")
			return nil
		})
		require.NoError(t, err)
		require.EqualValues(t, 7, infos["a"].Term)
	})

	t.Run("cancellation wins over a ready snapshot", func(t *testing.T) {
		w, service := newWAL(t)
		defer w.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		service.EXPECT().TryGetLatestAssignments().RunAndReturn(
			func() (*types.VersionedStreamingNodeAssignments, error) {
				cancel()
				return snapshot(map[string]int64{"a": 7}), nil
			}).Once()
		infos, err := w.WaitForPChannelInfo(ctx, []string{"a"}, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, infos)
	})

	t.Run("all writers must coexist in one snapshot", func(t *testing.T) {
		w, service := newWAL(t)
		defer w.Close()
		service.EXPECT().TryGetLatestAssignments().Return(snapshot(map[string]int64{"a": 7}), nil).Once()
		service.EXPECT().TryGetLatestAssignments().Return(snapshot(map[string]int64{"a": 8, "b": 4}), nil).Once()
		service.EXPECT().AssignmentDiscover(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, cb func(*types.VersionedStreamingNodeAssignments) error) error {
				require.NoError(t, cb(snapshot(map[string]int64{"unrelated": 1})))
				require.NoError(t, cb(snapshot(map[string]int64{"b": 3})))
				return cb(snapshot(map[string]int64{"a": 8, "b": 4}))
			}).Once()
		infos, err := w.WaitForPChannelInfo(t.Context(), []string{"a", "b"}, nil)
		require.NoError(t, err)
		require.EqualValues(t, 8, infos["a"].Term)
		require.EqualValues(t, 4, infos["b"].Term)
	})

	t.Run("writer moves again while reacquiring the slot", func(t *testing.T) {
		w, service := newWAL(t)
		defer w.Close()
		var current *types.VersionedStreamingNodeAssignments
		service.EXPECT().TryGetLatestAssignments().RunAndReturn(func() (*types.VersionedStreamingNodeAssignments, error) {
			return current, nil
		}).Times(3)
		var waits int64
		service.EXPECT().AssignmentDiscover(mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, cb func(*types.VersionedStreamingNodeAssignments) error) error {
				current = snapshot(map[string]int64{"a": 7 + waits})
				return cb(current)
			}).Twice()
		infos, err := w.WaitForPChannelInfo(t.Context(), []string{"a"}, func(ctx context.Context, wait func(context.Context) error) error {
			waits++
			require.NoError(t, wait(ctx))
			if waits == 1 {
				current = snapshot(nil)
			}
			return nil
		})
		require.NoError(t, err)
		require.EqualValues(t, 2, waits)
		require.EqualValues(t, 9, infos["a"].Term)
	})

	t.Run("snapshot error does not start a watch", func(t *testing.T) {
		w, service := newWAL(t)
		defer w.Close()
		failure := status.NewOnShutdownError("assignment service closed")
		service.EXPECT().TryGetLatestAssignments().Return(nil, failure).Once()
		_, err := w.WaitForPChannelInfo(t.Context(), []string{"a"}, nil)
		require.ErrorIs(t, err, failure)
	})

	t.Run("discovery error", func(t *testing.T) {
		w, service := newWAL(t)
		defer w.Close()
		failure := status.NewOnShutdownError("discovery stopped")
		service.EXPECT().TryGetLatestAssignments().Return(snapshot(nil), nil).Once()
		service.EXPECT().AssignmentDiscover(mock.Anything, mock.Anything).Return(failure).Once()
		infos, err := w.WaitForPChannelInfo(t.Context(), []string{"a"}, nil)
		require.ErrorIs(t, err, failure)
		require.Empty(t, infos)
	})

	t.Run("close interrupts pending watch", func(t *testing.T) {
		w, service := newWAL(t)
		watching := make(chan struct{})
		service.EXPECT().TryGetLatestAssignments().Return(snapshot(nil), nil).Once()
		service.EXPECT().AssignmentDiscover(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, _ func(*types.VersionedStreamingNodeAssignments) error) error {
				close(watching)
				<-ctx.Done()
				return ctx.Err()
			}).Once()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := w.WaitForPChannelInfo(ctx, []string{"a"}, nil)
			done <- err
		}()
		select {
		case <-watching:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		w.Close()
		require.ErrorIs(t, <-done, context.Canceled)
		_, err := w.WaitForPChannelInfo(ctx, []string{"a"}, nil)
		require.ErrorIs(t, err, ErrWALAccesserClosed)
	})
}

func newInsertMessage(vChannel string) message.MutableMessage {
	msg, err := message.NewInsertMessageBuilderV1().
		WithVChannel(vChannel).
		WithHeader(&message.InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{}).
		BuildMutable()
	if err != nil {
		panic(err)
	}
	return msg
}

func TestAppendMessagesWithOptionsGroupsSameVChannelIdempotentBodiesIntoTxn(t *testing.T) {
	ctx := context.Background()
	w, _, _, handler := createMockWAL(t)
	defer w.Close()

	p := mock_producer.NewMockProducer(t)
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().Close().Return().Maybe()

	bodyCount := atomic.NewInt32(0)
	var mu sync.Mutex
	var bodyTxnIDs []message.TxnID
	var commitKey string
	var committedTxn message.TxnID
	p.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, mm message.MutableMessage) (*types.AppendResult, error) {
			switch mm.MessageType() {
			case message.MessageTypeBeginTxn:
				return &types.AppendResult{
					TxnCtx: &message.TxnContext{TxnID: 100, Keepalive: time.Second},
				}, nil
			case message.MessageTypeInsert:
				bodyCount.Inc()
				mu.Lock()
				bodyTxnIDs = append(bodyTxnIDs, mm.TxnContext().TxnID)
				mu.Unlock()
				return &types.AppendResult{}, nil
			case message.MessageTypeCommitTxn:
				mu.Lock()
				commitKey = string(message.IdempotencyKeyOf(mm))
				committedTxn = mm.TxnContext().TxnID
				mu.Unlock()
				return &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(1000),
					TimeTick:  1000,
				}, nil
			default:
				return nil, status.NewInner("unexpected message type %s", mm.MessageType())
			}
		}).Times(4)
	handler.EXPECT().CreateProducer(mock.Anything, mock.Anything).Return(p, nil)

	msgs := []message.MutableMessage{
		newInsertMessage(vChannel1),
		newInsertMessage(vChannel1),
	}
	resp := w.AppendMessagesWithOptions(ctx, msgs, AppendOption{IdempotencyKey: "key-1"})
	assert.NoError(t, resp.UnwrapFirstError())
	assert.Len(t, resp.Responses, 2)
	assert.Equal(t, resp.Responses[0].AppendResult.MessageID, resp.Responses[1].AppendResult.MessageID)
	assert.Equal(t, int32(2), bodyCount.Load())

	mu.Lock()
	assert.Equal(t, []message.TxnID{100, 100}, bodyTxnIDs)
	assert.Equal(t, "key-1", commitKey)
	assert.Equal(t, message.TxnID(100), committedTxn)
	mu.Unlock()
}

func TestAppendMessagesOrderConsistency(t *testing.T) {
	ctx := context.Background()
	w, _, _, handler := createMockWAL(t)
	defer w.Close()

	// Create mock producers for each vchannel that return different message IDs
	// to verify the order of responses matches the order of inputs.
	producers := make(map[string]*mock_producer.MockProducer)
	messageIDCounter := atomic.NewInt64(0)

	for _, vchannel := range []string{vChannel1, vChannel2, vChannel3} {
		p := mock_producer.NewMockProducer(t)
		available := make(chan struct{})
		p.EXPECT().IsAvailable().Return(true).Maybe()
		p.EXPECT().Available().Return(available).Maybe()
		p.EXPECT().Close().Return().Maybe()
		p.EXPECT().Append(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, mm message.MutableMessage) (*types.AppendResult, error) {
				id := messageIDCounter.Inc()
				return &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(id),
					TimeTick:  uint64(id),
					TxnCtx: &message.TxnContext{
						TxnID:     message.TxnID(id),
						Keepalive: 10 * time.Second,
					},
				}, nil
			}).Maybe()
		producers[vchannel] = p
	}

	handler.EXPECT().CreateProducer(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, opts *streamingnodehandler.ProducerOptions) (streamingnodehandler.Producer, error) {
			return producers[opts.PChannel], nil
		})

	// Test case 1: Messages interleaved across multiple vchannels
	// The order should be preserved in the response
	msgs := []message.MutableMessage{
		newInsertMessage(vChannel1), // idx 0
		newInsertMessage(vChannel2), // idx 1
		newInsertMessage(vChannel1), // idx 2
		newInsertMessage(vChannel3), // idx 3
		newInsertMessage(vChannel2), // idx 4
		newInsertMessage(vChannel3), // idx 5
		newInsertMessage(vChannel1), // idx 6
	}

	resp := w.AppendMessages(ctx, msgs...)
	assert.NoError(t, resp.UnwrapFirstError())
	assert.Len(t, resp.Responses, len(msgs))

	// Verify that messages from the same vchannel have the same response
	// (because they are processed as a transaction per vchannel)
	// vChannel1: indices 0, 2, 6 should have the same result
	assert.Equal(t, resp.Responses[0].AppendResult.MessageID, resp.Responses[2].AppendResult.MessageID)
	assert.Equal(t, resp.Responses[0].AppendResult.MessageID, resp.Responses[6].AppendResult.MessageID)

	// vChannel2: indices 1, 4 should have the same result
	assert.Equal(t, resp.Responses[1].AppendResult.MessageID, resp.Responses[4].AppendResult.MessageID)

	// vChannel3: indices 3, 5 should have the same result
	assert.Equal(t, resp.Responses[3].AppendResult.MessageID, resp.Responses[5].AppendResult.MessageID)

	// Different vchannels should have different results
	assert.NotEqual(t, resp.Responses[0].AppendResult.MessageID, resp.Responses[1].AppendResult.MessageID)
	assert.NotEqual(t, resp.Responses[0].AppendResult.MessageID, resp.Responses[3].AppendResult.MessageID)
	assert.NotEqual(t, resp.Responses[1].AppendResult.MessageID, resp.Responses[3].AppendResult.MessageID)

	// Test case 2: All messages from the same vchannel
	messageIDCounter.Store(0)
	msgs2 := []message.MutableMessage{
		newInsertMessage(vChannel1),
		newInsertMessage(vChannel1),
		newInsertMessage(vChannel1),
	}

	resp2 := w.AppendMessages(ctx, msgs2...)
	assert.NoError(t, resp2.UnwrapFirstError())
	assert.Len(t, resp2.Responses, len(msgs2))

	// All responses should be the same (same vchannel -> same transaction result)
	assert.Equal(t, resp2.Responses[0].AppendResult.MessageID, resp2.Responses[1].AppendResult.MessageID)
	assert.Equal(t, resp2.Responses[0].AppendResult.MessageID, resp2.Responses[2].AppendResult.MessageID)

	// Test case 3: Single message
	resp3 := w.AppendMessages(ctx, newInsertMessage(vChannel2))
	assert.NoError(t, resp3.UnwrapFirstError())
	assert.Len(t, resp3.Responses, 1)
	assert.NotNil(t, resp3.Responses[0].AppendResult)
}
