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
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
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
	broadcastServce.EXPECT().Ack(mock.Anything, mock.Anything).Return(nil).Maybe()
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

	w.Local().GetLatestMVCCTimestampIfLocal(ctx, vChannel1)
	w.Local().GetMetricsIfLocal(ctx)

	resp = w.AppendMessages(ctx, newInsertMessage(vChannel1))
	assert.Error(t, resp.UnwrapFirstError())
}

func TestReleaseWithBlockedControlChannelLoader(t *testing.T) {
	store, closeStore, err := kvfactory.OpenMetaKV()
	require.NoError(t, err)
	entered, unblock, cleaned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(unblock) })
	defer mockey.Mock(kvfactory.OpenMetaKV).To(func() (kv.MetaKv, func(), error) {
		close(entered)
		<-unblock // TiKV construction can outlive cancellation of the loader.
		return store, func() {
			closeStore()
			close(cleaned)
		}, nil
	}).Build().UnPatch()
	defer resume()

	cli, _ := kvfactory.GetEtcdAndPath()
	w := newWALAccesser(cli)
	old := singleton
	singleton = w
	defer func() { singleton = old }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("loader did not start opening the catalog")
	}
	// An in-flight replication request may be waiting on the loader while
	// holding the accessor lifetime. It must also be released before Close waits.
	require.True(t, w.lifetime.Add(typeutil.LifetimeStateWorking))
	waiter := make(chan error, 1)
	go func() {
		_, err := w.controlChannel.Get(context.Background())
		w.lifetime.Done()
		waiter <- err
	}()
	require.NoError(t, Release())
	require.ErrorIs(t, <-waiter, context.Canceled)
	resume()
	select {
	case <-cleaned:
	case <-time.After(3 * time.Second):
		t.Fatal("loader did not release its store after the backend returned")
	}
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

func TestControlPChannelWaitsForWriterAdvertisement(t *testing.T) {
	client := newResolvePChannelInfoTestClient(t, &types.VersionedStreamingNodeAssignments{}, nil)
	mockey.PatchConvey("wait for the serving control channel across a handoff", t, func() {
		mockey.Mock((*resolvePChannelInfoAssignment).AssignmentDiscover).To(func(_ *resolvePChannelInfoAssignment, ctx context.Context, cb func(*types.VersionedStreamingNodeAssignments) error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			assert.NoError(t, cb(&types.VersionedStreamingNodeAssignments{}))
			assert.NoError(t, cb(&types.VersionedStreamingNodeAssignments{CChannel: &streamingpb.CChannelAssignment{Meta: &streamingpb.CChannelMeta{Pchannel: "p"}}}))
			return ctx.Err()
		}).Build()
		got, err := controlPChannel(t.Context(), client.Assignment())
		assert.NoError(t, err)
		assert.Equal(t, "p", got)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = controlPChannel(ctx, client.Assignment())
		assert.ErrorIs(t, err, context.Canceled)
	})
}
