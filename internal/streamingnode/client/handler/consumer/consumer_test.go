package consumer

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestConsumer(t *testing.T) {
	resultCh := make(adaptor.ChanMessageHandler, 1)
	c := newMockedConsumerImpl(t, context.Background(), resultCh)

	mmsg, _ := message.NewInsertMessageBuilderV1().
		WithHeader(&message.InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{}).
		WithVChannel("test-1").
		BuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(1), mmsg)

	msg := <-resultCh
	assert.True(t, msg.MessageID().EQ(walimplstest.NewTestMessageID(1)))

	txnCtx := message.TxnContext{
		TxnID:     1,
		Keepalive: time.Second,
	}
	mmsg, _ = message.NewBeginTxnMessageBuilderV2().
		WithVChannel("test-1").
		WithHeader(&message.BeginTxnMessageHeader{}).
		WithBody(&message.BeginTxnMessageBody{}).
		BuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(2), mmsg.WithTxnContext(txnCtx))

	mmsg, _ = message.NewInsertMessageBuilderV1().
		WithVChannel("test-1").
		WithHeader(&message.InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{}).
		BuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(3), mmsg.WithTxnContext(txnCtx))

	mmsg, _ = message.NewCommitTxnMessageBuilderV2().
		WithVChannel("test-1").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		BuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(4), mmsg.WithTxnContext(txnCtx))

	msg = <-resultCh
	assert.True(t, msg.MessageID().EQ(walimplstest.NewTestMessageID(4)))
	assert.Equal(t, msg.TxnContext().TxnID, txnCtx.TxnID)
	assert.Equal(t, message.MessageTypeTxn, msg.MessageType())

	c.consumer.Close()
	<-c.consumer.Done()
	assert.NoError(t, c.consumer.Error())
}

func TestRemoteConsumerWithPendingMsgPack(t *testing.T) {
	for _, kind := range []string{"delete", "transaction"} {
		t.Run(kind, func(t *testing.T) {
			h := adaptor.NewMsgPackAdaptorHandler()
			// Cancel the previous consumer while its pack has no reader.
			oldCtx, cancel := context.WithCancel(t.Context())
			cancel()
			lastConfirmed := rmq.NewRmqID(1)
			pending := message.CreateTestInsertMessage(t, 1, 1, 60, lastConfirmed).IntoImmutableMessage(rmq.NewRmqID(60))
			result := h.Handle(message.HandleParam{Ctx: oldCtx, Message: pending})
			require.True(t, result.MessageHandled)
			require.ErrorIs(t, result.Error, context.Canceled)

			var frames []*streamingpb.ConsumeResponse
			addFrame := func(tt uint64, msg message.MutableMessage) {
				immutable := msg.WithTimeTick(tt).WithLastConfirmed(lastConfirmed).IntoImmutableMessage(rmq.NewRmqID(int64(tt)))
				frames = append(frames, consumeResponse(immutable))
			}
			del := message.NewDeleteMessageBuilderV1().WithVChannel("v1").
				WithHeader(&message.DeleteMessageHeader{}).WithBody(&msgpb.DeleteRequest{}).MustBuildMutable()
			if kind == "transaction" {
				txn := message.TxnContext{TxnID: 1, Keepalive: time.Second}
				begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
					WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
				commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
					WithHeader(&message.CommitTxnMessageHeader{BodyCnt: 1}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
				addFrame(58, begin.WithTxnContext(txn))
				addFrame(59, del.WithTxnContext(txn))
				addFrame(61, commit.WithTxnContext(txn))
			} else {
				addFrame(61, del)
			}
			addFrame(68, message.CreateTestInsertMessage(t, 1, 1, 68, lastConfirmed))

			client := handshakeClient(t, func(stream streamingpb.StreamingNodeHandlerService_ConsumeServer) error {
				created := firstHandshakeResponse()
				created.GetCreate().WalName = lastConfirmed.WALName().String()
				if err := stream.Send(created); err != nil {
					return err
				}
				if _, err := stream.Recv(); err != nil {
					return err
				}
				if err := stream.Send(successfulHandshakeResponse()); err != nil {
					return err
				}
				for _, frame := range frames {
					if err := stream.Send(frame); err != nil {
						return err
					}
				}
				return nil
			})
			opts := handshakeOptions(h)
			opts.DeliverPolicy = options.DeliverPolicyStartFrom(lastConfirmed)
			opts.DeliverFilters = []options.DeliverFilter{options.DeliverFilterTimeTickGT(60)}
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			c, err := CreateConsumer(ctx, opts, client)
			require.NoError(t, err)
			var ticks []uint64
			for pack := range h.Chan() {
				for _, msg := range pack.Msgs {
					ticks = append(ticks, msg.GetTimestamp())
				}
			}
			require.NoError(t, c.Error())
			require.Equal(t, []uint64{60, 61, 68}, ticks)
		})
	}
}

func TestConsumerWithCancellation(t *testing.T) {
	resultCh := make(adaptor.ChanMessageHandler, 1)
	ctx, cancel := context.WithCancel(context.Background())
	c := newMockedConsumerImpl(t, ctx, resultCh)

	mmsg, _ := message.NewInsertMessageBuilderV1().
		WithHeader(&message.InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{}).
		WithVChannel("test-1").
		BuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(1), mmsg)
	// The recv goroutinue will be blocked until the context is canceled.
	mmsg, _ = message.NewInsertMessageBuilderV1().
		WithHeader(&message.InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{}).
		WithVChannel("test-1").
		BuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(1), mmsg)

	// The background recv loop should be started.
	time.Sleep(20 * time.Millisecond)

	go func() {
		c.consumer.Close()
	}()

	select {
	case <-c.consumer.Done():
		panic("should not reach here")
	case <-time.After(10 * time.Millisecond):
	}

	cancel()
	select {
	case <-c.consumer.Done():
	case <-time.After(20 * time.Millisecond):
		panic("should not reach here")
	}
	assert.ErrorIs(t, c.consumer.Error(), context.Canceled)
}

type mockedConsumer struct {
	consumer Consumer
	recvCh   chan *streamingpb.ConsumeResponse
}

func newMockedConsumerImpl(t *testing.T, ctx context.Context, h message.Handler) *mockedConsumer {
	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ConsumeClient(t)
	recvCh := make(chan *streamingpb.ConsumeResponse, 10)
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ConsumeResponse, error) {
		msg, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	})
	sendCh := make(chan *streamingpb.ConsumeRequest, 10)
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(cr *streamingpb.ConsumeRequest) error {
		sendCh <- cr
		return nil
	})
	c.EXPECT().Consume(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		recvCh <- &streamingpb.ConsumeResponse{Response: &streamingpb.ConsumeResponse_Close{}}
		close(recvCh)
		return nil
	})

	opts := &ConsumerOptions{
		VChannel: "test-1",
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: "test", Term: 1},
			Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
		},
		DeliverPolicy: options.DeliverPolicyAll(),
		DeliverFilters: []options.DeliverFilter{
			options.DeliverFilterTimeTickGT(100),
		},
		MessageHandler: h,
	}

	recvCh <- &streamingpb.ConsumeResponse{
		Response: &streamingpb.ConsumeResponse_Create{
			Create: &streamingpb.CreateConsumerResponse{},
		},
	}
	recvCh <- &streamingpb.ConsumeResponse{
		Response: &streamingpb.ConsumeResponse_CreateVchannel{
			CreateVchannel: &streamingpb.CreateVChannelConsumerResponse{
				Response: &streamingpb.CreateVChannelConsumerResponse_ConsumerId{
					ConsumerId: 1,
				},
			},
		},
	}
	consumer, err := CreateConsumer(ctx, opts, c)
	if err != nil {
		panic(err)
	}

	return &mockedConsumer{
		consumer: consumer,
		recvCh:   recvCh,
	}
}

func newConsumeResponse(id message.MessageID, msg message.MutableMessage) *streamingpb.ConsumeResponse {
	msg.WithTimeTick(tsoutil.ComposeTSByTime(time.Now()))
	msg.WithLastConfirmed(walimplstest.NewTestMessageID(0))
	return consumeResponse(msg.IntoImmutableMessage(id))
}

func consumeResponse(immutableMsg message.ImmutableMessage) *streamingpb.ConsumeResponse {
	return &streamingpb.ConsumeResponse{
		Response: &streamingpb.ConsumeResponse_Consume{
			Consume: &streamingpb.ConsumeMessageReponse{
				Message: immutableMsg.IntoImmutableMessageProto(),
			},
		},
	}
}

func TestConsumerRejectsCorruptFrameBeforeDelivery(t *testing.T) {
	for _, txn := range []bool{false, true} {
		h := make(adaptor.ChanMessageHandler, 1)
		c := newMockedConsumerImpl(t, t.Context(), h)
		bad := message.NewMutableMessageBeforeAppend([]byte{1}, map[string]string{"_t": "1", "_v": "1", "_bf": "1"})
		if txn {
			bad = bad.WithTxnContext(message.TxnContext{TxnID: 1, Keepalive: time.Second})
		}
		c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(1), bad)
		select {
		case <-c.consumer.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("consumer did not stop at invalid frame")
		}
		require.ErrorIs(t, c.consumer.Error(), message.ErrCorruptedFrame)
		require.ErrorIs(t, c.consumer.Close(), message.ErrCorruptedFrame)
		require.Empty(t, h)
	}
}

func TestConsumerMalformedTxnHeader(t *testing.T) {
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("p_1v0").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("p_1v0").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
	txn := message.TxnContext{TxnID: 1, Keepalive: time.Second}
	start := begin.WithTxnContext(txn).WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(1))
	commit.WithTxnContext(txn)
	for _, m := range []message.MutableMessage{begin, commit} {
		t.Run(m.MessageType().String(), func(t *testing.T) {
			c := &consumerImpl{ctx: t.Context(), logger: mlog.With()}
			for _, framed := range []bool{false, true} {
				if m.MessageType() == message.MessageTypeCommitTxn {
					require.NoError(t, c.handleTxnMessage(start))
					require.NotNil(t, c.txnBuilder)
				}
				wire := message.CloneMutableMessage(m).IntoMessageProto()
				wire.Properties["_h"] = "!"
				if framed {
					delete(wire.Properties, "_h")
					wire.Properties["_bf"] = "1"
					wire.Payload = []byte{1}
				}
				bad := message.NewImmutableMesasge(walimplstest.NewTestMessageID(2), wire.Payload, wire.Properties)
				err := c.handleTxnMessage(bad)
				if framed {
					require.ErrorIs(t, err, message.ErrCorruptedFrame)
				} else {
					require.NoError(t, err)
				}
				require.Nil(t, c.txnBuilder)
			}
		})
	}
}

func TestConsumerRejectsMissingMessageID(t *testing.T) {
	h := make(adaptor.ChanMessageHandler, 1)
	c := newMockedConsumerImpl(t, t.Context(), h)
	resp := newConsumeResponse(walimplstest.NewTestMessageID(1), message.NewInsertMessageBuilderV1().
		WithVChannel("v1").WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).MustBuildMutable())
	resp.GetConsume().Message.Id = nil
	c.recvCh <- &streamingpb.ConsumeResponse{} // Unknown extensions must not mask the following error.
	c.recvCh <- resp
	require.ErrorIs(t, c.consumer.Close(), message.ErrInvalidMessageID)
	require.Empty(t, h)
}

func TestConsumerStopsOnTxnHandlerCorruption(t *testing.T) {
	h := &handshakeHandler{}
	handle := mockey.Mock((*handshakeHandler).Handle).Return(message.HandleResult{Error: message.ErrCorruptedFrame}).Build()
	defer handle.UnPatch()
	c := newMockedConsumerImpl(t, t.Context(), h)
	txn := message.TxnContext{TxnID: 1, Keepalive: time.Second}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(1), begin.WithTxnContext(txn))
	c.recvCh <- newConsumeResponse(walimplstest.NewTestMessageID(2), commit.WithTxnContext(txn))
	require.ErrorIs(t, c.consumer.Close(), message.ErrCorruptedFrame)
	require.Equal(t, 1, handle.Times())
	require.Eventually(t, func() bool { return h.closed.Load() == 1 }, time.Second, time.Millisecond)
}

func TestConsumerTxnSequenceGuards(t *testing.T) {
	c := &consumerImpl{ctx: t.Context(), logger: mlog.With()}
	begin := message.NewBeginTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
	commit := message.NewCommitTxnMessageBuilderV2().WithVChannel("v1").
		WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable()
	body := message.NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).MustBuildMutable()
	txn := message.TxnContext{TxnID: 1, Keepalive: time.Second}
	deliver := func(m message.MutableMessage) error {
		return c.handleTxnMessage(m.WithTxnContext(txn).IntoImmutableMessage(walimplstest.NewTestMessageID(1)))
	}
	require.PanicsWithValue(t, "unreachable code: txn builder should not be nil if we receive a commit txn message", func() { _ = deliver(commit) })
	require.PanicsWithValue(t, "unreachable code: txn builder should not be nil if we receive a non-begin txn message", func() { _ = deliver(body) })
	start := begin.WithTxnContext(txn).IntoImmutableMessage(walimplstest.NewTestMessageID(1))
	require.NoError(t, c.handleTxnMessage(start))
	require.PanicsWithValue(t, "unreachable code: txn builder should be nil if we receive a begin txn message", func() { _ = c.handleTxnMessage(start) })
}
