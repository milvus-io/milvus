package consumer

import (
	"context"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_consumer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/consumer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/helper"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestResumableConsumer(t *testing.T) {
	i := 0
	c := mock_consumer.NewMockConsumer(t)
	ch := make(chan struct{})
	c.EXPECT().Done().Return(ch)
	c.EXPECT().Error().Return(errors.New("test"))
	c.EXPECT().Close().Return(nil)
	rc := NewResumableConsumer(func(ctx context.Context, opts *handler.ConsumerOptions) (consumer.Consumer, error) {
		switch i {
		case 0:
			i++
			result := opts.MessageHandler.Handle(message.HandleParam{
				Ctx: context.Background(),
				Message: message.NewImmutableMesasge(
					walimplstest.NewTestMessageID(123),
					[]byte("payload"),
					map[string]string{
						"key": "value",
						"_t":  "1",
						"_tt": message.EncodeUint64(456),
						"_v":  strconv.FormatInt(int64(rand.Int31n(2)), 10),
						"_lc": walimplstest.NewTestMessageID(123).Marshal(),
					}),
			})
			assert.True(t, result.MessageHandled)
			assert.NoError(t, result.Error)
			return c, nil
		case 1:
			i++
			return nil, errors.New("test")
		}
		newC := mock_consumer.NewMockConsumer(t)
		newC.EXPECT().Done().Return(make(<-chan struct{}))
		newC.EXPECT().Error().Return(errors.New("test"))
		newC.EXPECT().Close().Return(nil)
		return newC, nil
	}, &ConsumerOptions{
		PChannel:      "test",
		DeliverPolicy: options.DeliverPolicyAll(),
		DeliverFilters: []options.DeliverFilter{
			options.DeliverFilterTimeTickGT(1),
		},
		MessageHandler: adaptor.ChanMessageHandler(make(chan message.ImmutableMessage, 2)),
	})

	select {
	case <-rc.Done():
		t.Error("should not be done")
	case <-time.After(100 * time.Millisecond):
	}
	close(ch)
	select {
	case <-rc.Done():
		t.Error("should not be done")
	case <-time.After(100 * time.Millisecond):
	}

	rc.Close()
	<-rc.Done()
}

func TestHandler(t *testing.T) {
	ch := make(chan message.ImmutableMessage, 100)
	hNop := nopCloseHandler{
		Handler: adaptor.ChanMessageHandler(ch),
	}
	hNop.Handle(message.HandleParam{
		Ctx:     context.Background(),
		Message: message.NewImmutableMesasge(walimplstest.NewTestMessageID(123), []byte("payload"), nil),
	})
	assert.NotNil(t, <-ch)
	hNop.Close()
	select {
	case <-ch:
		panic("should not be closed")
	default:
	}
}

func TestResumableConsumerStopsOnWALCorruption(t *testing.T) {
	for _, cause := range []error{message.ErrCorruptedFrame, message.ErrCorruptedChunk} {
		for _, stage := range []string{"creation", "receive"} {
			t.Run(stage+"/"+cause.Error(), func(t *testing.T) {
				delivered := make(adaptor.ChanMessageHandler, 2)
				attempts := 0
				prefix := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
					WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().
					WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(walimplstest.NewTestMessageID(1))
				rc := NewResumableConsumer(func(ctx context.Context, opts *handler.ConsumerOptions) (consumer.Consumer, error) {
					attempts++
					if attempts > 1 {
						return nil, handler.ErrClientClosed
					}
					opts.MessageHandler.Handle(message.HandleParam{Ctx: ctx, Message: prefix})
					if stage == "creation" {
						return nil, merr.Combine(cause, status.NewUnrecoverableError("corrupt historical WAL record"))
					}
					scanner := helper.NewScannerHelper("corrupt")
					scanner.Finish(merr.Wrap(cause, "failed to consume"))
					return scanner, nil
				}, &ConsumerOptions{PChannel: "p", DeliverPolicy: options.DeliverPolicyAll(), MessageHandler: delivered})
				defer rc.Close()
				select {
				case <-rc.Done():
				case <-time.After(5 * time.Second):
					t.Fatal("consumer kept retrying after corruption")
				}
				require.ErrorIs(t, rc.Error(), cause)
				require.Equal(t, 1, attempts)
				require.Len(t, delivered, 1)
				require.Same(t, prefix, <-delivered)
			})
		}
	}
}

func TestResumableConsumerReconnectsAfterCleanEOF(t *testing.T) {
	attempts := 0
	rc := NewResumableConsumer(func(_ context.Context, _ *handler.ConsumerOptions) (consumer.Consumer, error) {
		attempts++
		s := helper.NewScannerHelper("reconnect")
		switch attempts {
		case 1:
			s.Finish(nil)
		case 2:
			s.Finish(message.ErrCorruptedFrame)
		default:
			return nil, handler.ErrClientClosed
		}
		return s, nil
	}, &ConsumerOptions{
		PChannel: "p", DeliverPolicy: options.DeliverPolicyAll(), MessageHandler: make(adaptor.ChanMessageHandler, 1),
	})
	defer rc.Close()
	select {
	case <-rc.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not reconnect after a clean end of stream")
	}
	require.Equal(t, 2, attempts)
	require.ErrorIs(t, rc.Error(), message.ErrCorruptedFrame)
}
