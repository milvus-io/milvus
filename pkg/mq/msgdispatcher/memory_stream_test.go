package msgdispatcher

import (
	"context"
	"encoding/binary"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/mq/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
)

type streamFactoryFunc func(context.Context) (msgstream.MsgStream, error)

func (f streamFactoryFunc) NewMsgStream(ctx context.Context) (msgstream.MsgStream, error) {
	return f(ctx)
}

func (f streamFactoryFunc) NewTtMsgStream(ctx context.Context) (msgstream.MsgStream, error) {
	return f(ctx)
}

// Each TimeTick seals one immutable pack. Positions identify the boundary between packs.
type memoryTopic struct {
	sync.Mutex
	pending []msgstream.TsMsg
	packs   []*msgstream.ConsumeMsgPack
	changed chan struct{}
}

type memoryStream struct {
	msgstream.MsgStream
	topicFor func(string) *memoryTopic
	topic    *memoryTopic
	channel  string
	offset   int
	start    sync.Once
	ctx      context.Context
	cancel   context.CancelFunc
	output   chan *msgstream.ConsumeMsgPack
}

func newMockFactory() msgstream.Factory {
	topics := make(map[string]*memoryTopic)
	var mu sync.Mutex
	topicFor := func(name string) *memoryTopic {
		mu.Lock()
		defer mu.Unlock()
		if topics[name] == nil {
			topics[name] = &memoryTopic{changed: make(chan struct{})}
		}
		return topics[name]
	}
	return streamFactoryFunc(func(ctx context.Context) (msgstream.MsgStream, error) {
		ctx, cancel := context.WithCancel(ctx)
		return &memoryStream{topicFor: topicFor, ctx: ctx, cancel: cancel, output: make(chan *msgstream.ConsumeMsgPack)}, nil
	})
}

func (s *memoryStream) AsProducer(_ context.Context, channels []string) {
	s.channel = channels[0]
	s.topic = s.topicFor(s.channel)
}

func (s *memoryStream) Produce(_ context.Context, pack *msgstream.MsgPack) error {
	t := s.topic
	t.Lock()
	defer t.Unlock()
	for _, msg := range pack.Msgs {
		if msg.Type() != commonpb.MsgType_TimeTick {
			t.pending = append(t.pending, msg)
			continue
		}
		idx := len(t.packs)
		begin := &Pos{ChannelName: s.channel, MsgID: binary.BigEndian.AppendUint64(nil, 0)}
		if idx > 0 {
			begin = t.packs[idx-1].EndPositions[0]
		}
		end := &Pos{ChannelName: s.channel, Timestamp: msgstream.GetTimestamp(msg), MsgID: binary.BigEndian.AppendUint64(nil, uint64(idx+1))}
		t.packs = append(t.packs, msgstream.BuildConsumeMsgPack(&msgstream.MsgPack{BeginTs: begin.Timestamp, EndTs: end.Timestamp, Msgs: t.pending, StartPositions: []*Pos{begin}, EndPositions: []*Pos{end}}))
		t.pending = nil
		close(t.changed)
		t.changed = make(chan struct{})
	}
	return nil
}

func (s *memoryStream) AsConsumer(_ context.Context, channels []string, _ string, position common.SubscriptionInitialPosition) error {
	s.topic = s.topicFor(channels[0])
	if position == common.SubscriptionPositionLatest {
		s.topic.Lock()
		s.offset = len(s.topic.packs)
		s.topic.Unlock()
	}
	return nil
}

func (s *memoryStream) Seek(_ context.Context, pos []*Pos, _ bool) error {
	s.offset = int(binary.BigEndian.Uint64(pos[0].MsgID))
	return nil
}

func (s *memoryStream) GetUnmarshalDispatcher() msgstream.UnmarshalDispatcher {
	return (&msgstream.ProtoUDFactory{}).NewUnmarshalDispatcher()
}

func (s *memoryStream) Chan() <-chan *msgstream.ConsumeMsgPack {
	s.start.Do(func() { go s.read() })
	return s.output
}

func (s *memoryStream) read() {
	defer close(s.output)
	for {
		s.topic.Lock()
		if s.offset == len(s.topic.packs) {
			changed := s.topic.changed
			s.topic.Unlock()
			select {
			case <-s.ctx.Done():
				return
			case <-changed:
				continue
			}
		}
		pack := s.topic.packs[s.offset]
		s.offset++
		s.topic.Unlock()
		select {
		case <-s.ctx.Done():
			return
		case s.output <- pack:
		}
	}
}

func (s *memoryStream) Close() { s.cancel() }
