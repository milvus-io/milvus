package materializedview

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// projectedInsert shares the committed source body until a target consumer
// reads its columns. Only consumers requesting a wire representation encode it.
type projectedInsert struct {
	message.ImmutableInsertMessageV1
	project    func() *message.InsertRequest
	inputBytes int
}

func (m *projectedInsert) MustBody() *message.InsertRequest { return m.project() }
func (m *projectedInsert) Body(context.Context) (*message.InsertRequest, error) {
	return m.project(), nil
}
func (m *projectedInsert) EstimateSize() int { return m.inputBytes }
func (m *projectedInsert) Payload() []byte {
	bytes, err := proto.Marshal(m.project())
	if err != nil {
		panic(err)
	}
	return bytes
}

func (m *projectedInsert) IntoMessageProto() *messagespb.Message {
	msg := m.ImmutableInsertMessageV1.IntoMessageProto()
	msg.Payload = m.Payload()
	return msg
}

func (m *projectedInsert) IntoImmutableMessageProto() *commonpb.ImmutableMessage {
	msg := m.ImmutableInsertMessageV1.IntoImmutableMessageProto()
	msg.Payload = m.Payload()
	return msg
}
