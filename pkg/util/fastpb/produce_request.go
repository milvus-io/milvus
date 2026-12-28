package fastpb

import (
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

const (
	producePayloadTailHeadroom       = 512
	producePayloadTailHeadroomMinLen = 4 * 1024
)

// UnmarshalProduceRequest leaves writable space after large payloads (>= 4 KiB)
// for the WAL header assigned on ingress, avoiding memory amplification on tiny
// messages cached in WAB. The wire representation carries no padding.
func UnmarshalProduceRequest(b []byte, req *streamingpb.ProduceRequest) error {
	req.Reset()
	if err := decodeProduceFields(b, req); err != nil {
		return proto.Unmarshal(b, req)
	}
	return nil
}

// Only descend along produce.message.payload. Merge intervening fields with
// the generated decoder in wire order, including oneof switches and map entries.
func decodeProduceFields(b []byte, msg proto.Message) error {
	rest := b
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || isProto2Group(int(typ)) {
			return errMalformed
		}
		size := protowire.ConsumeFieldValue(num, typ, b[n:])
		if size < 0 {
			return errMalformed
		}
		next := b[n+size:]
		target := protowire.Number(1)
		if _, ok := msg.(*streamingpb.ProduceMessageRequest); ok {
			target = 2
		}
		if num == target && typ == protowire.BytesType {
			if prefix := len(rest) - len(b); prefix > 0 {
				if err := protoMerge(rest[:prefix], msg); err != nil {
					return err
				}
			}
			value, _ := protowire.ConsumeBytes(b[n:])
			switch m := msg.(type) {
			case *streamingpb.ProduceRequest:
				child := m.GetProduce()
				if child == nil {
					child = &streamingpb.ProduceMessageRequest{}
					m.Request = &streamingpb.ProduceRequest_Produce{Produce: child}
				}
				if err := decodeProduceFields(value, child); err != nil {
					return err
				}
			case *streamingpb.ProduceMessageRequest:
				if m.Message == nil {
					m.Message = &messagespb.Message{}
				}
				if err := decodeProduceFields(value, m.Message); err != nil {
					return err
				}
			case *messagespb.Message:
				tail := 0
				if len(value) >= producePayloadTailHeadroomMinLen {
					tail = producePayloadTailHeadroom
				}
				m.Payload = make([]byte, len(value), len(value)+tail)
				copy(m.Payload, value)
			}
			rest = next
		}
		b = next
	}
	if len(rest) == 0 {
		return nil
	}
	return protoMerge(rest, msg)
}
