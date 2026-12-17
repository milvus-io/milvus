package message

import (
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	bodyFormatV1     = "1"
	frameTrailerSize = 4
)

// ErrCorruptedFrame identifies an unsupported or structurally invalid WAL body frame.
var ErrCorruptedFrame = errors.New("corrupted WAL message body frame")

// Keep the original wire bytes even on error. Physical chunks can end anywhere
// in [body][plaintext header][uint32 BE header length], including in the length.
func newMessageImpl(raw []byte, props propertiesImpl) messageImpl {
	m := messageImpl{properties: props, wirePayload: raw, bodyBytes: raw}
	if props[messageBodyFormat] != bodyFormatV1 || IsChunkedPayload(&m) || props.Exist(messageHeader) || len(raw) < frameTrailerSize {
		return m
	}
	end := len(raw) - frameTrailerSize
	size := binary.BigEndian.Uint32(raw[end:])
	if uint64(size) <= uint64(end) {
		start := end - int(size)
		m.bodyBytes = raw[:start:start]
		m.headerBytes = raw[start:end:end]
		m.framed = true
	}
	return m
}

func (m *messageImpl) innerMessage() *messageImpl { return m }

func messageParts(msg BasicMessage) *messageImpl {
	if local, ok := msg.(interface{ innerMessage() *messageImpl }); ok {
		return local.innerMessage()
	}
	// Wrappers embedding only the public interface still expose the full wire proto.
	wire := msg.IntoMessageProto()
	m := newMessageImpl(wire.Payload, wire.Properties)
	m.sharedWire = true
	return &m
}

// ValidateMessageFrame checks complete records without decrypting or unmarshalling them.
// Physical chunks are validated on reassembly.
func ValidateMessageFrame(msg BasicMessage) error {
	if !msg.Properties().Exist(messageBodyFormat) || IsChunkedPayload(msg) {
		return nil
	}
	m := messageParts(msg)
	if !m.framed || m.properties[messageBodyFormat] != bodyFormatV1 || m.properties.Exist(messageHeader) {
		return ErrCorruptedFrame
	}
	return nil
}

func readMessageHeader(m *messageImpl, header proto.Message) error {
	if m.properties.Exist(messageBodyFormat) {
		if err := ValidateMessageFrame(m); err != nil {
			return err
		}
		return proto.Unmarshal(m.headerBytes, header)
	}
	value, ok := m.properties.Get(messageHeader)
	if !ok {
		return merr.WrapErrServiceInternalMsg("lost specialized header")
	}
	return DecodeProto(value, header)
}

func (m *messageImpl) overwriteHeader(header proto.Message) {
	if !m.framed {
		encoded, err := EncodeProto(header)
		if err != nil {
			panic(err)
		}
		m.properties.Set(messageHeader, encoded)
		return
	}
	h, err := proto.Marshal(header)
	if err != nil {
		panic(err)
	}
	m.replaceFrame(m.bodyBytes, h)
}

// Keep a contiguous wire image so immutable readers never need to cache it.
// Only an exclusively owned frame can reuse its backing array.
func (m *messageImpl) replaceFrame(body, header []byte) {
	if uint64(len(header)) > math.MaxUint32 {
		panic("WAL header length exceeds uint32")
	}
	size := len(body) + len(header) + frameTrailerSize
	raw := m.wirePayload
	if m.sharedWire || cap(raw) < size {
		raw = make([]byte, size)
	} else {
		raw = raw[:size]
	}
	// Copy the header first: it may still refer to the old tail when the body grows.
	copy(raw[len(body):], header)
	copy(raw, body)
	binary.BigEndian.PutUint32(raw[size-frameTrailerSize:], uint32(len(header)))
	*m = newMessageImpl(raw, m.properties)
}

func (m *messageImpl) cloneParts() messageImpl {
	clone := *m
	clone.properties = m.properties.Clone()
	clone.sharedWire = true
	return clone
}
