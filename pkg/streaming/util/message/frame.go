package message

import (
	"encoding/base64"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	bodyFormatV1                   = "1"
	frameTrailerSize               = 4
	headerOverwriteHeadroom        = 512
	headerOverwriteHeadroomMinBody = 4 * 1024
)

// ErrCorruptedFrame identifies an unsupported or structurally invalid WAL body frame.
var ErrCorruptedFrame = errors.New("corrupted WAL message body frame")

func newMessageImpl(raw []byte, props propertiesImpl) messageImpl {
	m := messageImpl{properties: props, wirePayload: raw, bodyBytes: raw}
	if props[messageBodyFormat] == bodyFormatV1 && !IsChunkedPayload(&m) && !props.Exist(messageHeader) && len(raw) >= frameTrailerSize {
		end := len(raw) - frameTrailerSize
		n := binary.BigEndian.Uint32(raw[end:])
		if uint64(n) <= uint64(end) {
			start := end - int(n)
			m.bodyBytes = raw[:start:start]
			m.headerBytes = raw[start:end:end]
			m.framed = true
		}
	}
	return m
}

func (m *messageImpl) innerMessage() *messageImpl { return m }

// Wrappers embedding the public interface (e.g. scanner source markers) expose
// the wire proto but do not forward private methods.
func messageParts(msg BasicMessage) *messageImpl {
	if local, ok := msg.(interface{ innerMessage() *messageImpl }); ok {
		return local.innerMessage()
	}
	wire := msg.IntoMessageProto()
	m := newMessageImpl(wire.Payload, wire.Properties)
	m.sharedWire = true
	return &m
}

// ValidateMessageFrame checks the container after assembly, without decrypting its body.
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

func readMessageHeader(msg BasicMessage, header proto.Message) error {
	if msg.Properties().Exist(messageBodyFormat) {
		if err := ValidateMessageFrame(msg); err != nil {
			return err
		}
		return proto.Unmarshal(messageParts(msg).headerBytes, header)
	}
	value, ok := msg.Properties().Get(messageHeader)
	if !ok {
		return merr.WrapErrServiceInternalMsg("lost specialized header")
	}
	return DecodeProto(value, header)
}

func appendHeaderTrailer(body, header []byte) []byte {
	return appendHeaderLen(append(body, header...), len(header))
}

func appendHeaderLen(raw []byte, headerLen int) []byte {
	if uint64(headerLen) > math.MaxUint32 {
		panic("WAL header length exceeds uint32")
	}
	return binary.BigEndian.AppendUint32(raw, uint32(headerLen))
}

func (m *messageImpl) wireSize() int {
	if m.framed {
		return len(m.bodyBytes) + len(m.headerBytes) + frameTrailerSize
	}
	return len(m.bodyBytes)
}

func (m *messageImpl) serializedPayload() []byte {
	if m.wirePayload != nil {
		return m.wirePayload
	}
	if !m.framed {
		return m.bodyBytes
	}
	buf := make([]byte, len(m.bodyBytes), m.wireSize())
	copy(buf, m.bodyBytes)
	return appendHeaderTrailer(buf, m.headerBytes)
}

func (m *messageImpl) overwriteHeader(header proto.Message) {
	size := proto.Size(header)
	if uint64(size) > math.MaxUint32 {
		panic("WAL header length exceeds uint32")
	}
	start := len(m.bodyBytes)
	if m.framed && !m.sharedWire && m.wirePayload != nil && cap(m.wirePayload)-start >= size+frameTrailerSize {
		raw, err := (proto.MarshalOptions{}).MarshalAppend(m.wirePayload[:start], header)
		if err != nil {
			panic(err)
		}
		m.headerBytes = raw[start:len(raw):len(raw)]
		m.wirePayload = binary.BigEndian.AppendUint32(raw, uint32(len(raw)-start))
		return
	}
	h, err := proto.Marshal(header)
	if err != nil {
		panic(err)
	}
	m.setFramedHeader(h)
}

func (m *messageImpl) setFramedHeader(h []byte) {
	m.headerBytes = h
	m.framed = true
	m.wirePayload = nil
	m.sharedWire = false
	m.properties.Delete(messageHeader)
	m.properties.Set(messageBodyFormat, bodyFormatV1)
}

func (m *messageImpl) normalizeLegacyHeader() *messageImpl {
	value, ok := m.properties.Get(messageHeader)
	if !ok || m.properties.Exist(messageBodyFormat) {
		return m
	}
	h, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		panic(err)
	}
	normalized := m.cloneParts()
	normalized.setFramedHeader(h)
	return &normalized
}

func (m *messageImpl) cloneParts() messageImpl {
	clone := *m
	clone.properties = m.properties.Clone()
	clone.sharedWire = true
	clone.insertOrUpsertProjectionCache = nil
	if m.fallbackCipher != nil {
		cfg := *m.fallbackCipher
		clone.fallbackCipher = &cfg
	}
	return clone
}
