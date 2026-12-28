package fastpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestProduceRequestParity(t *testing.T) {
	field := func(n protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), v)
	}
	p := &streamingpb.ProduceRequest{Request: &streamingpb.ProduceRequest_Produce{Produce: &streamingpb.ProduceMessageRequest{RequestId: 42, Message: &messagespb.Message{Payload: []byte("body"), Properties: map[string]string{"v": "one"}}}}}
	wire, err := proto.Marshal(p)
	require.NoError(t, err)
	large := &streamingpb.ProduceRequest{Request: &streamingpb.ProduceRequest_Produce{Produce: &streamingpb.ProduceMessageRequest{RequestId: 43, Message: &messagespb.Message{Payload: make([]byte, producePayloadTailHeadroomMinLen), Properties: map[string]string{"v": "large"}}}}}
	largeWire, err := proto.Marshal(large)
	require.NoError(t, err)
	closeWire := field(2, nil)
	meta := field(1, field(2, field(2, append(field(1, []byte("w")), field(2, []byte("two"))...))))
	unknown := field(16, []byte("unknown"))
	for name, raw := range map[string][]byte{
		"empty": nil, "produce": wire, "produce_large": largeWire, "close": closeWire, "merge": append(append([]byte{}, wire...), meta...),
		"switch":         append(append(append([]byte{}, wire...), closeWire...), meta...),
		"to_close":       append(append([]byte{}, wire...), closeWire...),
		"unknown":        append(append([]byte{}, wire...), unknown...),
		"nested_unknown": field(1, append(field(2, unknown), unknown...)),
		"last_payload":   field(1, field(2, append(field(1, []byte("a")), field(1, []byte("last"))...))),
		"group":          {0x1b, 0x1c}, "bad_tag": {0}, "bad_length": {10, 12}, "bad_nested": field(1, field(2, []byte{10, 100})),
	} {
		t.Run(name, func(t *testing.T) {
			got, want := proto.Clone(p).(*streamingpb.ProduceRequest), proto.Clone(p).(*streamingpb.ProduceRequest)
			wantErr := proto.Unmarshal(raw, want)
			handled, gotErr := TryUnmarshal(got, raw)
			require.True(t, handled)
			require.Equal(t, wantErr != nil, gotErr != nil)
			require.True(t, proto.Equal(want, got))
			if payload := got.GetProduce().GetMessage().GetPayload(); len(payload) >= producePayloadTailHeadroomMinLen {
				require.GreaterOrEqual(t, cap(payload)-len(payload), producePayloadTailHeadroom)
			} else if len(payload) > 0 {
				require.Less(t, cap(payload)-len(payload), producePayloadTailHeadroom)
			}
		})
	}
}

func TestProduceDescriptors(t *testing.T) {
	for _, tc := range []struct {
		m     proto.Message
		names []protoreflect.Name
		kinds []protoreflect.Kind
	}{
		{&streamingpb.ProduceRequest{}, []protoreflect.Name{"produce", "close"}, []protoreflect.Kind{protoreflect.MessageKind, protoreflect.MessageKind}},
		{&streamingpb.ProduceMessageRequest{}, []protoreflect.Name{"request_id", "message"}, []protoreflect.Kind{protoreflect.Int64Kind, protoreflect.MessageKind}},
		{&messagespb.Message{}, []protoreflect.Name{"payload", "properties"}, []protoreflect.Kind{protoreflect.BytesKind, protoreflect.MessageKind}},
	} {
		fields := tc.m.ProtoReflect().Descriptor().Fields()
		require.Equal(t, len(tc.names), fields.Len())
		for i, name := range tc.names {
			fd := fields.ByNumber(protoreflect.FieldNumber(i + 1))
			require.NotNil(t, fd)
			require.Equal(t, name, fd.Name())
			require.Equal(t, tc.kinds[i], fd.Kind())
		}
	}
	fields := (&streamingpb.ProduceRequest{}).ProtoReflect().Descriptor().Fields()
	require.Equal(t, fields.Get(0).ContainingOneof(), fields.Get(1).ContainingOneof())
	require.True(t, (&messagespb.Message{}).ProtoReflect().Descriptor().Fields().ByNumber(2).IsMap())
}
