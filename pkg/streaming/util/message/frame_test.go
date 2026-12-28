package message

import (
	"bytes"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

// Every registered header can be logged during a WAL append retry.
func TestLogRegisteredFramedHeaders(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info"})
	for typ := range messageTypeVersionSpecializedMap {
		msg := NewMutableMessageBeforeAppend(make([]byte, frameTrailerSize), map[string]string{
			messageTypeKey:    typ.MessageType.marshal(),
			messageVersion:    typ.Version.String(),
			messageBodyFormat: bodyFormatV1,
		})
		mlog.Info(t.Context(), "framed header", mlog.Object("message", msg))
	}
	require.Contains(t, sink.String(), "collectionID")
	require.NotContains(t, sink.String(), "headerDecodeError")
}

func TestFrameCorruption(t *testing.T) {
	for _, tc := range []struct {
		name, version string
		raw           []byte
		legacy        bool
	}{
		{"unknown", "2", nil, false}, {"empty", "", nil, false}, {"mixed", "1", make([]byte, 4), true}, {"truncated", "1", []byte{0, 0}, false}, {"out_of_bounds", "1", []byte{0, 0, 0, 1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props := propertiesImpl{messageBodyFormat: tc.version, messageTimeTick: EncodeUint64(1)}
			if tc.legacy {
				props.Set(messageHeader, "")
			}
			m := NewImmutableMesasge(testMessageID("1"), tc.raw, props)
			require.ErrorIs(t, ValidateMessageFrame(m), ErrCorruptedFrame)
			_, err := TryDecryptPayload(m)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			var a ChunkAssembler
			_, _, err = a.Push(m)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			left, right := props.Clone(), props.Clone()
			left.Set(messageChunkIndex, "0")
			right.Set(messageChunkIndex, "1")
			left.Set(messageChunkTotal, "2")
			right.Set(messageChunkTotal, "2")
			_, _, err = a.Push(NewImmutableMesasge(testMessageID("1"), tc.raw, left))
			require.NoError(t, err)
			_, _, err = a.Push(NewImmutableMesasge(testMessageID("2"), nil, right))
			require.ErrorIs(t, err, ErrCorruptedFrame)
		})
	}
}

func TestFrameHeaderOwnershipAndChunking(t *testing.T) {
	bodyText := strings.Repeat("b", headerOverwriteHeadroomMinBody)
	newInsert := func() MutableMessage {
		return NewInsertMessageBuilderV1().WithHeader(&InsertMessageHeader{CollectionId: 1}).WithBody(&msgpb.InsertRequest{CollectionName: bodyText}).WithVChannel("v").MustBuildMutable().WithTimeTick(1).WithLastConfirmedUseMessageID()
	}
	small := NewInsertMessageBuilderV1().WithHeader(&InsertMessageHeader{CollectionId: 1}).WithBody(&msgpb.InsertRequest{CollectionName: "tiny"}).WithVChannel("v").MustBuildMutable()
	smallWire := small.IntoMessageProto().Payload
	require.Less(t, cap(smallWire)-len(smallWire), headerOverwriteHeadroom)
	raw := newInsert()
	m := MustAsMutableInsertMessageV1(raw)
	wire := m.IntoMessageProto().Payload
	body := slices.Clone(m.Payload())
	h := m.Header()
	h.CollectionId = 333
	m.OverwriteHeader(h)
	require.Same(t, &wire[0], &m.IntoMessageProto().Payload[0])
	require.Equal(t, body, m.Payload())
	clone := CloneMutableMessage(raw)
	im := raw.IntoImmutableMessage(testMessageID("1"))
	h.CollectionId = 444
	m.OverwriteHeader(h)
	require.Nil(t, messageParts(raw).wirePayload)
	require.EqualValues(t, 333, MustAsMutableInsertMessageV1(clone).Header().CollectionId)
	require.EqualValues(t, 333, MustAsImmutableInsertMessageV1(im).Header().CollectionId)
	long := &InsertMessageHeader{IdempotentResult: NewIdempotentInsertResult(make([]uint32, 2000), nil)}
	expected := newInsert()
	MustAsMutableInsertMessageV1(expected).OverwriteHeader(long)
	require.Nil(t, messageParts(expected).wirePayload)
	m.OverwriteHeader(long)
	split := raw.IntoImmutableMessage(testMessageID("1"))
	wire = expected.IntoMessageProto().Payload
	for _, size := range []int{1, 4, 7, len(body), len(body) + 1, len(wire) - 2, len(wire), len(wire) + 1} {
		var parts []byte
		for _, c := range SplitIntoChunks(raw, size) {
			parts = append(parts, c.IntoMessageProto().Payload...)
		}
		require.Equal(t, wire, parts)
	}
	var wg sync.WaitGroup
	for _, record := range []ImmutableMessage{im, split} {
		want := slices.Clone(record.IntoImmutableMessageProto().Payload)
		for range 8 {
			wg.Go(func() {
				for range 4 {
					typed := MustAsImmutableInsertMessageV1(record)
					if typed.Header() == nil || typed.MustBody().GetCollectionName() != bodyText || !bytes.Equal(want, record.IntoImmutableMessageProto().Payload) {
						t.Error("immutable snapshot changed")
						return
					}
					if err := record.MarshalLogObject(mlog.NewTextEncoderByConfig(&mlog.Config{})); err != nil {
						t.Error(err)
					}
					if !bytes.Equal(want, record.IntoMessageProto().Payload) {
						t.Error("immutable wire changed")
					}
				}
			})
		}
	}
	wg.Wait()
	require.Nil(t, messageParts(split).wirePayload)
}

func TestNormalizeLegacyHeader(t *testing.T) {
	h := &InsertMessageHeader{CollectionId: 123}
	v, err := EncodeProto(h)
	require.NoError(t, err)
	legacy := NewMutableMessageBeforeAppend([]byte("body"), map[string]string{messageHeader: v})
	require.Same(t, legacy, SplitIntoChunks(legacy, 0)[0])
	normalized := SplitIntoChunks(legacy, 1024)[0]
	require.NoError(t, ValidateMessageFrame(normalized))
	require.True(t, legacy.Properties().Exist(messageHeader))
	require.False(t, normalized.Properties().Exist(messageHeader))
	require.Equal(t, legacy.Payload(), normalized.Payload())
	var got InsertMessageHeader
	require.NoError(t, readMessageHeader(legacy, &got))
	require.EqualValues(t, 123, got.CollectionId)
	require.NoError(t, readMessageHeader(normalized, &got))
	require.EqualValues(t, 123, got.CollectionId)
}
