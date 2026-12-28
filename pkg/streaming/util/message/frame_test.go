package message

import (
	"bytes"
	"context"
	"maps"
	"os"
	"strconv"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

// These are serialized messagespb.Message records from the 3.1 builders at
// 2953f3b5b0. No 3.0 encoder is involved in constructing the fixtures.
func frameFixture(t *testing.T, name string) *messagespb.Message {
	t.Helper()
	data, err := os.ReadFile("testdata/frame_3_1/" + name + ".pb")
	require.NoError(t, err)
	var wire messagespb.Message
	require.NoError(t, proto.Unmarshal(data, &wire))
	require.Equal(t, "1", wire.Properties["_bf"])
	require.NotContains(t, wire.Properties, "_h")
	return &wire
}

func frameID(n int) MessageID {
	return MustUnmarshalMessageID(&commonpb.MessageID{WALName: commonpb.WALName_Test, Id: strconv.Itoa(n)})
}

func TestReadFramedRecordsFrom31(t *testing.T) {
	read := func(name string) ImmutableMessage {
		t.Helper()
		wire := frameFixture(t, name)
		m := NewImmutableMesasge(frameID(1), wire.Payload, wire.Properties)
		require.NoError(t, ValidateMessageFrame(m))
		require.True(t, proto.Equal(wire, m.IntoMessageProto()))
		require.Equal(t, wire.Payload, m.IntoImmutableMessageProto().Payload)
		body, err := TryDecryptPayload(m)
		require.NoError(t, err)
		require.Equal(t, m.Payload(), body)
		require.LessOrEqual(t, len(body)+4, len(wire.Payload))
		return m
	}

	v1 := MustAsImmutableInsertMessageV1(read("insert_v1"))
	require.EqualValues(t, 42, v1.Header().GetCollectionId())
	require.Equal(t, "orders", v1.MustBody().GetCollectionName())
	require.Equal(t, []int64{100, 103}, v1.MustBody().GetRowIDs())

	v2 := MustAsImmutableInsertMessageV2(read("insert_v2"))
	require.EqualValues(t, 88, v2.Header().GetPartitions()[0].GetSegmentAssignment().GetSegmentId())
	require.Equal(t, []int64{100, 103}, v2.MustBody().GetRows().GetRowIds().GetData())

	upsert := MustAsImmutableUpsertMessageV2(read("upsert"))
	require.EqualValues(t, 52, upsert.MessageType())
	require.EqualValues(t, 3, upsert.Header().GetSchemaVersion())
	effect := upsert.MustBody().GetDeleteEffects()[0]
	require.NotNil(t, effect.GetAllPartitions())
	require.Equal(t, []int64{11, 12}, effect.GetPrimaryKeys().GetIntId().GetData())

	deletion := MustAsImmutableDeleteMessageV1(read("delete"))
	require.EqualValues(t, 2, deletion.Header().GetRows())
	require.Equal(t, []int64{11, 12}, deletion.MustBody().GetPrimaryKeys().GetIntId().GetData())

	recovery := MustAsImmutableRecoveryBarrierMessageV2(read("recovery_barrier"))
	require.EqualValues(t, 701, recovery.MessageType())
	require.NotNil(t, recovery.MustBody())
	mvcc := MustAsImmutableMVCCBarrierMessageV2(read("mvcc_barrier"))
	require.EqualValues(t, 702, mvcc.MessageType())
	require.Equal(t, []string{"wal_42v0"}, mvcc.Header().GetVchannels())
	require.NotNil(t, mvcc.MustBody())

	wire := frameFixture(t, "drop_collection")
	broadcast := NewBroadcastMutableMessageBeforeAppend(wire.Payload, wire.Properties)
	require.NoError(t, broadcast.MarshalLogObject(mlog.NewTextEncoderByConfig(&mlog.Config{})))
	require.Panics(t, func() { broadcast.SplitIntoMutableMessage() })
	drop := MustAsBroadcastDropCollectionMessageV1(broadcast)
	require.EqualValues(t, 42, drop.Header().GetCollectionId())
	require.Equal(t, "orders", drop.MustBody().GetCollectionName())
	split := broadcast.WithBroadcastID(9).SplitIntoMutableMessage()
	require.Len(t, split, 1)
	im := split[0].WithTimeTick(9).WithLastConfirmedUseMessageID().IntoImmutableMessage(frameID(2))
	require.NoError(t, im.MarshalLogObject(mlog.NewTextEncoderByConfig(&mlog.Config{})))
	copy := MustAsBroadcastDropCollectionMessageV1(im.IntoBroadcastMutableMessage())
	copy.OverwriteHeader(&DropCollectionMessageHeader{CollectionId: 77})
	require.EqualValues(t, 42, MustAsImmutableDropCollectionMessageV1(im).Header().GetCollectionId())
	require.EqualValues(t, 77, MustAsBroadcastDropCollectionMessageV1(copy.BroadcastMessage()).Header().GetCollectionId())
}

func TestEncryptedFrameAndPhysicalChunks(t *testing.T) {
	resetCipher(t)
	wire := frameFixture(t, "encrypted")
	plain := frameFixture(t, "insert_v1")
	body := NewMutableMessageBeforeAppend(plain.Payload, plain.Properties).Payload()
	assembler := NewChunkAssembler()
	var logical ImmutableMessage
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info"})
	for i := range 3 {
		chunk := frameFixture(t, "chunk_"+strconv.Itoa(i))
		physical := NewMutableMessageBeforeAppend(chunk.Payload, chunk.Properties)
		im := physical.IntoImmutableMessage(frameID(i + 1))
		mlog.Info(t.Context(), "chunk", mlog.Object("mutable", physical), mlog.Object("immutable", im))
		require.True(t, IsChunkedPayload(im))
		got, handled, err := assembler.Push(im)
		require.NoError(t, err)
		require.True(t, handled)
		if i < 2 {
			require.Nil(t, got)
		}
		logical = got
	}
	require.Contains(t, sink.String(), "chunkIndex")
	require.NotContains(t, sink.String(), "headerDecodeError")
	require.NotNil(t, logical)
	require.Equal(t, frameID(1), logical.MessageID())
	require.True(t, proto.Equal(wire, logical.IntoMessageProto()))
	require.False(t, IsChunkedPayload(logical))

	// There is no cipher provider yet. Header access, logging, size accounting
	// and header rewrites must all work before the key becomes available.
	require.EqualValues(t, 42, MustAsImmutableInsertMessageV1(logical).Header().GetCollectionId())
	mlog.Info(t.Context(), "assembled", mlog.Object("record", logical))
	require.Contains(t, sink.String(), "collectionID")
	m := NewMutableMessageBeforeAppend(bytes.Clone(wire.Payload), maps.Clone(wire.Properties))
	typed := MustAsMutableInsertMessageV1(m)
	typed.OverwriteHeader(&InsertMessageHeader{CollectionId: 77})
	require.Equal(t, wire.Properties["_ch"], m.IntoMessageProto().Properties["_ch"])
	require.Equal(t, partialUpdateCASTestXOR(body), messageParts(m).bodyBytes)
	require.Equal(t, len(body)+len(messageParts(m).headerBytes)+4+propertiesImpl(wire.Properties).EstimateSize(), m.EstimateSize())

	RegisterCipher(partialUpdateCASTestCipher{})
	got, err := TryDecryptPayload(logical)
	require.NoError(t, err)
	require.Equal(t, body, got)
	require.Equal(t, body, m.Payload())
	require.Equal(t, "orders", typed.MustBody().GetCollectionName())
	header := bytes.Clone(messageParts(m).headerBytes)
	replacement := &InsertRequest{CollectionName: "replacement"}
	typed.OverwriteBody(replacement)
	updated := m.IntoMessageProto()
	reread := NewMutableMessageBeforeAppend(updated.Payload, updated.Properties)
	require.Equal(t, header, messageParts(reread).headerBytes)
	require.Equal(t, int64(proto.Size(replacement)), messageParts(reread).cipherHeader().PayloadBytes)
	require.True(t, proto.Equal(replacement, MustAsMutableInsertMessageV1(reread).MustBody()))
}

func TestFrameCorruption(t *testing.T) {
	for _, tc := range []struct {
		name, format string
		raw          []byte
		legacy       bool
	}{
		{"empty format", "", nil, false},
		{"unsupported", "2", make([]byte, 4), false},
		{"mixed", "1", make([]byte, 4), true},
		{"short", "1", []byte{1, 2, 3}, false},
		{"length overflow", "1", []byte{0xff, 0xff, 0xff, 0xff}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props := propertiesImpl{
				messageBodyFormat: tc.format, messageTimeTick: EncodeUint64(1),
				messageTypeKey: MessageTypeInsert.marshal(), messageVersion: "1",
			}
			if tc.legacy {
				props.Set(messageHeader, "")
			}
			m := NewMutableMessageBeforeAppend(tc.raw, props)
			require.ErrorIs(t, ValidateMessageFrame(m), ErrCorruptedFrame)
			_, err := AsMutableInsertMessageV1(m)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			im := m.IntoImmutableMessage(frameID(1))
			_, err = AsImmutableInsertMessageV1(im)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			_, err = TryDecryptPayload(im)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			_, err = DecodePayload(t.Context(), im)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			a := NewChunkAssembler()
			_, _, err = a.Push(im)
			require.ErrorIs(t, err, ErrCorruptedFrame)
			for i, part := range [][]byte{tc.raw, nil} {
				p := props.Clone()
				p.Set(messageChunkIndex, strconv.Itoa(i))
				p.Set(messageChunkTotal, "2")
				assembled, handled, err := a.Push(NewImmutableMesasge(frameID(i+1), part, p))
				require.True(t, handled)
				require.Nil(t, assembled)
				if i == 0 {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, ErrCorruptedFrame)
				}
			}
		})
	}
}

func TestFrameOwnershipAndLegacyWrites(t *testing.T) {
	require.Nil(t, CloneMutableMessage(nil))
	legacy := NewInsertMessageBuilderV1().WithVChannel("v1").
		WithHeader(&InsertMessageHeader{CollectionId: 1}).
		WithBody(&InsertRequest{CollectionName: "legacy"}).MustBuildMutable()
	typed := MustAsMutableInsertMessageV1(legacy)
	typed.OverwriteHeader(&InsertMessageHeader{CollectionId: 2})
	typed.OverwriteBody(&InsertRequest{CollectionName: "updated"})
	wire := legacy.IntoMessageProto()
	require.Contains(t, wire.Properties, "_h")
	require.NotContains(t, wire.Properties, "_bf")
	expected, err := proto.Marshal(&InsertRequest{CollectionName: "updated"})
	require.NoError(t, err)
	require.Equal(t, expected, wire.Payload)
	require.EqualValues(t, 2, MustAsMutableInsertMessageV1(legacy).Header().GetCollectionId())

	record := frameFixture(t, "insert_v1")
	m := NewMutableMessageBeforeAppend(record.Payload, record.Properties)
	typed = MustAsMutableInsertMessageV1(m)
	typed.OverwriteHeader(&InsertMessageHeader{CollectionId: 3})
	require.Equal(t, "orders", typed.MustBody().GetCollectionName())
	original := bytes.Clone(m.IntoMessageProto().Payload)
	clone := CloneMutableMessage(m)
	im := m.IntoImmutableMessage(frameID(1))
	typed.OverwriteHeader(&InsertMessageHeader{CollectionId: 4})
	require.Equal(t, original, clone.IntoMessageProto().Payload)
	require.Equal(t, original, im.IntoImmutableMessageProto().Payload)
	MustAsMutableInsertMessageV1(clone).OverwriteBody(&InsertRequest{CollectionName: "new"})
	require.EqualValues(t, 3, MustAsMutableInsertMessageV1(clone).Header().GetCollectionId())
	require.Equal(t, "new", MustAsMutableInsertMessageV1(clone).MustBody().GetCollectionName())
	require.Equal(t, original, im.IntoMessageProto().Payload)
	require.EqualValues(t, 4, MustAsMutableInsertMessageV1(m).Header().GetCollectionId())
	require.Equal(t, "1", m.IntoMessageProto().Properties["_bf"])
	require.NotContains(t, m.IntoMessageProto().Properties, "_h")

	replica, err := NewReplicateMessage("primary", im.IntoImmutableMessageProto())
	require.NoError(t, err)
	require.NotNil(t, replica.ReplicateHeader())
	require.NoError(t, replica.MarshalLogObject(mlog.NewTextEncoderByConfig(&mlog.Config{})))
	require.Panics(t, func() { im.IntoBroadcastMutableMessage() })
	require.Panics(t, func() { NewBroadcastMutableMessageBeforeAppend(record.Payload, record.Properties) })
	wrapped := struct{ MutableMessage }{replica}
	require.NoError(t, ValidateMessageFrame(wrapped))
	cleared := ClearReplicateHeader(wrapped)
	require.Nil(t, cleared.ReplicateHeader())
	require.Equal(t, original, cleared.IntoMessageProto().Payload)
}

func TestFrameDecodeErrors(t *testing.T) {
	wire := frameFixture(t, "encrypted")
	m := NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := DecodePayload(ctx, m)
	require.ErrorIs(t, err, context.Canceled)
	wire.Properties["_ch"] = "!"
	_, err = DecodePayload(t.Context(), m)
	require.Error(t, err)
	require.Panics(t, func() { _, _ = TryDecryptPayload(m) })
	require.EqualValues(t, 42, MustAsMutableInsertMessageV1(m).Header().GetCollectionId())

	// A valid frame boundary does not imply a valid protobuf header.
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info"})
	bad := NewMutableMessageBeforeAppend([]byte{0xff, 0, 0, 0, 1}, wire.Properties)
	require.NoError(t, ValidateMessageFrame(bad))
	_, err = AsMutableInsertMessageV1(bad)
	require.Error(t, err)
	mlog.Info(t.Context(), "bad header", mlog.Object("message", bad))
	require.Contains(t, logs.String(), "headerDecodeError")
	delete(wire.Properties, "_bf")
	missing := NewMutableMessageBeforeAppend(nil, wire.Properties)
	_, err = AsMutableInsertMessageV1(missing)
	require.ErrorContains(t, err, "lost specialized header")
	mlog.Info(t.Context(), "unknown", mlog.Object("message", NewMutableMessageBeforeAppend(nil, nil)))
	require.Contains(t, logs.String(), "not found")
}

func TestCipherFailurePreservesFrame(t *testing.T) {
	resetCipher(t)
	RegisterCipher(partialUpdateCASTestCipher{})
	wire := frameFixture(t, "encrypted")
	original := proto.Clone(wire)
	msg := NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)
	insert := MustAsMutableInsertMessageV1(msg)
	body := &InsertRequest{CollectionName: "replacement"}
	legacy := NewInsertMessageBuilderV1().WithVChannel("v").WithHeader(insert.Header()).
		WithBody(body).WithCipher(&CipherConfig{EzID: 5, CollectionID: 42})
	t.Run("get encryptor", func(t *testing.T) {
		defer mockey.Mock(partialUpdateCASTestCipher.GetEncryptor).Return(nil, nil, ErrKmsKeyInvalid).Build().UnPatch()
		require.Panics(t, func() { insert.OverwriteBody(body) })
		_, err := legacy.BuildMutable()
		require.ErrorIs(t, err, ErrKmsKeyInvalid)
	})
	t.Run("encrypt", func(t *testing.T) {
		defer mockey.Mock(partialUpdateCASTestCryptor.Encrypt).Return(nil, ErrKmsKeyInvalid).Build().UnPatch()
		require.Panics(t, func() { insert.OverwriteBody(body) })
		_, err := legacy.BuildMutable()
		require.ErrorIs(t, err, ErrKmsKeyInvalid)
	})
	t.Run("decrypt", func(t *testing.T) {
		defer mockey.Mock(partialUpdateCASTestCryptor.Decrypt).Return(nil, ErrKmsKeyInvalid).Build().UnPatch()
		require.Panics(t, func() { _, _ = TryDecryptPayload(msg) })
	})
	require.Panics(t, func() { insert.OverwriteBody(&InsertRequest{CollectionName: "\xff"}) })
	require.True(t, proto.Equal(original, msg.IntoMessageProto()))
	require.Equal(t, "orders", insert.MustBody().GetCollectionName())
}

func TestBuilderPreservesLegacyHeaderOnFailure(t *testing.T) {
	builder := NewInsertMessageBuilderV1().WithVChannel("v")
	require.Panics(t, func() { builder.MustBuildMutable() })
	builder.WithHeader(&InsertMessageHeader{})
	require.Panics(t, func() { builder.MustBuildMutable() })
	_, err := builder.WithBody(&InsertRequest{CollectionName: "\xff"}).BuildMutable()
	require.Error(t, err)
	require.True(t, builder.properties.Exist(messageHeader))
	require.False(t, builder.properties.Exist(messageBodyFormat))

	invalid := &MVCCBarrierMessageHeader{Vchannels: []string{"\xff"}}
	barrier := NewMVCCBarrierMessageBuilderV2().WithAllVChannel().WithBody(&MVCCBarrierMessageBody{})
	_, err = barrier.WithHeader(invalid).BuildMutable()
	require.Error(t, err)
	legacy := barrier.WithHeader(&MVCCBarrierMessageHeader{}).MustBuildMutable()
	require.Panics(t, func() { MustAsMutableMVCCBarrierMessageV2(legacy).OverwriteHeader(invalid) })
	wire := frameFixture(t, "mvcc_barrier")
	framed := NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)
	require.Panics(t, func() { MustAsMutableMVCCBarrierMessageV2(framed).OverwriteHeader(invalid) })
	require.Panics(t, func() { barrier.WithCipher(&CipherConfig{}).MustBuildMutable() })
}

func TestConcurrentImmutableFrame(t *testing.T) {
	wire := frameFixture(t, "insert_v1")
	m := NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)
	im := m.IntoImmutableMessage(frameID(1))
	want := bytes.Clone(wire.Payload)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 16 {
				typed := MustAsImmutableInsertMessageV1(im)
				body, err := typed.Body()
				if err != nil || typed.Header().GetCollectionId() != 42 || body.GetCollectionName() != "orders" ||
					!bytes.Equal(want, im.IntoImmutableMessageProto().Payload) || !bytes.Equal(want, im.IntoMessageProto().Payload) {
					t.Error("immutable frame changed")
					return
				}
				if err := im.MarshalLogObject(mlog.NewTextEncoderByConfig(&mlog.Config{})); err != nil {
					t.Error(err)
				}
			}
		})
	}
	MustAsMutableInsertMessageV1(m).OverwriteHeader(&InsertMessageHeader{CollectionId: 9})
	wg.Wait()
}

func TestLogFramedHeaders(t *testing.T) {
	sink := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info"})
	for typ := range messageTypeVersionSpecializedMap {
		msg := NewMutableMessageBeforeAppend(make([]byte, 4), map[string]string{
			messageTypeKey: typ.MessageType.marshal(), messageVersion: typ.Version.String(), messageBodyFormat: "1",
		})
		mlog.Info(t.Context(), "framed header", mlog.Object("message", msg))
	}
	require.Contains(t, sink.String(), "collectionID")
	require.NotContains(t, sink.String(), "headerDecodeError")
}

func TestMutableInsertVersionCompatibility(t *testing.T) {
	for _, version := range []Version{VersionOld, VersionV1, VersionV2} {
		t.Run(version.String(), func(t *testing.T) {
			legacy := NewInsertMessageBuilderV1().WithVChannel("v1").
				WithHeader(&InsertMessageHeader{CollectionId: 42}).WithBody(&InsertRequest{}).MustBuildMutable().IntoMessageProto()
			framed := frameFixture(t, "insert_v1")
			if version == VersionV2 {
				legacy = NewInsertMessageBuilderV2().WithVChannel("v1").
					WithHeader(&InsertMessageHeaderV2{CollectionId: 42}).WithBody(&InsertMessageBody{}).MustBuildMutable().IntoMessageProto()
				framed = frameFixture(t, "insert_v2")
			}
			for _, wire := range []*messagespb.Message{legacy, framed} {
				wire.Properties[messageVersion] = version.String()
				msg := NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)
				insert, err := AsMutableInsertMessageV1(msg)
				if version == VersionV2 {
					require.Error(t, err)
					require.Nil(t, insert)
					_, err = AsMutableInsertMessageV2(msg)
					require.NoError(t, err)
					continue
				}
				require.NoError(t, err)
				require.EqualValues(t, 42, insert.Header().GetCollectionId())
			}
		})
	}
}
