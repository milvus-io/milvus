package adaptor

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type adaptorTestAESBox struct{ key []byte }

func (b adaptorTestAESBox) Encrypt(plain []byte) ([]byte, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	return gcm.Seal(nonce, nonce, plain, nil), nil
}

func (b adaptorTestAESBox) Decrypt(ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	return gcm.Open(nil, ciphertext[:ns], ciphertext[ns:], nil)
}

func decryptFramedDeleteRecord(t *testing.T, box adaptorTestAESBox, rec message.ImmutableMessage, expectedEzID, expectedCollID int64) *msgpb.DeleteRequest {
	t.Helper()
	require.True(t, message.HasCipherHeader(rec))
	require.False(t, message.HasCipherExpected(rec))
	wire := rec.IntoImmutableMessageProto()
	rawCH, ok := wire.Properties["_ch"]
	require.True(t, ok)
	ch := &messagespb.CipherHeader{}
	require.NoError(t, message.DecodeProto(rawCH, ch))
	require.Equal(t, expectedEzID, ch.GetEzId())
	require.Equal(t, expectedCollID, ch.GetCollectionId())

	// Split framed wire: ciphertextBody || plaintextHeader || uint32(headerLen).
	raw := wire.Payload
	require.GreaterOrEqual(t, len(raw), 4)
	headerLen := int(binary.BigEndian.Uint32(raw[len(raw)-4:]))
	cipherBody := raw[:len(raw)-4-headerLen]
	plainBody, err := box.Decrypt(cipherBody)
	require.NoError(t, err)
	require.Equal(t, int64(len(plainBody)), ch.GetPayloadBytes())

	got := &msgpb.DeleteRequest{}
	require.NoError(t, proto.Unmarshal(plainBody, got))
	return got
}

func TestWALAdaptorEncryptsAtBoundaryAndLeavesWABPlaintext(t *testing.T) {
	box := adaptorTestAESBox{key: bytes.Repeat([]byte{0x33}, 32)}
	prepared := &message.PreparedCipher{
		EzID:         19,
		CollectionID: 300,
		Encryptor:    box,
		SafeKey:      []byte("sk"),
	}

	reqBody := &msgpb.DeleteRequest{
		CollectionID: 300,
		NumRows:      2,
		Timestamps:   []uint64{10, 20},
	}
	msg, err := message.NewDeleteMessageBuilderV1().
		WithVChannel("p1_300v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 300, Rows: 2}).
		WithBody(reqBody).
		WithCipherExpected(&message.CipherConfig{EzID: 19, CollectionID: 300}).
		BuildMutable()
	require.NoError(t, err)
	msg = msg.WithTimeTick(123).WithLastConfirmedUseMessageID()
	plainBytes := append([]byte(nil), msg.Payload()...)

	var persisted []message.ImmutableMessage
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, outbound message.MutableMessage) (message.MessageID, error) {
		require.True(t, message.HasCipherHeader(outbound), "WAL record must carry _ch")
		require.False(t, message.HasCipherExpected(outbound), "WAL record must not carry _ce")
		wire := outbound.IntoMessageProto()
		require.NotContains(t, string(wire.Payload), string(plainBytes), "WAL payload must be ciphertext")
		id := walimplstest.NewTestMessageID(int64(len(persisted) + 1))
		persisted = append(persisted, message.NewImmutableMesasge(id, wire.Payload, wire.Properties))
		return id, nil
	})})

	ctx := utility.WithPreparedCipher(t.Context(), prepared)
	msgID, err := w.appendWithOptionalChunking(ctx, msg)
	require.NoError(t, err)
	require.Len(t, persisted, 1)

	// WAB copy (created from original msg after append) is plaintext without _ch or _ce.
	wabMsg := msg.IntoImmutableMessage(msgID)
	require.False(t, message.HasCipherHeader(wabMsg))
	require.False(t, message.HasCipherExpected(wabMsg))
	wabBody, err := message.MustAsImmutableDeleteMessageV1(wabMsg).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(reqBody, wabBody))

	// Cold-read catchup record decrypts back to the exact original body (no global cipher mutation).
	coldBody := decryptFramedDeleteRecord(t, box, persisted[0], 19, 300)
	require.True(t, proto.Equal(reqBody, coldBody))
}

func TestWALAdaptorEncryptsAtBoundaryWithChunking(t *testing.T) {
	box := adaptorTestAESBox{key: bytes.Repeat([]byte{0x55}, 32)}
	prepared := &message.PreparedCipher{
		EzID:         21,
		CollectionID: 400,
		Encryptor:    box,
		SafeKey:      []byte("sk"),
	}

	const limit = paramtable.MinWALRecordBudget
	timestamps := make([]uint64, limit/2)
	for i := range timestamps {
		timestamps[i] = (uint64(1) << 60) + uint64(i)
	}
	reqBody := &msgpb.DeleteRequest{CollectionID: 400, NumRows: int64(len(timestamps)), Timestamps: timestamps}
	msg, err := message.NewDeleteMessageBuilderV1().
		WithVChannel("p1_400v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 400, Rows: uint64(len(timestamps))}).
		WithBody(reqBody).
		WithCipherExpected(&message.CipherConfig{EzID: 21, CollectionID: 400}).
		BuildMutable()
	require.NoError(t, err)
	msg = msg.WithTimeTick(456).WithLastConfirmedUseMessageID()

	var physical []message.ImmutableMessage
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, chunk message.MutableMessage) (message.MessageID, error) {
		require.True(t, message.HasCipherHeader(chunk))
		require.False(t, message.HasCipherExpected(chunk))
		require.True(t, message.IsChunkedPayload(chunk))
		wire := chunk.IntoMessageProto()
		require.LessOrEqual(t, len(wire.Payload), limit)
		id := walimplstest.NewTestMessageID(int64(len(physical) + 1))
		physical = append(physical, message.NewImmutableMesasge(id, wire.Payload, wire.Properties))
		return id, nil
	})})
	params := paramtable.Get()
	require.NoError(t, params.Save(params.PulsarCfg.MaxMessageSize.Key, "262144"))
	require.NoError(t, params.Save(params.PulsarCfg.MessageReserveSize.Key, strconv.Itoa(262144-limit)))
	t.Cleanup(func() {
		params.Reset(params.PulsarCfg.MaxMessageSize.Key)
		params.Reset(params.PulsarCfg.MessageReserveSize.Key)
	})

	_, err = w.appendWithOptionalChunking(utility.WithPreparedCipher(t.Context(), prepared), msg)
	require.NoError(t, err)
	require.Greater(t, len(physical), 1)

	// Reassemble chunks and verify the decrypted body matches the original request.
	var asm message.ChunkAssembler
	var assembled message.ImmutableMessage
	for _, chunk := range physical {
		out, handled, pushErr := asm.Push(chunk)
		require.NoError(t, pushErr)
		require.True(t, handled)
		if out != nil {
			assembled = out
		}
	}
	require.NotNil(t, assembled)
	require.EqualValues(t, 400, message.MustAsImmutableDeleteMessageV1(assembled).Header().GetCollectionId())
	got := decryptFramedDeleteRecord(t, box, assembled, 21, 400)
	require.True(t, proto.Equal(reqBody, got))
}

func TestWALAdaptorRefusesUnencryptedCipherExpectedMessage(t *testing.T) {
	msg, err := message.NewDeleteMessageBuilderV1().
		WithVChannel("p1_500v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: 500, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{CollectionID: 500, NumRows: 1}).
		WithCipherExpected(&message.CipherConfig{EzID: 25, CollectionID: 500}).
		BuildMutable()
	require.NoError(t, err)
	msg = msg.WithTimeTick(789).WithLastConfirmedUseMessageID()

	called := false
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, _ message.MutableMessage) (message.MessageID, error) {
		called = true
		return walimplstest.NewTestMessageID(1), nil
	})})

	// No PreparedCipher in ctx: both appendWithOptionalChunking and appendOne must refuse.
	_, err = w.appendWithOptionalChunking(t.Context(), msg)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.False(t, called)

	_, err = w.appendOne(t.Context(), msg)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.False(t, called)
}
