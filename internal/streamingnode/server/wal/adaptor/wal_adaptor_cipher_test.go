package adaptor

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// adaptorTestCipherDelegate keeps the once-registered process cipher stable
// while allowing each subtest to swap its delegate cleanly.
var adaptorTestCipherDelegate = &struct{ hook.Cipher }{}

func useAdaptorTestCipher(t *testing.T, c hook.Cipher) {
	t.Helper()
	adaptorTestCipherDelegate.Cipher = c
	message.RegisterCipher(adaptorTestCipherDelegate)
	t.Cleanup(func() { adaptorTestCipherDelegate.Cipher = nil })
}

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

type adaptorTestCipher struct {
	box              adaptorTestAESBox
	getEncryptorErr  error
	getEncryptorCnt  atomic.Int64
	getDecryptorCnt  atomic.Int64
	lastEzID         atomic.Int64
	lastCollectionID atomic.Int64
}

func (c *adaptorTestCipher) Init(map[string]string) error { return nil }

func (c *adaptorTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.getEncryptorCnt.Add(1)
	c.lastEzID.Store(ezID)
	c.lastCollectionID.Store(collectionID)
	if c.getEncryptorErr != nil {
		return nil, nil, c.getEncryptorErr
	}
	return c.box, []byte("sk"), nil
}

func (c *adaptorTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	c.getDecryptorCnt.Add(1)
	return c.box, nil
}

func (c *adaptorTestCipher) GetUnsafeKey(int64, int64) []byte { return c.box.key }

func decryptFramedDeleteRecord(t *testing.T, box adaptorTestAESBox, rec message.ImmutableMessage, expectedEzID int64) *msgpb.DeleteRequest {
	t.Helper()
	require.True(t, message.HasCipherHeader(rec))
	require.False(t, message.HasCipherExpected(rec))
	wire := rec.IntoImmutableMessageProto()
	rawCH, ok := wire.Properties["_ch"]
	require.True(t, ok)
	ch := &messagespb.CipherHeader{}
	require.NoError(t, message.DecodeProto(rawCH, ch))
	require.Equal(t, expectedEzID, ch.GetEzId())
	require.Zero(t, ch.GetCollectionId(), "collectionID is unused by cipher plugins")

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

func TestWALAdaptorEncryptsAtBoundaryAndSeedsWABPlaintextCache(t *testing.T) {
	box := adaptorTestAESBox{key: bytes.Repeat([]byte{0x33}, 32)}
	tc := &adaptorTestCipher{box: box}
	useAdaptorTestCipher(t, tc)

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

	extra := &utility.ExtraAppendResult{}
	ctx := utility.WithExtraAppendResult(utility.WithWALCipherEzID(t.Context(), 19), extra)
	msgID, err := w.appendWithOptionalChunking(ctx, msg)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load())
	require.EqualValues(t, 19, tc.lastEzID.Load())
	require.EqualValues(t, 0, tc.lastCollectionID.Load())

	// WAB copy is built from the encrypted outbound message recorded in ExtraAppendResult,
	// with plaintext seeded into globalBodyCache so local hot reads skip decryption while
	// wire export (replica spill / DumpMessages) stays encrypted with _ch.
	outbound := utility.TakeAppendResultMessage(ctx)
	require.NotNil(t, outbound)
	plaintext := utility.TakeAppendResultPlaintextPayload(ctx)
	require.Equal(t, plainBytes, plaintext)

	wabMsg := outbound.IntoImmutableMessage(msgID)
	message.CacheDecryptedPayload(wabMsg, plaintext)
	require.True(t, message.HasCipherHeader(wabMsg))
	require.False(t, message.HasCipherExpected(wabMsg))

	wabBody, err := message.MustAsImmutableDeleteMessageV1(wabMsg).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(reqBody, wabBody))
	require.Zero(t, tc.getDecryptorCnt.Load(), "seeded WAB hot read must not call GetDecryptor")

	// Wire export from WAB stays encrypted even after Body() decoded the plaintext.
	wabWire := wabMsg.IntoImmutableMessageProto()
	require.Contains(t, wabWire.Properties, "_ch")
	require.NotContains(t, wabWire.Properties, "_ce")
	require.NotContains(t, string(wabWire.Payload), string(plainBytes), "WAB wire bytes must stay encrypted for spill/dump")

	// Cold-read catchup record decrypts back to the exact original body.
	coldBody := decryptFramedDeleteRecord(t, box, persisted[0], 19)
	require.True(t, proto.Equal(reqBody, coldBody))
}

func TestWALAdaptorEncryptsAtBoundaryWithChunking(t *testing.T) {
	box := adaptorTestAESBox{key: bytes.Repeat([]byte{0x55}, 32)}
	tc := &adaptorTestCipher{box: box}
	useAdaptorTestCipher(t, tc)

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

	_, err = w.appendWithOptionalChunking(utility.WithWALCipherEzID(t.Context(), 21), msg)
	require.NoError(t, err)
	require.Greater(t, len(physical), 1)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load(), "logical message must encrypt once before chunking")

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
	got := decryptFramedDeleteRecord(t, box, assembled, 21)
	require.True(t, proto.Equal(reqBody, got))
}

func TestWALAdaptorCipherErrorClassificationAndBackstop(t *testing.T) {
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

	t.Run("refuses unencrypted _ce when ezID missing from ctx", func(t *testing.T) {
		_, err := w.appendWithOptionalChunking(t.Context(), msg)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, called)

		_, err = w.appendOne(t.Context(), msg)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, called)
	})

	t.Run("ErrKmsKeyInvalid fails unrecoverable without persisting or leaking retriable merr", func(t *testing.T) {
		useAdaptorTestCipher(t, &adaptorTestCipher{getEncryptorErr: errors.Join(merr.ErrServiceUnavailable, errors.Wrap(message.ErrKmsKeyInvalid, "revoked"))})
		_, err := w.appendWithOptionalChunking(utility.WithWALCipherEzID(t.Context(), 25), msg)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.True(t, message.IsKmsKeyInvalidError(err))
		require.False(t, merr.IsRetryableErr(err), "must not leak retriable merr")
		require.False(t, merr.Status(err).GetRetriable(), "merr.Status must report Retriable=false")
		require.False(t, called)
	})

	t.Run("transient KMS error fails fast unrecoverable without persisting or leaking retriable merr", func(t *testing.T) {
		useAdaptorTestCipher(t, &adaptorTestCipher{getEncryptorErr: merr.ErrServiceUnavailable})
		_, err := w.appendWithOptionalChunking(utility.WithWALCipherEzID(t.Context(), 25), msg)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err), "must not leak retriable merr.ErrServiceUnavailable")
		require.False(t, merr.Status(err).GetRetriable(), "merr.Status must report Retriable=false")
		require.Contains(t, err.Error(), merr.ErrServiceUnavailable.Error())
		require.False(t, called)
	})

	t.Run("other GetEncryptor error fails closed unrecoverable without persisting", func(t *testing.T) {
		useAdaptorTestCipher(t, &adaptorTestCipher{getEncryptorErr: merr.WrapErrServiceInternalMsg("cipher not registered")})
		_, err := w.appendWithOptionalChunking(utility.WithWALCipherEzID(t.Context(), 25), msg)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.False(t, called)
	})
}

type ezIDTestInterceptor struct {
	attachEzID func(msg message.MutableMessage) (int64, bool)
}

func (i *ezIDTestInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if i.attachEzID != nil {
		if ezID, ok := i.attachEzID(msg); ok {
			ctx = utility.WithWALCipherEzID(ctx, ezID)
		}
	}
	return appendOp(ctx, msg)
}

func (i *ezIDTestInterceptor) Close() {}

func TestWALAdaptorAppendCipherErrorsDoNotMarkWALUnavailable(t *testing.T) {
	newDeleteMsg := func(vch string, collID int64, ezCfg *message.CipherConfig) message.MutableMessage {
		b := message.NewDeleteMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: collID, NumRows: 1})
		if ezCfg != nil {
			b.WithCipherExpected(ezCfg)
		}
		m, err := b.BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(100).WithLastConfirmedUseMessageID()
	}

	t.Run("GetEncryptor failure on one collection keeps WAL available for other collections", func(t *testing.T) {
		useAdaptorTestCipher(t, &adaptorTestCipher{getEncryptorErr: merr.ErrServiceUnavailable})

		var physCalls atomic.Int64
		w := newFenceTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			id := physCalls.Add(1)
			return finishFenceTestAppend(ctx, id), nil
		}), &ezIDTestInterceptor{
			attachEzID: func(msg message.MutableMessage) (int64, bool) {
				ezID, has, _ := message.CipherExpectedEzID(msg)
				return ezID, has
			},
		})

		// Collection A fails KMS encryption at the WAL boundary.
		msgCollA := newDeleteMsg("p1_601v0", 601, &message.CipherConfig{EzID: 61, CollectionID: 601})
		_, err := w.Append(t.Context(), msgCollA)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.False(t, merr.Status(err).GetRetriable())
		require.Zero(t, physCalls.Load(), "physical WAL must not be called when encryption fails")
		require.NoError(t, w.availableCtx.Err(), "per-collection KMS error must never mark WAL unavailable")
		require.False(t, w.isFenced.Load(), "per-collection KMS error must never fence WAL")

		// Collection B (unencrypted) succeeds immediately on the same WAL adaptor.
		msgCollB := newDeleteMsg("p1_602v0", 602, nil)
		res, err := w.Append(t.Context(), msgCollB)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.EqualValues(t, 1, physCalls.Load())
	})

	t.Run("_ce backstop failure on one collection keeps WAL available for other collections", func(t *testing.T) {
		var physCalls atomic.Int64
		// Interceptor intentionally does NOT attach WALCipherEzID so the _ce backstop fires.
		w := newFenceTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			id := physCalls.Add(1)
			return finishFenceTestAppend(ctx, id), nil
		}))

		msgCollA := newDeleteMsg("p1_603v0", 603, &message.CipherConfig{EzID: 63, CollectionID: 603})
		_, err := w.Append(t.Context(), msgCollA)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.Zero(t, physCalls.Load(), "physical WAL must not be called when _ce backstop rejects")
		require.NoError(t, w.availableCtx.Err(), "_ce backstop error must never mark WAL unavailable")
		require.False(t, w.isFenced.Load())

		// Another collection succeeds on the same WAL adaptor.
		msgCollB := newDeleteMsg("p1_604v0", 604, nil)
		res, err := w.Append(t.Context(), msgCollB)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.EqualValues(t, 1, physCalls.Load())
	})
}
