package adaptor

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	uberatomic "go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/adaptor/rate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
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
	mu               sync.RWMutex
	getEncryptorErr  error
	getEncryptorCnt  atomic.Int64
	getDecryptorCnt  atomic.Int64
	lastEzID         atomic.Int64
	lastCollectionID atomic.Int64
}

func (c *adaptorTestCipher) setEncryptorErr(err error) {
	c.mu.Lock()
	c.getEncryptorErr = err
	c.mu.Unlock()
}

func (c *adaptorTestCipher) Init(map[string]string) error { return nil }

func (c *adaptorTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.getEncryptorCnt.Add(1)
	c.lastEzID.Store(ezID)
	c.lastCollectionID.Store(collectionID)
	c.mu.RLock()
	err := c.getEncryptorErr
	c.mu.RUnlock()
	if err != nil {
		return nil, nil, err
	}
	return c.box, []byte("sk"), nil
}

func (c *adaptorTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	c.getDecryptorCnt.Add(1)
	return c.box, nil
}

func (c *adaptorTestCipher) GetUnsafeKey(int64, int64) []byte { return c.box.key }

func decryptFramedDeleteRecord(t *testing.T, box adaptorTestAESBox, rec message.ImmutableMessage, expectedEzID, expectedCollectionID int64) *msgpb.DeleteRequest {
	t.Helper()
	require.True(t, message.HasCipherHeader(rec))
	require.False(t, message.HasCipherExpected(rec))
	wire := rec.IntoImmutableMessageProto()
	rawCH, ok := wire.Properties["_ch"]
	require.True(t, ok)
	ch := &messagespb.CipherHeader{}
	require.NoError(t, message.DecodeProto(rawCH, ch))
	require.Equal(t, expectedEzID, ch.GetEzId())
	require.Equal(t, expectedCollectionID, ch.GetCollectionId())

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
	ctx := utility.WithExtraAppendResult(utility.WithWALCipherTarget(t.Context(), 19, 300), extra)
	msgID, err := w.appendWithOptionalChunking(ctx, msg)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load())
	require.EqualValues(t, 19, tc.lastEzID.Load())
	require.EqualValues(t, 300, tc.lastCollectionID.Load())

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
	coldBody := decryptFramedDeleteRecord(t, box, persisted[0], 19, 300)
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

	_, err = w.appendWithOptionalChunking(utility.WithWALCipherTarget(t.Context(), 21, 400), msg)
	require.NoError(t, err)
	require.Greater(t, len(physical), 1)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load(), "logical message must encrypt once before chunking")
	require.EqualValues(t, 21, tc.lastEzID.Load())
	require.EqualValues(t, 400, tc.lastCollectionID.Load())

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

	t.Run("refuses unencrypted _ce when cipher target missing from ctx", func(t *testing.T) {
		_, err := w.appendWithOptionalChunking(t.Context(), msg)
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, called)

		_, err = w.appendOne(t.Context(), msg)
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, called)
	})

	t.Run("ErrKmsKeyInvalid fails unrecoverable without persisting or leaking retriable merr", func(t *testing.T) {
		tc := &adaptorTestCipher{getEncryptorErr: errors.Join(merr.ErrServiceUnavailable, errors.Wrap(message.ErrKmsKeyInvalid, "revoked"))}
		useAdaptorTestCipher(t, tc)
		_, err := w.appendWithOptionalChunking(utility.WithWALCipherTarget(t.Context(), 25, 500), msg)
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.True(t, message.IsKmsKeyInvalidError(err))
		require.False(t, merr.IsRetryableErr(err), "must not leak retriable merr")
		require.False(t, merr.Status(err).GetRetriable(), "merr.Status must report Retriable=false")
		require.EqualValues(t, 25, tc.lastEzID.Load())
		require.EqualValues(t, 500, tc.lastCollectionID.Load())
		require.False(t, called)
	})

	t.Run("transient KMS error fails fast unrecoverable without persisting or leaking retriable merr", func(t *testing.T) {
		useAdaptorTestCipher(t, &adaptorTestCipher{getEncryptorErr: merr.ErrServiceUnavailable})
		_, err := w.appendWithOptionalChunking(utility.WithWALCipherTarget(t.Context(), 25, 500), msg)
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err), "must not leak retriable merr.ErrServiceUnavailable")
		require.False(t, merr.Status(err).GetRetriable(), "merr.Status must report Retriable=false")
		require.Contains(t, err.Error(), merr.ErrServiceUnavailable.Error())
		require.False(t, called)
	})

	t.Run("other GetEncryptor error fails closed unrecoverable without persisting", func(t *testing.T) {
		useAdaptorTestCipher(t, &adaptorTestCipher{getEncryptorErr: merr.WrapErrServiceInternalMsg("cipher not registered")})
		_, err := w.appendWithOptionalChunking(utility.WithWALCipherTarget(t.Context(), 25, 500), msg)
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.False(t, called)
	})
}

type cipherTargetTestInterceptor struct {
	attachTarget func(msg message.MutableMessage) (int64, int64, bool)
}

func (i *cipherTargetTestInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if i.attachTarget != nil {
		if ezID, collID, ok := i.attachTarget(msg); ok {
			ctx = utility.WithWALCipherTarget(ctx, ezID, collID)
		}
	}
	return appendOp(ctx, msg)
}

func (i *cipherTargetTestInterceptor) Close() {}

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
		tc := &adaptorTestCipher{getEncryptorErr: merr.ErrServiceUnavailable}
		useAdaptorTestCipher(t, tc)

		var physCalls atomic.Int64
		w := newFenceTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			id := physCalls.Add(1)
			return finishFenceTestAppend(ctx, id), nil
		}), &cipherTargetTestInterceptor{
			attachTarget: func(msg message.MutableMessage) (int64, int64, bool) {
				ezID, has, _ := message.CipherExpectedEzID(msg)
				if !has {
					return 0, 0, false
				}
				return ezID, message.MustAsMutableDeleteMessageV1(msg).Header().GetCollectionId(), true
			},
		})

		// Collection A fails KMS encryption at the WAL boundary.
		msgCollA := newDeleteMsg("p1_601v0", 601, &message.CipherConfig{EzID: 61, CollectionID: 601})
		_, err := w.Append(t.Context(), msgCollA)
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.False(t, merr.Status(err).GetRetriable())
		require.EqualValues(t, 61, tc.lastEzID.Load())
		require.EqualValues(t, 601, tc.lastCollectionID.Load())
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
		// Interceptor intentionally does NOT attach WALCipherTarget so the _ce backstop fires.
		w := newFenceTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			id := physCalls.Add(1)
			return finishFenceTestAppend(ctx, id), nil
		}))

		msgCollA := newDeleteMsg("p1_603v0", 603, &message.CipherConfig{EzID: 63, CollectionID: 603})
		_, err := w.Append(t.Context(), msgCollA)
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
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

type ensureTimeTickTestInterceptor struct {
	nextTT atomic.Uint64
}

func (i *ensureTimeTickTestInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if !msg.Properties().Exist("_tt") {
		msg = msg.WithTimeTick(i.nextTT.Add(1)).WithLastConfirmedUseMessageID()
	}
	return appendOp(ctx, msg)
}

func (i *ensureTimeTickTestInterceptor) Close() {}

func TestWALAdaptorAndShardInterceptorCipherFailureRollsBackStatsAndRecovers(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	item := &params.FunctionCfg.EnableWriteBeforeMaterialization
	oldMat := item.SwapTempValue("false")
	defer item.SwapTempValue(oldMat)

	// Set a very low growingBytesHWM and blockingL0EntryNum so any un-rolled-back
	// phantom stats or delete pressure would immediately trigger seals.
	require.NoError(t, params.Save(params.StreamingCfg.FlushMemoryThreshold.Key, "0.99"))
	defer params.Reset(params.StreamingCfg.FlushMemoryThreshold.Key)
	require.NoError(t, params.Save(params.DataCoordCfg.BlockingL0EntryNum.Key, "3"))
	defer params.Reset(params.DataCoordCfg.BlockingL0EntryNum.Key)
	require.NoError(t, params.Save(params.DataCoordCfg.BlockingL0SizeInMB.Key, "-1"))
	defer params.Reset(params.DataCoordCfg.BlockingL0SizeInMB.Key)

	resource.InitForTest(t)

	const (
		collID   = int64(801)
		partID   = int64(802)
		segID    = int64(803)
		ezID     = int64(88)
		vchannel = "test_p1_801v0"
		maxRows  = uint64(5)
		maxBinSz = uint64(256)
	)

	box := adaptorTestAESBox{key: bytes.Repeat([]byte{0x77}, 32)}
	tc := &adaptorTestCipher{
		box:             box,
		getEncryptorErr: errors.Wrap(message.ErrKmsKeyInvalid, "revoked"),
	}
	useAdaptorTestCipher(t, tc)

	var physCalls atomic.Int64
	var persisted []message.ImmutableMessage
	var persistMu sync.Mutex
	walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, outbound message.MutableMessage) (message.MessageID, error) {
		id := physCalls.Add(1)
		msgID := finishFenceTestAppend(ctx, id)
		wire := outbound.IntoMessageProto()
		persistMu.Lock()
		persisted = append(persisted, message.NewImmutableMesasge(msgID, wire.Payload, wire.Properties))
		persistMu.Unlock()
		return msgID, nil
	})
	channel := walImpls.Channel()
	txnManager := txn.NewTxnManager(channel, nil)
	walFuture := syncutil.NewFuture[wal.WAL]()

	schema := &schemapb.CollectionSchema{
		Name: "cmek_rollback_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: strconv.FormatInt(ezID, 10)},
		},
	}

	shardMgr := shards.RecoverShardManager(&shards.ShardManagerRecoverParam{
		ChannelInfo: channel,
		WAL:         walFuture,
		InitialRecoverSnapshot: &recovery.RecoverySnapshot{
			WritePathRecovery: &moduleapi.WritePathRecoveryModuleSnapshot{
				VChannels: map[string]moduleapi.VChannelWritePathRecoveryState{
					vchannel: {
						VChannel:     vchannel,
						CollectionID: collID,
						PartitionIDs: []int64{partID},
						Schema:       schema,
					},
				},
				GrowingSegments: map[int64]moduleapi.SegmentWritePathRecoveryState{
					segID: {
						VChannel:     vchannel,
						CollectionID: collID,
						PartitionID:  partID,
						SegmentID:    segID,
						Stat: &streamingpb.SegmentAssignmentStat{
							MaxRows:               maxRows,
							MaxBinarySize:         maxBinSz,
							ModifiedRows:          0,
							ModifiedBinarySize:    0,
							CreateSegmentTimeTick: 10,
							Level:                 datapb.SegmentLevel_L1,
						},
					},
				},
			},
			Checkpoint: &recovery.WALCheckpoint{TimeTick: 20},
		},
		TxnManager: txnManager,
	})

	param := &interceptors.InterceptorBuildParam{
		ChannelInfo:  channel,
		TxnManager:   txnManager,
		ShardManager: shardMgr,
	}
	ttInterceptor := &ensureTimeTickTestInterceptor{}
	ttInterceptor.nextTT.Store(1000)
	shardInterceptor := shard.NewInterceptorBuilder().Build(param)
	chained := interceptors.NewChainedInterceptor(ttInterceptor, shardInterceptor)

	availableCtx, availableCancel := context.WithCancel(context.Background())
	rateLimitComponent := rate.NewWALRateLimitComponent(channel)
	roWAL := &roWALAdaptorImpl{
		WALRateLimitComponent: rateLimitComponent,
		lifetime:              typeutil.NewLifetime(),
		availableCtx:          availableCtx,
		availableCancel:       availableCancel,
		roWALImpls:            walImpls,
	}
	roWAL.SetLogger(mlog.With())

	writeMetrics := metricsutil.NewWriteMetrics(channel, walImpls.WALName())
	writeMetrics.SetLogger(roWAL.Logger())
	w := &walAdaptorImpl{
		roWALAdaptorImpl: roWAL,
		rwWALImpls:       walImpls,
		interceptorBuildResult: interceptorBuildResult{
			Interceptor:       chained,
			GracefulCloseFunc: func() {},
		},
		writeMetrics:      writeMetrics,
		isFenced:          uberatomic.NewBool(false),
		appendRateCounter: utility.NewAverageRateCounter(10 * time.Second),
	}
	walFuture.Set(w)
	t.Cleanup(func() {
		roWAL.lifetime.SetState(typeutil.LifetimeStateStopped)
		availableCancel()
		roWAL.lifetime.Wait()
		shardMgr.Close()
		chained.Close()
		writeMetrics.Close()
		rateLimitComponent.Close()
		require.NoError(t, txnManager.GracefulClose(context.Background()))
	})

	statsMgr := resource.Resource().SegmentStatsManager()

	newInsertV2 := func(tt uint64, rows int) message.MutableMessage {
		pks := make([]int64, rows)
		rowIDs := make([]int64, rows)
		for i := range rows {
			pks[i] = int64(tt)*100 + int64(i)
			rowIDs[i] = pks[i]
		}
		m, err := message.NewInsertMessageBuilderV2().
			WithVChannel(vchannel).
			WithHeader(&message.InsertMessageHeaderV2{
				CollectionId: collID,
				Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(rows)}},
			}).
			WithBody(&message.InsertMessageBody{
				Rows: &messagespb.InsertRows{
					PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}},
					RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				},
			}).
			WithCipherExpected(&message.CipherConfig{EzID: ezID, CollectionID: collID}).
			BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(tt).WithLastConfirmedUseMessageID()
	}

	newInsertV1 := func(tt uint64, rows int) message.MutableMessage {
		m, err := message.NewInsertMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&message.InsertMessageHeader{
				CollectionId: collID,
				Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(rows), BinarySize: uint64(rows * 16)}},
			}).
			WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: uint64(rows)}).
			WithCipherExpected(&message.CipherConfig{EzID: ezID, CollectionID: collID}).
			BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(tt).WithLastConfirmedUseMessageID()
	}

	newUpsertV2WithDelete := func(tt uint64, rows int) message.MutableMessage {
		pks := make([]int64, rows)
		rowIDs := make([]int64, rows)
		for i := range rows {
			pks[i] = int64(tt)*100 + int64(i)
			rowIDs[i] = pks[i]
		}
		pkIDs := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}}}
		m, err := message.NewUpsertMessageBuilderV2().
			WithVChannel(vchannel).
			WithHeader(&message.UpsertMessageHeader{
				CollectionId: collID,
				Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: partID, Rows: uint64(rows)}},
				DeleteRows:   uint64(rows),
			}).
			WithBody(&message.UpsertMessageBody{
				Rows: &messagespb.InsertRows{
					PrimaryKeys:    pkIDs,
					RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: rowIDs}},
				},
				DeleteEffects: []*messagespb.UpsertDeleteEffect{
					{
						KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: pkIDs},
						Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
					},
				},
			}).
			WithCipherExpected(&message.CipherConfig{EzID: ezID, CollectionID: collID}).
			BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(tt).WithLastConfirmedUseMessageID()
	}

	newDeleteV1 := func(tt uint64, rows uint64) message.MutableMessage {
		m, err := message.NewDeleteMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: rows}).
			WithBody(&msgpb.DeleteRequest{CollectionID: collID, NumRows: int64(rows)}).
			WithCipherExpected(&message.CipherConfig{EzID: ezID, CollectionID: collID}).
			BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(tt).WithLastConfirmedUseMessageID()
	}

	// Repeatedly send Insert V1, Insert V2 (each exceeding maxRows=5 and maxBinSz=256),
	// Upsert (with delete effects), and Delete while KMS encryption fails.
	for i := range 5 {
		tt := uint64(100 + i*10)
		_, err := w.Append(t.Context(), newInsertV1(tt, 20))
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.True(t, message.IsKmsKeyInvalidError(err))
		require.EqualValues(t, ezID, tc.lastEzID.Load())
		require.EqualValues(t, collID, tc.lastCollectionID.Load())

		_, err = w.Append(t.Context(), newInsertV2(tt+1, 20))
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.True(t, message.IsKmsKeyInvalidError(err))
		require.EqualValues(t, ezID, tc.lastEzID.Load())
		require.EqualValues(t, collID, tc.lastCollectionID.Load())

		_, err = w.Append(t.Context(), newUpsertV2WithDelete(tt+2, 20))
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		_, err = w.Append(t.Context(), newDeleteV1(tt+3, 20))
		require.Error(t, err)
		require.True(t, utility.IsPrePersistenceError(err))
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	}

	require.Zero(t, physCalls.Load(), "no physical WAL writes should occur while encryption fails")
	require.NoError(t, w.availableCtx.Err(), "WAL must stay available")
	require.False(t, w.isFenced.Load(), "WAL must not be fenced")

	// Segment must remain registered (not sealed/flushed) with exact zero stats.
	require.NoError(t, shardMgr.CheckIfSegmentCanBeCreated(shards.PartitionUniqueKey{CollectionID: collID, PartitionID: partID}, segID+1))
	segStat := statsMgr.GetStatsOfSegment(segID)
	require.NotNil(t, segStat)
	require.Zero(t, segStat.Modified.Rows)
	require.Zero(t, segStat.Modified.BinarySize)
	require.Zero(t, segStat.RuntimeFlushSize)
	require.False(t, segStat.ReachLimit)
	require.False(t, segStat.ShouldBeSealed())

	// Recover KMS encryption: subsequent Insert V1, Insert V2, Delete, and Upsert succeed,
	// write real CollectionId into _ch, and charge stats normally.
	tc.setEncryptorErr(nil)

	res, err := w.Append(t.Context(), newInsertV1(199, 1))
	require.NoError(t, err)
	require.NotNil(t, res)

	res, err = w.Append(t.Context(), newInsertV2(200, 1))
	require.NoError(t, err)
	require.NotNil(t, res)

	segStat = statsMgr.GetStatsOfSegment(segID)
	require.NotNil(t, segStat)
	require.EqualValues(t, 2, segStat.Modified.Rows)
	require.Greater(t, segStat.Modified.BinarySize, uint64(0))
	require.Equal(t, segStat.Modified.BinarySize, segStat.RuntimeFlushSize)

	res, err = w.Append(t.Context(), newDeleteV1(201, 2))
	require.NoError(t, err)
	require.NotNil(t, res)

	res, err = w.Append(t.Context(), newUpsertV2WithDelete(202, 1))
	require.NoError(t, err)
	require.NotNil(t, res)

	segStat = statsMgr.GetStatsOfSegment(segID)
	require.NotNil(t, segStat)
	require.EqualValues(t, 3, segStat.Modified.Rows)

	persistMu.Lock()
	require.Len(t, persisted, 4)
	for _, rec := range persisted {
		require.True(t, message.HasCipherHeader(rec))
		require.False(t, message.HasCipherExpected(rec))
		ch := &messagespb.CipherHeader{}
		require.NoError(t, message.DecodeProto(rec.IntoImmutableMessageProto().Properties["_ch"], ch))
		require.Equal(t, ezID, ch.GetEzId())
		require.Equal(t, collID, ch.GetCollectionId())
	}
	persistMu.Unlock()

	// Once recovered, a real write exceeding segment capacity triggers normal sealing.
	res, err = w.Append(t.Context(), newInsertV2(203, 10))
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Eventually(t, func() bool {
		err := shardMgr.CheckIfSegmentCanBeFlushed(shards.PartitionUniqueKey{CollectionID: collID, PartitionID: partID}, segID)
		return err == nil || errors.Is(err, shards.ErrSegmentNotFound)
	}, 2*time.Second, 10*time.Millisecond, "recovered capacity-crossing write must trigger normal seal")
}
