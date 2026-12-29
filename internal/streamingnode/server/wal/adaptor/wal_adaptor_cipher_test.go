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
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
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

// newRawCipherTestWAL builds a walAdaptorImpl with ONLY the supplied
// interceptors (without plaintextCipherDecisionTestInterceptor), so tests can
// exercise R3 missing-decision enforcement directly through w.Append.
func newRawCipherTestWAL(
	t *testing.T,
	walImpls walimpls.WALImpls,
	chain ...interceptors.Interceptor,
) *walAdaptorImpl {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)

	channel := walImpls.Channel()
	chained := interceptors.NewChainedInterceptor(chain...)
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
	t.Cleanup(func() {
		availableCancel()
		chained.Close()
		writeMetrics.Close()
		rateLimitComponent.Close()
	})
	return w
}

func decryptFramedDeleteRecord(t *testing.T, box adaptorTestAESBox, rec message.ImmutableMessage, expectedEzID, expectedCollectionID int64) *msgpb.DeleteRequest {
	t.Helper()
	require.True(t, message.HasCipherHeader(rec))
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

func TestWALAdaptorWritesEncryptedFrameAndKeepsPlaintextInWAB(t *testing.T) {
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
		BuildMutable()
	require.NoError(t, err)
	msg = msg.WithTimeTick(123).WithLastConfirmedUseMessageID()
	plainBytes := append([]byte(nil), msg.Payload()...)

	pre, err := message.EncryptBodyForWAL(msg, 19, 300)
	require.NoError(t, err)

	var persisted []message.ImmutableMessage
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, outbound message.MutableMessage) (message.MessageID, error) {
		require.True(t, message.HasCipherHeader(outbound), "WAL record must carry _ch")
		wire := outbound.IntoMessageProto()
		require.NotContains(t, string(wire.Payload), string(plainBytes), "WAL payload must be ciphertext")
		id := walimplstest.NewTestMessageID(int64(len(persisted) + 1))
		persisted = append(persisted, message.NewImmutableMesasge(id, wire.Payload, wire.Properties))
		return id, nil
	})})

	extra := &utility.ExtraAppendResult{}
	ctx := utility.WithExtraAppendResult(utility.WithWALCipherEncrypted(t.Context(), pre), extra)
	msgID, err := w.appendWithOptionalChunking(ctx, msg)
	require.NoError(t, err)
	require.Len(t, persisted, 1)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load())
	require.EqualValues(t, 19, tc.lastEzID.Load())
	require.EqualValues(t, 300, tc.lastCollectionID.Load())

	// Encrypted outbound is discarded after physical WAL write; ExtraAppendResult.Message
	// is NOT overwritten with encrypted outbound, and caller msg / WAB stays plaintext.
	require.Nil(t, utility.TakeAppendResultMessage(ctx), "wal_adaptor must not replace ExtraAppendResult.Message with encrypted outbound")
	require.False(t, message.HasCipherHeader(msg), "caller msg must remain plaintext without _ch")
	require.Equal(t, plainBytes, msg.Payload(), "caller msg payload must remain plaintext")

	wabMsg := msg.IntoImmutableMessage(msgID)
	require.False(t, message.HasCipherHeader(wabMsg))

	wabBody, err := message.MustAsImmutableDeleteMessageV1(wabMsg).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(reqBody, wabBody))
	require.Zero(t, tc.getDecryptorCnt.Load(), "plaintext WAB hot read must not call GetDecryptor")

	// Cold-read catchup record decrypts back to the exact original body.
	coldBody := decryptFramedDeleteRecord(t, box, persisted[0], 19, 300)
	require.True(t, proto.Equal(reqBody, coldBody))
}

func TestWALAdaptorAssemblesEncryptedFrameWithChunking(t *testing.T) {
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
		BuildMutable()
	require.NoError(t, err)
	msg = msg.WithTimeTick(456).WithLastConfirmedUseMessageID()
	plainBytes := append([]byte(nil), msg.Payload()...)

	pre, err := message.EncryptBodyForWAL(msg, 21, 400)
	require.NoError(t, err)

	var physical []message.ImmutableMessage
	w := newFenceTestWAL(t, &chunkRetryTestWALImpls{newFirstTimeTickWALImpls(func(_ context.Context, chunk message.MutableMessage) (message.MessageID, error) {
		require.True(t, message.HasCipherHeader(chunk))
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

	extra := &utility.ExtraAppendResult{}
	ctx := utility.WithExtraAppendResult(utility.WithWALCipherEncrypted(t.Context(), pre), extra)
	msgID, err := w.appendWithOptionalChunking(ctx, msg)
	require.NoError(t, err)
	require.Greater(t, len(physical), 1)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load(), "logical message must encrypt once before chunking")
	require.EqualValues(t, 21, tc.lastEzID.Load())
	require.EqualValues(t, 400, tc.lastCollectionID.Load())

	// Caller msg / WAB remains plaintext and ExtraAppendResult.Message is untouched.
	require.Nil(t, utility.TakeAppendResultMessage(ctx))
	require.False(t, message.HasCipherHeader(msg))
	require.Equal(t, plainBytes, msg.Payload())
	wabBody, err := message.MustAsImmutableDeleteMessageV1(msg.IntoImmutableMessage(msgID)).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(reqBody, wabBody))
	require.Zero(t, tc.getDecryptorCnt.Load())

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

type mutateBodyAfterEncryptInterceptor struct {
	ezID   int64
	collID int64
}

func (i *mutateBodyAfterEncryptInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	pre, err := message.EncryptBodyForWAL(msg, i.ezID, i.collID)
	if err != nil {
		return nil, err
	}
	ctx = utility.WithWALCipherEncrypted(ctx, pre)
	// Simulate an illegal post-encrypt body rewrite so AssembleEncryptedWALMessage's
	// bodyBytes identity guard fails closed.
	del := message.MustAsMutableDeleteMessageV1(msg)
	del.OverwriteBody(&msgpb.DeleteRequest{CollectionID: i.collID, NumRows: 999})
	return appendOp(ctx, msg)
}

func (i *mutateBodyAfterEncryptInterceptor) Close() {}

func TestWALAdaptorCipherR3AndAssemblyErrorsDoNotMarkWALUnavailable(t *testing.T) {
	newDeleteMsg := func(vch string, collID int64) message.MutableMessage {
		m, err := message.NewDeleteMessageBuilderV1().
			WithVChannel(vch).
			WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: collID, NumRows: 1}).
			BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(100).WithLastConfirmedUseMessageID()
	}

	t.Run("R3: missing WALCipherDecision fails closed on CanEnableCipher messages without marking WAL unavailable", func(t *testing.T) {
		var physCalls atomic.Int64
		w := newRawCipherTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			id := physCalls.Add(1)
			return finishFenceTestAppend(ctx, id), nil
		}))

		// Delete without WALCipherDecision fails closed BEFORE physical write.
		_, err := w.Append(t.Context(), newDeleteMsg("p1_601v0", 601))
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.Zero(t, physCalls.Load(), "physical WAL must not be called when WALCipherDecision is missing")
		require.NoError(t, w.availableCtx.Err(), "missing WALCipherDecision must never mark WAL unavailable")
		require.False(t, w.isFenced.Load())

		// Direct appendWithOptionalChunking without WALCipherDecision also fails closed.
		_, err = w.appendWithOptionalChunking(t.Context(), message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(101).WithLastConfirmedUseMessageID())
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.Zero(t, physCalls.Load())

		// Non-cipher-eligible message (FlushAll) succeeds without WALCipherDecision on the same WAL.
		flushAll := message.NewFlushAllMessageBuilderV2().
			WithAllVChannel().
			WithHeader(&message.FlushAllMessageHeader{}).
			WithBody(&message.FlushAllMessageBody{}).
			MustBuildMutable().WithTimeTick(102).WithLastConfirmedUseMessageID()
		res, err := w.Append(t.Context(), flushAll)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.EqualValues(t, 1, physCalls.Load())

		// Already-encrypted (_ch) message passes through without WALCipherDecision.
		chMsg := newDeleteMsg("p1_602v0", 602)
		ch, encErr := message.EncodeProto(&messagespb.CipherHeader{EzId: 10, SafeKey: []byte("k")})
		require.NoError(t, encErr)
		chMsg.Properties().ToRawMap()["_ch"] = ch
		res, err = w.Append(t.Context(), chMsg)
		require.NoError(t, err)
		require.NotNil(t, res)
		require.EqualValues(t, 2, physCalls.Load())

		// Verified plaintext decision succeeds on the same WAL.
		res, err = w.Append(utility.WithWALCipherPlaintext(t.Context()), newDeleteMsg("p1_603v0", 603))
		require.NoError(t, err)
		require.NotNil(t, res)
		require.EqualValues(t, 3, physCalls.Load())
	})

	t.Run("AssembleEncryptedWALMessage bodyBytes guard failure keeps WAL available", func(t *testing.T) {
		tc := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x66}, 32)}}
		useAdaptorTestCipher(t, tc)

		var physCalls atomic.Int64
		w := newRawCipherTestWAL(t, newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			id := physCalls.Add(1)
			return finishFenceTestAppend(ctx, id), nil
		}), &mutateBodyAfterEncryptInterceptor{ezID: 61, collID: 604})

		_, err := w.Append(t.Context(), newDeleteMsg("p1_604v0", 604))
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
		require.Zero(t, physCalls.Load(), "physical WAL must not be called when frame assembly fails")
		require.NoError(t, w.availableCtx.Err(), "frame assembly failure must never mark WAL unavailable")
		require.False(t, w.isFenced.Load())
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

func TestWALAdaptorAndShardInterceptorCipherFailureLeavesZeroStatsAndRecovers(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	item := &params.FunctionCfg.EnableWriteBeforeMaterialization
	oldMat := item.SwapTempValue("false")
	defer item.SwapTempValue(oldMat)

	// Set a very low blockingL0EntryNum so any phantom stats or delete pressure
	// charged on failed encryption would immediately trigger seals.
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
		getEncryptorErr: errors.Join(merr.ErrServiceUnavailable, errors.Wrap(message.ErrKmsKeyInvalid, "revoked")),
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
		Name: "cmek_pre_accounting_test",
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
			BuildMutable()
		require.NoError(t, err)
		return m.WithTimeTick(tt).WithLastConfirmedUseMessageID()
	}

	newDeleteV1 := func(tt uint64, rows uint64) message.MutableMessage {
		m, err := message.NewDeleteMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: rows}).
			WithBody(&msgpb.DeleteRequest{CollectionID: collID, NumRows: int64(rows)}).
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
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.True(t, message.IsKmsKeyInvalidError(err))
		require.False(t, merr.IsRetryableErr(err))
		require.EqualValues(t, ezID, tc.lastEzID.Load())
		require.EqualValues(t, collID, tc.lastCollectionID.Load())

		_, err = w.Append(t.Context(), newInsertV2(tt+1, 20))
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.True(t, message.IsKmsKeyInvalidError(err))
		require.False(t, merr.IsRetryableErr(err))
		require.EqualValues(t, ezID, tc.lastEzID.Load())
		require.EqualValues(t, collID, tc.lastCollectionID.Load())

		_, err = w.Append(t.Context(), newUpsertV2WithDelete(tt+2, 20))
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))

		_, err = w.Append(t.Context(), newDeleteV1(tt+3, 20))
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.False(t, merr.IsRetryableErr(err))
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
