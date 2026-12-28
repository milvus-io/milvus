package adaptor

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	uberatomic "go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/resource"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/adaptor/rate"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	lockinterceptor "github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/lock"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/metricsutil"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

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
	box             adaptorTestAESBox
	mu              sync.RWMutex
	getEncryptorErr error
	getEncryptorCnt atomic.Int64
	getDecryptorCnt atomic.Int64
}

func (c *adaptorTestCipher) Init(map[string]string) error { return nil }

func (c *adaptorTestCipher) GetEncryptor(int64, int64) (hook.Encryptor, []byte, error) {
	c.getEncryptorCnt.Add(1)
	c.mu.RLock()
	err := c.getEncryptorErr
	c.mu.RUnlock()
	if err != nil {
		return nil, nil, err
	}
	return c.box, []byte("sk-adaptor"), nil
}

func (c *adaptorTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	c.getDecryptorCnt.Add(1)
	return c.box, nil
}

func (c *adaptorTestCipher) GetUnsafeKey(int64, int64) []byte { return c.box.key }

func newCipherTestWALWithChain(
	t *testing.T,
	walImpls walimpls.WALImpls,
	customInterceptors ...interceptors.Interceptor,
) *walAdaptorImpl {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)
	return newCipherTestWALWithInitializedResource(t, walImpls, customInterceptors...)
}

func newCipherTestWALWithInitializedResource(
	t *testing.T,
	walImpls walimpls.WALImpls,
	customInterceptors ...interceptors.Interceptor,
) *walAdaptorImpl {
	t.Helper()
	channel := walImpls.Channel()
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

	chainedInterceptor := interceptors.NewChainedInterceptor(customInterceptors...)
	writeMetrics := metricsutil.NewWriteMetrics(channel, walImpls.WALName())
	writeMetrics.SetLogger(roWAL.Logger())
	w := &walAdaptorImpl{
		roWALAdaptorImpl: roWAL,
		rwWALImpls:       walImpls,
		interceptorBuildResult: interceptorBuildResult{
			Interceptor:       chainedInterceptor,
			GracefulCloseFunc: func() {},
		},
		writeMetrics:      writeMetrics,
		isFenced:          uberatomic.NewBool(false),
		appendRateCounter: utility.NewAverageRateCounter(10 * time.Second),
	}

	t.Cleanup(func() {
		availableCancel()
		chainedInterceptor.Close()
		writeMetrics.Close()
		rateLimitComponent.Close()
	})
	return w
}

func newCipherTestWALWithShardAndTimeTick(
	t *testing.T,
	walImpls walimpls.WALImpls,
	shardMgr shards.ShardManager,
	extraAfterShard ...interceptors.Interceptor,
) *walAdaptorImpl {
	t.Helper()
	paramtable.Init()
	resource.InitForTest(t)
	t.Cleanup(resource.Resource().TimeTickInspector().Close)

	channel := walImpls.Channel()
	lastConfirmed := walimplstest.NewTestMessageID(0)
	lastTimeTick := timetick.NewTimeTickMsg(1, lastConfirmed, 0, true).IntoImmutableMessage(lastConfirmed)
	txnManager := txn.NewTxnManager(channel, nil)
	<-txnManager.RecoverDone()
	t.Cleanup(func() {
		require.NoError(t, txnManager.GracefulClose(context.Background()))
	})

	writeAheadBuffer := wab.NewWriteAheadBuffer(
		channel.Name,
		mlog.With(),
		16<<20,
		time.Minute,
		lastTimeTick,
	)
	t.Cleanup(writeAheadBuffer.Close)

	param := &interceptors.InterceptorBuildParam{
		WAL:                    syncutil.NewFuture[wal.WAL](),
		ChannelInfo:            channel,
		LastTimeTickMessage:    lastTimeTick,
		LastConfirmedMessageID: lastConfirmed,
		MVCCManager:            mvcc.NewMVCCManager(lastTimeTick.TimeTick()),
		TxnManager:             txnManager,
		ShardManager:           shardMgr,
		WriteAheadBuffer:       writeAheadBuffer,
	}
	chain := []interceptors.Interceptor{
		lockinterceptor.NewInterceptorBuilder().Build(param),
		timetick.NewInterceptorBuilder().Build(param),
		shard.NewInterceptorBuilder().Build(param),
	}
	chain = append(chain, extraAfterShard...)
	w := newCipherTestWALWithInitializedResource(t, walImpls, chain...)
	param.WAL.Set(w)
	return w
}

type bodyObserverInterceptor struct {
	onAppend func(ctx context.Context, msg message.MutableMessage) error
}

func (i *bodyObserverInterceptor) DoAppend(
	ctx context.Context,
	msg message.MutableMessage,
	appendOp interceptors.Append,
) (message.MessageID, error) {
	if i.onAppend != nil {
		if err := i.onAppend(ctx, msg); err != nil {
			return nil, err
		}
	}
	return appendOp(ctx, msg)
}

func (i *bodyObserverInterceptor) Close() {}

func TestWALAdaptorCipherEndToEndPlaintextFrom31ProxyAnd30Passthrough(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	const collID = int64(404)
	const ezID = int64(88)
	encSchema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: "88"},
		},
	}

	tc := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x55}, 32)}}
	useAdaptorTestCipher(t, tc)

	var nextID atomic.Int64
	var mu sync.Mutex
	var persistedMsgs []message.MutableMessage
	walImpls := newFirstTimeTickWALImpls(func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
		mu.Lock()
		persistedMsgs = append(persistedMsgs, msg)
		mu.Unlock()
		return walimplstest.NewTestMessageID(nextID.Add(1)), nil
	})

	sm := mock_shards.NewMockShardManager(t)
	sm.EXPECT().Logger().Return(mlog.With()).Maybe()
	sm.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Twice()
	sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(encSchema).Once()
	sm.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{
		SegmentID:   700,
		Acknowledge: uberatomic.NewInt32(1),
	}, nil).Twice()

	downstreamPlaintextChecked := false
	observer := &bodyObserverInterceptor{
		onAppend: func(_ context.Context, msg message.MutableMessage) error {
			// Verify downstream interceptor (position of partialupdate) sees plaintext
			// when incoming DML lacked _ch (0 decryptions).
			if !message.HasCipherHeader(msg) {
				downstreamPlaintextChecked = true
				require.Zero(t, tc.getDecryptorCnt.Load())
			}
			return nil
		},
	}

	w := newCipherTestWALWithShardAndTimeTick(t, walImpls, sm, observer)

	// 1. Plaintext Insert (no _ch, e.g. from 3.1 Proxy during rolling upgrade)
	plainInsert := message.NewInsertMessageBuilderV1().
		WithVChannel("p1_404v0").
		WithHeader(&message.InsertMessageHeader{
			CollectionId: collID,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
		}).
		WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1, RowIDs: []int64{1001}}).
		MustBuildMutable()
	origBody := message.MustAsMutableInsertMessageV1(plainInsert).MustBody()
	origPlainWire := append([]byte(nil), plainInsert.IntoMessageProto().GetPayload()...)

	res1, err := w.Append(context.Background(), plainInsert)
	require.NoError(t, err)
	require.NotNil(t, res1)
	require.True(t, downstreamPlaintextChecked)
	require.EqualValues(t, 1, tc.getEncryptorCnt.Load())
	require.Zero(t, tc.getDecryptorCnt.Load(), "append path must not decrypt plaintext DML")
	require.False(t, message.HasCipherHeader(plainInsert), "caller message stays unmutated")

	mu.Lock()
	require.Len(t, persistedMsgs, 1)
	persisted1 := persistedMsgs[0]
	mu.Unlock()
	require.True(t, message.HasCipherHeader(persisted1), "physical WAL must receive _ch")
	require.NotEqual(t, origPlainWire, persisted1.IntoMessageProto().GetPayload(), "physical WAL must receive ciphertext")
	require.EqualValues(t, 700, message.MustAsMutableInsertMessageV1(persisted1).Header().GetPartitions()[0].GetSegmentAssignment().GetSegmentId())

	imm1 := persisted1.IntoImmutableMessage(res1.MessageID)
	gotBody1, err := message.MustAsImmutableInsertMessageV1(imm1).Body()
	require.NoError(t, err)
	require.True(t, proto.Equal(origBody, gotBody1))

	// 2. Pre-encrypted Insert with _ch (normal 3.0 Proxy / CDC traffic) -> passthrough unchanged
	preEncrypted, err := message.NewInsertMessageBuilderV1().
		WithVChannel("p1_404v0").
		WithHeader(&message.InsertMessageHeader{
			CollectionId: collID,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
		}).
		WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1, RowIDs: []int64{1002}}).
		WithCipher(&message.CipherConfig{EzID: ezID, CollectionID: collID}).
		BuildMutable()
	require.NoError(t, err)
	require.EqualValues(t, 2, tc.getEncryptorCnt.Load()) // 1 from step 1 + 1 from WithCipher builder
	origCh, ok := preEncrypted.Properties().Get("_ch")
	require.True(t, ok)
	origCipherWire := append([]byte(nil), preEncrypted.IntoMessageProto().GetPayload()...)

	res2, err := w.Append(context.Background(), preEncrypted)
	require.NoError(t, err)
	require.NotNil(t, res2)
	require.EqualValues(t, 2, tc.getEncryptorCnt.Load(), "3.0 _ch passthrough must not re-encrypt")

	mu.Lock()
	require.Len(t, persistedMsgs, 2)
	persisted2 := persistedMsgs[1]
	mu.Unlock()
	gotCh, ok := persisted2.Properties().Get("_ch")
	require.True(t, ok)
	require.Equal(t, origCh, gotCh)
	require.Equal(t, origCipherWire, persisted2.IntoMessageProto().GetPayload())
}

func TestWALAdaptorCipherR3AndAssemblyErrorsKeepWALAvailable(t *testing.T) {
	tc := &adaptorTestCipher{box: adaptorTestAESBox{key: bytes.Repeat([]byte{0x66}, 32)}}
	useAdaptorTestCipher(t, tc)

	var persistedCount atomic.Int32
	walImpls := newFirstTimeTickWALImpls(func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
		id := persistedCount.Add(1)
		return finishFenceTestAppend(ctx, int64(id)), nil
	})

	// Build a WAL WITHOUT shard_interceptor (and without plaintextCipherDecisionTestInterceptor)
	// so R3 triggers directly when WALCipherDecision is missing, and assembly guard triggers
	// when body mutates after EncryptBodyForWAL.
	var injectMutate atomic.Bool
	injector := &bodyObserverInterceptor{
		onAppend: func(_ context.Context, msg message.MutableMessage) error {
			if injectMutate.Load() {
				message.MustAsMutableInsertMessageV1(msg).OverwriteBody(&msgpb.InsertRequest{
					CollectionID: 1,
					NumRows:      99,
				})
			}
			return nil
		},
	}
	w := newCipherTestWALWithChain(t, walImpls, injector)

	// 1. Missing WALCipherDecision fails closed (R3) before physical WAL append and keeps WAL available.
	msg1 := message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(10).WithLastConfirmedUseMessageID()
	_, err := w.Append(context.Background(), msg1)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.ErrorContains(t, err, "missing WAL cipher decision")
	require.Zero(t, persistedCount.Load(), "physical WAL must not be called on R3 error")
	require.True(t, w.IsAvailable(), "R3 error must not mark WAL unavailable")
	require.False(t, w.isFenced.Load(), "R3 error must not fence WAL")

	// 2. Body mutation after EncryptBodyForWAL fails closed before physical WAL append and keeps WAL available.
	msg2 := message.NewInsertMessageBuilderV1().
		WithVChannel("v1").
		WithHeader(&message.InsertMessageHeader{CollectionId: 1}).
		WithBody(&msgpb.InsertRequest{CollectionID: 1, NumRows: 1}).
		MustBuildMutable().WithTimeTick(20).WithLastConfirmedUseMessageID()
	pre, err := message.EncryptBodyForWAL(msg2, 10, 1)
	require.NoError(t, err)
	injectMutate.Store(true)
	_, err = w.Append(utility.WithWALCipherEncrypted(context.Background(), pre), msg2)
	injectMutate.Store(false)
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.ErrorContains(t, err, "failed to assemble encrypted WAL message")
	require.Zero(t, persistedCount.Load(), "physical WAL must not be called on assembly error")
	require.True(t, w.IsAvailable())
	require.False(t, w.isFenced.Load())

	// 3. Subsequent valid append succeeds on the same WAL.
	msg3 := message.CreateTestEmptyInsertMesage(1, nil).WithTimeTick(30).WithLastConfirmedUseMessageID()
	res, err := w.Append(utility.WithWALCipherPlaintext(context.Background()), msg3)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.EqualValues(t, 1, persistedCount.Load())
}

func TestWALAdaptorAndShardInterceptorCipherFailureLeavesZeroAccountingAndRecovers(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	const collID = int64(505)
	encSchema := &schemapb.CollectionSchema{
		Properties: []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: "99"},
		},
	}

	tc := &adaptorTestCipher{
		box:             adaptorTestAESBox{key: bytes.Repeat([]byte{0x77}, 32)},
		getEncryptorErr: errors.Mark(errors.Wrap(merr.ErrServiceUnavailable, "kms key invalid: revoked"), message.ErrKmsKeyInvalid),
	}
	useAdaptorTestCipher(t, tc)

	var persisted atomic.Int32
	walImpls := newFirstTimeTickWALImpls(func(_ context.Context, msg message.MutableMessage) (message.MessageID, error) {
		require.True(t, message.HasCipherHeader(msg))
		return walimplstest.NewTestMessageID(int64(persisted.Add(1))), nil
	})

	sm := mock_shards.NewMockShardManager(t)
	sm.EXPECT().Logger().Return(mlog.With()).Maybe()
	sm.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Twice()
	sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(encSchema).Twice()
	// AssignSegment must be called ONLY ONCE (on the recovered second append, NOT on the failed first append!).
	sm.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{
		SegmentID:   800,
		Acknowledge: uberatomic.NewInt32(1),
	}, nil).Once()

	w := newCipherTestWALWithShardAndTimeTick(t, walImpls, sm)

	newInsert := func(rowID int64) message.MutableMessage {
		return message.NewInsertMessageBuilderV1().
			WithVChannel("p1_505v0").
			WithHeader(&message.InsertMessageHeader{
				CollectionId: collID,
				Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
			}).
			WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1, RowIDs: []int64{rowID}}).
			MustBuildMutable()
	}

	// 1. Encryption fails -> non-retriable UnrecoverableError, zero AssignSegment calls, zero physical writes, WAL stays healthy.
	_, err := w.Append(context.Background(), newInsert(1))
	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.False(t, merr.IsRetryableErr(err))
	require.Zero(t, persisted.Load())
	require.True(t, w.IsAvailable())

	// 2. KMS recovers -> next append encrypts, assigns segment once, and persists with _ch.
	tc.mu.Lock()
	tc.getEncryptorErr = nil
	tc.mu.Unlock()

	res, err := w.Append(context.Background(), newInsert(2))
	require.NoError(t, err)
	require.NotNil(t, res)
	require.EqualValues(t, 1, persisted.Load())
}
