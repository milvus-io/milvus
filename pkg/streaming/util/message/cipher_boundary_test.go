package message

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

type aesGCMCipher struct {
	key            []byte
	encryptCalls   atomic.Int64
	decryptCalls   atomic.Int64
	getEncryptorFn func(ezID, collectionID int64) (hook.Encryptor, []byte, error)
	getDecryptorFn func(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error)
}

func newTestAESGCMCipher() *aesGCMCipher {
	return &aesGCMCipher{
		key: bytes.Repeat([]byte{0x42}, 32),
	}
}

func (c *aesGCMCipher) Init(map[string]string) error { return nil }

func (c *aesGCMCipher) GetUnsafeKey(int64, int64) []byte { return c.key }

func (c *aesGCMCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	if c.getEncryptorFn != nil {
		return c.getEncryptorFn(ezID, collectionID)
	}
	return &aesGCMBox{key: c.key, counter: &c.encryptCalls}, []byte("safe-key"), nil
}

func (c *aesGCMCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	if c.getDecryptorFn != nil {
		return c.getDecryptorFn(ezID, collectionID, safeKey)
	}
	return &aesGCMBox{key: c.key, counter: &c.decryptCalls}, nil
}

type aesGCMBox struct {
	key     []byte
	counter *atomic.Int64
}

func (b *aesGCMBox) Encrypt(plain []byte) ([]byte, error) {
	if b.counter != nil {
		b.counter.Add(1)
	}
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

func (b *aesGCMBox) Decrypt(ciphertext []byte) ([]byte, error) {
	if b.counter != nil {
		b.counter.Add(1)
	}
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	if len(ciphertext) < ns {
		return nil, errors.New("ciphertext too short")
	}
	return gcm.Open(nil, ciphertext[:ns], ciphertext[ns:], nil)
}

func sampleUpsertBody(rows int, dim int) *UpsertMessageBody {
	ids := make([]int64, rows)
	vec := make([]float32, rows*dim)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for i := range vec {
		vec[i] = float32(i%17) * 0.25
	}
	return &UpsertMessageBody{
		Rows: &InsertRows{
			PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
			RowIdsEncoding: &InsertRows_RowIds{
				RowIds: &schemapb.LongArray{Data: ids},
			},
			Columns: []*schemapb.FieldData{{
				FieldId: 101,
				Type:    schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{
					Vectors: &schemapb.VectorField{
						Dim:  int64(dim),
						Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vec}},
					},
				},
			}},
		},
	}
}

func TestBuilderWithCipherExpected(t *testing.T) {
	resetCipher(t)
	// No cipher registered at all: WithCipherExpected must not touch KMS.
	cfg := &CipherConfig{EzID: 42, CollectionID: 100}

	t.Run("insert v2 plaintext with _ce", func(t *testing.T) {
		msg, err := NewInsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&InsertMessageHeaderV2{CollectionId: 100, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 4}}}).
			WithBody(&InsertMessageBody{Rows: sampleUpsertBody(4, 4).Rows}).
			WithCipherExpected(cfg).
			BuildMutable()
		require.NoError(t, err)
		require.True(t, HasCipherExpected(msg))
		require.False(t, HasCipherHeader(msg))
		ezID, ok, err := CipherExpectedEzID(msg)
		require.NoError(t, err)
		require.True(t, ok)
		require.EqualValues(t, 42, ezID)

		// Plaintext reads require zero decryption.
		body, err := MustAsMutableInsertMessageV2(msg).Body(t.Context())
		require.NoError(t, err)
		require.Len(t, body.GetRows().GetRowIds().GetData(), 4)
		proj, err := ReadInsertOrUpsertProjection(t.Context(), msg)
		require.NoError(t, err)
		require.Len(t, proj.GetRows().GetRowIds().GetData(), 4)

		// IntoImmutableMessage strips transient _ce while keeping mutable _ce intact.
		imm := msg.WithTimeTick(10).WithLastConfirmedUseMessageID().IntoImmutableMessage(nil)
		require.False(t, HasCipherExpected(imm))
		require.False(t, HasCipherHeader(imm))
		require.True(t, HasCipherExpected(msg), "mutable message retains _ce for redo safety")
	})

	t.Run("upsert v2 and delete v1", func(t *testing.T) {
		up, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&UpsertMessageHeader{CollectionId: 100, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 2}}}).
			WithBody(sampleUpsertBody(2, 4)).
			WithCipherExpected(cfg).
			BuildMutable()
		require.NoError(t, err)
		require.True(t, HasCipherExpected(up))
		require.False(t, HasCipherHeader(up))

		del, err := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 100, NumRows: 1}).
			WithCipherExpected(cfg).
			BuildMutable()
		require.NoError(t, err)
		require.True(t, HasCipherExpected(del))
		require.False(t, HasCipherHeader(del))
	})

	t.Run("nil config is no-op and invalid ezID rejected", func(t *testing.T) {
		plain, err := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 100}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 100}).
			WithCipherExpected(nil).
			BuildMutable()
		require.NoError(t, err)
		require.False(t, HasCipherExpected(plain))

		_, err = NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 100}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 100}).
			WithCipherExpected(&CipherConfig{EzID: 0, CollectionID: 100}).
			BuildMutable()
		require.Error(t, err)
	})

	t.Run("panics on non-cipher type or conflicting cipher options", func(t *testing.T) {
		require.Panics(t, func() {
			_, _ = NewCreateCollectionMessageBuilderV1().
				WithVChannel("v1").
				WithHeader(&CreateCollectionMessageHeader{CollectionId: 100}).
				WithBody(&msgpb.CreateCollectionRequest{}).
				WithCipherExpected(cfg).
				BuildMutable()
		})
		require.Panics(t, func() {
			_, _ = NewDeleteMessageBuilderV1().
				WithVChannel("v1").
				WithHeader(&DeleteMessageHeader{CollectionId: 100}).
				WithBody(&msgpb.DeleteRequest{CollectionID: 100}).
				WithCipher(cfg).
				WithCipherExpected(cfg).
				BuildMutable()
		})
	})
}

func TestEncryptMutableMessageForWALAndChunkRoundTrip(t *testing.T) {
	resetCipher(t)
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	body := sampleUpsertBody(32, 16)
	header := &UpsertMessageHeader{
		CollectionId: 200,
		Partitions:   []*PartitionSegmentAssignment{{PartitionId: 10, Rows: 32}},
	}
	orig, err := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(header).
		WithBody(body).
		WithCipherExpected(&CipherConfig{EzID: 7, CollectionID: 200}).
		BuildMutable()
	require.NoError(t, err)
	orig = orig.WithTimeTick(55).WithLastConfirmedUseMessageID()

	// Simulate OverwriteHeader in shard_interceptor before WAL encryption.
	typed := MustAsMutableUpsertMessageV2(orig)
	h := typed.Header()
	h.Partitions[0].SegmentAssignment = &SegmentAssignment{SegmentId: 999}
	typed.OverwriteHeader(h)
	plainPayloadBefore := append([]byte(nil), orig.Payload()...)

	outbound, err := EncryptMutableMessageForWAL(orig, 7)
	require.NoError(t, err)
	require.EqualValues(t, 1, c.encryptCalls.Load())
	// Verify CipherHeader records EzId=7 and leaves unused CollectionId=0.
	rawCH, hasCH := outbound.Properties().Get(messageCipherHeader)
	require.True(t, hasCH)
	chProto := &messagespb.CipherHeader{}
	require.NoError(t, DecodeProto(rawCH, chProto))
	require.EqualValues(t, 7, chProto.GetEzId())
	require.EqualValues(t, 0, chProto.GetCollectionId())

	// Outbound carries _ch without _ce, ciphertext != plaintext, header remains plaintext.
	require.True(t, HasCipherHeader(outbound))
	require.False(t, HasCipherExpected(outbound))
	require.NotEqual(t, plainPayloadBefore, messageParts(outbound).bodyBytes)
	require.EqualValues(t, 999, MustAsMutableUpsertMessageV2(outbound).Header().Partitions[0].SegmentAssignment.SegmentId)

	// Original message remains plaintext and unmodified for WAB.
	require.False(t, HasCipherHeader(orig))
	require.True(t, HasCipherExpected(orig))
	require.Equal(t, plainPayloadBefore, orig.Payload())
	wabMsg := orig.IntoImmutableMessage(nil)
	require.False(t, HasCipherHeader(wabMsg))
	require.False(t, HasCipherExpected(wabMsg))
	wabBody, err := MustAsImmutableUpsertMessageV2(wabMsg).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, wabBody))
	require.Zero(t, c.decryptCalls.Load(), "WAB plaintext read must not decrypt")

	// Chunking + reassembly round-trip on encrypted outbound preserves framing & decrypts cleanly.
	chunks := SplitIntoChunks(outbound, 256)
	require.Greater(t, len(chunks), 1)
	var asm ChunkAssembler
	var reassembled ImmutableMessage
	for i, ch := range chunks {
		wire := ch.IntoMessageProto()
		immChunk := NewImmutableMesasge(testMessageID(strconv.Itoa(i)), wire.Payload, wire.Properties)
		msg, consumed, pushErr := asm.Push(immChunk)
		require.NoError(t, pushErr)
		require.True(t, consumed)
		if msg != nil {
			reassembled = msg
		}
	}
	require.NotNil(t, reassembled)
	require.True(t, HasCipherHeader(reassembled))
	require.Zero(t, c.decryptCalls.Load(), "ChunkAssembler must not decrypt")

	// Header readable without decrypting.
	require.EqualValues(t, 999, MustAsImmutableUpsertMessageV2(reassembled).Header().Partitions[0].SegmentAssignment.SegmentId)
	require.Zero(t, c.decryptCalls.Load())

	// Body decrypts once and matches original.
	gotBody, err := MustAsImmutableUpsertMessageV2(reassembled).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, gotBody))
	require.EqualValues(t, 1, c.decryptCalls.Load())

	// Guard: double encryption is rejected without acquiring another encryptor.
	_, err = EncryptMutableMessageForWAL(outbound, 7)
	require.Error(t, err)
	require.EqualValues(t, 1, c.encryptCalls.Load())

	// One-time encryptor contract: a second WAL encryption acquires a fresh encryptor.
	outbound2, err := EncryptMutableMessageForWAL(orig, 7)
	require.NoError(t, err)
	require.True(t, HasCipherHeader(outbound2))
	require.EqualValues(t, 2, c.encryptCalls.Load())
}

func TestImmutableLazyOnceDecryption(t *testing.T) {
	manager := isolatedProjectionCache(t)
	resetCipher(t)
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	body := sampleUpsertBody(16, 8)
	header := &UpsertMessageHeader{
		CollectionId: 300,
		Partitions:   []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 16, SegmentAssignment: &SegmentAssignment{SegmentId: 50}}},
	}
	mutable, err := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(header).
		WithBody(body).
		WithCipher(&CipherConfig{EzID: 9, CollectionID: 300}).
		BuildMutable()
	require.NoError(t, err)
	mutable = mutable.WithTimeTick(100).WithLastConfirmedUseMessageID()

	wire := mutable.IntoMessageProto()
	raw := NewImmutableMesasge(testMessageID("1"), append([]byte(nil), wire.Payload...), wire.Properties)
	imm := raw.(*immutableMessageImpl)
	sizeBefore := imm.EstimateSize()

	// 1. Wire serialization before decryption stays ciphertext + _ch.
	preProto := imm.IntoMessageProto()
	require.Contains(t, preProto.Properties, messageCipherHeader)
	require.Equal(t, wire.Payload, preProto.Payload)
	require.Zero(t, c.decryptCalls.Load())

	// 2. Filtering via Properties and plaintext Header causes 0 decryptions.
	require.EqualValues(t, 300, MustAsImmutableUpsertMessageV2(raw).Header().GetCollectionId())
	require.Zero(t, c.decryptCalls.Load())

	// 3. Projection -> Body -> Payload -> TryDecryptPayload -> txn clone all share 1 decryption.
	proj, err := ReadInsertOrUpsertProjection(t.Context(), raw)
	require.NoError(t, err)
	require.Len(t, proj.GetRows().GetRowIds().GetData(), 16)
	require.EqualValues(t, 1, c.decryptCalls.Load())

	gotBody, err := MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, gotBody))
	require.EqualValues(t, 1, c.decryptCalls.Load(), "Body after Projection must reuse decrypted plaintext")

	_ = raw.Payload()
	plainTry, err := TryDecryptPayload(raw)
	require.NoError(t, err)
	require.NotEmpty(t, plainTry)
	require.EqualValues(t, 1, c.decryptCalls.Load())

	txnClone := imm.cloneForTxnBody(200, testMessageID("2"))
	cloneBody, err := MustAsImmutableUpsertMessageV2(txnClone).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, cloneBody))
	require.EqualValues(t, 1, c.decryptCalls.Load(), "txn clone must share Lazy-Once cipherState")

	// 4. Evict both bodyCache and projection slots: still 0 additional decryptions!
	shard := &manager.shards[imm.bodyCache.shard]
	shard.mu.Lock()
	if imm.bodyCache.element != nil {
		manager.remove(shard, imm.bodyCache)
	}
	if imm.bodyCache.insertOrUpsertProjectionCache != nil && imm.bodyCache.insertOrUpsertProjectionCache.element != nil {
		manager.remove(shard, imm.bodyCache.insertOrUpsertProjectionCache)
	}
	shard.mu.Unlock()
	rebuiltBody, err := MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, rebuiltBody))
	_, err = ReadInsertOrUpsertProjection(t.Context(), raw)
	require.NoError(t, err)
	require.EqualValues(t, 1, c.decryptCalls.Load(), "bodyCache eviction must never trigger re-decryption")

	// 5. Ciphertext backing array released, EstimateSize invariant, wire serialization consistent.
	imm.cipherState.mu.Lock()
	require.Nil(t, imm.cipherState.wirePayload, "original ciphertext wire payload must be cleared for GC")
	imm.cipherState.mu.Unlock()
	require.Equal(t, sizeBefore, imm.EstimateSize(), "EstimateSize must remain invariant after decryption")

	// Properties() on imm itself was not mutated concurrently; wire snapshot strips _ch cleanly.
	require.True(t, imm.Properties().Exist(messageCipherHeader))
	postProto := imm.IntoMessageProto()
	require.NotContains(t, postProto.Properties, messageCipherHeader, "serialized plaintext must not carry _ch")
	reloaded := NewImmutableMesasge(nil, postProto.Payload, postProto.Properties)
	reloadedBody, err := MustAsImmutableUpsertMessageV2(reloaded).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, reloadedBody))
	require.EqualValues(t, 1, c.decryptCalls.Load(), "reloaded post-decryption wire must decode as plaintext with 0 decryptions")

	// 6. Canceled context on already-decrypted message still honors cancellation.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = imm.decodePayload(canceledCtx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestImmutableLazyOnceZeroDecryptWhenSkippedWithRevokedKMS(t *testing.T) {
	resetCipher(t)
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	mutable, err := NewInsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&InsertMessageHeaderV2{CollectionId: 400, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 2}}}).
		WithBody(&InsertMessageBody{Rows: sampleUpsertBody(2, 4).Rows}).
		WithCipher(&CipherConfig{EzID: 11, CollectionID: 400}).
		BuildMutable()
	require.NoError(t, err)
	mutable = mutable.WithTimeTick(10).WithLastConfirmedUseMessageID()
	wire := mutable.IntoMessageProto()

	// Revoke KMS key before cold read.
	c.getDecryptorFn = func(int64, int64, []byte) (hook.Decryptor, error) {
		c.decryptCalls.Add(1)
		return nil, ErrKmsKeyInvalid
	}

	cold := NewImmutableMesasge(nil, wire.Payload, wire.Properties)
	require.EqualValues(t, 400, MustAsImmutableInsertMessageV2(cold).Header().GetCollectionId())
	require.EqualValues(t, 10, cold.TimeTick())
	require.Zero(t, c.decryptCalls.Load(), "skipping via plaintext header must never touch KMS")
}

func TestImmutableLazyOnceConcurrentCancellationIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		isolatedProjectionCache(t)
		resetCipher(t)
		c := newTestAESGCMCipher()
		RegisterCipher(c)

		body := sampleUpsertBody(8, 4)
		mutable, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&UpsertMessageHeader{CollectionId: 500, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 8}}}).
			WithBody(body).
			WithCipher(&CipherConfig{EzID: 12, CollectionID: 500}).
			BuildMutable()
		require.NoError(t, err)
		wire := mutable.WithTimeTick(1).WithLastConfirmedUseMessageID().IntoMessageProto()

		var attempts atomic.Int32
		c.getDecryptorFn = func(ezID, collID int64, safeKey []byte) (hook.Decryptor, error) {
			n := attempts.Add(1)
			if n == 1 {
				// First attempt returns retryable error so loader stays inside backoff until canceled.
				return nil, ErrKmsKeyInvalid
			}
			return &aesGCMBox{key: c.key, counter: &c.decryptCalls}, nil
		}

		raw := NewImmutableMesasge(nil, wire.Payload, wire.Properties)
		loaderCtx, cancelLoader := context.WithCancel(context.Background())
		defer cancelLoader()
		loaderErr := make(chan error, 1)
		go func() {
			_, err := MustAsImmutableUpsertMessageV2(raw).Body(loaderCtx)
			loaderErr <- err
		}()
		synctest.Wait()

		// Launch concurrent waiters (mix of Body and Projection) + one waiter that cancels itself.
		waiterCtx, cancelWaiter := context.WithCancel(context.Background())
		waiterErr := make(chan error, 1)
		go func() {
			_, err := ReadInsertOrUpsertProjection(waiterCtx, raw)
			waiterErr <- err
		}()
		const liveReaders = 8
		errs := make([]error, liveReaders)
		var wg sync.WaitGroup
		for i := range liveReaders {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx%2 == 0 {
					_, errs[idx] = MustAsImmutableUpsertMessageV2(raw).Body(context.Background())
				} else {
					_, errs[idx] = ReadInsertOrUpsertProjection(context.Background(), raw)
				}
			}(i)
		}
		synctest.Wait()

		// Canceling one waiter must not cancel loader.
		cancelWaiter()
		require.ErrorIs(t, <-waiterErr, context.Canceled)

		// Canceling the loader must let live waiters transparently retry once and succeed.
		cancelLoader()
		require.ErrorIs(t, <-loaderErr, context.Canceled)
		wg.Wait()
		for i := range errs {
			require.NoError(t, errs[i])
		}
		require.EqualValues(t, 1, c.decryptCalls.Load(), "all live Body+Projection waiters share one successful decryption")
	})
}

func TestNewReplicateMessagePreservesEncryptedPayload(t *testing.T) {
	resetCipher(t)
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	t.Run("framed upsert v2 with _ch", func(t *testing.T) {
		body := sampleUpsertBody(8, 4)
		mutable, err := NewUpsertMessageBuilderV2().
			WithVChannel("p1_100v0").
			WithHeader(&UpsertMessageHeader{CollectionId: 100, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 8}}}).
			WithBody(body).
			WithCipher(&CipherConfig{EzID: 15, CollectionID: 100}).
			BuildMutable()
		require.NoError(t, err)
		imm := mutable.WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(testMessageID("1"))
		// Verify MarshalLogObject reports true nonzero encrypted wire size.
		require.Greater(t, imm.(*immutableMessageImpl).wireSize(), len(messageParts(mutable).headerBytes)+frameTrailerSize)

		protoMsg := imm.IntoImmutableMessageProto()
		rep, err := NewReplicateMessage("primary", protoMsg)
		require.NoError(t, err)
		require.True(t, HasCipherHeader(rep))
		require.NotEmpty(t, messageParts(rep).bodyBytes, "replicated encrypted message must preserve ciphertext body")

		reImm := rep.WithTimeTick(200).WithLastConfirmedUseMessageID().IntoImmutableMessage(testMessageID("2"))
		gotBody, err := MustAsImmutableUpsertMessageV2(reImm).Body(t.Context())
		require.NoError(t, err)
		require.True(t, proto.Equal(body, gotBody))
	})

	t.Run("unframed legacy delete v1 with _ch", func(t *testing.T) {
		req := &msgpb.DeleteRequest{CollectionID: 100, NumRows: 2, Timestamps: []uint64{1, 2}}
		mutable, err := NewDeleteMessageBuilderV1().
			WithVChannel("p1_100v0").
			WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 2}).
			WithBody(req).
			WithCipher(&CipherConfig{EzID: 15, CollectionID: 100}).
			BuildMutable()
		require.NoError(t, err)
		// Convert to unframed legacy format (_h in properties, pure ciphertext payload).
		props := propertiesImpl(mutable.Properties().ToRawMap()).Clone()
		delete(props, messageBodyFormat)
		encodedH, err := EncodeProto(&DeleteMessageHeader{CollectionId: 100, Rows: 2})
		require.NoError(t, err)
		props[messageHeader] = encodedH
		legacy := NewImmutableMesasge(testMessageID("3"), append([]byte(nil), messageParts(mutable).bodyBytes...), props)
		legacy.(*immutableMessageImpl).overwriteTimeTick(100)
		legacy.(*immutableMessageImpl).overwriteLastConfirmedMessageID(testMessageID("3"))
		require.Greater(t, legacy.(*immutableMessageImpl).wireSize(), 0)

		rep, err := NewReplicateMessage("primary", legacy.IntoImmutableMessageProto())
		require.NoError(t, err)
		require.True(t, HasCipherHeader(rep))
		require.NotEmpty(t, messageParts(rep).bodyBytes)

		reImm := rep.WithTimeTick(201).WithLastConfirmedUseMessageID().IntoImmutableMessage(testMessageID("4"))
		gotReq, err := MustAsImmutableDeleteMessageV1(reImm).Body(t.Context())
		require.NoError(t, err)
		require.True(t, proto.Equal(req, gotReq))
	})
}

func TestImmutableLazyOncePluginPanicDoesNotDeadlockWaiters(t *testing.T) {
	resetCipher(t)
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	body := sampleUpsertBody(4, 4)
	mutable, err := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 700, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 4}}}).
		WithBody(body).
		WithCipher(&CipherConfig{EzID: 16, CollectionID: 700}).
		BuildMutable()
	require.NoError(t, err)
	wire := mutable.WithTimeTick(1).WithLastConfirmedUseMessageID().IntoMessageProto()

	var calls atomic.Int32
	c.getDecryptorFn = func(int64, int64, []byte) (hook.Decryptor, error) {
		if calls.Add(1) == 1 {
			panic("simulated plugin panic")
		}
		return &aesGCMBox{key: c.key, counter: &c.decryptCalls}, nil
	}

	raw := NewImmutableMesasge(testMessageID("9"), wire.Payload, wire.Properties)
	imm := raw.(*immutableMessageImpl)
	require.PanicsWithValue(t, "simulated plugin panic", func() {
		_, _ = imm.decodePayload(t.Context())
	})
	// Subsequent caller (via Body or decodePayload) must NOT deadlock and must succeed cleanly.
	got, err := MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, got))
}

func TestImmutableLazyOnceConcurrentMixedAccessRace(t *testing.T) {
	isolatedProjectionCache(t)
	resetCipher(t)
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	body := sampleUpsertBody(16, 4)
	mutable, err := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 800, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 16}}}).
		WithBody(body).
		WithCipher(&CipherConfig{EzID: 17, CollectionID: 800}).
		BuildMutable()
	require.NoError(t, err)
	wire := mutable.WithTimeTick(5).WithLastConfirmedUseMessageID().IntoMessageProto()
	raw := NewImmutableMesasge(testMessageID("10"), wire.Payload, wire.Properties)
	expectedSize := raw.EstimateSize()

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			switch idx % 7 {
			case 0:
				got, err := MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
				require.NoError(t, err)
				require.Len(t, got.GetRows().GetRowIds().GetData(), 16)
			case 1:
				proj, err := ReadInsertOrUpsertProjection(t.Context(), raw)
				require.NoError(t, err)
				require.Len(t, proj.GetRows().GetRowIds().GetData(), 16)
			case 2:
				p, err := TryDecryptPayload(raw)
				require.NoError(t, err)
				require.NotEmpty(t, p)
			case 3:
				require.NotEmpty(t, raw.Payload())
			case 4:
				imProto := raw.IntoImmutableMessageProto()
				// Mutate returned map to verify caller-owned clone does not race with Properties().
				imProto.Properties["caller_mutated"] = "1"
				reloaded := NewImmutableMesasge(testMessageID("11"), imProto.Payload, imProto.Properties)
				got, err := MustAsImmutableUpsertMessageV2(reloaded).Body(t.Context())
				require.NoError(t, err)
				require.Len(t, got.GetRows().GetRowIds().GetData(), 16)
			case 5:
				mProto := raw.IntoMessageProto()
				mProto.Properties["caller_mutated_2"] = "1"
				require.NotEmpty(t, mProto.Payload)
			case 6:
				require.Equal(t, expectedSize, raw.EstimateSize())
				_ = mlog.Object("msg", raw)
			}
		}(i)
	}
	wg.Wait()
	require.False(t, raw.Properties().Exist("caller_mutated"))
	require.False(t, raw.Properties().Exist("caller_mutated_2"))
}

func BenchmarkCipherWritePathProxyVsWALBoundary(b *testing.B) {
	previous := cipherProvider.Swap(nil)
	b.Cleanup(func() { cipherProvider.Store(previous) })
	c := newTestAESGCMCipher()
	RegisterCipher(c)

	// ~1 MiB vector payload (256 rows x 1024 dim float32).
	body := sampleUpsertBody(256, 1024)
	header := &UpsertMessageHeader{
		CollectionId: 600,
		Partitions:   []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 256}},
	}
	cfg := &CipherConfig{EzID: 15, CollectionID: 600}

	b.Run("LegacyProxyEncrypt_SNRewrite_WABDecrypt", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			msg, err := NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(header).WithBody(body).WithCipher(cfg).BuildMutable()
			if err != nil {
				b.Fatal(err)
			}
			// Simulate SN interceptor decode + OverwriteBody re-encrypt + WAB consumer decode.
			typed := MustAsMutableUpsertMessageV2(msg)
			decoded, err := typed.Body(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			typed.OverwriteBody(decoded)
			imm := msg.WithTimeTick(1).WithLastConfirmedUseMessageID().IntoImmutableMessage(nil)
			if _, err := MustAsImmutableUpsertMessageV2(imm).Body(context.Background()); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("WALBoundaryEncrypt_SNPlaintext_WABZeroDecrypt", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			msg, err := NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(header).WithBody(body).WithCipherExpected(cfg).BuildMutable()
			if err != nil {
				b.Fatal(err)
			}
			// SN interceptor reads & rewrites plaintext directly (0 decrypt, 0 re-encrypt).
			typed := MustAsMutableUpsertMessageV2(msg)
			decoded, err := typed.Body(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			typed.OverwriteBody(decoded)
			// Single WAL-boundary encryption acquiring a one-time encryptor per message.
			outbound, err := EncryptMutableMessageForWAL(msg, cfg.EzID)
			if err != nil {
				b.Fatal(err)
			}
			_ = outbound.IntoMessageProto()
			// WAB retains plaintext -> 0 decrypt on live consumption.
			imm := msg.WithTimeTick(1).WithLastConfirmedUseMessageID().IntoImmutableMessage(nil)
			if _, err := MustAsImmutableUpsertMessageV2(imm).Body(context.Background()); err != nil {
				b.Fatal(err)
			}
		}
	})
}
