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
	"time"
	"unsafe"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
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

func rangesOverlap(aStart, aLen, bStart, bLen uintptr) bool {
	if aLen == 0 || bLen == 0 {
		return false
	}
	return aStart < bStart+bLen && bStart < aStart+aLen
}

func TestTwoStepEncryptBodyAndAssembleWALMessage(t *testing.T) {
	t.Run("OverwriteHeader and property updates between encrypt and assemble pack updated header into single owned buffer", func(t *testing.T) {
		for _, mode := range []string{"in_place_headroom", "exceed_headroom"} {
			t.Run(mode, func(t *testing.T) {
				resetCipher(t)
				c := newTestAESGCMCipher()
				var gotEzID, gotCollID atomic.Int64
				c.getEncryptorFn = func(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
					gotEzID.Store(ezID)
					gotCollID.Store(collectionID)
					return &aesGCMBox{key: c.key, counter: &c.encryptCalls}, []byte("safe-key"), nil
				}
				RegisterCipher(c)

				// > 4 KiB body ensures orig has headerOverwriteHeadroom.
				body := sampleUpsertBody(32, 64)
				header := &UpsertMessageHeader{
					CollectionId: 200,
					Partitions:   []*PartitionSegmentAssignment{{PartitionId: 10, Rows: 32}},
				}
				orig, err := NewUpsertMessageBuilderV2().
					WithVChannel("v1").
					WithHeader(header).
					WithBody(body).
					BuildMutable()
				require.NoError(t, err)
				origParts := messageParts(orig)
				require.True(t, origParts.framed)
				require.False(t, origParts.sharedWire)
				origWirePtrBefore := uintptr(unsafe.Pointer(unsafe.SliceData(origParts.wirePayload)))
				plainBefore := append([]byte(nil), orig.Payload()...)

				// Step 1: pre-encrypt body before WAL header/property finalization.
				pre, err := EncryptBodyForWAL(orig, 7, 200)
				require.NoError(t, err)
				require.NotNil(t, pre)
				require.EqualValues(t, 1, c.encryptCalls.Load())
				require.EqualValues(t, 7, gotEzID.Load())
				require.EqualValues(t, 200, gotCollID.Load())
				require.False(t, HasCipherHeader(orig))

				// Mutate header & properties between step 1 and step 2 (as WAL interceptors/append do).
				typed := MustAsMutableUpsertMessageV2(orig)
				updatedHeader := typed.Header()
				if mode == "in_place_headroom" {
					updatedHeader.Partitions[0].SegmentAssignment = &SegmentAssignment{SegmentId: 999}
					typed.OverwriteHeader(updatedHeader)
					require.Equal(t, origWirePtrBefore, uintptr(unsafe.Pointer(unsafe.SliceData(origParts.wirePayload))), "expected in-place header overwrite")
				} else {
					// Add enough partitions to exceed headerOverwriteHeadroom (512 bytes) so wirePayload becomes nil.
					for i := range 64 {
						updatedHeader.Partitions = append(updatedHeader.Partitions, &PartitionSegmentAssignment{
							PartitionId:       int64(100 + i),
							Rows:              1,
							SegmentAssignment: &SegmentAssignment{SegmentId: int64(1000 + i)},
						})
					}
					typed.OverwriteHeader(updatedHeader)
					require.Nil(t, origParts.wirePayload, "expected header overwrite to exceed headroom")
				}
				orig = orig.WithTimeTick(88).WithLastConfirmedUseMessageID().WithWALTerm(3)

				// Step 2: assemble encrypted outbound message with final header & properties.
				outbound, err := AssembleEncryptedWALMessage(orig, pre)
				require.NoError(t, err)
				require.EqualValues(t, 1, c.encryptCalls.Load(), "assembly must not re-encrypt")

				outParts := messageParts(outbound)
				require.True(t, HasCipherHeader(outbound))
				require.True(t, outParts.framed)
				require.True(t, outParts.sharedWire)
				require.Nil(t, outParts.insertOrUpsertProjectionCache)

				// Single owned contiguous buffer with cap == len.
				require.Equal(t, len(outParts.wirePayload), cap(outParts.wirePayload))
				require.Equal(t, len(outParts.bodyBytes), cap(outParts.bodyBytes))
				require.Equal(t, len(outParts.headerBytes), cap(outParts.headerBytes))
				require.Equal(t, len(outParts.bodyBytes)+len(outParts.headerBytes)+frameTrailerSize, len(outParts.wirePayload))

				wirePtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.wirePayload)))
				bodyPtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.bodyBytes)))
				headerPtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.headerBytes)))
				require.Equal(t, wirePtr, bodyPtr)
				require.Equal(t, wirePtr+uintptr(len(outParts.bodyBytes)), headerPtr)

				// Disjoint from orig backing storage.
				origBodyPtr := uintptr(unsafe.Pointer(unsafe.SliceData(origParts.bodyBytes)))
				require.False(t, rangesOverlap(wirePtr, uintptr(cap(outParts.wirePayload)), origBodyPtr, uintptr(cap(origParts.bodyBytes))))
				if origParts.wirePayload != nil {
					origWirePtr := uintptr(unsafe.Pointer(unsafe.SliceData(origParts.wirePayload)))
					require.False(t, rangesOverlap(wirePtr, uintptr(cap(outParts.wirePayload)), origWirePtr, uintptr(cap(origParts.wirePayload))))
				}

				// Final header & properties are packed into outbound.
				require.EqualValues(t, 88, outbound.TimeTick())
				outHeader := MustAsMutableUpsertMessageV2(outbound).Header()
				if mode == "in_place_headroom" {
					require.EqualValues(t, 999, outHeader.Partitions[0].SegmentAssignment.SegmentId)
				} else {
					require.Len(t, outHeader.Partitions, 65)
					require.EqualValues(t, 1063, outHeader.Partitions[64].SegmentAssignment.SegmentId)
				}

				// Zero extra copy on IntoMessageProto / IntoImmutableMessageProto.
				msgProto := outbound.IntoMessageProto()
				require.Equal(t, wirePtr, uintptr(unsafe.Pointer(unsafe.SliceData(msgProto.Payload))))
				imm := outbound.IntoImmutableMessage(testMessageID("two-step-1"))
				immProto := imm.IntoImmutableMessageProto()
				require.Equal(t, wirePtr, uintptr(unsafe.Pointer(unsafe.SliceData(immProto.Payload))))

				// Plaintext orig remains untouched; decrypting outbound yields original body.
				require.False(t, HasCipherHeader(orig))
				require.Equal(t, plainBefore, orig.Payload())
				gotBody, err := MustAsImmutableUpsertMessageV2(imm).Body(t.Context())
				require.NoError(t, err)
				require.True(t, proto.Equal(body, gotBody))
			})
		}
	})

	t.Run("mutating or replacing bodyBytes between encrypt and assemble fails closed", func(t *testing.T) {
		resetCipher(t)
		c := newTestAESGCMCipher()
		RegisterCipher(c)

		body := sampleUpsertBody(4, 4)
		buildMsg := func() MutableMessage {
			msg, err := NewUpsertMessageBuilderV2().
				WithVChannel("v1").
				WithHeader(&UpsertMessageHeader{CollectionId: 201, Partitions: []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 4}}}).
				WithBody(body).
				BuildMutable()
			require.NoError(t, err)
			return msg
		}

		// Case 1: OverwriteBody with identical content allocates a new bodyBytes slice.
		msg1 := buildMsg()
		pre1, err := EncryptBodyForWAL(msg1, 7, 201)
		require.NoError(t, err)
		MustAsMutableUpsertMessageV2(msg1).OverwriteBody(body)
		_, err = AssembleEncryptedWALMessage(msg1, pre1)
		require.ErrorIs(t, err, merr.ErrServiceInternal)

		// Case 2: Resizing bodyBytes in place (same backing ptr, different len) fails closed.
		msg2 := buildMsg()
		pre2, err := EncryptBodyForWAL(msg2, 7, 201)
		require.NoError(t, err)
		p2 := messageParts(msg2)
		p2.bodyBytes = p2.bodyBytes[:len(p2.bodyBytes)-1]
		_, err = AssembleEncryptedWALMessage(msg2, pre2)
		require.ErrorIs(t, err, merr.ErrServiceInternal)

		// Case 3: Passing a different message instance with identical content fails closed.
		msg3 := buildMsg()
		other := buildMsg()
		pre3, err := EncryptBodyForWAL(msg3, 7, 201)
		require.NoError(t, err)
		_, err = AssembleEncryptedWALMessage(other, pre3)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	})

	t.Run("validation and unframed ownership edge cases", func(t *testing.T) {
		resetCipher(t)
		c := newTestAESGCMCipher()
		RegisterCipher(c)

		del, err := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 300, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 300, NumRows: 1}).
			BuildMutable()
		require.NoError(t, err)

		// EncryptBodyForWAL validation.
		_, err = EncryptBodyForWAL(nil, 1, 300)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		_, err = EncryptBodyForWAL(del, 0, 300)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		nonCipher, err := NewCreateCollectionMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&CreateCollectionMessageHeader{CollectionId: 300}).
			WithBody(&msgpb.CreateCollectionRequest{}).
			BuildMutable()
		require.NoError(t, err)
		_, err = EncryptBodyForWAL(nonCipher, 1, 300)
		require.ErrorIs(t, err, merr.ErrServiceInternal)

		// AssembleEncryptedWALMessage validation.
		pre, err := EncryptBodyForWAL(del, 5, 300)
		require.NoError(t, err)
		_, err = AssembleEncryptedWALMessage(nil, pre)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		_, err = AssembleEncryptedWALMessage(del, nil)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		_, err = AssembleEncryptedWALMessage(del, &PreEncryptedWALBody{})
		require.ErrorIs(t, err, merr.ErrServiceInternal)

		// Unframed message with aliasing encryptor still produces owned non-overlapping outbound.
		resetCipher(t)
		RegisterCipher(&mockCipher{
			getEncryptorFunc: func(int64, int64) (hook.Encryptor, []byte, error) {
				return &passthroughEncryptor{}, []byte("safe-key"), nil
			},
		})
		req := &msgpb.DeleteRequest{CollectionID: 301, NumRows: 1, Timestamps: []uint64{1}}
		plainBody, err := proto.Marshal(req)
		require.NoError(t, err)
		encodedHeader, err := EncodeProto(&DeleteMessageHeader{CollectionId: 301, Rows: 1})
		require.NoError(t, err)
		unframed := NewMutableMessageBeforeAppend(plainBody, propertiesImpl{
			messageTypeKey:  MessageTypeDelete.marshal(),
			messageVersion:  VersionV1.String(),
			messageVChannel: "v1",
			messageHeader:   encodedHeader,
		})
		preAlias, err := EncryptBodyForWAL(unframed, 9, 301)
		require.NoError(t, err)
		outUnframed, err := AssembleEncryptedWALMessage(unframed, preAlias)
		require.NoError(t, err)
		outParts := messageParts(outUnframed)
		inParts := messageParts(unframed)
		require.False(t, outParts.framed)
		require.True(t, outParts.sharedWire)
		require.Equal(t, len(outParts.wirePayload), cap(outParts.wirePayload))
		require.False(t, rangesOverlap(
			uintptr(unsafe.Pointer(unsafe.SliceData(outParts.wirePayload))),
			uintptr(cap(outParts.wirePayload)),
			uintptr(unsafe.Pointer(unsafe.SliceData(inParts.bodyBytes))),
			uintptr(cap(inParts.bodyBytes)),
		))
	})
}

type passthroughEncryptor struct{}

func (e *passthroughEncryptor) Encrypt(plainText []byte) ([]byte, error) {
	return plainText, nil
}

func TestEncryptMutableMessageForWALAndChunkRoundTrip(t *testing.T) {
	resetCipher(t)
	c := newTestAESGCMCipher()
	var gotEncEzID, gotEncCollID atomic.Int64
	var gotDecEzID, gotDecCollID atomic.Int64
	c.getEncryptorFn = func(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
		gotEncEzID.Store(ezID)
		gotEncCollID.Store(collectionID)
		return &aesGCMBox{key: c.key, counter: &c.encryptCalls}, []byte("safe-key"), nil
	}
	c.getDecryptorFn = func(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
		gotDecEzID.Store(ezID)
		gotDecCollID.Store(collectionID)
		return &aesGCMBox{key: c.key, counter: &c.decryptCalls}, nil
	}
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
		BuildMutable()
	require.NoError(t, err)
	orig = orig.WithTimeTick(55).WithLastConfirmedUseMessageID()

	// Simulate OverwriteHeader in shard_interceptor before WAL encryption.
	typed := MustAsMutableUpsertMessageV2(orig)
	h := typed.Header()
	h.Partitions[0].SegmentAssignment = &SegmentAssignment{SegmentId: 999}
	typed.OverwriteHeader(h)
	plainPayloadBefore := append([]byte(nil), orig.Payload()...)

	outbound, err := EncryptMutableMessageForWAL(orig, 7, 200)
	require.NoError(t, err)
	require.EqualValues(t, 1, c.encryptCalls.Load())
	require.EqualValues(t, 7, gotEncEzID.Load())
	require.EqualValues(t, 200, gotEncCollID.Load())
	// Verify CipherHeader records both EzId=7 and CollectionId=200.
	rawCH, hasCH := outbound.Properties().Get(messageCipherHeader)
	require.True(t, hasCH)
	chProto := &messagespb.CipherHeader{}
	require.NoError(t, DecodeProto(rawCH, chProto))
	require.EqualValues(t, 7, chProto.GetEzId())
	require.EqualValues(t, 200, chProto.GetCollectionId())

	// Outbound carries _ch, ciphertext != plaintext, header remains plaintext.
	require.True(t, HasCipherHeader(outbound))
	require.NotEqual(t, plainPayloadBefore, messageParts(outbound).bodyBytes)
	require.EqualValues(t, 999, MustAsMutableUpsertMessageV2(outbound).Header().Partitions[0].SegmentAssignment.SegmentId)

	// Original message remains plaintext and unmodified; encrypted outbound converts
	// to an encrypted ImmutableMessage for WAB while CacheDecryptedPayload lets local
	// hot reads skip decryption without exposing plaintext on IntoImmutableMessageProto.
	require.False(t, HasCipherHeader(orig))
	require.Equal(t, plainPayloadBefore, orig.Payload())
	outboundWire := append([]byte(nil), outbound.IntoMessageProto().Payload...)
	wabMsg := outbound.IntoImmutableMessage(testMessageID("wab-1"))
	require.True(t, HasCipherHeader(wabMsg))
	CacheDecryptedPayload(wabMsg, orig.Payload())
	wabBody, err := MustAsImmutableUpsertMessageV2(wabMsg).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, wabBody))
	require.Zero(t, c.decryptCalls.Load(), "WAB hot read seeded by CacheDecryptedPayload must not decrypt")
	wabProto := wabMsg.IntoImmutableMessageProto()
	require.Contains(t, wabProto.Properties, messageCipherHeader)
	require.Equal(t, outboundWire, wabProto.Payload, "IntoImmutableMessageProto must preserve encrypted wire bytes")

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

	// Body decrypts once with exact (EzId, CollectionId) and matches original.
	gotBody, err := MustAsImmutableUpsertMessageV2(reassembled).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, gotBody))
	require.EqualValues(t, 1, c.decryptCalls.Load())
	require.EqualValues(t, 7, gotDecEzID.Load())
	require.EqualValues(t, 200, gotDecCollID.Load())

	// Guard: double encryption is rejected without acquiring another encryptor.
	_, err = EncryptMutableMessageForWAL(outbound, 7, 200)
	require.Error(t, err)
	require.EqualValues(t, 1, c.encryptCalls.Load())

	// One-time encryptor contract: a second WAL encryption acquires a fresh encryptor.
	outbound2, err := EncryptMutableMessageForWAL(orig, 7, 200)
	require.NoError(t, err)
	require.True(t, HasCipherHeader(outbound2))
	require.EqualValues(t, 2, c.encryptCalls.Load())
}

func TestEncryptMutableMessageForWALOwnedContiguousFrame(t *testing.T) {
	t.Run("framed builds one contiguous owned buffer with zero plaintext aliasing or extra proto copy", func(t *testing.T) {
		resetCipher(t)
		c := newTestAESGCMCipher()
		var gotEzID, gotCollID int64
		c.getEncryptorFn = func(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
			gotEzID, gotCollID = ezID, collectionID
			return &aesGCMBox{key: c.key, counter: &c.encryptCalls}, []byte("safe-key"), nil
		}
		RegisterCipher(c)

		// > 4 KiB body ensures orig is built with headerOverwriteHeadroom so
		// OverwriteHeader mutates orig.wirePayload in place.
		body := sampleUpsertBody(32, 64)
		header := &UpsertMessageHeader{
			CollectionId: 200,
			Partitions:   []*PartitionSegmentAssignment{{PartitionId: 10, Rows: 32, SegmentAssignment: &SegmentAssignment{SegmentId: 999}}},
		}
		orig, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(header).
			WithBody(body).
			BuildMutable()
		require.NoError(t, err)
		orig = orig.WithTimeTick(55).WithLastConfirmedUseMessageID()
		origParts := messageParts(orig)
		require.True(t, origParts.framed)
		require.False(t, origParts.sharedWire)
		require.Greater(t, cap(origParts.wirePayload), len(origParts.wirePayload))

		outbound, err := EncryptMutableMessageForWAL(orig, 7, 200)
		require.NoError(t, err)
		require.EqualValues(t, 7, gotEzID)
		require.EqualValues(t, 200, gotCollID)

		outParts := messageParts(outbound)
		require.True(t, outParts.framed)
		require.True(t, outParts.sharedWire)
		require.Nil(t, outParts.insertOrUpsertProjectionCache)

		// (a) wirePayload, bodyBytes, and headerBytes share ONE single contiguous backing array with cap == len.
		require.Equal(t, len(outParts.wirePayload), cap(outParts.wirePayload))
		require.Equal(t, len(outParts.bodyBytes), cap(outParts.bodyBytes))
		require.Equal(t, len(outParts.headerBytes), cap(outParts.headerBytes))
		require.Equal(t, len(outParts.bodyBytes)+len(outParts.headerBytes)+frameTrailerSize, len(outParts.wirePayload))

		wirePtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.wirePayload)))
		bodyPtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.bodyBytes)))
		headerPtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.headerBytes)))
		require.Equal(t, wirePtr, bodyPtr)
		require.Equal(t, wirePtr+uintptr(len(outParts.bodyBytes)), headerPtr)

		// (b) outbound backing storage is completely disjoint from orig, and in-place OverwriteHeader on orig does not mutate outbound.
		origWirePtr := uintptr(unsafe.Pointer(unsafe.SliceData(origParts.wirePayload)))
		origWireCap := uintptr(cap(origParts.wirePayload))
		outWireCap := uintptr(cap(outParts.wirePayload))
		require.False(t, rangesOverlap(wirePtr, outWireCap, origWirePtr, origWireCap))
		require.False(t, rangesOverlap(headerPtr, uintptr(cap(outParts.headerBytes)), origWirePtr, origWireCap))

		outHeaderSnapshot := append([]byte(nil), outParts.headerBytes...)
		outWireSnapshot := append([]byte(nil), outParts.wirePayload...)
		typedOrig := MustAsMutableUpsertMessageV2(orig)
		mutatedHeader := typedOrig.Header()
		mutatedHeader.Partitions[0].SegmentAssignment.SegmentId = 888
		typedOrig.OverwriteHeader(mutatedHeader)
		require.Equal(t, origWirePtr, uintptr(unsafe.Pointer(unsafe.SliceData(origParts.wirePayload))), "orig OverwriteHeader should happen in place")
		require.Equal(t, outHeaderSnapshot, outParts.headerBytes)
		require.Equal(t, outWireSnapshot, outParts.wirePayload)
		require.EqualValues(t, 999, MustAsMutableUpsertMessageV2(outbound).Header().Partitions[0].SegmentAssignment.SegmentId)

		// (c) IntoMessageProto and IntoImmutableMessageProto return wirePayload directly with zero extra copy.
		msgProto := outbound.IntoMessageProto()
		require.Equal(t, wirePtr, uintptr(unsafe.Pointer(unsafe.SliceData(msgProto.Payload))))
		require.Equal(t, len(outParts.wirePayload), len(msgProto.Payload))

		imm := outbound.IntoImmutableMessage(testMessageID("owned-1"))
		immProto := imm.IntoImmutableMessageProto()
		require.Equal(t, wirePtr, uintptr(unsafe.Pointer(unsafe.SliceData(immProto.Payload))))
		require.Equal(t, len(outParts.wirePayload), len(immProto.Payload))
	})

	t.Run("unframed legacy message keeps single owned ciphertext buffer with zero extra proto copy", func(t *testing.T) {
		resetCipher(t)
		c := newTestAESGCMCipher()
		var gotEzID, gotCollID int64
		c.getEncryptorFn = func(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
			gotEzID, gotCollID = ezID, collectionID
			return &aesGCMBox{key: c.key, counter: &c.encryptCalls}, []byte("safe-key"), nil
		}
		RegisterCipher(c)

		req := &msgpb.DeleteRequest{CollectionID: 505, NumRows: 2, Timestamps: []uint64{1, 2}}
		plainBody, err := proto.Marshal(req)
		require.NoError(t, err)
		encodedHeader, err := EncodeProto(&DeleteMessageHeader{CollectionId: 505, Rows: 2})
		require.NoError(t, err)
		props := propertiesImpl{
			messageTypeKey:  MessageTypeDelete.marshal(),
			messageVersion:  VersionV1.String(),
			messageVChannel: "v1",
			messageHeader:   encodedHeader,
		}
		orig := NewMutableMessageBeforeAppend(plainBody, props).WithTimeTick(66).WithLastConfirmedUseMessageID()
		origParts := messageParts(orig)
		require.False(t, origParts.framed)

		outbound, err := EncryptMutableMessageForWAL(orig, 11, 505)
		require.NoError(t, err)
		require.EqualValues(t, 11, gotEzID)
		require.EqualValues(t, 505, gotCollID)

		rawCH, ok := outbound.Properties().Get(messageCipherHeader)
		require.True(t, ok)
		ch := &messagespb.CipherHeader{}
		require.NoError(t, DecodeProto(rawCH, ch))
		require.EqualValues(t, 11, ch.GetEzId())
		require.EqualValues(t, 505, ch.GetCollectionId())

		outParts := messageParts(outbound)
		require.False(t, outParts.framed)
		require.True(t, outParts.sharedWire)
		require.Nil(t, outParts.headerBytes)
		require.Nil(t, outParts.insertOrUpsertProjectionCache)

		wirePtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.wirePayload)))
		bodyPtr := uintptr(unsafe.Pointer(unsafe.SliceData(outParts.bodyBytes)))
		require.Equal(t, wirePtr, bodyPtr)
		origBodyPtr := uintptr(unsafe.Pointer(unsafe.SliceData(origParts.bodyBytes)))
		require.False(t, rangesOverlap(wirePtr, uintptr(cap(outParts.wirePayload)), origBodyPtr, uintptr(cap(origParts.bodyBytes))))

		msgProto := outbound.IntoMessageProto()
		require.Equal(t, wirePtr, uintptr(unsafe.Pointer(unsafe.SliceData(msgProto.Payload))))
		require.Equal(t, len(outParts.wirePayload), len(msgProto.Payload))

		gotReq, err := MustAsImmutableDeleteMessageV1(outbound.IntoImmutableMessage(testMessageID("unframed-1"))).Body(t.Context())
		require.NoError(t, err)
		require.True(t, proto.Equal(req, gotReq))
	})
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

	// 4. Evict bodyCache and projection slots: decryptedPayloadCache still serves 0 additional decryptions.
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
	require.EqualValues(t, 1, c.decryptCalls.Load(), "decryptedPayloadCache avoids re-decryption after body/projection eviction")

	// 5. Wire bytes and _ch are NEVER mutated or stripped after decryption; EstimateSize stays invariant.
	require.Equal(t, sizeBefore, imm.EstimateSize(), "EstimateSize must remain invariant after decryption")
	require.True(t, imm.Properties().Exist(messageCipherHeader))
	postImmProto := imm.IntoImmutableMessageProto()
	require.Contains(t, postImmProto.Properties, messageCipherHeader, "IntoImmutableMessageProto must preserve _ch after decryption")
	require.Equal(t, wire.Payload, postImmProto.Payload, "IntoImmutableMessageProto must preserve encrypted wire bytes after decryption")
	postProto := imm.IntoMessageProto()
	require.Contains(t, postProto.Properties, messageCipherHeader, "IntoMessageProto must preserve _ch after decryption")
	require.Equal(t, wire.Payload, postProto.Payload, "IntoMessageProto must preserve encrypted wire bytes after decryption")

	// Reloading the exported proto preserves ciphertext and decrypts cleanly on a fresh reader.
	reloaded := NewImmutableMesasge(testMessageID("reloaded"), append([]byte(nil), postImmProto.Payload...), postImmProto.Properties)
	reloadedBody, err := MustAsImmutableUpsertMessageV2(reloaded).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, reloadedBody))
	require.EqualValues(t, 2, c.decryptCalls.Load(), "reloaded encrypted wire must decrypt cleanly")

	// 6. Evicting all globalBodyCache entries (including decryptedPayloadCache) reclaims plaintext and
	// falls back to lazy decryption on the next read.
	manager.recycle(time.Now().Add(2 * time.Hour))
	require.Zero(t, manager.bytes.Load())
	evictedBody, err := MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, evictedBody))
	require.EqualValues(t, 3, c.decryptCalls.Load(), "cache eviction must drop plaintext and lazily decrypt on next miss")

	// 7. Canceled context on already-decrypted message still honors cancellation.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = imm.decodePayload(canceledCtx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestCacheDecryptedPayload(t *testing.T) {
	t.Run("hot read skips GetDecryptor while IntoImmutableMessageProto stays encrypted", func(t *testing.T) {
		manager := isolatedProjectionCache(t)
		resetCipher(t)
		c := newTestAESGCMCipher()
		var getDecryptorCalls atomic.Int64
		c.getDecryptorFn = func(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
			getDecryptorCalls.Add(1)
			return &aesGCMBox{key: c.key, counter: &c.decryptCalls}, nil
		}
		RegisterCipher(c)

		body := sampleUpsertBody(12, 8)
		header := &UpsertMessageHeader{
			CollectionId: 301,
			Partitions:   []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 12}},
		}
		plainMsg, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(header).
			WithBody(body).
			BuildMutable()
		require.NoError(t, err)
		plainMsg = plainMsg.WithTimeTick(77).WithLastConfirmedUseMessageID()
		plaintext := append([]byte(nil), plainMsg.Payload()...)

		outbound, err := EncryptMutableMessageForWAL(plainMsg, 19, 301)
		require.NoError(t, err)
		encryptedWire := append([]byte(nil), outbound.IntoMessageProto().Payload...)
		imm := outbound.IntoImmutableMessage(testMessageID("hot-1"))

		// Seed globalBodyCache with plaintext, then mutate caller's slice to verify defensive copy.
		callerBuf := append([]byte(nil), plaintext...)
		CacheDecryptedPayload(imm, callerBuf)
		for i := range callerBuf {
			callerBuf[i] ^= 0xff
		}

		// Hot reads across Body, Projection, Payload, TryDecryptPayload, and txn clone must NOT call GetDecryptor.
		gotBody, err := MustAsImmutableUpsertMessageV2(imm).Body(t.Context())
		require.NoError(t, err)
		require.True(t, proto.Equal(body, gotBody))
		proj, err := ReadInsertOrUpsertProjection(t.Context(), imm)
		require.NoError(t, err)
		require.Len(t, proj.GetRows().GetRowIds().GetData(), 12)
		require.Equal(t, plaintext, imm.Payload())
		tryPlain, err := TryDecryptPayload(imm)
		require.NoError(t, err)
		require.Equal(t, plaintext, tryPlain)
		txnClone := imm.(*immutableMessageImpl).cloneForTxnBody(88, testMessageID("hot-2"))
		cloneBody, err := MustAsImmutableUpsertMessageV2(txnClone).Body(t.Context())
		require.NoError(t, err)
		require.True(t, proto.Equal(body, cloneBody))
		require.Zero(t, getDecryptorCalls.Load(), "seeded CacheDecryptedPayload must avoid GetDecryptor")
		require.Zero(t, c.decryptCalls.Load(), "seeded CacheDecryptedPayload must avoid Decrypt")

		// Wire proto MUST still be original encrypted bytes + _ch.
		imProto := imm.IntoImmutableMessageProto()
		require.Contains(t, imProto.Properties, messageCipherHeader)
		require.Equal(t, encryptedWire, imProto.Payload)
		mProto := imm.IntoMessageProto()
		require.Contains(t, mProto.Properties, messageCipherHeader)
		require.Equal(t, encryptedWire, mProto.Payload)

		// Cache eviction drops plaintext cleanly; next read lazily decrypts once via globalBodyCache.
		manager.recycle(time.Now().Add(2 * time.Hour))
		require.Zero(t, manager.bytes.Load())
		coldBody, err := MustAsImmutableUpsertMessageV2(imm).Body(t.Context())
		require.NoError(t, err)
		require.True(t, proto.Equal(body, coldBody))
		require.EqualValues(t, 1, getDecryptorCalls.Load())
		require.EqualValues(t, 1, c.decryptCalls.Load())
		// Subsequent read hits cache again without re-decrypting.
		require.Equal(t, plaintext, imm.Payload())
		require.EqualValues(t, 1, getDecryptorCalls.Load())
		require.EqualValues(t, 1, c.decryptCalls.Load())
	})

	t.Run("no-op cases and oversized payload do not corrupt cache accounting", func(t *testing.T) {
		previous := globalBodyCache
		small := newBodyCacheManager(1024, time.Hour, time.Hour)
		globalBodyCache = func() *bodyCacheManager { return small }
		t.Cleanup(func() { globalBodyCache = previous; small.close() })
		resetCipher(t)
		c := newTestAESGCMCipher()
		RegisterCipher(c)

		// nil message is a no-op.
		CacheDecryptedPayload(nil, []byte("abc"))
		require.Zero(t, small.bytes.Load())

		// Unencrypted message (no _ch) is a no-op.
		unenc := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 1}).
			MustBuildMutable().WithTimeTick(1).WithLastConfirmedUseMessageID().IntoImmutableMessage(testMessageID("p1"))
		CacheDecryptedPayload(unenc, []byte("abc"))
		require.Zero(t, small.bytes.Load())

		// Encrypted message with empty plaintext is a no-op.
		encMut, err := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 1}).
			WithCipher(&CipherConfig{EzID: 5, CollectionID: 1}).
			BuildMutable()
		require.NoError(t, err)
		encImm := encMut.WithTimeTick(2).WithLastConfirmedUseMessageID().IntoImmutableMessage(testMessageID("e1"))
		CacheDecryptedPayload(encImm, nil)
		CacheDecryptedPayload(encImm, []byte{})
		require.Zero(t, small.bytes.Load())

		// Chunked message is a no-op.
		chunkProps := encImm.Properties().ToRawMap()
		copiedProps := make(map[string]string, len(chunkProps)+2)
		for k, v := range chunkProps {
			copiedProps[k] = v
		}
		copiedProps[messageChunkIndex] = "0"
		copiedProps[messageChunkTotal] = "2"
		chunkImm := NewImmutableMesasge(testMessageID("c1"), encImm.IntoImmutableMessageProto().Payload, copiedProps)
		CacheDecryptedPayload(chunkImm, []byte("chunk"))
		require.Zero(t, small.bytes.Load())

		// Oversized plaintext (> budget) is skipped without affecting budget.
		CacheDecryptedPayload(encImm, bytes.Repeat([]byte("x"), 2048))
		require.Zero(t, small.bytes.Load())

		// Valid plaintext fits and accounts exact size; duplicate seed is idempotent.
		plain := []byte("small-plaintext")
		CacheDecryptedPayload(encImm, plain)
		expectedBytes := int64(bodyCacheEntryOverhead + len(plain))
		require.Equal(t, expectedBytes, small.bytes.Load())
		CacheDecryptedPayload(encImm, plain)
		require.Equal(t, expectedBytes, small.bytes.Load())
	})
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
	require.PanicsWithValue(t, "simulated plugin panic", func() {
		_, _ = MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
	})
	// Subsequent caller (via Body or decodePayload) must NOT deadlock and must succeed cleanly.
	got, err := MustAsImmutableUpsertMessageV2(raw).Body(t.Context())
	require.NoError(t, err)
	require.True(t, proto.Equal(body, got))
}

func TestImmutableLazyOnceConcurrentMixedAccessRace(t *testing.T) {
	manager := isolatedProjectionCache(t)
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
	plainPayload := append([]byte(nil), mutable.Payload()...)
	wire := mutable.WithTimeTick(5).WithLastConfirmedUseMessageID().IntoMessageProto()
	raw := NewImmutableMesasge(testMessageID("10"), append([]byte(nil), wire.Payload...), wire.Properties)
	expectedSize := raw.EstimateSize()

	var wg sync.WaitGroup
	for i := range 24 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			switch idx % 8 {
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
				require.Contains(t, imProto.Properties, messageCipherHeader)
				require.Equal(t, wire.Payload, imProto.Payload)
				reloaded := NewImmutableMesasge(testMessageID("11"), append([]byte(nil), imProto.Payload...), imProto.Properties)
				got, err := MustAsImmutableUpsertMessageV2(reloaded).Body(t.Context())
				require.NoError(t, err)
				require.Len(t, got.GetRows().GetRowIds().GetData(), 16)
			case 5:
				mProto := raw.IntoMessageProto()
				require.Contains(t, mProto.Properties, messageCipherHeader)
				require.Equal(t, wire.Payload, mProto.Payload)
			case 6:
				require.Equal(t, expectedSize, raw.EstimateSize())
				_ = mlog.Object("msg", raw)
			case 7:
				CacheDecryptedPayload(raw, plainPayload)
			}
		}(i)
	}
	wg.Wait()
	// Verify cache byte accounting matches live entries with zero leak.
	manager.recycle(time.Now().Add(2 * time.Hour))
	require.Zero(t, manager.bytes.Load())
}

func TestFallbackCipherTransientLifecycle(t *testing.T) {
	t.Run("WithFallbackCipher attaches transient config without encrypting or adding wire properties", func(t *testing.T) {
		resetCipher(t)
		var providerCalls atomic.Int32
		RegisterCipherProvider(func() hook.Cipher {
			providerCalls.Add(1)
			return newTestAESGCMCipher()
		})

		body := sampleUpsertBody(4, 4)
		header := &UpsertMessageHeader{
			CollectionId: 901,
			Partitions:   []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 4}},
		}

		baseline, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(header).
			WithBody(body).
			BuildMutable()
		require.NoError(t, err)

		inputCfg := &CipherConfig{EzID: 42, CollectionID: 901}
		msg, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(header).
			WithBody(body).
			WithFallbackCipher(inputCfg).
			BuildMutable()
		require.NoError(t, err)

		// Mutating caller's input config after build must not affect stored config.
		inputCfg.EzID = 999
		inputCfg.CollectionID = 999

		require.Zero(t, providerCalls.Load(), "WithFallbackCipher must not invoke cipher provider")
		require.False(t, HasCipherHeader(msg))

		gotCfg := FallbackCipherConfig(msg)
		require.Equal(t, &CipherConfig{EzID: 42, CollectionID: 901}, gotCfg)

		// Mutating the returned copy must not alias internal state.
		gotCfg.EzID = 123
		require.Equal(t, &CipherConfig{EzID: 42, CollectionID: 901}, FallbackCipherConfig(msg))

		// Body remains plaintext and wire proto carries zero extra properties.
		require.Equal(t, baseline.Payload(), msg.Payload())
		baseProto := baseline.IntoMessageProto()
		msgProto := msg.IntoMessageProto()
		require.Equal(t, baseProto.Properties, msgProto.Properties)
		require.Equal(t, baseProto.Payload, msgProto.Payload)
		require.NotContains(t, msgProto.Properties, messageCipherHeader)

		// Reconstructing from wire proto carries no fallbackCipher.
		fromWire := NewMutableMessageBeforeAppend(msgProto.Payload, msgProto.Properties)
		require.Nil(t, FallbackCipherConfig(fromWire))
	})

	t.Run("CloneMutableMessage preserves, IntoImmutableMessage drops, EncryptMutableMessageForWAL clears on outbound only", func(t *testing.T) {
		resetCipher(t)
		c := newTestAESGCMCipher()
		RegisterCipher(c)

		body := sampleUpsertBody(4, 4)
		header := &UpsertMessageHeader{
			CollectionId: 902,
			Partitions:   []*PartitionSegmentAssignment{{PartitionId: 1, Rows: 4}},
		}
		orig, err := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(header).
			WithBody(body).
			WithFallbackCipher(&CipherConfig{EzID: 77, CollectionID: 902}).
			BuildMutable()
		require.NoError(t, err)
		orig = orig.WithTimeTick(10).WithLastConfirmedUseMessageID()
		plainBefore := append([]byte(nil), orig.Payload()...)

		// CloneMutableMessage preserves FallbackCipherConfig with an independent copy.
		cloned := CloneMutableMessage(orig)
		require.Equal(t, &CipherConfig{EzID: 77, CollectionID: 902}, FallbackCipherConfig(cloned))
		require.NotSame(t, messageParts(orig).fallbackCipher, messageParts(cloned).fallbackCipher)

		// IntoImmutableMessage drops fallbackCipher on the immutable message while leaving orig intact.
		imm := orig.IntoImmutableMessage(testMessageID("fb-imm-1"))
		require.Nil(t, imm.(*immutableMessageImpl).fallbackCipher)
		require.Equal(t, &CipherConfig{EzID: 77, CollectionID: 902}, FallbackCipherConfig(orig))
		require.NotContains(t, imm.IntoImmutableMessageProto().Properties, messageCipherHeader)

		// EncryptMutableMessageForWAL clears fallbackCipher on encrypted outbound while leaving orig plaintext + fallbackCipher intact.
		outbound, err := EncryptMutableMessageForWAL(orig, 77, 902)
		require.NoError(t, err)
		require.True(t, HasCipherHeader(outbound))
		require.Nil(t, messageParts(outbound).fallbackCipher)
		require.Nil(t, FallbackCipherConfig(outbound))
		require.False(t, HasCipherHeader(orig))
		require.Equal(t, plainBefore, orig.Payload())
		require.Equal(t, &CipherConfig{EzID: 77, CollectionID: 902}, FallbackCipherConfig(orig))
	})

	t.Run("validation and edge cases", func(t *testing.T) {
		resetCipher(t)
		c := newTestAESGCMCipher()
		RegisterCipher(c)

		require.Nil(t, FallbackCipherConfig(nil))

		// nil fallback config produces nil FallbackCipherConfig.
		plainMsg, err := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 903, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 903, NumRows: 1}).
			WithFallbackCipher(nil).
			BuildMutable()
		require.NoError(t, err)
		require.Nil(t, FallbackCipherConfig(plainMsg))

		// EzID <= 0 fails closed during build.
		_, err = NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 903, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 903, NumRows: 1}).
			WithFallbackCipher(&CipherConfig{EzID: 0, CollectionID: 903}).
			BuildMutable()
		require.ErrorIs(t, err, merr.ErrServiceInternal)

		// Non-cipher message type panics consistently with WithCipher.
		require.Panics(t, func() {
			_, _ = NewCreateCollectionMessageBuilderV1().
				WithVChannel("v1").
				WithHeader(&CreateCollectionMessageHeader{CollectionId: 903}).
				WithBody(&msgpb.CreateCollectionRequest{}).
				WithFallbackCipher(&CipherConfig{EzID: 7, CollectionID: 903}).
				BuildMutable()
		})

		// When WithCipher already encrypted the message (_ch set), fallbackCipher is not attached.
		encMsg, err := NewDeleteMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&DeleteMessageHeader{CollectionId: 903, Rows: 1}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 903, NumRows: 1}).
			WithCipher(&CipherConfig{EzID: 7, CollectionID: 903}).
			WithFallbackCipher(&CipherConfig{EzID: 7, CollectionID: 903}).
			BuildMutable()
		require.NoError(t, err)
		require.True(t, HasCipherHeader(encMsg))
		require.Nil(t, messageParts(encMsg).fallbackCipher)
		require.Nil(t, FallbackCipherConfig(encMsg))
	})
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
			msg, err := NewUpsertMessageBuilderV2().WithVChannel("v1").WithHeader(header).WithBody(body).BuildMutable()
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
			// Two-step WAL-boundary encryption acquiring a one-time encryptor per message.
			pre, err := EncryptBodyForWAL(msg, cfg.EzID, cfg.CollectionID)
			if err != nil {
				b.Fatal(err)
			}
			outbound, err := AssembleEncryptedWALMessage(msg, pre)
			if err != nil {
				b.Fatal(err)
			}
			_ = outbound.IntoMessageProto()
			// WAB holds encrypted immutable message with seeded plaintext cache -> 0 decrypt on live consumption.
			imm := outbound.WithTimeTick(1).WithLastConfirmedUseMessageID().IntoImmutableMessage(nil)
			CacheDecryptedPayload(imm, msg.Payload())
			if _, err := MustAsImmutableUpsertMessageV2(imm).Body(context.Background()); err != nil {
				b.Fatal(err)
			}
		}
	})
}
