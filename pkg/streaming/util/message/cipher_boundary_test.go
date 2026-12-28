package message

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

type boundaryTestMessageID int64

func (id boundaryTestMessageID) WALName() WALName     { return WALNameRocksmq }
func (id boundaryTestMessageID) LT(o MessageID) bool  { return id < o.(boundaryTestMessageID) }
func (id boundaryTestMessageID) LTE(o MessageID) bool { return id <= o.(boundaryTestMessageID) }
func (id boundaryTestMessageID) EQ(o MessageID) bool  { return id == o.(boundaryTestMessageID) }
func (id boundaryTestMessageID) Marshal() string      { return EncodeInt64(int64(id)) }
func (id boundaryTestMessageID) String() string       { return EncodeInt64(int64(id)) }
func (id boundaryTestMessageID) IntoProto() *commonpb.MessageID {
	return &commonpb.MessageID{WALName: commonpb.WALName(WALNameRocksmq), Id: id.Marshal()}
}

type testAESBox struct {
	key []byte
}

func (b testAESBox) Encrypt(plain []byte) ([]byte, error) {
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

func (b testAESBox) Decrypt(ciphertext []byte) ([]byte, error) {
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

type aliasingEncryptor struct{}

func (aliasingEncryptor) Encrypt(plain []byte) ([]byte, error) {
	return plain, nil
}

type failingEncryptor struct {
	err error
}

func (f failingEncryptor) Encrypt([]byte) ([]byte, error) {
	return nil, f.err
}

func newBoundaryTestInsertMsg(t *testing.T, collID int64) MutableMessage {
	t.Helper()
	msg, err := NewInsertMessageBuilderV1().
		WithVChannel("p0_1v0").
		WithHeader(&InsertMessageHeader{
			CollectionId: collID,
			Partitions: []*PartitionSegmentAssignment{
				{PartitionId: 10, Rows: 2},
			},
		}).
		WithBody(&msgpb.InsertRequest{
			CollectionID: collID,
			NumRows:      2,
			RowIDs:       []int64{101, 102},
		}).
		BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func newBoundaryTestDeleteMsg(t *testing.T, collID int64) MutableMessage {
	t.Helper()
	msg, err := NewDeleteMessageBuilderV1().
		WithVChannel("p0_1v0").
		WithHeader(&DeleteMessageHeader{
			CollectionId: collID,
			Rows:         2,
		}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: collID,
			NumRows:      2,
			Timestamps:   []uint64{10, 20},
		}).
		BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(200).WithLastConfirmedUseMessageID()
}

func TestHasCipherAndHelpers(t *testing.T) {
	resetCipher(t)
	require.False(t, HasCipher())
	require.False(t, HasCipherHeader(nil))
	require.True(t, IsKmsKeyInvalidError(ErrKmsKeyInvalid))
	require.False(t, IsKmsKeyInvalidError(errors.New("other")))

	RegisterCipher(&mockCipher{})
	require.True(t, HasCipher())
}

func TestTwoStepEncryptBodyAndAssembleWALMessage(t *testing.T) {
	resetCipher(t)
	box := testAESBox{key: bytes.Repeat([]byte{0x33}, 32)}
	encryptorCalls := 0
	decryptorCalls := 0
	RegisterCipher(&mockCipher{
		getEncryptorFunc: func(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
			encryptorCalls++
			return box, []byte("safe-key-v1"), nil
		},
		getDecryptorFunc: func(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
			decryptorCalls++
			require.Equal(t, int64(55), ezID)
			require.Equal(t, int64(777), collectionID)
			require.Equal(t, []byte("safe-key-v1"), safeKey)
			return box, nil
		},
	})

	t.Run("header and property mutations between EncryptBodyForWAL and AssembleEncryptedWALMessage", func(t *testing.T) {
		msg := newBoundaryTestInsertMsg(t, 777)
		origPlaintext := append([]byte(nil), msg.Payload()...)
		origBody := MustAsMutableInsertMessageV1(msg).MustBody()

		pre, err := EncryptBodyForWAL(msg, 55, 777)
		require.NoError(t, err)
		require.NotNil(t, pre)
		require.Equal(t, 1, encryptorCalls)

		// Original message must remain plaintext and unmodified.
		require.False(t, HasCipherHeader(msg))
		require.Equal(t, origPlaintext, msg.Payload())
		require.Equal(t, 0, decryptorCalls)

		// Simulate shard_interceptor OverwriteHeader (segment assignment) and
		// property updates between EncryptBodyForWAL and AssembleEncryptedWALMessage.
		insertMsg := MustAsMutableInsertMessageV1(msg)
		h := insertMsg.Header()
		h.Partitions[0].SegmentAssignment = &SegmentAssignment{SegmentId: 9001}
		insertMsg.OverwriteHeader(h)
		msg = msg.WithWALTerm(7).WithTimeTick(12345)

		outbound, err := AssembleEncryptedWALMessage(msg, pre)
		require.NoError(t, err)
		require.NotNil(t, outbound)
		require.Equal(t, 1, encryptorCalls, "AssembleEncryptedWALMessage must not acquire another encryptor")

		// Original message stays plaintext without _ch; outbound carries _ch + updated header + ciphertext.
		require.False(t, HasCipherHeader(msg))
		require.True(t, HasCipherHeader(outbound))
		require.Equal(t, uint64(12345), outbound.TimeTick())
		require.EqualValues(t, 9001, MustAsMutableInsertMessageV1(outbound).Header().GetPartitions()[0].GetSegmentAssignment().GetSegmentId())

		wire := outbound.IntoMessageProto()
		require.NotEqual(t, origPlaintext, wire.GetPayload())
		require.False(t, slicesOverlap(wire.GetPayload(), msg.IntoMessageProto().GetPayload()))
		require.Equal(t, len(wire.GetPayload()), cap(wire.GetPayload()))

		// CipherHeader carries accurate PayloadBytes for EstimateSize.
		ch := &messagespb.CipherHeader{}
		require.NoError(t, DecodeProto(wire.GetProperties()[messageCipherHeader], ch))
		require.Equal(t, int64(55), ch.GetEzId())
		require.Equal(t, int64(777), ch.GetCollectionId())
		require.Equal(t, int64(len(origPlaintext)), ch.GetPayloadBytes())

		// Round-trip decrypt via ImmutableMessage.
		imm := outbound.IntoImmutableMessage(boundaryTestMessageID(1))
		decodedPayload, err := DecodePayload(context.Background(), imm)
		require.NoError(t, err)
		require.Equal(t, origPlaintext, decodedPayload)
		gotBody, err := MustAsImmutableInsertMessageV1(imm).Body()
		require.NoError(t, err)
		require.True(t, proto.Equal(origBody, gotBody))
	})

	t.Run("mutating body between EncryptBodyForWAL and AssembleEncryptedWALMessage fails closed", func(t *testing.T) {
		msg := newBoundaryTestInsertMsg(t, 777)
		pre, err := EncryptBodyForWAL(msg, 55, 777)
		require.NoError(t, err)

		// OverwriteBody replaces payload slice -> guard must fail closed.
		MustAsMutableInsertMessageV1(msg).OverwriteBody(&msgpb.InsertRequest{
			CollectionID: 777,
			NumRows:      3,
			RowIDs:       []int64{1, 2, 3},
		})
		outbound, err := AssembleEncryptedWALMessage(msg, pre)
		require.Error(t, err)
		require.ErrorContains(t, err, "mutated after WAL pre-encryption")
		require.Nil(t, outbound)

		// Passing a different message instance must also fail closed.
		other := newBoundaryTestInsertMsg(t, 777)
		outbound, err = AssembleEncryptedWALMessage(other, pre)
		require.Error(t, err)
		require.ErrorContains(t, err, "mutated after WAL pre-encryption")
		require.Nil(t, outbound)
	})

	t.Run("EncryptMutableMessageForWAL round-trips Delete message", func(t *testing.T) {
		msg := newBoundaryTestDeleteMsg(t, 777)
		origBody := MustAsMutableDeleteMessageV1(msg).MustBody()

		outbound, err := EncryptMutableMessageForWAL(msg, 55, 777)
		require.NoError(t, err)
		require.True(t, HasCipherHeader(outbound))
		require.False(t, HasCipherHeader(msg))

		imm := outbound.IntoImmutableMessage(boundaryTestMessageID(2))
		gotBody, err := MustAsImmutableDeleteMessageV1(imm).Body()
		require.NoError(t, err)
		require.True(t, proto.Equal(origBody, gotBody))
	})

	t.Run("aliasing encryptor output is copied so outbound owns its buffer", func(t *testing.T) {
		resetCipher(t)
		RegisterCipher(&mockCipher{
			getEncryptorFunc: func(int64, int64) (hook.Encryptor, []byte, error) {
				return aliasingEncryptor{}, []byte("sk"), nil
			},
		})

		msg := newBoundaryTestInsertMsg(t, 777)
		outbound, err := EncryptMutableMessageForWAL(msg, 55, 777)
		require.NoError(t, err)
		require.False(t, slicesOverlap(outbound.IntoMessageProto().GetPayload(), msg.IntoMessageProto().GetPayload()))
		require.Equal(t, len(outbound.IntoMessageProto().GetPayload()), cap(outbound.IntoMessageProto().GetPayload()))
	})

	t.Run("validation and error paths fail closed", func(t *testing.T) {
		resetCipher(t)
		msg := newBoundaryTestInsertMsg(t, 777)

		// Unregistered cipher fails closed.
		_, err := EncryptBodyForWAL(msg, 55, 777)
		require.ErrorContains(t, err, "cipher not registered")

		// Invalid arguments.
		_, err = EncryptBodyForWAL(nil, 55, 777)
		require.Error(t, err)
		_, err = EncryptBodyForWAL(msg, 0, 777)
		require.Error(t, err)
		_, err = EncryptBodyForWAL(msg, -1, 777)
		require.Error(t, err)
		_, err = AssembleEncryptedWALMessage(nil, &PreEncryptedWALBody{encodedCipherHeader: "x"})
		require.Error(t, err)
		_, err = AssembleEncryptedWALMessage(msg, nil)
		require.Error(t, err)
		_, err = AssembleEncryptedWALMessage(msg, &PreEncryptedWALBody{})
		require.Error(t, err)

		// Non-cipher-enabled message type fails closed.
		ddl := NewDropCollectionMessageBuilderV1().
			WithVChannel("p0_1v0").
			WithHeader(&DropCollectionMessageHeader{CollectionId: 777}).
			WithBody(&msgpb.DropCollectionRequest{}).
			MustBuildMutable()
		_, err = EncryptBodyForWAL(ddl, 55, 777)
		require.ErrorContains(t, err, "cannot enable cipher")
		_, err = AssembleEncryptedWALMessage(ddl, &PreEncryptedWALBody{encodedCipherHeader: "x"})
		require.ErrorContains(t, err, "cannot enable cipher")

		// Nil encryptor fails closed.
		RegisterCipher(&mockCipher{
			getEncryptorFunc: func(int64, int64) (hook.Encryptor, []byte, error) {
				return nil, []byte("sk"), nil
			},
		})
		_, err = EncryptBodyForWAL(msg, 55, 777)
		require.ErrorContains(t, err, "nil encryptor")

		// Encrypt error propagates.
		resetCipher(t)
		encErr := errors.New("encrypt boom")
		RegisterCipher(&mockCipher{
			getEncryptorFunc: func(int64, int64) (hook.Encryptor, []byte, error) {
				return failingEncryptor{err: encErr}, []byte("sk"), nil
			},
		})
		_, err = EncryptBodyForWAL(msg, 55, 777)
		require.ErrorIs(t, err, encErr)

		// Message already carrying _ch fails closed on both steps.
		resetCipher(t)
		RegisterCipher(&mockCipher{
			getEncryptorFunc: func(int64, int64) (hook.Encryptor, []byte, error) {
				return box, []byte("sk"), nil
			},
		})
		encrypted, err := EncryptMutableMessageForWAL(msg, 55, 777)
		require.NoError(t, err)
		_, err = EncryptBodyForWAL(encrypted, 55, 777)
		require.ErrorContains(t, err, "already carries cipher header")
		_, err = AssembleEncryptedWALMessage(encrypted, &PreEncryptedWALBody{encodedCipherHeader: "x"})
		require.ErrorContains(t, err, "already carries cipher header")
	})
}
