package message

import (
	"bytes"
	"context"
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestPartialUpdateCASPropertyRoundTrip(t *testing.T) {
	meta := validPartialUpdateCAS()
	msg := newPartialUpdateCASTestUpsertWithMeta(t, meta)

	got, err := partialUpdateCASOfUpsert(t.Context(), msg)
	require.NoError(t, err)
	require.True(t, proto.Equal(meta, got))
	require.True(t, HasPartialUpdateCAS(msg))
}

func TestPartialUpdateCASMetadataStoredInUpsertBody(t *testing.T) {
	meta := validPartialUpdateCAS()
	builder := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 10}).
		WithBody(&UpsertMessageBody{})
	require.NoError(t, builder.AddPartialUpdateCAS(meta))
	msg := builder.MustBuildMutable()

	marker, ok := msg.Properties().Get(messagePartialUpdateCAS)
	require.True(t, ok)
	require.Empty(t, marker)

	upsertMsg, err := AsMutableUpsertMessageV2(msg)
	require.NoError(t, err)
	body, err := upsertMsg.Body(context.Background())
	require.NoError(t, err)
	require.True(t, proto.Equal(meta, body.GetPartialUpdateCas()))
}

func TestPartialUpdateCASBuilderEncryptsMetadataWithBody(t *testing.T) {
	resetCipher(t)
	RegisterCipher(partialUpdateCASTestCipher{})

	meta := validPartialUpdateCAS()
	body := &UpsertMessageBody{}
	builder := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 10}).
		WithBody(body)
	require.NoError(t, builder.AddPartialUpdateCAS(meta))
	plainBody, err := proto.Marshal(body)
	require.NoError(t, err)
	plainMeta, err := proto.Marshal(meta)
	require.NoError(t, err)

	msg, err := builder.
		WithCipher(&CipherConfig{EzID: 1, CollectionID: 10}).
		BuildMutable()
	require.NoError(t, err)
	rawPayload := msg.IntoMessageProto().GetPayload()
	require.NotEqual(t, plainBody, rawPayload)
	require.False(t, bytes.Contains(rawPayload, plainMeta))

	got, err := partialUpdateCASOfUpsert(t.Context(), msg)
	require.NoError(t, err)
	require.True(t, proto.Equal(meta, got))
}

func TestMarkPartialUpdateCASCommit(t *testing.T) {
	commit := NewCommitTxnMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&CommitTxnMessageHeader{}).
		WithBody(&CommitTxnMessageBody{}).
		MustBuildMutable()

	require.NoError(t, MarkPartialUpdateCASCommit(commit))
	require.True(t, HasPartialUpdateCAS(commit))
	marker, ok := commit.Properties().Get(messagePartialUpdateCAS)
	require.True(t, ok)
	require.Empty(t, marker)

	require.Error(t, MarkPartialUpdateCASCommit(newPartialUpdateCASTestUpsert()))
	require.Error(t, MarkPartialUpdateCASCommit(nil))
}

func TestPartialUpdateCASDefensiveErrors(t *testing.T) {
	t.Run("invalid builder metadata", func(t *testing.T) {
		builder := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&UpsertMessageHeader{CollectionId: 10}).
			WithBody(&UpsertMessageBody{})
		require.Error(t, builder.AddPartialUpdateCAS(&messagespb.PartialUpdateCAS{ReadTs: 100}))
	})

	t.Run("insert v1 builder rejected", func(t *testing.T) {
		builder := NewInsertMessageBuilderV1().
			WithVChannel("v1").
			WithHeader(&InsertMessageHeader{CollectionId: 10}).
			WithBody(&msgpb.InsertRequest{Base: &commonpb.MsgBase{}})
		require.Error(t, builder.AddPartialUpdateCAS(validPartialUpdateCAS()))
	})

	t.Run("non upsert builder", func(t *testing.T) {
		builder := NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&CommitTxnMessageHeader{}).
			WithBody(&CommitTxnMessageBody{})
		require.Error(t, builder.AddPartialUpdateCAS(validPartialUpdateCAS()))
	})

	t.Run("nil upsert body", func(t *testing.T) {
		builder := NewUpsertMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&UpsertMessageHeader{CollectionId: 10})
		require.Error(t, builder.AddPartialUpdateCAS(validPartialUpdateCAS()))
	})

	t.Run("commit without property setter", func(t *testing.T) {
		commit := NewCommitTxnMessageBuilderV2().
			WithVChannel("v1").
			WithHeader(&CommitTxnMessageHeader{}).
			WithBody(&CommitTxnMessageBody{}).
			MustBuildMutable()
		wrappedCommit := struct{ MutableMessage }{commit}
		require.Error(t, MarkPartialUpdateCASCommit(wrappedCommit))
	})
}

func TestPartialUpdateCASPropertyMissing(t *testing.T) {
	msg := newPartialUpdateCASTestUpsert()

	got, err := partialUpdateCASOfUpsert(t.Context(), msg)
	require.NoError(t, err)
	require.Nil(t, got)
	require.False(t, HasPartialUpdateCAS(msg))
}

func TestPartialUpdateCASPropertyIncomplete(t *testing.T) {
	builder := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 10}).
		WithBody(&UpsertMessageBody{})
	err := builder.AddPartialUpdateCAS(&messagespb.PartialUpdateCAS{ReadTs: 100})
	require.Error(t, err)

	invalid := validPartialUpdateCAS()
	invalid.ObservedPchannelTerm = -1
	err = builder.AddPartialUpdateCAS(invalid)
	require.Error(t, err)
}

func TestPartialUpdateCASPropertyNilMeta(t *testing.T) {
	builder := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 10}).
		WithBody(&UpsertMessageBody{})
	err := builder.AddPartialUpdateCAS(nil)
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPartialUpdateCASPropertyValidation(t *testing.T) {
	tests := []struct {
		name    string
		meta    func() *messagespb.PartialUpdateCAS
		wantErr bool
	}{
		{
			name: "zero_read_ts",
			meta: func() *messagespb.PartialUpdateCAS {
				meta := validPartialUpdateCAS()
				meta.ReadTs = 0
				return meta
			},
			wantErr: true,
		},
		{
			name: "zero_observed_term",
			meta: func() *messagespb.PartialUpdateCAS {
				meta := validPartialUpdateCAS()
				meta.ObservedPchannelTerm = 0
				return meta
			},
			wantErr: true,
		},
		{
			name: "valid_attempt_proof",
			meta: validPartialUpdateCAS,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := NewUpsertMessageBuilderV2().
				WithVChannel("v1").
				WithHeader(&UpsertMessageHeader{CollectionId: 10}).
				WithBody(&UpsertMessageBody{})
			err := builder.AddPartialUpdateCAS(test.meta())
			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestPartialUpdateCASPropertyImmutableExtraction(t *testing.T) {
	meta := validPartialUpdateCAS()
	msg := newPartialUpdateCASTestUpsertWithMeta(t, meta)
	immutable := msg.IntoImmutableMessage(nil)

	got, err := partialUpdateCASOfUpsert(t.Context(), immutable)
	require.NoError(t, err)
	require.True(t, proto.Equal(meta, got))
	require.True(t, HasPartialUpdateCAS(immutable))
}

func TestDecodeLegacyPartialUpdateCASMetadata(t *testing.T) {
	meta := validPartialUpdateCAS()
	encoded, err := EncodeProto(meta)
	require.NoError(t, err)
	got, err := DecodePartialUpdateCASMetadata(encoded)
	require.NoError(t, err)
	require.True(t, proto.Equal(meta, got))

	t.Run("malformed base64", func(t *testing.T) {
		got, err := DecodePartialUpdateCASMetadata("not-base64")
		require.Error(t, err)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, got)
	})

	t.Run("invalid proto wire", func(t *testing.T) {
		got, err := DecodePartialUpdateCASMetadata(base64.StdEncoding.EncodeToString([]byte{0xff, 0xff, 0xff}))
		require.Error(t, err)
		require.Nil(t, got)
	})

	t.Run("semantically invalid", func(t *testing.T) {
		bad, err := EncodeProto(&messagespb.PartialUpdateCAS{ReadTs: 100})
		require.NoError(t, err)
		got, err := DecodePartialUpdateCASMetadata(bad)
		require.Error(t, err)
		require.Nil(t, got)
	})
}

func partialUpdateCASOfUpsert(ctx context.Context, msg BasicMessage) (*messagespb.PartialUpdateCAS, error) {
	if !HasPartialUpdateCAS(msg) {
		return nil, nil
	}
	projection, err := ReadInsertOrUpsertProjection(ctx, msg)
	if err != nil {
		return nil, err
	}
	return projection.GetPartialUpdateCas(), ValidatePartialUpdateCAS(projection.GetPartialUpdateCas())
}

func newPartialUpdateCASTestUpsert() MutableMessage {
	return NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 10}).
		WithBody(&UpsertMessageBody{}).
		MustBuildMutable()
}

func newPartialUpdateCASTestUpsertWithMeta(t *testing.T, meta *messagespb.PartialUpdateCAS) MutableMessage {
	t.Helper()
	builder := NewUpsertMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&UpsertMessageHeader{CollectionId: 10}).
		WithBody(&UpsertMessageBody{})
	require.NoError(t, builder.AddPartialUpdateCAS(meta))
	return builder.MustBuildMutable()
}

func validPartialUpdateCAS() *messagespb.PartialUpdateCAS {
	return &messagespb.PartialUpdateCAS{
		ReadTs:               100,
		ObservedPchannelTerm: 2,
	}
}

type partialUpdateCASTestCipher struct{}

func (partialUpdateCASTestCipher) Init(map[string]string) error {
	return nil
}

func (partialUpdateCASTestCipher) GetEncryptor(int64, int64) (hook.Encryptor, []byte, error) {
	return partialUpdateCASTestCryptor{}, []byte("safe-key"), nil
}

func (partialUpdateCASTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	return partialUpdateCASTestCryptor{}, nil
}

func (partialUpdateCASTestCipher) GetUnsafeKey(int64, int64) []byte {
	return nil
}

type partialUpdateCASTestCryptor struct{}

func (partialUpdateCASTestCryptor) Encrypt(plainText []byte) ([]byte, error) {
	return partialUpdateCASTestXOR(plainText), nil
}

func (partialUpdateCASTestCryptor) Decrypt(cipherText []byte) ([]byte, error) {
	return partialUpdateCASTestXOR(cipherText), nil
}

func partialUpdateCASTestXOR(input []byte) []byte {
	output := make([]byte, len(input))
	for i, value := range input {
		output[i] = value ^ 0xff
	}
	return output
}
