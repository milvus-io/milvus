package producer

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"io"
	"maps"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type fallbackCipherCall struct {
	ezID         int64
	collectionID int64
}

type producerFallbackTestCipher struct {
	hook.Cipher
	mu         sync.Mutex
	aead       cipher.AEAD
	calls      []fallbackCipherCall
	getErr     error
	encryptErr error
	safeKey    []byte
}

func (c *producerFallbackTestCipher) Init(map[string]string) error { return nil }
func (c *producerFallbackTestCipher) GetUnsafeKey(int64, int64) []byte {
	return nil
}

func (c *producerFallbackTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.mu.Lock()
	c.calls = append(c.calls, fallbackCipherCall{ezID: ezID, collectionID: collectionID})
	err := c.getErr
	safeKey := append([]byte(nil), c.safeKey...)
	c.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	return c, safeKey, nil
}

func (c *producerFallbackTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	return c, nil
}

func (c *producerFallbackTestCipher) Encrypt(plain []byte) ([]byte, error) {
	c.mu.Lock()
	err := c.encryptErr
	aead := c.aead
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return aead.Seal(nonce, nonce, plain, nil), nil
}

func (c *producerFallbackTestCipher) Decrypt(ciphertext []byte) ([]byte, error) {
	c.mu.Lock()
	aead := c.aead
	c.mu.Unlock()
	nonceSize := aead.NonceSize()
	return aead.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], nil)
}

func (c *producerFallbackTestCipher) snapshotCalls() []fallbackCipherCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]fallbackCipherCall(nil), c.calls...)
}

func (c *producerFallbackTestCipher) reset(getErr, encryptErr error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = nil
	c.getErr = getErr
	c.encryptErr = encryptErr
}

func newTestProducerWithCapability(t *testing.T, walBoundaryCipher bool) (Producer, <-chan *streamingpb.ProduceRequest, func(reqID int64)) {
	t.Helper()
	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
	recvCh := make(chan *streamingpb.ProduceResponse, 10)
	sendCh := make(chan *streamingpb.ProduceRequest, 10)
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
		resp, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return resp, nil
	})
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(pr *streamingpb.ProduceRequest) error {
		if pr.GetProduce() != nil {
			sendCh <- pr
		}
		return nil
	})
	c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
		close(recvCh)
		return nil
	})

	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Create{
			Create: &streamingpb.CreateProducerResponse{
				WalName:           "test",
				WalBoundaryCipher: walBoundaryCipher,
			},
		},
	}
	opts := &ProducerOptions{
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: "test", Term: 1},
			Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
		},
	}
	p, err := CreateProducer(context.Background(), opts, c)
	require.NoError(t, err)
	t.Cleanup(func() { p.Close() })

	ack := func(reqID int64) {
		recvCh <- &streamingpb.ProduceResponse{
			Response: &streamingpb.ProduceResponse_Produce{
				Produce: &streamingpb.ProduceMessageResponse{
					RequestId: reqID,
					Response: &streamingpb.ProduceMessageResponse_Result{
						Result: &streamingpb.ProduceMessageResponseResult{
							Id:              walimplstest.NewTestMessageID(reqID).IntoProto(),
							LastConfirmedId: walimplstest.NewTestMessageID(reqID).IntoProto(),
						},
					},
				},
			},
		}
	}
	return p, sendCh, ack
}

func buildFallbackTestInsertMsg(t *testing.T, fallback *message.CipherConfig, preEncrypt *message.CipherConfig) message.MutableMessage {
	t.Helper()
	b := message.NewInsertMessageBuilderV1().
		WithVChannel("test_v0").
		WithHeader(&message.InsertMessageHeader{CollectionId: 42}).
		WithBody(&msgpb.InsertRequest{
			CollectionID:   42,
			CollectionName: "secret_collection",
			NumRows:        1,
		})
	if preEncrypt != nil {
		b.WithCipher(preEncrypt)
	}
	if fallback != nil {
		b.WithFallbackCipher(fallback)
	}
	return b.MustBuildMutable()
}

// TestProducerFallbackCipherMissingPlugin verifies fail-closed behavior when no
// cipher plugin is registered in the process and the target SN lacks WAL
// boundary cipher capability.
func TestProducerFallbackCipherMissingPlugin(t *testing.T) {
	if os.Getenv("MILVUS_TEST_PRODUCER_FALLBACK_NO_CIPHER") == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestProducerFallbackCipherMissingPlugin$", "-test.v") // #nosec G204 -- Re-exec current test binary with fixed filter.
		cmd.Env = append(os.Environ(), "MILVUS_TEST_PRODUCER_FALLBACK_NO_CIPHER=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}

	p, sendCh, _ := newTestProducerWithCapability(t, false)
	msg := buildFallbackTestInsertMsg(t, &message.CipherConfig{EzID: 77, CollectionID: 42}, nil)
	res, err := p.Append(context.Background(), msg)
	require.Nil(t, res)
	require.Error(t, err)
	require.True(t, status.IsAppendNotSubmitted(err))
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	require.False(t, merr.IsRetryableErr(err))
	require.False(t, merr.Status(err).GetRetriable())
	require.Empty(t, sendCh, "fail-closed must send zero messages to gRPC stream")
	require.False(t, message.HasCipherHeader(msg))
	require.Equal(t, &message.CipherConfig{EzID: 77, CollectionID: 42}, message.FallbackCipherConfig(msg))
}

// TestProducerFallbackCipher covers Option C2 capability negotiation on
// producerImpl.Append across legacy and modern StreamingNodes.
func TestProducerFallbackCipher(t *testing.T) {
	if os.Getenv("MILVUS_TEST_PRODUCER_FALLBACK_CIPHER") == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestProducerFallbackCipher$", "-test.v") // #nosec G204 -- Re-exec current test binary with fixed filter.
		cmd.Env = append(os.Environ(), "MILVUS_TEST_PRODUCER_FALLBACK_CIPHER=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}

	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	aead, err := cipher.NewGCM(block)
	require.NoError(t, err)
	fixture := &producerFallbackTestCipher{aead: aead, safeKey: []byte("edek-77-42")}
	message.RegisterCipher(fixture)

	t.Run("legacy_sn_encrypts_wire_keeps_caller_plaintext", func(t *testing.T) {
		fixture.reset(nil, nil)
		p, sendCh, ack := newTestProducerWithCapability(t, false)
		cfg := &message.CipherConfig{EzID: 77, CollectionID: 42}
		msg := buildFallbackTestInsertMsg(t, cfg, nil)
		origPlaintext := append([]byte(nil), msg.Payload()...)

		errCh := make(chan error, 1)
		go func() {
			_, err := p.Append(context.Background(), msg)
			errCh <- err
		}()

		req := <-sendCh
		wireMsg := req.GetProduce().GetMessage()
		require.Contains(t, wireMsg.GetProperties(), "_ch")
		ch := &messagespb.CipherHeader{}
		require.NoError(t, message.DecodeProto(wireMsg.GetProperties()["_ch"], ch))
		require.Equal(t, int64(77), ch.GetEzId())
		require.Equal(t, int64(42), ch.GetCollectionId())
		require.Equal(t, []byte("edek-77-42"), ch.GetSafeKey())

		propsWithoutCH := maps.Clone(wireMsg.GetProperties())
		delete(propsWithoutCH, "_ch")
		cipherBody := message.NewMutableMessageBeforeAppend(wireMsg.GetPayload(), propsWithoutCH).Payload()
		require.NotEqual(t, origPlaintext, cipherBody)
		decrypted, err := fixture.Decrypt(cipherBody)
		require.NoError(t, err)
		require.Equal(t, origPlaintext, decrypted)

		ack(req.GetProduce().GetRequestId())
		require.NoError(t, <-errCh)
		require.Equal(t, []fallbackCipherCall{{ezID: 77, collectionID: 42}}, fixture.snapshotCalls())

		// Caller's msg stays plaintext with FallbackCipherConfig intact for retries.
		require.False(t, message.HasCipherHeader(msg))
		require.Equal(t, cfg, message.FallbackCipherConfig(msg))
		require.Equal(t, origPlaintext, msg.Payload())
	})

	t.Run("capable_sn_sends_plaintext_with_zero_cipher_calls", func(t *testing.T) {
		fixture.reset(nil, nil)
		p, sendCh, ack := newTestProducerWithCapability(t, true)
		cfg := &message.CipherConfig{EzID: 77, CollectionID: 42}
		msg := buildFallbackTestInsertMsg(t, cfg, nil)
		origPlaintext := append([]byte(nil), msg.Payload()...)

		errCh := make(chan error, 1)
		go func() {
			_, err := p.Append(context.Background(), msg)
			errCh <- err
		}()

		req := <-sendCh
		wireMsg := req.GetProduce().GetMessage()
		require.NotContains(t, wireMsg.GetProperties(), "_ch")
		wireBody := message.NewMutableMessageBeforeAppend(wireMsg.GetPayload(), wireMsg.GetProperties()).Payload()
		require.Equal(t, origPlaintext, wireBody)

		ack(req.GetProduce().GetRequestId())
		require.NoError(t, <-errCh)
		require.Empty(t, fixture.snapshotCalls())
		require.False(t, message.HasCipherHeader(msg))
		require.Equal(t, cfg, message.FallbackCipherConfig(msg))
	})

	t.Run("legacy_sn_kms_and_encrypt_failures_fail_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name                   string
			getErr                 error
			encryptErr             error
			wantKMSCode            bool
			wantUnavailableRejCode bool
		}{
			{
				name:                   "kms_key_invalid",
				getErr:                 errors.Wrap(message.ErrKmsKeyInvalid, "revoked"),
				wantKMSCode:            true,
				wantUnavailableRejCode: false,
			},
			{
				name:                   "kms_key_invalid_joined_with_service_unavailable",
				getErr:                 errors.Join(merr.ErrServiceUnavailable, errors.Wrap(message.ErrKmsKeyInvalid, "revoked")),
				wantKMSCode:            true,
				wantUnavailableRejCode: false,
			},
			{
				name:                   "transient_get_encryptor_service_unavailable",
				getErr:                 merr.WrapErrServiceUnavailable("kms throttled"),
				wantKMSCode:            false,
				wantUnavailableRejCode: true,
			},
			{
				name:                   "transient_encrypt_service_unavailable",
				encryptErr:             merr.WrapErrServiceUnavailable("cipher failed"),
				wantKMSCode:            false,
				wantUnavailableRejCode: true,
			},
			{
				name:                   "permanent_encrypt_error",
				encryptErr:             errors.New("corrupt key material"),
				wantKMSCode:            false,
				wantUnavailableRejCode: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fixture.reset(tc.getErr, tc.encryptErr)
				p, sendCh, _ := newTestProducerWithCapability(t, false)
				cfg := &message.CipherConfig{EzID: 77, CollectionID: 42}
				msg := buildFallbackTestInsertMsg(t, cfg, nil)

				res, err := p.Append(context.Background(), msg)
				require.Nil(t, res)
				require.Error(t, err)
				require.True(t, status.IsAppendNotSubmitted(err))
				sErr := status.AsStreamingError(err)
				require.True(t, sErr.IsUnrecoverable())
				require.Equal(t, tc.wantUnavailableRejCode, sErr.IsUnavailableRejection())
				require.Equal(t, tc.wantKMSCode, message.IsKmsKeyInvalidError(err))
				require.False(t, merr.IsRetryableErr(err))
				require.False(t, merr.Status(err).GetRetriable())
				require.Empty(t, sendCh, "fail-closed must send zero messages to gRPC stream")
				require.False(t, message.HasCipherHeader(msg))
				require.Equal(t, cfg, message.FallbackCipherConfig(msg))
			})
		}
	})

	t.Run("legacy_sn_already_encrypted_message_not_double_encrypted", func(t *testing.T) {
		fixture.reset(nil, nil)
		cfg := &message.CipherConfig{EzID: 77, CollectionID: 42}
		msg := buildFallbackTestInsertMsg(t, cfg, cfg)
		require.True(t, message.HasCipherHeader(msg))
		require.Nil(t, message.FallbackCipherConfig(msg))
		origCH := msg.IntoMessageProto().GetProperties()["_ch"]
		origWirePayload := append([]byte(nil), msg.IntoMessageProto().GetPayload()...)

		// Reset call count after initial build so Append must trigger zero cipher calls.
		fixture.reset(nil, nil)
		p, sendCh, ack := newTestProducerWithCapability(t, false)

		errCh := make(chan error, 1)
		go func() {
			_, err := p.Append(context.Background(), msg)
			errCh <- err
		}()

		req := <-sendCh
		wireMsg := req.GetProduce().GetMessage()
		require.Equal(t, origCH, wireMsg.GetProperties()["_ch"])
		require.Equal(t, origWirePayload, wireMsg.GetPayload())

		ack(req.GetProduce().GetRequestId())
		require.NoError(t, <-errCh)
		require.Empty(t, fixture.snapshotCalls(), "already-encrypted message must not be double-encrypted")
	})

	t.Run("legacy_sn_plaintext_collection_sends_plaintext_without_cipher_calls", func(t *testing.T) {
		fixture.reset(nil, nil)
		p, sendCh, ack := newTestProducerWithCapability(t, false)
		msg := buildFallbackTestInsertMsg(t, nil, nil)
		require.Nil(t, message.FallbackCipherConfig(msg))
		origPlaintext := append([]byte(nil), msg.Payload()...)

		errCh := make(chan error, 1)
		go func() {
			_, err := p.Append(context.Background(), msg)
			errCh <- err
		}()

		req := <-sendCh
		wireMsg := req.GetProduce().GetMessage()
		require.NotContains(t, wireMsg.GetProperties(), "_ch")
		wireBody := message.NewMutableMessageBeforeAppend(wireMsg.GetPayload(), wireMsg.GetProperties()).Payload()
		require.Equal(t, origPlaintext, wireBody)

		ack(req.GetProduce().GetRequestId())
		require.NoError(t, <-errCh)
		require.Empty(t, fixture.snapshotCalls())
	})

	t.Run("legacy_sn_ctx_canceled_during_fallback_encrypt_returns_not_submitted", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		p, sendCh, _ := newTestProducerWithCapability(t, false)
		cfg := &message.CipherConfig{EzID: 77, CollectionID: 42}
		msg := buildFallbackTestInsertMsg(t, cfg, nil)

		origGetCipher := mockey.Mock(message.EncryptMutableMessageForWAL).To(func(m message.MutableMessage, ezID, collID int64) (message.MutableMessage, error) {
			cancel()
			return m, nil
		}).Build()
		defer origGetCipher.UnPatch()

		res, err := p.Append(ctx, msg)
		require.Nil(t, res)
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, status.IsAppendNotSubmitted(err))
		require.Empty(t, sendCh, "canceled context after fallback encrypt must not enqueue into sendLoop")
	})
}
