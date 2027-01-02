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

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/errs"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type failoverCipherCall struct {
	ezID         int64
	collectionID int64
}

type failoverTestCipher struct {
	hook.Cipher
	mu      sync.Mutex
	aead    cipher.AEAD
	calls   []failoverCipherCall
	safeKey []byte
}

func (c *failoverTestCipher) Init(map[string]string) error     { return nil }
func (c *failoverTestCipher) GetUnsafeKey(int64, int64) []byte { return nil }
func (c *failoverTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	return c, nil
}

func (c *failoverTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.mu.Lock()
	c.calls = append(c.calls, failoverCipherCall{ezID: ezID, collectionID: collectionID})
	safeKey := append([]byte(nil), c.safeKey...)
	c.mu.Unlock()
	return c, safeKey, nil
}

func (c *failoverTestCipher) Encrypt(plain []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return c.aead.Seal(nonce, nonce, plain, nil), nil
}

func (c *failoverTestCipher) Decrypt(ciphertext []byte) ([]byte, error) {
	nonceSize := c.aead.NonceSize()
	return c.aead.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], nil)
}

func (c *failoverTestCipher) snapshotCalls() []failoverCipherCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]failoverCipherCall(nil), c.calls...)
}

func (c *failoverTestCipher) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = nil
}

func newFakeSNProducer(t *testing.T, serverID int64, walBoundaryCipher bool, failWithFenced bool, captured *[]*messagespb.Message, mu *sync.Mutex) producer.Producer {
	t.Helper()
	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
	recvCh := make(chan *streamingpb.ProduceResponse, 10)
	var closeOnce sync.Once
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
		resp, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return resp, nil
	})
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(pr *streamingpb.ProduceRequest) error {
		prod := pr.GetProduce()
		if prod == nil {
			return nil
		}
		mu.Lock()
		*captured = append(*captured, prod.GetMessage())
		mu.Unlock()
		if failWithFenced {
			recvCh <- &streamingpb.ProduceResponse{
				Response: &streamingpb.ProduceResponse_Produce{
					Produce: &streamingpb.ProduceMessageResponse{
						RequestId: prod.GetRequestId(),
						Response: &streamingpb.ProduceMessageResponse_Error{
							Error: &streamingpb.StreamingError{
								Code:  streamingpb.StreamingCode_STREAMING_CODE_CHANNEL_FENCED,
								Cause: "simulated rolling failover",
							},
						},
					},
				},
			}
			return nil
		}
		recvCh <- &streamingpb.ProduceResponse{
			Response: &streamingpb.ProduceResponse_Produce{
				Produce: &streamingpb.ProduceMessageResponse{
					RequestId: prod.GetRequestId(),
					Response: &streamingpb.ProduceMessageResponse_Result{
						Result: &streamingpb.ProduceMessageResponseResult{
							Id:              walimplstest.NewTestMessageID(prod.GetRequestId()).IntoProto(),
							LastConfirmedId: walimplstest.NewTestMessageID(prod.GetRequestId()).IntoProto(),
							Timetick:        100,
						},
					},
				},
			},
		}
		return nil
	})
	c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		closeOnce.Do(func() {
			recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
			close(recvCh)
		})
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
	p, err := producer.CreateProducer(context.Background(), &producer.ProducerOptions{
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: "test-pchannel", Term: serverID},
			Node:    types.StreamingNodeInfo{ServerID: serverID, Address: "localhost"},
		},
	}, c)
	require.NoError(t, err)
	return p
}

// TestResumableProducerFallbackCipherFailover verifies mixed-version failover
// in both directions:
//   - 3.1 SN (WalBoundaryCipher=true) -> old SN (WalBoundaryCipher=false):
//     retry encrypts on the wire without leaking plaintext.
//   - old SN (WalBoundaryCipher=false) -> 3.1 SN (WalBoundaryCipher=true):
//     retry sends plaintext without double-encrypting.
func TestResumableProducerFallbackCipherFailover(t *testing.T) {
	if os.Getenv("MILVUS_TEST_RESUMABLE_FALLBACK_CIPHER") == "" {
		exe, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestResumableProducerFallbackCipherFailover$", "-test.v") // #nosec G204 -- Re-exec current test binary with fixed filter.
		cmd.Env = append(os.Environ(), "MILVUS_TEST_RESUMABLE_FALLBACK_CIPHER=1")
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
	fixture := &failoverTestCipher{aead: aead, safeKey: []byte("failover-safe-key")}
	message.RegisterCipher(fixture)

	buildMsg := func(cfg *message.CipherConfig) message.MutableMessage {
		return message.NewInsertMessageBuilderV1().
			WithVChannel("test-pchannel_55v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: 55}).
			WithBody(&msgpb.InsertRequest{
				CollectionID:   55,
				CollectionName: "cmek_failover_coll",
				NumRows:        1,
			}).
			WithFallbackCipher(cfg).
			MustBuildMutable()
	}

	t.Run("capable_sn_to_legacy_sn_encrypts_on_retry", func(t *testing.T) {
		fixture.reset()
		var mu sync.Mutex
		var wireMsgs []*messagespb.Message
		attempt := 0
		rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			attempt++
			switch attempt {
			case 1:
				return newFakeSNProducer(t, 1, true, true, &wireMsgs, &mu), nil
			case 2:
				return newFakeSNProducer(t, 2, false, false, &wireMsgs, &mu), nil
			default:
				return nil, handler.ErrClientClosed
			}
		}, &ProducerOptions{PChannel: "test-pchannel"})
		defer rp.Close()

		cfg := &message.CipherConfig{EzID: 88, CollectionID: 55}
		msg := buildMsg(cfg)
		origPlaintext := append([]byte(nil), msg.Payload()...)

		res, err := rp.produceInternal(context.Background(), msg)
		require.NoError(t, err)
		require.NotNil(t, res)

		mu.Lock()
		captured := append([]*messagespb.Message(nil), wireMsgs...)
		mu.Unlock()
		require.Len(t, captured, 2)

		// Attempt 1 -> 3.1 SN (WalBoundaryCipher=true): sent plaintext without _ch.
		require.NotContains(t, captured[0].GetProperties(), "_ch")
		firstBody := message.NewMutableMessageBeforeAppend(captured[0].GetPayload(), captured[0].GetProperties()).Payload()
		require.Equal(t, origPlaintext, firstBody)

		// Attempt 2 -> old SN (WalBoundaryCipher=false): encrypted with _ch and valid CipherHeader.
		require.Contains(t, captured[1].GetProperties(), "_ch")
		ch := &messagespb.CipherHeader{}
		require.NoError(t, message.DecodeProto(captured[1].GetProperties()["_ch"], ch))
		require.Equal(t, int64(88), ch.GetEzId())
		require.Equal(t, int64(55), ch.GetCollectionId())
		require.Equal(t, []byte("failover-safe-key"), ch.GetSafeKey())

		propsWithoutCH := maps.Clone(captured[1].GetProperties())
		delete(propsWithoutCH, "_ch")
		cipherBody := message.NewMutableMessageBeforeAppend(captured[1].GetPayload(), propsWithoutCH).Payload()
		require.NotEqual(t, origPlaintext, cipherBody)
		decrypted, err := fixture.Decrypt(cipherBody)
		require.NoError(t, err)
		require.Equal(t, origPlaintext, decrypted)

		require.Equal(t, []failoverCipherCall{{ezID: 88, collectionID: 55}}, fixture.snapshotCalls())
		require.False(t, message.HasCipherHeader(msg))
		require.Equal(t, cfg, message.FallbackCipherConfig(msg))
	})

	t.Run("legacy_sn_to_capable_sn_sends_plaintext_without_double_encrypt", func(t *testing.T) {
		fixture.reset()
		var mu sync.Mutex
		var wireMsgs []*messagespb.Message
		attempt := 0
		rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			attempt++
			switch attempt {
			case 1:
				return newFakeSNProducer(t, 1, false, true, &wireMsgs, &mu), nil
			case 2:
				return newFakeSNProducer(t, 2, true, false, &wireMsgs, &mu), nil
			default:
				return nil, handler.ErrClientClosed
			}
		}, &ProducerOptions{PChannel: "test-pchannel"})
		defer rp.Close()

		cfg := &message.CipherConfig{EzID: 88, CollectionID: 55}
		msg := buildMsg(cfg)
		origPlaintext := append([]byte(nil), msg.Payload()...)

		res, err := rp.produceInternal(context.Background(), msg)
		require.NoError(t, err)
		require.NotNil(t, res)

		mu.Lock()
		captured := append([]*messagespb.Message(nil), wireMsgs...)
		mu.Unlock()
		require.Len(t, captured, 2)

		// Attempt 1 -> old SN (WalBoundaryCipher=false): encrypted with _ch.
		require.Contains(t, captured[0].GetProperties(), "_ch")
		ch := &messagespb.CipherHeader{}
		require.NoError(t, message.DecodeProto(captured[0].GetProperties()["_ch"], ch))
		require.Equal(t, int64(88), ch.GetEzId())
		require.Equal(t, int64(55), ch.GetCollectionId())

		// Attempt 2 -> 3.1 SN (WalBoundaryCipher=true): plaintext without _ch, no double-encrypt.
		require.NotContains(t, captured[1].GetProperties(), "_ch")
		secondBody := message.NewMutableMessageBeforeAppend(captured[1].GetPayload(), captured[1].GetProperties()).Payload()
		require.Equal(t, origPlaintext, secondBody)

		require.Equal(t, []failoverCipherCall{{ezID: 88, collectionID: 55}}, fixture.snapshotCalls())
		require.False(t, message.HasCipherHeader(msg))
		require.Equal(t, cfg, message.FallbackCipherConfig(msg))
	})

	t.Run("uncertain_attempt_then_unrecoverable_cipher_error_marks_outcome_unknown", func(t *testing.T) {
		fixture.reset()
		cipherErr := status.MarkAppendNotSubmitted(status.NewUnrecoverableError("kms key invalid"))
		p := mock_producer.NewMockProducer(t)
		first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, io.ErrUnexpectedEOF).Once()
		p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, cipherErr).Once().NotBefore(first)

		msg := buildMsg(&message.CipherConfig{EzID: 88, CollectionID: 55})
		_, err := casTestProducer(t, p).produceInternal(context.Background(), msg)
		require.Error(t, err)
		require.True(t, errors.Is(err, errs.ErrUnrecoverable))
		require.True(t, status.IsAppendOutcomeUnknown(err), "uncertain prior attempt must not be reported as definite failure: %v", err)
	})
}

func TestResumableProducerUnavailableRejection(t *testing.T) {
	buildInsert := func() message.MutableMessage {
		return message.NewInsertMessageBuilderV1().
			WithVChannel("test-pchannel_55v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: 55}).
			WithBody(&msgpb.InsertRequest{
				CollectionID:   55,
				CollectionName: "cmek_coll",
				NumRows:        1,
			}).
			MustBuildMutable()
	}

	sources := []struct {
		name string
		err  error
	}{
		{
			name: "wal_boundary",
			err:  status.NewUnavailableRejection("transient cipher error when encrypting message at WAL boundary: kms throttled"),
		},
		{
			name: "legacy_fallback",
			err:  status.MarkAppendNotSubmitted(status.NewUnavailableRejection("transient cipher error when encrypting message for legacy streamingnode: kms throttled")),
		},
	}

	for _, src := range sources {
		t.Run("first_attempt_"+src.name+"_projects_retriable_service_unavailable", func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			// Must stop immediately without retrying.
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, src.err).Once()

			_, err := casTestProducer(t, p).produceInternal(context.Background(), buildInsert())
			require.Error(t, err)
			require.True(t, errors.Is(err, errs.ErrUnrecoverable))
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.True(t, merr.IsRetryableErr(err))
			require.True(t, merr.Status(err).GetRetriable())
			require.False(t, status.IsAppendOutcomeUnknown(err))
			require.Contains(t, err.Error(), "kms throttled")
		})

		t.Run("uncertain_attempt_then_"+src.name+"_marks_outcome_unknown_non_retriable", func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, io.ErrUnexpectedEOF).Once()
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, src.err).Once().NotBefore(first)

			_, err := casTestProducer(t, p).produceInternal(context.Background(), buildInsert())
			require.Error(t, err)
			require.True(t, errors.Is(err, errs.ErrUnrecoverable))
			require.True(t, status.IsAppendOutcomeUnknown(err))
			require.False(t, merr.IsRetryableErr(err))
			require.False(t, merr.Status(err).GetRetriable())
			require.NotErrorIs(t, err, merr.ErrServiceUnavailable)
		})

		t.Run("local_cas_first_attempt_"+src.name+"_definite_rejection_retriable", func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, src.err).Once()

			_, err := casTestProducer(t, p).produceInternal(context.Background(), producerCASUpsert(t))
			require.Error(t, err)
			require.True(t, errors.Is(err, errs.ErrUnrecoverable))
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			require.True(t, merr.IsRetryableErr(err))
			require.True(t, merr.Status(err).GetRetriable())
			require.False(t, status.IsAppendOutcomeUnknown(err))
		})
	}
}
