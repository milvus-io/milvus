package message

import (
	"context"
	"net"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestDecryptPayloadRetry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stage     string
		immutable bool
	}{
		{name: "mutable/get decryptor transient", stage: "get decryptor", immutable: false},
		{name: "mutable/decrypt transient", stage: "decrypt", immutable: false},
		{name: "immutable/get decryptor any error", stage: "get decryptor", immutable: true},
		{name: "immutable/decrypt transient", stage: "decrypt", immutable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				isolatedProjectionCache(t)
				getCipher := mockey.Mock(getCipher).Return(&mockCipher{}, nil).Build()
				defer getCipher.UnPatch()
				// Exercise one backoff sequence across different transient failures.
				failures := []error{
					ErrKmsKeyInvalid, status.Error(codes.Unavailable, "KMS unavailable"),
					merr.ErrServiceUnavailable, context.DeadlineExceeded,
					syscall.ECONNRESET, status.Error(codes.ResourceExhausted, "KMS throttled"),
					ErrKmsKeyInvalid,
				}
				if tc.stage == "get decryptor" && tc.immutable {
					// ImmutableMessage (committed WAL read path) must retry arbitrary plugin
					// errors (e.g. IAM revocation, etcd reload failures, Tink keyset lag)
					// that cross the Go plugin boundary until recovery or ctx.Done().
					failures = []error{
						ErrKmsKeyInvalid,
						errors.New("kms failed to decrypt: AccessDeniedException"),
						errors.New("ezk reload failed, ezID=1, err=etcd unavailable"),
						errors.New("ezk not found for ezID=1"),
						status.Error(codes.Unavailable, "KMS unavailable"),
						syscall.ECONNRESET,
						ErrKmsKeyInvalid,
					}
				}
				var attempts []time.Time
				nextError := func() error {
					attempts = append(attempts, time.Now())
					if len(attempts) <= len(failures) {
						return failures[len(attempts)-1]
					}
					return nil
				}
				getDecryptor := mockey.Mock((*mockCipher).GetDecryptor).To(func(_ *mockCipher, ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
					require.EqualValues(t, 1, ezID)
					require.EqualValues(t, 10, collectionID)
					require.Equal(t, []byte("safe-key"), safeKey)
					if tc.stage == "get decryptor" {
						if err := nextError(); err != nil {
							return nil, err
						}
					}
					return &mockDecryptor{}, nil
				}).Build()
				defer getDecryptor.UnPatch()
				decrypt := mockey.Mock((*mockDecryptor).Decrypt).To(func(_ *mockDecryptor, payload []byte) ([]byte, error) {
					require.Equal(t, []byte("ciphertext"), payload)
					if tc.stage == "decrypt" {
						if err := nextError(); err != nil {
							return []byte("partial result"), err
						}
					}
					return []byte("plaintext"), nil
				}).Build()
				defer decrypt.UnPatch()
				header, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 10, SafeKey: []byte("safe-key")})
				require.NoError(t, err)
				var decoded []byte
				if tc.immutable {
					imm := NewImmutableMesasge(testMessageID("1"), []byte("ciphertext"), map[string]string{messageCipherHeader: header}).(*immutableMessageImpl)
					decoded, err = imm.decodePayload(context.Background())
				} else {
					msg := &messageImpl{bodyBytes: []byte("ciphertext"), properties: propertiesImpl{messageCipherHeader: header}}
					decoded, err = msg.decodePayload(context.Background())
				}
				require.NoError(t, err)
				require.Equal(t, []byte("plaintext"), decoded)
				require.Equal(t, 8, getDecryptor.Times(), "each retry must reacquire the decryptor")
				require.Len(t, attempts, 8)
				for i, delay := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 3 * time.Second, 3 * time.Second} {
					require.Equal(t, delay, attempts[i+1].Sub(attempts[i]))
				}
			})
		})
	}
}

func TestGetDecryptorRetryPolicySplitMutableVsImmutable(t *testing.T) {
	permanentErrors := []struct {
		name string
		err  error
	}{
		{name: "key not found", err: errors.New("ezk not found for ezID=1")},
		{name: "invalid key", err: errors.New("invalid key format")},
		{name: "permission denied grpc", err: status.Error(codes.PermissionDenied, "AccessDeniedException")},
		{name: "permission denied plugin string", err: errors.New("kms failed to decrypt: AccessDeniedException")},
		{name: "permanent milvus error", err: merr.ErrParameterInvalid},
	}

	header, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 10, SafeKey: []byte("safe-key")})
	require.NoError(t, err)

	for _, tc := range permanentErrors {
		t.Run("mutable fails fast/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				resetCipher(t)
				calls := 0
				RegisterCipher(&mockCipher{
					getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
						calls++
						return nil, tc.err
					},
				})
				msg := &messageImpl{
					bodyBytes:  []byte("ciphertext"),
					properties: propertiesImpl{messageCipherHeader: header},
				}
				// Even under context.WithoutCancel (as in WAL Append interceptors), MutableMessage
				// must fail fast on permanent GetDecryptor errors without retrying or hanging.
				_, decodeErr := msg.decodePayload(context.WithoutCancel(context.Background()))
				require.ErrorIs(t, decodeErr, tc.err)
				require.Equal(t, 1, calls)
			})
		})

		t.Run("immutable keeps retrying until ctx done/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				isolatedProjectionCache(t)
				resetCipher(t)
				calls := 0
				RegisterCipher(&mockCipher{
					getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
						calls++
						return nil, tc.err
					},
				})
				imm := NewImmutableMesasge(testMessageID("1"), []byte("ciphertext"), map[string]string{messageCipherHeader: header}).(*immutableMessageImpl)
				ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
				defer cancel()
				_, decodeErr := imm.decodePayload(ctx)
				require.ErrorIs(t, decodeErr, context.DeadlineExceeded)
				// Attempt 1 at 0ms, backoff 100ms -> attempt 2 at 100ms, backoff 200ms -> attempt 3 at 300ms.
				require.Equal(t, 3, calls)
			})
		})
	}
}

func TestDecryptPayloadRetryCancellation(t *testing.T) {
	for _, stage := range []string{"get decryptor", "decrypt"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				getCipher := mockey.Mock(getCipher).Return(&mockCipher{}, nil).Build()
				defer getCipher.UnPatch()
				getDecryptor := mockey.Mock((*mockCipher).GetDecryptor).To(func(_ *mockCipher, _, _ int64, _ []byte) (hook.Decryptor, error) {
					if stage == "get decryptor" {
						return nil, merr.ErrServiceUnavailable
					}
					return &mockDecryptor{}, nil
				}).Build()
				defer getDecryptor.UnPatch()
				decrypt := mockey.Mock((*mockDecryptor).Decrypt).Return(nil, merr.ErrServiceUnavailable).Build()
				defer decrypt.UnPatch()
				ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
				defer cancel()
				_, err := decryptPayloadWithRetry(ctx, 1, 10, nil, nil, false)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 2, getDecryptor.Times())
			})
		})
	}
}

func TestDecryptPayloadCanceledBeforeDecrypt(t *testing.T) {
	getCipher := mockey.Mock(getCipher).Return(&mockCipher{}, nil).Build()
	defer getCipher.UnPatch()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	getDecryptor := mockey.Mock((*mockCipher).GetDecryptor).To(func(_ *mockCipher, _, _ int64, _ []byte) (hook.Decryptor, error) {
		cancel()
		return &mockDecryptor{}, nil
	}).Build()
	defer getDecryptor.UnPatch()
	decrypt := mockey.Mock((*mockDecryptor).Decrypt).Return([]byte("plaintext"), nil).Build()
	defer decrypt.UnPatch()
	_, err := decryptPayloadWithRetry(ctx, 1, 10, nil, nil, false)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, decrypt.Times())
	_, err = decryptPayloadWithRetry(ctx, 1, 10, nil, nil, false)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, getDecryptor.Times(), "an already canceled caller must not invoke the plugin")
}

func TestCipherRetryClassification(t *testing.T) {
	for _, test := range []struct {
		name  string
		err   error
		retry bool
	}{
		{"nil", nil, false},
		{"unknown", errors.New("cipher: message authentication failed"), false},
		{"canceled", context.Canceled, false},
		{"permanent milvus", merr.ErrDataIntegrity, false},
		{"permanent outer error", merr.WrapErrServiceInternalErr(context.DeadlineExceeded, "permanent"), false},
		{"grpc invalid", status.Error(codes.InvalidArgument, "invalid ciphertext"), false},
		{"grpc denied", status.Error(codes.PermissionDenied, "access denied"), false},
		{"kms", errors.Wrap(ErrKmsKeyInvalid, "key unavailable"), true},
		{"milvus unavailable", errors.Wrap(merr.ErrServiceUnavailable, "KMS"), true},
		{"deadline", context.DeadlineExceeded, true},
		{"grpc unavailable", errors.Wrap(status.Error(codes.Unavailable, "KMS"), "plugin"), true},
		{"grpc deadline", status.Error(codes.DeadlineExceeded, "KMS"), true},
		{"grpc throttle", status.Error(codes.ResourceExhausted, "KMS"), true},
		{"connection reset", &net.OpError{Op: "read", Err: syscall.ECONNRESET}, true},
		{"connection refused", syscall.ECONNREFUSED, true},
		{"broken pipe", syscall.EPIPE, true},
		{"network timeout", &net.DNSError{IsTimeout: true}, true},
		{"permanent dns", &net.DNSError{IsNotFound: true}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.retry, isRetryableCipherError(test.err))
		})
	}
}

func TestDecodePayloadRetryBoundaries(t *testing.T) {
	getCipher := mockey.Mock(getCipher).Return(&mockCipher{}, nil).Build()
	defer getCipher.UnPatch()
	getDecryptor := mockey.Mock((*mockCipher).GetDecryptor).Return(&mockDecryptor{}, nil).Build()
	defer getDecryptor.UnPatch()
	decrypt := mockey.Mock((*mockDecryptor).Decrypt).Return([]byte{0xff}, nil).Build()
	defer decrypt.UnPatch()

	plain := &messageImpl{bodyBytes: []byte("plaintext")}
	//nolint:staticcheck // Preserve the existing nil-context compatibility.
	payload, err := plain.decodePayload(nil)
	require.NoError(t, err)
	require.Equal(t, plain.bodyBytes, payload)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = plain.decodePayload(ctx)
	require.ErrorIs(t, err, context.Canceled)

	malformed := &messageImpl{properties: propertiesImpl{messageCipherHeader: "invalid base64!"}}
	_, err = malformed.decodePayload(context.Background())
	require.Error(t, err)
	require.Zero(t, getCipher.Times(), "plain, canceled and malformed-header messages must not call the cipher")

	header, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 10})
	require.NoError(t, err)
	encrypted := &messageImpl{bodyBytes: []byte("ciphertext"), properties: propertiesImpl{messageCipherHeader: header}}
	body, err := decodeProtoB[*msgpb.InsertRequest](context.Background(), encrypted)
	require.ErrorIs(t, err, ErrMalformedBody)
	require.Nil(t, body)
	require.Equal(t, 1, getDecryptor.Times())
	require.Equal(t, 1, decrypt.Times(), "malformed protobuf after successful decryption must not retry")
}

func TestTryDecryptPayloadPreservesTransientFailures(t *testing.T) {
	header, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 10})
	require.NoError(t, err)
	msg := &messageImpl{bodyBytes: []byte("ciphertext"), properties: propertiesImpl{messageCipherHeader: header}}
	for _, stage := range []string{"get decryptor", "decrypt"} {
		t.Run(stage, func(t *testing.T) {
			resetCipher(t)
			failure := status.Error(codes.Unavailable, "KMS unavailable")
			calls := 0
			RegisterCipher(&mockCipher{getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
				calls++
				if stage == "get decryptor" {
					return nil, failure
				}
				return &mockDecryptor{decryptFunc: func([]byte) ([]byte, error) {
					return []byte("partial result"), failure
				}}, nil
			}})
			payload, err := TryDecryptPayload(msg)
			require.Nil(t, payload)
			require.ErrorIs(t, err, failure)
			require.True(t, IsRetryableCipherError(err))
			require.Equal(t, 1, calls, "dispatcher owns the retry")
		})
	}

	t.Run("get decryptor arbitrary plugin error stays retryable without panicking", func(t *testing.T) {
		resetCipher(t)
		failure := errors.New("ezk reload failed, ezID=1, err=kms failed to decrypt: AccessDeniedException")
		calls := 0
		RegisterCipher(&mockCipher{getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
			calls++
			return nil, failure
		}})
		var payload []byte
		var err error
		require.NotPanics(t, func() {
			payload, err = TryDecryptPayload(msg)
		})
		require.Nil(t, payload)
		require.ErrorIs(t, err, failure)
		require.True(t, IsRetryableCipherError(err))
		require.Equal(t, 1, calls)
	})
}
