package message

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// mockCipher is a simple mock implementation for testing
type mockCipher struct {
	getDecryptorFunc func(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error)
	getEncryptorFunc func(ezID, collectionID int64) (hook.Encryptor, []byte, error)
	getUnsafeKeyFunc func(ezID, collectionID int64) []byte
	initFunc         func(params map[string]string) error
}

func (m *mockCipher) Init(params map[string]string) error {
	if m.initFunc != nil {
		return m.initFunc(params)
	}
	return nil
}

func (m *mockCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	if m.getEncryptorFunc != nil {
		return m.getEncryptorFunc(ezID, collectionID)
	}
	return nil, nil, nil
}

func (m *mockCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	if m.getDecryptorFunc != nil {
		return m.getDecryptorFunc(ezID, collectionID, safeKey)
	}
	return nil, nil
}

func (m *mockCipher) GetUnsafeKey(ezID, collectionID int64) []byte {
	if m.getUnsafeKeyFunc != nil {
		return m.getUnsafeKeyFunc(ezID, collectionID)
	}
	return nil
}

// mockDecryptor is a simple mock decryptor
type mockDecryptor struct {
	decryptFunc func([]byte) ([]byte, error)
}

func (m *mockDecryptor) Decrypt(data []byte) ([]byte, error) {
	if m.decryptFunc != nil {
		return m.decryptFunc(data)
	}
	return data, nil
}

func TestCipherProviderDecryptsOnFirstUse(t *testing.T) {
	resetCipher(t)
	calls := 0
	RegisterCipherProvider(func() hook.Cipher {
		calls++
		return &mockCipher{getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
			return &mockDecryptor{decryptFunc: func([]byte) ([]byte, error) {
				return []byte("plaintext"), nil
			}}, nil
		}}
	})
	require.Zero(t, calls)

	plain := &messageImpl{bodyBytes: []byte("plain payload")}
	payload, err := plain.decodePayload(context.Background())
	require.NoError(t, err)
	require.Equal(t, plain.bodyBytes, payload)
	require.Zero(t, calls)

	header, err := EncodeProto(&messagespb.CipherHeader{EzId: 1, CollectionId: 10})
	require.NoError(t, err)
	encrypted := &messageImpl{bodyBytes: []byte("ciphertext"), properties: propertiesImpl{messageCipherHeader: header}}
	payload, err = encrypted.decodePayload(context.Background())
	require.NoError(t, err)
	require.Equal(t, []byte("plaintext"), payload)
	require.Equal(t, 1, calls)
}

func resetCipher(t *testing.T) {
	t.Helper()
	previous := cipherProvider.Swap(nil)
	t.Cleanup(func() { cipherProvider.Store(previous) })
}

func TestCipherRegistration(t *testing.T) {
	t.Run("concurrent first lookup", func(t *testing.T) {
		resetCipher(t)
		c := &mockCipher{}
		calls := 0
		RegisterCipherProvider(func() hook.Cipher {
			calls++
			return c
		})
		RegisterCipher(&mockCipher{})
		require.Zero(t, calls)

		var readers sync.WaitGroup
		for range 16 {
			readers.Go(func() {
				assert.Same(t, c, mustGetCipher())
			})
		}
		readers.Wait()
		require.Equal(t, 1, calls)
	})

	t.Run("nil cipher", func(t *testing.T) {
		resetCipher(t)
		RegisterCipherProvider(func() hook.Cipher { return nil })
		c, err := getCipher()
		require.Nil(t, c)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "cipher not registered")
		require.PanicsWithValue(t, "cipher not registered", func() { mustGetCipher() })
	})

	t.Run("direct registration", func(t *testing.T) {
		resetCipher(t)
		c := &mockCipher{}
		RegisterCipher(c)
		RegisterCipherProvider(func() hook.Cipher { return nil })
		got, err := getCipher()
		require.NoError(t, err)
		require.Same(t, c, got)
	})
}

func TestDecodePayloadReturnsDecryptErrors(t *testing.T) {
	encodedHeader, err := EncodeProto(&messagespb.CipherHeader{
		EzId:         1,
		CollectionId: 10,
		SafeKey:      []byte("safe-key"),
	})
	assert.NoError(t, err)
	msg := &messageImpl{
		bodyBytes: []byte("ciphertext"),
		properties: propertiesImpl{
			messageCipherHeader: encodedHeader,
		},
	}

	t.Run("cipher unavailable", func(t *testing.T) {
		resetCipher(t)
		_, err := msg.decodePayload(context.Background())
		assert.ErrorContains(t, err, "cipher not registered")
	})

	t.Run("mutable get decryptor permanent error fails fast", func(t *testing.T) {
		resetCipher(t)
		attempts := 0
		expected := errors.New("decryptor unavailable")
		RegisterCipher(&mockCipher{
			getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
				attempts++
				return nil, expected
			},
		})
		_, err := msg.decodePayload(context.Background())
		assert.ErrorIs(t, err, expected)
		assert.Equal(t, 1, attempts)
	})

	t.Run("immutable get decryptor always retries until recovery or cancel", func(t *testing.T) {
		isolatedProjectionCache(t)
		resetCipher(t)
		attempts := 0
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		RegisterCipher(&mockCipher{
			getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
				attempts++
				if attempts == 2 {
					cancel()
				}
				return nil, errors.New("decryptor unavailable")
			},
		})
		imm := NewImmutableMesasge(testMessageID("1"), []byte("ciphertext"), map[string]string{
			messageCipherHeader: encodedHeader,
		}).(*immutableMessageImpl)
		_, err := imm.decodePayload(ctx)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 2, attempts)
	})

	t.Run("decrypt", func(t *testing.T) {
		resetCipher(t)
		expected := errors.New("decrypt failed")
		RegisterCipher(&mockCipher{
			getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
				return &mockDecryptor{
					decryptFunc: func([]byte) ([]byte, error) {
						return nil, expected
					},
				}, nil
			},
		})
		_, err := msg.decodePayload(context.Background())
		assert.ErrorIs(t, err, expected)
	})

	t.Run("context canceled during retry", func(t *testing.T) {
		resetCipher(t)
		ctx, cancel := context.WithCancel(context.Background())
		RegisterCipher(&mockCipher{
			getDecryptorFunc: func(int64, int64, []byte) (hook.Decryptor, error) {
				cancel()
				return nil, ErrKmsKeyInvalid
			},
		})
		_, err := msg.decodePayload(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestIsKmsKeyInvalidError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "exact error",
			err:      ErrKmsKeyInvalid,
			expected: true,
		},
		{
			name:     "wrapped error",
			err:      fmt.Errorf("%w: additional context", ErrKmsKeyInvalid),
			expected: true,
		},
		{
			name:     "error from plugin with matching message",
			err:      errors.New("kms key invalid"),
			expected: true,
		},
		{
			name:     "error from plugin with message in context",
			err:      errors.New("failed to decrypt: kms key invalid: permission denied"),
			expected: true,
		},
		{
			name:     "different error",
			err:      errors.New("some other error"),
			expected: false,
		},
		{
			name:     "nil error",
			err:      nil,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := isKmsKeyInvalidError(tt.err)
			assert.Equal(t, tt.expected, result)
		})
	}
}
