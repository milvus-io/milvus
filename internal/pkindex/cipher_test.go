// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pkindex

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"io"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// aesGCMCipher is a real AES-256-GCM Cipher for testing PKSSTENC V1.
// Each GetEncryptor mints a fresh 32-byte DEK and encodes (ezID, collectionID, dek)
// as the EDEK so GetDecryptor validates scope binding and unwraps the DEK.
type aesGCMCipher struct {
	getEncryptorCalls atomic.Int32
	getDecryptorCalls atomic.Int32
	encryptCalls      atomic.Int32
	decryptCalls      atomic.Int32

	getEncryptorErr error
	getDecryptorErr error
	encryptErr      error
	returnNilEnc    bool
	returnNilDec    bool
	edekOverride    []byte
}

func (c *aesGCMCipher) GetEncryptor(ezID, collectionID int64) (Encryptor, []byte, error) {
	c.getEncryptorCalls.Add(1)
	if c.getEncryptorErr != nil {
		return nil, nil, c.getEncryptorErr
	}
	if c.returnNilEnc {
		return nil, []byte("edek"), nil
	}
	dek := make([]byte, 32)
	if _, err := rand.Read(dek); err != nil {
		return nil, nil, err
	}
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, err
	}
	edek := c.edekOverride
	if edek == nil {
		edek = make([]byte, 16+len(dek))
		binary.BigEndian.PutUint64(edek[0:8], uint64(ezID))
		binary.BigEndian.PutUint64(edek[8:16], uint64(collectionID))
		copy(edek[16:], dek)
	}
	return &aesGCMCrypto{aead: aead, encryptCalls: &c.encryptCalls, encryptErr: c.encryptErr}, edek, nil
}

func (c *aesGCMCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (Decryptor, error) {
	c.getDecryptorCalls.Add(1)
	if c.getDecryptorErr != nil {
		return nil, c.getDecryptorErr
	}
	if c.returnNilDec {
		return nil, nil
	}
	if len(safeKey) != 16+32 {
		return nil, errors.New("invalid edek length")
	}
	keyEzID := int64(binary.BigEndian.Uint64(safeKey[0:8]))
	keyCollID := int64(binary.BigEndian.Uint64(safeKey[8:16]))
	if keyEzID != ezID || keyCollID != collectionID {
		return nil, errors.Newf("edek scope mismatch: key=(%d,%d) req=(%d,%d)", keyEzID, keyCollID, ezID, collectionID)
	}
	block, err := aes.NewCipher(safeKey[16:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &aesGCMCrypto{aead: aead, decryptCalls: &c.decryptCalls}, nil
}

type aesGCMCrypto struct {
	aead         cipher.AEAD
	encryptCalls *atomic.Int32
	decryptCalls *atomic.Int32
	encryptErr   error
}

func (a *aesGCMCrypto) Encrypt(plainText []byte) ([]byte, error) {
	a.encryptCalls.Add(1)
	if a.encryptErr != nil {
		return nil, a.encryptErr
	}
	nonce := make([]byte, a.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return a.aead.Seal(nonce, nonce, plainText, nil), nil
}

func (a *aesGCMCrypto) Decrypt(cipherText []byte) ([]byte, error) {
	a.decryptCalls.Add(1)
	ns := a.aead.NonceSize()
	if len(cipherText) < ns {
		return nil, errors.New("ciphertext shorter than nonce")
	}
	return a.aead.Open(nil, cipherText[:ns], cipherText[ns:], nil)
}

func TestCipherScopeEnabled(t *testing.T) {
	assert.False(t, CipherScope{EzID: 0, CollectionID: 10}.Enabled())
	assert.False(t, CipherScope{EzID: -1, CollectionID: 10}.Enabled())
	assert.True(t, CipherScope{EzID: 1, CollectionID: 10}.Enabled())
}

func TestEncryptDecryptSSTRoundTripAndHeaderLayout(t *testing.T) {
	scope := CipherScope{EzID: 42, CollectionID: 1001}
	sizes := []struct {
		name       string
		size       int
		wantChunks int32
	}{
		{"empty", 0, 0},
		{"one_byte", 1, 1},
		{"short_under_magic", 7, 1},
		{"one_mib_minus_1", SSTEnvelopeChunkSize - 1, 1},
		{"exact_one_mib", SSTEnvelopeChunkSize, 1},
		{"one_mib_plus_1", SSTEnvelopeChunkSize + 1, 2},
		{"multi_chunk", 3*SSTEnvelopeChunkSize + 12345, 4},
	}

	for _, tc := range sizes {
		t.Run(tc.name, func(t *testing.T) {
			plain := make([]byte, tc.size)
			for i := range plain {
				plain[i] = byte((i*31 + 7) & 0xff)
			}

			c := &aesGCMCipher{}
			var enc bytes.Buffer
			err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &enc, c, scope)
			require.NoError(t, err)
			assert.Equal(t, int32(1), c.getEncryptorCalls.Load(), "GetEncryptor must be called once per SST")
			assert.Equal(t, tc.wantChunks, c.encryptCalls.Load())

			// Verify wire header fields explicitly.
			raw := enc.Bytes()
			require.GreaterOrEqual(t, len(raw), sstEnvelopeFixedHeaderSize)
			assert.Equal(t, SSTEnvelopeMagic, string(raw[0:8]))
			assert.Equal(t, SSTEnvelopeVersion, binary.BigEndian.Uint16(raw[8:10]))
			assert.Equal(t, uint16(0), binary.BigEndian.Uint16(raw[10:12]))
			assert.Equal(t, scope.EzID, int64(binary.BigEndian.Uint64(raw[12:20])))
			assert.Equal(t, int64(tc.size), int64(binary.BigEndian.Uint64(raw[20:28])))
			edekLen := binary.BigEndian.Uint16(raw[28:30])
			assert.Equal(t, uint16(48), edekLen)
			if tc.size == 0 {
				assert.Equal(t, sstEnvelopeFixedHeaderSize+int(edekLen), len(raw))
			}

			var dec bytes.Buffer
			err = DecryptSST(bytes.NewReader(raw), &dec, c, scope)
			require.NoError(t, err)
			assert.Equal(t, int32(1), c.getDecryptorCalls.Load())
			assert.Equal(t, tc.wantChunks, c.decryptCalls.Load())
			assert.True(t, bytes.Equal(plain, dec.Bytes()))
		})
	}
}

// trickleReader returns at most step bytes per Read to verify io.ReadFull chunking.
type trickleReader struct {
	data []byte
	step int
}

func (r *trickleReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := r.step
	if n > len(p) {
		n = len(p)
	}
	if n > len(r.data) {
		n = len(r.data)
	}
	copy(p[:n], r.data[:n])
	r.data = r.data[n:]
	return n, nil
}

func TestEncryptDecryptSSTTrickleReaderAndVariableOverhead(t *testing.T) {
	scope := CipherScope{EzID: 7, CollectionID: 99}
	plain := bytes.Repeat([]byte("milvus-pkindex-"), 150000) // ~2.25 MiB -> 3 chunks

	c := &variableOverheadCipher{}
	var enc bytes.Buffer
	err := EncryptSST(&trickleReader{data: plain, step: 4093}, int64(len(plain)), &enc, c, scope)
	require.NoError(t, err)
	assert.Equal(t, int32(3), c.encryptChunks.Load())

	var dec bytes.Buffer
	err = DecryptSST(&trickleReader{data: enc.Bytes(), step: 1777}, &dec, c, scope)
	require.NoError(t, err)
	assert.Equal(t, plain, dec.Bytes())
}

// variableOverheadCipher appends a different-length padding trailer per chunk
// to confirm the framing never assumes a fixed ciphertext overhead.
type variableOverheadCipher struct {
	encryptChunks atomic.Int32
}

func (c *variableOverheadCipher) GetEncryptor(int64, int64) (Encryptor, []byte, error) {
	return c, []byte("var-edek"), nil
}

func (c *variableOverheadCipher) GetDecryptor(int64, int64, []byte) (Decryptor, error) {
	return c, nil
}

func (c *variableOverheadCipher) Encrypt(plain []byte) ([]byte, error) {
	idx := c.encryptChunks.Add(1)
	padLen := int(idx * 17)
	out := make([]byte, 2+len(plain)+padLen)
	binary.BigEndian.PutUint16(out[0:2], uint16(padLen))
	copy(out[2:], plain)
	return out, nil
}

func (c *variableOverheadCipher) Decrypt(ct []byte) ([]byte, error) {
	if len(ct) < 2 {
		return nil, errors.New("short chunk")
	}
	padLen := int(binary.BigEndian.Uint16(ct[0:2]))
	if len(ct) < 2+padLen {
		return nil, errors.New("short padded chunk")
	}
	return append([]byte(nil), ct[2:len(ct)-padLen]...), nil
}

func TestEncryptSSTErrors(t *testing.T) {
	scope := CipherScope{EzID: 10, CollectionID: 20}
	plain := []byte("hello pkindex")

	t.Run("nil cipher fails closed as ErrUnavailable", func(t *testing.T) {
		var buf bytes.Buffer
		err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &buf, nil, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnavailable))
		assert.False(t, errors.Is(err, ErrCorrupted))
	})

	t.Run("GetEncryptor error is ErrUnavailable", func(t *testing.T) {
		kmsErr := errors.New("kms key invalid")
		c := &aesGCMCipher{getEncryptorErr: kmsErr}
		var buf bytes.Buffer
		err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &buf, c, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnavailable))
		assert.True(t, errors.Is(err, kmsErr))
		assert.False(t, errors.Is(err, ErrCorrupted))
	})

	t.Run("nil encryptor or empty EDEK is ErrUnavailable", func(t *testing.T) {
		for _, c := range []*aesGCMCipher{
			{returnNilEnc: true},
			{edekOverride: []byte{}},
		} {
			var buf bytes.Buffer
			err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &buf, c, scope)
			require.Error(t, err)
			assert.True(t, errors.Is(err, ErrUnavailable))
		}
	})

	t.Run("Encrypt chunk error is ErrUnavailable", func(t *testing.T) {
		c := &aesGCMCipher{encryptErr: errors.New("cipher failed")}
		var buf bytes.Buffer
		err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &buf, c, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnavailable))
		assert.False(t, errors.Is(err, ErrCorrupted))
	})

	t.Run("invalid scope or negative size is ErrCorrupted", func(t *testing.T) {
		c := &aesGCMCipher{}
		var buf bytes.Buffer
		err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &buf, c, CipherScope{EzID: 0})
		assert.True(t, errors.Is(err, ErrCorrupted))

		err = EncryptSST(bytes.NewReader(plain), -1, &buf, c, scope)
		assert.True(t, errors.Is(err, ErrCorrupted))
	})

	t.Run("source size mismatch is ErrIO", func(t *testing.T) {
		c := &aesGCMCipher{}
		var buf bytes.Buffer
		// Shorter than declared.
		err := EncryptSST(bytes.NewReader(plain), int64(len(plain)+5), &buf, c, scope)
		assert.True(t, errors.Is(err, ErrIO))
		// Longer than declared.
		buf.Reset()
		err = EncryptSST(bytes.NewReader(plain), int64(len(plain)-2), &buf, c, scope)
		assert.True(t, errors.Is(err, ErrIO))
		// Non-empty when declared 0.
		buf.Reset()
		err = EncryptSST(bytes.NewReader(plain), 0, &buf, c, scope)
		assert.True(t, errors.Is(err, ErrIO))
	})
}

func TestDecryptSSTErrorClassification(t *testing.T) {
	scope := CipherScope{EzID: 42, CollectionID: 1001}
	plain := bytes.Repeat([]byte("abcde"), 300000) // ~1.5 MiB -> 2 chunks
	c := &aesGCMCipher{}
	var encBuf bytes.Buffer
	require.NoError(t, EncryptSST(bytes.NewReader(plain), int64(len(plain)), &encBuf, c, scope))
	validEnc := encBuf.Bytes()

	t.Run("nil cipher fails closed as ErrUnavailable", func(t *testing.T) {
		var out bytes.Buffer
		err := DecryptSST(bytes.NewReader(validEnc), &out, nil, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnavailable))
		assert.False(t, errors.Is(err, ErrCorrupted))
	})

	t.Run("GetDecryptor KMS invalid or throttling is ErrUnavailable never ErrCorrupted", func(t *testing.T) {
		for _, cause := range []error{
			errors.New("kms key invalid"),
			errors.New("ThrottlingException: rate exceeded"),
		} {
			failing := &aesGCMCipher{getDecryptorErr: cause}
			var out bytes.Buffer
			err := DecryptSST(bytes.NewReader(validEnc), &out, failing, scope)
			require.Error(t, err)
			assert.True(t, errors.Is(err, ErrUnavailable))
			assert.True(t, errors.Is(err, cause))
			assert.False(t, errors.Is(err, ErrCorrupted))
			merrErr := ToMerr(err)
			assert.Equal(t, merr.Code(merr.ErrServiceUnavailable), merr.Code(merrErr))
			assert.True(t, merr.IsRetryableErr(merrErr))
		}
	})

	t.Run("nil decryptor is ErrUnavailable", func(t *testing.T) {
		failing := &aesGCMCipher{returnNilDec: true}
		var out bytes.Buffer
		err := DecryptSST(bytes.NewReader(validEnc), &out, failing, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnavailable))
		assert.False(t, errors.Is(err, ErrCorrupted))
	})

	corruptCases := []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"bad magic (plaintext)", func([]byte) []byte { return []byte("plain pebble sstable bytes with enough length to fill header") }},
		{"truncated empty", func([]byte) []byte { return nil }},
		{"truncated mid header", func(b []byte) []byte { return b[:15] }},
		{"truncated mid edek", func(b []byte) []byte { return b[:sstEnvelopeFixedHeaderSize+10] }},
		{"unsupported version 0", func(b []byte) []byte { binary.BigEndian.PutUint16(b[8:10], 0); return b }},
		{"unsupported version 2", func(b []byte) []byte { binary.BigEndian.PutUint16(b[8:10], 2); return b }},
		{"unsupported flags", func(b []byte) []byte { binary.BigEndian.PutUint16(b[10:12], 1); return b }},
		{"ezID mismatch", func(b []byte) []byte { binary.BigEndian.PutUint64(b[12:20], uint64(999)); return b }},
		{"negative plainSize", func(b []byte) []byte { binary.BigEndian.PutUint64(b[20:28], ^uint64(0)); return b }},
		{"zero edekLen", func(b []byte) []byte { binary.BigEndian.PutUint16(b[28:30], 0); return b }},
		{"truncated before chunk length", func(b []byte) []byte { return b[:sstEnvelopeFixedHeaderSize+48] }},
		{"truncated mid chunk length", func(b []byte) []byte { return b[:sstEnvelopeFixedHeaderSize+48+2] }},
		{"truncated mid chunk body", func(b []byte) []byte { return b[:len(b)-5] }},
		{"tampered ciphertext byte", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing garbage byte", func(b []byte) []byte { return append(b, 0x00) }},
		{"declared plainSize too large", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[20:28], uint64(len(plain)+10))
			return b
		}},
		{"declared plainSize too small", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[20:28], uint64(len(plain)-10))
			return b
		}},
		{"zero chunk cipherLen", func(b []byte) []byte {
			off := sstEnvelopeFixedHeaderSize + 48
			binary.BigEndian.PutUint32(b[off:off+4], 0)
			return b
		}},
		{"huge chunk cipherLen OOM guard", func(b []byte) []byte {
			off := sstEnvelopeFixedHeaderSize + 48
			binary.BigEndian.PutUint32(b[off:off+4], 0xffffffff)
			return b
		}},
		{"large valid-range cipherLen truncated", func(b []byte) []byte {
			off := sstEnvelopeFixedHeaderSize + 48
			binary.BigEndian.PutUint32(b[off:off+4], SSTEnvelopeChunkSize+(2<<20))
			return b[:off+32]
		}},
	}

	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.mutate(append([]byte(nil), validEnc...))
			var out bytes.Buffer
			err := DecryptSST(bytes.NewReader(in), &out, c, scope)
			require.Error(t, err)
			assert.True(t, errors.Is(err, ErrCorrupted), "expected ErrCorrupted, got: %v", err)
			assert.False(t, errors.Is(err, ErrUnavailable), "must not be ErrUnavailable, got: %v", err)
		})
	}

	t.Run("trailing byte after empty encrypted SST is ErrCorrupted", func(t *testing.T) {
		var emptyEnc bytes.Buffer
		require.NoError(t, EncryptSST(bytes.NewReader(nil), 0, &emptyEnc, c, scope))
		withTrail := append(emptyEnc.Bytes(), 0x42)
		var out bytes.Buffer
		err := DecryptSST(bytes.NewReader(withTrail), &out, c, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrCorrupted))
	})

	t.Run("underlying reader transport error is returned unwrapped", func(t *testing.T) {
		netErr := errors.New("connection reset by peer")
		for _, cut := range []int{0, 10, sstEnvelopeFixedHeaderSize + 10, sstEnvelopeFixedHeaderSize + 48 + 20, len(validEnc)} {
			r := &errAfterReader{data: validEnc[:cut], err: netErr}
			var out bytes.Buffer
			err := DecryptSST(r, &out, c, scope)
			require.Error(t, err)
			assert.True(t, errors.Is(err, netErr))
			assert.False(t, errors.Is(err, ErrCorrupted), "transport error at offset %d must not become ErrCorrupted", cut)
			assert.False(t, errors.Is(err, ErrUnavailable))
		}
	})
}

type errAfterReader struct {
	data []byte
	err  error
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

type stubHookCipher struct {
	inner *aesGCMCipher
}

var _ hook.Cipher = (*stubHookCipher)(nil)

func (s *stubHookCipher) Init(map[string]string) error { return nil }
func (s *stubHookCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	return s.inner.GetEncryptor(ezID, collectionID)
}

func (s *stubHookCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	return s.inner.GetDecryptor(ezID, collectionID, safeKey)
}
func (s *stubHookCipher) GetUnsafeKey(int64, int64) []byte { return nil }

func TestAdaptHookCipher(t *testing.T) {
	assert.Nil(t, AdaptHookCipher(nil))

	adapted := AdaptHookCipher(&stubHookCipher{inner: &aesGCMCipher{}})
	require.NotNil(t, adapted)

	scope := CipherScope{EzID: 5, CollectionID: 55}
	plain := []byte("adapted hook cipher payload")
	var enc, dec bytes.Buffer
	require.NoError(t, EncryptSST(bytes.NewReader(plain), int64(len(plain)), &enc, adapted, scope))
	require.NoError(t, DecryptSST(bytes.NewReader(enc.Bytes()), &dec, adapted, scope))
	assert.Equal(t, plain, dec.Bytes())
}

type plainOnlyStore struct {
	uploads   int
	downloads int
}

func (s *plainOnlyStore) UploadFile(context.Context, string, string) error { s.uploads++; return nil }
func (s *plainOnlyStore) DownloadFile(context.Context, string, string) error {
	s.downloads++
	return nil
}

func TestScopeStoreWithPlainStore(t *testing.T) {
	base := &plainOnlyStore{}

	plain := ScopeStore(base, CipherScope{EzID: 0, CollectionID: 1})
	require.NoError(t, plain.UploadFile(context.Background(), "k", "p"))
	require.NoError(t, plain.DownloadFile(context.Background(), "k", "p"))
	assert.Equal(t, 1, base.uploads)
	assert.Equal(t, 1, base.downloads)

	enc := ScopeStore(base, CipherScope{EzID: 10, CollectionID: 1})
	err := enc.UploadFile(context.Background(), "k", "p")
	assert.True(t, errors.Is(err, ErrUnavailable))
	err = enc.DownloadFile(context.Background(), "k", "p")
	assert.True(t, errors.Is(err, ErrUnavailable))

	neg := ScopeStore(base, CipherScope{EzID: -1, CollectionID: 1})
	err = neg.UploadFile(context.Background(), "k", "p")
	assert.True(t, errors.Is(err, ErrCorrupted))
	err = neg.DownloadFile(context.Background(), "k", "p")
	assert.True(t, errors.Is(err, ErrCorrupted))
}
