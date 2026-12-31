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
	"hash/crc32"
	"io"
	"math"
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

			// Verify wire header fields, FrameIndex, and SeekFooter explicitly.
			raw := enc.Bytes()
			require.GreaterOrEqual(t, len(raw), SSTEnvelopeFixedHeaderSize+SSTEnvelopeSeekFooterSize)
			assert.Equal(t, SSTEnvelopeMagic, string(raw[0:8]))
			assert.Equal(t, SSTEnvelopeVersion, binary.BigEndian.Uint16(raw[8:10]))
			assert.Equal(t, uint16(0), binary.BigEndian.Uint16(raw[10:12]))
			assert.Equal(t, scope.EzID, int64(binary.BigEndian.Uint64(raw[12:20])))
			assert.Equal(t, int64(tc.size), int64(binary.BigEndian.Uint64(raw[20:28])))
			assert.Equal(t, uint32(SSTEnvelopeChunkSize), binary.BigEndian.Uint32(raw[28:32]))
			edekLen := binary.BigEndian.Uint16(raw[32:34])
			assert.Equal(t, uint16(48), edekLen)
			headerEnd := uint64(SSTEnvelopeFixedHeaderSize) + uint64(edekLen)

			footerStart := len(raw) - SSTEnvelopeSeekFooterSize
			footer := raw[footerStart:]
			frameIndexOffset := binary.BigEndian.Uint64(footer[0:8])
			frameCount := binary.BigEndian.Uint32(footer[8:12])
			assert.Equal(t, uint32(tc.wantChunks), frameCount)
			assert.Equal(t, SSTEnvelopeFooterVersion, binary.BigEndian.Uint16(footer[12:14]))
			assert.Equal(t, uint16(0), binary.BigEndian.Uint16(footer[14:16]))
			assert.Equal(t, SSTEnvelopeFooterMagic, string(footer[20:28]))
			assert.Equal(t, uint64(footerStart)-uint64(frameCount)*8, frameIndexOffset)
			wantCRC := crc32.Checksum(raw[frameIndexOffset:len(raw)-12], sstIndexCRC32CTable)
			assert.Equal(t, wantCRC, binary.BigEndian.Uint32(footer[16:20]))

			if tc.size == 0 {
				assert.Equal(t, headerEnd, frameIndexOffset)
				assert.Equal(t, int(headerEnd)+SSTEnvelopeSeekFooterSize, len(raw))
			} else {
				// Walk actual payload frames and verify every FrameIndex offset matches.
				cur := headerEnd
				for i := uint32(0); i < frameCount; i++ {
					entryOff := int(frameIndexOffset) + int(i)*8
					gotOff := binary.BigEndian.Uint64(raw[entryOff : entryOff+8])
					assert.Equal(t, cur, gotOff)
					cLen := binary.BigEndian.Uint32(raw[cur : cur+4])
					cur += 4 + uint64(cLen)
				}
				assert.Equal(t, frameIndexOffset, cur)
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

	t.Run("invalid scope negative size or frame count overflow is ErrCorrupted", func(t *testing.T) {
		c := &aesGCMCipher{}
		var buf bytes.Buffer
		err := EncryptSST(bytes.NewReader(plain), int64(len(plain)), &buf, c, CipherScope{EzID: 0})
		assert.True(t, errors.Is(err, ErrCorrupted))

		err = EncryptSST(bytes.NewReader(plain), -1, &buf, c, scope)
		assert.True(t, errors.Is(err, ErrCorrupted))

		// Frame count exceeding math.MaxUint32 must fail before calling GetEncryptor.
		tooMany := (int64(math.MaxUint32) + 1) * SSTEnvelopeChunkSize
		err = EncryptSST(bytes.NewReader(nil), tooMany, &buf, c, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrCorrupted))
		assert.Zero(t, c.getEncryptorCalls.Load())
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

	headerEnd := SSTEnvelopeFixedHeaderSize + 48
	footerStart := len(validEnc) - SSTEnvelopeSeekFooterSize
	frameIndexStart := int(binary.BigEndian.Uint64(validEnc[footerStart : footerStart+8]))
	recomputeFooterCRC := func(b []byte) {
		fStart := len(b) - SSTEnvelopeSeekFooterSize
		idxOff := int(binary.BigEndian.Uint64(b[fStart : fStart+8]))
		crc := crc32.Checksum(b[idxOff:len(b)-12], sstIndexCRC32CTable)
		binary.BigEndian.PutUint32(b[fStart+16:fStart+20], crc)
	}

	corruptCases := []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"bad magic (plaintext)", func([]byte) []byte { return []byte("plain pebble sstable bytes with enough length to fill header") }},
		{"truncated empty", func([]byte) []byte { return nil }},
		{"truncated mid header", func(b []byte) []byte { return b[:15] }},
		{"truncated mid edek", func(b []byte) []byte { return b[:SSTEnvelopeFixedHeaderSize+10] }},
		{"unsupported version 0", func(b []byte) []byte { binary.BigEndian.PutUint16(b[8:10], 0); return b }},
		{"unsupported version 2", func(b []byte) []byte { binary.BigEndian.PutUint16(b[8:10], 2); return b }},
		{"unsupported flags", func(b []byte) []byte { binary.BigEndian.PutUint16(b[10:12], 1); return b }},
		{"ezID mismatch", func(b []byte) []byte { binary.BigEndian.PutUint64(b[12:20], uint64(999)); return b }},
		{"negative plainSize", func(b []byte) []byte { binary.BigEndian.PutUint64(b[20:28], ^uint64(0)); return b }},
		{"chunkSize zero", func(b []byte) []byte { binary.BigEndian.PutUint32(b[28:32], 0); return b }},
		{"chunkSize below 4KiB", func(b []byte) []byte { binary.BigEndian.PutUint32(b[28:32], minSSTEnvelopeChunkSize-1); return b }},
		{"chunkSize above 1MiB", func(b []byte) []byte { binary.BigEndian.PutUint32(b[28:32], maxSSTEnvelopeChunkSize+1); return b }},
		{"plainSize exceeds MaxUint32 frames OOM guard", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[20:28], math.MaxInt64)
			return b
		}},
		{"zero edekLen", func(b []byte) []byte { binary.BigEndian.PutUint16(b[32:34], 0); return b }},
		{"truncated before chunk length", func(b []byte) []byte { return b[:headerEnd] }},
		{"truncated mid chunk length", func(b []byte) []byte { return b[:headerEnd+2] }},
		{"truncated mid chunk body", func(b []byte) []byte { return b[:frameIndexStart-5] }},
		{"tampered ciphertext byte", func(b []byte) []byte { b[frameIndexStart-1] ^= 0xff; return b }},
		{"truncated before frame index", func(b []byte) []byte { return b[:frameIndexStart] }},
		{"truncated mid frame index", func(b []byte) []byte { return b[:frameIndexStart+5] }},
		{"truncated missing seek footer", func(b []byte) []byte { return b[:footerStart] }},
		{"truncated mid seek footer", func(b []byte) []byte { return b[:footerStart+10] }},
		{"tampered frame index entry with recomputed CRC", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[frameIndexStart:frameIndexStart+8], uint64(headerEnd+1))
			recomputeFooterCRC(b)
			return b
		}},
		{"swapped frame index entries with recomputed CRC", func(b []byte) []byte {
			off0 := binary.BigEndian.Uint64(b[frameIndexStart : frameIndexStart+8])
			off1 := binary.BigEndian.Uint64(b[frameIndexStart+8 : frameIndexStart+16])
			binary.BigEndian.PutUint64(b[frameIndexStart:frameIndexStart+8], off1)
			binary.BigEndian.PutUint64(b[frameIndexStart+8:frameIndexStart+16], off0)
			recomputeFooterCRC(b)
			return b
		}},
		{"bad seek footer magic", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"unsupported seek footer version 0", func(b []byte) []byte {
			binary.BigEndian.PutUint16(b[footerStart+12:footerStart+14], 0)
			recomputeFooterCRC(b)
			return b
		}},
		{"unsupported seek footer version 2", func(b []byte) []byte {
			binary.BigEndian.PutUint16(b[footerStart+12:footerStart+14], 2)
			recomputeFooterCRC(b)
			return b
		}},
		{"non-zero seek footer flags", func(b []byte) []byte {
			binary.BigEndian.PutUint16(b[footerStart+14:footerStart+16], 1)
			recomputeFooterCRC(b)
			return b
		}},
		{"wrong seek footer frame count with recomputed CRC", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[footerStart+8:footerStart+12], 3)
			recomputeFooterCRC(b)
			return b
		}},
		{"wrong seek footer index offset with recomputed CRC", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[footerStart:footerStart+8], uint64(frameIndexStart-1))
			recomputeFooterCRC(b)
			return b
		}},
		{"flipped seek footer IndexCRC32C", func(b []byte) []byte {
			b[footerStart+16] ^= 0x01
			return b
		}},
		{"trailing garbage byte after seek footer", func(b []byte) []byte { return append(b, 0x00) }},
		{"declared plainSize too large", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[20:28], uint64(len(plain)+10))
			return b
		}},
		{"declared plainSize too small", func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[20:28], uint64(len(plain)-10))
			return b
		}},
		{"zero chunk cipherLen", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[headerEnd:headerEnd+4], 0)
			return b
		}},
		{"huge chunk cipherLen OOM guard", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[headerEnd:headerEnd+4], 0xffffffff)
			return b
		}},
		{"large valid-range cipherLen truncated", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[headerEnd:headerEnd+4], SSTEnvelopeChunkSize+(2<<20))
			return b[:headerEnd+32]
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

	t.Run("empty encrypted SST footer corruption and trailing bytes are ErrCorrupted", func(t *testing.T) {
		var emptyEnc bytes.Buffer
		require.NoError(t, EncryptSST(bytes.NewReader(nil), 0, &emptyEnc, c, scope))
		base := emptyEnc.Bytes()
		fStart := len(base) - SSTEnvelopeSeekFooterSize
		for _, tc := range []struct {
			name   string
			mutate func([]byte) []byte
		}{
			{"trailing byte", func(b []byte) []byte { return append(b, 0x42) }},
			{"truncated footer", func(b []byte) []byte { return b[:len(b)-1] }},
			{"bad CRC", func(b []byte) []byte { b[fStart+16] ^= 0x80; return b }},
			{"non-zero frame count", func(b []byte) []byte {
				binary.BigEndian.PutUint32(b[fStart+8:fStart+12], 1)
				recomputeFooterCRC(b)
				return b
			}},
			{"wrong index offset", func(b []byte) []byte {
				binary.BigEndian.PutUint64(b[fStart:fStart+8], uint64(fStart+1))
				crc := crc32.Checksum(b[fStart:fStart+16], sstIndexCRC32CTable)
				binary.BigEndian.PutUint32(b[fStart+16:fStart+20], crc)
				return b
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				in := tc.mutate(append([]byte(nil), base...))
				var out bytes.Buffer
				err := DecryptSST(bytes.NewReader(in), &out, c, scope)
				require.Error(t, err)
				assert.True(t, errors.Is(err, ErrCorrupted), "expected ErrCorrupted, got %v", err)
			})
		}
	})

	t.Run("underlying reader transport error including io.ErrUnexpectedEOF is returned unwrapped", func(t *testing.T) {
		netErr := errors.New("connection reset by peer")
		cuts := []int{0, 10, SSTEnvelopeFixedHeaderSize + 10, headerEnd + 20, frameIndexStart + 4, footerStart + 10, len(validEnc)}
		for _, cause := range []error{netErr, io.ErrUnexpectedEOF} {
			for _, cut := range cuts {
				r := &errAfterReader{data: validEnc[:cut], err: cause}
				var out bytes.Buffer
				err := DecryptSST(r, &out, c, scope)
				require.Error(t, err)
				assert.True(t, errors.Is(err, cause), "offset %d cause %v got %v", cut, cause, err)
				assert.False(t, errors.Is(err, ErrCorrupted), "transport error at offset %d must not become ErrCorrupted", cut)
				assert.False(t, errors.Is(err, ErrUnavailable))
			}
		}
	})
}

func TestExpectedFrameCountAndEstimateSSTEnvelopeOverhead(t *testing.T) {
	assert.Equal(t, int64(0), expectedFrameCount(-1, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(0), expectedFrameCount(0, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(1), expectedFrameCount(1, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(1), expectedFrameCount(SSTEnvelopeChunkSize-1, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(1), expectedFrameCount(SSTEnvelopeChunkSize, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(2), expectedFrameCount(SSTEnvelopeChunkSize+1, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(1024), expectedFrameCount(1<<30, SSTEnvelopeChunkSize))
	assert.Positive(t, expectedFrameCount(math.MaxInt64, SSTEnvelopeChunkSize))

	// Overhead must stay positive, never overflow at MaxInt64, and bound real encrypted SST overhead.
	assert.GreaterOrEqual(t, EstimateSSTEnvelopeOverhead(0), int64(4<<10+SSTEnvelopeSeekFooterSize))
	assert.Positive(t, EstimateSSTEnvelopeOverhead(math.MaxInt64))
	assert.Less(t, EstimateSSTEnvelopeOverhead(math.MaxInt64), int64(math.MaxInt64))

	scope := CipherScope{EzID: 42, CollectionID: 1001}
	c := &aesGCMCipher{}
	for _, sz := range []int64{0, 1024, SSTEnvelopeChunkSize, 3*SSTEnvelopeChunkSize + 77} {
		plain := make([]byte, sz)
		var enc bytes.Buffer
		require.NoError(t, EncryptSST(bytes.NewReader(plain), sz, &enc, c, scope))
		actualOverhead := int64(enc.Len()) - sz
		assert.LessOrEqual(t, actualOverhead, EstimateSSTEnvelopeOverhead(sz),
			"overhead estimate must bound actual envelope overhead for plainSize=%d", sz)
	}
}

func TestDecryptSSTNonDefaultChunkSizeAndShortMiddleFrameRejected(t *testing.T) {
	scope := CipherScope{EzID: 19, CollectionID: 202}
	c := &aesGCMCipher{}

	buildCustomEnvelope := func(t *testing.T, chunkSize int64, chunks [][]byte) ([]byte, []byte) {
		t.Helper()
		enc, edek, err := c.GetEncryptor(scope.EzID, scope.CollectionID)
		require.NoError(t, err)
		var totalPlain []byte
		for _, ch := range chunks {
			totalPlain = append(totalPlain, ch...)
		}
		var out bytes.Buffer
		var fixed [SSTEnvelopeFixedHeaderSize]byte
		copy(fixed[0:8], SSTEnvelopeMagic)
		binary.BigEndian.PutUint16(fixed[8:10], SSTEnvelopeVersion)
		binary.BigEndian.PutUint16(fixed[10:12], sstEnvelopeFlags)
		binary.BigEndian.PutUint64(fixed[12:20], uint64(scope.EzID))
		binary.BigEndian.PutUint64(fixed[20:28], uint64(len(totalPlain)))
		binary.BigEndian.PutUint32(fixed[28:32], uint32(chunkSize))
		binary.BigEndian.PutUint16(fixed[32:34], uint16(len(edek)))
		out.Write(fixed[:])
		out.Write(edek)

		curOff := uint64(out.Len())
		offsets := make([]uint64, 0, len(chunks))
		var lenBuf [4]byte
		for _, ch := range chunks {
			ct, err := enc.Encrypt(ch)
			require.NoError(t, err)
			offsets = append(offsets, curOff)
			binary.BigEndian.PutUint32(lenBuf[:], uint32(len(ct)))
			out.Write(lenBuf[:])
			out.Write(ct)
			curOff += 4 + uint64(len(ct))
		}
		frameIndexOff := curOff
		crcHash := crc32.New(sstIndexCRC32CTable)
		var offBuf [8]byte
		for _, off := range offsets {
			binary.BigEndian.PutUint64(offBuf[:], off)
			_, _ = crcHash.Write(offBuf[:])
			out.Write(offBuf[:])
		}
		var footer [SSTEnvelopeSeekFooterSize]byte
		binary.BigEndian.PutUint64(footer[0:8], frameIndexOff)
		binary.BigEndian.PutUint32(footer[8:12], uint32(len(offsets)))
		binary.BigEndian.PutUint16(footer[12:14], SSTEnvelopeFooterVersion)
		binary.BigEndian.PutUint16(footer[14:16], sstEnvelopeFooterFlags)
		_, _ = crcHash.Write(footer[0:16])
		binary.BigEndian.PutUint32(footer[16:20], crcHash.Sum32())
		copy(footer[20:28], SSTEnvelopeFooterMagic)
		out.Write(footer[:])
		return out.Bytes(), totalPlain
	}

	t.Run("valid 64KiB chunk size envelope decrypts cleanly", func(t *testing.T) {
		const chunkSz = 64 << 10
		chunks := [][]byte{
			bytes.Repeat([]byte("A"), chunkSz),
			bytes.Repeat([]byte("B"), chunkSz),
			bytes.Repeat([]byte("C"), chunkSz),
			bytes.Repeat([]byte("D"), 8<<10),
		}
		raw, want := buildCustomEnvelope(t, chunkSz, chunks)
		var dec bytes.Buffer
		require.NoError(t, DecryptSST(bytes.NewReader(raw), &dec, c, scope))
		assert.Equal(t, want, dec.Bytes())
	})

	t.Run("short non-final plaintext frame is rejected as ErrCorrupted", func(t *testing.T) {
		const chunkSz = 64 << 10
		chunks := [][]byte{
			bytes.Repeat([]byte("A"), chunkSz-1), // violates exact chunkSize for non-final frame
			bytes.Repeat([]byte("B"), chunkSz),
			bytes.Repeat([]byte("C"), 1),
		}
		raw, _ := buildCustomEnvelope(t, chunkSz, chunks)
		var dec bytes.Buffer
		err := DecryptSST(bytes.NewReader(raw), &dec, c, scope)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrCorrupted), "short middle frame must be ErrCorrupted, got %v", err)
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

func TestExportedSeekableEnvelopeValidators(t *testing.T) {
	assert.Equal(t, int64(0), ExpectedSSTFrameCount(0, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(0), ExpectedSSTFrameCount(-1, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(0), ExpectedSSTFrameCount(100, 0))
	assert.Equal(t, int64(1), ExpectedSSTFrameCount(1, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(1), ExpectedSSTFrameCount(SSTEnvelopeChunkSize, SSTEnvelopeChunkSize))
	assert.Equal(t, int64(2), ExpectedSSTFrameCount(SSTEnvelopeChunkSize+1, SSTEnvelopeChunkSize))

	scope := CipherScope{EzID: 42, CollectionID: 7}
	plain := bytes.Repeat([]byte("milvus-pkindex-frame-"), 60000) // ~1.26 MiB -> 2 frames
	var enc bytes.Buffer
	require.NoError(t, EncryptSST(bytes.NewReader(plain), int64(len(plain)), &enc, &aesGCMCipher{}, scope))
	raw := enc.Bytes()

	hdr, err := ParseSSTFixedHeader(raw[:SSTEnvelopeFixedHeaderSize], scope)
	require.NoError(t, err)
	assert.Equal(t, int64(42), hdr.EzID)
	assert.Equal(t, int64(len(plain)), hdr.PlainFileSize)
	assert.Equal(t, int64(SSTEnvelopeChunkSize), hdr.ChunkSize)
	assert.Equal(t, uint64(SSTEnvelopeFixedHeaderSize)+uint64(hdr.EDEKLen), hdr.HeaderEnd)

	footerBytes := raw[len(raw)-SSTEnvelopeSeekFooterSize:]
	ftr, err := ParseSSTSeekFooter(footerBytes)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), ftr.FrameCount)

	indexBytes := raw[ftr.FrameIndexOffset : len(raw)-SSTEnvelopeSeekFooterSize]
	offsets, err := ValidateSSTFrameIndex(indexBytes, footerBytes[:16], hdr, ftr, int64(len(raw)))
	require.NoError(t, err)
	require.Len(t, offsets, 2)
	assert.Equal(t, hdr.HeaderEnd, offsets[0])
	assert.Greater(t, offsets[1], offsets[0])

	// ValidateSSTFrameIndex rejects empty scope / bad CRC / bad frame count / non-monotonic / OOM cap.
	_, err = ParseSSTFixedHeader(raw[:SSTEnvelopeFixedHeaderSize], CipherScope{EzID: 0})
	assert.True(t, errors.Is(err, ErrCorrupted))
	_, err = ParseSSTFixedHeader(raw[:10], scope)
	assert.True(t, errors.Is(err, ErrCorrupted))
	_, err = ParseSSTSeekFooter(footerBytes[:10])
	assert.True(t, errors.Is(err, ErrCorrupted))

	badFtr := ftr
	badFtr.IndexCRC32C ^= 1
	_, err = ValidateSSTFrameIndex(indexBytes, footerBytes[:16], hdr, badFtr, int64(len(raw)))
	assert.True(t, errors.Is(err, ErrCorrupted))

	badIndex := append([]byte{}, indexBytes...)
	binary.BigEndian.PutUint64(badIndex[8:16], offsets[0]) // non-monotonic
	crcHash := crc32.New(sstIndexCRC32CTable)
	crcHash.Write(badIndex)
	crcHash.Write(footerBytes[:16])
	nonMonoFtr := ftr
	nonMonoFtr.IndexCRC32C = crcHash.Sum32()
	_, err = ValidateSSTFrameIndex(badIndex, footerBytes[:16], hdr, nonMonoFtr, int64(len(raw)))
	assert.True(t, errors.Is(err, ErrCorrupted))

	// Anti-OOM cap rejection when FrameCount * 8 > MaxSSTFrameIndexBytes.
	oomHdr := hdr
	oomHdr.PlainFileSize = int64(MaxSSTFrameIndexBytes/SSTFrameIndexEntrySize+1) * SSTEnvelopeChunkSize
	oomFtr := ftr
	oomFtr.FrameCount = uint32(MaxSSTFrameIndexBytes/SSTFrameIndexEntrySize + 1)
	_, err = ValidateSSTFrameIndex(nil, footerBytes[:16], oomHdr, oomFtr, int64(len(raw)))
	assert.True(t, errors.Is(err, ErrCorrupted))

	// Empty plaintext (0 frames) validates cleanly.
	var emptyEnc bytes.Buffer
	require.NoError(t, EncryptSST(bytes.NewReader(nil), 0, &emptyEnc, &aesGCMCipher{}, scope))
	emptyRaw := emptyEnc.Bytes()
	emptyHdr, err := ParseSSTFixedHeader(emptyRaw[:SSTEnvelopeFixedHeaderSize], scope)
	require.NoError(t, err)
	emptyFtrBytes := emptyRaw[len(emptyRaw)-SSTEnvelopeSeekFooterSize:]
	emptyFtr, err := ParseSSTSeekFooter(emptyFtrBytes)
	require.NoError(t, err)
	emptyOffsets, err := ValidateSSTFrameIndex(nil, emptyFtrBytes[:16], emptyHdr, emptyFtr, int64(len(emptyRaw)))
	require.NoError(t, err)
	assert.Nil(t, emptyOffsets)
}
