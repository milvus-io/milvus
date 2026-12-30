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
	"encoding/binary"
	"io"
	"math"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
)

const (
	// SSTEnvelopeMagic identifies an encrypted PKIndex SST object in object storage.
	SSTEnvelopeMagic = "PKSSTENC"

	// SSTEnvelopeVersion is the current wire format version of PKSSTENC.
	SSTEnvelopeVersion uint16 = 1

	// sstEnvelopeFlags is the reserved flags value for PKSSTENC V1.
	sstEnvelopeFlags uint16 = 0

	// SSTEnvelopeChunkSize is the plaintext chunk size (1 MiB) encrypted per frame.
	SSTEnvelopeChunkSize = 1 << 20

	// sstEnvelopeFixedHeaderSize is Magic(8) + Version(2) + Flags(2) + EzID(8) + PlainFileSize(8) + EDEKLen(2).
	sstEnvelopeFixedHeaderSize = 30

	// maxCipherChunkSize bounds a single ciphertext frame to guard against OOM
	// on corrupted CipherLen fields while allowing arbitrary AEAD/envelope overhead.
	maxCipherChunkSize = SSTEnvelopeChunkSize + (3 << 20)
)

// EstimateSSTEnvelopeOverhead returns a conservative upper bound on the
// PKSSTENC V1 header and per-chunk framing/AEAD overhead for a plaintext SST
// of plainSize bytes, used by disk admission before encrypted upload.
func EstimateSSTEnvelopeOverhead(plainSize int64) int64 {
	if plainSize <= 0 {
		return 4 << 10
	}
	const (
		maxHeaderBytes      = 4 << 10
		perChunkOverheadMax = 256
	)
	chunks := (plainSize + SSTEnvelopeChunkSize - 1) / SSTEnvelopeChunkSize
	return maxHeaderBytes + chunks*perChunkOverheadMax
}

// Encryptor encrypts plaintext chunks using a single data encryption key (DEK).
type Encryptor interface {
	Encrypt(plainText []byte) ([]byte, error)
}

// Decryptor decrypts ciphertext chunks using a single data encryption key (DEK).
type Decryptor interface {
	Decrypt(cipherText []byte) ([]byte, error)
}

// Cipher provides per-file encryptors and decryptors for PKIndex SST objects.
type Cipher interface {
	GetEncryptor(ezID, collectionID int64) (Encryptor, []byte, error)
	GetDecryptor(ezID, collectionID int64, safeKey []byte) (Decryptor, error)
}

// CipherScope binds a Store to an encryption zone and collection.
// EzID == 0 means plaintext; EzID > 0 enables CMEK encryption.
type CipherScope struct {
	EzID         int64
	CollectionID int64
}

// Enabled reports whether CMEK encryption is active for this scope.
func (s CipherScope) Enabled() bool {
	return s.EzID > 0
}

type hookCipherAdapter struct {
	cipher hook.Cipher
}

func (a *hookCipherAdapter) GetEncryptor(ezID, collectionID int64) (Encryptor, []byte, error) {
	return a.cipher.GetEncryptor(ezID, collectionID)
}

func (a *hookCipherAdapter) GetDecryptor(ezID, collectionID int64, safeKey []byte) (Decryptor, error) {
	return a.cipher.GetDecryptor(ezID, collectionID, safeKey)
}

// AdaptHookCipher adapts a Milvus hook.Cipher to the narrower pkindex.Cipher
// interface. It returns nil when c is nil so callers preserve fail-closed behavior.
func AdaptHookCipher(c hook.Cipher) Cipher {
	if c == nil {
		return nil
	}
	return &hookCipherAdapter{cipher: c}
}

// EncryptSST streams plaintext from r (whose exact length must be plainSize) into
// w using the PKSSTENC V1 streaming chunked envelope format.
//
// Format:
//   - Header: Magic("PKSSTENC", 8B) | Version(u16 BE = 1) | Flags(u16 BE = 0) |
//     EzID(i64 BE) | PlainFileSize(i64 BE) | EDEKLen(u16 BE) | EDEK(EDEKLen B)
//   - Chunk frames (1 MiB plaintext chunks): [CipherLen(u32 BE)][CipherBytes]
//
// Cipher/KMS errors (including nil cipher) are marked ErrUnavailable. Source
// read and sink write errors are returned unwrapped so callers can classify I/O
// vs object-store failures accurately.
func EncryptSST(r io.Reader, plainSize int64, w io.Writer, cipher Cipher, scope CipherScope) error {
	if !scope.Enabled() {
		return errors.Mark(errors.Newf("invalid encryption scope ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrCorrupted)
	}
	if plainSize < 0 {
		return errors.Mark(errors.Newf("invalid negative plaintext size %d", plainSize), ErrCorrupted)
	}
	if cipher == nil {
		return errors.Mark(errors.Newf("cipher unavailable for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}

	encryptor, edek, err := cipher.GetEncryptor(scope.EzID, scope.CollectionID)
	if err != nil {
		return errors.Mark(errors.Wrapf(err, "get encryptor for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}
	if encryptor == nil {
		return errors.Mark(errors.Newf("cipher returned nil encryptor for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}
	if len(edek) == 0 || len(edek) > math.MaxUint16 {
		return errors.Mark(errors.Newf("invalid EDEK length %d for ezID=%d collectionID=%d", len(edek), scope.EzID, scope.CollectionID), ErrUnavailable)
	}

	var fixed [sstEnvelopeFixedHeaderSize]byte
	copy(fixed[0:8], SSTEnvelopeMagic)
	binary.BigEndian.PutUint16(fixed[8:10], SSTEnvelopeVersion)
	binary.BigEndian.PutUint16(fixed[10:12], sstEnvelopeFlags)
	binary.BigEndian.PutUint64(fixed[12:20], uint64(scope.EzID))
	binary.BigEndian.PutUint64(fixed[20:28], uint64(plainSize))
	binary.BigEndian.PutUint16(fixed[28:30], uint16(len(edek)))

	if _, err := w.Write(fixed[:]); err != nil {
		return err
	}
	if _, err := w.Write(edek); err != nil {
		return err
	}

	var plainBuf []byte
	if plainSize > 0 {
		bufSize := int64(SSTEnvelopeChunkSize)
		if plainSize < bufSize {
			bufSize = plainSize
		}
		plainBuf = make([]byte, bufSize)
	} else {
		plainBuf = make([]byte, 1)
	}

	var lenBuf [4]byte
	var totalRead int64
	for {
		n, readErr := io.ReadFull(r, plainBuf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return readErr
		}
		if n > 0 {
			if int64(n) > plainSize-totalRead {
				return MarkIO(errors.Newf("source size exceeded declared %d bytes", plainSize), "encrypt SST")
			}
			cipherChunk, err := encryptor.Encrypt(plainBuf[:n:n])
			if err != nil {
				return errors.Mark(errors.Wrapf(err, "encrypt SST chunk for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
			}
			if len(cipherChunk) == 0 || uint64(len(cipherChunk)) > math.MaxUint32 {
				return errors.Mark(errors.Newf("invalid ciphertext chunk length %d for ezID=%d collectionID=%d", len(cipherChunk), scope.EzID, scope.CollectionID), ErrUnavailable)
			}
			binary.BigEndian.PutUint32(lenBuf[:], uint32(len(cipherChunk)))
			if _, err := w.Write(lenBuf[:]); err != nil {
				return err
			}
			if _, err := w.Write(cipherChunk); err != nil {
				return err
			}
			totalRead += int64(n)
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
	}

	if totalRead != plainSize {
		return MarkIO(errors.Newf("source size %d does not match declared %d bytes", totalRead, plainSize), "encrypt SST")
	}
	return nil
}

// DecryptSST reads a PKSSTENC V1 envelope from r, validates its header against
// scope, decrypts every chunk frame sequentially using cipher, writes plaintext
// to w, and verifies both the exact plaintext size and exact EOF.
//
// Cipher/KMS acquisition errors (including nil cipher) are marked ErrUnavailable.
// Format, header, authentication/decryption, truncation, size mismatch, and
// trailing-byte errors are marked ErrCorrupted. Underlying reader/writer errors
// (other than EOF/ErrUnexpectedEOF) are returned unwrapped for caller classification.
func DecryptSST(r io.Reader, w io.Writer, cipher Cipher, scope CipherScope) error {
	if !scope.Enabled() {
		return errors.Mark(errors.Newf("invalid decryption scope ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrCorrupted)
	}
	if cipher == nil {
		return errors.Mark(errors.Newf("cipher unavailable for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}

	var fixed [sstEnvelopeFixedHeaderSize]byte
	if _, err := io.ReadFull(r, fixed[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errors.Mark(errors.Wrap(err, "truncated encrypted SST header"), ErrCorrupted)
		}
		return err
	}

	if string(fixed[0:8]) != SSTEnvelopeMagic {
		return errors.Mark(errors.Newf("invalid encrypted SST magic"), ErrCorrupted)
	}
	version := binary.BigEndian.Uint16(fixed[8:10])
	if version != SSTEnvelopeVersion {
		return errors.Mark(errors.Newf("unsupported encrypted SST version %d", version), ErrCorrupted)
	}
	flags := binary.BigEndian.Uint16(fixed[10:12])
	if flags != sstEnvelopeFlags {
		return errors.Mark(errors.Newf("unsupported encrypted SST flags %d", flags), ErrCorrupted)
	}
	ezID := int64(binary.BigEndian.Uint64(fixed[12:20]))
	if ezID != scope.EzID {
		return errors.Mark(errors.Newf("encrypted SST ezID mismatch: header=%d expected=%d", ezID, scope.EzID), ErrCorrupted)
	}
	plainSize := int64(binary.BigEndian.Uint64(fixed[20:28]))
	if plainSize < 0 {
		return errors.Mark(errors.Newf("invalid encrypted SST plaintext size %d", plainSize), ErrCorrupted)
	}
	edekLen := binary.BigEndian.Uint16(fixed[28:30])
	if edekLen == 0 {
		return errors.Mark(errors.Newf("encrypted SST has empty EDEK"), ErrCorrupted)
	}

	edek := make([]byte, edekLen)
	if _, err := io.ReadFull(r, edek); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return errors.Mark(errors.Wrap(err, "truncated encrypted SST EDEK"), ErrCorrupted)
		}
		return err
	}

	decryptor, err := cipher.GetDecryptor(scope.EzID, scope.CollectionID, edek)
	if err != nil {
		return errors.Mark(errors.Wrapf(err, "get decryptor for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}
	if decryptor == nil {
		return errors.Mark(errors.Newf("cipher returned nil decryptor for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}

	var (
		totalPlain int64
		lenBuf     [4]byte
		cipherBuf  []byte
	)
	const reusableBufCap = SSTEnvelopeChunkSize + 4096

	for totalPlain < plainSize {
		if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return errors.Mark(errors.Wrapf(err, "truncated encrypted SST at plaintext offset %d/%d", totalPlain, plainSize), ErrCorrupted)
			}
			return err
		}

		cipherLen := binary.BigEndian.Uint32(lenBuf[:])
		if cipherLen == 0 || cipherLen > maxCipherChunkSize {
			return errors.Mark(errors.Newf("invalid encrypted SST chunk length %d", cipherLen), ErrCorrupted)
		}

		var chunkCipher []byte
		if int(cipherLen) <= reusableBufCap {
			if cap(cipherBuf) < int(cipherLen) {
				cipherBuf = make([]byte, cipherLen)
			}
			chunkCipher = cipherBuf[:cipherLen]
			if _, err := io.ReadFull(r, chunkCipher); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return errors.Mark(errors.Wrapf(err, "truncated encrypted SST chunk at plaintext offset %d/%d", totalPlain, plainSize), ErrCorrupted)
				}
				return err
			}
		} else {
			chunkCipher, err = io.ReadAll(io.LimitReader(r, int64(cipherLen)))
			if err != nil {
				return err
			}
			if uint32(len(chunkCipher)) != cipherLen {
				return errors.Mark(errors.Newf("truncated encrypted SST chunk: got %d want %d bytes", len(chunkCipher), cipherLen), ErrCorrupted)
			}
		}

		plainChunk, err := decryptor.Decrypt(chunkCipher)
		if err != nil {
			return errors.Mark(errors.Wrapf(err, "decrypt SST chunk at plaintext offset %d", totalPlain), ErrCorrupted)
		}
		if len(plainChunk) == 0 {
			return errors.Mark(errors.Newf("empty decrypted SST chunk at plaintext offset %d", totalPlain), ErrCorrupted)
		}
		if int64(len(plainChunk)) > plainSize-totalPlain {
			return errors.Mark(errors.Newf("decrypted SST size exceeds declared plaintext size %d", plainSize), ErrCorrupted)
		}
		if _, err := w.Write(plainChunk); err != nil {
			return err
		}
		totalPlain += int64(len(plainChunk))
	}

	var trail [1]byte
	_, err = io.ReadFull(r, trail[:])
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		return errors.Mark(errors.Newf("unexpected trailing bytes after encrypted SST payload (plainSize=%d)", plainSize), ErrCorrupted)
	}
	return err
}
