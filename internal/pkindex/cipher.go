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
	"hash/crc32"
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

	// SSTEnvelopeChunkSize is the default plaintext chunk size (1 MiB) written per frame.
	SSTEnvelopeChunkSize = 1 << 20

	// minSSTEnvelopeChunkSize and maxSSTEnvelopeChunkSize bound valid Header.ChunkSize
	// values accepted by readers so future writers can tune chunk granularity without
	// bumping the envelope format version.
	minSSTEnvelopeChunkSize = 4 << 10
	maxSSTEnvelopeChunkSize = 1 << 20

	// SSTEnvelopeFixedHeaderSize is Magic(8) + Version(2) + Flags(2) + EzID(8) +
	// PlainFileSize(8) + ChunkSize(4) + EDEKLen(2).
	SSTEnvelopeFixedHeaderSize = 34

	// SSTEnvelopeFooterMagic identifies the fixed 28-byte SeekFooter at EOF.
	SSTEnvelopeFooterMagic = "PKSSTFTR"

	// SSTEnvelopeFooterVersion is the current SeekFooter wire format version.
	SSTEnvelopeFooterVersion uint16 = 1

	// sstEnvelopeFooterFlags is the reserved flags value for SeekFooter V1.
	sstEnvelopeFooterFlags uint16 = 0

	// SSTEnvelopeSeekFooterSize is FrameIndexOffset(8) + FrameCount(4) +
	// FooterVersion(2) + FooterFlags(2) + IndexCRC32C(4) + FooterMagic(8).
	SSTEnvelopeSeekFooterSize = 28

	// SSTFrameIndexEntrySize is the byte size of one uint64 BE FrameIndex entry.
	SSTFrameIndexEntrySize = 8
	sstFrameIndexEntrySize = SSTFrameIndexEntrySize

	// MaxCipherChunkSize bounds a single ciphertext frame to guard against OOM
	// on corrupted CipherLen fields while allowing arbitrary AEAD/envelope overhead.
	MaxCipherChunkSize = maxSSTEnvelopeChunkSize + (3 << 20)
	maxCipherChunkSize = MaxCipherChunkSize

	// MaxSSTFrameIndexBytes caps the total FrameIndex section size (64 MiB ->
	// up to 8,388,608 frames, i.e. 8 TiB at 1 MiB chunks) to prevent OOM when
	// parsing untrusted FrameCount fields during random-access open.
	MaxSSTFrameIndexBytes = 64 << 20

	// maxConsecutiveEmptyReads caps zero-byte non-error reads before returning io.ErrNoProgress.
	maxConsecutiveEmptyReads = 100
)

var sstIndexCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

// ExpectedSSTFrameCount returns the exact number of chunk frames required to
// encode plainSize bytes with chunkSize-byte plaintext chunks. It returns 0
// for plainSize <= 0 or chunkSize <= 0 and is overflow-safe for all positive
// int64 values.
func ExpectedSSTFrameCount(plainSize, chunkSize int64) int64 {
	if plainSize <= 0 || chunkSize <= 0 {
		return 0
	}
	return 1 + (plainSize-1)/chunkSize
}

func expectedFrameCount(plainSize, chunkSize int64) int64 {
	return ExpectedSSTFrameCount(plainSize, chunkSize)
}

// SSTEnvelopeHeader holds the validated fixed-header fields (and optional EDEK)
// of a Seekable PKSSTENC V1 object.
type SSTEnvelopeHeader struct {
	EzID          int64
	PlainFileSize int64
	ChunkSize     int64
	EDEKLen       uint16
	HeaderEnd     uint64
	EDEK          []byte
}

// ParseSSTFixedHeader parses and validates the fixed 34-byte Seekable PKSSTENC
// V1 header against scope. All format and scope mismatches return an error
// marked ErrCorrupted.
func ParseSSTFixedHeader(fixed []byte, scope CipherScope) (SSTEnvelopeHeader, error) {
	if !scope.Enabled() {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("invalid decryption scope ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrCorrupted)
	}
	if len(fixed) != SSTEnvelopeFixedHeaderSize {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("invalid encrypted SST fixed header length %d, want %d", len(fixed), SSTEnvelopeFixedHeaderSize), ErrCorrupted)
	}
	if string(fixed[0:8]) != SSTEnvelopeMagic {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("invalid encrypted SST magic"), ErrCorrupted)
	}
	version := binary.BigEndian.Uint16(fixed[8:10])
	if version != SSTEnvelopeVersion {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("unsupported encrypted SST version %d", version), ErrCorrupted)
	}
	flags := binary.BigEndian.Uint16(fixed[10:12])
	if flags != sstEnvelopeFlags {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("unsupported encrypted SST flags %d", flags), ErrCorrupted)
	}
	ezID := int64(binary.BigEndian.Uint64(fixed[12:20]))
	if ezID != scope.EzID {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("encrypted SST ezID mismatch: header=%d expected=%d", ezID, scope.EzID), ErrCorrupted)
	}
	plainSize := int64(binary.BigEndian.Uint64(fixed[20:28]))
	if plainSize < 0 {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("invalid encrypted SST plaintext size %d", plainSize), ErrCorrupted)
	}
	chunkSize := int64(binary.BigEndian.Uint32(fixed[28:32]))
	if chunkSize < minSSTEnvelopeChunkSize || chunkSize > maxSSTEnvelopeChunkSize {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("unsupported encrypted SST chunk size %d", chunkSize), ErrCorrupted)
	}
	if ExpectedSSTFrameCount(plainSize, chunkSize) > math.MaxUint32 {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("encrypted SST frame count exceeds max uint32 (plainSize=%d chunkSize=%d)", plainSize, chunkSize), ErrCorrupted)
	}
	edekLen := binary.BigEndian.Uint16(fixed[32:34])
	if edekLen == 0 {
		return SSTEnvelopeHeader{}, errors.Mark(errors.Newf("encrypted SST has empty EDEK"), ErrCorrupted)
	}
	return SSTEnvelopeHeader{
		EzID:          ezID,
		PlainFileSize: plainSize,
		ChunkSize:     chunkSize,
		EDEKLen:       edekLen,
		HeaderEnd:     uint64(SSTEnvelopeFixedHeaderSize) + uint64(edekLen),
	}, nil
}

// SSTSeekFooter holds the validated fixed 28-byte SeekFooter at EOF of a
// Seekable PKSSTENC V1 object.
type SSTSeekFooter struct {
	FrameIndexOffset uint64
	FrameCount       uint32
	IndexCRC32C      uint32
}

// ParseSSTSeekFooter parses and validates the fixed 28-byte SeekFooter at EOF.
// All format mismatches return an error marked ErrCorrupted.
func ParseSSTSeekFooter(buf []byte) (SSTSeekFooter, error) {
	if len(buf) != SSTEnvelopeSeekFooterSize {
		return SSTSeekFooter{}, errors.Mark(errors.Newf("invalid encrypted SST seek footer length %d, want %d", len(buf), SSTEnvelopeSeekFooterSize), ErrCorrupted)
	}
	if string(buf[20:28]) != SSTEnvelopeFooterMagic {
		return SSTSeekFooter{}, errors.Mark(errors.Newf("invalid encrypted SST seek footer magic"), ErrCorrupted)
	}
	footerVersion := binary.BigEndian.Uint16(buf[12:14])
	if footerVersion != SSTEnvelopeFooterVersion {
		return SSTSeekFooter{}, errors.Mark(errors.Newf("unsupported encrypted SST seek footer version %d", footerVersion), ErrCorrupted)
	}
	footerFlags := binary.BigEndian.Uint16(buf[14:16])
	if footerFlags != sstEnvelopeFooterFlags {
		return SSTSeekFooter{}, errors.Mark(errors.Newf("unsupported encrypted SST seek footer flags %d", footerFlags), ErrCorrupted)
	}
	return SSTSeekFooter{
		FrameIndexOffset: binary.BigEndian.Uint64(buf[0:8]),
		FrameCount:       binary.BigEndian.Uint32(buf[8:12]),
		IndexCRC32C:      binary.BigEndian.Uint32(buf[16:20]),
	}, nil
}

// ValidateSSTFrameIndex verifies FrameIndex and SeekFooter consistency, CRC-32C
// integrity, and per-frame offset bounds against hdr and objSize, returning the
// decoded absolute frame start offsets. All failures are marked ErrCorrupted.
func ValidateSSTFrameIndex(frameIndexBytes, footerPrefix16 []byte, hdr SSTEnvelopeHeader, ftr SSTSeekFooter, objSize int64) ([]uint64, error) {
	if len(footerPrefix16) != 16 {
		return nil, errors.Mark(errors.Newf("invalid seek footer prefix length %d, want 16", len(footerPrefix16)), ErrCorrupted)
	}
	if objSize < 0 {
		return nil, errors.Mark(errors.Newf("invalid negative object size %d", objSize), ErrCorrupted)
	}
	if hdr.PlainFileSize < 0 || hdr.ChunkSize < minSSTEnvelopeChunkSize || hdr.ChunkSize > maxSSTEnvelopeChunkSize {
		return nil, errors.Mark(errors.Newf("invalid encrypted SST header plainSize=%d chunkSize=%d", hdr.PlainFileSize, hdr.ChunkSize), ErrCorrupted)
	}
	if hdr.HeaderEnd < uint64(SSTEnvelopeFixedHeaderSize)+1 {
		return nil, errors.Mark(errors.Newf("invalid encrypted SST header end %d", hdr.HeaderEnd), ErrCorrupted)
	}

	wantFrames := ExpectedSSTFrameCount(hdr.PlainFileSize, hdr.ChunkSize)
	if uint64(ftr.FrameCount) != uint64(wantFrames) {
		return nil, errors.Mark(errors.Newf("encrypted SST frame count mismatch: footer=%d want=%d", ftr.FrameCount, wantFrames), ErrCorrupted)
	}

	indexBytes := uint64(ftr.FrameCount) * SSTFrameIndexEntrySize
	if indexBytes > MaxSSTFrameIndexBytes {
		return nil, errors.Mark(errors.Newf("encrypted SST frame index size %d exceeds cap %d", indexBytes, MaxSSTFrameIndexBytes), ErrCorrupted)
	}
	if uint64(len(frameIndexBytes)) != indexBytes {
		return nil, errors.Mark(errors.Newf("encrypted SST frame index length %d does not match expected %d", len(frameIndexBytes), indexBytes), ErrCorrupted)
	}

	tailBytes := indexBytes + uint64(SSTEnvelopeSeekFooterSize)
	if uint64(objSize) < tailBytes || ftr.FrameIndexOffset != uint64(objSize)-tailBytes {
		return nil, errors.Mark(errors.Newf("encrypted SST frame index offset mismatch: offset=%d indexBytes=%d objSize=%d", ftr.FrameIndexOffset, indexBytes, objSize), ErrCorrupted)
	}
	if ftr.FrameIndexOffset < hdr.HeaderEnd {
		return nil, errors.Mark(errors.Newf("encrypted SST frame index offset %d precedes header end %d", ftr.FrameIndexOffset, hdr.HeaderEnd), ErrCorrupted)
	}
	if uint64(ftr.FrameCount)*5 > ftr.FrameIndexOffset-hdr.HeaderEnd {
		return nil, errors.Mark(errors.Newf("encrypted SST payload span %d too small for %d frames", ftr.FrameIndexOffset-hdr.HeaderEnd, ftr.FrameCount), ErrCorrupted)
	}

	crcHash := crc32.New(sstIndexCRC32CTable)
	_, _ = crcHash.Write(frameIndexBytes)
	_, _ = crcHash.Write(footerPrefix16)
	if wantCRC := crcHash.Sum32(); ftr.IndexCRC32C != wantCRC {
		return nil, errors.Mark(errors.Newf("encrypted SST seek footer CRC mismatch: got 0x%08x want 0x%08x", ftr.IndexCRC32C, wantCRC), ErrCorrupted)
	}

	if ftr.FrameCount == 0 {
		if ftr.FrameIndexOffset != hdr.HeaderEnd {
			return nil, errors.Mark(errors.Newf("unexpected payload bytes %d in empty encrypted SST", ftr.FrameIndexOffset-hdr.HeaderEnd), ErrCorrupted)
		}
		return nil, nil
	}

	offsets := make([]uint64, ftr.FrameCount)
	for i := range offsets {
		offsets[i] = binary.BigEndian.Uint64(frameIndexBytes[i*SSTFrameIndexEntrySize : (i+1)*SSTFrameIndexEntrySize])
	}
	if offsets[0] != hdr.HeaderEnd {
		return nil, errors.Mark(errors.Newf("encrypted SST first frame offset %d does not match header end %d", offsets[0], hdr.HeaderEnd), ErrCorrupted)
	}
	for i, off := range offsets {
		nextOff := ftr.FrameIndexOffset
		if i+1 < len(offsets) {
			nextOff = offsets[i+1]
		}
		if nextOff <= off {
			return nil, errors.Mark(errors.Newf("encrypted SST frame offsets not strictly increasing at %d: %d -> %d", i, off, nextOff), ErrCorrupted)
		}
		span := nextOff - off
		if span < 5 || span > 4+MaxCipherChunkSize {
			return nil, errors.Mark(errors.Newf("encrypted SST frame %d span %d out of bounds [5, %d]", i, span, 4+MaxCipherChunkSize), ErrCorrupted)
		}
	}
	return offsets, nil
}

// readFullOrCorrupted reads exactly len(buf) bytes from r. Genuine stream
// truncation (io.EOF before len(buf) bytes) is marked ErrCorrupted, while any
// non-EOF error (including transport io.ErrUnexpectedEOF) is returned unwrapped
// so callers can classify transient transport errors as ErrUnavailable.
func readFullOrCorrupted(r io.Reader, buf []byte, format string, args ...any) error {
	var emptyReads int
	for len(buf) > 0 {
		n, err := r.Read(buf)
		if n > 0 {
			buf = buf[n:]
			emptyReads = 0
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if len(buf) == 0 {
					return nil
				}
				return errors.Mark(errors.Wrapf(io.ErrUnexpectedEOF, format, args...), ErrCorrupted)
			}
			return err
		}
		if n == 0 {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				return io.ErrNoProgress
			}
		}
	}
	return nil
}

// EstimateSSTEnvelopeOverhead returns a conservative upper bound on the
// Seekable PKSSTENC V1 header, per-chunk framing/AEAD, FrameIndex, and
// SeekFooter overhead for a plaintext SST of plainSize bytes, used by disk
// admission and in-memory buffer sizing before encrypted upload.
func EstimateSSTEnvelopeOverhead(plainSize int64) int64 {
	const (
		maxHeaderBytes            = 4 << 10 // covers 34B fixed header + typical KMS EDEK
		perChunkCipherOverheadMax = 256
		perChunkOverheadMax       = perChunkCipherOverheadMax + sstFrameIndexEntrySize
	)
	chunks := expectedFrameCount(plainSize, SSTEnvelopeChunkSize)
	return maxHeaderBytes + SSTEnvelopeSeekFooterSize + chunks*perChunkOverheadMax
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
// w in a single pass (without requiring io.Seeker) using the Seekable PKSSTENC V1
// chunked envelope format:
//   - Header (34 + EDEKLen B): Magic("PKSSTENC", 8B) | Version(u16 BE = 1) |
//     Flags(u16 BE = 0) | EzID(i64 BE) | PlainFileSize(i64 BE) |
//     ChunkSize(u32 BE = 1 MiB) | EDEKLen(u16 BE) | EDEK(EDEKLen B)
//   - Frames 0..FrameCount-1: [CipherLen(u32 BE)][CipherBytes]
//   - FrameIndex (FrameCount * 8 B): absolute u64 BE byte offsets of each frame's CipherLen
//   - SeekFooter (28 B): FrameIndexOffset(u64 BE) | FrameCount(u32 BE) |
//     FooterVersion(u16 BE = 1) | FooterFlags(u16 BE = 0) |
//     IndexCRC32C(u32 BE, Castagnoli over FrameIndex || SeekFooter[0:16]) |
//     FooterMagic("PKSSTFTR", 8B)
//
// Cipher/KMS errors (including nil cipher) are marked ErrUnavailable. Invalid
// scope, negative size, or frame count exceeding uint32 are marked ErrCorrupted.
// Source read and sink write errors are returned unwrapped so callers can
// classify I/O vs object-store failures accurately.
func EncryptSST(r io.Reader, plainSize int64, w io.Writer, cipher Cipher, scope CipherScope) error {
	if !scope.Enabled() {
		return errors.Mark(errors.Newf("invalid encryption scope ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrCorrupted)
	}
	if plainSize < 0 {
		return errors.Mark(errors.Newf("invalid negative plaintext size %d", plainSize), ErrCorrupted)
	}
	wantFrames := expectedFrameCount(plainSize, SSTEnvelopeChunkSize)
	if wantFrames > math.MaxUint32 {
		return errors.Mark(errors.Newf("encrypted SST frame count %d exceeds max uint32 (plainSize=%d)", wantFrames, plainSize), ErrCorrupted)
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

	var fixed [SSTEnvelopeFixedHeaderSize]byte
	copy(fixed[0:8], SSTEnvelopeMagic)
	binary.BigEndian.PutUint16(fixed[8:10], SSTEnvelopeVersion)
	binary.BigEndian.PutUint16(fixed[10:12], sstEnvelopeFlags)
	binary.BigEndian.PutUint64(fixed[12:20], uint64(scope.EzID))
	binary.BigEndian.PutUint64(fixed[20:28], uint64(plainSize))
	binary.BigEndian.PutUint32(fixed[28:32], uint32(SSTEnvelopeChunkSize))
	binary.BigEndian.PutUint16(fixed[32:34], uint16(len(edek)))

	if _, err := w.Write(fixed[:]); err != nil {
		return err
	}
	if _, err := w.Write(edek); err != nil {
		return err
	}

	curOff := uint64(SSTEnvelopeFixedHeaderSize) + uint64(len(edek))
	preallocFrames := wantFrames
	if preallocFrames > 1024 {
		preallocFrames = 1024
	}
	frameOffsets := make([]uint64, 0, preallocFrames)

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
			if len(cipherChunk) == 0 || len(cipherChunk) > maxCipherChunkSize {
				return errors.Mark(errors.Newf("invalid ciphertext chunk length %d for ezID=%d collectionID=%d", len(cipherChunk), scope.EzID, scope.CollectionID), ErrUnavailable)
			}
			frameOffsets = append(frameOffsets, curOff)
			binary.BigEndian.PutUint32(lenBuf[:], uint32(len(cipherChunk)))
			if _, err := w.Write(lenBuf[:]); err != nil {
				return err
			}
			if _, err := w.Write(cipherChunk); err != nil {
				return err
			}
			curOff += 4 + uint64(len(cipherChunk))
			totalRead += int64(n)
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
	}

	if totalRead != plainSize {
		return MarkIO(errors.Newf("source size %d does not match declared %d bytes", totalRead, plainSize), "encrypt SST")
	}

	frameIndexOffset := curOff
	crcHash := crc32.New(sstIndexCRC32CTable)
	var offBuf [sstFrameIndexEntrySize]byte
	for _, off := range frameOffsets {
		binary.BigEndian.PutUint64(offBuf[:], off)
		_, _ = crcHash.Write(offBuf[:])
		if _, err := w.Write(offBuf[:]); err != nil {
			return err
		}
	}

	var footer [SSTEnvelopeSeekFooterSize]byte
	binary.BigEndian.PutUint64(footer[0:8], frameIndexOffset)
	binary.BigEndian.PutUint32(footer[8:12], uint32(len(frameOffsets)))
	binary.BigEndian.PutUint16(footer[12:14], SSTEnvelopeFooterVersion)
	binary.BigEndian.PutUint16(footer[14:16], sstEnvelopeFooterFlags)
	_, _ = crcHash.Write(footer[0:16])
	binary.BigEndian.PutUint32(footer[16:20], crcHash.Sum32())
	copy(footer[20:28], SSTEnvelopeFooterMagic)
	if _, err := w.Write(footer[:]); err != nil {
		return err
	}
	return nil
}

// DecryptSST reads a Seekable PKSSTENC V1 envelope from r, validates its header
// against scope, decrypts every chunk frame sequentially using cipher, enforces
// exact per-frame plaintext length, stream-verifies FrameIndex, SeekFooter, and
// IndexCRC32C, writes plaintext to w, and checks exact EOF.
//
// Cipher/KMS acquisition errors (including nil cipher) are marked ErrUnavailable.
// Format, header, authentication/decryption, truncation, size mismatch,
// FrameIndex/SeekFooter mismatch, and trailing-byte errors are marked ErrCorrupted.
// Underlying non-EOF reader/writer errors (including transport io.ErrUnexpectedEOF)
// are returned unwrapped for caller classification.
func DecryptSST(r io.Reader, w io.Writer, cipher Cipher, scope CipherScope) error {
	if !scope.Enabled() {
		return errors.Mark(errors.Newf("invalid decryption scope ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrCorrupted)
	}
	if cipher == nil {
		return errors.Mark(errors.Newf("cipher unavailable for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)
	}

	var fixed [SSTEnvelopeFixedHeaderSize]byte
	if err := readFullOrCorrupted(r, fixed[:], "truncated encrypted SST header"); err != nil {
		return err
	}

	hdr, err := ParseSSTFixedHeader(fixed[:], scope)
	if err != nil {
		return err
	}
	plainSize := hdr.PlainFileSize
	chunkSize := hdr.ChunkSize
	edekLen := hdr.EDEKLen

	edek := make([]byte, edekLen)
	if err := readFullOrCorrupted(r, edek, "truncated encrypted SST EDEK"); err != nil {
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
		totalPlain    int64
		curOff        = uint64(SSTEnvelopeFixedHeaderSize) + uint64(edekLen)
		actualOffsets []uint64 // never preallocate from untrusted Header.PlainFileSize
		lenBuf        [4]byte
		cipherBuf     []byte
	)
	const reusableBufCap = maxSSTEnvelopeChunkSize + 4096

	for totalPlain < plainSize {
		if err := readFullOrCorrupted(r, lenBuf[:], "truncated encrypted SST at plaintext offset %d/%d", totalPlain, plainSize); err != nil {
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
			if err := readFullOrCorrupted(r, chunkCipher, "truncated encrypted SST chunk at plaintext offset %d/%d", totalPlain, plainSize); err != nil {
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
		wantPlain := chunkSize
		if rem := plainSize - totalPlain; rem < wantPlain {
			wantPlain = rem
		}
		if int64(len(plainChunk)) != wantPlain {
			return errors.Mark(errors.Newf("decrypted SST chunk length %d does not match expected %d at plaintext offset %d", len(plainChunk), wantPlain, totalPlain), ErrCorrupted)
		}
		if _, err := w.Write(plainChunk); err != nil {
			return err
		}
		actualOffsets = append(actualOffsets, curOff)
		curOff += 4 + uint64(cipherLen)
		totalPlain += wantPlain
	}

	crcHash := crc32.New(sstIndexCRC32CTable)
	var offBuf [sstFrameIndexEntrySize]byte
	for i, wantOff := range actualOffsets {
		if err := readFullOrCorrupted(r, offBuf[:], "truncated encrypted SST frame index at entry %d/%d", i, len(actualOffsets)); err != nil {
			return err
		}
		gotOff := binary.BigEndian.Uint64(offBuf[:])
		if gotOff != wantOff {
			return errors.Mark(errors.Newf("encrypted SST frame index mismatch at entry %d: got %d want %d", i, gotOff, wantOff), ErrCorrupted)
		}
		_, _ = crcHash.Write(offBuf[:])
	}

	var footer [SSTEnvelopeSeekFooterSize]byte
	if err := readFullOrCorrupted(r, footer[:], "truncated encrypted SST seek footer"); err != nil {
		return err
	}
	ftr, err := ParseSSTSeekFooter(footer[:])
	if err != nil {
		return err
	}
	if uint64(ftr.FrameCount) != uint64(len(actualOffsets)) {
		return errors.Mark(errors.Newf("encrypted SST seek footer frame count mismatch: footer=%d actual=%d", ftr.FrameCount, len(actualOffsets)), ErrCorrupted)
	}
	if ftr.FrameIndexOffset != curOff {
		return errors.Mark(errors.Newf("encrypted SST seek footer index offset mismatch: footer=%d actual=%d", ftr.FrameIndexOffset, curOff), ErrCorrupted)
	}
	_, _ = crcHash.Write(footer[0:16])
	if wantCRC := crcHash.Sum32(); ftr.IndexCRC32C != wantCRC {
		return errors.Mark(errors.Newf("encrypted SST seek footer CRC mismatch: got 0x%08x want 0x%08x", ftr.IndexCRC32C, wantCRC), ErrCorrupted)
	}

	var trail [1]byte
	var emptyReads int
	for {
		n, err := r.Read(trail[:])
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n > 0 {
			return errors.Mark(errors.Newf("unexpected trailing bytes after encrypted SST seek footer (plainSize=%d)", plainSize), ErrCorrupted)
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		emptyReads++
		if emptyReads >= maxConsecutiveEmptyReads {
			return io.ErrNoProgress
		}
	}
}
