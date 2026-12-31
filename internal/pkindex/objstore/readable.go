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

package objstore

import (
	"context"
	"encoding/binary"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/objstorage"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// openHeadWindowBytes is the initial header range fetched on encrypted open
	// (covers the 34-byte fixed header plus typical KMS EDEKs).
	openHeadWindowBytes int64 = 4 << 10

	// openTailWindowBytes is the initial tail range pre-warmed on open. For
	// plaintext tables it covers Footer + MetaIndex + Properties; for encrypted
	// tables it covers SeekFooter + FrameIndex (up to ~8 GiB SSTs) and often the
	// last encrypted frame as well.
	openTailWindowBytes int64 = 64 << 10

	// readAheadBytes is the sequential read-ahead window buffered per ReadHandle
	// so sequential 4 KiB Pebble block reads amortize into 4 MiB range GETs.
	readAheadBytes int64 = 4 << 20
)

var _ pkindex.ReadableStore = (*Store)(nil)

// OpenReadable opens key for streaming range reads without downloading the full
// object to local disk. Both plaintext SSTs and Seekable PKSSTENC V1 encrypted
// SSTs are supported.
//
// When expectedPlainSize >= 0, a mismatch against the object's plaintext length
// fails immediately with pkindex.ErrCorrupted. Format, truncation, short-read,
// downgrade, and frame-authentication failures are marked pkindex.ErrCorrupted.
// Transient object-storage errors (HTTP 503/429, network timeouts, context
// cancellation) and KMS/cipher unavailability are marked pkindex.ErrUnavailable.
//
// The ctx passed to OpenReadable governs only the open handshake (HEAD +
// header/tail GETs). Subsequent ReadAt calls on the returned Readable and its
// ReadHandles use the ctx passed to each ReadAt call.
func (s *Store) OpenReadable(ctx context.Context, key string, expectedPlainSize int64) (objstorage.Readable, error) {
	if s.scope.EzID < 0 {
		return nil, errors.Mark(errors.Newf("invalid negative ezID %d for open readable %s", s.scope.EzID, key), pkindex.ErrCorrupted)
	}
	if err := ctx.Err(); err != nil {
		return nil, markRead(err, "open readable %s", key)
	}

	objSize, err := s.cm.Size(ctx, key)
	if err != nil {
		return nil, markRead(err, "stat %s", key)
	}
	if objSize < 0 {
		return nil, errors.Mark(errors.Newf("invalid negative object size %d for %s", objSize, key), pkindex.ErrCorrupted)
	}

	if !s.scope.Enabled() {
		return s.openPlaintextReadable(ctx, key, objSize, expectedPlainSize)
	}
	return s.openEncryptedReadable(ctx, key, objSize, expectedPlainSize)
}

func (s *Store) openPlaintextReadable(ctx context.Context, key string, objSize, expectedPlainSize int64) (objstorage.Readable, error) {
	if expectedPlainSize >= 0 && objSize != expectedPlainSize {
		return nil, errors.Mark(errors.Newf("plaintext SST %s size %d does not match expected %d", key, objSize, expectedPlainSize), pkindex.ErrCorrupted)
	}

	tailStart := max(int64(0), objSize-openTailWindowBytes)
	tailLen := objSize - tailStart
	needSeparateHead := objSize >= int64(len(pkindex.SSTEnvelopeMagic)) && tailStart > 0

	var (
		tailBuf []byte
		headBuf []byte
	)
	if needSeparateHead {
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			var err error
			headBuf, err = s.readExactAt(gctx, key, 0, int64(len(pkindex.SSTEnvelopeMagic)))
			return err
		})
		g.Go(func() error {
			var err error
			tailBuf, err = s.readExactAt(gctx, key, tailStart, tailLen)
			return err
		})
		if err := g.Wait(); err != nil {
			return nil, err
		}
	} else if tailLen > 0 {
		var err error
		tailBuf, err = s.readExactAt(ctx, key, tailStart, tailLen)
		if err != nil {
			return nil, err
		}
		if len(tailBuf) >= len(pkindex.SSTEnvelopeMagic) {
			headBuf = tailBuf[:len(pkindex.SSTEnvelopeMagic)]
		}
	}

	if len(headBuf) >= len(pkindex.SSTEnvelopeMagic) && string(headBuf[:len(pkindex.SSTEnvelopeMagic)]) == pkindex.SSTEnvelopeMagic {
		return nil, errors.Mark(errors.Newf("unexpected encrypted SST envelope for plaintext open readable %s", key), pkindex.ErrCorrupted)
	}

	return &remoteReadable{
		store:          s,
		key:            key,
		objSize:        objSize,
		plainSize:      objSize,
		tailStart:      tailStart,
		tailBuf:        tailBuf,
		cachedFrameIdx: -1,
	}, nil
}

func (s *Store) openEncryptedReadable(ctx context.Context, key string, objSize, expectedPlainSize int64) (objstorage.Readable, error) {
	cipher := s.resolveCipher()
	if cipher == nil {
		return nil, errors.Mark(errors.Newf("cipher unavailable for open readable %s (ezID=%d collectionID=%d)", key, s.scope.EzID, s.scope.CollectionID), pkindex.ErrUnavailable)
	}
	if objSize < pkindex.SSTEnvelopeFixedHeaderSize+pkindex.SSTEnvelopeSeekFooterSize {
		return nil, errors.Mark(errors.Newf("encrypted SST %s too small (%d bytes)", key, objSize), pkindex.ErrCorrupted)
	}

	tailStart := max(int64(0), objSize-openTailWindowBytes)
	tailLen := objSize - tailStart

	var (
		headBuf []byte
		tailBuf []byte
	)
	if tailStart == 0 {
		var err error
		tailBuf, err = s.readExactAt(ctx, key, 0, objSize)
		if err != nil {
			return nil, err
		}
		headBuf = tailBuf
	} else {
		headLen := min(objSize, openHeadWindowBytes)
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			var err error
			headBuf, err = s.readExactAt(gctx, key, 0, headLen)
			return err
		})
		g.Go(func() error {
			var err error
			tailBuf, err = s.readExactAt(gctx, key, tailStart, tailLen)
			return err
		})
		if err := g.Wait(); err != nil {
			return nil, err
		}
	}

	hdr, err := pkindex.ParseSSTFixedHeader(headBuf[:pkindex.SSTEnvelopeFixedHeaderSize], s.scope)
	if err != nil {
		return nil, err
	}
	if expectedPlainSize >= 0 && hdr.PlainFileSize != expectedPlainSize {
		return nil, errors.Mark(errors.Newf("encrypted SST %s plaintext size %d does not match expected %d", key, hdr.PlainFileSize, expectedPlainSize), pkindex.ErrCorrupted)
	}

	if hdr.HeaderEnd <= uint64(len(headBuf)) {
		hdr.EDEK = append([]byte(nil), headBuf[pkindex.SSTEnvelopeFixedHeaderSize:hdr.HeaderEnd]...)
	} else {
		if hdr.HeaderEnd > uint64(objSize)-uint64(pkindex.SSTEnvelopeSeekFooterSize) {
			return nil, errors.Mark(errors.Newf("encrypted SST %s EDEK extends past seek footer (headerEnd=%d objSize=%d)", key, hdr.HeaderEnd, objSize), pkindex.ErrCorrupted)
		}
		edek, err := s.readExactAt(ctx, key, pkindex.SSTEnvelopeFixedHeaderSize, int64(hdr.EDEKLen))
		if err != nil {
			return nil, err
		}
		hdr.EDEK = edek
	}

	decryptor, err := cipher.GetDecryptor(s.scope.EzID, s.scope.CollectionID, hdr.EDEK)
	if err != nil {
		return nil, errors.Mark(errors.Wrapf(err, "get decryptor for %s (ezID=%d collectionID=%d)", key, s.scope.EzID, s.scope.CollectionID), pkindex.ErrUnavailable)
	}
	if decryptor == nil {
		return nil, errors.Mark(errors.Newf("cipher returned nil decryptor for %s (ezID=%d collectionID=%d)", key, s.scope.EzID, s.scope.CollectionID), pkindex.ErrUnavailable)
	}

	footerBytes := tailBuf[len(tailBuf)-pkindex.SSTEnvelopeSeekFooterSize:]
	ftr, err := pkindex.ParseSSTSeekFooter(footerBytes)
	if err != nil {
		return nil, err
	}

	// Anti-OOM pre-validation before allocating or issuing any follow-up ReadAt
	// for FrameIndex on multi-GiB SSTs.
	wantFrames := pkindex.ExpectedSSTFrameCount(hdr.PlainFileSize, hdr.ChunkSize)
	if uint64(ftr.FrameCount) != uint64(wantFrames) {
		return nil, errors.Mark(errors.Newf("encrypted SST %s frame count mismatch: footer=%d want=%d", key, ftr.FrameCount, wantFrames), pkindex.ErrCorrupted)
	}
	indexBytes := uint64(ftr.FrameCount) * pkindex.SSTFrameIndexEntrySize
	if indexBytes > pkindex.MaxSSTFrameIndexBytes {
		return nil, errors.Mark(errors.Newf("encrypted SST %s frame index size %d exceeds cap %d", key, indexBytes, pkindex.MaxSSTFrameIndexBytes), pkindex.ErrCorrupted)
	}
	tailMetaBytes := indexBytes + uint64(pkindex.SSTEnvelopeSeekFooterSize)
	if uint64(objSize) < tailMetaBytes || ftr.FrameIndexOffset != uint64(objSize)-tailMetaBytes {
		return nil, errors.Mark(errors.Newf("encrypted SST %s frame index offset mismatch: offset=%d indexBytes=%d objSize=%d", key, ftr.FrameIndexOffset, indexBytes, objSize), pkindex.ErrCorrupted)
	}
	if ftr.FrameIndexOffset < hdr.HeaderEnd {
		return nil, errors.Mark(errors.Newf("encrypted SST %s frame index offset %d precedes header end %d", key, ftr.FrameIndexOffset, hdr.HeaderEnd), pkindex.ErrCorrupted)
	}

	var frameIndexBytes []byte
	switch {
	case indexBytes == 0:
		frameIndexBytes = nil
	case ftr.FrameIndexOffset >= uint64(tailStart):
		relStart := ftr.FrameIndexOffset - uint64(tailStart)
		frameIndexBytes = tailBuf[relStart : relStart+indexBytes]
	default:
		missingLen := int64(uint64(tailStart) - ftr.FrameIndexOffset)
		prefix, err := s.readExactAt(ctx, key, int64(ftr.FrameIndexOffset), missingLen)
		if err != nil {
			return nil, err
		}
		overlapLen := indexBytes - uint64(missingLen)
		frameIndexBytes = make([]byte, indexBytes)
		copy(frameIndexBytes, prefix)
		copy(frameIndexBytes[missingLen:], tailBuf[:overlapLen])
	}

	offsets, err := pkindex.ValidateSSTFrameIndex(frameIndexBytes, footerBytes[:16], hdr, ftr, objSize)
	if err != nil {
		return nil, err
	}

	frameBounds := make([]uint64, len(offsets)+1)
	copy(frameBounds, offsets)
	frameBounds[len(offsets)] = ftr.FrameIndexOffset

	return &remoteReadable{
		store:          s,
		key:            key,
		objSize:        objSize,
		plainSize:      hdr.PlainFileSize,
		encrypted:      true,
		chunkSize:      hdr.ChunkSize,
		decryptor:      decryptor,
		frameBounds:    frameBounds,
		tailStart:      tailStart,
		tailBuf:        tailBuf,
		cachedFrameIdx: -1,
	}, nil
}

// readExactAt fetches exactly length bytes starting at off from s.cm.
// Because RemoteChunkManager.ReadAt swallows io.EOF and returns a short slice
// with err == nil, any short read is explicitly classified as ErrCorrupted.
// Likewise, a genuine io.EOF from LocalChunkManager.ReadAt indicates object
// truncation and is marked ErrCorrupted (while io.ErrUnexpectedEOF stays
// transient ErrUnavailable).
func (s *Store) readExactAt(ctx context.Context, key string, off, length int64) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, markRead(err, "readAt %s [%d:+%d]", key, off, length)
	}
	data, err := s.cm.ReadAt(ctx, key, off, length)
	if err != nil {
		if isTruncatedEOF(err) {
			return nil, errors.Mark(errors.Wrapf(err, "truncated readAt %s [%d:+%d]", key, off, length), pkindex.ErrCorrupted)
		}
		return nil, markRead(err, "readAt %s [%d:+%d]", key, off, length)
	}
	if int64(len(data)) != length {
		return nil, errors.Mark(errors.Newf("short readAt %s off=%d got=%d want=%d", key, off, len(data), length), pkindex.ErrCorrupted)
	}
	return data, nil
}

// isTruncatedEOF reports whether err represents a genuine object-EOF truncation
// (as opposed to a transient mid-stream transport io.ErrUnexpectedEOF).
// LocalChunkManager.ReadAt wraps os.File.ReadAt's io.EOF via merr.WrapErrIoFailed,
// which formats err.Error() without preserving io.EOF in the Unwrap chain.
func isTruncatedEOF(err error) bool {
	if errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	return errors.Is(err, merr.ErrIoFailed) &&
		!errors.Is(err, merr.ErrIoUnexpectEOF) &&
		strings.HasSuffix(err.Error(), ": EOF")
}

type remoteReadable struct {
	store     *Store
	key       string
	objSize   int64
	plainSize int64

	encrypted   bool
	chunkSize   int64
	decryptor   pkindex.Decryptor
	frameBounds []uint64 // length = FrameCount + 1; frameBounds[FrameCount] = FrameIndexOffset

	// tailBuf holds raw object bytes for [tailStart, objSize). Plaintext reads
	// and encrypted ciphertext spans within this range are served from memory.
	tailStart int64
	tailBuf   []byte

	// 1-frame decrypted plaintext cache so sequential metadata ReadAt calls
	// (Footer, MetaIndex, Properties, Index — all in the last frame) pay only
	// one GET + decrypt instead of repeating per Pebble metadata block.
	frameCacheMu    sync.RWMutex
	cachedFrameIdx  int
	cachedFrameData []byte

	closed atomic.Bool
}

var _ objstorage.Readable = (*remoteReadable)(nil)

func (r *remoteReadable) Size() int64 {
	return r.plainSize
}

func (r *remoteReadable) Close() error {
	r.closed.Store(true)
	r.frameCacheMu.Lock()
	r.cachedFrameIdx = -1
	r.cachedFrameData = nil
	r.frameCacheMu.Unlock()
	return nil
}

func (r *remoteReadable) getCachedFrame(frameIdx int) ([]byte, bool) {
	r.frameCacheMu.RLock()
	defer r.frameCacheMu.RUnlock()
	if r.cachedFrameIdx == frameIdx && r.cachedFrameData != nil {
		return r.cachedFrameData, true
	}
	return nil, false
}

func (r *remoteReadable) setCachedFrame(frameIdx int, plain []byte) {
	r.frameCacheMu.Lock()
	if !r.closed.Load() {
		r.cachedFrameIdx = frameIdx
		r.cachedFrameData = plain
	}
	r.frameCacheMu.Unlock()
}

func (r *remoteReadable) validateRange(off int64, length int) error {
	if r.closed.Load() {
		return errors.Mark(errors.Newf("readable %s is closed", r.key), pkindex.ErrUnavailable)
	}
	if off < 0 || int64(length) > r.plainSize || off > r.plainSize-int64(length) {
		return errors.Mark(errors.Newf("readAt %s out of range off=%d len=%d size=%d", r.key, off, length, r.plainSize), pkindex.ErrCorrupted)
	}
	return nil
}

func (r *remoteReadable) readRawSpan(ctx context.Context, off, length int64) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if len(r.tailBuf) > 0 && off >= r.tailStart && off+length <= r.objSize {
		rel := off - r.tailStart
		return r.tailBuf[rel : rel+length], nil
	}
	return r.store.readExactAt(ctx, r.key, off, length)
}

func (r *remoteReadable) expectedFramePlainLen(frameIdx int) int64 {
	framePlainStart := int64(frameIdx) * r.chunkSize
	rem := r.plainSize - framePlainStart
	if rem < r.chunkSize {
		return rem
	}
	return r.chunkSize
}

func (r *remoteReadable) decryptFrameRange(ctx context.Context, firstFrame, endFrame int) ([]byte, error) {
	cipherStart := int64(r.frameBounds[firstFrame])
	cipherEnd := int64(r.frameBounds[endFrame])
	raw, err := r.readRawSpan(ctx, cipherStart, cipherEnd-cipherStart)
	if err != nil {
		return nil, err
	}

	plainStart := int64(firstFrame) * r.chunkSize
	plainEnd := min(r.plainSize, int64(endFrame)*r.chunkSize)
	out := make([]byte, 0, plainEnd-plainStart)

	for f := firstFrame; f < endFrame; f++ {
		relStart := int64(r.frameBounds[f]) - cipherStart
		relEnd := int64(r.frameBounds[f+1]) - cipherStart
		frameBytes := raw[relStart:relEnd]
		if len(frameBytes) < 5 {
			return nil, errors.Mark(errors.Newf("encrypted SST %s frame %d truncated (%d bytes)", r.key, f, len(frameBytes)), pkindex.ErrCorrupted)
		}
		cipherLen := binary.BigEndian.Uint32(frameBytes[:4])
		if uint64(cipherLen) != uint64(len(frameBytes)-4) {
			return nil, errors.Mark(errors.Newf("encrypted SST %s frame %d cipherLen=%d does not match frame span %d", r.key, f, cipherLen, len(frameBytes)-4), pkindex.ErrCorrupted)
		}
		plainChunk, err := r.decryptor.Decrypt(frameBytes[4:])
		if err != nil {
			return nil, errors.Mark(errors.Wrapf(err, "decrypt SST %s frame %d", r.key, f), pkindex.ErrCorrupted)
		}
		wantPlain := r.expectedFramePlainLen(f)
		if int64(len(plainChunk)) != wantPlain {
			return nil, errors.Mark(errors.Newf("encrypted SST %s frame %d plain length %d does not match expected %d", r.key, f, len(plainChunk), wantPlain), pkindex.ErrCorrupted)
		}
		out = append(out, plainChunk...)
	}
	return out, nil
}

func (r *remoteReadable) ReadAt(ctx context.Context, p []byte, off int64) error {
	if err := r.validateRange(off, len(p)); err != nil {
		return err
	}
	if len(p) == 0 {
		return nil
	}
	if !r.encrypted {
		data, err := r.readRawSpan(ctx, off, int64(len(p)))
		if err != nil {
			return err
		}
		copy(p, data)
		return nil
	}

	firstFrame := int(off / r.chunkSize)
	lastFrame := int((off + int64(len(p)) - 1) / r.chunkSize)
	if firstFrame == lastFrame {
		if cached, ok := r.getCachedFrame(firstFrame); ok {
			rel := off - int64(firstFrame)*r.chunkSize
			copy(p, cached[rel:rel+int64(len(p))])
			return nil
		}
	}
	plain, err := r.decryptFrameRange(ctx, firstFrame, lastFrame+1)
	if err != nil {
		return err
	}
	if firstFrame == lastFrame {
		r.setCachedFrame(firstFrame, plain)
	}
	rel := off - int64(firstFrame)*r.chunkSize
	copy(p, plain[rel:rel+int64(len(p))])
	return nil
}

func (r *remoteReadable) NewReadHandle(ctx context.Context) objstorage.ReadHandle {
	return &remoteReadHandle{r: r, ctx: ctx}
}

type remoteReadHandle struct {
	r      *remoteReadable
	ctx    context.Context
	closed bool

	winStart int64
	winBuf   []byte
}

var _ objstorage.ReadHandle = (*remoteReadHandle)(nil)

func (h *remoteReadHandle) ReadAt(ctx context.Context, p []byte, off int64) error {
	if h.closed {
		return errors.Mark(errors.Newf("read handle for %s is closed", h.r.key), pkindex.ErrUnavailable)
	}
	if err := h.r.validateRange(off, len(p)); err != nil {
		return err
	}
	if len(p) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = h.ctx
	}

	end := off + int64(len(p))
	if len(h.winBuf) > 0 && off >= h.winStart && end <= h.winStart+int64(len(h.winBuf)) {
		copy(p, h.winBuf[off-h.winStart:end-h.winStart])
		return nil
	}
	if !h.r.encrypted && len(h.r.tailBuf) > 0 && off >= h.r.tailStart && end <= h.r.objSize {
		copy(p, h.r.tailBuf[off-h.r.tailStart:end-h.r.tailStart])
		return nil
	}

	if !h.r.encrypted {
		winEnd := min(h.r.plainSize, max(end, off+readAheadBytes))
		buf, err := h.r.readRawSpan(ctx, off, winEnd-off)
		if err != nil {
			return err
		}
		h.winStart = off
		h.winBuf = buf
		copy(p, buf[:len(p)])
		return nil
	}

	firstFrame := int(off / h.r.chunkSize)
	lastFrame := int((end - 1) / h.r.chunkSize)
	framesPerWindow := int(max(int64(1), readAheadBytes/h.r.chunkSize))
	frameCount := len(h.r.frameBounds) - 1
	endFrame := min(frameCount, max(lastFrame+1, firstFrame+framesPerWindow))

	var (
		buf []byte
		err error
	)
	if endFrame == firstFrame+1 {
		if cached, ok := h.r.getCachedFrame(firstFrame); ok {
			buf = cached
		}
	}
	if buf == nil {
		buf, err = h.r.decryptFrameRange(ctx, firstFrame, endFrame)
		if err != nil {
			return err
		}
		if endFrame == firstFrame+1 {
			h.r.setCachedFrame(firstFrame, buf)
		}
	}
	h.winStart = int64(firstFrame) * h.r.chunkSize
	h.winBuf = buf
	rel := off - h.winStart
	copy(p, buf[rel:rel+int64(len(p))])
	return nil
}

func (h *remoteReadHandle) Close() error {
	h.closed = true
	h.winBuf = nil
	return nil
}

func (h *remoteReadHandle) SetupForCompaction() {}

func (h *remoteReadHandle) RecordCacheHit(context.Context, int64, int64) {}
