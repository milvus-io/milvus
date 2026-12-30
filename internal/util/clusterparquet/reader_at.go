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

package clusterparquet

import (
	"bytes"
	"context"
	"io"
	"sync"

	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/metadata"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// transportReadError marks an underlying object-storage / I/O / context failure
// returned by RangeReadFunc or an external ReaderAtSeeker so Parquet read boundaries
// preserve retryable storage and cancellation errors instead of mapping them to ErrDataIntegrity.
type transportReadError struct {
	err error
}

func (e *transportReadError) Error() string {
	return e.err.Error()
}

func (e *transportReadError) Unwrap() error {
	return e.err
}

func isWrappedTransportErr(err error) bool {
	var te *transportReadError
	return errors.As(err, &te)
}

type transportErrProvider interface {
	transportError() error
}

const maxFooterTailCacheBytes = 128 * 1024

type trackedReaderAtSeeker struct {
	inner     parquet.ReaderAtSeeker
	mu        sync.Mutex
	tErr      error
	tailStart int64
	tailBuf   []byte
}

func newTrackedReaderAtSeeker(r parquet.ReaderAtSeeker) *trackedReaderAtSeeker {
	if tr, ok := r.(*trackedReaderAtSeeker); ok {
		return tr
	}
	return &trackedReaderAtSeeker{inner: r}
}

func (t *trackedReaderAtSeeker) recordTransportErr(err error) {
	t.mu.Lock()
	if t.tErr == nil {
		t.tErr = err
	}
	t.mu.Unlock()
}

func (t *trackedReaderAtSeeker) transportError() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tErr
}

func (t *trackedReaderAtSeeker) shouldClassifyAsTransport(err error) bool {
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, merr.ErrDataIntegrity) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || isWrappedTransportErr(err) {
		return true
	}
	switch t.inner.(type) {
	case *bytes.Reader, *SizedReaderAtSeeker:
		// bytes.Reader is purely in-memory, and SizedReaderAtSeeker already wraps
		// every s.readAt failure in *transportReadError (leaving only short-slice
		// io.ErrUnexpectedEOF or parameter errors unwrapped).
		return false
	default:
		return !errors.Is(err, io.ErrUnexpectedEOF)
	}
}

func (t *trackedReaderAtSeeker) ReadAt(p []byte, off int64) (int, error) {
	if len(p) > 0 {
		t.mu.Lock()
		tStart := t.tailStart
		tBuf := t.tailBuf
		t.mu.Unlock()
		tEnd := tStart + int64(len(tBuf))
		reqEnd := off + int64(len(p))
		if len(tBuf) > 0 && off >= tStart && reqEnd <= tEnd {
			return copy(p, tBuf[off-tStart:reqEnd-tStart]), nil
		}
	}
	n, err := t.inner.ReadAt(p, off)
	if err != nil && t.shouldClassifyAsTransport(err) {
		raw := err
		var te *transportReadError
		if errors.As(err, &te) {
			raw = te.err
		} else {
			err = &transportReadError{err: err}
		}
		t.recordTransportErr(raw)
	} else if n > 0 && n <= maxFooterTailCacheBytes && (err == nil || errors.Is(err, io.EOF)) {
		t.mu.Lock()
		if len(t.tailBuf) == 0 {
			t.tailStart = off
			t.tailBuf = append(t.tailBuf[:0], p[:n]...)
		}
		t.mu.Unlock()
	}
	return n, err
}

func (t *trackedReaderAtSeeker) Seek(offset int64, whence int) (int64, error) {
	pos, err := t.inner.Seek(offset, whence)
	if err != nil && t.shouldClassifyAsTransport(err) {
		raw := err
		var te *transportReadError
		if errors.As(err, &te) {
			raw = te.err
		} else {
			err = &transportReadError{err: err}
		}
		t.recordTransportErr(raw)
	}
	return pos, err
}

// wrapParquetReadError preserves context.Canceled, context.DeadlineExceeded, and
// underlying transport/storage errors (e.g. merr.ErrIoFailed, merr.ErrIoTooManyRequests),
// mapping only genuine Parquet format/schema/row corruption to merr.ErrDataIntegrity.
func wrapParquetReadError(ctx context.Context, tp transportErrProvider, err error, msg string) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, merr.ErrDataIntegrity) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var te *transportReadError
	if errors.As(err, &te) {
		if errors.Is(te.err, context.Canceled) || errors.Is(te.err, context.DeadlineExceeded) {
			return te.err
		}
		return merr.Wrap(te.err, msg)
	}
	if tp != nil {
		if tErr := tp.transportError(); tErr != nil {
			if errors.Is(tErr, context.Canceled) || errors.Is(tErr, context.DeadlineExceeded) {
				return tErr
			}
			return merr.Wrap(tErr, msg)
		}
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
	}
	return merr.WrapErrDataIntegrity(err, "%s", msg)
}

// RangeReadFunc reads an exact in-bounds byte range [offset, offset+length) from an object.
type RangeReadFunc func(ctx context.Context, offset, length int64) ([]byte, error)

// ChunkRangeReader is satisfied natively by storage.ChunkManager without importing internal/storage.
type ChunkRangeReader interface {
	ReadAt(ctx context.Context, filePath string, off int64, length int64) ([]byte, error)
}

// NewChunkRangeReadFunc binds a ChunkRangeReader (such as storage.ChunkManager) and path into a RangeReadFunc.
func NewChunkRangeReadFunc(cm ChunkRangeReader, filePath string) RangeReadFunc {
	return func(ctx context.Context, offset, length int64) ([]byte, error) {
		return cm.ReadAt(ctx, filePath, offset, length)
	}
}

// NewBytesReaderAtSeeker wraps an in-memory Parquet byte slice as a parquet.ReaderAtSeeker.
func NewBytesReaderAtSeeker(data []byte) parquet.ReaderAtSeeker {
	return bytes.NewReader(data)
}

// SizedReaderAtSeeker implements parquet.ReaderAtSeeker over a known fileSize and RangeReadFunc,
// clamping reads strictly to [0, fileSize) so object-storage and local ReadAt never hit out-of-range errors
// and zero HEAD/Stat RPCs are required.
type SizedReaderAtSeeker struct {
	ctx      context.Context
	fileSize int64
	pos      int64
	readAt   RangeReadFunc
}

func NewSizedReaderAtSeeker(ctx context.Context, fileSize int64, readAt RangeReadFunc) (*SizedReaderAtSeeker, error) {
	if fileSize <= 0 || readAt == nil {
		return nil, merr.WrapErrParameterInvalidMsg("invalid SizedReaderAtSeeker size=%d", fileSize)
	}
	return &SizedReaderAtSeeker{
		ctx:      ctx,
		fileSize: fileSize,
		readAt:   readAt,
	}, nil
}

func (s *SizedReaderAtSeeker) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("negative ReadAt offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= s.fileSize {
		return 0, io.EOF
	}
	avail := s.fileSize - off
	reqLen := int64(len(p))
	hitEOF := false
	if reqLen > avail {
		reqLen = avail
		hitEOF = true
	}
	chunk, err := s.readAt(s.ctx, off, reqLen)
	if err != nil {
		return 0, &transportReadError{err: err}
	}
	n := copy(p, chunk)
	if int64(n) < reqLen {
		return n, io.ErrUnexpectedEOF
	}
	if hitEOF {
		return n, io.EOF
	}
	return n, nil
}

func (s *SizedReaderAtSeeker) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = s.pos + offset
	case io.SeekEnd:
		next = s.fileSize + offset
	default:
		return 0, merr.WrapErrParameterInvalidMsg("invalid Seek whence %d", whence)
	}
	if next < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("negative Seek position %d", next)
	}
	s.pos = next
	return s.pos, nil
}

func kvMetadataMap(kv metadata.KeyValueMetadata) map[string]string {
	out := make(map[string]string, len(kv))
	for _, entry := range kv {
		if entry != nil && entry.Value != nil {
			out[entry.Key] = *entry.Value
		}
	}
	return out
}
