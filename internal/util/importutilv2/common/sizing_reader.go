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

package common

import (
	"context"
	"io"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// SizingReaderAt serves sizing and Parquet scans without opening a full-object stream.
// The object size distinguishes a normal EOF from a truncated range response.
type SizingReaderAt struct {
	ctx      context.Context
	cm       storage.ChunkManager
	path     string
	size     int64
	off      int64
	attempts uint
}

func NewSizingReaderAt(ctx context.Context, cm storage.ChunkManager, path string) (*SizingReaderAt, error) {
	size, err := cm.Size(ctx, path) // Size retries internally.
	if err != nil {
		return nil, objectstorage.ToMilvusIoError(path, err)
	}
	return &SizingReaderAt{
		ctx:      ctx,
		cm:       cm,
		path:     path,
		size:     size,
		attempts: retry.MaxAttemptsFromContextOrDefault(ctx, paramtable.Get().CommonCfg.StorageReadRetryAttempts.GetAsUint()),
	}, nil
}

// FileSize returns the object size observed when the reader was created, so a
// caller inspecting a trailer does not pay a second Size call for it.
func (r *SizingReaderAt) FileSize() int64 {
	return r.size
}

// ReadRange returns the requested bytes directly so a prefetch can retain the
// response without a second allocation. Only the failed range is retried.
func (r *SizingReaderAt) ReadRange(ctx context.Context, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 || length > r.size-off {
		return nil, merr.WrapErrParameterInvalidMsg("invalid read range at %d of length %d for size %d", off, length, r.size)
	}
	if length == 0 {
		return nil, nil
	}
	var data []byte
	err := retry.Handle(ctx, func() (bool, error) {
		b, err := r.cm.ReadAt(ctx, r.path, off, length)
		if err == nil || errors.Is(err, io.EOF) {
			if int64(len(b)) == length {
				data = b
				return false, nil
			}
			err = io.ErrUnexpectedEOF
		}
		if merr.IsCanceledOrTimeout(err) || merr.GetErrorType(err) == merr.InputError {
			return false, err
		}
		// Unclassified transport failures still get the range retry budget.
		err = objectstorage.ToMilvusIoError(r.path, err)
		return !merr.IsNonRetryableErr(err), err
	}, retry.Attempts(r.attempts))
	return data, err
}

func (r *SizingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("negative read offset %d", off)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}
	data, err := r.ReadRange(r.ctx, off, min(int64(len(p)), r.size-off))
	if err != nil {
		return 0, err
	}
	n := copy(p, data)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (r *SizingReaderAt) Read(p []byte) (int, error) {
	n, err := r.ReadAt(p, r.off)
	r.off += int64(n)
	return n, err
}

func (r *SizingReaderAt) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.off + offset
	case io.SeekEnd:
		abs = r.size + offset
	default:
		return 0, merr.WrapErrParameterInvalidMsg("invalid seek whence %d", whence)
	}
	if abs < 0 {
		return 0, merr.WrapErrParameterInvalidMsg("negative seek position %d", abs)
	}
	r.off = abs
	return abs, nil
}
