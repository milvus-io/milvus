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

package unique

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/objstorage"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

const (
	// transferTimeout bounds whole-file UploadFile/DownloadFile transfers.
	transferTimeout = time.Hour
	// readRequestTimeout bounds OpenReadable handshakes and individual range
	// ReadAt requests so a stalled S3 socket cannot hang a worker indefinitely.
	readRequestTimeout = 5 * time.Minute
)

// Store is the object-storage contract required by PKUniqueJob tasks:
// file uploads/downloads, streaming OpenReadable range reads, and CMEK scoping.
// *objstore.Store satisfies Store.
type Store interface {
	pkindex.ReadableStore
	pkindex.ScopedStore
}

// StoreFactory creates a Store and ChunkManager for one task execution using
// the submitting cluster's StorageConfig. ChunkManager is used by PKScanSort
// only when reading legacy V1 L0 deltalogs.
type StoreFactory func(ctx context.Context, cfg *indexpb.StorageConfig) (Store, storage.ChunkManager, error)

type timedStore struct {
	store           pkindex.Store
	transferTimeout time.Duration
	readTimeout     time.Duration
}

func newTimedStore(store pkindex.Store, transferTO, readTO time.Duration) *timedStore {
	if transferTO <= 0 {
		transferTO = transferTimeout
	}
	if readTO <= 0 {
		readTO = readRequestTimeout
	}
	return &timedStore{
		store:           store,
		transferTimeout: transferTO,
		readTimeout:     readTO,
	}
}

func (s *timedStore) UploadFile(ctx context.Context, key, path string) error {
	reqCtx, cancel := context.WithTimeout(ctx, s.transferTimeout)
	defer cancel()
	return transferError(reqCtx, s.store.UploadFile(reqCtx, key, path))
}

func (s *timedStore) DownloadFile(ctx context.Context, key, path string) error {
	reqCtx, cancel := context.WithTimeout(ctx, s.transferTimeout)
	defer cancel()
	return transferError(reqCtx, s.store.DownloadFile(reqCtx, key, path))
}

func (s *timedStore) OpenReadable(ctx context.Context, key string, expectedPlainSize int64) (objstorage.Readable, error) {
	readableStore, ok := s.store.(pkindex.ReadableStore)
	if !ok {
		return nil, errors.Mark(errors.New("pkindex unique store does not support OpenReadable"), pkindex.ErrUnavailable)
	}
	openCtx, cancel := context.WithTimeout(ctx, s.readTimeout)
	defer cancel()
	r, err := readableStore.OpenReadable(openCtx, key, expectedPlainSize)
	if err != nil {
		return nil, transferError(openCtx, err)
	}
	// OpenReadable's openCtx bounds only the open handshake. Subsequent ReadAt
	// calls use the caller's task ctx (with per-request readTimeout).
	return &timedReadable{
		Readable: r,
		taskCtx:  ctx,
		timeout:  s.readTimeout,
	}, nil
}

func (s *timedStore) ForScope(scope pkindex.CipherScope) pkindex.Store {
	return &timedStore{
		store:           pkindex.ScopeStore(s.store, scope),
		transferTimeout: s.transferTimeout,
		readTimeout:     s.readTimeout,
	}
}

func (s *timedStore) WithCipher(cipher pkindex.Cipher) pkindex.ScopedStore {
	if scoped, ok := s.store.(pkindex.ScopedStore); ok {
		return &timedStore{
			store:           scoped.WithCipher(cipher),
			transferTimeout: s.transferTimeout,
			readTimeout:     s.readTimeout,
		}
	}
	return s
}

func (s *timedStore) WithCipherProvider(provider func() pkindex.Cipher) pkindex.ScopedStore {
	if scoped, ok := s.store.(pkindex.ScopedStore); ok {
		return &timedStore{
			store:           scoped.WithCipherProvider(provider),
			transferTimeout: s.transferTimeout,
			readTimeout:     s.readTimeout,
		}
	}
	return s
}

type timedReadable struct {
	objstorage.Readable
	taskCtx context.Context
	timeout time.Duration
}

func (r *timedReadable) ReadAt(ctx context.Context, p []byte, off int64) error {
	reqCtx, cancel := effectiveReadContext(r.taskCtx, ctx, r.timeout)
	defer cancel()
	return transferError(reqCtx, r.Readable.ReadAt(reqCtx, p, off))
}

func (r *timedReadable) NewReadHandle(ctx context.Context) objstorage.ReadHandle {
	base := ctx
	if base == nil || base.Done() == nil {
		base = r.taskCtx
	}
	return &timedReadHandle{
		ReadHandle: r.Readable.NewReadHandle(base),
		taskCtx:    r.taskCtx,
		timeout:    r.timeout,
	}
}

type timedReadHandle struct {
	objstorage.ReadHandle
	taskCtx context.Context
	timeout time.Duration
}

func (h *timedReadHandle) ReadAt(ctx context.Context, p []byte, off int64) error {
	reqCtx, cancel := effectiveReadContext(h.taskCtx, ctx, h.timeout)
	defer cancel()
	return transferError(reqCtx, h.ReadHandle.ReadAt(reqCtx, p, off))
}

func effectiveReadContext(taskCtx, callCtx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	base := taskCtx
	if base == nil {
		base = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(base, timeout)
	if callCtx != nil && callCtx != base && callCtx.Done() != nil {
		stop := context.AfterFunc(callCtx, cancel)
		return reqCtx, func() {
			stop()
			cancel()
		}
	}
	return reqCtx, cancel
}

func transferError(ctx context.Context, err error) error {
	if err == nil {
		err = ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return pkindex.MarkRemote(err, "pkindex unique SST transfer interrupted")
	}
	return err
}
