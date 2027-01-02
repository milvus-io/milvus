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

package compaction

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

// Bound each SST transfer, not the entire merge or time spent waiting for a
// worker. A generous deadline allows large SSTs while eventually releasing
// the worker when an object-store response stalls without returning an error.
const transferTimeout = time.Hour

// Store moves SST files between the local disk and object storage. The
// object store of package internal/pkindex/objstore implements it.
type Store interface {
	// UploadFile writes the local file at path to key.
	UploadFile(ctx context.Context, key, path string) error
	// DownloadFile writes the object at key to the local file at path.
	DownloadFile(ctx context.Context, key, path string) error
}

// StoreFactory creates storage for one execution using the submitting cluster's config.
// ctx lives until that execution finishes or is canceled.
type StoreFactory func(ctx context.Context, config *indexpb.StorageConfig) (Store, error)

type timedStore struct {
	Store
	timeout time.Duration
}

func (s *timedStore) DownloadFile(ctx context.Context, key, path string) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return transferError(ctx, s.Store.DownloadFile(ctx, key, path))
}

func (s *timedStore) UploadFile(ctx context.Context, key, path string) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return transferError(ctx, s.Store.UploadFile(ctx, key, path))
}

func (s *timedStore) ForScope(scope pkindex.CipherScope) pkindex.Store {
	return &timedStore{Store: pkindex.ScopeStore(s.Store, scope), timeout: s.timeout}
}

func (s *timedStore) WithCipher(cipher pkindex.Cipher) pkindex.ScopedStore {
	if scoped, ok := s.Store.(pkindex.ScopedStore); ok {
		return &timedStore{Store: scoped.WithCipher(cipher), timeout: s.timeout}
	}
	return s
}

func (s *timedStore) WithCipherProvider(provider func() pkindex.Cipher) pkindex.ScopedStore {
	if scoped, ok := s.Store.(pkindex.ScopedStore); ok {
		return &timedStore{Store: scoped.WithCipherProvider(provider), timeout: s.timeout}
	}
	return s
}

func transferError(ctx context.Context, err error) error {
	if err == nil {
		// Local writes can finish after the deadline without observing ctx.
		err = ctx.Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// A Store can return context errors directly, without objstore's
		// retriable marker. Preserve timeout/cancellation classification.
		return pkindex.MarkRemote(err, "SST transfer interrupted")
	}
	return err
}
