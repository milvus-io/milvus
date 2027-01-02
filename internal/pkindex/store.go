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
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/objstorage"
)

// Store moves primary key index SST files between local disk and object
// storage. Package internal/pkindex/objstore provides the production
// implementation over storage.ChunkManager.
type Store interface {
	// UploadFile writes the local file at path to key.
	UploadFile(ctx context.Context, key, path string) error

	// DownloadFile writes the object at key to the local file at path. It
	// writes a temporary file in the same directory and renames it, so path
	// either does not exist or holds the whole object.
	//
	// A missing object returns an error marked ErrCorrupted. A manifest
	// references the table, so a table that is gone is data corruption and
	// not an IO failure that a retry can clear.
	DownloadFile(ctx context.Context, key, path string) error
}

// ReadableStore is an optional extension of Store that opens an SST in object
// storage for streaming range reads without downloading the full file to local
// disk.
type ReadableStore interface {
	Store

	// OpenReadable opens key for random/sequential plaintext reads. When
	// expectedPlainSize >= 0, a mismatch against the object's plaintext length
	// fails immediately with pkindex.ErrCorrupted.
	OpenReadable(ctx context.Context, key string, expectedPlainSize int64) (objstorage.Readable, error)
}

// ScopedStore is an optional extension of Store that supports attaching a
// CMEK Cipher (eagerly or lazily) and deriving per-index or per-task scoped
// Stores without mutating the parent Store.
type ScopedStore interface {
	Store

	// ForScope returns a derived Store bound to scope (EzID, CollectionID).
	ForScope(scope CipherScope) Store

	// WithCipher returns a derived Store configured with cipher (or nil to
	// clear it), leaving the receiver unchanged.
	WithCipher(cipher Cipher) ScopedStore

	// WithCipherProvider returns a derived Store that resolves its Cipher
	// lazily via provider when an encrypted operation runs, leaving the
	// receiver unchanged. Passing nil clears the provider.
	WithCipherProvider(provider func() Cipher) ScopedStore
}

// ScopeStore returns a Store bound to scope. If store implements ScopedStore,
// it delegates to store.ForScope(scope). Otherwise:
//   - EzID == 0 returns store unchanged (for plaintext test fakes).
//   - EzID > 0 returns a fail-closed Store that errors with ErrUnavailable.
//   - EzID < 0 returns a fail-closed Store that errors with ErrCorrupted.
func ScopeStore(store Store, scope CipherScope) Store {
	if scoped, ok := store.(ScopedStore); ok {
		return scoped.ForScope(scope)
	}
	if scope.EzID < 0 {
		return failClosedStore{err: errors.Mark(errors.Newf("invalid negative ezID %d for collection %d", scope.EzID, scope.CollectionID), ErrCorrupted)}
	}
	if scope.Enabled() {
		return failClosedStore{err: errors.Mark(errors.Newf("store does not support CMEK encryption for ezID=%d collectionID=%d", scope.EzID, scope.CollectionID), ErrUnavailable)}
	}
	return store
}

type failClosedStore struct {
	err error
}

func (s failClosedStore) UploadFile(context.Context, string, string) error {
	return s.err
}

func (s failClosedStore) DownloadFile(context.Context, string, string) error {
	return s.err
}

func (s failClosedStore) OpenReadable(context.Context, string, int64) (objstorage.Readable, error) {
	return nil, s.err
}
