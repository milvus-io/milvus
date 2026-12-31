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

// Package objstore moves primary key index tables between the local disk
// of a node and object storage.
package objstore

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The error codes of a missing object that a remote reader returns from its
// first Read. The MinIO and Azure readers send the request lazily and do not
// map these errors to merr.
const (
	minioNoSuchKey    = "NoSuchKey"
	azureBlobNotFound = "BlobNotFound"
)

// inMemoryEncryptThreshold is the plaintext size threshold below or at which
// encrypted SST uploads are buffered in memory before PutObject. Larger files
// stream into a temporary file next to the local SST so memory stays bounded.
var inMemoryEncryptThreshold int64 = 16 << 20

// Option configures a Store created with New.
type Option func(*Store)

// WithCipher configures a Store to use cipher for encrypted scopes (EzID > 0).
func WithCipher(cipher pkindex.Cipher) Option {
	return func(s *Store) {
		if cipher == nil {
			s.cipherProvider = nil
			return
		}
		s.cipherProvider = func() pkindex.Cipher { return cipher }
	}
}

// WithCipherProvider configures a Store to resolve its Cipher lazily whenever
// an encrypted scope (EzID > 0) uploads or downloads an SST.
func WithCipherProvider(provider func() pkindex.Cipher) Option {
	return func(s *Store) {
		s.cipherProvider = provider
	}
}

// WithScope binds a Store to an initial CipherScope.
func WithScope(scope pkindex.CipherScope) Option {
	return func(s *Store) {
		s.scope = scope
	}
}

// Store uploads local files to object storage and downloads objects to local
// files. The streaming node and the data node both use it for SST files.
// Store is immutable after construction; ForScope, WithCipher, and
// WithCipherProvider return derived copies safe for concurrent use.
type Store struct {
	cm             storage.ChunkManager
	cipherProvider func() pkindex.Cipher
	scope          pkindex.CipherScope
}

var (
	_ pkindex.Store       = (*Store)(nil)
	_ pkindex.ScopedStore = (*Store)(nil)
)

// New returns a Store that uses cm with any optional CMEK configuration.
func New(cm storage.ChunkManager, opts ...Option) *Store {
	s := &Store{cm: cm}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// ForScope returns a derived Store bound to scope (EzID, CollectionID).
func (s *Store) ForScope(scope pkindex.CipherScope) pkindex.Store {
	cp := *s
	cp.scope = scope
	return &cp
}

// WithCipher returns a derived Store configured with cipher, leaving s unchanged.
func (s *Store) WithCipher(cipher pkindex.Cipher) pkindex.ScopedStore {
	cp := *s
	if cipher == nil {
		cp.cipherProvider = nil
	} else {
		cp.cipherProvider = func() pkindex.Cipher { return cipher }
	}
	return &cp
}

// WithCipherProvider returns a derived Store that resolves its Cipher lazily
// via provider, leaving s unchanged.
func (s *Store) WithCipherProvider(provider func() pkindex.Cipher) pkindex.ScopedStore {
	cp := *s
	cp.cipherProvider = provider
	return &cp
}

func (s *Store) resolveCipher() pkindex.Cipher {
	if s.cipherProvider == nil {
		return nil
	}
	return s.cipherProvider()
}

// UploadFile writes the local file at path to key. On a remote chunk manager
// it streams the file, so the file is not held in memory.
//
// When EzID > 0, UploadFile encrypts the SST into the PKSSTENC V1 streaming
// envelope (in memory up to 16 MiB, or via a sibling .enc.tmp file above 16 MiB)
// and fails closed with pkindex.ErrUnavailable if no cipher is available.
//
// A failure of the local file returns an error marked pkindex.ErrIO. A failure
// of a remote chunk manager or the object storage returns an error marked
// pkindex.ErrUnavailable if transient; permanent storage errors retain their
// code. A local chunk manager failure is marked pkindex.ErrIO.
func (s *Store) UploadFile(ctx context.Context, key, path string) error {
	if s.scope.EzID < 0 {
		return errors.Mark(errors.Newf("invalid negative ezID %d for upload %s", s.scope.EzID, key), pkindex.ErrCorrupted)
	}
	if s.scope.Enabled() {
		return s.uploadEncrypted(ctx, key, path)
	}

	f, err := os.Open(path)
	if err != nil {
		return pkindex.MarkIO(err, "open %s", path)
	}
	defer f.Close()

	if remote, ok := s.cm.(*storage.RemoteChunkManager); ok {
		st, err := f.Stat()
		if err != nil {
			return pkindex.MarkIO(err, "stat %s", path)
		}
		// The object storage reads the body from a local file. A read error
		// of that file is wrapped in the PutObject error, so it is marked as
		// pkindex.ErrUnavailable too. A retry reads the file again.
		if err := remote.UnderlyingObjectStorage().PutObject(ctx, remote.BucketName(), key, f, st.Size()); err != nil {
			return markUnavailable(err, "upload %s", key)
		}
		return nil
	}

	data, err := io.ReadAll(f)
	if err != nil {
		return pkindex.MarkIO(err, "read %s", path)
	}
	return s.writeBytes(ctx, key, data)
}

func (s *Store) uploadEncrypted(ctx context.Context, key, path string) error {
	cipher := s.resolveCipher()
	if cipher == nil {
		return errors.Mark(errors.Newf("cipher unavailable for upload %s (ezID=%d collectionID=%d)", key, s.scope.EzID, s.scope.CollectionID), pkindex.ErrUnavailable)
	}

	f, err := os.Open(path)
	if err != nil {
		return pkindex.MarkIO(err, "open %s", path)
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return pkindex.MarkIO(err, "stat %s", path)
	}
	plainSize := st.Size()

	if plainSize <= inMemoryEncryptThreshold {
		var buf bytes.Buffer
		buf.Grow(int(plainSize + pkindex.EstimateSSTEnvelopeOverhead(plainSize)))
		src := &recordingReader{r: f}
		if err := pkindex.EncryptSST(src, plainSize, &buf, cipher, s.scope); err != nil {
			if src.err != nil {
				return pkindex.MarkIO(src.err, "read %s", path)
			}
			return err
		}
		return s.putBytes(ctx, key, buf.Bytes())
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.enc.tmp")
	if err != nil {
		return pkindex.MarkIO(err, "create encrypted temp file for %s", path)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()

	src := &recordingReader{r: f}
	dst := &recordingWriter{w: tmp}
	if err := pkindex.EncryptSST(src, plainSize, dst, cipher, s.scope); err != nil {
		if dst.err != nil {
			return pkindex.MarkIO(dst.err, "write %s", tmp.Name())
		}
		if src.err != nil {
			return pkindex.MarkIO(src.err, "read %s", path)
		}
		return err
	}

	encStat, err := tmp.Stat()
	if err != nil {
		return pkindex.MarkIO(err, "stat %s", tmp.Name())
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return pkindex.MarkIO(err, "seek %s", tmp.Name())
	}

	if remote, ok := s.cm.(*storage.RemoteChunkManager); ok {
		if err := remote.UnderlyingObjectStorage().PutObject(ctx, remote.BucketName(), key, tmp, encStat.Size()); err != nil {
			return markUnavailable(err, "upload %s", key)
		}
		return nil
	}

	data, err := io.ReadAll(tmp)
	if err != nil {
		return pkindex.MarkIO(err, "read %s", tmp.Name())
	}
	return s.writeBytes(ctx, key, data)
}

func (s *Store) putBytes(ctx context.Context, key string, data []byte) error {
	if remote, ok := s.cm.(*storage.RemoteChunkManager); ok {
		if err := remote.UnderlyingObjectStorage().PutObject(ctx, remote.BucketName(), key, bytes.NewReader(data), int64(len(data))); err != nil {
			return markUnavailable(err, "upload %s", key)
		}
		return nil
	}
	return s.writeBytes(ctx, key, data)
}

func (s *Store) writeBytes(ctx context.Context, key string, data []byte) error {
	if err := s.cm.Write(ctx, key, data); err != nil {
		if _, local := s.cm.(*storage.LocalChunkManager); local {
			return pkindex.MarkIO(err, "write %s", key)
		}
		return markUnavailable(err, "write %s", key)
	}
	return nil
}

// DownloadFile writes the object at key to the local file at path through a
// temporary file and a rename. It syncs the file before the rename and the
// directory after the rename, so the file survives a crash.
//
// When EzID > 0, DownloadFile fails closed with pkindex.ErrUnavailable if no
// cipher is available, validates and decrypts the PKSSTENC V1 envelope directly
// into the temporary file, and rejects unencrypted or tampered data with
// pkindex.ErrCorrupted. When EzID == 0, DownloadFile rejects objects starting
// with the PKSSTENC envelope magic with pkindex.ErrCorrupted.
//
// A missing object returns an error marked pkindex.ErrCorrupted. Any other
// transient failure of the chunk manager or object storage is marked
// pkindex.ErrUnavailable; permanent storage errors retain their merr code.
// A failure of the local disk returns an error marked pkindex.ErrIO.
func (s *Store) DownloadFile(ctx context.Context, key, path string) error {
	if s.scope.EzID < 0 {
		return errors.Mark(errors.Newf("invalid negative ezID %d for download %s", s.scope.EzID, key), pkindex.ErrCorrupted)
	}
	if err := ctx.Err(); err != nil {
		return markRead(err, "download %s", key)
	}

	var cipher pkindex.Cipher
	if s.scope.Enabled() {
		cipher = s.resolveCipher()
		if cipher == nil {
			return errors.Mark(errors.Newf("cipher unavailable for download %s (ezID=%d collectionID=%d)", key, s.scope.EzID, s.scope.CollectionID), pkindex.ErrUnavailable)
		}
	}

	r, err := s.cm.Reader(ctx, key)
	if err != nil {
		return markRead(err, "open %s", key)
	}
	defer r.Close()

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".download-*")
	if err != nil {
		return pkindex.MarkIO(err, "create temp file for %s", path)
	}
	defer os.Remove(tmp.Name()) // no effect after the rename

	src := &recordingReader{r: &contextReader{ctx: ctx, reader: r}}
	dst := &recordingWriter{w: tmp}
	if s.scope.Enabled() {
		if err := pkindex.DecryptSST(src, dst, cipher, s.scope); err != nil {
			tmp.Close()
			if dst.err != nil {
				return pkindex.MarkIO(dst.err, "write %s", tmp.Name())
			}
			if src.err != nil {
				return markRead(src.err, "download %s", key)
			}
			return err
		}
	} else {
		if err := copyPlaintextSST(src, dst, key); err != nil {
			tmp.Close()
			if dst.err != nil {
				return pkindex.MarkIO(dst.err, "write %s", tmp.Name())
			}
			if src.err != nil {
				return markRead(src.err, "download %s", key)
			}
			return err
		}
	}
	// A reader may return its last bytes together with EOF after cancellation.
	// Stop before syncing or publishing that completed copy as well.
	if err := ctx.Err(); err != nil {
		tmp.Close()
		return markRead(err, "download %s", key)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return pkindex.MarkIO(err, "sync %s", tmp.Name())
	}
	if err := tmp.Close(); err != nil {
		return pkindex.MarkIO(err, "close %s", tmp.Name())
	}
	if err := ctx.Err(); err != nil {
		return markRead(err, "download %s", key)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return pkindex.MarkIO(err, "rename to %s", path)
	}
	return syncDir(dir)
}

// copyPlaintextSST copies a plaintext SST stream while rejecting objects that
// begin with the encrypted PKSSTENC envelope magic (downgrade/mismatch guard).
func copyPlaintextSST(src *recordingReader, dst *recordingWriter, key string) error {
	var prefix [len(pkindex.SSTEnvelopeMagic)]byte
	n, err := io.ReadFull(src, prefix[:])
	if src.err != nil {
		return src.err
	}
	if err == nil && string(prefix[:]) == pkindex.SSTEnvelopeMagic {
		return errors.Mark(errors.Newf("unexpected encrypted SST envelope for plaintext download %s", key), pkindex.ErrCorrupted)
	}
	if n > 0 {
		if _, werr := dst.Write(prefix[:n]); werr != nil {
			return werr
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, src)
	return err
}

// ReadObject returns the bytes of the object at key. A missing object
// returns an error marked pkindex.ErrCorrupted; any other failure of the chunk
// manager or the object storage returns one marked pkindex.ErrUnavailable.
// It is for small objects such as a manifest body; use DownloadFile for a
// table. Manifests remain plaintext regardless of Store's CipherScope.
func (s *Store) ReadObject(ctx context.Context, key string) ([]byte, error) {
	data, err := s.cm.Read(ctx, key)
	if err != nil {
		return nil, markRead(err, "read object %s", key)
	}
	return data, nil
}

// contextReader checks between reads even when the underlying reader ignores
// ctx (notably local files). It exposes only Read, so io.Copy cannot bypass the
// check through an underlying WriterTo. A file-system call already in progress
// still has to return before cancellation is observed.
type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

// recordingReader records the first non-EOF error returned by r so callers can
// distinguish transport/context errors from envelope truncation (io.EOF).
type recordingReader struct {
	r   io.Reader
	err error
}

func (rr *recordingReader) Read(p []byte) (int, error) {
	n, err := rr.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && rr.err == nil {
		rr.err = err
	}
	return n, err
}

// recordingWriter records the error of w, so that the caller of io.Copy or
// streaming crypto can tell a write error from a read or format error.
type recordingWriter struct {
	w   io.Writer
	err error
}

func (rw *recordingWriter) Write(p []byte) (int, error) {
	n, err := rw.w.Write(p)
	if err != nil {
		rw.err = err
	}
	return n, err
}

// syncDir syncs the directory at dir, so a rename in it survives a crash.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return pkindex.MarkIO(err, "open dir %s", dir)
	}
	if err := d.Sync(); err != nil {
		d.Close()
		return pkindex.MarkIO(err, "sync dir %s", dir)
	}
	if err := d.Close(); err != nil {
		return pkindex.MarkIO(err, "close dir %s", dir)
	}
	return nil
}

// markRead marks a missing object as pkindex.ErrCorrupted and any other read
// failure using the shared remote-store classification.
func markRead(err error, format string, args ...any) error {
	if isNotFound(err) {
		return errors.Mark(errors.Wrapf(err, format, args...), pkindex.ErrCorrupted)
	}
	return markUnavailable(err, format, args...)
}

// markUnavailable adds context to a failure of the chunk manager or the object
// storage, preserving permanent error categories.
func markUnavailable(err error, format string, args ...any) error {
	return pkindex.MarkRemote(objectstorage.ToMilvusIoError("pkindex object", err), format, args...)
}

// isNotFound reports whether err says that the object does not exist. The
// local and GCS readers return merr.ErrIoKeyNotFound from Reader. The MinIO
// and Azure readers return their raw error from the first Read.
func isNotFound(err error) bool {
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return true
	}
	var minioErr minio.ErrorResponse
	if errors.As(err, &minioErr) && minioErr.Code == minioNoSuchKey {
		return true
	}
	var azureErr *azcore.ResponseError
	if errors.As(err, &azureErr) && azureErr.ErrorCode == azureBlobNotFound {
		return true
	}
	return false
}
