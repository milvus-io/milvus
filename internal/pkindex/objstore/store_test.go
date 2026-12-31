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
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newLocal(t *testing.T) (*storage.LocalChunkManager, string) {
	root := t.TempDir()
	return storage.NewLocalChunkManager(objectstorage.RootPath(root)), root
}

func TestUploadFile(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	src := filepath.Join(t.TempDir(), "src.sst")
	require.NoError(t, os.WriteFile(src, []byte("table bytes"), 0o600))

	key := filepath.Join(root, "pkindex", "1.sst")
	require.NoError(t, New(cm).UploadFile(ctx, key, src))

	data, err := cm.Read(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, []byte("table bytes"), data)
}

func TestUploadFileMissingSource(t *testing.T) {
	cm, root := newLocal(t)
	err := New(cm).UploadFile(context.Background(), filepath.Join(root, "k"), filepath.Join(t.TempDir(), "missing"))
	assert.True(t, errors.Is(err, pkindex.ErrIO))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
}

// writeFailingChunkManager returns writeErr from Write.
type writeFailingChunkManager struct {
	storage.ChunkManager
	writeErr error
}

func (cm *writeFailingChunkManager) Write(context.Context, string, []byte) error {
	return cm.writeErr
}

func TestUploadFileWriteFailure(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src.sst")
	require.NoError(t, os.WriteFile(src, []byte("table bytes"), 0o600))

	cm := &writeFailingChunkManager{writeErr: errors.New("connection reset")}
	err := New(cm).UploadFile(context.Background(), "key", src)
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.False(t, errors.Is(err, pkindex.ErrIO))
}

func TestUploadFileLocalChunkManagerWriteFailure(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	// a regular file where the chunk manager needs a directory
	blocker := filepath.Join(root, "blocker")
	require.NoError(t, os.WriteFile(blocker, []byte("file"), 0o600))
	src := filepath.Join(t.TempDir(), "src.sst")
	require.NoError(t, os.WriteFile(src, []byte("table bytes"), 0o600))

	err := New(cm).UploadFile(ctx, filepath.Join(blocker, "1.sst"), src)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrIO))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
}

func TestUploadFilePutObjectFailure(t *testing.T) {
	// The server refuses every request with a status that MinIO does not retry.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	client, err := minio.New(srv.Listener.Addr().String(), &minio.Options{
		Creds:  credentials.NewStaticV4("ak", "sk", ""),
		Region: "us-east-1",
	})
	require.NoError(t, err)
	cm := storage.NewRemoteChunkManagerForTesting(client, "bucket", "root")

	src := filepath.Join(t.TempDir(), "src.sst")
	require.NoError(t, os.WriteFile(src, []byte("table bytes"), 0o600))

	err = New(cm).UploadFile(context.Background(), "root/1.sst", src)
	require.Error(t, err)
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.True(t, errors.Is(err, merr.ErrIoPermissionDenied))
	assert.False(t, errors.Is(err, pkindex.ErrIO))
}

func TestDownloadFile(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	key := filepath.Join(root, "pkindex", "1.sst")
	require.NoError(t, cm.Write(ctx, key, []byte("table bytes")))

	dir := t.TempDir()
	dst := filepath.Join(dir, "1.sst")
	require.NoError(t, New(cm).DownloadFile(ctx, key, dst))

	data, err := os.ReadFile(dst)
	require.NoError(t, err)
	assert.Equal(t, []byte("table bytes"), data)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "1.sst", entries[0].Name())
}

func TestDownloadFileLocalCanceledBeforeStart(t *testing.T) {
	cm, root := newLocal(t)
	key := filepath.Join(root, "source.sst")
	require.NoError(t, cm.Write(context.Background(), key, []byte("data")))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dir := t.TempDir()
	err := New(cm).DownloadFile(ctx, key, filepath.Join(dir, "out.sst"))
	require.True(t, errors.Is(err, context.Canceled))
	require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// cancelingReader ignores ctx like a local file, but cancels the caller after
// its first read. EOF with the last bytes also exercises the post-copy check.
type cancelingReader struct {
	storage.FileReader
	cancel context.CancelFunc
	read   int
	eof    bool
}

func (r *cancelingReader) Read(p []byte) (int, error) {
	n, err := r.FileReader.Read(p)
	r.read += n
	r.cancel()
	if r.eof {
		return n, io.EOF
	}
	return n, err
}

type cancelingChunkManager struct {
	storage.ChunkManager
	cancel context.CancelFunc
	reader *cancelingReader
	eof    bool
}

func (cm *cancelingChunkManager) Reader(ctx context.Context, key string) (storage.FileReader, error) {
	r, err := cm.ChunkManager.Reader(ctx, key)
	if err != nil {
		return nil, err
	}
	cm.reader = &cancelingReader{FileReader: r, cancel: cm.cancel, eof: cm.eof}
	return cm.reader, nil
}

func TestDownloadFileLocalCanceledDuringCopy(t *testing.T) {
	for _, eof := range []bool{false, true} {
		t.Run(map[bool]string{false: "between reads", true: "last read"}[eof], func(t *testing.T) {
			cm, root := newLocal(t)
			key := filepath.Join(root, "source.sst")
			data := bytes.Repeat([]byte("x"), 1<<20)
			if eof {
				data = []byte("last block")
			}
			require.NoError(t, cm.Write(context.Background(), key, data))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			wrapped := &cancelingChunkManager{ChunkManager: cm, cancel: cancel, eof: eof}
			dir := t.TempDir()
			dst := filepath.Join(dir, "out.sst")
			require.NoError(t, os.WriteFile(dst, []byte("previous"), 0o600))
			err := New(wrapped).DownloadFile(ctx, key, dst)
			require.True(t, errors.Is(err, context.Canceled))
			require.True(t, errors.Is(err, pkindex.ErrUnavailable))
			require.False(t, errors.Is(err, pkindex.ErrCorrupted))
			if !eof {
				require.Less(t, wrapped.reader.read, len(data), "stop before copying the whole file")
			}
			got, err := os.ReadFile(dst)
			require.NoError(t, err)
			require.Equal(t, "previous", string(got))
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1, "temporary download must be removed")
		})
	}
}

func TestDownloadFileMissingKey(t *testing.T) {
	cm, root := newLocal(t)
	dir := t.TempDir()
	dst := filepath.Join(dir, "1.sst")

	err := New(cm).DownloadFile(context.Background(), filepath.Join(root, "missing.sst"), dst)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	assert.False(t, errors.Is(err, pkindex.ErrIO))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.NoFileExists(t, dst)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestReadObject(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	key := filepath.Join(root, "pkindex", "manifest", "1")
	require.NoError(t, cm.Write(ctx, key, []byte("manifest bytes")))

	data, err := New(cm).ReadObject(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, []byte("manifest bytes"), data)
}

func TestReadObjectMissing(t *testing.T) {
	cm, root := newLocal(t)
	_, err := New(cm).ReadObject(context.Background(), filepath.Join(root, "pkindex", "manifest", "missing"))
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted), err)
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable), err)
}

// failingReader returns data and then readErr from Read, the way a remote
// reader that sends its request lazily or loses its connection reports a
// failure.
type failingReader struct {
	storage.FileReader
	data    []byte
	readErr error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.readErr
}

func (r *failingReader) Close() error { return nil }

// failingChunkManager returns readerErr from Reader, or a failingReader that
// returns data and then readErr.
type failingChunkManager struct {
	storage.ChunkManager
	readerErr error
	data      []byte
	readErr   error
}

func (cm *failingChunkManager) Reader(context.Context, string) (storage.FileReader, error) {
	if cm.readerErr != nil {
		return nil, cm.readerErr
	}
	return &failingReader{data: cm.data, readErr: cm.readErr}, nil
}

func TestDownloadFileReadFailure(t *testing.T) {
	cases := []struct {
		name      string
		cm        *failingChunkManager
		corrupted bool
	}{
		{"reader error", &failingChunkManager{readerErr: errors.New("connection refused")}, false},
		{"minio throttle", &failingChunkManager{readErr: minio.ErrorResponse{Code: "SlowDown"}}, false},
		{"azure busy", &failingChunkManager{readErr: &azcore.ResponseError{ErrorCode: "ServerBusy"}}, false},
		{"first read error", &failingChunkManager{readErr: errors.New("connection reset")}, false},
		{"mid copy read error", &failingChunkManager{data: []byte("partial"), readErr: errors.New("connection reset")}, false},
		{"minio no such key", &failingChunkManager{readErr: minio.ErrorResponse{Code: minioNoSuchKey}}, true},
		{"azure blob not found", &failingChunkManager{readErr: &azcore.ResponseError{ErrorCode: azureBlobNotFound}}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			dst := filepath.Join(dir, "1.sst")

			err := New(c.cm).DownloadFile(context.Background(), "key", dst)
			require.Error(t, err)
			assert.Equal(t, c.corrupted, errors.Is(err, pkindex.ErrCorrupted))
			assert.Equal(t, !c.corrupted, errors.Is(err, pkindex.ErrUnavailable))
			assert.False(t, errors.Is(err, pkindex.ErrIO))
			assert.NoFileExists(t, dst)
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}
}

func TestPermanentReadErrorsAreNotRetried(t *testing.T) {
	for _, cause := range []error{
		merr.ErrIoPermissionDenied, merr.ErrIoBucketNotFound,
		merr.ErrIoInvalidCredentials, merr.ErrIoEntityTooLarge,
		minio.ErrorResponse{Code: "AccessDenied"},
		minio.ErrorResponse{Code: "NoSuchBucket"},
		&azcore.ResponseError{ErrorCode: "AuthenticationFailed"},
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			for _, lazy := range []bool{false, true} {
				cm := &failingChunkManager{}
				if lazy {
					cm.readErr = cause
				} else {
					cm.readerErr = cause
				}
				err := New(cm).DownloadFile(context.Background(), "key", filepath.Join(t.TempDir(), "file"))
				require.Error(t, err)
				assert.False(t, errors.Is(err, pkindex.ErrUnavailable), "permanent error must retain its category")
				assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
				assert.False(t, merr.IsRetryableErr(pkindex.ToMerr(err)))
			}
		})
	}
}

func TestDownloadFileLocalWriteFailure(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	key := filepath.Join(root, "pkindex", "1.sst")
	require.NoError(t, cm.Write(ctx, key, []byte("table bytes")))

	// The target directory does not exist, so the temp file cannot be created.
	dst := filepath.Join(t.TempDir(), "missing", "1.sst")
	err := New(cm).DownloadFile(ctx, key, dst)
	assert.True(t, errors.Is(err, pkindex.ErrIO))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
}

// failingWriter returns writeErr from Write.
type failingWriter struct{ writeErr error }

func (w *failingWriter) Write([]byte) (int, error) { return 0, w.writeErr }

func TestRecordingWriter(t *testing.T) {
	writeErr := errors.New("no space left on device")
	w := &recordingWriter{w: &failingWriter{writeErr: writeErr}}
	_, err := io.Copy(w, &failingReader{data: []byte("bytes"), readErr: io.EOF})
	assert.True(t, errors.Is(err, writeErr))
	assert.True(t, errors.Is(w.err, writeErr))

	var sink []byte
	w = &recordingWriter{w: writerFunc(func(p []byte) (int, error) {
		sink = append(sink, p...)
		return len(p), nil
	})}
	readErr := errors.New("connection reset")
	_, err = io.Copy(w, &failingReader{data: []byte("bytes"), readErr: readErr})
	assert.True(t, errors.Is(err, readErr))
	assert.NoError(t, w.err)
	assert.Equal(t, []byte("bytes"), sink)
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// testAESGCMCipher is a real AES-256-GCM pkindex.Cipher for objstore tests.
type testAESGCMCipher struct {
	getEncCalls atomic.Int32
	getDecCalls atomic.Int32
	getEncErr   error
	getDecErr   error
}

func (c *testAESGCMCipher) GetEncryptor(ezID, collectionID int64) (pkindex.Encryptor, []byte, error) {
	c.getEncCalls.Add(1)
	if c.getEncErr != nil {
		return nil, nil, c.getEncErr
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
	edek := make([]byte, 16+len(dek))
	binary.BigEndian.PutUint64(edek[0:8], uint64(ezID))
	binary.BigEndian.PutUint64(edek[8:16], uint64(collectionID))
	copy(edek[16:], dek)
	return &testAESGCMCrypto{aead: aead}, edek, nil
}

func (c *testAESGCMCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (pkindex.Decryptor, error) {
	c.getDecCalls.Add(1)
	if c.getDecErr != nil {
		return nil, c.getDecErr
	}
	if len(safeKey) != 48 {
		return nil, errors.New("bad edek")
	}
	if int64(binary.BigEndian.Uint64(safeKey[0:8])) != ezID ||
		int64(binary.BigEndian.Uint64(safeKey[8:16])) != collectionID {
		return nil, errors.New("edek scope mismatch")
	}
	block, err := aes.NewCipher(safeKey[16:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &testAESGCMCrypto{aead: aead}, nil
}

type testAESGCMCrypto struct {
	aead cipher.AEAD
}

func (a *testAESGCMCrypto) Encrypt(plain []byte) ([]byte, error) {
	nonce := make([]byte, a.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return a.aead.Seal(nonce, nonce, plain, nil), nil
}

func (a *testAESGCMCrypto) Decrypt(ct []byte) ([]byte, error) {
	ns := a.aead.NonceSize()
	if len(ct) < ns {
		return nil, errors.New("short ciphertext")
	}
	return a.aead.Open(nil, ct[:ns], ct[ns:], nil)
}

func TestEncryptedUploadDownloadRoundTrip(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	c := &testAESGCMCipher{}
	base := New(cm, WithCipher(c))
	scope := pkindex.CipherScope{EzID: 101, CollectionID: 202}
	scoped := base.ForScope(scope)

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"small", []byte("pebble sst plaintext payload")},
		{"multi_chunk_in_memory", bytes.Repeat([]byte("pkindex-cmek-"), 100000)}, // ~1.3 MiB
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcDir := t.TempDir()
			src := filepath.Join(srcDir, "1.sst")
			require.NoError(t, os.WriteFile(src, tc.data, 0o600))

			key := filepath.Join(root, "pkindex", tc.name+".sst")
			require.NoError(t, scoped.UploadFile(ctx, key, src))

			// Stored object must be encrypted with PKSSTENC magic and not expose plaintext.
			stored, err := cm.Read(ctx, key)
			require.NoError(t, err)
			require.True(t, strings.HasPrefix(string(stored), pkindex.SSTEnvelopeMagic))
			if len(tc.data) > 0 {
				assert.NotContains(t, string(stored), string(tc.data))
			}

			dstDir := t.TempDir()
			dst := filepath.Join(dstDir, "1.sst")
			require.NoError(t, scoped.DownloadFile(ctx, key, dst))

			got, err := os.ReadFile(dst)
			require.NoError(t, err)
			assert.True(t, bytes.Equal(tc.data, got))

			// No leftover temp files in source or destination dirs.
			srcEntries, err := os.ReadDir(srcDir)
			require.NoError(t, err)
			require.Len(t, srcEntries, 1)
			dstEntries, err := os.ReadDir(dstDir)
			require.NoError(t, err)
			require.Len(t, dstEntries, 1)
		})
	}
}

func TestEncryptedUploadLargeTempFileStreamingAndCleanup(t *testing.T) {
	ctx := context.Background()
	c := &testAESGCMCipher{}
	scope := pkindex.CipherScope{EzID: 77, CollectionID: 88}

	// Spin up an in-memory S3-compatible httptest server to verify RemoteChunkManager
	// PutObject streams exact Content-Length from the .enc.tmp file.
	var (
		mu             sync.Mutex
		objects        = make(map[string][]byte)
		contentLengths = make(map[string]int64)
		failPut        atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			if failPut.Load() {
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			decodedLen := r.ContentLength
			if r.Header.Get("X-Amz-Content-Sha256") == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" {
				if v, perr := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64); perr == nil {
					decodedLen = v
				}
				body = decodeAWSChunked(t, body)
			}
			mu.Lock()
			objects[r.URL.Path] = body
			contentLengths[r.URL.Path] = decodedLen
			mu.Unlock()
			w.Header().Set("ETag", `"etag123"`)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			body, ok := objects[r.URL.Path]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
			w.Header().Set("ETag", `"etag123"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	client, err := minio.New(srv.Listener.Addr().String(), &minio.Options{
		Creds:        credentials.NewStaticV4("ak", "sk", ""),
		Region:       "us-east-1",
		BucketLookup: minio.BucketLookupPath,
	})
	require.NoError(t, err)
	cm := storage.NewRemoteChunkManagerForTesting(client, "bucket", "root")
	store := New(cm, WithCipher(c)).ForScope(scope)

	t.Run("real >16MiB file uses temp file and round-trips", func(t *testing.T) {
		localCM, root := newLocal(t)
		localStore := New(localCM, WithCipher(c)).ForScope(scope)

		plainSize := (16 << 20) + 12345 // > 16 MiB -> 17 chunks
		plain := make([]byte, plainSize)
		for i := range plain {
			plain[i] = byte((i*17 + 3) & 0xff)
		}
		srcDir := t.TempDir()
		src := filepath.Join(srcDir, "large.sst")
		require.NoError(t, os.WriteFile(src, plain, 0o600))

		key := filepath.Join(root, "pkindex", "large.sst")
		encBefore := c.getEncCalls.Load()
		require.NoError(t, localStore.UploadFile(ctx, key, src))
		assert.Equal(t, encBefore+1, c.getEncCalls.Load(), "GetEncryptor called once for 17-chunk SST")

		// Verify .enc.tmp cleaned up in srcDir.
		srcEntries, err := os.ReadDir(srcDir)
		require.NoError(t, err)
		require.Len(t, srcEntries, 1)
		assert.Equal(t, "large.sst", srcEntries[0].Name())

		stored, err := localCM.Read(ctx, key)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(string(stored), pkindex.SSTEnvelopeMagic))

		dstDir := t.TempDir()
		dst := filepath.Join(dstDir, "large.sst")
		require.NoError(t, localStore.DownloadFile(ctx, key, dst))
		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		assert.Equal(t, plain, got)
	})

	t.Run("RemoteChunkManager streams exact encrypted size from temp file", func(t *testing.T) {
		origThreshold := inMemoryEncryptThreshold
		inMemoryEncryptThreshold = 64
		defer func() { inMemoryEncryptThreshold = origThreshold }()

		plain := bytes.Repeat([]byte("remote-stream-"), 100) // > 64B threshold, single-part PUT
		srcDir := t.TempDir()
		src := filepath.Join(srcDir, "streamed.sst")
		require.NoError(t, os.WriteFile(src, plain, 0o600))

		require.NoError(t, store.UploadFile(ctx, "root/streamed.sst", src))

		// Verify .enc.tmp cleaned up in srcDir.
		srcEntries, err := os.ReadDir(srcDir)
		require.NoError(t, err)
		require.Len(t, srcEntries, 1)
		assert.Equal(t, "streamed.sst", srcEntries[0].Name())

		// Verify exact Content-Length sent to PutObject.
		mu.Lock()
		stored := objects["/bucket/root/streamed.sst"]
		cl := contentLengths["/bucket/root/streamed.sst"]
		mu.Unlock()
		require.NotEmpty(t, stored)
		assert.Equal(t, int64(len(stored)), cl)
		assert.True(t, strings.HasPrefix(string(stored), pkindex.SSTEnvelopeMagic))

		dstDir := t.TempDir()
		dst := filepath.Join(dstDir, "streamed.sst")
		require.NoError(t, store.DownloadFile(ctx, "root/streamed.sst", dst))
		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		assert.Equal(t, plain, got)
	})

	t.Run("temp file cleaned up on PutObject failure", func(t *testing.T) {
		origThreshold := inMemoryEncryptThreshold
		inMemoryEncryptThreshold = 64
		defer func() { inMemoryEncryptThreshold = origThreshold }()

		srcDir := t.TempDir()
		src := filepath.Join(srcDir, "fail.sst")
		require.NoError(t, os.WriteFile(src, bytes.Repeat([]byte("z"), 256), 0o600))

		failPut.Store(true)
		defer failPut.Store(false)

		err := store.UploadFile(ctx, "root/fail.sst", src)
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable))

		srcEntries, err := os.ReadDir(srcDir)
		require.NoError(t, err)
		require.Len(t, srcEntries, 1, ".enc.tmp must be removed on upload failure")
	})
}

func TestBidirectionalDowngradeAndMismatchProtection(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	c := &testAESGCMCipher{}
	base := New(cm, WithCipher(c))
	plainStore := base.ForScope(pkindex.CipherScope{EzID: 0, CollectionID: 1})
	encStore10 := base.ForScope(pkindex.CipherScope{EzID: 10, CollectionID: 1})
	encStore20 := base.ForScope(pkindex.CipherScope{EzID: 20, CollectionID: 1})

	// 1. Encrypted SST downloaded by plaintext store (EzID == 0) -> ErrCorrupted.
	src := filepath.Join(t.TempDir(), "enc.sst")
	require.NoError(t, os.WriteFile(src, []byte("secret table bytes"), 0o600))
	encKey := filepath.Join(root, "pkindex", "enc.sst")
	require.NoError(t, encStore10.UploadFile(ctx, encKey, src))

	dstDir := t.TempDir()
	dst := filepath.Join(dstDir, "out.sst")
	err := plainStore.DownloadFile(ctx, encKey, dst)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.NoFileExists(t, dst)
	entries, err := os.ReadDir(dstDir)
	require.NoError(t, err)
	assert.Empty(t, entries)

	// 2. Plaintext SST downloaded by encrypted store (EzID > 0) -> ErrCorrupted.
	plainKey := filepath.Join(root, "pkindex", "plain.sst")
	require.NoError(t, cm.Write(ctx, plainKey, []byte("plaintext pebble table data")))
	err = encStore10.DownloadFile(ctx, plainKey, dst)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	assert.NoFileExists(t, dst)

	// 3. Encrypted SST (EzID=10) downloaded with wrong EzID=20 -> ErrCorrupted.
	err = encStore20.DownloadFile(ctx, encKey, dst)
	require.Error(t, err)
	assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
	assert.False(t, errors.Is(err, pkindex.ErrUnavailable))

	// 4. Plaintext short (< 8B) and empty (0B) objects still download cleanly for EzID == 0.
	for _, sample := range [][]byte{{}, []byte("short")} {
		k := filepath.Join(root, "pkindex", "short-"+strconv.Itoa(len(sample))+".sst")
		require.NoError(t, cm.Write(ctx, k, sample))
		out := filepath.Join(t.TempDir(), "short.sst")
		require.NoError(t, plainStore.DownloadFile(ctx, k, out))
		got, err := os.ReadFile(out)
		require.NoError(t, err)
		assert.Equal(t, sample, got)
	}
}

func TestEncryptedStoreFailClosedWithoutCipher(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	scope := pkindex.CipherScope{EzID: 10, CollectionID: 20}

	stores := []struct {
		name  string
		store pkindex.Store
	}{
		{"default_no_cipher", New(cm).ForScope(scope)},
		{"explicit_nil_cipher", New(cm, WithCipher(nil)).ForScope(scope)},
		{"provider_returning_nil", New(cm, WithCipherProvider(func() pkindex.Cipher { return nil })).ForScope(scope)},
		{"post_construction_clear", New(cm, WithCipher(&testAESGCMCipher{})).WithCipher(nil).ForScope(scope)},
	}

	src := filepath.Join(t.TempDir(), "1.sst")
	require.NoError(t, os.WriteFile(src, []byte("secret"), 0o600))
	key := filepath.Join(root, "pkindex", "1.sst")

	for _, tc := range stores {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.store.UploadFile(ctx, key, src)
			require.Error(t, err)
			assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
			assert.False(t, errors.Is(err, pkindex.ErrCorrupted))

			dstDir := t.TempDir()
			err = tc.store.DownloadFile(ctx, key, filepath.Join(dstDir, "1.sst"))
			require.Error(t, err)
			assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
			assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
			entries, err := os.ReadDir(dstDir)
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}
}

func TestEncryptedStoreKMSErrorsVsRemoteErrors(t *testing.T) {
	ctx := context.Background()
	scope := pkindex.CipherScope{EzID: 55, CollectionID: 66}

	t.Run("KMS revoked key on GetDecryptor is ErrUnavailable never ErrCorrupted", func(t *testing.T) {
		cm, root := newLocal(t)
		goodCipher := &testAESGCMCipher{}
		src := filepath.Join(t.TempDir(), "1.sst")
		require.NoError(t, os.WriteFile(src, []byte("data"), 0o600))
		key := filepath.Join(root, "pkindex", "1.sst")
		require.NoError(t, New(cm, WithCipher(goodCipher)).ForScope(scope).UploadFile(ctx, key, src))

		revokedCipher := &testAESGCMCipher{getDecErr: errors.New("kms key invalid")}
		err := New(cm, WithCipher(revokedCipher)).ForScope(scope).DownloadFile(ctx, key, filepath.Join(t.TempDir(), "1.sst"))
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
		assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
	})

	t.Run("remote NoSuchKey on encrypted scope is ErrCorrupted", func(t *testing.T) {
		cm := &failingChunkManager{readErr: minio.ErrorResponse{Code: minioNoSuchKey}}
		err := New(cm, WithCipher(&testAESGCMCipher{})).ForScope(scope).DownloadFile(ctx, "k", filepath.Join(t.TempDir(), "1.sst"))
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrCorrupted))
		assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
	})

	t.Run("remote SlowDown mid-stream on encrypted scope is ErrUnavailable", func(t *testing.T) {
		cm := &failingChunkManager{data: []byte(pkindex.SSTEnvelopeMagic), readErr: minio.ErrorResponse{Code: "SlowDown"}}
		err := New(cm, WithCipher(&testAESGCMCipher{})).ForScope(scope).DownloadFile(ctx, "k", filepath.Join(t.TempDir(), "1.sst"))
		require.Error(t, err)
		assert.True(t, errors.Is(err, pkindex.ErrUnavailable))
		assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
	})

	t.Run("remote AccessDenied on encrypted scope stays permanent merr", func(t *testing.T) {
		cm := &failingChunkManager{readErr: minio.ErrorResponse{Code: "AccessDenied"}}
		err := New(cm, WithCipher(&testAESGCMCipher{})).ForScope(scope).DownloadFile(ctx, "k", filepath.Join(t.TempDir(), "1.sst"))
		require.Error(t, err)
		assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
		assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
		assert.False(t, merr.IsRetryableErr(pkindex.ToMerr(err)))
	})
}

func TestStoreImmutabilityLazyProviderAndPlaintextReadObject(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)

	var providerCalls atomic.Int32
	c := &testAESGCMCipher{}
	base := New(cm)

	// Post-construction WithCipherProvider leaves base untouched and is lazy.
	withProvider := base.WithCipherProvider(func() pkindex.Cipher {
		providerCalls.Add(1)
		return c
	})

	// Base still has no cipher (fails closed for encrypted scope).
	src := filepath.Join(t.TempDir(), "1.sst")
	require.NoError(t, os.WriteFile(src, []byte("hello"), 0o600))
	key := filepath.Join(root, "pkindex", "1.sst")
	err := base.ForScope(pkindex.CipherScope{EzID: 1, CollectionID: 2}).UploadFile(ctx, key, src)
	assert.True(t, errors.Is(err, pkindex.ErrUnavailable))

	// Plaintext scope on withProvider does NOT invoke cipher provider.
	plainKey := filepath.Join(root, "pkindex", "plain.sst")
	require.NoError(t, withProvider.ForScope(pkindex.CipherScope{EzID: 0, CollectionID: 2}).UploadFile(ctx, plainKey, src))
	assert.Equal(t, int32(0), providerCalls.Load())

	// ReadObject (Manifest) stays plaintext and does NOT invoke cipher provider even on encrypted scope.
	manifestKey := filepath.Join(root, "pkindex", "manifest", "1.pb")
	manifestBytes := []byte("plaintext manifest proto bytes")
	require.NoError(t, cm.Write(ctx, manifestKey, manifestBytes))
	scopedStore := withProvider.ForScope(pkindex.CipherScope{EzID: 1, CollectionID: 2}).(*Store)
	gotManifest, err := scopedStore.ReadObject(ctx, manifestKey)
	require.NoError(t, err)
	assert.Equal(t, manifestBytes, gotManifest)
	assert.Equal(t, int32(0), providerCalls.Load())

	// Encrypted upload invokes provider lazily and succeeds.
	require.NoError(t, scopedStore.UploadFile(ctx, key, src))
	assert.Equal(t, int32(1), providerCalls.Load())
}

type failingTailChunkManager struct {
	storage.ChunkManager
	data   []byte
	cutAt  int
	cutErr error
}

func (m *failingTailChunkManager) Reader(_ context.Context, _ string) (storage.FileReader, error) {
	return &failingTailFileReader{data: m.data[:m.cutAt], err: m.cutErr}, nil
}

type failingTailFileReader struct {
	data []byte
	err  error
}

func (r *failingTailFileReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

func (r *failingTailFileReader) Close() error                      { return nil }
func (r *failingTailFileReader) ReadAt([]byte, int64) (int, error) { return 0, io.EOF }
func (r *failingTailFileReader) Seek(int64, int) (int64, error)    { return 0, nil }
func (r *failingTailFileReader) Size() (int64, error)              { return int64(len(r.data)), nil }

func TestDownloadFileEncryptedTailTransportVsTruncation(t *testing.T) {
	ctx := context.Background()
	cm, root := newLocal(t)
	c := &testAESGCMCipher{}
	scope := pkindex.CipherScope{EzID: 42, CollectionID: 1001}

	plain := bytes.Repeat([]byte("tail-check-"), 120000) // ~1.3 MiB -> 2 frames
	src := filepath.Join(t.TempDir(), "1.sst")
	require.NoError(t, os.WriteFile(src, plain, 0o600))
	key := filepath.Join(root, "pkindex", "1.sst")
	require.NoError(t, New(cm, WithCipher(c)).ForScope(scope).UploadFile(ctx, key, src))

	raw, err := cm.Read(ctx, key)
	require.NoError(t, err)
	assert.True(t, bytes.HasSuffix(raw, []byte(pkindex.SSTEnvelopeFooterMagic)))

	footerStart := len(raw) - pkindex.SSTEnvelopeSeekFooterSize
	frameIndexStart := footerStart - 2*8 // 2 frames

	// Genuine io.EOF truncation in FrameIndex or SeekFooter must be ErrCorrupted.
	for _, tc := range []struct {
		name string
		cut  int
	}{
		{"truncated_frame_index", frameIndexStart + 4},
		{"truncated_seek_footer", footerStart + 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcm := &failingTailChunkManager{ChunkManager: cm, data: raw, cutAt: tc.cut, cutErr: io.EOF}
			dst := filepath.Join(t.TempDir(), "out.sst")
			err := New(fcm, WithCipher(c)).ForScope(scope).DownloadFile(ctx, key, dst)
			require.Error(t, err)
			assert.True(t, errors.Is(err, pkindex.ErrCorrupted), "expected ErrCorrupted, got %v", err)
			assert.False(t, errors.Is(err, pkindex.ErrUnavailable))
		})
	}

	// Transport io.ErrUnexpectedEOF or SlowDown during FrameIndex/SeekFooter/EOF probe must be ErrUnavailable.
	for _, tc := range []struct {
		name   string
		cut    int
		cutErr error
	}{
		{"transport_unexpected_eof_frame_index", frameIndexStart + 4, io.ErrUnexpectedEOF},
		{"transport_unexpected_eof_seek_footer", footerStart + 10, io.ErrUnexpectedEOF},
		{"transport_slowdown_eof_probe", len(raw), errors.New("SlowDown: please reduce your request rate")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fcm := &failingTailChunkManager{ChunkManager: cm, data: raw, cutAt: tc.cut, cutErr: tc.cutErr}
			dst := filepath.Join(t.TempDir(), "out.sst")
			err := New(fcm, WithCipher(c)).ForScope(scope).DownloadFile(ctx, key, dst)
			require.Error(t, err)
			assert.True(t, errors.Is(err, pkindex.ErrUnavailable), "expected ErrUnavailable, got %v", err)
			assert.False(t, errors.Is(err, pkindex.ErrCorrupted))
		})
	}
}

// decodeAWSChunked strips AWS SigV4 chunked payload framing sent by minio-go.
func decodeAWSChunked(t *testing.T, raw []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	rest := raw
	for len(rest) > 0 {
		crlf := bytes.Index(rest, []byte("\r\n"))
		require.Greater(t, crlf, 0, "missing chunk header CRLF")
		hdr := string(rest[:crlf])
		if semi := strings.IndexByte(hdr, ';'); semi >= 0 {
			hdr = hdr[:semi]
		}
		sz, err := strconv.ParseInt(hdr, 16, 64)
		require.NoError(t, err)
		rest = rest[crlf+2:]
		if sz == 0 {
			break
		}
		require.GreaterOrEqual(t, int64(len(rest)), sz+2)
		out.Write(rest[:sz])
		rest = rest[sz+2:]
	}
	return out.Bytes()
}
