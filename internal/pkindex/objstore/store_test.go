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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
