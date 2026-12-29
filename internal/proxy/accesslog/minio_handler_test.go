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

package accesslog

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMinioHandler_ConnectError(t *testing.T) {
	var params paramtable.ComponentParam
	params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	params.Save(params.MinioCfg.UseIAM.Key, "true")
	params.Save(params.MinioCfg.Address.Key, "")
	params.Save(params.MinioCfg.UseSSL.Key, "true")
	params.Save(params.MinioCfg.SslCACert.Key, "/tmp/dummy.crt")

	_, err := NewMinioHandler(
		context.Background(),
		&params.MinioCfg,
		params.ProxyCfg.AccessLog.RemotePath.GetValue(),
		params.ProxyCfg.AccessLog.MaxBackups.GetAsInt(),
	)
	assert.Error(t, err)
}

func TestMinioHandler_NewMinioClientIAMForbiddenRetry(t *testing.T) {
	origAttempts, origMaxRetry := CheckBucketRetryAttempts, minio.MaxRetry
	CheckBucketRetryAttempts, minio.MaxRetry = 2, 1
	t.Cleanup(func() { CheckBucketRetryAttempts, minio.MaxRetry = origAttempts, origMaxRetry })

	var credentialCalls atomic.Int32
	iam := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"AccessKeyId":"iam-key-%d","SecretAccessKey":"secret","Token":"token","Expiration":%q}`,
			credentialCalls.Add(1), time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	defer iam.Close()
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", iam.URL)
	t.Setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "")

	type recordedRequest struct {
		addr          string
		authorization string
	}
	var mu sync.Mutex
	var requests []recordedRequest
	var s3Calls atomic.Int32
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("location") {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/">us-east-1</LocationConstraint>`))
			return
		}
		mu.Lock()
		requests = append(requests, recordedRequest{
			addr:          r.RemoteAddr,
			authorization: r.Header.Get("Authorization"),
		})
		mu.Unlock()
		if s3Calls.Add(1) == 1 || !strings.Contains(r.Header.Get("Authorization"), "Credential=iam-key-2/") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer s3.Close()

	client, err := newMinioClient(context.Background(), config{
		address:     strings.TrimPrefix(s3.URL, "http://"),
		bucketName:  "bucket",
		useIAM:      true,
		iamEndpoint: iam.URL,
	})
	require.NoError(t, err)
	require.NotNil(t, client)

	mu.Lock()
	gotRequests := append([]recordedRequest(nil), requests...)
	mu.Unlock()
	require.Len(t, gotRequests, 2)
	assert.EqualValues(t, 2, credentialCalls.Load())
	assert.Contains(t, gotRequests[0].authorization, "Credential=iam-key-1/")
	assert.Contains(t, gotRequests[1].authorization, "Credential=iam-key-2/")
	assert.NotEqual(t, gotRequests[0].addr, gotRequests[1].addr)
}

func TestMinioHandler_CloseUploadsQueuedFiles(t *testing.T) {
	const files = 8

	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var mu sync.Mutex
	var uploaded []string
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			once.Do(func() {
				close(started)
				<-release
			})
			mu.Lock()
			uploaded = append(uploaded, path.Base(r.URL.Path))
			mu.Unlock()
		}
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3.Close()

	client, err := minio.New(strings.TrimPrefix(s3.URL, "http://"), &minio.Options{Region: "us-east-1"})
	require.NoError(t, err)
	handler := &minioHandler{bucketName: "bucket", rootPath: "accesslog/", client: client}
	handler.start(files)

	dir := t.TempDir()
	var want []string
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("accesslog-%d.log", i)
		require.NoError(t, os.WriteFile(path.Join(dir, name), []byte("log"), 0o600))
		handler.Update(path.Join(dir, name), name)
		want = append(want, name)
	}

	// close while the first upload is in flight and the others are still queued
	<-started
	// the rotation of a new writer may remove the files before their upload
	for _, name := range want {
		require.NoError(t, os.Remove(path.Join(dir, name)))
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		handler.Close()
	}()
	<-handler.closeCh
	close(release)
	<-closed

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, want, uploaded)
}

// stuckHandler returns a handler whose first upload never gets an answer, and a
// channel which is closed when that upload has started.
func stuckHandler(t *testing.T) (*minioHandler, <-chan struct{}) {
	started := make(chan struct{})
	start := sync.OnceFunc(func() { close(started) })
	stop := make(chan struct{})
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start()
		<-stop
	}))
	t.Cleanup(func() {
		close(stop)
		s3.Close()
	})

	client, err := minio.New(strings.TrimPrefix(s3.URL, "http://"), &minio.Options{Region: "us-east-1"})
	require.NoError(t, err)
	handler := &minioHandler{bucketName: "bucket", rootPath: "accesslog/", client: client}
	handler.start(1)

	file := path.Join(t.TempDir(), "accesslog.log")
	require.NoError(t, os.WriteFile(file, []byte("log"), 0o600))
	handler.Update(file, "accesslog.log")
	return handler, started
}

func requireReturns(t *testing.T, f func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("close did not return after its timeout")
	}
}

func TestMinioHandler_CloseCancelsUploadInFlight(t *testing.T) {
	origTimeout := closeUploadTimeout
	closeUploadTimeout = 200 * time.Millisecond
	t.Cleanup(func() { closeUploadTimeout = origTimeout })

	handler, started := stuckHandler(t)
	<-started
	requireReturns(t, func() { handler.Close() })
}

func TestMinioHandler_CloseStopsRetentionToUploadQueuedFiles(t *testing.T) {
	listing := make(chan struct{})
	list := sync.OnceFunc(func() { close(listing) })
	stop := make(chan struct{})
	var uploads atomic.Int32
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			list()
			<-stop
			return
		}
		uploads.Add(1)
		w.Header().Set("ETag", `"etag"`)
	}))
	defer s3.Close()
	defer close(stop)

	client, err := minio.New(strings.TrimPrefix(s3.URL, "http://"), &minio.Options{Region: "us-east-1"})
	require.NoError(t, err)
	handler := &minioHandler{bucketName: "bucket", rootPath: "accesslog/", client: client}
	handler.retentionPolicy = func(minio.ObjectInfo) bool { return false }
	handler.start(1)

	file := path.Join(t.TempDir(), "accesslog.log")
	require.NoError(t, os.WriteFile(file, []byte("log"), 0o600))
	handler.Update(file, "first.log")
	<-listing
	handler.Update(file, "second.log")

	requireReturns(t, func() { handler.Close() })
	assert.EqualValues(t, 2, uploads.Load())
}

func TestAccessLogger_CloseIsBoundedByTimeout(t *testing.T) {
	// the handler of the current writer, and one of a writer which a config
	// change has replaced
	current, currentStarted := stuckHandler(t)
	replaced, replacedStarted := stuckHandler(t)
	logger := NewAccessLogger()
	rw := &RotateWriter{handler: current, closeCh: make(chan struct{})}
	logger.writer = NewCacheWriterWithCloser(rw, rw, 1024, 0)
	logger.handlers.Store(current, nil)
	logger.handlers.Store(replaced, nil)
	logger.enable.Store(true)

	<-currentStarted
	<-replacedStarted
	requireReturns(t, func() { logger.Close(200 * time.Millisecond) })
	assert.False(t, logger.enable.Load())
	assert.True(t, rw.closed)
	assert.Error(t, replaced.ctx.Err())

	require.NoError(t, logger.Update(true))
	assert.False(t, logger.enable.Load())
}

// minio-go cannot cancel a multipart upload cleanly, so a file larger than its
// part size must still be sent with a single PUT on close.
func TestMinioHandler_CloseUploadsLargeFileWithSinglePut(t *testing.T) {
	var mu sync.Mutex
	var requests []string
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RawQuery)
		mu.Unlock()
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3.Close()

	client, err := minio.New(strings.TrimPrefix(s3.URL, "http://"), &minio.Options{Region: "us-east-1"})
	require.NoError(t, err)
	handler := &minioHandler{bucketName: "bucket", rootPath: "accesslog/", client: client}

	file := path.Join(t.TempDir(), "accesslog.log")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	require.NoError(t, os.Truncate(file, 33*megabyte))
	handler.start(1)
	handler.Update(file, "accesslog.log")
	handler.Close()

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"PUT "}, requests)
}

func TestAccessLogger_DisableDoesNotBlockWritesOnUpload(t *testing.T) {
	stop := make(chan struct{})
	release := sync.OnceFunc(func() { close(stop) })
	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-stop
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3.Close()
	defer release()

	client, err := minio.New(strings.TrimPrefix(s3.URL, "http://"), &minio.Options{Region: "us-east-1"})
	require.NoError(t, err)
	handler := &minioHandler{bucketName: "bucket", rootPath: "accesslog/", client: client}
	handler.start(1)

	logger := NewAccessLogger()
	logger.writer = &RotateWriter{handler: handler, closeCh: make(chan struct{})}
	logger.enable.Store(true)

	file := path.Join(t.TempDir(), "accesslog.log")
	require.NoError(t, os.WriteFile(file, []byte("log"), 0o600))
	handler.Update(file, "accesslog.log")

	disabled := make(chan error, 1)
	go func() { disabled <- logger.Update(false) }()
	<-handler.closeCh

	// Write takes the read lock, so it must be free while the upload is stuck.
	locked := make(chan struct{})
	go func() {
		defer close(locked)
		logger.mu.RLock()
		defer logger.mu.RUnlock()
	}()
	select {
	case <-locked:
	case <-time.After(5 * time.Second):
		t.Fatal("the logger stayed locked during the upload")
	}

	release()
	require.NoError(t, <-disabled)
}

func TestMinHandler_Basic(t *testing.T) {
	var Params paramtable.ComponentParam
	Params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	testPath := "/tmp/miniotest"
	Params.Save(Params.ProxyCfg.AccessLog.MinioEnable.Key, "true")
	Params.Save(Params.ProxyCfg.AccessLog.RemotePath.Key, "accesslog")
	Params.Save(Params.ProxyCfg.AccessLog.MaxBackups.Key, "8")
	// close retention
	Params.Save(Params.ProxyCfg.AccessLog.RemoteMaxTime.Key, "0")

	err := os.MkdirAll(testPath, 0o744)
	assert.NoError(t, err)
	defer os.RemoveAll(testPath)

	// init MinioHandler
	handler, err := NewMinioHandler(
		context.Background(),
		&Params.MinioCfg,
		Params.ProxyCfg.AccessLog.RemotePath.GetValue(),
		int(Params.ProxyCfg.AccessLog.MaxBackups.GetAsInt32()),
	)
	assert.NoError(t, err)
	defer handler.Clean()

	prefix, ext := "accesslog", ".log"
	// create a log file to upload
	err = createAndUpdateFile(handler, time.Now(), testPath, prefix, ext)
	assert.NoError(t, err)
	time.Sleep(500 * time.Millisecond)

	// check if upload success
	lists, err := handler.listAll()
	assert.NoError(t, err)
	assert.Equal(t, 1, len(lists))

	// delete file from minio
	err = handler.removeWithPrefix(prefix)
	assert.NoError(t, err)
	time.Sleep(500 * time.Millisecond)

	// check if delete success
	lists, err = handler.listAll()
	assert.NoError(t, err)
	assert.Equal(t, 0, len(lists))
}

func TestMinioHandler_WithTimeRetention(t *testing.T) {
	var Params paramtable.ComponentParam
	Params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true)))
	testPath := "/tmp/miniotest"
	Params.Save(Params.ProxyCfg.AccessLog.MinioEnable.Key, "true")
	Params.Save(Params.ProxyCfg.AccessLog.RemotePath.Key, "accesslog")
	Params.Save(Params.ProxyCfg.AccessLog.MaxBackups.Key, "8")
	Params.Save(Params.ProxyCfg.AccessLog.RemoteMaxTime.Key, "168")

	err := os.MkdirAll(testPath, 0o744)
	assert.NoError(t, err)
	defer os.RemoveAll(testPath)

	handler, err := NewMinioHandler(
		context.Background(),
		&Params.MinioCfg,
		Params.ProxyCfg.AccessLog.RemotePath.GetValue(),
		int(Params.ProxyCfg.AccessLog.MaxBackups.GetAsInt32()),
	)
	assert.NoError(t, err)
	defer handler.Clean()

	prefix, ext := "accesslog", ".log"
	handler.retentionPolicy = getTimeRetentionFunc(Params.ProxyCfg.AccessLog.RemoteMaxTime.GetAsInt(), prefix, ext)

	// create a log file
	err = createAndUpdateFile(handler, time.Now(), testPath, prefix, ext)
	assert.NoError(t, err)

	// mock a log file like time interval was large than RemoteMaxTime
	oldTime := time.Now().Add(-1 * time.Duration(Params.ProxyCfg.AccessLog.RemoteMaxTime.GetAsInt()+1) * time.Hour)
	err = createAndUpdateFile(handler, oldTime, testPath, prefix, ext)
	assert.NoError(t, err)

	// create a irrelevant file
	err = createAndUpdateFile(handler, time.Now(), testPath, "irrelevant", ext)
	assert.NoError(t, err)

	time.Sleep(500 * time.Millisecond)

	lists, err := handler.listAll()
	assert.NoError(t, err)
	assert.Equal(t, 3, len(lists))

	handler.Retention()
	time.Sleep(500 * time.Millisecond)
	// after retention the old file will be removed
	lists, err = handler.listAll()
	assert.NoError(t, err)
	assert.Equal(t, 2, len(lists))
}

func createAndUpdateFile(handler *minioHandler, t time.Time, rootPath, prefix, ext string) error {
	oldFileName := prefix + t.Format(timeNameFormat) + ext
	oldFilePath := path.Join(rootPath, oldFileName)
	oldFileMode := os.FileMode(0o644)
	file, err := os.OpenFile(oldFilePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, oldFileMode)
	if err != nil {
		return err
	}

	return handler.update(context.Background(), file, oldFileName)
}
