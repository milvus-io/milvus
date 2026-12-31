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

package storage

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// TODO: NewRemoteChunkManager is deprecated. Rewrite this unittest.
func newMinioChunkManager(ctx context.Context, bucketName string, rootPath string) (ChunkManager, error) {
	return newRemoteChunkManager(ctx, "minio", bucketName, rootPath)
}

func newAzureChunkManager(ctx context.Context, bucketName string, rootPath string) (ChunkManager, error) {
	return newRemoteChunkManager(ctx, "azure", bucketName, rootPath)
}

func newRemoteChunkManager(ctx context.Context, cloudProvider string, bucketName string, rootPath string) (ChunkManager, error) {
	factory := NewChunkManagerFactory("remote",
		objectstorage.RootPath(rootPath),
		objectstorage.Address(Params.MinioCfg.Address.GetValue()),
		objectstorage.AccessKeyID(Params.MinioCfg.AccessKeyID.GetValue()),
		objectstorage.SecretAccessKeyID(Params.MinioCfg.SecretAccessKey.GetValue()),
		objectstorage.UseSSL(Params.MinioCfg.UseSSL.GetAsBool()),
		objectstorage.SslCACert(Params.MinioCfg.SslCACert.GetValue()),
		objectstorage.BucketName(bucketName),
		objectstorage.UseIAM(Params.MinioCfg.UseIAM.GetAsBool()),
		objectstorage.CloudProvider(cloudProvider),
		objectstorage.IAMEndpoint(Params.MinioCfg.IAMEndpoint.GetValue()),
		objectstorage.CreateBucket(true))
	return factory.NewPersistentStorageChunkManager(ctx)
}

func TestInitRemoteChunkManager(t *testing.T) {
	ctx := context.Background()
	client, err := NewRemoteChunkManager(ctx, &objectstorage.Config{
		BucketName:    Params.MinioCfg.BucketName.GetValue(),
		CreateBucket:  true,
		UseIAM:        false,
		CloudProvider: "azure",
	})
	assert.NoError(t, err)
	assert.NotNil(t, client)
}

func TestServerObjectStoreInterface(t *testing.T) {
	var _ objectstore.ObjectStore = (*chunkObjectStore)(nil)
}

type objectStorageTarget struct {
	ObjectStorage
}

type bulkObjectStorageTarget struct {
	ObjectStorage
	results []RemoveResult
	calls   int
}

type individualObjectStorageTarget struct {
	ObjectStorage
	remove func(context.Context, string, string) error
}

type prefixBatchObjectStorageTarget struct {
	ObjectStorage
	objects         map[string][]string
	walkErrors      map[string]error
	removeErrors    map[string]error
	omitResults     map[string]struct{}
	removeBatches   [][]string
	onRemoveObjects func(batch []string)
}

func (s *individualObjectStorageTarget) RemoveObject(ctx context.Context, bucketName, objectName string) error {
	return s.remove(ctx, bucketName, objectName)
}

func (s *bulkObjectStorageTarget) RemoveObjects(_ context.Context, _ string, objectNames []string) []RemoveResult {
	s.calls++
	results := make([]RemoveResult, len(objectNames))
	copy(results, s.results)
	return results
}

func (s *prefixBatchObjectStorageTarget) WalkWithObjects(
	_ context.Context,
	_ string,
	prefix string,
	_ bool,
	walkFunc ChunkObjectWalkFunc,
) error {
	for _, object := range s.objects[prefix] {
		if !walkFunc(&ChunkObjectInfo{FilePath: object}) {
			break
		}
	}
	return s.walkErrors[prefix]
}

func (s *prefixBatchObjectStorageTarget) RemoveObjects(
	_ context.Context,
	_ string,
	objectNames []string,
) []RemoveResult {
	batch := append([]string(nil), objectNames...)
	s.removeBatches = append(s.removeBatches, batch)
	if s.onRemoveObjects != nil {
		s.onRemoveObjects(batch)
	}
	results := make([]RemoveResult, 0, len(objectNames))
	for _, objectName := range objectNames {
		if _, omitted := s.omitResults[objectName]; omitted {
			continue
		}
		results = append(results, RemoveResult{Path: objectName, Err: s.removeErrors[objectName]})
	}
	return results
}

func TestRemoteChunkManagerMultiRemoveWithResult(t *testing.T) {
	removeErr := merr.WrapErrIoTooManyRequests("b", errors.New("throttled"))
	client := &bulkObjectStorageTarget{results: []RemoveResult{
		{Path: "a"},
		{Path: "b", Err: removeErr},
		{Path: "c", Err: merr.WrapErrIoKeyNotFound("c")},
	}}
	mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

	results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b", "c"})
	require.Len(t, results, 3)
	assert.NoError(t, results[0].Err)
	assert.ErrorIs(t, results[1].Err, merr.ErrIoTooManyRequests)
	assert.NoError(t, results[2].Err)
	assert.Equal(t, 1, client.calls)
}

func TestRemoteChunkManagerMultiRemoveWithResultFallbackIsBounded(t *testing.T) {
	params := paramtable.Get()
	oldConcurrency := params.DataCoordCfg.GCRemoveConcurrent.GetValue()
	require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "2"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, oldConcurrency))
	})

	started := make(chan string, 4)
	release := make(chan struct{})
	client := &individualObjectStorageTarget{remove: func(_ context.Context, bucketName, objectName string) error {
		assert.Equal(t, "bucket", bucketName)
		started <- objectName
		<-release
		if objectName == "b" {
			return merr.WrapErrIoTooManyRequests(objectName, errors.New("throttled"))
		}
		return nil
	}}
	mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

	done := make(chan []RemoveResult, 1)
	go func() {
		done <- mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b", "c", "d"})
	}()

	assert.NotEmpty(t, <-started)
	assert.NotEmpty(t, <-started)
	select {
	case objectName := <-started:
		t.Fatalf("fallback exceeded configured concurrency: third object %s started before release", strconv.Quote(objectName))
	case <-time.After(20 * time.Millisecond):
	}
	close(release)

	results := <-done
	require.Len(t, results, 4)
	assert.Equal(t, []string{"a", "b", "c", "d"}, []string{results[0].Path, results[1].Path, results[2].Path, results[3].Path})
	assert.NoError(t, results[0].Err)
	assert.ErrorIs(t, results[1].Err, merr.ErrIoTooManyRequests)
	assert.NoError(t, results[2].Err)
	assert.NoError(t, results[3].Err)
}

func TestRemoteChunkManagerMultiRemoveWithPrefix(t *testing.T) {
	params := paramtable.Get()
	oldBatchSize := params.DataCoordCfg.GCIndexFileBatchSize.GetValue()
	oldConcurrency := params.DataCoordCfg.GCRemoveConcurrent.GetValue()
	require.NoError(t, params.Save(params.DataCoordCfg.GCIndexFileBatchSize.Key, "3"))
	require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "2"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(params.DataCoordCfg.GCIndexFileBatchSize.Key, oldBatchSize))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, oldConcurrency))
	})

	t.Run("coalesces exact keys across prefixes", func(t *testing.T) {
		client := &prefixBatchObjectStorageTarget{objects: map[string][]string{
			"prefix-a": {"a/1"},
			"prefix-b": {"b/1", "b/2"},
			"prefix-c": {"c/1"},
		}}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		results := mcm.MultiRemoveWithPrefix(context.Background(), []string{"prefix-a", "prefix-b", "prefix-c"})

		require.Len(t, results, 3)
		assert.Equal(t, RemovePrefixResult{Prefix: "prefix-a", Listed: 1, Removed: 1}, results[0])
		assert.Equal(t, RemovePrefixResult{Prefix: "prefix-b", Listed: 2, Removed: 2}, results[1])
		assert.Equal(t, RemovePrefixResult{Prefix: "prefix-c", Listed: 1, Removed: 1}, results[2])
		require.Len(t, client.removeBatches, 2)
		assert.Len(t, client.removeBatches[0], 3)
		assert.Len(t, client.removeBatches[1], 1)
	})

	t.Run("fails only prefixes with incomplete work", func(t *testing.T) {
		listErr := merr.WrapErrIoTooManyRequests("prefix-b", errors.New("list throttled"))
		deleteErr := merr.WrapErrIoPermissionDenied("c/1", errors.New("delete denied"))
		client := &prefixBatchObjectStorageTarget{
			objects: map[string][]string{
				"prefix-a": {"a/1"},
				"prefix-b": {"b/1"},
				"prefix-c": {"c/1"},
			},
			walkErrors:   map[string]error{"prefix-b": listErr},
			removeErrors: map[string]error{"c/1": deleteErr},
		}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		results := mcm.MultiRemoveWithPrefix(context.Background(), []string{"prefix-a", "prefix-b", "prefix-c"})

		require.Len(t, results, 3)
		assert.NoError(t, results[0].Err)
		assert.ErrorIs(t, results[1].Err, merr.ErrIoTooManyRequests)
		assert.ErrorIs(t, results[2].Err, merr.ErrIoPermissionDenied)
		assert.Equal(t, 1, results[0].Removed)
		assert.Equal(t, 1, results[1].Removed, "partial deletion remains observable while list failure keeps metadata")
		assert.Zero(t, results[2].Removed)
	})

	t.Run("missing delete result fails the owning prefix closed", func(t *testing.T) {
		client := &prefixBatchObjectStorageTarget{
			objects:     map[string][]string{"prefix-a": {"a/1"}, "prefix-b": {"b/1"}},
			omitResults: map[string]struct{}{"b/1": {}},
		}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		results := mcm.MultiRemoveWithPrefix(context.Background(), []string{"prefix-a", "prefix-b"})

		require.Len(t, results, 2)
		assert.NoError(t, results[0].Err)
		assert.ErrorIs(t, results[1].Err, merr.ErrIoFailed)
	})

	t.Run("empty prefix is rejected", func(t *testing.T) {
		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		results := mcm.MultiRemoveWithPrefix(context.Background(), []string{""})

		require.Len(t, results, 1)
		assert.ErrorIs(t, results[0].Err, merr.ErrIoFailed)
		assert.Empty(t, client.removeBatches)
	})

	t.Run("remote LIST NoSuchKey or 404 is not misclassified as ErrIoKeyNotFound", func(t *testing.T) {
		cases := []struct {
			name    string
			walkErr error
		}{
			{
				name:    "S3 NoSuchKey",
				walkErr: minio.ErrorResponse{Code: "NoSuchKey", StatusCode: http.StatusNotFound, Message: "The specified key does not exist."},
			},
			{
				name:    "GCS HTTP 404",
				walkErr: &googleapi.Error{Code: http.StatusNotFound, Message: "Not Found"},
			},
			{
				name:    "pre-mapped ErrIoKeyNotFound",
				walkErr: merr.WrapErrIoKeyNotFound("prefix-a/"),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client := &prefixBatchObjectStorageTarget{
					walkErrors: map[string]error{"prefix-a/": tc.walkErr},
				}
				mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

				results := mcm.MultiRemoveWithPrefix(context.Background(), []string{"prefix-a/"})
				require.Len(t, results, 1)
				require.Error(t, results[0].Err)
				assert.ErrorIs(t, results[0].Err, merr.ErrIoFailed)
				assert.NotErrorIs(t, results[0].Err, merr.ErrIoKeyNotFound)
			})
		}
	})

	t.Run("later LIST NoSuchKey combined with DELETE failure preserves both without ErrIoKeyNotFound", func(t *testing.T) {
		listErr := minio.ErrorResponse{Code: "NoSuchKey", StatusCode: http.StatusNotFound, Message: "missing page"}
		deleteErr := merr.WrapErrIoPermissionDenied("prefix-a/1", errors.New("delete denied"))
		client := &prefixBatchObjectStorageTarget{
			objects:      map[string][]string{"prefix-a/": {"prefix-a/1", "prefix-a/2"}},
			walkErrors:   map[string]error{"prefix-a/": listErr},
			removeErrors: map[string]error{"prefix-a/1": deleteErr},
		}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		results := mcm.MultiRemoveWithPrefix(context.Background(), []string{"prefix-a/"})
		require.Len(t, results, 1)
		require.Error(t, results[0].Err)
		assert.NotErrorIs(t, results[0].Err, merr.ErrIoKeyNotFound)
		assert.ErrorIs(t, results[0].Err, merr.ErrIoFailed)
		assert.ErrorIs(t, results[0].Err, merr.ErrIoPermissionDenied)
		assert.Equal(t, 2, results[0].Listed)
		assert.Equal(t, 1, results[0].Removed)
	})
}

func newTestMinioRemoteChunkManager(t *testing.T, handler http.Handler) *RemoteChunkManager {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := minio.New(strings.TrimPrefix(server.URL, "http://"), &minio.Options{
		Creds:        credentials.NewStaticV4("access", "secret", ""),
		Region:       "us-east-1",
		BucketLookup: minio.BucketLookupPath,
		Transport:    objectstorage.WrapBulkDeleteObserverTransport(nil),
	})
	require.NoError(t, err)
	return &RemoteChunkManager{
		client:     &MinioObjectStorage{Client: client},
		bucketName: "bucket",
		rootPath:   "files",
	}
}

func TestRemoteChunkManagerBulkRemoveConfigAndFallbackHTTP(t *testing.T) {
	params := paramtable.Get()
	oldEnableBulk := params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.GetValue()
	oldRateLimit := params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.GetValue()
	oldConcurrency := params.DataCoordCfg.GCRemoveConcurrent.GetValue()
	require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))
	require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "4"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, oldEnableBulk))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, oldRateLimit))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, oldConcurrency))
	})

	t.Run("config switch false bypasses bulk delete and uses individual DELETE", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "false"))
		defer func() {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		}()

		var bulkCalls atomic.Int32
		var mu sync.Mutex
		var individualDeletes []string
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				bulkCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			case r.Method == http.MethodDelete:
				mu.Lock()
				individualDeletes = append(individualDeletes, strings.TrimPrefix(r.URL.Path, "/bucket/"))
				mu.Unlock()
				// Exercise isDeleteSucceededWithOK (HTTP 200 on single DELETE).
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"k1", "k2", "k3"})
		require.Len(t, results, 3)
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		assert.Zero(t, bulkCalls.Load())
		assert.ElementsMatch(t, []string{"k1", "k2", "k3"}, individualDeletes)
	})

	fallbackCases := []struct {
		name     string
		bulkResp func(w http.ResponseWriter)
	}{
		{
			name: "HTTP 501 Not Implemented falls back to individual DELETE",
			bulkResp: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotImplemented)
				_, _ = io.WriteString(w, `<Error><Code>NotImplemented</Code><Message>not implemented</Message></Error>`)
			},
		},
		{
			name: "HTTP 405 Method Not Allowed falls back to individual DELETE",
			bulkResp: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusMethodNotAllowed)
				_, _ = io.WriteString(w, `<Error><Code>MethodNotAllowed</Code><Message>method not allowed</Message></Error>`)
			},
		},
	}

	for _, tc := range fallbackCases {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var bulkCalls atomic.Int32
			var mu sync.Mutex
			var individualDeletes []string
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					bulkCalls.Add(1)
					tc.bulkResp(w)
				case r.Method == http.MethodDelete:
					mu.Lock()
					individualDeletes = append(individualDeletes, strings.TrimPrefix(r.URL.Path, "/bucket/"))
					mu.Unlock()
					w.WriteHeader(http.StatusOK)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.NoError(t, r.Err)
			}
			assert.EqualValues(t, 1, bulkCalls.Load())
			assert.ElementsMatch(t, []string{"a", "b"}, individualDeletes)
		})
	}

	ambiguousHTTP200Cases := []struct {
		name     string
		bulkResp func(w http.ResponseWriter)
	}{
		{
			name: "HTTP 200 OK empty DeleteResult",
			bulkResp: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>`)
			},
		},
		{
			name: "HTTP 200 OK empty body",
			bulkResp: func(w http.ResponseWriter) {
				w.WriteHeader(http.StatusOK)
			},
		},
	}

	for _, tc := range ambiguousHTTP200Cases {
		t.Run(tc.name+" fails closed when enableBulkRemove is true and succeeds when false", func(t *testing.T) {
			var bulkCalls atomic.Int32
			var mu sync.Mutex
			var individualDeletes []string
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					bulkCalls.Add(1)
					tc.bulkResp(w)
				case r.Method == http.MethodDelete:
					mu.Lock()
					individualDeletes = append(individualDeletes, strings.TrimPrefix(r.URL.Path, "/bucket/"))
					mu.Unlock()
					// Exercise isDeleteSucceededWithOK (HTTP 200 on single DELETE).
					w.WriteHeader(http.StatusOK)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.Error(t, r.Err)
				assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
			}
			assert.EqualValues(t, 1, bulkCalls.Load())
			assert.Empty(t, individualDeletes, "ambiguous HTTP 200 must fail closed without auto-fallback")

			// Operators on non-standard S3 endpoints can disable bulk remove dynamically.
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "false"))
			defer func() {
				require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			}()
			results = mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.NoError(t, r.Err)
			}
			assert.EqualValues(t, 1, bulkCalls.Load())
			assert.ElementsMatch(t, []string{"a", "b"}, individualDeletes)
		})
	}

	for _, code := range []string{"InvalidArgument", "NoSuchVersion"} {
		t.Run("HTTP 200 OK DeleteResult with all keys "+code+" fails closed without fallback", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					_, _ = fmt.Fprintf(w,
						`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>%s</Code><Message>rejected</Message></Error><Error><Key>b</Key><Code>%s</Code><Message>rejected</Message></Error></DeleteResult>`,
						code, code)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.Error(t, r.Err)
				assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
			}
			assert.Zero(t, individualCalls.Load(), "minio-go filtered per-key errors must fail closed without fallback")
		})
	}

	noFallbackCases := []struct {
		name       string
		statusCode int
		code       string
		wantErr    error
	}{
		{name: "HTTP 503 SlowDown fails closed without fallback", statusCode: http.StatusServiceUnavailable, code: "SlowDown", wantErr: merr.ErrIoTooManyRequests},
		{name: "HTTP 429 TooManyRequests fails closed without fallback", statusCode: http.StatusTooManyRequests, code: "TooManyRequests", wantErr: merr.ErrIoTooManyRequests},
		{name: "HTTP 403 AccessDenied fails closed without fallback", statusCode: http.StatusForbidden, code: "AccessDenied", wantErr: merr.ErrIoPermissionDenied},
	}

	for _, tc := range noFallbackCases {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(tc.statusCode)
					_, _ = fmt.Fprintf(w, `<Error><Code>%s</Code><Message>error</Message></Error>`, tc.code)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.ErrorIs(t, r.Err, tc.wantErr)
			}
			assert.Zero(t, individualCalls.Load(), "transient/throttling/permission errors must not trigger individual DELETE storms")
		})
	}

	t.Run("context canceled fails closed without fallback", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		var individualCalls atomic.Int32
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodDelete {
				individualCalls.Add(1)
			}
			w.WriteHeader(http.StatusNotImplemented)
		}))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		results := mcm.MultiRemoveWithResult(ctx, []string{"a", "b"})
		require.Len(t, results, 2)
		for _, r := range results {
			assert.ErrorIs(t, r.Err, context.Canceled)
		}
		assert.Zero(t, individualCalls.Load())
	})

	for _, perKeyCode := range []string{"MethodNotAllowed", "NotImplemented"} {
		t.Run("mixed 200 OK DeleteResult with per-key "+perKeyCode+" preserves per-key errors and fails missing key closed without fallback", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					_, _ = fmt.Fprintf(w,
						`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Error><Key>b</Key><Code>%s</Code><Message>per-key error</Message></Error><Error><Key>c</Key><Code>AccessDenied</Code><Message>access denied</Message></Error></DeleteResult>`,
						perKeyCode)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b", "c", "d"})
			require.Len(t, results, 4)
			assert.NoError(t, results[0].Err)
			assert.ErrorIs(t, results[1].Err, merr.ErrIoFailed)
			assert.NotErrorIs(t, results[1].Err, errBulkRemoveUnsupported)
			assert.ErrorIs(t, results[2].Err, merr.ErrIoPermissionDenied)
			assert.ErrorIs(t, results[3].Err, merr.ErrIoFailed)
			assert.Zero(t, individualCalls.Load(), "mixed 200 DeleteResult must never trigger individual DELETE fallback")
		})
	}

	for _, statusCode := range []int{http.StatusNotFound, http.StatusInternalServerError} {
		t.Run(fmt.Sprintf("request-level HTTP %d with NoSuchKey fails closed and is never treated as success", statusCode), func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(statusCode)
					_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>request-level not found</Message></Error>`)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.Error(t, r.Err, "request-level NoSuchKey must never be treated as deleted")
				assert.ErrorIs(t, r.Err, merr.ErrIoFailed)
				assert.NotErrorIs(t, r.Err, merr.ErrIoKeyNotFound)
				assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
			}
			assert.Zero(t, individualCalls.Load())
		})
	}

	for _, code := range []string{"NotImplemented", "MethodNotAllowed"} {
		t.Run("HTTP 500 with "+code+" fails closed without fallback", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = fmt.Fprintf(w, `<Error><Code>%s</Code><Message>internal error</Message></Error>`, code)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			for _, r := range results {
				assert.Error(t, r.Err)
				assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
			}
			assert.Zero(t, individualCalls.Load(), "HTTP 500 must never trigger individual DELETE fallback")
		})
	}

	t.Run("truncated HTTP 200 response with Content-Length mismatch fails closed without fallback", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		var individualCalls atomic.Int32
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Error("expected http.Hijacker")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				conn, bufrw, err := hj.Hijack()
				if err != nil {
					return
				}
				_, _ = bufrw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: 200\r\nConnection: close\r\n\r\n<DeleteResult><Deleted><Key>a")
				_ = bufrw.Flush()
				_ = conn.Close()
			case r.Method == http.MethodDelete:
				individualCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
		require.Len(t, results, 2)
		for _, r := range results {
			assert.Error(t, r.Err)
			assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
		}
		assert.Zero(t, individualCalls.Load(), "truncated HTTP 200 body must fail closed without individual DELETE fallback")
	})

	t.Run("truncated XML HTTP 200 body fails closed without fallback", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		var individualCalls atomic.Int32
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<DeleteResult><Deleted><Key>a`)
			case r.Method == http.MethodDelete:
				individualCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
		require.Len(t, results, 2)
		for _, r := range results {
			assert.Error(t, r.Err)
			assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
		}
		assert.Zero(t, individualCalls.Load(), "truncated XML must fail closed without individual DELETE fallback")
	})

	t.Run("truncated mid-UTF-8 HTTP 200 with Content-Length mismatch fails closed without fallback", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		var individualCalls atomic.Int32
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Error("expected http.Hijacker")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				conn, bufrw, err := hj.Hijack()
				if err != nil {
					return
				}
				_, _ = bufrw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: 200\r\nConnection: close\r\n\r\n")
				_, _ = bufrw.Write([]byte("<DeleteResult><Deleted><Key>\xe4"))
				_ = bufrw.Flush()
				_ = conn.Close()
			case r.Method == http.MethodDelete:
				individualCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
		require.Len(t, results, 2)
		for _, r := range results {
			assert.Error(t, r.Err)
			assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
		}
		assert.Zero(t, individualCalls.Load(), "truncated mid-UTF-8 body must fail closed without fallback")
	})

	t.Run("truncated mid-UTF-8 HTTP 200 with exact Content-Length fails closed without fallback", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		var individualCalls atomic.Int32
		payload := []byte("<DeleteResult><Deleted><Key>\xe4")
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				w.Header().Set("Content-Type", "application/xml")
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			case r.Method == http.MethodDelete:
				individualCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
		require.Len(t, results, 2)
		for _, r := range results {
			assert.Error(t, r.Err)
			assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
		}
		assert.Zero(t, individualCalls.Load(), "mid-UTF-8 XML syntax error must fail closed without fallback")
	})

	for _, tc := range []struct {
		name       string
		statusCode int
		code       string
	}{
		{name: "HTTP 405", statusCode: http.StatusMethodNotAllowed, code: "MethodNotAllowed"},
		{name: "HTTP 501", statusCode: http.StatusNotImplemented, code: "NotImplemented"},
	} {
		t.Run("non-XML-1.0 key single DELETE "+tc.name+" does not trigger bulk fallback for sibling keys", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			oldBatchSize := params.DataCoordCfg.GCIndexFileBatchSize.GetValue()
			require.NoError(t, params.Save(params.DataCoordCfg.GCIndexFileBatchSize.Key, "100"))
			defer func() {
				require.NoError(t, params.Save(params.DataCoordCfg.GCIndexFileBatchSize.Key, oldBatchSize))
			}()

			badKey := "p/bad\x01"
			var mu sync.Mutex
			var singleDeletes []string
			var bulkBodies []string
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><Prefix>p/</Prefix><EncodingType>url</EncodingType><KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>p/bad%01</Key><Size>1</Size></Contents><Contents><Key>p/denied</Key><Size>1</Size></Contents><Contents><Key>p/invalid</Key><Size>1</Size></Contents></ListBucketResult>`)
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					body, _ := io.ReadAll(r.Body)
					mu.Lock()
					bulkBodies = append(bulkBodies, string(body))
					mu.Unlock()
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>p/denied</Key><Code>AccessDenied</Code><Message>access denied</Message></Error><Error><Key>p/invalid</Key><Code>InvalidArgument</Code><Message>invalid argument</Message></Error></DeleteResult>`)
				case r.Method == http.MethodDelete:
					key := strings.TrimPrefix(r.URL.Path, "/bucket/")
					mu.Lock()
					singleDeletes = append(singleDeletes, key)
					mu.Unlock()
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(tc.statusCode)
					_, _ = fmt.Fprintf(w, `<Error><Code>%s</Code><Message>rejected</Message></Error>`, tc.code)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			// 1. Direct MultiRemoveWithResult verification.
			results := mcm.MultiRemoveWithResult(context.Background(), []string{badKey, "p/denied", "p/invalid"})
			require.Len(t, results, 3)
			assert.Error(t, results[0].Err)
			assert.NotErrorIs(t, results[0].Err, errBulkRemoveUnsupported)
			assert.ErrorIs(t, results[1].Err, merr.ErrIoPermissionDenied)
			assert.ErrorIs(t, results[2].Err, merr.ErrIoInvalidArgument)
			assert.NotErrorIs(t, results[2].Err, errBulkRemoveUnsupported)

			mu.Lock()
			assert.Equal(t, []string{badKey}, singleDeletes, "only the non-XML-1.0 key may use single DELETE")
			require.Len(t, bulkBodies, 1)
			assert.Contains(t, bulkBodies[0], "p/denied")
			assert.Contains(t, bulkBodies[0], "p/invalid")
			assert.NotContains(t, bulkBodies[0], "p/bad")
			singleDeletes = nil
			bulkBodies = nil
			mu.Unlock()

			// 2. End-to-end MultiRemoveWithPrefix verification with URL-encoded LIST key.
			prefixResults := mcm.MultiRemoveWithPrefix(context.Background(), []string{"p/"})
			require.Len(t, prefixResults, 1)
			assert.Equal(t, 3, prefixResults[0].Listed)
			assert.Equal(t, 0, prefixResults[0].Removed)
			assert.Error(t, prefixResults[0].Err)

			mu.Lock()
			assert.Equal(t, []string{badKey}, singleDeletes, "MultiRemoveWithPrefix must issue only 1 single DELETE for the non-XML-1.0 key")
			require.Len(t, bulkBodies, 1)
			assert.Contains(t, bulkBodies[0], "p/denied")
			assert.Contains(t, bulkBodies[0], "p/invalid")
			assert.NotContains(t, bulkBodies[0], "p/bad")
			mu.Unlock()
		})
	}

	t.Run("non-XML-1.0 key succeeds once while sibling bulk keys fall back on HTTP 501", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		badKey := "p/bad\x01"
		var bulkCalls atomic.Int32
		var mu sync.Mutex
		deleteCounts := make(map[string]int)
		var bulkBodies []string
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				bulkCalls.Add(1)
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				bulkBodies = append(bulkBodies, string(body))
				mu.Unlock()
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotImplemented)
				_, _ = io.WriteString(w, `<Error><Code>NotImplemented</Code><Message>not implemented</Message></Error>`)
			case r.Method == http.MethodDelete:
				key := strings.TrimPrefix(r.URL.Path, "/bucket/")
				mu.Lock()
				deleteCounts[key]++
				mu.Unlock()
				// Exercise isDeleteSucceededWithOK on single DELETE.
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{badKey, "p/normal1", "p/normal2"})
		require.Len(t, results, 3)
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		assert.EqualValues(t, 1, bulkCalls.Load())
		mu.Lock()
		assert.Equal(t, map[string]int{
			badKey:      1,
			"p/normal1": 1,
			"p/normal2": 1,
		}, deleteCounts, "non-XML-1.0 key must be deleted only once and sibling keys must each fall back once")
		require.Len(t, bulkBodies, 1)
		assert.Contains(t, bulkBodies[0], "p/normal1")
		assert.Contains(t, bulkBodies[0], "p/normal2")
		assert.NotContains(t, bulkBodies[0], "p/bad")
		mu.Unlock()
	})

	mixedKeyCases := []struct {
		name string
		body string
	}{
		{
			name: "Deleted and AccessDenied for same key",
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Error><Key>a</Key><Code>AccessDenied</Code><Message>access denied</Message></Error><Deleted><Key>b</Key></Deleted></DeleteResult>`,
		},
		{
			name: "AccessDenied and Deleted for same key",
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>AccessDenied</Code><Message>access denied</Message></Error><Deleted><Key>a</Key></Deleted><Deleted><Key>b</Key></Deleted></DeleteResult>`,
		},
		{
			name: "NoSuchKey and AccessDenied for same key",
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>NoSuchKey</Code><Message>not found</Message></Error><Error><Key>a</Key><Code>AccessDenied</Code><Message>access denied</Message></Error><Deleted><Key>b</Key></Deleted></DeleteResult>`,
		},
		{
			name: "AccessDenied and NoSuchKey for same key",
			body: `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>AccessDenied</Code><Message>access denied</Message></Error><Error><Key>a</Key><Code>NoSuchKey</Code><Message>not found</Message></Error><Deleted><Key>b</Key></Deleted></DeleteResult>`,
		},
	}

	for _, tc := range mixedKeyCases {
		t.Run("malformed DeleteResult with "+tc.name+" fails with AccessDenied", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, tc.body)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
			require.Len(t, results, 2)
			assert.ErrorIs(t, results[0].Err, merr.ErrIoPermissionDenied)
			assert.NotErrorIs(t, results[0].Err, merr.ErrIoKeyNotFound)
			assert.NoError(t, results[1].Err)
			assert.Zero(t, individualCalls.Load())
		})
	}

	t.Run("mergePerKeyRemoveError never masks non-NotFound errors with NotFound", func(t *testing.T) {
		notFound := merr.WrapErrIoKeyNotFound("a")
		denied := merr.WrapErrIoPermissionDenied("a", errors.New("denied"))
		ioFail := merr.WrapErrIoFailed("a", errors.New("io failed"))

		// NotFound + AccessDenied in either order yields AccessDenied without ErrIoKeyNotFound.
		err1 := mergePerKeyRemoveError(notFound, denied)
		assert.ErrorIs(t, err1, merr.ErrIoPermissionDenied)
		assert.NotErrorIs(t, err1, merr.ErrIoKeyNotFound)

		err2 := mergePerKeyRemoveError(denied, notFound)
		assert.ErrorIs(t, err2, merr.ErrIoPermissionDenied)
		assert.NotErrorIs(t, err2, merr.ErrIoKeyNotFound)

		// nil after error keeps error; NotFound after nil keeps NotFound.
		assert.ErrorIs(t, mergePerKeyRemoveError(denied, nil), merr.ErrIoPermissionDenied)
		assert.ErrorIs(t, mergePerKeyRemoveError(nil, notFound), merr.ErrIoKeyNotFound)

		// Two non-NotFound errors are both preserved.
		err3 := mergePerKeyRemoveError(denied, ioFail)
		assert.ErrorIs(t, err3, merr.ErrIoPermissionDenied)
		assert.ErrorIs(t, err3, merr.ErrIoFailed)
		assert.NotErrorIs(t, err3, merr.ErrIoKeyNotFound)
	})

	for _, filteredCase := range []struct {
		code    string
		wantErr error
	}{
		{code: "InvalidArgument", wantErr: merr.ErrIoInvalidArgument},
		{code: "NoSuchVersion", wantErr: merr.ErrIoFailed},
	} {
		filteredMixedCases := []struct {
			name string
			body string
		}{
			{
				name: "Deleted and " + filteredCase.code,
				body: fmt.Sprintf(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Error><Key>a</Key><Code>%s</Code><Message>rejected</Message></Error><Deleted><Key>b</Key></Deleted></DeleteResult>`, filteredCase.code),
			},
			{
				name: filteredCase.code + " and Deleted",
				body: fmt.Sprintf(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>%s</Code><Message>rejected</Message></Error><Deleted><Key>a</Key></Deleted><Deleted><Key>b</Key></Deleted></DeleteResult>`, filteredCase.code),
			},
			{
				name: "NoSuchKey and " + filteredCase.code,
				body: fmt.Sprintf(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>NoSuchKey</Code><Message>not found</Message></Error><Error><Key>a</Key><Code>%s</Code><Message>rejected</Message></Error><Deleted><Key>b</Key></Deleted></DeleteResult>`, filteredCase.code),
			},
			{
				name: filteredCase.code + " and NoSuchKey",
				body: fmt.Sprintf(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Error><Key>a</Key><Code>%s</Code><Message>rejected</Message></Error><Error><Key>a</Key><Code>NoSuchKey</Code><Message>not found</Message></Error><Deleted><Key>b</Key></Deleted></DeleteResult>`, filteredCase.code),
			},
		}

		for _, tc := range filteredMixedCases {
			t.Run("malformed DeleteResult with "+tc.name+" fails duplicate positions of a", func(t *testing.T) {
				require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
				var individualCalls atomic.Int32
				mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
						w.Header().Set("Content-Type", "application/xml")
						w.WriteHeader(http.StatusOK)
						_, _ = io.WriteString(w, tc.body)
					case r.Method == http.MethodDelete:
						individualCalls.Add(1)
						w.WriteHeader(http.StatusNoContent)
					default:
						w.WriteHeader(http.StatusBadRequest)
					}
				}))

				results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "a", "b"})
				require.Len(t, results, 3)
				for _, idx := range []int{0, 1} {
					assert.Equal(t, "a", results[idx].Path)
					require.Error(t, results[idx].Err)
					assert.ErrorIs(t, results[idx].Err, filteredCase.wantErr)
					assert.NotErrorIs(t, results[idx].Err, merr.ErrIoKeyNotFound)
					assert.NotErrorIs(t, results[idx].Err, errBulkRemoveUnsupported)
				}
				assert.Equal(t, "b", results[2].Path)
				assert.NoError(t, results[2].Err)
				assert.Zero(t, individualCalls.Load(), "SDK-filtered per-key errors must fail closed without individual DELETE fallback")
			})
		}
	}

	t.Run("HTTP 501 fallback records metrics on early Acquire and Wait cancellation", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "1"))

		// Sub-case A: cancel during semaphore Acquire in 501 fallback.
		t.Run("Acquire cancel", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))
			require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "2"))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			sem := syncutil.NewSemaphore(1)
			var individualCalls atomic.Int32
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusNotImplemented)
					_, _ = io.WriteString(w, `<Error><Code>NotImplemented</Code><Message>not implemented</Message></Error>`)
				case r.Method == http.MethodDelete:
					individualCalls.Add(1)
					// Key 1 holds the single semaphore slot while key 2 waits in
					// limit.Acquire(ctx); cancel ctx before key 1 finishes so key 2
					// exits early on Acquire/ctx.Err() and records early-cancel metrics.
					cancel()
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))

			totalBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
			successBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.SuccessLabel))
			cancelBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))

			results := mcm.MultiRemoveWithResult(WithRemoveConcurrencyLimit(ctx, sem), []string{"a", "b"})
			require.Len(t, results, 2)
			var succeeded, canceled int
			for _, r := range results {
				switch {
				case r.Err == nil:
					succeeded++
				case errors.Is(r.Err, context.Canceled):
					canceled++
				default:
					t.Fatalf("unexpected error for %s: %v", r.Path, r.Err)
				}
			}
			assert.Equal(t, 2, succeeded+canceled)
			assert.GreaterOrEqual(t, canceled, 1)
			assert.EqualValues(t, 1, individualCalls.Load())
			totalAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
			successAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.SuccessLabel))
			cancelAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))
			assert.Equal(t, float64(2), totalAfter-totalBefore)
			assert.Equal(t, float64(succeeded), successAfter-successBefore)
			assert.Equal(t, float64(canceled), cancelAfter-cancelBefore)
		})

		// Sub-case B: cancel during deleteLimiter.Wait(1) in 501 fallback.
		t.Run("Wait(1) cancel", func(t *testing.T) {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "1"))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			limiter := NewGCDeleteRateLimiter()
			mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusNotImplemented)
					_, _ = io.WriteString(w, `<Error><Code>NotImplemented</Code><Message>not implemented</Message></Error>`)
				case r.Method == http.MethodDelete:
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			mcm.deleteLimiter = limiter

			// Cancel right after WaitSlice authorizes the 501 bulk request and
			// enters the fallback Wait(1) call (which is the 2nd WaitSlice call).
			var waitCalls atomic.Int32
			limiter.beforeWaitSlice = func() {
				if waitCalls.Add(1) == 2 {
					cancel()
				}
			}

			totalBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
			cancelBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))

			results := mcm.MultiRemoveWithResult(ctx, []string{"a"})
			require.Len(t, results, 1)
			assert.ErrorIs(t, results[0].Err, context.Canceled)
			totalAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
			cancelAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))
			assert.Equal(t, float64(1), totalAfter-totalBefore)
			assert.Equal(t, float64(1), cancelAfter-cancelBefore)
		})
	})

	t.Run("short read after complete DeleteResult with InvalidArgument fails closed", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))

		payload := `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Error><Key>a</Key><Code>InvalidArgument</Code><Message>rejected</Message></Error></DeleteResult>`
		var bulkCalls atomic.Int32
		var individualCalls atomic.Int32
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				bulkCalls.Add(1)
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Error("expected http.Hijacker")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				conn, bufrw, err := hj.Hijack()
				if err != nil {
					return
				}
				_, _ = fmt.Fprintf(bufrw, "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", len(payload)+1, payload)
				_ = bufrw.Flush()
				_ = conn.Close()
			case r.Method == http.MethodDelete:
				individualCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "a"})
		require.Len(t, results, 2)
		assert.EqualValues(t, 1, bulkCalls.Load())
		assert.Zero(t, individualCalls.Load())
		for i, r := range results {
			assert.Equal(t, "a", r.Path)
			require.Error(t, r.Err, "position %d must fail closed on short-read DeleteResult", i)
			assert.ErrorIs(t, r.Err, merr.ErrIoFailed)
			assert.NotErrorIs(t, r.Err, merr.ErrIoKeyNotFound)
			assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
		}
	})

	t.Run("short read after complete DeleteResult padded past 8 MiB overflow fails closed", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))

		const head = `<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Deleted><Key>a</Key></Deleted><Deleted><Key>b</Key></Deleted>`
		const tail = `</DeleteResult>`
		const padBytes = (8 << 20) + 1024
		totalBodyLen := len(head) + padBytes + len(tail)

		var bulkCalls atomic.Int32
		var individualCalls atomic.Int32
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				bulkCalls.Add(1)
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Error("expected http.Hijacker")
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				conn, bufrw, err := hj.Hijack()
				if err != nil {
					return
				}
				_, _ = fmt.Fprintf(bufrw, "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", totalBodyLen+1, head)
				spaces := strings.Repeat(" ", 64*1024)
				for rem := padBytes; rem > 0; {
					chunk := spaces
					if rem < len(chunk) {
						chunk = chunk[:rem]
					}
					_, _ = bufrw.WriteString(chunk)
					rem -= len(chunk)
				}
				_, _ = bufrw.WriteString(tail)
				_ = bufrw.Flush()
				_ = conn.Close()
			case r.Method == http.MethodDelete:
				individualCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		results := mcm.MultiRemoveWithResult(context.Background(), []string{"a", "b"})
		require.Len(t, results, 2)
		assert.EqualValues(t, 1, bulkCalls.Load())
		assert.Zero(t, individualCalls.Load())
		for _, r := range results {
			require.Error(t, r.Err, "key %s must fail closed on overflow + short-read DeleteResult", r.Path)
			assert.ErrorIs(t, r.Err, merr.ErrIoFailed)
			assert.NotErrorIs(t, r.Err, merr.ErrIoKeyNotFound)
			assert.NotErrorIs(t, r.Err, errBulkRemoveUnsupported)
		}
	})

	t.Run("WithCancelCause ErrIoKeyNotFound on Acquire cancellation never counts as Removed", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "false"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "1"))

		ctx, cancelCause := context.WithCancelCause(context.Background())
		defer cancelCause(nil)

		// Saturate capacity-1 removal semaphore so multiRemoveIndividually blocks in Acquire(ctx).
		removalLimit := syncutil.NewSemaphore(1)
		require.NoError(t, removalLimit.Acquire(context.Background()))
		defer removalLimit.Release()

		var deleteCalls atomic.Int32
		mcm := &RemoteChunkManager{
			client: &cancelCauseAcquireStorage{
				walk: func(_ context.Context, _, _ string, _ bool, walkFunc ChunkObjectWalkFunc) error {
					require.True(t, walkFunc(&ChunkObjectInfo{FilePath: "p/a"}))
					// Cancel with an ErrIoKeyNotFound cause right after LIST delivers p/a.
					// Without ctx.Err() normalization, Acquire(ctx) returns ErrIoKeyNotFound
					// and MultiRemoveWithPrefix would falsely count Removed=1, Err=nil!
					cancelCause(merr.WrapErrIoKeyNotFound("other"))
					return nil
				},
				remove: func(_ context.Context, _, _ string) error {
					deleteCalls.Add(1)
					return nil
				},
			},
			bucketName:    "bucket",
			deleteLimiter: NewGCDeleteRateLimiter(),
		}

		totalBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
		cancelBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))
		failBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel))

		prefixResults := mcm.MultiRemoveWithPrefix(WithRemoveConcurrencyLimit(ctx, removalLimit), []string{"p/"})
		require.Len(t, prefixResults, 1)
		assert.Zero(t, deleteCalls.Load(), "canceled Acquire must not issue DELETE")
		assert.Equal(t, 1, prefixResults[0].Listed)
		assert.Equal(t, 0, prefixResults[0].Removed, "ErrIoKeyNotFound cancel cause must never be normalized as Removed=1")
		require.Error(t, prefixResults[0].Err)
		assert.ErrorIs(t, prefixResults[0].Err, context.Canceled)
		assert.NotErrorIs(t, prefixResults[0].Err, merr.ErrIoKeyNotFound)

		totalAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
		cancelAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))
		failAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel))
		assert.Equal(t, float64(1), totalAfter-totalBefore)
		assert.Equal(t, float64(1), cancelAfter-cancelBefore)
		assert.Equal(t, float64(0), failAfter-failBefore)
	})
}

func TestRemoteChunkManagerDeleteRateLimitAndSlowdown(t *testing.T) {
	params := paramtable.Get()
	oldEnableBulk := params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.GetValue()
	oldRateLimit := params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.GetValue()
	oldConcurrency := params.DataCoordCfg.GCRemoveConcurrent.GetValue()
	t.Cleanup(func() {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, oldEnableBulk))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, oldRateLimit))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, oldConcurrency))
	})

	t.Run("bulk POST slice size is capped to limiter burst and honors rate timing", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "10"))
		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{
			client:        client,
			bucketName:    "bucket",
			deleteLimiter: NewGCDeleteRateLimiter(),
		}

		keys := make([]string, 25)
		for i := range keys {
			keys[i] = fmt.Sprintf("burst-%d", i)
		}
		start := time.Now()
		results := mcm.MultiRemoveWithResult(context.Background(), keys)
		elapsed := time.Since(start)
		require.Len(t, results, 25)
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		require.Len(t, client.removeBatches, 3, "25 keys at 10 keys/s must split into 10, 10, 5 slices")
		assert.Equal(t, []int{10, 10, 5}, []int{
			len(client.removeBatches[0]),
			len(client.removeBatches[1]),
			len(client.removeBatches[2]),
		})
		// Initial burst covers the first 10 keys; the next 10 + 5 keys require ~1.5s.
		assert.GreaterOrEqual(t, elapsed, 1200*time.Millisecond)
	})

	t.Run("unlimited and default rate limits still batch up to 1000 keys per POST", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		keys := make([]string, 1050)
		for i := range keys {
			keys[i] = fmt.Sprintf("bulk-%d", i)
		}
		for _, rateVal := range []string{"0", "2000"} {
			t.Run("rate="+rateVal, func(t *testing.T) {
				require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, rateVal))
				client := &prefixBatchObjectStorageTarget{}
				mcm := &RemoteChunkManager{
					client:        client,
					bucketName:    "bucket",
					deleteLimiter: NewGCDeleteRateLimiter(),
				}
				results := mcm.MultiRemoveWithResult(context.Background(), keys)
				require.Len(t, results, len(keys))
				for _, r := range results {
					assert.NoError(t, r.Err)
				}
				require.Len(t, client.removeBatches, 2)
				assert.Equal(t, []int{1000, 50}, []int{len(client.removeBatches[0]), len(client.removeBatches[1])})
			})
		}
	})

	t.Run("NaN and Inf rate limit values are safely defaulted", func(t *testing.T) {
		for _, bad := range []string{"NaN", "+Inf", "-Inf", "Inf", "-1"} {
			require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, bad))
			assert.Equal(t, defaultMaxDeleteKeysPerSec, currentDeleteKeysPerSec(), "rate=%s", bad)
		}
		limiter := NewGCDeleteRateLimiter()
		granted1, err := limiter.WaitSlice(context.Background(), 1, maxBulkRemoveKeys)
		require.NoError(t, err)
		assert.Equal(t, 1, granted1)
		l1 := limiter.limiter
		b1 := limiter.burst

		granted2, err := limiter.WaitSlice(context.Background(), 1, maxBulkRemoveKeys)
		require.NoError(t, err)
		assert.Equal(t, 1, granted2)
		assert.Same(t, l1, limiter.limiter, "defaulted rate limit must not trigger repeated limiter rebuilds")
		assert.Equal(t, 2000, b1)
		assert.Equal(t, b1, limiter.burst)
		assert.Equal(t, 1, deleteRateBurst(0.25))
		assert.Greater(t, deleteRateBurst(1e30), 0)

		// Switching to unlimited clears the cached limiter and grants up to maxChunk.
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))
		grantedUnlimited, err := limiter.WaitSlice(context.Background(), 1500, maxBulkRemoveKeys)
		require.NoError(t, err)
		assert.Equal(t, maxBulkRemoveKeys, grantedUnlimited)
		assert.Nil(t, limiter.limiter)
	})

	t.Run("dynamic rate reduction 2000 to 10 between slices bounds subsequent POSTs", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "2000"))

		var reduceOnce sync.Once
		client := &prefixBatchObjectStorageTarget{
			onRemoveObjects: func(_ []string) {
				reduceOnce.Do(func() {
					require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "10"))
				})
			},
		}
		mcm := &RemoteChunkManager{
			client:        client,
			bucketName:    "bucket",
			deleteLimiter: NewGCDeleteRateLimiter(),
		}

		keys := make([]string, 1050)
		for i := range keys {
			keys[i] = fmt.Sprintf("hot-reload-%d", i)
		}
		results := mcm.MultiRemoveWithResult(context.Background(), keys)
		require.Len(t, results, len(keys))
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		gotSizes := make([]int, len(client.removeBatches))
		for i, batch := range client.removeBatches {
			gotSizes[i] = len(batch)
		}
		assert.Equal(t, []int{1000, 10, 10, 10, 10, 10}, gotSizes,
			"after lowering rate from 2000 to 10, remaining 50 keys must never exceed 10 keys per POST")
	})

	t.Run("dynamic rate reduction 2000 to 10 right before first WaitSlice caps first POST", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "2000"))

		limiter := NewGCDeleteRateLimiter()
		// Prime the limiter at 2000 keys/s before the hot-reload happens.
		granted, err := limiter.WaitSlice(context.Background(), 1, maxBulkRemoveKeys)
		require.NoError(t, err)
		assert.Equal(t, 1, granted)

		var reduceOnce sync.Once
		limiter.beforeWaitSlice = func() {
			reduceOnce.Do(func() {
				require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "10"))
			})
		}

		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{
			client:        client,
			bucketName:    "bucket",
			deleteLimiter: limiter,
		}

		keys := make([]string, 25)
		for i := range keys {
			keys[i] = fmt.Sprintf("pre-slice-%d", i)
		}
		results := mcm.MultiRemoveWithResult(context.Background(), keys)
		require.Len(t, results, len(keys))
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		gotSizes := make([]int, len(client.removeBatches))
		for i, batch := range client.removeBatches {
			gotSizes[i] = len(batch)
		}
		assert.Equal(t, []int{10, 10, 5}, gotSizes,
			"WaitSlice must atomically bind every POST size to the active 10 keys/s burst")
	})

	t.Run("cancellation mid-drain after slice 1 fails every unsent key and records metrics", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "10"))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client := &prefixBatchObjectStorageTarget{
			onRemoveObjects: func(_ []string) {
				cancel()
			},
		}
		mcm := &RemoteChunkManager{
			client:        client,
			bucketName:    "bucket",
			deleteLimiter: NewGCDeleteRateLimiter(),
		}

		totalBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
		cancelBefore := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))

		keys := make([]string, 25)
		for i := range keys {
			keys[i] = fmt.Sprintf("cancel-after-s1-%d", i)
		}
		results := mcm.MultiRemoveWithResult(ctx, keys)
		require.Len(t, results, 25)
		require.Len(t, client.removeBatches, 1)
		assert.Len(t, client.removeBatches[0], 10)
		for i := 0; i < 10; i++ {
			assert.NoError(t, results[i].Err, "sent key %d must succeed", i)
		}
		for i := 10; i < 25; i++ {
			assert.Equal(t, keys[i], results[i].Path)
			assert.ErrorIs(t, results[i].Err, context.Canceled, "unsent key %d must fail with context.Canceled", i)
		}

		totalAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel))
		cancelAfter := testutil.ToFloat64(metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel))
		assert.Equal(t, float64(25), totalAfter-totalBefore)
		assert.Equal(t, float64(15), cancelAfter-cancelBefore)
	})

	t.Run("cancellation while waiting inside WaitSlice fails every unsent key", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "10"))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var sliceCount atomic.Int32
		var observedNegativeTokens atomic.Bool
		limiter := NewGCDeleteRateLimiter()
		limiter.beforeWaitSlice = func() {
			if sliceCount.Add(1) == 2 {
				// Slice 1 consumed the full 10-token burst. Wait deterministically
				// until slice 2 reserves 10 tokens inside limiter.WaitN (driving
				// available tokens below -1) before canceling ctx.
				limiter.mu.Lock()
				rl := limiter.limiter
				limiter.mu.Unlock()
				go func() {
					deadline := time.NewTimer(500 * time.Millisecond)
					defer deadline.Stop()
					ticker := time.NewTicker(time.Millisecond)
					defer ticker.Stop()
					for {
						if rl != nil && rl.Tokens() < -1 {
							observedNegativeTokens.Store(true)
							cancel()
							return
						}
						select {
						case <-deadline.C:
							cancel()
							return
						case <-ticker.C:
						}
					}
				}()
			}
		}

		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{
			client:        client,
			bucketName:    "bucket",
			deleteLimiter: limiter,
		}

		keys := make([]string, 25)
		for i := range keys {
			keys[i] = fmt.Sprintf("cancel-in-wait-%d", i)
		}
		start := time.Now()
		results := mcm.MultiRemoveWithResult(ctx, keys)
		elapsed := time.Since(start)
		require.True(t, observedNegativeTokens.Load(), "expected slice 2 WaitN to reserve tokens (Tokens() < -1) before canceling")
		require.Len(t, results, 25)
		require.Len(t, client.removeBatches, 1)
		assert.Less(t, elapsed, 700*time.Millisecond, "WaitSlice must abort promptly on cancel")
		for i := 0; i < 10; i++ {
			assert.NoError(t, results[i].Err)
		}
		for i := 10; i < 25; i++ {
			assert.Equal(t, keys[i], results[i].Path)
			assert.ErrorIs(t, results[i].Err, context.Canceled)
		}
	})

	t.Run("rate limit handles batch larger than burst without error", func(t *testing.T) {
		// Limit=50 keys/s -> burst=50. Deleting 65 keys in one bulk batch requires
		// chunked WaitN (50 + 15) and ~300ms elapsed, without WaitN exceeding burst.
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "50"))
		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		keys := make([]string, 65)
		for i := range keys {
			keys[i] = fmt.Sprintf("k-%d", i)
		}
		start := time.Now()
		results := mcm.MultiRemoveWithResult(context.Background(), keys)
		elapsed := time.Since(start)
		require.Len(t, results, 65)
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		assert.GreaterOrEqual(t, elapsed, 200*time.Millisecond)
	})

	t.Run("rate limit cancellation fails closed before issuing deletes", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "1"))
		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}
		// Consume the initial 1-token burst.
		_ = mcm.MultiRemoveWithResult(context.Background(), []string{"warm"})
		require.Len(t, client.removeBatches, 1)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		results := mcm.MultiRemoveWithResult(ctx, []string{"k1", "k2", "k3"})
		require.Len(t, results, 3)
		for _, r := range results {
			assert.Error(t, r.Err)
		}
		assert.Len(t, client.removeBatches, 1, "canceled rate-limit wait must not send bulk delete")
	})

	t.Run("WaitDeleteRateLimit shares budget with MultiRemoveWithResult", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "50"))
		client := &prefixBatchObjectStorageTarget{}
		mcm := &RemoteChunkManager{
			client:        client,
			bucketName:    "bucket",
			deleteLimiter: NewGCDeleteRateLimiter(),
		}

		// Consume the 50-key burst via WaitDeleteRateLimit (non-bulk exactFiles path),
		// then verify a subsequent 15-key MultiRemoveWithResult waits on the same limiter.
		start := time.Now()
		for range 50 {
			require.NoError(t, mcm.WaitDeleteRateLimit(context.Background(), 1))
		}
		keys := make([]string, 15)
		for i := range keys {
			keys[i] = fmt.Sprintf("shared-%d", i)
		}
		results := mcm.MultiRemoveWithResult(context.Background(), keys)
		elapsed := time.Since(start)
		require.Len(t, results, 15)
		for _, r := range results {
			assert.NoError(t, r.Err)
		}
		assert.GreaterOrEqual(t, elapsed, 200*time.Millisecond)
	})

	t.Run("MultiRemoveWithPrefix honors slowdown semaphore resize", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "4"))

		started := make(chan string, 8)
		release := make(chan struct{})
		var active atomic.Int32
		var maxActive atomic.Int32
		client := &slowdownPrefixObjectStorageTarget{
			walk: func(_ context.Context, _ string, prefix string, _ bool, walkFunc ChunkObjectWalkFunc) error {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				started <- prefix
				<-release
				active.Add(-1)
				walkFunc(&ChunkObjectInfo{FilePath: prefix + "obj"})
				return nil
			},
		}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}
		sem := syncutil.NewSemaphore(1)
		ctx := WithPrefixListConcurrencyLimit(context.Background(), sem)

		done := make(chan []RemovePrefixResult, 1)
		go func() {
			done <- mcm.MultiRemoveWithPrefix(ctx, []string{"p1/", "p2/", "p3/", "p4/"})
		}()

		// While slowed down to 1, only one prefix listing may run.
		require.NotEmpty(t, <-started)
		select {
		case p := <-started:
			t.Fatalf("expected slowdown semaphore to cap prefix listings at 1, but %s also started", p)
		case <-time.After(30 * time.Millisecond):
		}
		assert.EqualValues(t, 1, maxActive.Load())

		// Recover concurrency to 4: remaining 3 prefixes should start concurrently.
		sem.SetCapacity(4)
		for range 3 {
			require.NotEmpty(t, <-started)
		}
		assert.GreaterOrEqual(t, maxActive.Load(), int32(2))
		close(release)

		results := <-done
		require.Len(t, results, 4)
		for _, r := range results {
			assert.NoError(t, r.Err)
			assert.Equal(t, 1, r.Removed)
		}
	})
}

type slowdownPrefixObjectStorageTarget struct {
	prefixBatchObjectStorageTarget
	walk func(ctx context.Context, bucketName, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) error
}

type cancelCauseAcquireStorage struct {
	ObjectStorage
	walk   func(ctx context.Context, bucketName, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) error
	remove func(ctx context.Context, bucketName, objectName string) error
}

func (s *cancelCauseAcquireStorage) WalkWithObjects(ctx context.Context, bucketName, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) error {
	return s.walk(ctx, bucketName, prefix, recursive, walkFunc)
}

func (s *cancelCauseAcquireStorage) RemoveObject(ctx context.Context, bucketName, objectName string) error {
	return s.remove(ctx, bucketName, objectName)
}

func (s *slowdownPrefixObjectStorageTarget) WalkWithObjects(ctx context.Context, bucketName, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) error {
	return s.walk(ctx, bucketName, prefix, recursive, walkFunc)
}

type nonBulkPrefixObjectStorageTarget struct {
	ObjectStorage
	objects map[string][]string
	onWalk  func(prefix, key string)
	remove  func(ctx context.Context, bucketName, objectName string) error
}

func (s *nonBulkPrefixObjectStorageTarget) WalkWithObjects(
	_ context.Context,
	_ string,
	prefix string,
	_ bool,
	walkFunc ChunkObjectWalkFunc,
) error {
	for _, key := range s.objects[prefix] {
		if s.onWalk != nil {
			s.onWalk(prefix, key)
		}
		if !walkFunc(&ChunkObjectInfo{FilePath: key}) {
			break
		}
	}
	return nil
}

func (s *nonBulkPrefixObjectStorageTarget) RemoveObject(ctx context.Context, bucketName, objectName string) error {
	return s.remove(ctx, bucketName, objectName)
}

func TestRemoteChunkManagerMultiRemoveWithPrefixNoDeadlockUnderSlowdown(t *testing.T) {
	params := paramtable.Get()
	oldEnableBulk := params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.GetValue()
	oldBatchSize := params.DataCoordCfg.GCIndexFileBatchSize.GetValue()
	oldConcurrency := params.DataCoordCfg.GCRemoveConcurrent.GetValue()
	oldRateLimit := params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.GetValue()
	require.NoError(t, params.Save(params.DataCoordCfg.GCIndexFileBatchSize.Key, "1"))
	require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, "0"))
	t.Cleanup(func() {
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, oldEnableBulk))
		require.NoError(t, params.Save(params.DataCoordCfg.GCIndexFileBatchSize.Key, oldBatchSize))
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, oldConcurrency))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.Key, oldRateLimit))
	})

	keys := []string{"p/1", "p/2", "p/3", "p/4"}

	t.Run("enableBulkRemove false with concurrency 1 completes without deadlock", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "1"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "false"))

		var mu sync.Mutex
		var deleted []string
		mcm := &RemoteChunkManager{
			client: &bulkAndIndividualPrefixStorage{
				objects: map[string][]string{"p/": keys},
				remove: func(_ context.Context, _ string, key string) error {
					mu.Lock()
					deleted = append(deleted, key)
					mu.Unlock()
					return nil
				},
			},
			bucketName: "bucket",
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ctx = WithPrefixListConcurrencyLimit(ctx, syncutil.NewSemaphore(1))
		ctx = WithRemoveConcurrencyLimit(ctx, syncutil.NewSemaphore(1))

		results := mcm.MultiRemoveWithPrefix(ctx, []string{"p/"})
		require.Len(t, results, 1)
		assert.NoError(t, results[0].Err)
		assert.Equal(t, len(keys), results[0].Listed)
		assert.Equal(t, len(keys), results[0].Removed)
		assert.ElementsMatch(t, keys, deleted)
	})

	t.Run("runtime shrink to 1 while listing completes without deadlock", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "4"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "false"))

		listLimit := syncutil.NewSemaphore(4)
		deleteLimit := syncutil.NewSemaphore(4)
		var shrinkOnce sync.Once
		var mu sync.Mutex
		var deleted []string
		client := &nonBulkPrefixObjectStorageTarget{
			objects: map[string][]string{"p/": keys},
			onWalk: func(_, _ string) {
				shrinkOnce.Do(func() {
					listLimit.SetCapacity(1)
					deleteLimit.SetCapacity(1)
				})
			},
			remove: func(_ context.Context, _ string, key string) error {
				mu.Lock()
				deleted = append(deleted, key)
				mu.Unlock()
				return nil
			},
		}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ctx = WithPrefixListConcurrencyLimit(ctx, listLimit)
		ctx = WithRemoveConcurrencyLimit(ctx, deleteLimit)

		results := mcm.MultiRemoveWithPrefix(ctx, []string{"p/"})
		require.Len(t, results, 1)
		assert.NoError(t, results[0].Err)
		assert.Equal(t, len(keys), results[0].Removed)
		assert.ElementsMatch(t, keys, deleted)
	})

	t.Run("MinIO HTTP 501 fallback with concurrency 1 completes without deadlock", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "1"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))

		var bulkCalls atomic.Int32
		var mu sync.Mutex
		var deleted []string
		mcm := newTestMinioRemoteChunkManager(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><Prefix>p/</Prefix><KeyCount>4</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>p/1</Key><Size>1</Size></Contents><Contents><Key>p/2</Key><Size>1</Size></Contents><Contents><Key>p/3</Key><Size>1</Size></Contents><Contents><Key>p/4</Key><Size>1</Size></Contents></ListBucketResult>`)
			case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
				bulkCalls.Add(1)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotImplemented)
				_, _ = io.WriteString(w, `<Error><Code>NotImplemented</Code><Message>not implemented</Message></Error>`)
			case r.Method == http.MethodDelete:
				mu.Lock()
				deleted = append(deleted, strings.TrimPrefix(r.URL.Path, "/bucket/"))
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ctx = WithPrefixListConcurrencyLimit(ctx, syncutil.NewSemaphore(1))
		ctx = WithRemoveConcurrencyLimit(ctx, syncutil.NewSemaphore(1))

		results := mcm.MultiRemoveWithPrefix(ctx, []string{"p/"})
		require.Len(t, results, 1)
		assert.NoError(t, results[0].Err)
		assert.Equal(t, len(keys), results[0].Listed)
		assert.Equal(t, len(keys), results[0].Removed)
		assert.Positive(t, bulkCalls.Load())
		assert.ElementsMatch(t, keys, deleted)
	})

	t.Run("non-bulk backend with concurrency 1 completes without deadlock", func(t *testing.T) {
		require.NoError(t, params.Save(params.DataCoordCfg.GCRemoveConcurrent.Key, "1"))
		require.NoError(t, params.Save(params.DataCoordCfg.GCBatchDeleteEnableBulkRemove.Key, "true"))

		var mu sync.Mutex
		var deleted []string
		client := &nonBulkPrefixObjectStorageTarget{
			objects: map[string][]string{"p/": keys},
			remove: func(_ context.Context, _ string, key string) error {
				mu.Lock()
				deleted = append(deleted, key)
				mu.Unlock()
				return nil
			},
		}
		mcm := &RemoteChunkManager{client: client, bucketName: "bucket"}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ctx = WithPrefixListConcurrencyLimit(ctx, syncutil.NewSemaphore(1))
		ctx = WithRemoveConcurrencyLimit(ctx, syncutil.NewSemaphore(1))

		results := mcm.MultiRemoveWithPrefix(ctx, []string{"p/"})
		require.Len(t, results, 1)
		assert.NoError(t, results[0].Err)
		assert.Equal(t, len(keys), results[0].Listed)
		assert.Equal(t, len(keys), results[0].Removed)
		assert.ElementsMatch(t, keys, deleted)
	})
}

type bulkAndIndividualPrefixStorage struct {
	ObjectStorage
	objects map[string][]string
	remove  func(ctx context.Context, bucketName, objectName string) error
}

func (s *bulkAndIndividualPrefixStorage) WalkWithObjects(
	_ context.Context,
	_ string,
	prefix string,
	_ bool,
	walkFunc ChunkObjectWalkFunc,
) error {
	for _, key := range s.objects[prefix] {
		if !walkFunc(&ChunkObjectInfo{FilePath: key}) {
			break
		}
	}
	return nil
}

func (s *bulkAndIndividualPrefixStorage) RemoveObject(ctx context.Context, bucketName, objectName string) error {
	return s.remove(ctx, bucketName, objectName)
}

func (s *bulkAndIndividualPrefixStorage) RemoveObjects(_ context.Context, _ string, objectNames []string) []RemoveResult {
	results := make([]RemoveResult, len(objectNames))
	for i, key := range objectNames {
		results[i] = RemoveResult{Path: key, Err: errors.New("unexpected bulk remove call")}
	}
	return results
}

func TestServerObjectStoreCopy(t *testing.T) {
	ctx := context.Background()
	copyErr := errors.New("copy failed")

	t.Run("copy object across buckets successfully", func(t *testing.T) {
		defer mockey.Mock((*objectStorageTarget).StatObject).Return(int64(7), nil).Build().UnPatch()
		client := &objectStorageTarget{}
		called := false
		mockCopy := mockey.Mock((*objectStorageTarget).CopyObjectCrossBucket).To(
			func(_ context.Context, srcBucket, srcObject, dstBucket, dstObject string) error {
				called = true
				assert.Equal(t, "src-bucket", srcBucket)
				assert.Equal(t, "src-object", srcObject)
				assert.Equal(t, "dst-bucket", dstBucket)
				assert.Equal(t, "dst-object", dstObject)
				return nil
			},
		).Build()
		defer mockCopy.UnPatch()
		mcm := &RemoteChunkManager{client: client}

		_, err := NewObjectStore(mcm).Copy(ctx, objectstore.CopyRequest{Source: objectstore.Object{Bucket: "src-bucket", Key: "src-object"}, Destination: objectstore.Object{Bucket: "dst-bucket", Key: "dst-object"}})
		require.NoError(t, err)
		assert.True(t, called)
	})

	t.Run("return copy error", func(t *testing.T) {
		client := &objectStorageTarget{}
		mockCopy := mockey.Mock((*objectStorageTarget).CopyObjectCrossBucket).Return(copyErr).Build()
		defer mockCopy.UnPatch()
		mcm := &RemoteChunkManager{client: client}

		_, err := NewObjectStore(mcm).Copy(ctx, objectstore.CopyRequest{Source: objectstore.Object{Bucket: "src-bucket", Key: "src-object"}, Destination: objectstore.Object{Bucket: "dst-bucket", Key: "dst-object"}})
		require.ErrorIs(t, err, copyErr)
	})
}

func TestMinioChunkManager(t *testing.T) {
	testBucket := Params.MinioCfg.BucketName.GetValue()

	configRoot := Params.MinioCfg.RootPath.GetValue()

	testMinIOKVRoot := path.Join(configRoot, "milvus-minio-ut-root")

	t.Run("test load", func(t *testing.T) {
		testLoadRoot := path.Join(testMinIOKVRoot, "test_load")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testLoadRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testLoadRoot)

		assert.Equal(t, testLoadRoot, testCM.RootPath())

		prepareTests := []struct {
			key   string
			value []byte
		}{
			{"abc", []byte("123")},
			{"abcd", []byte("1234")},
			{"key_1", []byte("111")},
			{"key_2", []byte("222")},
			{"key_3", []byte("333")},
		}

		for _, test := range prepareTests {
			err = testCM.Write(ctx, path.Join(testLoadRoot, test.key), test.value)
			require.NoError(t, err)
		}

		loadTests := []struct {
			isvalid       bool
			loadKey       string
			expectedValue []byte

			description string
		}{
			{true, "abc", []byte("123"), "load valid key abc"},
			{true, "abcd", []byte("1234"), "load valid key abcd"},
			{true, "key_1", []byte("111"), "load valid key key_1"},
			{true, "key_2", []byte("222"), "load valid key key_2"},
			{true, "key_3", []byte("333"), "load valid key key_3"},
			{false, "key_not_exist", []byte(""), "load invalid key key_not_exist"},
			{false, "/", []byte(""), "load leading slash"},
		}

		for _, test := range loadTests {
			t.Run(test.description, func(t *testing.T) {
				if test.isvalid {
					got, err := testCM.Read(ctx, path.Join(testLoadRoot, test.loadKey))
					assert.NoError(t, err)
					assert.Equal(t, test.expectedValue, got)
				} else {
					if test.loadKey == "/" {
						got, err := testCM.Read(ctx, test.loadKey)
						assert.Error(t, err)
						assert.Empty(t, got)
						return
					}
					got, err := testCM.Read(ctx, path.Join(testLoadRoot, test.loadKey))
					assert.Error(t, err)
					assert.Empty(t, got)
				}
			})
		}

		loadWithPrefixTests := []struct {
			isvalid       bool
			prefix        string
			expectedValue [][]byte

			description string
		}{
			{true, "abc", [][]byte{[]byte("123"), []byte("1234")}, "load with valid prefix abc"},
			{true, "key_", [][]byte{[]byte("111"), []byte("222"), []byte("333")}, "load with valid prefix key_"},
			{true, "prefix", [][]byte{}, "load with valid but not exist prefix prefix"},
		}

		for _, test := range loadWithPrefixTests {
			t.Run(test.description, func(t *testing.T) {
				gotk, gotv, err := readAllChunkWithPrefix(ctx, testCM, path.Join(testLoadRoot, test.prefix))
				assert.NoError(t, err)
				assert.Equal(t, len(test.expectedValue), len(gotk))
				assert.Equal(t, len(test.expectedValue), len(gotv))
				assert.ElementsMatch(t, test.expectedValue, gotv)
			})
		}

		multiLoadTests := []struct {
			isvalid   bool
			multiKeys []string

			expectedValue [][]byte
			description   string
		}{
			{false, []string{"key_1", "key_not_exist"}, [][]byte{[]byte("111"), nil}, "multiload 1 exist 1 not"},
			{true, []string{"abc", "key_3"}, [][]byte{[]byte("123"), []byte("333")}, "multiload 2 exist"},
		}

		for _, test := range multiLoadTests {
			t.Run(test.description, func(t *testing.T) {
				for i := range test.multiKeys {
					test.multiKeys[i] = path.Join(testLoadRoot, test.multiKeys[i])
				}
				if test.isvalid {
					got, err := testCM.MultiRead(ctx, test.multiKeys)
					assert.NoError(t, err)
					assert.Equal(t, test.expectedValue, got)
				} else {
					got, err := testCM.MultiRead(ctx, test.multiKeys)
					assert.Error(t, err)
					assert.Equal(t, test.expectedValue, got)
				}
			})
		}
	})

	t.Run("test MultiSave", func(t *testing.T) {
		testMultiSaveRoot := path.Join(testMinIOKVRoot, "test_multisave")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testMultiSaveRoot)
		assert.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testMultiSaveRoot)

		err = testCM.Write(ctx, path.Join(testMultiSaveRoot, "key_1"), []byte("111"))
		assert.NoError(t, err)

		kvs := map[string][]byte{
			path.Join(testMultiSaveRoot, "key_1"): []byte("123"),
			path.Join(testMultiSaveRoot, "key_2"): []byte("456"),
		}

		err = testCM.MultiWrite(ctx, kvs)
		assert.NoError(t, err)

		val, err := testCM.Read(ctx, path.Join(testMultiSaveRoot, "key_1"))
		assert.NoError(t, err)
		assert.Equal(t, []byte("123"), val)

		reader, err := testCM.Reader(ctx, path.Join(testMultiSaveRoot, "key_1"))
		assert.NoError(t, err)
		reader.Close()
	})

	t.Run("test Remove", func(t *testing.T) {
		testRemoveRoot := path.Join(testMinIOKVRoot, "test_remove")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testRemoveRoot)
		assert.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testRemoveRoot)

		prepareTests := []struct {
			k string
			v []byte
		}{
			{"key_1", []byte("123")},
			{"key_2", []byte("456")},
			{"mkey_1", []byte("111")},
			{"mkey_2", []byte("222")},
			{"mkey_3", []byte("333")},
			{"key_prefix_1", []byte("111")},
			{"key_prefix_2", []byte("222")},
			{"key_prefix_3", []byte("333")},
		}

		for _, test := range prepareTests {
			k := path.Join(testRemoveRoot, test.k)
			err = testCM.Write(ctx, k, test.v)
			require.NoError(t, err)
		}

		removeTests := []struct {
			removeKey         string
			valueBeforeRemove []byte

			description string
		}{
			{"key_1", []byte("123"), "remove key_1"},
			{"key_2", []byte("456"), "remove key_2"},
		}

		for _, test := range removeTests {
			t.Run(test.description, func(t *testing.T) {
				k := path.Join(testRemoveRoot, test.removeKey)
				v, err := testCM.Read(ctx, k)
				require.NoError(t, err)
				require.Equal(t, test.valueBeforeRemove, v)

				err = testCM.Remove(ctx, k)
				assert.NoError(t, err)

				v, err = testCM.Read(ctx, k)
				require.Error(t, err)
				require.Empty(t, v)
			})
		}

		multiRemoveTest := []string{
			path.Join(testRemoveRoot, "mkey_1"),
			path.Join(testRemoveRoot, "mkey_2"),
			path.Join(testRemoveRoot, "mkey_3"),
		}

		lv, err := testCM.MultiRead(ctx, multiRemoveTest)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]byte{[]byte("111"), []byte("222"), []byte("333")}, lv)

		err = testCM.MultiRemove(ctx, multiRemoveTest)
		assert.NoError(t, err)

		for _, k := range multiRemoveTest {
			v, err := testCM.Read(ctx, k)
			assert.Error(t, err)
			assert.Empty(t, v)
		}

		removeWithPrefixTest := []string{
			path.Join(testRemoveRoot, "key_prefix_1"),
			path.Join(testRemoveRoot, "key_prefix_2"),
			path.Join(testRemoveRoot, "key_prefix_3"),
		}
		removePrefix := path.Join(testRemoveRoot, "key_prefix")

		lv, err = testCM.MultiRead(ctx, removeWithPrefixTest)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]byte{[]byte("111"), []byte("222"), []byte("333")}, lv)

		err = testCM.RemoveWithPrefix(ctx, removePrefix)
		assert.NoError(t, err)

		for _, k := range removeWithPrefixTest {
			v, err := testCM.Read(ctx, k)
			assert.Error(t, err)
			assert.Empty(t, v)
		}
	})

	t.Run("test ReadAt", func(t *testing.T) {
		testLoadPartialRoot := path.Join(testMinIOKVRoot, "load_partial")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testLoadPartialRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testLoadPartialRoot)

		key := path.Join(testLoadPartialRoot, "TestMinIOKV_LoadPartial_key")
		value := []byte("TestMinIOKV_LoadPartial_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		var off, length int64
		var partial []byte

		off, length = 1, 1
		partial, err = testCM.ReadAt(ctx, key, off, length)
		assert.NoError(t, err)
		assert.ElementsMatch(t, partial, value[off:off+length])

		off, length = 0, int64(len(value))
		partial, err = testCM.ReadAt(ctx, key, off, length)
		assert.NoError(t, err)
		assert.ElementsMatch(t, partial, value[off:off+length])

		// error case
		off, length = 5, -2
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)

		off, length = -1, 2
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)

		off, length = 1, -2
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)

		err = testCM.Remove(ctx, key)
		assert.NoError(t, err)
		off, length = 1, 1
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)
	})

	t.Run("test Size", func(t *testing.T) {
		testGetSizeRoot := path.Join(testMinIOKVRoot, "get_size")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testGetSizeRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testGetSizeRoot)

		key := path.Join(testGetSizeRoot, "TestMinIOKV_GetSize_key")
		value := []byte("TestMinIOKV_GetSize_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		size, err := testCM.Size(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, size, int64(len(value)))

		key2 := path.Join(testGetSizeRoot, "TestMemoryKV_GetSize_key2")

		size, err = testCM.Size(ctx, key2)
		assert.Error(t, err)
		assert.Equal(t, int64(0), size)
	})

	t.Run("test Path", func(t *testing.T) {
		testGetPathRoot := path.Join(testMinIOKVRoot, "get_path")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testGetPathRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testGetPathRoot)

		key := path.Join(testGetPathRoot, "TestMinIOKV_GetSize_key")
		value := []byte("TestMinIOKV_GetSize_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		p, err := testCM.Path(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, p, key)

		key2 := path.Join(testGetPathRoot, "TestMemoryKV_GetSize_key2")

		p, err = testCM.Path(ctx, key2)
		assert.Error(t, err)
		assert.Equal(t, p, "")
	})

	t.Run("test Mmap", func(t *testing.T) {
		testMmapRoot := path.Join(testMinIOKVRoot, "mmap")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testMmapRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testMmapRoot)

		key := path.Join(testMmapRoot, "TestMinIOKV_GetSize_key")
		value := []byte("TestMinIOKV_GetSize_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		r, err := testCM.Mmap(ctx, key)
		assert.Error(t, err)
		assert.Nil(t, r)
	})

	t.Run("test Prefix", func(t *testing.T) {
		testPrefix := path.Join(testMinIOKVRoot, "prefix")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testPrefix)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testPrefix)

		pathB := path.Join("a", "b")

		key := path.Join(testPrefix, pathB)
		value := []byte("a")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		pathC := path.Join("a", "c")
		key = path.Join(testPrefix, pathC)
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		pathPrefix := path.Join(testPrefix, "a")
		r, m, err := ListAllChunkWithPrefix(ctx, testCM, pathPrefix, true)
		assert.NoError(t, err)
		assert.Equal(t, len(r), 2)
		assert.Equal(t, len(m), 2)

		key = path.Join(testPrefix, "b", "b", "b")
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		key = path.Join(testPrefix, "b", "a", "b")
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		key = path.Join(testPrefix, "bc", "a", "b")
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)
		dirs, mods, err := ListAllChunkWithPrefix(ctx, testCM, testPrefix+"/", true)
		assert.NoError(t, err)
		assert.Equal(t, 5, len(dirs))
		assert.Equal(t, 5, len(mods))

		dirs, mods, err = ListAllChunkWithPrefix(ctx, testCM, path.Join(testPrefix, "b"), true)
		assert.NoError(t, err)
		assert.Equal(t, 3, len(dirs))
		assert.Equal(t, 3, len(mods))

		testCM.RemoveWithPrefix(ctx, testPrefix)
		r, m, err = ListAllChunkWithPrefix(ctx, testCM, pathPrefix, true)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(r))
		assert.Equal(t, 0, len(m))

		// test wrong prefix
		b := make([]byte, 2048)
		pathWrong := path.Join(testPrefix, string(b))
		_, _, err = ListAllChunkWithPrefix(ctx, testCM, pathWrong, true)
		assert.Error(t, err)
	})

	t.Run("test NoSuchKey", func(t *testing.T) {
		testPrefix := path.Join(testMinIOKVRoot, "nokey")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testPrefix)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testPrefix)

		key := "a"

		_, err = testCM.Read(ctx, key)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrIoKeyNotFound))

		file, err := testCM.Reader(ctx, key)
		assert.NoError(t, err) // todo
		file.Close()

		_, err = testCM.ReadAt(ctx, key, 100, 1)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrIoKeyNotFound))
	})

	t.Run("test Copy", func(t *testing.T) {
		testCopyRoot := path.Join(testMinIOKVRoot, "test_copy")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newMinioChunkManager(ctx, testBucket, testCopyRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testCopyRoot)

		// Test successful copy
		t.Run("copy file successfully", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src", "file1")
			dstKey := path.Join(testCopyRoot, "dst", "file1")
			value := []byte("test data for copy")

			// Write source file
			err := testCM.Write(ctx, srcKey, value)
			require.NoError(t, err)

			// Copy file
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination file exists and has correct content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, value, dstData)

			// Verify source file still exists
			srcData, err := testCM.Read(ctx, srcKey)
			assert.NoError(t, err)
			assert.Equal(t, value, srcData)
		})

		// Test copy with non-existent source
		t.Run("copy non-existent source file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "not_exist", "file")
			dstKey := path.Join(testCopyRoot, "dst", "file")

			err := testCM.Copy(ctx, srcKey, dstKey)
			assert.Error(t, err)
		})

		// Test copy overwrite existing file
		t.Run("copy and overwrite existing file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src3", "file3")
			dstKey := path.Join(testCopyRoot, "dst3", "file3")
			srcValue := []byte("new content")
			oldValue := []byte("old content")

			// Create destination with old content
			err := testCM.Write(ctx, dstKey, oldValue)
			require.NoError(t, err)

			// Create source with new content
			err = testCM.Write(ctx, srcKey, srcValue)
			require.NoError(t, err)

			// Copy (should overwrite)
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination has new content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, srcValue, dstData)
		})

		// Test copy large file
		t.Run("copy large file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src4", "large_file")
			dstKey := path.Join(testCopyRoot, "dst4", "large_file")

			// Create 5MB file
			largeData := make([]byte, 5*1024*1024)
			for i := range largeData {
				largeData[i] = byte(i % 256)
			}

			err := testCM.Write(ctx, srcKey, largeData)
			require.NoError(t, err)

			// Copy large file
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, largeData, dstData)
		})

		// Test copy empty file
		t.Run("copy empty file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src5", "empty_file")
			dstKey := path.Join(testCopyRoot, "dst5", "empty_file")
			emptyData := []byte{}

			// Write empty file
			err := testCM.Write(ctx, srcKey, emptyData)
			require.NoError(t, err)

			// Copy empty file
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination exists, has size 0, and reads back as empty
			size, err := testCM.Size(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, int64(0), size)
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Empty(t, dstData)
		})

		// Test copy with nested path
		t.Run("copy file with nested path", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src6", "file6")
			dstKey := path.Join(testCopyRoot, "dst6", "nested", "deep", "path", "file6")
			value := []byte("test data for nested path copy")

			// Write source file
			err := testCM.Write(ctx, srcKey, value)
			require.NoError(t, err)

			// Copy to nested path
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination file exists and has correct content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, value, dstData)
		})
	})
}

func TestAzureChunkManager(t *testing.T) {
	testBucket := Params.MinioCfg.BucketName.GetValue()

	configRoot := Params.MinioCfg.RootPath.GetValue()

	testMinIOKVRoot := path.Join(configRoot, "milvus-minio-ut-root")

	t.Run("test load", func(t *testing.T) {
		testLoadRoot := path.Join(testMinIOKVRoot, "test_load")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testLoadRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testLoadRoot)

		assert.Equal(t, testLoadRoot, testCM.RootPath())

		prepareTests := []struct {
			key   string
			value []byte
		}{
			{"abc", []byte("123")},
			{"abcd", []byte("1234")},
			{"key_1", []byte("111")},
			{"key_2", []byte("222")},
			{"key_3", []byte("333")},
		}

		for _, test := range prepareTests {
			err = testCM.Write(ctx, path.Join(testLoadRoot, test.key), test.value)
			require.NoError(t, err)
		}

		loadTests := []struct {
			isvalid       bool
			loadKey       string
			expectedValue []byte

			description string
		}{
			{true, "abc", []byte("123"), "load valid key abc"},
			{true, "abcd", []byte("1234"), "load valid key abcd"},
			{true, "key_1", []byte("111"), "load valid key key_1"},
			{true, "key_2", []byte("222"), "load valid key key_2"},
			{true, "key_3", []byte("333"), "load valid key key_3"},
			{false, "key_not_exist", []byte(""), "load invalid key key_not_exist"},
			{false, "/", []byte(""), "load leading slash"},
		}

		for _, test := range loadTests {
			t.Run(test.description, func(t *testing.T) {
				if test.isvalid {
					got, err := testCM.Read(ctx, path.Join(testLoadRoot, test.loadKey))
					assert.NoError(t, err)
					assert.Equal(t, test.expectedValue, got)
				} else {
					if test.loadKey == "/" {
						got, err := testCM.Read(ctx, test.loadKey)
						assert.Error(t, err)
						assert.Empty(t, got)
						return
					}
					got, err := testCM.Read(ctx, path.Join(testLoadRoot, test.loadKey))
					assert.Error(t, err)
					assert.Empty(t, got)
				}
			})
		}

		loadWithPrefixTests := []struct {
			isvalid       bool
			prefix        string
			expectedValue [][]byte

			description string
		}{
			{true, "abc", [][]byte{[]byte("123"), []byte("1234")}, "load with valid prefix abc"},
			{true, "key_", [][]byte{[]byte("111"), []byte("222"), []byte("333")}, "load with valid prefix key_"},
			{true, "prefix", [][]byte{}, "load with valid but not exist prefix prefix"},
		}

		for _, test := range loadWithPrefixTests {
			t.Run(test.description, func(t *testing.T) {
				gotk, gotv, err := readAllChunkWithPrefix(ctx, testCM, path.Join(testLoadRoot, test.prefix))
				assert.NoError(t, err)
				assert.Equal(t, len(test.expectedValue), len(gotk))
				assert.Equal(t, len(test.expectedValue), len(gotv))
				assert.ElementsMatch(t, test.expectedValue, gotv)
			})
		}

		multiLoadTests := []struct {
			isvalid   bool
			multiKeys []string

			expectedValue [][]byte
			description   string
		}{
			{false, []string{"key_1", "key_not_exist"}, [][]byte{[]byte("111"), nil}, "multiload 1 exist 1 not"},
			{true, []string{"abc", "key_3"}, [][]byte{[]byte("123"), []byte("333")}, "multiload 2 exist"},
		}

		for _, test := range multiLoadTests {
			t.Run(test.description, func(t *testing.T) {
				for i := range test.multiKeys {
					test.multiKeys[i] = path.Join(testLoadRoot, test.multiKeys[i])
				}
				if test.isvalid {
					got, err := testCM.MultiRead(ctx, test.multiKeys)
					assert.NoError(t, err)
					assert.Equal(t, test.expectedValue, got)
				} else {
					got, err := testCM.MultiRead(ctx, test.multiKeys)
					assert.Error(t, err)
					assert.Equal(t, test.expectedValue, got)
				}
			})
		}
	})

	t.Run("test MultiSave", func(t *testing.T) {
		testMultiSaveRoot := path.Join(testMinIOKVRoot, "test_multisave")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testMultiSaveRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testMultiSaveRoot)

		err = testCM.Write(ctx, path.Join(testMultiSaveRoot, "key_1"), []byte("111"))
		assert.NoError(t, err)

		kvs := map[string][]byte{
			path.Join(testMultiSaveRoot, "key_1"): []byte("123"),
			path.Join(testMultiSaveRoot, "key_2"): []byte("456"),
		}

		err = testCM.MultiWrite(ctx, kvs)
		assert.NoError(t, err)

		val, err := testCM.Read(ctx, path.Join(testMultiSaveRoot, "key_1"))
		assert.NoError(t, err)
		assert.Equal(t, []byte("123"), val)

		reader, err := testCM.Reader(ctx, path.Join(testMultiSaveRoot, "key_1"))
		assert.NoError(t, err)
		reader.Close()
	})

	t.Run("test Remove", func(t *testing.T) {
		testRemoveRoot := path.Join(testMinIOKVRoot, "test_remove")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testRemoveRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testRemoveRoot)

		prepareTests := []struct {
			k string
			v []byte
		}{
			{"key_1", []byte("123")},
			{"key_2", []byte("456")},
			{"mkey_1", []byte("111")},
			{"mkey_2", []byte("222")},
			{"mkey_3", []byte("333")},
			{"key_prefix_1", []byte("111")},
			{"key_prefix_2", []byte("222")},
			{"key_prefix_3", []byte("333")},
		}

		for _, test := range prepareTests {
			k := path.Join(testRemoveRoot, test.k)
			err = testCM.Write(ctx, k, test.v)
			require.NoError(t, err)
		}

		removeTests := []struct {
			removeKey         string
			valueBeforeRemove []byte

			description string
		}{
			{"key_1", []byte("123"), "remove key_1"},
			{"key_2", []byte("456"), "remove key_2"},
		}

		for _, test := range removeTests {
			t.Run(test.description, func(t *testing.T) {
				k := path.Join(testRemoveRoot, test.removeKey)
				v, err := testCM.Read(ctx, k)
				require.NoError(t, err)
				require.Equal(t, test.valueBeforeRemove, v)

				err = testCM.Remove(ctx, k)
				assert.NoError(t, err)

				v, err = testCM.Read(ctx, k)
				require.Error(t, err)
				require.Empty(t, v)
			})
		}

		multiRemoveTest := []string{
			path.Join(testRemoveRoot, "mkey_1"),
			path.Join(testRemoveRoot, "mkey_2"),
			path.Join(testRemoveRoot, "mkey_3"),
		}

		lv, err := testCM.MultiRead(ctx, multiRemoveTest)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]byte{[]byte("111"), []byte("222"), []byte("333")}, lv)

		err = testCM.MultiRemove(ctx, multiRemoveTest)
		assert.NoError(t, err)

		for _, k := range multiRemoveTest {
			v, err := testCM.Read(ctx, k)
			assert.Error(t, err)
			assert.Empty(t, v)
		}

		removeWithPrefixTest := []string{
			path.Join(testRemoveRoot, "key_prefix_1"),
			path.Join(testRemoveRoot, "key_prefix_2"),
			path.Join(testRemoveRoot, "key_prefix_3"),
		}
		removePrefix := path.Join(testRemoveRoot, "key_prefix")

		lv, err = testCM.MultiRead(ctx, removeWithPrefixTest)
		require.NoError(t, err)
		require.ElementsMatch(t, [][]byte{[]byte("111"), []byte("222"), []byte("333")}, lv)

		err = testCM.RemoveWithPrefix(ctx, removePrefix)
		assert.NoError(t, err)

		for _, k := range removeWithPrefixTest {
			v, err := testCM.Read(ctx, k)
			assert.Error(t, err)
			assert.Empty(t, v)
		}
	})

	t.Run("test ReadAt", func(t *testing.T) {
		testLoadPartialRoot := path.Join(testMinIOKVRoot, "load_partial")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testLoadPartialRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testLoadPartialRoot)

		key := path.Join(testLoadPartialRoot, "TestMinIOKV_LoadPartial_key")
		value := []byte("TestMinIOKV_LoadPartial_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		var off, length int64
		var partial []byte

		off, length = 1, 1
		partial, err = testCM.ReadAt(ctx, key, off, length)
		assert.NoError(t, err)
		assert.ElementsMatch(t, partial, value[off:off+length])

		off, length = 0, int64(len(value))
		partial, err = testCM.ReadAt(ctx, key, off, length)
		assert.NoError(t, err)
		assert.ElementsMatch(t, partial, value[off:off+length])

		// error case
		off, length = 5, -2
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)

		off, length = -1, 2
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)

		off, length = 1, -2
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)

		err = testCM.Remove(ctx, key)
		assert.NoError(t, err)
		off, length = 1, 1
		_, err = testCM.ReadAt(ctx, key, off, length)
		assert.Error(t, err)
	})

	t.Run("test Size", func(t *testing.T) {
		testGetSizeRoot := path.Join(testMinIOKVRoot, "get_size")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testGetSizeRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testGetSizeRoot)

		key := path.Join(testGetSizeRoot, "TestMinIOKV_GetSize_key")
		value := []byte("TestMinIOKV_GetSize_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		size, err := testCM.Size(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, size, int64(len(value)))

		key2 := path.Join(testGetSizeRoot, "TestMemoryKV_GetSize_key2")

		size, err = testCM.Size(ctx, key2)
		assert.Error(t, err)
		assert.Equal(t, int64(0), size)
	})

	t.Run("test Path", func(t *testing.T) {
		testGetPathRoot := path.Join(testMinIOKVRoot, "get_path")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testGetPathRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testGetPathRoot)

		key := path.Join(testGetPathRoot, "TestMinIOKV_GetSize_key")
		value := []byte("TestMinIOKV_GetSize_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		p, err := testCM.Path(ctx, key)
		assert.NoError(t, err)
		assert.Equal(t, p, key)

		key2 := path.Join(testGetPathRoot, "TestMemoryKV_GetSize_key2")

		p, err = testCM.Path(ctx, key2)
		assert.Error(t, err)
		assert.Equal(t, p, "")
	})

	t.Run("test Mmap", func(t *testing.T) {
		testMmapRoot := path.Join(testMinIOKVRoot, "mmap")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testMmapRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testMmapRoot)

		key := path.Join(testMmapRoot, "TestMinIOKV_GetSize_key")
		value := []byte("TestMinIOKV_GetSize_value")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		r, err := testCM.Mmap(ctx, key)
		assert.Error(t, err)
		assert.Nil(t, r)
	})

	t.Run("test Prefix", func(t *testing.T) {
		testPrefix := path.Join(testMinIOKVRoot, "prefix")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testPrefix)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testPrefix)

		pathB := path.Join("a", "b")

		key := path.Join(testPrefix, pathB)
		value := []byte("a")

		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		pathC := path.Join("a", "c")
		key = path.Join(testPrefix, pathC)
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		pathPrefix := path.Join(testPrefix, "a")
		r, m, err := ListAllChunkWithPrefix(ctx, testCM, pathPrefix, true)
		assert.NoError(t, err)
		assert.Equal(t, len(r), 2)
		assert.Equal(t, len(m), 2)

		key = path.Join(testPrefix, "b", "b", "b")
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		key = path.Join(testPrefix, "b", "a", "b")
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)

		key = path.Join(testPrefix, "bc", "a", "b")
		err = testCM.Write(ctx, key, value)
		assert.NoError(t, err)
		dirs, mods, err := ListAllChunkWithPrefix(ctx, testCM, testPrefix+"/", true)
		assert.NoError(t, err)
		assert.Equal(t, 5, len(dirs))
		assert.Equal(t, 5, len(mods))

		dirs, mods, err = ListAllChunkWithPrefix(ctx, testCM, path.Join(testPrefix, "b"), true)
		assert.NoError(t, err)
		assert.Equal(t, 3, len(dirs))
		assert.Equal(t, 3, len(mods))

		testCM.RemoveWithPrefix(ctx, testPrefix)
		r, m, err = ListAllChunkWithPrefix(ctx, testCM, pathPrefix, true)
		assert.NoError(t, err)
		assert.Equal(t, 0, len(r))
		assert.Equal(t, 0, len(m))

		// test wrong prefix
		b := make([]byte, 2048)
		pathWrong := path.Join(testPrefix, string(b))
		_, _, err = ListAllChunkWithPrefix(ctx, testCM, pathWrong, true)
		assert.Error(t, err)
	})

	t.Run("test NoSuchKey", func(t *testing.T) {
		testPrefix := path.Join(testMinIOKVRoot, "nokey")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testPrefix)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testPrefix)

		key := "a"

		_, err = testCM.Read(ctx, key)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrIoKeyNotFound))

		_, err = testCM.Reader(ctx, key)
		// lazy error for real read
		assert.NoError(t, err)

		_, err = testCM.ReadAt(ctx, key, 100, 1)
		assert.Error(t, err)
		assert.True(t, errors.Is(err, merr.ErrIoKeyNotFound))
	})

	t.Run("test Copy", func(t *testing.T) {
		testCopyRoot := path.Join(testMinIOKVRoot, "test_copy_azure")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		testCM, err := newAzureChunkManager(ctx, testBucket, testCopyRoot)
		require.NoError(t, err)
		defer testCM.RemoveWithPrefix(ctx, testCopyRoot)

		// Test successful copy
		t.Run("copy file successfully", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src", "file1")
			dstKey := path.Join(testCopyRoot, "dst", "file1")
			value := []byte("test data for azure copy")

			// Write source file
			err := testCM.Write(ctx, srcKey, value)
			require.NoError(t, err)

			// Copy file
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination file exists and has correct content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, value, dstData)

			// Verify source file still exists
			srcData, err := testCM.Read(ctx, srcKey)
			assert.NoError(t, err)
			assert.Equal(t, value, srcData)
		})

		// Test copy with non-existent source
		t.Run("copy non-existent source file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "not_exist", "file")
			dstKey := path.Join(testCopyRoot, "dst", "file")

			err := testCM.Copy(ctx, srcKey, dstKey)
			assert.Error(t, err)
		})

		// Test copy overwrite existing file
		t.Run("copy and overwrite existing file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src3", "file3")
			dstKey := path.Join(testCopyRoot, "dst3", "file3")
			srcValue := []byte("new azure content")
			oldValue := []byte("old azure content")

			// Create destination with old content
			err := testCM.Write(ctx, dstKey, oldValue)
			require.NoError(t, err)

			// Create source with new content
			err = testCM.Write(ctx, srcKey, srcValue)
			require.NoError(t, err)

			// Copy (should overwrite)
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination has new content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, srcValue, dstData)
		})

		// Test copy large file
		t.Run("copy large file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src4", "large_file")
			dstKey := path.Join(testCopyRoot, "dst4", "large_file")

			// Create 5MB file
			largeData := make([]byte, 5*1024*1024)
			for i := range largeData {
				largeData[i] = byte(i % 256)
			}

			err := testCM.Write(ctx, srcKey, largeData)
			require.NoError(t, err)

			// Copy large file
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, largeData, dstData)
		})

		// Test copy empty file
		t.Run("copy empty file", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src5", "empty_file")
			dstKey := path.Join(testCopyRoot, "dst5", "empty_file")
			emptyData := []byte{}

			// Write empty file
			err := testCM.Write(ctx, srcKey, emptyData)
			require.NoError(t, err)

			// Copy empty file
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination exists, has size 0, and reads back as empty
			size, err := testCM.Size(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, int64(0), size)
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Empty(t, dstData)
		})

		// Test copy with nested path
		t.Run("copy file with nested path", func(t *testing.T) {
			srcKey := path.Join(testCopyRoot, "src6", "file6")
			dstKey := path.Join(testCopyRoot, "dst6", "nested", "deep", "path", "file6")
			value := []byte("test data for nested path copy")

			// Write source file
			err := testCM.Write(ctx, srcKey, value)
			require.NoError(t, err)

			// Copy to nested path
			err = testCM.Copy(ctx, srcKey, dstKey)
			assert.NoError(t, err)

			// Verify destination file exists and has correct content
			dstData, err := testCM.Read(ctx, dstKey)
			assert.NoError(t, err)
			assert.Equal(t, value, dstData)
		})
	})
}

func TestRemoteChunkManagerCanceledMetrics(t *testing.T) {
	mcm := &RemoteChunkManager{}

	t.Run("get", func(t *testing.T) {
		cancelCounter := metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataGetLabel, metrics.CancelLabel)
		failCounter := metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataGetLabel, metrics.FailLabel)
		cancelBefore := testutil.ToFloat64(cancelCounter)
		failBefore := testutil.ToFloat64(failCounter)

		mcm.client = &canceledObjectStorage{getErr: objectstorage.ToMilvusIoError("test/path", context.Canceled)}
		_, err := mcm.getObject(context.Background(), "test-bucket", "test/path", 0, 0)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, cancelBefore+1, testutil.ToFloat64(cancelCounter))
		assert.Equal(t, failBefore, testutil.ToFloat64(failCounter))
	})

	t.Run("put", func(t *testing.T) {
		cancelCounter := metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.CancelLabel)
		failCounter := metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.FailLabel)
		cancelBefore := testutil.ToFloat64(cancelCounter)
		failBefore := testutil.ToFloat64(failCounter)

		mcm.client = &canceledObjectStorage{putErr: objectstorage.ToMilvusIoError("test/path", context.Canceled)}
		err := mcm.putObject(context.Background(), "test-bucket", "test/path", nil, 0)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, cancelBefore+1, testutil.ToFloat64(cancelCounter))
		assert.Equal(t, failBefore, testutil.ToFloat64(failCounter))
	})
}

type canceledObjectStorage struct {
	getErr error
	putErr error
}

func (s *canceledObjectStorage) GetObject(context.Context, string, string, int64, int64) (FileReader, error) {
	return nil, s.getErr
}

func (s *canceledObjectStorage) PutObject(context.Context, string, string, io.Reader, int64) error {
	return s.putErr
}

func (*canceledObjectStorage) StatObject(context.Context, string, string) (int64, error) {
	return 0, nil
}

func (*canceledObjectStorage) WalkWithObjects(context.Context, string, string, bool, ChunkObjectWalkFunc) error {
	return nil
}

func (*canceledObjectStorage) RemoveObject(context.Context, string, string) error {
	return nil
}

func (*canceledObjectStorage) CopyObjectCrossBucket(context.Context, string, string, string, string) error {
	return nil
}

func TestToMilvusIoError(t *testing.T) {
	fileName := "test_file"

	t.Run("nil error", func(t *testing.T) {
		err := ToMilvusIoError(fileName, nil)
		assert.NoError(t, err)
	})

	t.Run("io.ErrUnexpectedEOF", func(t *testing.T) {
		err := ToMilvusIoError(fileName, io.ErrUnexpectedEOF)
		assert.ErrorIs(t, err, merr.ErrIoUnexpectEOF)
	})

	t.Run("syscall.ECONNRESET", func(t *testing.T) {
		err := ToMilvusIoError(fileName, syscall.ECONNRESET)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	})

	t.Run("generic error", func(t *testing.T) {
		err := ToMilvusIoError(fileName, errors.New("some error"))
		assert.ErrorIs(t, err, merr.ErrIoFailed)
	})

	for _, test := range []struct {
		name string
		err  error
		code int32
	}{
		{name: "context canceled", err: context.Canceled, code: merr.CanceledCode},
		{name: "context deadline exceeded", err: context.DeadlineExceeded, code: merr.TimeoutCode},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := ToMilvusIoError(fileName, test.err)
			assert.ErrorIs(t, err, test.err)
			assert.Equal(t, test.code, merr.Code(err))
		})

		t.Run("wrapped "+test.name, func(t *testing.T) {
			cause := merr.Wrap(test.err, "object storage request failed")
			err := ToMilvusIoError(fileName, cause)
			assert.ErrorIs(t, err, test.err)
			assert.Equal(t, test.code, merr.Code(err))
		})
	}

	t.Run("minio NoSuchKey", func(t *testing.T) {
		minioErr := minio.ErrorResponse{Code: "NoSuchKey"}
		err := ToMilvusIoError(fileName, minioErr)
		assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	})

	t.Run("minio SlowDown", func(t *testing.T) {
		minioErr := minio.ErrorResponse{Code: "SlowDown"}
		err := ToMilvusIoError(fileName, minioErr)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	})

	t.Run("minio TooManyRequestsException", func(t *testing.T) {
		minioErr := minio.ErrorResponse{Code: "TooManyRequestsException"}
		err := ToMilvusIoError(fileName, minioErr)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	})

	t.Run("minio other error", func(t *testing.T) {
		minioErr := minio.ErrorResponse{Code: "AccessDenied"}
		err := ToMilvusIoError(fileName, minioErr)
		assert.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	})

	t.Run("azure BlobNotFound", func(t *testing.T) {
		azureErr := &azcore.ResponseError{ErrorCode: string(bloberror.BlobNotFound)}
		err := ToMilvusIoError(fileName, azureErr)
		assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	})

	t.Run("azure ServerBusy", func(t *testing.T) {
		azureErr := &azcore.ResponseError{ErrorCode: string(bloberror.ServerBusy)}
		err := ToMilvusIoError(fileName, azureErr)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	})

	t.Run("azure other error", func(t *testing.T) {
		azureErr := &azcore.ResponseError{ErrorCode: "SomeOtherError"}
		err := ToMilvusIoError(fileName, azureErr)
		assert.ErrorIs(t, err, merr.ErrIoFailed)
	})

	t.Run("googleapi NotFound", func(t *testing.T) {
		googleErr := &googleapi.Error{Code: http.StatusNotFound}
		err := ToMilvusIoError(fileName, googleErr)
		assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	})

	t.Run("googleapi TooManyRequests", func(t *testing.T) {
		googleErr := &googleapi.Error{Code: http.StatusTooManyRequests}
		err := ToMilvusIoError(fileName, googleErr)
		assert.ErrorIs(t, err, merr.ErrIoTooManyRequests)
	})

	t.Run("googleapi permission denied", func(t *testing.T) {
		googleErr := &googleapi.Error{Code: http.StatusForbidden}
		err := ToMilvusIoError(fileName, googleErr)
		assert.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	})

	// Test cases for passing merr.ErrIo* errors directly
	// These should be returned as-is without re-wrapping
	t.Run("direct merr.ErrIoKeyNotFound", func(t *testing.T) {
		err := ToMilvusIoError(fileName, merr.ErrIoKeyNotFound)
		assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		// assert.Same() removed: merr errors are struct values, not pointers
		// ErrorIs() is sufficient to verify no unwanted wrapping occurred
	})

	t.Run("direct merr.ErrIoPermissionDenied", func(t *testing.T) {
		err := ToMilvusIoError(fileName, merr.ErrIoPermissionDenied)
		assert.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	})

	t.Run("direct merr.ErrIoBucketNotFound", func(t *testing.T) {
		err := ToMilvusIoError(fileName, merr.ErrIoBucketNotFound)
		assert.ErrorIs(t, err, merr.ErrIoBucketNotFound)
	})

	t.Run("direct merr.ErrIoInvalidArgument", func(t *testing.T) {
		err := ToMilvusIoError(fileName, merr.ErrIoInvalidArgument)
		assert.ErrorIs(t, err, merr.ErrIoInvalidArgument)
	})

	t.Run("wrapped merr.ErrIoKeyNotFound", func(t *testing.T) {
		wrappedErr := fmt.Errorf("failed to read: %w", merr.ErrIoKeyNotFound)
		err := ToMilvusIoError(fileName, wrappedErr)
		assert.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		// Verify the error is returned without additional wrapping
		assert.Equal(t, wrappedErr, err, "should return wrapped error as-is")
	})
}

func tlsVersionName(v uint16) string {
	switch v {
	case tls.VersionTLS10:
		return "TLS 1.0"
	case tls.VersionTLS11:
		return "TLS 1.1"
	case tls.VersionTLS12:
		return "TLS 1.2"
	case tls.VersionTLS13:
		return "TLS 1.3"
	default:
		return "unknown"
	}
}

// TestRemoteChunkManagerTLSVersion tests TLS version configuration via NewRemoteChunkManager.
// Works for any cloud provider. Auth: ACCESS_KEY+SECRET_KEY, or USE_IAM=true.
//
// ACCESS_KEY+SECRET_KEY require:
//   - ADDRESS, BUCKET_NAME, CLOUD_PROVIDER, ACCESS_KEY, SECRET_KEY.
//
// USE_IAM require:
//   - ADDRESS, BUCKET_NAME, CLOUD_PROVIDER, USE_IAM=true.
//
// CLOUD_PROVIDER: aws, gcp (S3 compatibility mode), gcpnative, or azure.
func TestRemoteChunkManagerTLSVersion(t *testing.T) {
	address := os.Getenv("ADDRESS")
	accessKey := os.Getenv("ACCESS_KEY")
	secretKey := os.Getenv("SECRET_KEY")
	bucketName := os.Getenv("BUCKET_NAME")
	cloudProvider := os.Getenv("CLOUD_PROVIDER")
	useIAM := os.Getenv("USE_IAM") == "true"

	if bucketName == "" || cloudProvider == "" {
		t.Skip("Skipping: set BUCKET_NAME, CLOUD_PROVIDER env vars to run this test")
	}
	hasAKSK := accessKey != "" && secretKey != ""
	if !hasAKSK && !useIAM {
		t.Skip("Skipping: set ACCESS_KEY+SECRET_KEY or USE_IAM=true to run this test")
	}

	// Determine the TLS host for probing
	tlsHost := address
	if cloudProvider == "azure" {
		tlsHost = accessKey + ".blob." + address
	}
	if cloudProvider == "gcpnative" && tlsHost == "" {
		tlsHost = "storage.googleapis.com"
	}

	newConfig := func(tlsMinVersion string) *objectstorage.Config {
		return &objectstorage.Config{
			Address:           address,
			AccessKeyID:       accessKey,
			SecretAccessKeyID: secretKey,
			BucketName:        bucketName,
			UseSSL:            true,
			SslTLSMinVersion:  tlsMinVersion,
			CloudProvider:     cloudProvider,
			UseIAM:            useIAM,
			CreateBucket:      true,
		}
	}

	ctx := context.Background()

	t.Run("check_server_tls_support", func(t *testing.T) {
		if tlsHost == "" {
			t.Skip("Skipping: ADDRESS not set, cannot probe TLS")
		}
		for _, ver := range []struct {
			name string
			ver  uint16
		}{
			{"TLS 1.2", tls.VersionTLS12},
			{"TLS 1.3", tls.VersionTLS13},
		} {
			conn, err := tls.Dial("tcp", tlsHost+":443", &tls.Config{
				MinVersion: ver.ver,
				MaxVersion: ver.ver,
			})
			if err != nil {
				t.Logf("%s -> %s: NOT supported (%v)", tlsHost, ver.name, err)
			} else {
				state := conn.ConnectionState()
				t.Logf("%s -> %s: supported (negotiated: %s)", tlsHost, ver.name, tlsVersionName(state.Version))
				conn.Close()
			}
		}
	})

	t.Run("tls12", func(t *testing.T) {
		cm, err := NewRemoteChunkManager(ctx, newConfig("1.2"))
		require.NoError(t, err, "NewRemoteChunkManager with TLS 1.2 should succeed")
		require.NotNil(t, cm)

		// Write and read back to verify the connection works end-to-end
		key := path.Join("tls-test", "tls12-test-key")
		value := []byte("tls12-test-value")
		err = cm.Write(ctx, key, value)
		require.NoError(t, err, "Write should succeed over TLS 1.2")

		got, err := cm.Read(ctx, key)
		require.NoError(t, err, "Read should succeed over TLS 1.2")
		assert.Equal(t, value, got)

		_ = cm.Remove(ctx, key)
		t.Logf("NewRemoteChunkManager(SslTLSMinVersion=1.2, CloudProvider=%s): Write/Read OK", cloudProvider)
	})

	t.Run("tls13", func(t *testing.T) {
		if tlsHost != "" {
			conn, err := tls.Dial("tcp", tlsHost+":443", &tls.Config{
				MinVersion: tls.VersionTLS13,
			})
			if err != nil {
				t.Skipf("Skipping: %s does not support TLS 1.3 (%v)", tlsHost, err)
			}
			conn.Close()
		}

		cm, err := NewRemoteChunkManager(ctx, newConfig("1.3"))
		require.NoError(t, err, "NewRemoteChunkManager with TLS 1.3 should succeed")
		require.NotNil(t, cm)

		key := path.Join("tls-test", "tls13-test-key")
		value := []byte("tls13-test-value")
		err = cm.Write(ctx, key, value)
		require.NoError(t, err, "Write should succeed over TLS 1.3")

		got, err := cm.Read(ctx, key)
		require.NoError(t, err, "Read should succeed over TLS 1.3")
		assert.Equal(t, value, got)

		_ = cm.Remove(ctx, key)
		t.Logf("NewRemoteChunkManager(SslTLSMinVersion=1.3, CloudProvider=%s): Write/Read OK", cloudProvider)
	})

	t.Run("no_tls_version_set", func(t *testing.T) {
		cm, err := NewRemoteChunkManager(ctx, newConfig(""))
		require.NoError(t, err, "NewRemoteChunkManager without TLS version should succeed")
		require.NotNil(t, cm)
		t.Logf("NewRemoteChunkManager(SslTLSMinVersion=<empty>, CloudProvider=%s): OK (default)", cloudProvider)
	})
}

type sizedObjectStorageTarget struct{ ObjectStorage }

func (*sizedObjectStorageTarget) CopyObjectCrossBucketAndGetSize(context.Context, string, string, string, string) (int64, error) {
	panic("must be mocked")
}

func TestServerObjectStoreCopySize(t *testing.T) {
	t.Run("legacy MinIO stats source once", func(t *testing.T) {
		var stats int
		stat := mockey.Mock((*minio.Client).StatObject).To(func(_ *minio.Client, _ context.Context, bucket, key string, _ minio.StatObjectOptions) (minio.ObjectInfo, error) {
			stats++
			require.Equal(t, "source", bucket)
			require.Equal(t, "src", key)
			return minio.ObjectInfo{Size: 9}, nil
		}).Build()
		defer stat.UnPatch()
		copy := mockey.Mock(minio.Core.CopyObject).Return(minio.ObjectInfo{ETag: "copied"}, nil).Build()
		defer copy.UnPatch()
		client := &MinioObjectStorage{Client: &minio.Client{}}
		_, err := NewObjectStore(&RemoteChunkManager{client: client}).Copy(context.Background(), objectstore.CopyRequest{Source: objectstore.Object{Bucket: "source", Key: "src"}, Destination: objectstore.Object{Bucket: "target", Key: "dst"}})
		require.NoError(t, err)
		require.Equal(t, 1, stats)
	})
	// Provider routing is exercised by TestMinioObjectStorageCopyObjectCrossBucket;
	// this boundary must select the sized capability and preserve its result.
	for _, tc := range []struct {
		name string
		size int64
		err  error
	}{
		{name: "success", size: 9},
		{name: "empty"},
		{name: "negative", size: -1},
		{name: "failure", err: context.Canceled},
	} {
		t.Run("sized backend/"+tc.name, func(t *testing.T) {
			copy := mockey.Mock((*sizedObjectStorageTarget).CopyObjectCrossBucketAndGetSize).To(func(_ *sizedObjectStorageTarget, _ context.Context, srcBucket, src, dstBucket, dst string) (int64, error) {
				require.Equal(t, []string{"source", "src", "target", "dst"}, []string{srcBucket, src, dstBucket, dst})
				return tc.size, tc.err
			}).Build()
			defer copy.UnPatch()
			result, err := NewObjectStore(&RemoteChunkManager{client: &sizedObjectStorageTarget{}}).Copy(context.Background(), objectstore.CopyRequest{Source: objectstore.Object{Bucket: "source", Key: "src"}, Destination: objectstore.Object{Bucket: "target", Key: "dst"}})
			size := result
			if tc.size < 0 {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			} else {
				require.ErrorIs(t, err, tc.err)
			}
			if err != nil {
				require.Zero(t, size)
			} else {
				require.Equal(t, tc.size, size)
			}
		})
	}
	for _, tc := range []struct {
		name             string
		size             int64
		copyErr, statErr error
	}{
		{name: "success", size: 9},
		{name: "empty"},
		{name: "copy failure", copyErr: context.Canceled},
		{name: "stat failure", statErr: context.Canceled},
		{name: "negative size", size: -1},
	} {
		t.Run("backend fallback/"+tc.name, func(t *testing.T) {
			client := &objectStorageTarget{}
			var calls, stats int
			copy := mockey.Mock((*objectStorageTarget).CopyObjectCrossBucket).To(func(context.Context, string, string, string, string) error { calls++; return tc.copyErr }).Build()
			defer copy.UnPatch()
			stat := mockey.Mock((*objectStorageTarget).StatObject).To(func(_ *objectStorageTarget, _ context.Context, bucket, key string) (int64, error) {
				require.Equal(t, 1, calls, "query destination only after copy")
				require.Equal(t, "target", bucket)
				require.Equal(t, "dst", key)
				stats++
				return tc.size, tc.statErr
			}).Build()
			defer stat.UnPatch()
			result, err := NewObjectStore(&RemoteChunkManager{client: client}).Copy(context.Background(), objectstore.CopyRequest{Source: objectstore.Object{Bucket: "source", Key: "src"}, Destination: objectstore.Object{Bucket: "target", Key: "dst"}})
			size := result
			require.Equal(t, 1, calls)
			if tc.copyErr != nil {
				require.ErrorIs(t, err, tc.copyErr)
				require.Zero(t, stats)
			} else {
				require.Equal(t, 1, stats)
				if tc.statErr != nil {
					require.ErrorIs(t, err, tc.statErr)
				} else if tc.size < 0 {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.size, size)
				}
			}
			if err != nil {
				require.Zero(t, size)
			}
			var sizeErr *objectstore.CopySizeError
			require.Equal(t, tc.copyErr == nil && (tc.statErr != nil || tc.size < 0), errors.As(err, &sizeErr))
		})
	}
}

func TestServerObjectStoreLocalAndBucketRouting(t *testing.T) {
	ctx := context.Background()
	cm := NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	target := NewObjectStore(cm)
	src := objectstore.Object{Key: path.Join(cm.RootPath(), "src")}
	dst := objectstore.Object{Key: path.Join(cm.RootPath(), "dst")}
	require.NoError(t, target.Write(ctx, src, []byte("snapshot")))
	data, err := target.Read(ctx, src)
	require.NoError(t, err)
	require.Equal(t, []byte("snapshot"), data)
	size, err := target.Copy(ctx, objectstore.CopyRequest{Source: src, Destination: dst})
	require.NoError(t, err)
	require.EqualValues(t, len(data), size)
	_, err = target.Copy(ctx, objectstore.CopyRequest{Source: objectstore.Object{Bucket: "other", Key: src.Key}, Destination: dst})
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	_, err = target.Copy(ctx, objectstore.CopyRequest{Source: objectstore.Object{Key: src.Key + "missing"}, Destination: dst})
	require.Error(t, err)
	_, err = NewObjectStore(nil).Read(ctx, objectstore.Object{Key: "k"})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	err = NewObjectStore(nil).Write(ctx, objectstore.Object{Key: "k"}, []byte("v"))
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = NewObjectStore(nil).Copy(ctx, objectstore.CopyRequest{})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	stat := mockey.Mock((*LocalChunkManager).Size).Return(int64(0), merr.ErrIoPermissionDenied).Build()
	_, err = target.Copy(ctx, objectstore.CopyRequest{Source: src, Destination: dst})
	stat.UnPatch()
	require.ErrorIs(t, err, merr.ErrIoPermissionDenied)
	var sizeErr *objectstore.CopySizeError
	require.ErrorAs(t, err, &sizeErr)
	require.Contains(t, err.Error(), "copy completed but size unavailable")

	remote := &RemoteChunkManager{bucketName: "original"}
	var readBucket, writeBucket string
	defer mockey.Mock((*RemoteChunkManager).Read).To(func(cm *RemoteChunkManager, _ context.Context, key string) ([]byte, error) {
		readBucket = cm.bucketName
		require.Equal(t, "key", key)
		return []byte("remote"), nil
	}).Build().UnPatch()
	defer mockey.Mock((*RemoteChunkManager).Write).To(func(cm *RemoteChunkManager, _ context.Context, key string, data []byte) error {
		writeBucket = cm.bucketName
		require.Equal(t, "key", key)
		require.Equal(t, []byte("remote"), data)
		return nil
	}).Build().UnPatch()
	remoteStore := NewObjectStore(remote)
	data, err = remoteStore.Read(ctx, objectstore.Object{Bucket: "read-bucket", Key: "key"})
	require.NoError(t, err)
	require.NoError(t, remoteStore.Write(ctx, objectstore.Object{Bucket: "write-bucket", Key: "key"}, data))
	require.Equal(t, "read-bucket", readBucket)
	require.Equal(t, "write-bucket", writeBucket)
	require.Equal(t, "original", remote.bucketName)
}

type stubObjectStorage struct {
	ObjectStorage
	getObject func(ctx context.Context, bucketName, objectName string, offset, size int64) (FileReader, error)
}

func (s *stubObjectStorage) GetObject(ctx context.Context, bucketName, objectName string, offset, size int64) (FileReader, error) {
	return s.getObject(ctx, bucketName, objectName, offset, size)
}

type stubFileReader struct {
	data       []byte
	size       int64
	sizeErr    error
	prefetchFn func([]byte) (int, error)
	readCalls  int
	sizeCalls  int
	offset     int
}

func (r *stubFileReader) Read(p []byte) (int, error) {
	r.readCalls++
	if r.readCalls == 1 && r.prefetchFn != nil {
		return r.prefetchFn(p)
	}
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.offset:])
	r.offset += n
	return n, nil
}

func (r *stubFileReader) Close() error { return nil }

func (r *stubFileReader) ReadAt(p []byte, off int64) (int, error) {
	return 0, io.EOF
}

func (r *stubFileReader) Seek(offset int64, whence int) (int64, error) {
	return 0, nil
}

func (r *stubFileReader) Size() (int64, error) {
	r.sizeCalls++
	return r.size, r.sizeErr
}

func TestRemoteChunkManagerReadZeroByteObject(t *testing.T) {
	ctx := context.Background()

	t.Run("minio-like prefetch EOF on zero-byte object returns empty bytes", func(t *testing.T) {
		var getCalls int
		var reader *stubFileReader
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 3,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					reader = &stubFileReader{
						size:       0,
						prefetchFn: func([]byte) (int, error) { return 0, io.EOF },
					}
					return reader, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.NoError(t, err)
		require.NotNil(t, data)
		require.Empty(t, data)
		require.Equal(t, 1, getCalls)
		require.Equal(t, 1, reader.readCalls)
		require.Equal(t, 1, reader.sizeCalls)
	})

	t.Run("nil prefetch error on zero-byte object returns empty bytes", func(t *testing.T) {
		var reader *stubFileReader
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 3,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					reader = &stubFileReader{
						size:       0,
						prefetchFn: func([]byte) (int, error) { return 0, nil },
					}
					return reader, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.NoError(t, err)
		require.NotNil(t, data)
		require.Empty(t, data)
		require.Equal(t, 1, reader.readCalls)
		require.Equal(t, 1, reader.sizeCalls)
	})

	t.Run("prefetch EOF on non-empty object fails as unexpected EOF", func(t *testing.T) {
		var getCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 2,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					return &stubFileReader{
						size:       16,
						prefetchFn: func([]byte) (int, error) { return 0, io.EOF },
					}, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoUnexpectEOF)
		require.Equal(t, 2, getCalls)
	})

	t.Run("wrapped io.EOF transport error does not fall through to Size", func(t *testing.T) {
		var getCalls int
		var reader *stubFileReader
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 2,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					reader = &stubFileReader{
						size: 0,
						prefetchFn: func([]byte) (int, error) {
							return 0, &url.Error{Op: "Get", URL: "http://example.invalid/manifests/1.pb", Err: io.EOF}
						},
					}
					return reader, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoFailed)
		require.Equal(t, 1, getCalls)
		require.Equal(t, 0, reader.sizeCalls)
	})

	t.Run("negative object size fails without panicking", func(t *testing.T) {
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 2,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					return &stubFileReader{
						size:       -1,
						prefetchFn: func([]byte) (int, error) { return 0, nil },
					}, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoFailed)
	})

	t.Run("non-retryable size error after prefetch EOF stops without retry", func(t *testing.T) {
		var getCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 3,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					return &stubFileReader{
						size:       -1,
						sizeErr:    minio.ErrorResponse{Code: "NoSuchKey"},
						prefetchFn: func([]byte) (int, error) { return 0, io.EOF },
					}, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		require.Equal(t, 1, getCalls)
	})

	t.Run("retryable size error after prefetch EOF retries", func(t *testing.T) {
		var getCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 2,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					return &stubFileReader{
						size:       -1,
						sizeErr:    minio.ErrorResponse{Code: "SlowDown"},
						prefetchFn: func([]byte) (int, error) { return 0, io.EOF },
					}, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoTooManyRequests)
		require.Equal(t, 2, getCalls)
	})

	t.Run("non-EOF prefetch error skips Size and stops when non-retryable", func(t *testing.T) {
		var getCalls int
		var reader *stubFileReader
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 3,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					reader = &stubFileReader{
						size:       0,
						prefetchFn: func([]byte) (int, error) { return 0, minio.ErrorResponse{Code: "NoSuchKey"} },
					}
					return reader, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
		require.Equal(t, 1, getCalls)
		require.Equal(t, 0, reader.sizeCalls)
	})
}

func TestRemoteChunkManagerReadHTTPBackends(t *testing.T) {
	ctx := context.Background()

	t.Run("real MinioObjectStorage reads zero-byte object", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "0")
			w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e"`)
			w.Header().Set("Last-Modified", "Wed, 23 Sep 2026 00:00:00 GMT")
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		client, err := minio.New(strings.TrimPrefix(server.URL, "http://"), &minio.Options{
			Creds:        credentials.NewStaticV4("access", "secret", ""),
			Region:       "us-east-1",
			BucketLookup: minio.BucketLookupPath,
		})
		require.NoError(t, err)

		mcm := &RemoteChunkManager{
			client:            &MinioObjectStorage{Client: client, cloudProvider: objectstorage.CloudProviderAWS},
			bucketName:        "bucket",
			readRetryAttempts: 1,
		}
		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.NoError(t, err)
		require.NotNil(t, data)
		require.Empty(t, data)
	})

	t.Run("real AzureObjectStorage reads zero-byte object", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "0")
			w.Header().Set("ETag", `"0x0"`)
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		client, err := service.NewClientWithNoCredential(server.URL, &service.ClientOptions{
			ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
		})
		require.NoError(t, err)

		mcm := &RemoteChunkManager{
			client:            &AzureObjectStorage{Client: client},
			bucketName:        "bucket",
			readRetryAttempts: 1,
		}
		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.NoError(t, err)
		require.NotNil(t, data)
		require.Empty(t, data)
	})

	t.Run("real AzureObjectStorage connection drop EOF does not return empty bytes", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hj, ok := w.(http.Hijacker)
			require.True(t, ok)
			conn, _, err := hj.Hijack()
			require.NoError(t, err)
			_ = conn.Close()
		}))
		defer server.Close()

		client, err := service.NewClientWithNoCredential(server.URL, &service.ClientOptions{
			ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
		})
		require.NoError(t, err)

		mcm := &RemoteChunkManager{
			client:            &AzureObjectStorage{Client: client},
			bucketName:        "bucket",
			readRetryAttempts: 1,
		}
		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.Error(t, err)
	})

	t.Run("real AzureObjectStorage missing Content-Length fails without panicking", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("chunked"))
			w.(http.Flusher).Flush()
		}))
		defer server.Close()

		client, err := service.NewClientWithNoCredential(server.URL, &service.ClientOptions{
			ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
		})
		require.NoError(t, err)

		mcm := &RemoteChunkManager{
			client:            &AzureObjectStorage{Client: client},
			bucketName:        "bucket",
			readRetryAttempts: 1,
		}
		data, err := mcm.Read(ctx, "manifests/1.pb")
		require.Nil(t, data)
		require.ErrorIs(t, err, merr.ErrIoFailed)
	})

	t.Run("real AzureObjectStorage BlobReader.Size fails before read", func(t *testing.T) {
		client, err := service.NewClientWithNoCredential("http://127.0.0.1:1", nil)
		require.NoError(t, err)
		store := &AzureObjectStorage{Client: client}
		reader, err := store.GetObject(ctx, "bucket", "manifests/1.pb", 0, 0)
		require.NoError(t, err)
		defer reader.Close()
		size, err := reader.Size()
		require.Equal(t, int64(-1), size)
		require.ErrorIs(t, err, merr.ErrIoFailed)
	})
}

type stubStatObjectStorage struct {
	stubObjectStorage
	statObject func(ctx context.Context, bucketName, objectName string) (int64, error)
}

func (s *stubStatObjectStorage) StatObject(ctx context.Context, bucketName, objectName string) (int64, error) {
	return s.statObject(ctx, bucketName, objectName)
}

// responseHeaderTimeoutErr returns the error net/http produces when a server
// accepts a request but does not send response headers in time.
func responseHeaderTimeoutErr(t *testing.T) error {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()
	client := &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 50 * time.Millisecond}}
	_, err := client.Get(srv.URL) //nolint:bodyclose // the request fails, there is no body
	// The properties the classification depends on: a timeout net.Error that
	// matches context.DeadlineExceeded through errors.Is.
	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	return err
}

// A transport timeout means the object store did not answer one request in
// time. Read and Size must retry it instead of returning on the first one.
func TestRemoteChunkManagerRetriesTransportTimeout(t *testing.T) {
	ctx := context.Background()
	timeoutErr := responseHeaderTimeoutErr(t)

	t.Run("Read retries a response header timeout", func(t *testing.T) {
		var getCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 5,
			client: &stubObjectStorage{
				getObject: func(context.Context, string, string, int64, int64) (FileReader, error) {
					getCalls++
					if getCalls < 3 {
						return &stubFileReader{
							size:       4,
							prefetchFn: func([]byte) (int, error) { return 0, timeoutErr },
						}, nil
					}
					return &stubFileReader{data: []byte("data"), size: 4}, nil
				},
			},
		}

		data, err := mcm.Read(ctx, "delta_log/1/2/3/4")
		require.NoError(t, err)
		require.Equal(t, []byte("data"), data)
		require.Equal(t, 3, getCalls)
	})

	t.Run("Size retries a response header timeout", func(t *testing.T) {
		var statCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 5,
			client: &stubStatObjectStorage{
				statObject: func(context.Context, string, string) (int64, error) {
					statCalls++
					if statCalls < 3 {
						return 0, timeoutErr
					}
					return 42, nil
				},
			},
		}

		size, err := mcm.Size(ctx, "insert_log/1/2/3/101/4")
		require.NoError(t, err)
		require.EqualValues(t, 42, size)
		require.Equal(t, 3, statCalls)
	})

	t.Run("retries are bounded and the error stays retryable", func(t *testing.T) {
		var statCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 2,
			client: &stubStatObjectStorage{
				statObject: func(context.Context, string, string) (int64, error) {
					statCalls++
					return 0, timeoutErr
				},
			},
		}

		_, err := mcm.Size(ctx, "insert_log/1/2/3/101/4")
		require.Error(t, err)
		require.Equal(t, 2, statCalls)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.Contains(t, err.Error(), timeoutErr.Error())
		require.False(t, merr.IsCanceledOrTimeout(err))
	})

	t.Run("the caller's own deadline is not retried", func(t *testing.T) {
		var statCalls int
		mcm := &RemoteChunkManager{
			bucketName:        "bucket",
			readRetryAttempts: 5,
			client: &stubStatObjectStorage{
				statObject: func(context.Context, string, string) (int64, error) {
					statCalls++
					return 0, &url.Error{Op: "Head", URL: "http://store/bucket/key", Err: context.DeadlineExceeded}
				},
			},
		}

		_, err := mcm.Size(ctx, "insert_log/1/2/3/101/4")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, statCalls)
	})
}
