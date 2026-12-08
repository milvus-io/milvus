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

package datanode

import (
	"context"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Exercise the production factory and Azure SDK against two containers that
// deliberately have identical object keys. A bucket prefix added only by the
// test factory would not catch using the worker's configuration by mistake.
func TestPKIndexCompactionClusterAndBucketIsolation(t *testing.T) {
	for _, emptyB := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty_B_%t", emptyB), func(t *testing.T) {
			var mu sync.Mutex
			objects := map[string][]byte{}
			blocks := map[string][]byte{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("restype") == "container" {
					w.WriteHeader(http.StatusOK)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				switch r.Method {
				case http.MethodGet, http.MethodHead:
					body, ok := objects[r.URL.Path]
					if !ok {
						w.Header().Set("x-ms-error-code", "BlobNotFound")
						http.Error(w, "missing object", http.StatusNotFound)
						return
					}
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					w.WriteHeader(http.StatusOK)
					if r.Method == http.MethodGet {
						_, _ = w.Write(body)
					}
				case http.MethodPut:
					body, err := io.ReadAll(r.Body)
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					switch r.URL.Query().Get("comp") {
					case "block":
						blocks[r.URL.Path+"/"+r.URL.Query().Get("blockid")] = body
					case "blocklist":
						var list struct {
							Latest []string `xml:"Latest"`
						}
						if err := xml.Unmarshal(body, &list); err != nil {
							http.Error(w, err.Error(), http.StatusBadRequest)
							return
						}
						var content []byte
						for _, id := range list.Latest {
							content = append(content, blocks[r.URL.Path+"/"+id]...)
						}
						objects[r.URL.Path] = content
					default:
						objects[r.URL.Path] = body
					}
					w.WriteHeader(http.StatusCreated)
				default:
					http.Error(w, "unexpected method", http.StatusBadRequest)
				}
			}))
			defer server.Close()
			// Test-only credentials; no real account or external network is used.
			t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "DefaultEndpointsProtocol=http;AccountName=test;AccountKey=dGVzdA==;BlobEndpoint="+server.URL+";")
			node := newPKIndexFactoryNode(t, NewChunkMgrFactory())
			configs := map[string]*indexpb.StorageConfig{}
			refs := map[string]*pkindexpb.SSTRef{}
			expected := map[string][]byte{}
			for _, cluster := range []string{"a", "b"} {
				bucket := "bucket-" + cluster
				configs[cluster] = &indexpb.StorageConfig{StorageType: "remote", CloudProvider: "azure", BucketName: bucket}
				value := codec.EncodeTombstone()
				if cluster == "a" || !emptyB {
					value = codec.EncodePKEntry(codec.PKEntry{SegmentID: int64(cluster[0])})
				}
				expected[cluster] = value
				dir := t.TempDir()
				writer, err := sst.NewWriter(dir, 1)
				require.NoError(t, err)
				require.NoError(t, writer.Add([]byte("key"), value))
				info, err := writer.Close()
				require.NoError(t, err)
				body, err := os.ReadFile(filepath.Join(dir, "1.sst"))
				require.NoError(t, err)
				mu.Lock()
				objects["/"+bucket+"/b/1.sst"] = body
				mu.Unlock()
				refs[cluster] = &pkindexpb.SSTRef{Id: 1, Size: info.Size, MinKey: info.MinKey, MaxKey: info.MaxKey, NumEntries: info.NumEntries}
			}
			props := func(cluster string) map[string]string {
				p := taskcommon.NewProperties(pkindexProps(7))
				p.AppendClusterID(cluster)
				return p
			}
			query := func(cluster string) (taskcommon.State, *pkindexpb.CompactionResult) {
				resp, err := node.QueryTask(context.Background(), &workerpb.QueryTaskRequest{Properties: props(cluster)})
				require.NoError(t, err)
				require.True(t, merr.Ok(resp.GetStatus()))
				state, err := taskcommon.NewProperties(resp.GetProperties()).GetTaskState()
				require.NoError(t, err)
				result := &pkindexpb.CompactionResult{}
				require.NoError(t, proto.Unmarshal(resp.GetPayload(), result))
				return state, result
			}
			for _, cluster := range []string{"a", "b"} {
				request := &pkindexpb.CompactionRequest{
					TaskId: 7, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{refs[cluster]}, SortedRunId: 9,
					OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20, DropTombstones: true, StorageConfig: configs[cluster],
				}
				payload, err := proto.Marshal(request)
				require.NoError(t, err)
				status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: props(cluster), Payload: payload})
				require.NoError(t, err)
				require.True(t, merr.Ok(status), "%v", status)
			}
			for _, cluster := range []string{"a", "b"} {
				require.Eventually(t, func() bool { state, _ := query(cluster); return state == taskcommon.Finished }, 5*time.Second, time.Millisecond)
				_, result := query(cluster)
				mu.Lock()
				output, exists := objects["/bucket-"+cluster+"/b/100.sst"]
				mu.Unlock()
				if cluster == "b" && emptyB {
					require.Empty(t, result.GetOutputs())
					require.False(t, exists)
					continue
				}
				require.Len(t, result.GetOutputs(), 1)
				require.True(t, exists)
				path := filepath.Join(t.TempDir(), "100.sst")
				require.NoError(t, os.WriteFile(path, output, 0o600))
				reader, err := sst.OpenReader(path, nil)
				require.NoError(t, err)
				value, found, err := reader.Get([]byte("key"))
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, expected[cluster], value)
				require.NoError(t, reader.Close())
			}
			scratch := filepath.Join(paramtable.Get().LocalStorageCfg.Path.GetValue(), "pk_index", "_compaction")
			dirs, err := os.ReadDir(scratch)
			require.NoError(t, err)
			require.Len(t, dirs, 2, "identical task/output IDs must have separate scratch directories")
			status, err := node.DropTask(context.Background(), &workerpb.DropTaskRequest{Properties: props("a")})
			require.NoError(t, err)
			require.True(t, merr.Ok(status))
			dirs, err = os.ReadDir(scratch)
			require.NoError(t, err)
			require.Len(t, dirs, 1, "Drop must preserve the other cluster's scratch directory")
			state, _ := query("a")
			require.Equal(t, taskcommon.None, state)
			state, _ = query("b")
			require.Equal(t, taskcommon.Finished, state, "Drop must not remove the other cluster's result")
		})
	}
}

func TestPKIndexCompactionRejectsMissingStorageConfig(t *testing.T) {
	node := newPKIndexFactoryNode(t, NewChunkMgrFactory())
	payload, err := proto.Marshal(validPKIndexRequest(1))
	require.NoError(t, err)
	status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: pkindexProps(1), Payload: payload})
	require.NoError(t, err)
	require.True(t, merr.Ok(status))
	require.Eventually(t, func() bool { state, _, _, _ := pkindexQuery(t, node, 1); return state == taskcommon.Failed }, time.Second, time.Millisecond)
	_, reason, result, _ := pkindexQuery(t, node, 1)
	require.Contains(t, reason, "no storage config")
	require.False(t, result.GetRetriable())
}

type pkindexStorageFactoryFunc func(context.Context, *indexpb.StorageConfig) (storage.ChunkManager, error)

func (f pkindexStorageFactoryFunc) NewChunkManager(ctx context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
	return f(ctx, cfg)
}

func TestPKIndexCompactionTaskInitializationsCancelIndependently(t *testing.T) {
	type initialization struct {
		bucket string
		ctx    context.Context
	}
	entered := make(chan initialization, 2)
	release := make(chan struct{})
	defer close(release)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	factory := pkindexStorageFactoryFunc(func(ctx context.Context, cfg *indexpb.StorageConfig) (storage.ChunkManager, error) {
		entered <- initialization{cfg.GetBucketName(), ctx}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return cm, nil
		}
	})
	node := newPKIndexFactoryNode(t, factory)
	for id, bucket := range []string{"a", "b"} {
		req := validPKIndexRequest(int64(id + 1))
		req.StorageConfig = &indexpb.StorageConfig{StorageType: "local", BucketName: bucket}
		require.True(t, merr.Ok(pkindexCreate(t, node, req)))
	}
	contexts := map[string]context.Context{}
	for range 2 {
		select {
		case init := <-entered:
			contexts[init.bucket] = init.ctx
		case <-time.After(time.Second):
			t.Fatal("tasks did not initialize independently")
		}
	}
	node.pkindexCompaction.Drop("by-dev", 1)
	require.ErrorIs(t, contexts["a"].Err(), context.Canceled)
	require.NoError(t, contexts["b"].Err(), "dropping one task must not cancel another task's initialization")
	node.closePKIndexCompaction()
	require.ErrorIs(t, contexts["b"].Err(), context.Canceled)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestPKIndexCompactionAzureExplicitCredentialsOverrideEnvConnectionString(t *testing.T) {
	var mu sync.Mutex
	// Keyed by "<host><path>" so two accounts can share identical container,
	// key name, and SST size while remaining completely isolated.
	objects := map[string][]byte{}
	blocks := map[string][]byte{}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("restype") == "container" {
			w.WriteHeader(http.StatusOK)
			return
		}
		key := r.Host + r.URL.Path
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			body, ok := objects[key]
			if !ok {
				w.Header().Set("x-ms-error-code", "BlobNotFound")
				http.Error(w, "missing object", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				_, _ = w.Write(body)
			}
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			switch r.URL.Query().Get("comp") {
			case "block":
				blocks[key+"/"+r.URL.Query().Get("blockid")] = body
			case "blocklist":
				var list struct {
					Latest []string `xml:"Latest"`
				}
				if err := xml.Unmarshal(body, &list); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				var content []byte
				for _, id := range list.Latest {
					content = append(content, blocks[key+"/"+id]...)
				}
				objects[key] = content
			default:
				objects[key] = body
			}
			w.WriteHeader(http.StatusCreated)
		default:
			http.Error(w, "unexpected method", http.StatusBadRequest)
		}
	})

	// Route the real Azure SDK requests in-process without mutating the
	// connection string produced by NewAzureObjectStorageClient.
	var origNewClient func(string, *service.ClientOptions) (*service.Client, error)
	patch := mockey.Mock(service.NewClientFromConnectionString).To(
		func(connStr string, options *service.ClientOptions) (*service.Client, error) {
			var opts service.ClientOptions
			if options != nil {
				opts = *options
			}
			opts.Transport = &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					rec := httptest.NewRecorder()
					r := req.Clone(req.Context())
					if r.Host == "" {
						r.Host = r.URL.Host
					}
					handler.ServeHTTP(rec, r)
					resp := rec.Result()
					resp.Request = req
					return resp, nil
				}),
			}
			return origNewClient(connStr, &opts)
		}).Origin(&origNewClient).Build()
	defer patch.UnPatch()

	// Test-only base64 account key; no external network is contacted.
	accountKey := base64.StdEncoding.EncodeToString([]byte("01234567890123456789012345678901"))
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING",
		"DefaultEndpointsProtocol=https;AccountName=accounta;AccountKey="+accountKey+";EndpointSuffix=core.windows.net")

	makeSST := func(segID int64) ([]byte, *pkindexpb.SSTRef, []byte) {
		val := codec.EncodePKEntry(codec.PKEntry{SegmentID: segID})
		dir := t.TempDir()
		w, err := sst.NewWriter(dir, 1)
		require.NoError(t, err)
		require.NoError(t, w.Add([]byte("key"), val))
		info, err := w.Close()
		require.NoError(t, err)
		body, err := os.ReadFile(filepath.Join(dir, "1.sst"))
		require.NoError(t, err)
		return body, &pkindexpb.SSTRef{Id: 1, Size: info.Size, MinKey: info.MinKey, MaxKey: info.MaxKey, NumEntries: info.NumEntries}, val
	}

	bodyA, refA, valA := makeSST(101)
	bodyB, refB, valB := makeSST(202)
	require.Equal(t, refA.GetSize(), refB.GetSize(), "both accounts must share identical SST size")
	objects["accounta.blob.core.windows.net/shared/b/1.sst"] = bodyA
	objects["accountb.blob.core.windows.net/shared/b/1.sst"] = bodyB

	node := newPKIndexFactoryNode(t, NewChunkMgrFactory())
	props := func(cluster string, taskID int64) map[string]string {
		p := taskcommon.NewProperties(pkindexProps(taskID))
		p.AppendClusterID(cluster)
		return p
	}
	query := func(cluster string, taskID int64) (taskcommon.State, *pkindexpb.CompactionResult) {
		resp, err := node.QueryTask(context.Background(), &workerpb.QueryTaskRequest{Properties: props(cluster, taskID)})
		require.NoError(t, err)
		require.True(t, merr.Ok(resp.GetStatus()))
		state, err := taskcommon.NewProperties(resp.GetProperties()).GetTaskState()
		require.NoError(t, err)
		result := &pkindexpb.CompactionResult{}
		require.NoError(t, proto.Unmarshal(resp.GetPayload(), result))
		return state, result
	}

	// Cluster B provides explicit Azure credentials; it must read/write accountb
	// despite AZURE_STORAGE_CONNECTION_STRING pointing to accounta.
	reqB := &pkindexpb.CompactionRequest{
		TaskId: 7, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{refB}, SortedRunId: 9,
		OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20, DropTombstones: true,
		StorageConfig: &indexpb.StorageConfig{
			StorageType:     "remote",
			CloudProvider:   "azure",
			Address:         "core.windows.net",
			BucketName:      "shared",
			AccessKeyID:     "accountb",
			SecretAccessKey: accountKey,
		},
	}
	payloadB, err := proto.Marshal(reqB)
	require.NoError(t, err)
	status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: props("cluster-b", 7), Payload: payloadB})
	require.NoError(t, err)
	require.True(t, merr.Ok(status), "%v", status)

	require.Eventually(t, func() bool { state, _ := query("cluster-b", 7); return state == taskcommon.Finished }, 5*time.Second, time.Millisecond)
	_, resultB := query("cluster-b", 7)
	require.Len(t, resultB.GetOutputs(), 1)

	mu.Lock()
	outB, existsB := objects["accountb.blob.core.windows.net/shared/b/100.sst"]
	_, existsA := objects["accounta.blob.core.windows.net/shared/b/100.sst"]
	mu.Unlock()
	require.True(t, existsB, "cluster B output must be uploaded to accountb")
	require.False(t, existsA, "cluster B must not write into accounta")

	pathB := filepath.Join(t.TempDir(), "100b.sst")
	require.NoError(t, os.WriteFile(pathB, outB, 0o600))
	readerB, err := sst.OpenReader(pathB, nil)
	require.NoError(t, err)
	gotB, foundB, err := readerB.Get([]byte("key"))
	require.NoError(t, err)
	require.True(t, foundB)
	require.Equal(t, valB, gotB)
	require.NoError(t, readerB.Close())

	// A task with empty request credentials still falls back to AZURE_STORAGE_CONNECTION_STRING (accounta).
	reqA := &pkindexpb.CompactionRequest{
		TaskId: 8, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{refA}, SortedRunId: 10,
		OutputIdBegin: 200, OutputIdEnd: 210, TargetFileSize: 1 << 20, DropTombstones: true,
		StorageConfig: &indexpb.StorageConfig{
			StorageType:   "remote",
			CloudProvider: "azure",
			BucketName:    "shared",
		},
	}
	payloadA, err := proto.Marshal(reqA)
	require.NoError(t, err)
	status, err = node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: props("cluster-a", 8), Payload: payloadA})
	require.NoError(t, err)
	require.True(t, merr.Ok(status), "%v", status)

	require.Eventually(t, func() bool { state, _ := query("cluster-a", 8); return state == taskcommon.Finished }, 5*time.Second, time.Millisecond)
	mu.Lock()
	outA, existsAOut := objects["accounta.blob.core.windows.net/shared/b/200.sst"]
	mu.Unlock()
	require.True(t, existsAOut, "env fallback task must upload to accounta")
	pathA := filepath.Join(t.TempDir(), "200a.sst")
	require.NoError(t, os.WriteFile(pathA, outA, 0o600))
	readerA, err := sst.OpenReader(pathA, nil)
	require.NoError(t, err)
	gotA, foundA, err := readerA.Get([]byte("key"))
	require.NoError(t, err)
	require.True(t, foundA)
	require.Equal(t, valA, gotA)
	require.NoError(t, readerA.Close())
}
