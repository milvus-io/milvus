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
					value = codec.EncodePKEntry(codec.PKEntry{PartitionID: int64(cluster[0])})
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
