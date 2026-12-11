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
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

// Use real Azure HTTP requests and objstore error classification, with a
// narrow ChunkManager adapter so the test needs no storage credentials.
type azureTransferChunkManager struct {
	storage.ChunkManager
	client *storage.AzureObjectStorage
}

func (c azureTransferChunkManager) Reader(ctx context.Context, key string) (storage.FileReader, error) {
	return c.client.GetObject(ctx, "bucket", key, 0, 0)
}

func (c azureTransferChunkManager) Write(ctx context.Context, key string, value []byte) error {
	return c.client.PutObject(ctx, "bucket", key, bytes.NewReader(value), int64(len(value)))
}

func TestExecutorStalledTransferTimesOut(t *testing.T) {
	for _, operation := range []string{"download", "upload"} {
		t.Run(operation, func(t *testing.T) {
			inputStore := dirStore{root: t.TempDir()}
			in := uploadInput(t, inputStore, "b", 1, "a", "value")
			body, err := os.ReadFile(filepath.Join(inputStore.root, "b", "1.sst"))
			require.NoError(t, err)
			var stall atomic.Bool
			stall.Store(true)
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					if operation == "download" && stall.Load() {
						_, _ = w.Write(body[:1])
						w.(http.Flusher).Flush()
					} else {
						_, _ = w.Write(body)
						return
					}
				} else {
					_, _ = io.Copy(io.Discard, r.Body)
					if operation != "upload" || !stall.Load() {
						w.WriteHeader(http.StatusCreated)
						return
					}
				}
				once.Do(func() { close(entered) })
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			defer server.Close()
			defer close(release)
			client, err := service.NewClientWithNoCredential(server.URL, nil)
			require.NoError(t, err)
			store := objstore.New(azureTransferChunkManager{client: &storage.AzureObjectStorage{Client: client}})
			e, err := New(context.Background(), Config{LocalRoot: t.TempDir(), Parallelism: 1, TaskSlot: 4, TerminalTaskTTL: time.Hour}, fixedStore(store))
			require.NoError(t, err)
			defer e.Close()
			shortenTransferTimeout(e, 250*time.Millisecond)
			req := &pkindexpb.CompactionRequest{TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{in}, SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20}
			require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{CPU: 1, Memory: 1024}))
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("transfer did not reach the stalled HTTP response")
			}
			result := waitState(t, e, 1, taskcommon.Failed)
			require.True(t, result.GetRetriable())
			require.Empty(t, result.GetOutputs())
			_, reason, _, _ := e.Query("test", 1)
			require.Contains(t, reason, context.DeadlineExceeded.Error())
			e.mu.Lock()
			tk := e.tasks[taskKey{"test", 1}]
			e.mu.Unlock()
			<-tk.done
			_, _, cause := tk.getState()
			require.ErrorIs(t, cause, context.DeadlineExceeded)
			require.True(t, errors.Is(cause, pkindex.ErrUnavailable))
			require.Empty(t, e.sem)
			require.Zero(t, e.Slots())
			require.Equal(t, taskcommon.Resource{}, e.Resource())
			require.NoDirExists(t, filepath.Join(tk.dir, "in"))
			// The coordinator drops a retriable attempt before redispatching.
			e.Drop("test", 1)
			require.Zero(t, e.diskReserved)
			require.NoDirExists(t, tk.dir)
			stall.Store(false)
			req = proto.Clone(req).(*pkindexpb.CompactionRequest)
			req.OutputIdBegin, req.OutputIdEnd = 200, 210
			require.NoError(t, e.Create(context.Background(), "test", req, 0, taskcommon.Resource{}))
			result = waitState(t, e, 1, taskcommon.Finished)
			require.Len(t, result.GetOutputs(), 1)
			require.EqualValues(t, 200, result.GetOutputs()[0].GetId())
		})
	}
}

func TestExecutorTransferTimeoutClassifiesContextError(t *testing.T) {
	// A store can return a raw context error before object-store IO starts.
	// The transfer wrapper must still classify it as retriable.
	e, err := New(context.Background(), Config{LocalRoot: t.TempDir(), Parallelism: 1}, fixedStore(blockingStore{release: make(chan struct{})}))
	require.NoError(t, err)
	defer e.Close()
	shortenTransferTimeout(e, 20*time.Millisecond)
	require.NoError(t, e.Create(context.Background(), "test", &pkindexpb.CompactionRequest{
		TaskId: 1, SstBasePath: "b", Inputs: []*pkindexpb.SSTRef{{Id: 1, Size: 1}}, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
	}, 0, taskcommon.Resource{}))
	require.True(t, waitState(t, e, 1, taskcommon.Failed).GetRetriable())
}
