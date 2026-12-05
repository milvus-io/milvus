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
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/stretchr/testify/require"
)

func TestAzureReaderCancellation(t *testing.T) {
	for _, operation := range []string{"Read", "ReadAt", "Seek"} {
		t.Run(operation, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if operation != "Seek" {
					w.Header().Set("Content-Length", "8")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("x"))
					w.(http.Flusher).Flush()
				}
				close(entered)
				select {
				case <-r.Context().Done():
				case <-release:
				}
			}))
			defer server.Close()
			client, err := service.NewClientWithNoCredential(server.URL, nil)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store := &AzureObjectStorage{Client: client}
			reader, err := store.GetObject(ctx, "bucket", "key", 0, 0)
			require.NoError(t, err)
			defer reader.Close()
			result := make(chan error, 1)
			go func() {
				var err error
				switch operation {
				case "Read":
					_, err = io.ReadAll(reader)
				case "ReadAt":
					_, err = reader.ReadAt(make([]byte, 8), 0)
				case "Seek":
					_, err = reader.Seek(0, io.SeekEnd)
				}
				result <- err
			}()
			<-entered
			cancel()
			select {
			case err := <-result:
				close(release)
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				close(release)
				<-result
				t.Fatal("reader ignored caller cancellation")
			}
		})
	}
}
