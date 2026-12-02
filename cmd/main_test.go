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

package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/cmd/milvus"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

func TestMain(m *testing.M) {
	if os.Getenv("MILVUS_TEST_EXPLAIN_CHILD") == "1" && len(os.Args) > 1 && os.Args[1] == milvus.ExplainCmd {
		// Exercise the real entry point after package initialization with
		// "explain" in argv. Emit a warning even if startup was quiet.
		mlog.Warn(context.TODO(), "test startup warning")
		main()
		return
	}
	os.Exit(m.Run())
}

func TestExplainProcessOutput(t *testing.T) {
	executable, err := os.Executable()
	require.NoError(t, err)

	// Watch for a settings lookup without relying on a timing threshold.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	connected := make(chan bool, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			conn.Close()
		}
		connected <- err == nil
	}()
	t.Cleanup(func() {
		listener.Close()
		require.False(t, <-connected, "explain contacted etcd")
	})

	for _, tc := range []struct {
		name, format, response, want string
	}{
		{"json", "json", `{"code":0,"data":{"version":1}}`, `{"version":1}`},
		{"text", "text", `{"code":0,"data":"plan: vector_search\n"}`, "plan: vector_search\n"},
		{"error", "json", `{"code":1100,"message":"invalid filter"}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, tc.response)
			}))
			defer server.Close()

			cmd := exec.Command(executable, milvus.ExplainCmd, "-address", server.URL, "-format", tc.format) // #nosec G204 -- Re-execute this test binary against a local server.
			dir := t.TempDir()
			dataDir := filepath.Join(dir, "data")
			// A regular file prevents even a privileged test process from
			// opening server or plugin YAML beneath this path.
			configDir := filepath.Join(dir, "unusable")
			require.NoError(t, os.WriteFile(configDir, nil, 0o600))
			cmd.Env = append(os.Environ(), "MILVUS_TEST_EXPLAIN_CHILD=1",
				"MILVUSCONF="+configDir, "LOCALSTORAGE_PATH="+dataDir, "LOCAL_STORAGE_SIZE=",
				"ETCD_ENDPOINTS="+listener.Addr().String(), "ETCD_USE_EMBED=false", "ETCD_DIALTIMEOUT=500")
			cmd.Stdin = strings.NewReader(`{"collectionName":"book","data":[[0.1,0.2]],"limit":3}`)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			require.NoDirExists(t, dataDir)
			require.Contains(t, stderr.String(), "test startup warning")
			require.NotContains(t, stderr.String(), "init baseTable with file failed")
			if tc.name == "error" {
				require.Error(t, err)
				require.Empty(t, out)
				require.Contains(t, stderr.String(), "code 1100")
				return
			}
			require.NoError(t, err, stderr.String())
			if tc.format == "json" {
				require.JSONEq(t, tc.want, string(out))
			} else {
				require.Equal(t, tc.want, string(out))
			}
		})
	}
}
