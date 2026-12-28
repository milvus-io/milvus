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
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/cmd/internal/version"
	"github.com/milvus-io/milvus/cmd/milvus"
)

// Re-exec the test binary with the same import graph as the server. A
// dispatcher-only test would miss configuration and logging before main.
func TestVersionBeforeServerInit(t *testing.T) {
	if os.Getenv("MILVUS_TEST_VERSION_CHILD") == "1" {
		t.Fatal("version command reached the test runner")
	}
	for _, arg := range []string{"version", "--version"} {
		t.Run(arg, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], arg) //nolint:gosec // re-executes the current test binary
			cmd.Dir = t.TempDir()
			cmd.Env = append(os.Environ(), "MILVUS_TEST_VERSION_CHILD=1")
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			require.Equal(t, version.Effective(milvus.MilvusVersion)+"\n", string(output))
		})
	}
}
