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

package version

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/common"
)

func TestPrint(t *testing.T) {
	for _, tc := range []struct {
		build string
		want  string
	}{
		{"3.0.8", "3.0.8"},
		{"master-20261227-406e812c", "master-20261227-406e812c"},
		{"unknown", common.Version.String()},
		{"", common.Version.String()},
	} {
		for _, arg := range []string{"version", "--version"} {
			var out, stderr bytes.Buffer
			handled, err := Print([]string{"milvus", arg}, &out, &stderr, tc.build)
			require.NoError(t, err)
			require.True(t, handled)
			require.Empty(t, stderr.String())
			require.Equal(t, tc.want+"\n", out.String(), "build=%q arg=%q", tc.build, arg)
		}
	}
}

func TestPrintIgnoresOtherCommands(t *testing.T) {
	for _, args := range [][]string{
		nil,
		{"milvus"},
		{"milvus", "run"},
		{"milvus", "versioned"},
		{"milvus", "dry-run", "--version"},
		{"milvus", "version", "extra"},
	} {
		var out, stderr bytes.Buffer
		handled, err := Print(args, &out, &stderr, "3.0.8")
		require.NoError(t, err)
		require.False(t, handled, "%v", args)
		require.Empty(t, out.String())
		require.Empty(t, stderr.String())
	}
}

func TestPrintWriteError(t *testing.T) {
	r, w := io.Pipe()
	require.NoError(t, r.Close())
	defer w.Close()
	var stderr bytes.Buffer
	handled, err := Print([]string{"milvus", "version"}, w, &stderr, "3.0.8")
	require.True(t, handled)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.Equal(t, io.ErrClosedPipe.Error()+"\n", stderr.String())
}
