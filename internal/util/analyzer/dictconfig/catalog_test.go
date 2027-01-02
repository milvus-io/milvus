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

package dictconfig

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestDictionaryVersionsYAML(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MILVUSCONF", dir)
	digest := strings.Repeat("ab", 32)
	yaml := fmt.Sprintf(`function:
  analyzer:
    dictionary_versions:
      - kind: kiwi
        version: "0.2.10"
        filename: first.tgz
        size: 100
        sha256: "%[1]s"
      - kind: kiwi
        version: "0.21.0"
        filename: second.tgz
        size: 101
        sha256: "%[1]s"
        urls: ["https://example.test/second.tgz"]
      - kind: "lindera:ipadic-neologd"
        version: "0.0.8-20270101"
        filename: mecab-ipadic-0.0.8.tar.gz
        size: 200
        sha256: "%[1]s"
        urls:
          - https://one.test/data
          - http://two.test/data
`, digest)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte(yaml), 0o600))
	table, err := paramtable.LoadRequiredYAML("milvus.yaml")
	require.NoError(t, err)
	t.Cleanup(table.Manager().Close)
	cfg := paramtable.NewComponentParamForConfigGeneration(table)
	item := &cfg.FunctionCfg.DictionaryVersions
	versions, err := Parse(item.GetValue())
	require.NoError(t, err)
	require.Len(t, versions, 3)
	require.Equal(t, "first.tgz", versions["kiwi:0.2.10"].Filename)
	require.Empty(t, versions["kiwi:0.2.10"].URLs)
	require.Equal(t, "second.tgz", versions["kiwi:0.21.0"].Filename)
	require.Equal(t, []string{"https://example.test/second.tgz"}, versions["kiwi:0.21.0"].URLs)
	require.Equal(t, Archive{
		Metadata: Metadata{Kind: "lindera:ipadic-neologd", Size: 200, SHA256: digest},
		Filename: "mecab-ipadic-0.0.8.tar.gz",
		URLs:     []string{"https://one.test/data", "http://two.test/data"},
	}, versions["lindera:ipadic-neologd:0.0.8-20270101"])
	require.Equal(t, config.RedactedValue, cfg.GetAll()[item.Key])
	require.NoError(t, table.Save(item.Key, "[]"))
	empty, err := Parse(item.GetValue())
	require.NoError(t, err)
	require.Empty(t, empty)
	require.NoError(t, table.Reset(item.Key))
	restored, err := Parse(item.GetValue())
	require.NoError(t, err)
	require.Equal(t, versions, restored)
}

func TestDictionaryVersionValidation(t *testing.T) {
	digest := strings.Repeat("ab", 32)
	for _, tc := range []struct {
		key   string
		value any
	}{
		{"filename", "../model.tgz"},
		{"filename", ".hidden.tgz"},
		{"filename", "model.whl"},
		{"filename", "kiwi_model_v0.26.0_base.tgz"},
		{"filename", "KIWI_model_v0.26.0_base.tgz"},
		{"size", 0},
		{"size", -1},
		{"size", int64(9223372036854775807)},
		{"size", "1m"},
		{"sha256", strings.ToUpper(digest)},
		{"sha256", "short"},
		{"sha256", strings.Repeat("g", 64)},
		{"urls", []string{"ftp://untrusted.invalid/?token=secret"}},
		{"urls", []string{"https://user:secret@private.invalid/"}},
		{"urls", []string{"https:///empty-host"}},
		{"urls", []string{"https://one.test", "file:///secret"}},
		{"extra", "secret"},
		{"version", ""},
		{"version", "1..7"},
		{"version", "1/2"},
		{"version", "0.26.0"},
		{"kind", "unknown"},
		{"kind", "lindera:unknown"},
	} {
		fields := map[string]any{"kind": "kiwi", "version": "0.28.0", "filename": "model.tgz", "size": 42, "sha256": digest}
		fields[tc.key] = tc.value
		data, err := json.Marshal([]map[string]any{fields})
		require.NoError(t, err)
		_, err = Parse(string(data))
		require.ErrorIs(t, err, merr.ErrParameterInvalid, tc.key)
		require.NotContains(t, err.Error(), "secret")
	}
	for _, tc := range []struct{ version, filename string }{{"1", "other.tgz"}, {"2", "model.tgz"}} {
		_, err := Parse(fmt.Sprintf(`[
			{"kind":"kiwi","version":"1","filename":"model.tgz","size":1,"sha256":"%[1]s"},
			{"kind":"kiwi","version":"%[2]s","filename":"%[3]s","size":1,"sha256":"%[1]s"}
		]`, digest, tc.version, tc.filename))
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
}
