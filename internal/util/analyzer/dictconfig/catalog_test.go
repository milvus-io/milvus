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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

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
      sudachi:
        "20271130":
          filename: core.whl
          size: 42
          sha256: "%[1]s"
      kiwi:
        "0.27.1":
          filename: model.tgz
          size: 100
          sha256: "%[1]s"
          url: https://example.test/model.tgz
      lindera:
        ipadic-neologd:
          "0.0.8-20270101":
            filename: mecab-ipadic-0.0.8.tar.gz
            size: 200
            sha256: "%[1]s"
            url:
              - https://one.test/data
              - http://two.test/data
`, digest)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "milvus.yaml"), []byte(yaml), 0o600))
	table, err := paramtable.LoadRequiredYAML("milvus.yaml")
	require.NoError(t, err)
	t.Cleanup(table.Manager().Close)
	cfg := paramtable.NewComponentParamForConfigGeneration(table)
	group := &cfg.FunctionCfg.DictionaryVersions
	require.True(t, table.Manager().IsSensitive(group.KeyPrefix+"kiwi.0.27.1.url"))
	versions, err := Parse(group.GetValue())
	require.NoError(t, err)
	require.Len(t, versions, 3)
	require.Empty(t, versions["sudachi:20271130"].URLs)
	require.Equal(t, []string{"https://example.test/model.tgz"}, versions["kiwi:0.27.1"].URLs)
	require.Equal(t, Archive{
		Metadata: Metadata{Kind: "lindera:ipadic-neologd", Size: 200, SHA256: digest},
		Filename: "mecab-ipadic-0.0.8.tar.gz",
		URLs:     []string{"https://one.test/data", "http://two.test/data"},
	}, versions["lindera:ipadic-neologd:0.0.8-20270101"])
}

func TestDictionaryVersionValidation(t *testing.T) {
	digest := strings.Repeat("ab", 32)
	for _, tc := range []struct{ key, value string }{
		{"filename", "../model.tgz"},
		{"filename", ".hidden.tgz"},
		{"filename", "model.whl"},
		{"filename", "kiwi_model_v0.26.0_base.tgz"},
		{"filename", "KIWI_model_v0.26.0_base.tgz"},
		{"size", "0"},
		{"size", "-1"},
		{"size", "9223372036854775807"},
		{"size", "1m"},
		{"sha256", strings.ToUpper(digest)},
		{"sha256", "short"},
		{"sha256", strings.Repeat("g", 64)},
		{"url", "ftp://untrusted.invalid/?token=secret"},
		{"url", "https://user:secret@private.invalid/"},
		{"url", "https:///empty-host"},
		{"url", "https://one.test, file:///secret"},
		{"extra", "secret"},
	} {
		fields := map[string]string{"kiwi.0.28.0.filename": "model.tgz", "kiwi.0.28.0.size": "42", "kiwi.0.28.0.sha256": digest}
		fields["kiwi.0.28.0."+tc.key] = tc.value
		_, err := Parse(fields)
		require.ErrorIs(t, err, merr.ErrParameterInvalid, tc.key)
		require.NotContains(t, err.Error(), "secret")
	}
	for _, prefix := range []string{
		"kiwi.0.26.0", "sudachi.20261015", "lindera.ipadic.2.7.0-20070801",
		"kiwi.", "kiwi.1..7", "unknown.1", "lindera.unknown.2", "kiwi.1/2",
	} {
		_, err := Parse(map[string]string{prefix + ".filename": "new.tgz", prefix + ".size": "42", prefix + ".sha256": digest})
		require.ErrorIs(t, err, merr.ErrParameterInvalid, prefix)
	}
	_, err := Parse(map[string]string{
		"kiwi.1.filename": "model.tgz", "kiwi.1.size": "1", "kiwi.1.sha256": digest,
		"kiwi.2.filename": "model.tgz", "kiwi.2.size": "1", "kiwi.2.sha256": digest,
	})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}
