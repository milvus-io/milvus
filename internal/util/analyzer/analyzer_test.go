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

package analyzer

import (
	"testing"

	"github.com/stretchr/testify/require"

	builtin "github.com/milvus-io/milvus/pkg/v3/util/analyzer"
)

func TestExpandBuiltinNativeParity(t *testing.T) {
	for _, tc := range []struct{ name, text string }{
		{"standard", "A dog's Milvus 32.3"},
		{"english", "The dogs are running to Milvus"},
		{"chinese", "系统安全，Milvus 123 密码"},
		{"arabic", "كِتَابٌ عـــربي ١٢٣ Milvus"},
		{"thai", "การทดสอบ ๑๒๓ Milvus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, extra := range []string{``, `,"stop_words":["milvus","系统","_english_"]`} {
				raw := `{"type":"` + tc.name + `"` + extra + `}`
				resolved, err := builtin.ExpandBuiltin(raw)
				require.NoError(t, err)
				require.NotEqual(t, raw, resolved)
				require.Contains(t, resolved, `"tokenizer"`)
				require.Contains(t, resolved, `"filter"`)
				input := [][]byte{[]byte(tc.text)}
				legacy, err := Run(t.Context(), raw, input, true, true)
				require.NoError(t, err)
				current, err := Run(t.Context(), resolved, input, true, true)
				require.NoError(t, err)
				require.Equal(t, legacy, current)
			}
		})
	}
}

func TestExpandBuiltinPreservesValidation(t *testing.T) {
	for _, raw := range []string{
		`{"type":"unknown"}`, `{"type":1}`, `{"type":"standard","char_filter":[]}`,
		`{"type":"standard","char_filter_offset_mode":"original"}`,
		`{"type":"english","stop_words":[1]}`, `{"type":"standard","stop_words":"word"}`, `{"type":"standard"} trailing`,
		`{"type":"standard","stop_words":["\ud800"]}`,
		`{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"type":"standard","stop_words":["\udc00"]}}}}`,
	} {
		got, err := builtin.ExpandBuiltin(raw)
		require.NoError(t, err)
		_, err = ValidateAnalyzer(got, "")
		require.Error(t, err)
	}
}
