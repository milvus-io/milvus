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
				resolved, err := ExpandBuiltin(raw)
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

func TestExpandBuiltinUpgrade(t *testing.T) {
	// A newer preset can interpret its own options without changing old schemas.
	next := builtins{"standard": func(opts config) config {
		return withStopWords(opts, opts["mode"].(string), "lowercase")
	}}
	const raw = `{"type":"standard","mode":"whitespace","stop_words":["cat"]}`
	updated, err := next.expand(raw, false, false)
	require.NoError(t, err)
	require.JSONEq(t, `{"tokenizer":"whitespace","filter":["lowercase",{"type":"stop","stop_words":["cat"]}]}`, updated)
	require.False(t, EqualParams(raw, updated, false))
	require.True(t, EqualParams(raw, `{"tokenizer":"standard","filter":["lowercase",{"type":"stop","stop_words":["cat"]}]}`, false))
}

func TestExpandBuiltinNested(t *testing.T) {
	const raw = `{
		"by_field":"lang", "alias":{"en":"auto"},
		"analyzers":{
			"default":{"type":"chinese"},
			"auto":{"tokenizer":{"type":"language_identifier","mapping":{"English":"en"},
				"analyzers":{
					"default":{"tokenizer":{"type":"standard","uax29":true}},
					"en":{"type":"english","stop_words":["cat"]}
				}},
				"filter":[{"type":"length","max":9007199254740993}]}
		}}`
	got, err := current.expand(raw, true, false)
	require.NoError(t, err)
	require.Contains(t, got, "9007199254740993")
	require.JSONEq(t, `{
		"by_field":"lang", "alias":{"en":"auto"},
		"analyzers":{
			"default":{"tokenizer":"jieba","filter":["cnalphanumonly"]},
			"auto":{"tokenizer":{"type":"language_identifier","mapping":{"English":"en"},
				"analyzers":{
					"default":{"tokenizer":{"type":"standard","uax29":true}},
					"en":{"tokenizer":"standard","filter":["lowercase",{"type":"stemmer","language":"english"},
						{"type":"stop","stop_words":["_english_"]},{"type":"stop","stop_words":["cat"]}]}
				}},
				"filter":[{"type":"length","max":9007199254740993}]}
		}}`, got)
	again, err := current.expand(got, true, false)
	require.NoError(t, err)
	require.Equal(t, got, again)
}

func TestExpandBuiltinEscapesAndEmptyStopWords(t *testing.T) {
	got, err := ExpandBuiltin(`{"t\u0079pe":"standard","stop_words":[]}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"tokenizer":"standard","filter":["lowercase"]}`, got)
	got, err = ExpandBuiltin(`{"type":"standard","stop_words":["\ud83d\ude04","\\ud800"]}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"tokenizer":"standard","filter":["lowercase",{"type":"stop","stop_words":["😄","\\ud800"]}]}`, got)
}

func TestExpandBuiltinMultiAnalyzerPreservesInvalidEscapes(t *testing.T) {
	const raw = `{"by_field":"lang","alias":{"\ud800":"default"},"analyzers":{"default":{"type":"standard"},"bad":{"type":"english","stop_words":["\udc00"]}}}`
	got, err := current.expand(raw, true, false)
	require.NoError(t, err)
	require.Contains(t, got, `"alias":{"\ud800":"default"}`)
	require.Contains(t, got, `"stop_words":["\udc00"]`)
	require.NotContains(t, got, `"type":"standard"`)
	require.Contains(t, got, `"tokenizer":"standard"`)

	const names = `{"analyzers":{"default":{"type":"standard"},"\ud800":{"type":"chinese"},"\ufffd":{"type":"thai"}}}`
	got, err = current.expand(names, true, false)
	require.NoError(t, err)
	require.Contains(t, got, `"\ud800":`)
	require.Contains(t, got, `"\ufffd":`)
	require.Contains(t, got, `"tokenizer":"jieba"`)
	require.Contains(t, got, `"tokenizer":"thai"`)
}

func TestExpandBuiltinPreservesValidation(t *testing.T) {
	for _, raw := range []string{
		`{"type":"unknown"}`, `{"type":1}`, `{"type":"standard","char_filter":[]}`,
		`{"type":"standard","char_filter_offset_mode":"original"}`,
		`{"type":"english","stop_words":[1]}`, `{"type":"standard","stop_words":"word"}`, `{"type":"standard"} trailing`,
		`{"type":"standard","stop_words":["\ud800"]}`,
		`{"tokenizer":{"type":"language_identifier","analyzers":{"default":{"type":"standard","stop_words":["\udc00"]}}}}`,
	} {
		got, err := ExpandBuiltin(raw)
		require.NoError(t, err)
		_, err = ValidateAnalyzer(got, "")
		require.Error(t, err)
	}
}

func TestMilvusTableMultiAnalyzerDuplicateNames(t *testing.T) {
	// Both aliases decode to the same name. Reversing them changes the selected analyzer.
	require.False(t, EqualParams(
		`{"alias":{"\ud800\u0061":"en","\ud800a":"zh"}}`,
		`{"alias":{"\ud800a":"zh","\ud800\u0061":"en"}}`, true))
	const prefix = `{"alias":{"en":"\ud800"},"analyzers":{`
	a := prefix + `"default":{"type":"standard"},"default":{"type":"thai"}}}`
	b := prefix + `"default":{"type":"thai"},"default":{"type":"standard"}}}`
	require.False(t, EqualParams(a, b, true))
}
