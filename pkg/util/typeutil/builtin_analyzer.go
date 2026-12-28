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

package typeutil

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// V1 mirrors the frozen native templates used by legacy schemas.
var builtinAnalyzersV1 = map[string]struct {
	tokenizer string
	filters   []any
}{
	"standard": {"standard", []any{"lowercase"}},
	"chinese":  {"jieba", []any{"cnalphanumonly"}},
	"english": {"standard", []any{
		"lowercase",
		map[string]any{"type": "stemmer", "language": "english"},
		map[string]any{"type": "stop", "stop_words": []string{"_english_"}},
	}},
	"arabic": {"standard", []any{
		"lowercase", "decimaldigit", "arabic_normalization",
		map[string]any{"type": "stemmer", "language": "arabic"},
		map[string]any{"type": "stop", "stop_words": []string{"_arabic_"}},
	}},
	"thai": {"thai", []any{
		"lowercase", "decimaldigit",
		map[string]any{"type": "stop", "stop_words": []string{"_thai_"}},
	}},
}

// ExpandBuiltinAnalyzer selects the current presets for new user input.
func ExpandBuiltinAnalyzer(params string, multi bool) (string, error) {
	return ExpandLegacyAnalyzer(params, multi)
}

// ExpandLegacyAnalyzer interprets stored type names using the original definitions.
func ExpandLegacyAnalyzer(params string, multi bool) (string, error) {
	if !strings.Contains(params, `"type"`) && !strings.Contains(params, `\u`) {
		return params, nil
	}
	return expandBuiltinAnalyzerV1(params, multi, false)
}

// EqualMultiAnalyzerParams compares named definitions without decoding invalid keys into U+FFFD.
func EqualMultiAnalyzerParams(a, b string) bool {
	if a == b {
		return true
	}
	left, err := expandBuiltinAnalyzerV1(a, true, true)
	if err != nil {
		return false
	}
	right, err := expandBuiltinAnalyzerV1(b, true, true)
	return err == nil && left == right
}

// Comparisons also canonicalize explicit definitions. Admission preserves their original bytes.
func expandBuiltinAnalyzerV1(params string, multi, canonical bool) (string, error) {
	// Preserve malformed input for native validation. Dormant definitions are validated on activation.
	if !json.Valid([]byte(params)) {
		return params, nil
	}
	if HasLoneSurrogate(params) {
		if multi {
			return expandMultiAnalyzerRaw(params, "", canonical)
		}
		return params, nil
	}
	var config map[string]any
	decoder := json.NewDecoder(strings.NewReader(params))
	decoder.UseNumber()
	if decoder.Decode(&config) != nil {
		return params, nil
	}
	expand := expandAnalyzer
	if multi {
		expand = expandNamedAnalyzers
	}
	if !expand(config) && !canonical {
		return params, nil
	}
	resolved, err := json.Marshal(config)
	if err != nil {
		return "", merr.WrapErrServiceInternalMsg("cannot serialize analyzer parameters")
	}
	return string(resolved), nil
}

// Only for unpaired escapes. A string-keyed map would merge distinct names
// into U+FFFD, so retain raw keys and validate each named analyzer separately.
func expandMultiAnalyzerRaw(params, group string, canonical bool) (string, error) {
	obj := gjson.Parse(params)
	if !obj.IsObject() {
		return params, nil
	}
	type member struct{ key, raw string }
	var fields []member
	var err error
	changed := false
	obj.ForEach(func(key, value gjson.Result) bool {
		// BM25 uses encoding/json for name lookup, including malformed surrogate pairs.
		var name string
		if json.Unmarshal([]byte(key.Raw), &name) != nil {
			err = merr.WrapErrParameterInvalidMsg("invalid multi analyzer key")
			return false
		}
		raw := value.Raw
		switch {
		case group == "analyzers":
			raw, err = expandBuiltinAnalyzerV1(raw, false, canonical)
		case group == "" && (name == "analyzers" || name == "alias"):
			raw, err = expandMultiAnalyzerRaw(raw, name, canonical)
		}
		// An invalid sibling must not make valid names or aliases spelling-sensitive.
		if canonical {
			if !HasLoneSurrogate(key.Raw) {
				encoded, _ := json.Marshal(name)
				key.Raw = string(encoded)
			}
			if value.Type == gjson.String && !HasLoneSurrogate(value.Raw) {
				encoded, _ := json.Marshal(value.Str)
				raw = string(encoded)
			}
		}
		changed = changed || raw != value.Raw
		fields = append(fields, member{name, key.Raw + ":" + raw})
		return err == nil
	})
	if err != nil {
		return "", err
	}
	if canonical {
		// The last duplicate key wins, so equal keys must keep their order.
		slices.SortStableFunc(fields, func(a, b member) int { return strings.Compare(a.key, b.key) })
	} else if !changed {
		return params, nil
	}
	var result strings.Builder
	result.WriteByte('{')
	for i, field := range fields {
		if i > 0 {
			result.WriteByte(',')
		}
		result.WriteString(field.raw)
	}
	result.WriteByte('}')
	return result.String(), nil
}

func expandNamedAnalyzers(config map[string]any) bool {
	children, _ := config["analyzers"].(map[string]any)
	changed := false
	for _, child := range children {
		params, _ := child.(map[string]any)
		if expandAnalyzer(params) {
			changed = true
		}
	}
	return changed
}

func expandAnalyzer(config map[string]any) bool {
	kind, hasType := config["type"]
	if !hasType {
		tokenizer, _ := config["tokenizer"].(map[string]any)
		return tokenizer["type"] == "language_identifier" && expandNamedAnalyzers(tokenizer)
	}
	name, _ := kind.(string)
	preset, known := builtinAnalyzersV1[name]
	// Leave conflicting options intact for the native validator to reject.
	_, charFilter := config["char_filter"]
	_, offsetMode := config["char_filter_offset_mode"]
	if !known || charFilter || offsetMode {
		return false
	}

	filters := preset.filters
	words, ok := config["stop_words"].([]any)
	if _, present := config["stop_words"]; present && !ok {
		return false
	}
	if len(words) > 0 {
		filters = append(slices.Clone(filters), map[string]any{"type": "stop", "stop_words": words})
	}
	clear(config)
	config["tokenizer"] = preset.tokenizer
	config["filter"] = filters
	return true
}
