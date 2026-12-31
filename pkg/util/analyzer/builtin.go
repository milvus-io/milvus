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
	"encoding/json"
	"slices"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type (
	config   = map[string]any
	builtins map[string]func(config) config
)

// New requests use this list. Each builder owns the options for its type.
var current = builtins{
	"standard": standardV1,
	"chinese":  chineseV1,
	"english":  englishV1,
	"arabic":   arabicV1,
	"thai":     thaiV1,
}

// Stored type names refer to the original Rust templates. Never change these
// builders when updating a preset. Register its new version in current only.
var legacy = builtins{
	"standard": standardV1,
	"chinese":  chineseV1,
	"english":  englishV1,
	"arabic":   arabicV1,
	"thai":     thaiV1,
}

func standardV1(opts config) config {
	return withStopWords(opts, "standard", "lowercase")
}

func chineseV1(opts config) config {
	return withStopWords(opts, "jieba", "cnalphanumonly")
}

func englishV1(opts config) config {
	return withStopWords(opts, "standard", "lowercase",
		config{"type": "stemmer", "language": "english"},
		config{"type": "stop", "stop_words": []string{"_english_"}})
}

func arabicV1(opts config) config {
	return withStopWords(opts, "standard", "lowercase", "decimaldigit", "arabic_normalization",
		config{"type": "stemmer", "language": "arabic"},
		config{"type": "stop", "stop_words": []string{"_arabic_"}})
}

func thaiV1(opts config) config {
	return withStopWords(opts, "thai", "lowercase", "decimaldigit",
		config{"type": "stop", "stop_words": []string{"_thai_"}})
}

func withStopWords(opts config, tokenizer string, filters ...any) config {
	// Keep invalid options intact for native validation.
	if _, ok := opts["char_filter"]; ok {
		return nil
	}
	if _, ok := opts["char_filter_offset_mode"]; ok {
		return nil
	}
	if raw, present := opts["stop_words"]; present {
		words, ok := raw.([]any)
		if !ok {
			return nil
		}
		if len(words) > 0 {
			filters = append(filters, config{"type": "stop", "stop_words": words})
		}
	}
	return config{"tokenizer": tokenizer, "filter": filters}
}

// ExpandFields pins the presets in newly submitted fields, including dormant ones.
func ExpandFields(fields ...*schemapb.FieldSchema) error {
	return current.expandFields(fields, false)
}

// ExpandForComparison normalizes field copies using the original preset definitions.
func ExpandForComparison(fields ...*schemapb.FieldSchema) error {
	return legacy.expandFields(fields, true)
}

func (b builtins) expandFields(fields []*schemapb.FieldSchema, canonical bool) error {
	for _, field := range fields {
		if err := b.expandParams(field.GetTypeParams(), canonical); err != nil {
			return err
		}
	}
	return nil
}

// ExpandParams rewrites only analyzer entries in field parameters or ALTER properties.
func ExpandParams(params []*commonpb.KeyValuePair) error {
	return current.expandParams(params, false)
}

func (b builtins) expandParams(params []*commonpb.KeyValuePair, canonical bool) error {
	for _, kv := range params {
		if kv.GetKey() != common.AnalyzerParamKey && kv.GetKey() != common.MultiAnalyzerParamKey {
			continue
		}
		value, err := b.expand(kv.Value, kv.Key == common.MultiAnalyzerParamKey, canonical)
		if err != nil {
			return err
		}
		kv.Value = value
	}
	return nil
}

// ExpandBuiltin resolves an inline analyzer with the same presets as schema DDL.
func ExpandBuiltin(params string) (string, error) {
	return current.expand(params, false, false)
}

// EqualParams compares stored and submitted definitions without modifying either one.
func EqualParams(a, b string, multi bool) bool {
	if a == b {
		return true
	}
	left, err := legacy.expand(a, multi, true)
	if err != nil {
		return false
	}
	right, err := legacy.expand(b, multi, true)
	return err == nil && left == right
}

// MatchLegacy keeps an unchanged legacy preset on an ALTER retry, leaving
// edits to other dormant definitions byte-for-byte as submitted.
func MatchLegacy(params, stored []*commonpb.KeyValuePair) error {
	for _, kv := range params {
		multi := kv.GetKey() == common.MultiAnalyzerParamKey
		if !multi && kv.GetKey() != common.AnalyzerParamKey {
			continue
		}
		before, ok := common.GetStringValue(stored, kv.Key)
		if !ok || kv.Value == before {
			continue
		}
		expanded, err := legacy.expand(before, multi, false)
		if err != nil {
			return err
		}
		if expanded != before && EqualParams(kv.Value, expanded, multi) {
			kv.Value = before
		}
	}
	return nil
}

func (b builtins) expand(params string, multi, canonical bool) (string, error) {
	if !canonical && !strings.Contains(params, `"type"`) && !strings.Contains(params, `\u`) {
		return params, nil
	}
	// Invalid and dormant definitions must reach the original validator unchanged.
	if !json.Valid([]byte(params)) {
		return params, nil
	}
	if common.HasLoneSurrogate(params) {
		if multi {
			return b.expandMultiAnalyzerRaw(params, "", canonical)
		}
		return params, nil
	}
	var cfg config
	decoder := json.NewDecoder(strings.NewReader(params))
	decoder.UseNumber()
	if decoder.Decode(&cfg) != nil || cfg == nil {
		return params, nil
	}
	var changed bool
	if multi {
		changed = b.expandNamed(cfg)
	} else {
		cfg, changed = b.expandOne(cfg)
	}
	if !changed && !canonical {
		return params, nil
	}
	resolved, err := json.Marshal(cfg)
	if err != nil {
		return "", merr.WrapErrServiceInternalMsg("cannot serialize analyzer parameters")
	}
	return string(resolved), nil
}

func (b builtins) expandOne(cfg config) (config, bool) {
	kind, hasType := cfg["type"]
	if !hasType {
		tokenizer, _ := cfg["tokenizer"].(config)
		return cfg, tokenizer["type"] == "language_identifier" && b.expandNamed(tokenizer)
	}
	name, _ := kind.(string)
	if build := b[name]; build != nil {
		if expanded := build(cfg); expanded != nil {
			return expanded, true
		}
	}
	return cfg, false
}

func (b builtins) expandNamed(cfg config) bool {
	children, _ := cfg["analyzers"].(config)
	changed := false
	for name, child := range children {
		params, _ := child.(config)
		if expanded, ok := b.expandOne(params); ok {
			children[name] = expanded
			changed = true
		}
	}
	return changed
}

// Only for unpaired escapes. A string-keyed map would merge distinct names
// into U+FFFD, so retain raw keys and validate each named analyzer separately.
func (b builtins) expandMultiAnalyzerRaw(params, group string, canonical bool) (string, error) {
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
			raw, err = b.expand(raw, false, canonical)
		case group == "" && (name == "analyzers" || name == "alias"):
			raw, err = b.expandMultiAnalyzerRaw(raw, name, canonical)
		}
		// An invalid sibling must not make valid names or aliases spelling-sensitive.
		if canonical {
			if !common.HasLoneSurrogate(key.Raw) {
				encoded, _ := json.Marshal(name)
				key.Raw = string(encoded)
			}
			if value.Type == gjson.String && !common.HasLoneSurrogate(value.Raw) {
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
