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

package entity

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
)

// HighlightType is the type of a search highlighter.
type HighlightType commonpb.HighlightType

// Highlighter type constants.
const (
	HighlightTypeLexical  HighlightType = HighlightType(commonpb.HighlightType_Lexical)
	HighlightTypeSemantic HighlightType = HighlightType(commonpb.HighlightType_Semantic)
)

func (t HighlightType) String() string {
	switch t {
	case HighlightTypeLexical:
		return "Lexical"
	case HighlightTypeSemantic:
		return "Semantic"
	default:
		return "Unknown"
	}
}

// HighlightData holds the highlighted fragments and their scores for one hit.
type HighlightData struct {
	Fragments []string
	Scores    []float32
}

// HighlightResult holds the highlighter output for one field. Datas has one
// entry per hit (row) of the enclosing result set.
type HighlightResult struct {
	FieldName string
	Datas     []*HighlightData
}

// Highlighter is the wire-building surface of a search highlighter. Use
// NewLexicalHighlighter or NewSemanticHighlighter to construct one.
type Highlighter interface {
	ProtoMessage() (*commonpb.Highlighter, error)
}

// LexicalHighlighter configures lexical (keyword) highlighting, mirroring
// pymilvus's LexicalHighlighter and the Java LexicalHighlighter builder.
type LexicalHighlighter struct {
	params map[string]any
}

// NewLexicalHighlighter returns a lexical highlighter.
func NewLexicalHighlighter() *LexicalHighlighter {
	return &LexicalHighlighter{}
}

// WithPreTags sets the tags inserted before each highlighted fragment.
func (h *LexicalHighlighter) WithPreTags(tags ...string) *LexicalHighlighter {
	return h.WithParam("pre_tags", tags)
}

// WithPostTags sets the tags inserted after each highlighted fragment.
func (h *LexicalHighlighter) WithPostTags(tags ...string) *LexicalHighlighter {
	return h.WithParam("post_tags", tags)
}

// WithFragmentOffset sets the character offset at which fragmenting starts.
func (h *LexicalHighlighter) WithFragmentOffset(offset int) *LexicalHighlighter {
	return h.WithParam("fragment_offset", offset)
}

// WithFragmentSize sets the size of each highlighted fragment.
func (h *LexicalHighlighter) WithFragmentSize(size int) *LexicalHighlighter {
	return h.WithParam("fragment_size", size)
}

// WithNumOfFragments sets the number of fragments to return per hit.
func (h *LexicalHighlighter) WithNumOfFragments(n int) *LexicalHighlighter {
	return h.WithParam("num_of_fragments", n)
}

// WithHighlightSearchText sets whether the search text itself is highlighted.
func (h *LexicalHighlighter) WithHighlightSearchText(enabled bool) *LexicalHighlighter {
	return h.WithParam("highlight_search_text", enabled)
}

// WithHighlightQuery adds a lexical highlight query spec, matching pymilvus's
// LexicalHighlighter.with_query and the Java addHighlightQuery builder. queryType
// is the query type of the specified field (e.g. "keyword" / "varchar_fulltext").
// Multiple calls accumulate into the "highlight_query" parameter.
func (h *LexicalHighlighter) WithHighlightQuery(field, text, queryType string) *LexicalHighlighter {
	var queries []any
	if existing, ok := h.params["highlight_query"]; ok {
		queries, _ = existing.([]any)
	}
	return h.WithParam("highlight_query", append(queries, map[string]any{
		"field": field,
		"text":  text,
		"type":  queryType,
	}))
}

// WithParam adds a single lexical highlighter parameter. Values are JSON-encoded
// on the wire unless they are plain strings. It is the general escape hatch for
// parameters without a typed helper.
func (h *LexicalHighlighter) WithParam(key string, value any) *LexicalHighlighter {
	if h.params == nil {
		h.params = make(map[string]any)
	}
	h.params[key] = value
	return h
}

// SemanticHighlighter configures semantic highlighting, mirroring pymilvus's
// SemanticHighlighter and the Java SemanticHighlighter builder.
type SemanticHighlighter struct {
	params map[string]any
}

// NewSemanticHighlighter returns a semantic highlighter. queries and
// inputFields are required.
func NewSemanticHighlighter(queries, inputFields []string) *SemanticHighlighter {
	return &SemanticHighlighter{
		params: map[string]any{
			"queries":      queries,
			"input_fields": inputFields,
		},
	}
}

// WithQueries sets the semantic query texts to match against the documents.
func (h *SemanticHighlighter) WithQueries(queries ...string) *SemanticHighlighter {
	return h.WithParam("queries", queries)
}

// WithInputFields sets the schema fields the semantic highlighter operates on.
func (h *SemanticHighlighter) WithInputFields(fields ...string) *SemanticHighlighter {
	return h.WithParam("input_fields", fields)
}

// WithPreTags sets the tags inserted before each highlighted fragment.
func (h *SemanticHighlighter) WithPreTags(tags ...string) *SemanticHighlighter {
	return h.WithParam("pre_tags", tags)
}

// WithPostTags sets the tags inserted after each highlighted fragment.
func (h *SemanticHighlighter) WithPostTags(tags ...string) *SemanticHighlighter {
	return h.WithParam("post_tags", tags)
}

// WithThreshold sets the minimum confidence score (0.0 to 1.0) to trigger
// semantic highlighting.
func (h *SemanticHighlighter) WithThreshold(threshold float64) *SemanticHighlighter {
	return h.WithParam("threshold", threshold)
}

// WithHighlightOnly sets whether only the highlighted snippets are returned
// instead of the full text.
func (h *SemanticHighlighter) WithHighlightOnly(only bool) *SemanticHighlighter {
	return h.WithParam("highlight_only", only)
}

// WithModelDeploymentID sets the deployed model used for semantic inference.
func (h *SemanticHighlighter) WithModelDeploymentID(id string) *SemanticHighlighter {
	return h.WithParam("model_deployment_id", id)
}

// WithMaxClientBatchSize limits the number of items processed per batch.
func (h *SemanticHighlighter) WithMaxClientBatchSize(size int) *SemanticHighlighter {
	return h.WithParam("max_client_batch_size", size)
}

// WithParam adds a single semantic highlighter parameter. Values are JSON-encoded
// on the wire unless they are plain strings. It is the general escape hatch for
// parameters without a typed helper.
func (h *SemanticHighlighter) WithParam(key string, value any) *SemanticHighlighter {
	if h.params == nil {
		h.params = make(map[string]any)
	}
	h.params[key] = value
	return h
}

// ProtoMessage converts a lexical highlighter into its wire representation.
func (h *LexicalHighlighter) ProtoMessage() (*commonpb.Highlighter, error) {
	return encodeHighlighter(HighlightTypeLexical, h.params)
}

// ProtoMessage converts a semantic highlighter into its wire representation.
func (h *SemanticHighlighter) ProtoMessage() (*commonpb.Highlighter, error) {
	return encodeHighlighter(HighlightTypeSemantic, h.params)
}

func encodeHighlighter(highlighterType HighlightType, params map[string]any) (*commonpb.Highlighter, error) {
	pairs := make([]*commonpb.KeyValuePair, 0, len(params))
	for key, value := range params {
		var encoded string
		switch v := value.(type) {
		case string:
			encoded = v
		default:
			var buf bytes.Buffer
			enc := json.NewEncoder(&buf)
			// keep < > & as-is, matching pymilvus's json.dumps behavior
			enc.SetEscapeHTML(false)
			if err := enc.Encode(v); err != nil {
				return nil, fmt.Errorf("marshal highlighter param %q: %w", key, err)
			}
			encoded = strings.TrimSuffix(buf.String(), "\n")
		}
		pairs = append(pairs, &commonpb.KeyValuePair{Key: key, Value: encoded})
	}
	return &commonpb.Highlighter{
		Type:   commonpb.HighlightType(highlighterType),
		Params: pairs,
	}, nil
}
