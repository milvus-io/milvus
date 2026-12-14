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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLexicalHighlighterTypedHelpers(t *testing.T) {
	h := NewLexicalHighlighter().
		WithPreTags("<b>", "<i>").
		WithPostTags("</b>").
		WithFragmentOffset(10).
		WithFragmentSize(300).
		WithNumOfFragments(3).
		WithHighlightSearchText(true).
		WithHighlightQuery("content", "milvus", "keyword").
		WithHighlightQuery("title", "vector", "keyword")

	pb, err := h.ProtoMessage()
	require.NoError(t, err)
	require.Equal(t, HighlightTypeLexical, HighlightType(pb.GetType()))

	params := map[string]string{}
	for _, kv := range pb.GetParams() {
		params[kv.GetKey()] = kv.GetValue()
	}
	assert.Equal(t, `["<b>","<i>"]`, params["pre_tags"])
	assert.Equal(t, `["</b>"]`, params["post_tags"])
	assert.Equal(t, "10", params["fragment_offset"])
	assert.Equal(t, "300", params["fragment_size"])
	assert.Equal(t, "3", params["num_of_fragments"])
	assert.Equal(t, "true", params["highlight_search_text"])
	assert.Equal(t, `[{"field":"content","text":"milvus","type":"keyword"},{"field":"title","text":"vector","type":"keyword"}]`, params["highlight_query"])
}

func TestSemanticHighlighterTypedHelpers(t *testing.T) {
	h := NewSemanticHighlighter([]string{"q1"}, []string{"text"}).
		WithQueries("q1", "q2").
		WithInputFields("text", "title").
		WithPreTags("<b>").
		WithPostTags("</b>").
		WithThreshold(0.5).
		WithHighlightOnly(true).
		WithModelDeploymentID("model-1").
		WithMaxClientBatchSize(64)

	pb, err := h.ProtoMessage()
	require.NoError(t, err)
	require.Equal(t, HighlightTypeSemantic, HighlightType(pb.GetType()))

	params := map[string]string{}
	for _, kv := range pb.GetParams() {
		params[kv.GetKey()] = kv.GetValue()
	}
	assert.Equal(t, `["q1","q2"]`, params["queries"])
	assert.Equal(t, `["text","title"]`, params["input_fields"])
	assert.Equal(t, `["<b>"]`, params["pre_tags"])
	assert.Equal(t, `["</b>"]`, params["post_tags"])
	assert.Equal(t, "0.5", params["threshold"])
	assert.Equal(t, "true", params["highlight_only"])
	assert.Equal(t, "model-1", params["model_deployment_id"])
	assert.Equal(t, "64", params["max_client_batch_size"])
}
