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

package assetfeed

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewAssetFeedClient(t *testing.T) {
	_, err := NewAssetFeedClient("")
	assert.Error(t, err)
	_, err = NewAssetFeedClient("key")
	assert.NoError(t, err)
}

func TestEmbeddingRequestAndOrdering(t *testing.T) {
	var got map[string]any
	var auth string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &got)
		w.Write([]byte(`{"data":[{"index":1,"embedding":[2]},{"index":0,"embedding":[1]}]}`))
	}))
	defer ts.Close()

	c, _ := NewAssetFeedClient("key")
	res, err := c.Embedding(context.Background(), ts.URL, "assetfeed/assetfeed-embed-v1", []string{"a", "b"}, 512, "query", 1000)
	assert.NoError(t, err)
	assert.Equal(t, "Bearer key", auth)
	assert.Equal(t, "query", got["input_type"])
	assert.Equal(t, float64(512), got["dimensions"])
	assert.Equal(t, []float32{1}, res.Data[0].Embedding)
	assert.Equal(t, []float32{2}, res.Data[1].Embedding)

	got = nil
	_, err = c.Embedding(context.Background(), ts.URL, "m", []string{"a"}, 0, "document", 1000)
	assert.NoError(t, err)
	_, hasDim := got["dimensions"]
	assert.False(t, hasDim)
}

func TestRerankRequestAndOrdering(t *testing.T) {
	var got map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &got)
		w.Write([]byte(`{"results":[{"index":1,"relevance_score":0.9},{"index":0,"relevance_score":0.1}]}`))
	}))
	defer ts.Close()

	c, _ := NewAssetFeedClient("key")
	res, err := c.Rerank(context.Background(), ts.URL, "assetfeed/assetfeed-rerank-v1", "q", []string{"a", "b"}, 1000)
	assert.NoError(t, err)
	assert.Equal(t, "q", got["query"])
	assert.Equal(t, []any{"a", "b"}, got["documents"])
	assert.Equal(t, 0, res.Results[0].Index)
	assert.Equal(t, float32(0.9), res.Results[1].RelevanceScore)
}
