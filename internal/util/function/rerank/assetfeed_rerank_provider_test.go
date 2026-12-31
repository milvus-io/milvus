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

package rerank

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/credentials"
	"github.com/milvus-io/milvus/internal/util/function/models"
)

func TestAssetFeedRerankProvider(t *testing.T) {
	var got map[string]any
	var auth string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = r.Header.Get("Authorization")
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &got)
		w.Write([]byte(`{"results":[{"index":2,"relevance_score":0.2},{"index":0,"relevance_score":0.0},{"index":1,"relevance_score":0.1}]}`))
	}))
	defer ts.Close()

	creds := credentials.NewCredentials(map[string]string{"mock.apikey": "mock"})
	params := []*commonpb.KeyValuePair{
		{Key: providerParamName, Value: "assetfeed"},
		{Key: models.ModelNameParamKey, Value: "assetfeed/assetfeed-rerank-v1"},
		{Key: models.CredentialParamKey, Value: "mock"},
	}
	p, err := newAssetFeedProvider(params, map[string]string{models.URLParamKey: ts.URL}, creds, &models.ModelExtraInfo{ClusterID: "c", DBName: "d"})
	assert.NoError(t, err)
	assert.Equal(t, 100, p.MaxBatch())
	scores, err := p.Rerank(context.Background(), "q", []string{"t1", "t2", "t3"})
	assert.NoError(t, err)
	assert.Equal(t, []float32{0.0, 0.1, 0.2}, scores)
	assert.Equal(t, "Bearer mock", auth)
	assert.Equal(t, "assetfeed/assetfeed-rerank-v1", got["model"])
	assert.Equal(t, "q", got["query"])
	assert.Equal(t, []any{"t1", "t2", "t3"}, got["documents"])

	// model name is required
	_, err = newAssetFeedProvider(params[:1], map[string]string{models.URLParamKey: ts.URL}, creds, &models.ModelExtraInfo{})
	assert.Error(t, err)
	// missing api key
	_, err = newAssetFeedProvider(params[1:2], map[string]string{models.URLParamKey: ts.URL}, credentials.NewCredentials(map[string]string{}), &models.ModelExtraInfo{})
	assert.Error(t, err)
}
