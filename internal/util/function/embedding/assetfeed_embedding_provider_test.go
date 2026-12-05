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

package embedding

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/credentials"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/function/models/assetfeed"
)

func assetFeedTestProvider(t *testing.T, url string, dim string, dataType schemapb.DataType, extra ...*commonpb.KeyValuePair) (*AssetFeedEmbeddingProvider, error) {
	field := &schemapb.FieldSchema{
		FieldID: 102, Name: "vector", DataType: dataType,
		TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: dim}},
	}
	functionSchema := &schemapb.FunctionSchema{
		Name:             "test",
		InputFieldNames:  []string{"text"},
		OutputFieldNames: []string{"vector"},
		Params: append([]*commonpb.KeyValuePair{
			{Key: models.ModelNameParamKey, Value: "assetfeed/assetfeed-embed-v1"},
			{Key: models.CredentialParamKey, Value: "mock"},
		}, extra...),
	}
	return NewAssetFeedEmbeddingProvider(field, functionSchema, map[string]string{models.URLParamKey: url},
		credentials.NewCredentials(map[string]string{"mock.apikey": "mock"}),
		&models.ModelExtraInfo{ClusterID: "test-cluster", DBName: "test-db", BatchFactor: 5})
}

func newAssetFeedServer(dimFn func(req assetfeed.EmbeddingRequest) int, onReq func(assetfeed.EmbeddingRequest)) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req assetfeed.EmbeddingRequest
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &req)
		if onReq != nil {
			onReq(req)
		}
		var res assetfeed.EmbeddingResponse
		for i := range req.Input {
			// Reverse the order to check that the client sorts by index.
			res.Data = append([]assetfeed.EmbeddingData{{Index: i, Embedding: make([]float32, dimFn(req))}}, res.Data...)
		}
		data, _ := json.Marshal(res)
		w.Write(data)
	}))
}

func TestAssetFeedEmbedding(t *testing.T) {
	var types []string
	var batches []int
	var dims []int64
	ts := newAssetFeedServer(func(assetfeed.EmbeddingRequest) int { return 512 }, func(r assetfeed.EmbeddingRequest) {
		types = append(types, r.InputType)
		batches = append(batches, len(r.Input))
		dims = append(dims, r.Dimensions)
	})
	defer ts.Close()

	provider, err := assetFeedTestProvider(t, ts.URL, "512", schemapb.DataType_FloatVector, &commonpb.KeyValuePair{Key: models.DimParamKey, Value: "512"})
	assert.NoError(t, err)
	assert.Equal(t, int64(512), provider.FieldDim())
	assert.True(t, provider.MaxBatch() > 0)

	r, err := provider.CallEmbedding(context.Background(), []string{"a"}, models.InsertMode)
	assert.NoError(t, err)
	assert.Equal(t, 512, len(r.([][]float32)[0]))
	_, err = provider.CallEmbedding(context.Background(), []string{"a"}, models.SearchMode)
	assert.NoError(t, err)
	assert.Equal(t, []string{"document", "query"}, types)
	assert.Equal(t, []int64{512, 512}, dims)

	// more than 64 inputs are split into batches of at most 64
	texts := make([]string, 130)
	for i := range texts {
		texts[i] = "t"
	}
	r, err = provider.CallEmbedding(context.Background(), texts, models.InsertMode)
	assert.NoError(t, err)
	assert.Equal(t, 130, len(r.([][]float32)))
	assert.Equal(t, []int{1, 1, 64, 64, 2}, batches)
}

func TestAssetFeedEmbeddingErrors(t *testing.T) {
	// dim mismatch
	ts := newAssetFeedServer(func(assetfeed.EmbeddingRequest) int { return 8 }, nil)
	defer ts.Close()
	provider, err := assetFeedTestProvider(t, ts.URL, "1024", schemapb.DataType_FloatVector)
	assert.NoError(t, err)
	_, err = provider.CallEmbedding(context.Background(), []string{"a"}, models.InsertMode)
	assert.Error(t, err)

	// count mismatch
	ts2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"data":[]}`))
	}))
	defer ts2.Close()
	provider, err = assetFeedTestProvider(t, ts2.URL, "1024", schemapb.DataType_FloatVector)
	assert.NoError(t, err)
	_, err = provider.CallEmbedding(context.Background(), []string{"a"}, models.InsertMode)
	assert.Error(t, err)

	// HTTP error
	ts3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer ts3.Close()
	provider, err = assetFeedTestProvider(t, ts3.URL, "1024", schemapb.DataType_FloatVector)
	assert.NoError(t, err)
	_, err = provider.CallEmbedding(context.Background(), []string{"a"}, models.InsertMode)
	assert.Error(t, err)
}

func TestNewAssetFeedEmbeddingProviderParams(t *testing.T) {
	// unsupported vector type
	_, err := assetFeedTestProvider(t, "mock", "1024", schemapb.DataType_Int8Vector)
	assert.Error(t, err)

	// invalid dim
	_, err = assetFeedTestProvider(t, "mock", "1024", schemapb.DataType_FloatVector, &commonpb.KeyValuePair{Key: models.DimParamKey, Value: "9"})
	assert.Error(t, err)

	// missing api key
	field := &schemapb.FieldSchema{Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "1024"}}}
	_, err = NewAssetFeedEmbeddingProvider(field, &schemapb.FunctionSchema{Name: "t"}, map[string]string{}, credentials.NewCredentials(map[string]string{}), &models.ModelExtraInfo{})
	assert.Error(t, err)
}
