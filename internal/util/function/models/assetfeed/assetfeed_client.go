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
	"fmt"
	"sort"

	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type AssetFeedClient struct {
	apiKey string
}

func NewAssetFeedClient(apiKey string) (*AssetFeedClient, error) {
	if apiKey == "" {
		return nil, merr.WrapErrParameterInvalidMsg("missing credentials config or configure the %s environment variable in the Milvus service", models.AssetFeedAKEnvStr)
	}
	return &AssetFeedClient{apiKey: apiKey}, nil
}

func (c *AssetFeedClient) headers() map[string]string {
	return map[string]string{
		"Content-Type":  "application/json",
		"Authorization": fmt.Sprintf("Bearer %s", c.apiKey),
	}
}

type EmbeddingRequest struct {
	Model string `json:"model"`

	Input []string `json:"input"`

	// "query" for search, "document" for insert.
	InputType string `json:"input_type,omitempty"`

	Dimensions int64 `json:"dimensions,omitempty"`
}

type Usage struct {
	TotalTokens int `json:"total_tokens"`
}

type EmbeddingData struct {
	Object    string    `json:"object"`
	Embedding []float32 `json:"embedding"`
	Index     int       `json:"index"`
}

type EmbeddingResponse struct {
	Object string          `json:"object"`
	Model  string          `json:"model"`
	Usage  Usage           `json:"usage"`
	Data   []EmbeddingData `json:"data"`
}

func (c *AssetFeedClient) Embedding(ctx context.Context, url string, modelName string, texts []string, dim int, inputType string, timeoutMs int64) (*EmbeddingResponse, error) {
	r := EmbeddingRequest{
		Model:     modelName,
		Input:     texts,
		InputType: inputType,
	}
	if dim != 0 {
		r.Dimensions = int64(dim)
	}
	res, err := models.PostRequest[EmbeddingResponse](ctx, r, url, c.headers(), timeoutMs)
	if err != nil {
		return nil, err
	}
	sort.Slice(res.Data, func(i, j int) bool {
		return res.Data[i].Index < res.Data[j].Index
	})
	return res, nil
}

type RerankRequest struct {
	Model     string   `json:"model"`
	Query     string   `json:"query"`
	Documents []string `json:"documents"`
}

type RerankResult struct {
	Index          int     `json:"index"`
	RelevanceScore float32 `json:"relevance_score"`
}

type RerankResponse struct {
	Results []RerankResult `json:"results"`
}

func (c *AssetFeedClient) Rerank(ctx context.Context, url string, modelName string, query string, texts []string, timeoutMs int64) (*RerankResponse, error) {
	r := RerankRequest{Model: modelName, Query: query, Documents: texts}
	res, err := models.PostRequest[RerankResponse](ctx, r, url, c.headers(), timeoutMs)
	if err != nil {
		return nil, err
	}
	sort.Slice(res.Results, func(i, j int) bool {
		return res.Results[i].Index < res.Results[j].Index
	})
	return res, nil
}
