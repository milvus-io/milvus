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
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/util/credentials"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/function/models/assetfeed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type assetfeedProvider struct {
	baseProvider
	client    *assetfeed.AssetFeedClient
	url       string
	modelName string
	timeoutMs int64
}

func newAssetFeedProvider(params []*commonpb.KeyValuePair, conf map[string]string, credentials *credentials.Credentials, extraInfo *models.ModelExtraInfo) (ModelProvider, error) {
	apiKey, url, err := models.ParseAKAndURL(credentials, params, conf, models.AssetFeedAKEnvStr, extraInfo)
	if err != nil {
		return nil, err
	}
	if url == "" {
		url = "https://api.assetfeed.com/api/v1/models/rerank"
	}
	client, err := assetfeed.NewAssetFeedClient(apiKey)
	if err != nil {
		return nil, err
	}
	var modelName string
	maxBatch := 100 // the service accepts up to 100 documents per request
	for _, param := range params {
		switch strings.ToLower(param.Key) {
		case models.ModelNameParamKey:
			modelName = param.Value
		case models.MaxClientBatchSizeParamKey:
			if maxBatch, err = parseMaxBatch(param.Value); err != nil {
				return nil, err
			}
		default:
		}
	}
	if modelName == "" {
		return nil, merr.WrapErrParameterMissingMsg("assetfeed rerank model name is required")
	}
	return &assetfeedProvider{
		baseProvider: baseProvider{batchSize: maxBatch},
		client:       client,
		url:          url,
		modelName:    modelName,
		timeoutMs:    models.ResolveTimeoutMs(params),
	}, nil
}

func (provider *assetfeedProvider) Rerank(ctx context.Context, query string, docs []string) ([]float32, error) {
	resp, err := provider.client.Rerank(ctx, provider.url, provider.modelName, query, docs, provider.timeoutMs)
	if err != nil {
		return nil, err
	}
	return rerankScoresByIndex(len(docs), len(resp.Results), func(i int) (int, float32) {
		return resp.Results[i].Index, resp.Results[i].RelevanceScore
	})
}
