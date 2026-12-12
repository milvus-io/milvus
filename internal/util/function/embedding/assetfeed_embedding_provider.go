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
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/credentials"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/function/models/assetfeed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type AssetFeedEmbeddingProvider struct {
	fieldDim int64

	client        *assetfeed.AssetFeedClient
	url           string
	modelName     string
	embedDimParam int64

	maxBatch  int
	timeoutMs int64
	extraInfo *models.ModelExtraInfo
}

func NewAssetFeedEmbeddingProvider(fieldSchema *schemapb.FieldSchema, functionSchema *schemapb.FunctionSchema, params map[string]string, credentials *credentials.Credentials, extraInfo *models.ModelExtraInfo) (*AssetFeedEmbeddingProvider, error) {
	fieldDim, err := typeutil.GetDim(fieldSchema)
	if err != nil {
		return nil, err
	}
	apiKey, url, err := models.ParseAKAndURL(credentials, functionSchema.Params, params, models.AssetFeedAKEnvStr, extraInfo)
	if err != nil {
		return nil, err
	}
	var modelName string
	dim := int64(0)
	for _, param := range functionSchema.Params {
		switch strings.ToLower(param.Key) {
		case models.ModelNameParamKey:
			modelName = param.Value
		case models.DimParamKey:
			// The service supports 1024 (default), 512 and 256.
			dim, err = models.ParseAndCheckFieldDim(param.Value, fieldDim, fieldSchema.Name)
			if err != nil {
				return nil, err
			}
		default:
		}
	}

	c, err := assetfeed.NewAssetFeedClient(apiKey)
	if err != nil {
		return nil, err
	}
	if url == "" {
		url = "https://api.assetfeed.com/api/v1/models/embeddings"
	}
	if models.GetEmbdType(fieldSchema.DataType) != models.Float32Embd {
		return nil, merr.WrapErrParameterInvalidMsg("unsupported output type: %s, assetfeed only supports FloatVector", fieldSchema.DataType)
	}

	return &AssetFeedEmbeddingProvider{
		client:        c,
		url:           url,
		fieldDim:      fieldDim,
		modelName:     modelName,
		embedDimParam: dim,
		maxBatch:      64,
		timeoutMs:     models.ResolveTimeoutMs(functionSchema.Params),
		extraInfo:     extraInfo,
	}, nil
}

func (provider *AssetFeedEmbeddingProvider) MaxBatch() int {
	return provider.extraInfo.BatchFactor * provider.maxBatch
}

func (provider *AssetFeedEmbeddingProvider) FieldDim() int64 {
	return provider.fieldDim
}

func (provider *AssetFeedEmbeddingProvider) CallEmbedding(ctx context.Context, texts []string, mode models.TextEmbeddingMode) (any, error) {
	numRows := len(texts)
	inputType := "query"
	if mode == models.InsertMode {
		inputType = "document"
	}

	embRet := models.NewEmbdResult(numRows, models.Float32Embd)
	for i := 0; i < numRows; i += provider.maxBatch {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(i+provider.maxBatch, numRows)
		resp, err := provider.client.Embedding(ctx, provider.url, provider.modelName, texts[i:end], int(provider.embedDimParam), inputType, provider.timeoutMs)
		if err != nil {
			return nil, err
		}
		if end-i != len(resp.Data) {
			return nil, merr.WrapErrFunctionFailedMsg("get embedding failed, the number of texts and embeddings does not match text:[%d], embedding:[%d]", end-i, len(resp.Data))
		}
		for _, item := range resp.Data {
			if len(item.Embedding) != int(provider.fieldDim) {
				return nil, merr.WrapErrFunctionFailedMsg("the required embedding dim is [%d], but the embedding obtained from the model is [%d]",
					provider.fieldDim, len(item.Embedding))
			}
			embRet.Append(item.Embedding)
		}
	}
	return embRet.FloatEmbds, nil
}
