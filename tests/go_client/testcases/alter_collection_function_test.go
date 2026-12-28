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

package testcases

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

func TestAlterCollectionFunction(t *testing.T) {
	ctx := hp.CreateContext(t, 3*time.Minute)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	collectionName := common.GenRandomString("func_coll", 6)

	schema := entity.NewSchema().WithName(collectionName).
		WithField(entity.NewField().WithName("id").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true).WithIsAutoID(true)).
		WithField(entity.NewField().WithName("text").WithDataType(entity.FieldTypeVarChar).WithMaxLength(1024).WithEnableAnalyzer(true).WithAnalyzerParams(map[string]any{"tokenizer": "standard"})).
		WithField(entity.NewField().WithName("vector").WithDataType(entity.FieldTypeFloatVector).WithDim(8))
	require.NoError(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collectionName, schema)))

	outputField := entity.NewField().WithName("sparse").WithDataType(entity.FieldTypeSparseVector)
	function := entity.NewFunction().WithName("bm25").WithType(entity.FunctionTypeBM25).
		WithInputFields("text").WithOutputFields("sparse")
	require.NoError(t, mc.AddFunctionField(ctx, client.NewAddFunctionFieldOption(collectionName, outputField, function,
		index.NewSparseInvertedIndex(entity.BM25, 0.2)).WithIndexName("sparse_idx")))

	// The server does not support altering a BM25 function; the SDK must surface
	// that server error instead of panicking or swallowing it.
	altFn := entity.NewFunction().WithName("bm25").WithType(entity.FunctionTypeBM25).
		WithInputFields("text").WithOutputFields("sparse").WithParam("bm25_k1", "1.2")
	require.Error(t, mc.AlterCollectionFunction(ctx, client.NewAlterCollectionFunctionOption(collectionName, altFn)))

	// A nil function is rejected client-side.
	require.Error(t, mc.AlterCollectionFunction(ctx, client.NewAlterCollectionFunctionOption(collectionName, nil)))
}
