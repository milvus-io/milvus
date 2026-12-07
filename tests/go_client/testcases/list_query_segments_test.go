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

func TestListQuerySegments(t *testing.T) {
	ctx := hp.CreateContext(t, 3*time.Minute)
	mc := hp.CreateDefaultMilvusClient(ctx, t)
	cp := hp.NewCreateCollectionParams(hp.Int64Vec)
	_, schema := hp.CollPrepare.CreateCollection(ctx, t, mc, cp, hp.TNewFieldOptions(), hp.TNewSchemaOption())
	hp.CollPrepare.InsertData(ctx, t, mc, hp.NewInsertParams(schema), hp.TNewDataOption())

	flushTask, err := mc.Flush(ctx, client.NewFlushOption(schema.CollectionName))
	require.NoError(t, err)
	require.NoError(t, flushTask.Await(ctx))

	indexTask, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(schema.CollectionName, common.DefaultFloatVecFieldName,
		index.NewFlatIndex(entity.L2)))
	require.NoError(t, err)
	require.NoError(t, indexTask.Await(ctx))

	loadTask, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(schema.CollectionName))
	require.NoError(t, err)
	require.NoError(t, loadTask.Await(ctx))

	infos, err := mc.ListQuerySegments(ctx, client.NewListQuerySegmentsOption(schema.CollectionName))
	require.NoError(t, err)
	require.NotEmpty(t, infos)
	for _, s := range infos {
		require.NotZero(t, s.SegmentID)
	}
}
