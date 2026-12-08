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

package proxy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v2/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v2/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v2/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v2/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v2/util/merr"
)

func TestCreateIndexTaskPreservesJSONFlatSuccessReason(t *testing.T) {
	coordinator := mocks.NewMockMixCoordClient(t)
	status := merr.Success(indexparams.JSONFlatIndexDeprecationReason)
	coordinator.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(status, nil).Once()
	task := &createIndexTask{
		req:          &milvuspb.CreateIndexRequest{Base: &commonpb.MsgBase{}, IndexName: "retired_json"},
		fieldSchema:  &schemapb.FieldSchema{FieldID: 101, DataType: schemapb.DataType_JSON},
		collectionID: 100,
		mixCoord:     coordinator,
	}
	require.NoError(t, task.Execute(context.Background()))
	require.Same(t, status, task.result)
	require.Equal(t, indexparams.JSONFlatIndexDeprecationReason, task.result.GetReason())
}
