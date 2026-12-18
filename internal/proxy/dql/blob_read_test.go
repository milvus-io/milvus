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

package dql

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const blobCollectionName = "blob_collection"

func mockBlobCollection(t *testing.T) {
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: blobCollectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: testInt64Field, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:    101,
				Name:       testFloatVecField,
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: strconv.Itoa(testVecDim)}},
			},
			{
				FieldID:    102,
				Name:       "blob",
				DataType:   schemapb.DataType_Blob,
				Nullable:   true,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "16"}},
			},
		},
	})
	mockTest(t, (*metacache.MetaCache).GetCollectionID, int64(100), nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: schema}, nil)
	mockTest(t, (*metacache.MetaCache).GetCollectionSchema, schema, nil)
}

func TestSearchTaskPreExecuteRejectsBlob(t *testing.T) {
	mockBlobCollection(t)
	task := &SearchTask{
		baseTask:      baseTask{MetaCache: newTestCache()},
		ctx:           context.Background(),
		SearchRequest: &internalpb.SearchRequest{},
		request:       &milvuspb.SearchRequest{DbName: "db", CollectionName: blobCollectionName, SearchParams: getValidSearchParams(), Nq: 1},
	}
	require.NoError(t, task.OnEnqueue())

	err := compileSearch(t.Context(), t, task)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.ErrorContains(t, err, "has a BLOB field")
}

func TestQueryTaskPreExecuteRejectsBlob(t *testing.T) {
	mockBlobCollection(t)
	task := &QueryTask{
		baseTask:        baseTask{MetaCache: newTestCache()},
		ctx:             context.Background(),
		RetrieveRequest: &internalpb.RetrieveRequest{Base: &commonpb.MsgBase{}},
		request:         &milvuspb.QueryRequest{DbName: "db", CollectionName: blobCollectionName, Expr: testInt64Field + " in [1]"},
	}

	err := compileQuery(t.Context(), t, task)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.ErrorContains(t, err, "has a BLOB field")
}
