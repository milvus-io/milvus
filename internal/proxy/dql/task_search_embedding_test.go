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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (s *MaterializedViewTestSuite) TestHybridEmbeddingKeepsPartitionAndPlan() {
	schema := ConstructCollectionSchemaWithPartitionKey(s.colName, s.fieldName2Types, testInt64Field, testVarCharField, false)
	schema.Version = 9
	for _, field := range schema.Fields {
		if field.Name == testFloatVecField {
			schema.Functions = []*schemapb.FunctionSchema{{
				Name: "encode", Type: schemapb.FunctionType_TextEmbedding,
				OutputFieldIds: []int64{field.FieldID}, OutputFieldNames: []string{field.Name},
			}}
		}
	}
	s.collectionInfo.Schema = mustNewSchemaInfo(schema)
	mockTest(s.T(), (*metacache.MetaCache).GetPartitionsIndex, []string{"partition_1"}, nil)
	mockTest(s.T(), (*metacache.MetaCache).GetPartitions, map[string]int64{"partition_1": 8}, nil)
	mockTest(s.T(), embedding.NewFunctionExecutor, &embedding.FunctionExecutor{}, nil)
	embedded := make([][]byte, 2)
	for i := range embedded {
		var err error
		embedded[i], err = proto.Marshal(constructPlaceholderGroup(2, testVecDim))
		s.Require().NoError(err)
	}
	var processErr error
	process := mockTestTo(s.T(), (*embedding.FunctionExecutor).ProcessSearch, func(_ *embedding.FunctionExecutor, _ context.Context, req *internalpb.SearchRequest) error {
		req.Nq = 2
		for i, sub := range req.SubReqs {
			sub.PlaceholderGroup = embedded[i]
			sub.Nq = 2
		}
		return processErr
	})
	makeTask := func() *SearchTask {
		task := s.getHybridSearchTask(testVarCharField + " == \"key\"")
		task.request.SubReqs[0].SearchParams = append(task.request.SubReqs[0].SearchParams, &commonpb.KeyValuePair{Key: AnalyzerKey, Value: "analyzer"})
		return task
	}

	task := makeTask()
	before := proto.CloneOf(task.request)
	original := task.SearchRequest
	s.Require().NoError(compileSearch(s.ctx, s.T(), task))
	s.NotSame(original, task.SearchRequest)
	s.EqualValues(2, task.Nq)
	s.EqualValues(9, task.SchemaVersion)
	s.Equal([]int64{8}, task.PartitionIDs)
	s.Equal("analyzer", task.SubReqs[0].AnalyzerName)
	for i, sub := range task.SubReqs {
		s.EqualValues(2, sub.Nq)
		s.Equal(embedded[i], sub.PlaceholderGroup)
		s.Equal([]int64{8}, sub.PartitionIDs)
		s.NotEmpty(sub.SerializedExprPlan)
		s.Equal(before.SubReqs[i].PlaceholderGroup, task.request.SubReqs[i].PlaceholderGroup)
	}

	processErr = merr.ErrFunctionFailed
	failed := makeTask()
	s.ErrorIs(compileSearch(s.ctx, s.T(), failed), merr.ErrFunctionFailed)
	s.EqualValues(1, failed.Nq)
	s.Equal(failed.request.SubReqs[0].PlaceholderGroup, failed.SubReqs[0].PlaceholderGroup)
	s.Equal(2, process.Times())
}
