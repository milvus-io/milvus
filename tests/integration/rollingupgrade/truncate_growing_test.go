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

package rollingupgrade

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *ManualPlacementSuite) TestTruncateGrowingWithoutSealedBase() {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 2*time.Minute)
	defer cancel()
	c := s.Cluster.MilvusClient
	name := "truncate_growing_" + funcutil.RandomString(8)
	schema, err := proto.Marshal(integration.ConstructSchema(name, 8, true))
	s.Require().NoError(err)
	status, err := c.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: schema, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		status, err := c.DropCollection(cleanup, &milvuspb.DropCollectionRequest{CollectionName: name})
		s.NoError(merr.CheckRPCCall(status, err))
	}()
	status, err = c.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: integration.FloatVecField,
		ExtraParams: integration.ConstructIndexParam(8, integration.IndexFaissIvfFlat, metric.L2),
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	status, err = c.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	s.WaitForLoad(ctx, name)
	insert := func(rows int) {
		result, err := c.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: name, NumRows: uint32(rows),
			FieldsData: []*schemapb.FieldData{integration.NewFloatVectorFieldData(integration.FloatVecField, rows, 8)},
			HashKeys:   integration.GenerateHashKeys(rows),
		})
		s.Require().NoError(merr.CheckRPCCall(result, err))
	}
	assertRows := func(rows int64) {
		result, err := c.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, OutputFields: []string{"count(*)"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
		s.Require().NoError(merr.CheckRPCCall(result, err))
		s.Require().Len(result.GetFieldsData(), 1)
		s.Require().Equal([]int64{rows}, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
	}
	insert(3000)
	assertRows(3000)
	response, err := c.TruncateCollection(ctx, &milvuspb.TruncateCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(response, err))
	assertRows(0)
	insert(23)
	assertRows(23)
}
