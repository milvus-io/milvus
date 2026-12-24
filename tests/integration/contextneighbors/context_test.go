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

package contextneighbors

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/tests/integration"
)

type contextSuite struct {
	integration.MiniClusterSuite
	large bool
	trace func(context.Context, *contextSuite, string)
	check func(context.Context, *contextSuite, string, []int64)
}

func (s *contextSuite) SetupSuite() {
	s.WithMilvusConfig(paramtable.Get().QueryViewCfg.HandoffPolicy.Key, "immediate")
	s.MiniClusterSuite.SetupSuite()
}

func TestContextNeighbors(t *testing.T) { suite.Run(t, new(contextSuite)) }

func (s *contextSuite) TestOrderedRanges() {
	c := s.Cluster
	timeout := 4 * time.Minute
	n := 1500
	if s.large {
		timeout = 14 * time.Minute
		n = scaleBatchSize
	}
	ctx, cancel := context.WithTimeout(c.GetContext(), timeout)
	defer cancel()

	name := "neighbors" + funcutil.GenRandomStr()
	if s.trace != nil {
		s.trace(ctx, s, name)
		return
	}
	const dim = 16

	const pk = integration.Int64Field
	schema := integration.ConstructSchema(name, dim, false)
	for _, field := range []string{"topic", "stamp", "priority"} {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: field, DataType: schemapb.DataType_Int64})
	}
	data, err := proto.Marshal(schema)
	s.Require().NoError(err)
	client := c.MilvusClient
	s.Require().NoError(merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: name, Schema: data, ShardsNum: 2, Properties: []*commonpb.KeyValuePair{{Key: common.CollectionAutoCompactionKey, Value: "false"}},
	})))
	var expected []int64
	for batch := 0; batch < 3; batch++ {
		ids := integration.NewInt64FieldDataWithStart(pk, n, int64(batch*n))
		topic := integration.NewInt64FieldData("topic", n)
		stamp := integration.NewInt64FieldData("stamp", n)
		priority := integration.NewInt64FieldData("priority", n)
		for i, id := range ids.GetScalars().GetLongData().Data {
			group := id % 2
			if s.large {
				group = scaleTopic(id)
			}
			topic.GetScalars().GetLongData().Data[i] = group
			stamp.GetScalars().GetLongData().Data[i] = id % 11
			priority.GetScalars().GetLongData().Data[i] = id % 3
			if group == 0 && id >= 100 {
				expected = append(expected, id)
			}
		}
		s.Require().NoError(merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{
			CollectionName: name,
			FieldsData:     []*schemapb.FieldData{ids, topic, stamp, priority, integration.NewFloatVectorFieldData(integration.FloatVecField, n, dim)}, HashKeys: integration.GenerateHashKeys(n), NumRows: uint32(n),
		})))
		f, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
		s.Require().NoError(merr.CheckRPCCall(f, err))
		s.WaitForFlush(ctx, f.GetFlushCollSegIDs()[name].GetData(), f.GetCollFlushTs()[name], "", name)
	}
	s.Require().NoError(merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{CollectionName: name, FieldName: integration.FloatVecField, IndexName: "_default", ExtraParams: integration.ConstructIndexParam(dim, integration.IndexFaissIvfFlat, metric.IP)})))
	s.WaitForIndexBuilt(ctx, name, integration.FloatVecField)
	s.Require().NoError(merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})))
	s.WaitForLoad(ctx, name)
	s.splitTraceSegments(ctx, name)
	slices.SortFunc(expected, compareEvents)
	s.T().Logf("reference size %d", len(expected))
	for _, pos := range []int{0, 2, len(expected) / 3, len(expected) / 2, len(expected) - 3, len(expected) - 1} {
		id := expected[pos]
		for _, before := range []bool{false, true} {
			expr, order, err := neighbors.Seek(pk+" >= 100", []neighbors.SeekKey{{Field: "topic"}}, []neighbors.SeekKey{{Field: "stamp", Value: id % 11}, {Field: "priority", Value: id % 3, Desc: true}, {Field: pk, Value: id}}, before)
			s.Require().NoError(err)
			res, err := client.Query(ctx, &milvuspb.QueryRequest{
				CollectionName: name, Expr: expr, OutputFields: []string{pk}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
				QueryParams: []*commonpb.KeyValuePair{{Key: "order_by_fields", Value: order}, {Key: "limit", Value: "7"}},
			})
			s.Require().NoError(merr.CheckRPCCall(res, err))
			want := expected[pos+1 : min(pos+8, len(expected))]
			if before {
				want = slices.Clone(expected[max(0, pos-7):pos])
				slices.Reverse(want)
			}
			s.Require().NotEmpty(res.FieldsData)
			s.Require().True(slices.Equal(want, res.FieldsData[0].GetScalars().GetLongData().GetData()), "anchor %d before %v want %v got %v", id, before, want, res.FieldsData[0])
		}
	}

	if s.check != nil {
		s.check(ctx, s, name, expected)
	}
}

const scaleBatchSize = 200000

// Repeat each group across all three insert batches.
func scaleTopic(id int64) int64 {
	offset := id % scaleBatchSize
	switch {
	case offset < 100:
		return 4
	case offset < 200:
		return 0
	case offset < 1000:
		return 1
	case offset < 3600:
		return 2
	case offset < 11600:
		return 3
	default:
		return 4
	}
}

func compareEvents(a, b int64) int {
	if a%11 != b%11 {
		return int(a%11 - b%11)
	}
	if a%3 != b%3 {
		return int(b%3 - a%3)
	}
	return int(a - b)
}

func (s *contextSuite) splitTraceSegments(ctx context.Context, name string) {
	c := s.Cluster
	client := c.MilvusClient
	q1 := c.DefaultQueryNode()
	// A small collection can fit entirely on one worker. Split the fixture
	// explicitly rather than relying on an asynchronous balancing decision.
	s.Require().NoError(merr.CheckRPCCall(c.MixCoordClient.SuspendBalance(ctx, &querypb.SuspendBalanceRequest{})))
	s.T().Cleanup(func() { c.MixCoordClient.ResumeBalance(c.GetContext(), &querypb.ResumeBalanceRequest{}) })
	q2 := c.AddQueryNode()
	// Process health precedes admission to the collection replica.
	s.Require().Eventually(func() bool {
		replicas, err := client.GetReplicas(ctx, &milvuspb.GetReplicasRequest{CollectionName: name})
		if merr.CheckRPCCall(replicas, err) != nil {
			return false
		}
		for _, replica := range replicas.GetReplicas() {
			if slices.Contains(replica.GetNodeIds(), q1.GetNodeID()) && slices.Contains(replica.GetNodeIds(), q2.GetNodeID()) {
				return true
			}
		}
		return false
	}, time.Minute, time.Second)
	s.moveTraceSegment(ctx, q1.GetNodeID(), q2.GetNodeID())
}

func (s *contextSuite) moveTraceSegment(ctx context.Context, source, target int64) {
	c := s.Cluster
	initial, err := c.MixCoordClient.GetQueryNodeDistribution(ctx, &querypb.GetQueryNodeDistributionRequest{NodeID: source})
	s.Require().NoError(merr.CheckRPCCall(initial, err))
	s.Require().Greater(len(initial.GetSealedSegmentIDs()), 1)
	s.Require().NoError(merr.CheckRPCCall(c.MixCoordClient.TransferSegment(ctx, &querypb.TransferSegmentRequest{
		SourceNodeID: source, TargetNodeID: target, SegmentID: initial.GetSealedSegmentIDs()[0],
	})))
	moved := initial.GetSealedSegmentIDs()[0]
	s.Require().Eventually(func() bool {
		for _, id := range []int64{source, target} {
			dist, err := c.MixCoordClient.GetQueryNodeDistribution(ctx, &querypb.GetQueryNodeDistributionRequest{NodeID: id})
			if merr.CheckRPCCall(dist, err) != nil || len(dist.GetSealedSegmentIDs()) == 0 || slices.Contains(dist.GetSealedSegmentIDs(), moved) != (id == target) {
				return false
			}
		}
		return true
	}, time.Minute, time.Second)
	s.T().Logf("segment %d moved from QueryNode %d to %d", moved, source, target)
}
