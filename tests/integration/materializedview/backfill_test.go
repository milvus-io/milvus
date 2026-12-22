package materializedview

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/tests/integration"
)

type historyFixture struct {
	*WriteSuite
	ctx            context.Context
	source, target string
	updates        map[int64]int64
}

func (s *WriteSuite) history(ctx context.Context) *historyFixture {
	name := "history_" + funcutil.GenRandomStr()
	h := &historyFixture{WriteSuite: s, ctx: ctx, source: name, target: name + "_mv", updates: map[int64]int64{}}
	schema := integration.ConstructSchema(h.source, 4, false)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: "score", DataType: schemapb.DataType_Int64})
	data, err := proto.Marshal(schema)
	s.Require().NoError(err)
	client := s.Cluster.MilvusClient
	s.Require().NoError(merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: data, ShardsNum: 2})))
	s.Require().NoError(merr.CheckRPCCall(client.CreatePartition(ctx, &milvuspb.CreatePartitionRequest{CollectionName: name, PartitionName: "archive"})))
	h.insert("", 0, 12)
	h.insert("archive", 20, 5)
	h.flush(name)
	return h
}

func historyFields(key, score int64, n int) []*schemapb.FieldData {
	vector := integration.NewFloatVectorFieldData(integration.FloatVecField, n, 4)
	data := vector.GetVectors().GetFloatVector().Data
	for i := range n {
		data[4*i] = float32(key + int64(i))
		data[4*i+1] = float32(score + int64(i))
	}
	return []*schemapb.FieldData{
		integration.NewInt64FieldDataWithStart(integration.Int64Field, n, key),
		vector,
		integration.NewInt64FieldDataWithStart("score", n, score),
	}
}

func (h *historyFixture) insert(partition string, start int64, n int) {
	h.Require().NoError(merr.CheckRPCCall(h.Cluster.MilvusClient.Insert(h.ctx, &milvuspb.InsertRequest{
		CollectionName: h.source, PartitionName: partition, NumRows: uint32(n), FieldsData: historyFields(start, start, n),
	})))
}

func (h *historyFixture) upsert(key, score int64) {
	h.Require().NoError(merr.CheckRPCCall(h.Cluster.MilvusClient.Upsert(h.ctx, &milvuspb.UpsertRequest{
		CollectionName: h.source, NumRows: 1, FieldsData: historyFields(key, score, 1),
	})))
	h.updates[key] = score
}

func (h *historyFixture) flush(name string) {
	resp, err := h.Cluster.MilvusClient.Flush(h.ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	h.Require().NoError(merr.CheckRPCCall(resp, err))
	h.WaitForFlush(h.ctx, resp.GetCollSegIDs()[name].GetData(), resp.GetCollFlushTs()[name], "", name)
}

func (h *historyFixture) createRequest() *milvuspb.CreateMaterializedViewRequest {
	return &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: h.target, Query: &milvuspb.MaterializedViewQuery{
		CollectionName: h.source, Filter: "score >= 5", OutputFields: []string{integration.Int64Field, integration.FloatVecField},
	}}
}

func (h *historyFixture) create() int64 {
	r, err := h.Cluster.MilvusClient.CreateMaterializedView(h.ctx, h.createRequest())
	h.Require().NoError(merr.CheckRPCCall(r, err))
	h.Require().Positive(r.GetMaterializedViewId())
	return r.GetMaterializedViewId()
}

func (h *historyFixture) load() {
	client := h.Cluster.MilvusClient
	h.Require().NoError(merr.CheckRPCCall(client.CreateIndex(h.ctx, &milvuspb.CreateIndexRequest{
		CollectionName: h.target, FieldName: integration.FloatVecField, ExtraParams: integration.ConstructIndexParam(4, integration.IndexFaissIDMap, metric.L2),
	})))
	h.WaitForIndexBuilt(h.ctx, h.target, integration.FloatVecField)
	h.Require().NoError(merr.CheckRPCCall(client.LoadCollection(h.ctx, &milvuspb.LoadCollectionRequest{CollectionName: h.target})))
	h.WaitForLoad(h.ctx, h.target)
}

func (h *historyFixture) assertRows(expected []int64, sealedOnly bool, partitions ...string) {
	req := &milvuspb.QueryRequest{
		CollectionName: h.target, PartitionNames: partitions, Expr: integration.Int64Field + " >= 0", ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		OutputFields: []string{integration.Int64Field, integration.FloatVecField},
	}
	if sealedOnly {
		req.QueryParams = []*commonpb.KeyValuePair{{Key: "ignore_growing", Value: "true"}}
	}
	r, err := h.Cluster.MilvusClient.Query(h.ctx, req)
	h.Require().NoError(merr.CheckRPCCall(r, err))
	h.Require().Len(r.FieldsData, 2)
	var ids []int64
	var vectors []float32
	for _, field := range r.FieldsData {
		switch field.FieldName {
		case integration.Int64Field:
			ids = field.GetScalars().GetLongData().Data
		case integration.FloatVecField:
			vectors = field.GetVectors().GetFloatVector().Data
		default:
			h.FailNow("unexpected projected field", field.FieldName)
		}
	}
	h.Require().ElementsMatch(expected, ids)
	h.Require().Len(vectors, 4*len(ids))
	for i, id := range ids {
		h.Equal(float32(id), vectors[i*4])
		score, updated := h.updates[id]
		if !updated {
			score = id
		}
		h.Equal(float32(score), vectors[i*4+1])
	}
}

func (s *WriteSuite) TestHistoryQuery() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 4*time.Minute)
	defer cancel()
	h := s.history(ctx)
	client := s.Cluster.MilvusClient
	defer client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: h.source})
	h.insert("", 12, 3)
	s.Require().NoError(merr.CheckRPCCall(client.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: h.source, Expr: integration.Int64Field + " in [7,21]"})))
	h.upsert(8, 1)
	h.upsert(2, 60)
	h.upsert(9, 77)
	id := h.create()
	s.Equal(id, h.create())
	conflict := h.createRequest()
	conflict.Query.Filter = "score < 5"
	s.Require().Error(merr.CheckRPCCall(client.CreateMaterializedView(ctx, conflict)))
	desc, err := client.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: h.target})
	s.Require().NoError(merr.CheckRPCCall(desc, err))
	for _, f := range desc.GetSchema().GetFields() {
		s.NotEqual("score", f.Name)
	}
	h.load()
	expected := []int64{2, 5, 6, 9, 10, 11, 12, 13, 14, 20, 22, 23, 24}
	h.assertRows(expected, false)
	h.assertRows(expected, true)
	h.assertRows([]int64{20, 22, 23, 24}, true, "archive")
	loaded, err := client.ShowCollections(ctx, &milvuspb.ShowCollectionsRequest{Type: milvuspb.ShowType_InMemory})
	s.Require().NoError(merr.CheckRPCCall(loaded, err))
	s.Contains(loaded.CollectionNames, h.target)
	s.NotContains(loaded.CollectionNames, h.source)
	h.upsert(6, 0)
	h.insert("", 30, 1)
	h.assertRows([]int64{2, 5, 9, 10, 11, 12, 13, 14, 20, 22, 23, 24, 30}, false)
}

// Wait for a client deadline with a live target catalog and no available
// worker. A successful duplicate would expose a partially populated target.
func (h *historyFixture) pending() int64 {
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()
	client := h.Cluster.MilvusClient
	r, err := client.CreateMaterializedView(ctx, h.createRequest())
	h.Require().Error(merr.CheckRPCCall(r, err))
	h.Require().ErrorIs(ctx.Err(), context.DeadlineExceeded)
	var id int64
	h.Require().Eventually(func() bool {
		desc, err := client.DescribeCollection(h.ctx, &milvuspb.DescribeCollectionRequest{CollectionName: h.target})
		if merr.CheckRPCCall(desc, err) != nil || desc.CollectionType != milvuspb.CollectionType_MaterializedView {
			return false
		}
		id = desc.CollectionID
		return id > 0
	}, 30*time.Second, 200*time.Millisecond)
	return id
}

func (s *WriteSuite) TestPendingHistoryRecovery() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 5*time.Minute)
	defer cancel()
	h := s.history(ctx)
	c := s.Cluster
	client := c.MilvusClient
	defer client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: h.source})
	cascade := s.history(ctx)
	c.DefaultDataNode().Stop()
	cascade.pending()
	s.Require().NoError(merr.CheckRPCCall(client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: cascade.source})))
	exists, err := client.HasCollection(ctx, &milvuspb.HasCollectionRequest{CollectionName: cascade.target})
	s.Require().NoError(merr.CheckRPCCall(exists, err))
	s.False(exists.GetValue())
	canceled := h.pending()
	s.Require().NoError(merr.CheckRPCCall(client.DropMaterializedView(ctx, &milvuspb.DropMaterializedViewRequest{MaterializedViewName: h.target})))
	id := h.pending()
	s.NotEqual(canceled, id)
	s.Equal(id, h.pending())
	s.Require().ErrorIs(merr.CheckRPCCall(c.MixCoordClient.LoadCollection(ctx, &querypb.LoadCollectionRequest{CollectionID: id})), merr.ErrServiceNotReady)
	parts, err := client.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: h.target})
	s.Require().NoError(merr.CheckRPCCall(parts, err))
	s.Require().ErrorIs(merr.CheckRPCCall(c.MixCoordClient.LoadPartitions(ctx, &querypb.LoadPartitionsRequest{CollectionID: id, PartitionIDs: parts.PartitionIDs})), merr.ErrServiceNotReady)

	// The online suffix is independent of historical work. Neither of these
	// keys may reappear when their pre-cut segment is published.
	h.upsert(6, 0)
	s.Require().NoError(merr.CheckRPCCall(client.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: h.source, Expr: integration.Int64Field + " in [7]"})))
	h.insert("", 30, 2)
	h.flush(h.target)
	s.Require().NoError(merr.CheckRPCCall(client.DropPartition(ctx, &milvuspb.DropPartitionRequest{CollectionName: h.source, PartitionName: "archive"})))
	c.DefaultMixCoord().Stop()
	c.AddMixCoord()
	s.Require().Equal(id, h.pending())
	c.AddDataNode()
	s.Require().Equal(id, h.create())
	h.load()
	h.assertRows([]int64{5, 8, 9, 10, 11, 30, 31}, false)
	h.assertRows([]int64{5, 8, 9, 10, 11, 30, 31}, true)
	h.upsert(10, 0)
	h.insert("", 32, 1)
	h.assertRows([]int64{5, 8, 9, 11, 30, 31, 32}, false)
}
