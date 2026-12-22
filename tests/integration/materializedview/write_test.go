package materializedview

import (
	"context"
	"path"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster"
	"github.com/milvus-io/milvus/tests/integration/cluster/process"
)

type WriteSuite struct{ integration.MiniClusterSuite }

func TestMaterializedViewWrites(t *testing.T) {
	s := new(WriteSuite)
	s.WithClusterOptions(cluster.WithMetricsPorts())
	suite.Run(t, s)
}

// Public DDL and user writes go through Proxy. Check the durable DataCoord output after target Flush.
func (s *WriteSuite) TestOnlineFlushAfterRestart() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c := s.Cluster
	name := "events_" + funcutil.GenRandomStr()
	schema := integration.ConstructSchema(name, 4, false)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{Name: "score", DataType: schemapb.DataType_Int64})
	bytes, err := proto.Marshal(schema)
	s.Require().NoError(err)
	resp, err := c.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: name, Schema: bytes, ShardsNum: 1})
	s.Require().NoError(merr.CheckRPCCall(resp, err))
	desc, err := c.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(desc, err))
	s.Equal(milvuspb.CollectionType_Normal, desc.CollectionType)
	parts, err := c.MilvusClient.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(parts, err))
	s.Require().Len(parts.PartitionIDs, 1)
	vc := desc.VirtualChannelNames[0]
	write := func(start int64, n int) {
		result, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, NumRows: uint32(n), FieldsData: []*schemapb.FieldData{integration.NewInt64FieldDataWithStart(integration.Int64Field, n, start), integration.NewFloatVectorFieldData(integration.FloatVecField, n, 4), integration.NewInt64FieldDataWithStart("score", n, start)}})
		s.Require().NoError(merr.CheckRPCCall(result, err))
	}
	write(100, 1) // A matching row before the create boundary.
	// Leave both the growing segment and an unflushed delete for Create.
	s.Require().NoError(merr.CheckRPCCall(c.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{
		CollectionName: name, Expr: integration.Int64Field + " in [101]",
	})))
	channel := func(targetID int64) string {
		p, _, n, err := funcutil.ParseVChannel(vc)
		s.Require().NoError(err)
		return funcutil.GetVirtualChannel(p, targetID, n)
	}
	appendWAL := func(msg message.MutableMessage) *types.AppendResult {
		session := sessionutil.NewSessionWithEtcd(ctx, path.Join(c.RootPath(), "meta"), c.EtcdCli)
		var assigned types.PChannelInfoAssigned
		s.Require().Eventually(func() bool {
			nodes, _, err := session.GetSessions(ctx, typeutil.StreamingNodeRole)
			if err != nil {
				return false
			}
			writers := make(discoverer.WALWriters)
			for _, node := range nodes {
				writers.Observe(&node.SessionRaw)
			}
			writer, ok := writers[funcutil.ToPhysicalChannel(vc)]
			if !ok || writer.Session == nil || writer.Session.Address == "" {
				return false
			}
			assigned = writer.Assignment()
			return true
		}, time.Minute, 100*time.Millisecond)
		conn, err := process.DailGRPClient(ctx, assigned.Node.Address, c.RootPath(), assigned.Node.ServerID)
		s.Require().NoError(err)
		defer conn.Close()
		prod, err := producer.CreateProducer(ctx, &producer.ProducerOptions{Assignment: &assigned}, streamingpb.NewStreamingNodeHandlerServiceClient(conn))
		s.Require().NoError(err)
		defer prod.Close()
		result, err := prod.Append(ctx, msg)
		s.Require().NoError(err)
		return result
	}
	var ids []int64
	partitions := make(map[int64]int64)
	targetNames := []string{name + "A", name + "B"}
	for i, expr := range []string{"score >= 5", "score < 0"} {
		req := &milvuspb.CreateMaterializedViewRequest{MaterializedViewName: targetNames[i], Query: &milvuspb.MaterializedViewQuery{
			CollectionName: name, Filter: expr, OutputFields: []string{integration.Int64Field, integration.FloatVecField},
		}}
		created, err := c.MilvusClient.CreateMaterializedView(ctx, req)
		s.Require().NoError(merr.CheckRPCCall(created, err))
		if i == 0 {
			// The first Create ACK must already cover the source prefix.
			fs, err := c.MixCoordClient.GetFlushedSegments(ctx, &datapb.GetFlushedSegmentsRequest{CollectionID: desc.CollectionID, PartitionID: -1})
			s.Require().NoError(merr.CheckRPCCall(fs, err))
			si, err := c.MixCoordClient.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{SegmentIDs: fs.Segments})
			s.Require().NoError(merr.CheckRPCCall(si, err))
			var levels []datapb.SegmentLevel
			for _, seg := range si.Infos {
				s.Require().Equal(vc, seg.InsertChannel)
				levels = append(levels, seg.Level)
			}
			s.Require().ElementsMatch([]datapb.SegmentLevel{datapb.SegmentLevel_L0, datapb.SegmentLevel_L1}, levels)
		}
		id := created.MaterializedViewId
		again, err := c.MilvusClient.CreateMaterializedView(ctx, req)
		s.Require().NoError(merr.CheckRPCCall(again, err))
		s.Equal(id, again.MaterializedViewId)
		target, err := c.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{CollectionName: targetNames[i]})
		s.Require().NoError(merr.CheckRPCCall(target, err))
		s.Equal(milvuspb.CollectionType_MaterializedView, target.CollectionType)
		s.Equal(id, target.CollectionID)
		s.Equal([]string{channel(id)}, target.VirtualChannelNames)
		targetParts, err := c.MilvusClient.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: targetNames[i]})
		s.Require().NoError(merr.CheckRPCCall(targetParts, err))
		s.Require().Len(targetParts.PartitionIDs, 1)
		partitions[id] = targetParts.PartitionIDs[0]
		s.NotEqual(parts.PartitionIDs[0], partitions[id])
		ids = append(ids, id)
	}
	flush := func(id int64) {
		result := appendWAL(message.NewManualFlushMessageBuilderV2().WithVChannel(channel(id)).WithHeader(&message.ManualFlushMessageHeader{CollectionId: id}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable())
		// Even a target with zero output must durably consume this boundary.
		key := c.RootPath() + "/meta/streamingnode-meta/wal/" + funcutil.ToPhysicalChannel(vc) + "/vchannel/" + channel(id)
		s.Require().Eventually(func() bool {
			r, err := c.EtcdCli.Get(ctx, key)
			if err != nil || len(r.Kvs) != 1 {
				return false
			}
			var meta streamingpb.VChannelMeta
			return proto.Unmarshal(r.Kvs[0].Value, &meta) == nil && meta.GetMaterializedView().GetSourceCollectionId() == desc.CollectionID && meta.TransformMaterializedTimeTick >= result.TimeTick
		}, time.Minute, 200*time.Millisecond)
	}
	mixCoord := c.MixCoordClient
	assertRows := func(id int64, n int64) {
		s.Require().Eventually(func() bool {
			fs, err := mixCoord.GetFlushedSegments(ctx, &datapb.GetFlushedSegmentsRequest{CollectionID: id, PartitionID: partitions[id]})
			if merr.CheckRPCCall(fs, err) != nil {
				return false
			}
			if len(fs.Segments) == 0 {
				return n == 0
			}
			si, err := mixCoord.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{SegmentIDs: fs.Segments})
			if merr.CheckRPCCall(si, err) != nil {
				return false
			}
			var count int64
			for _, seg := range si.Infos {
				if seg.InsertChannel != channel(id) || seg.PartitionID != partitions[id] {
					return false
				}
				if seg.GetLevel() != datapb.SegmentLevel_L0 {
					count += seg.NumOfRows
				}
			}
			return count == n
		}, time.Minute, 200*time.Millisecond)
	}
	assertRows(ids[0], 1)
	assertRows(ids[1], 0)
	// Reissue public DDL after rebuilding the name and dependency indexes from the catalog.
	c.DefaultMixCoord().Stop()
	mixCoord = c.AddMixCoord().MustGetClient(ctx)
	recovered, err := c.MilvusClient.CreateMaterializedView(ctx, &milvuspb.CreateMaterializedViewRequest{
		MaterializedViewName: targetNames[0],
		Query:                &milvuspb.MaterializedViewQuery{CollectionName: name, Filter: "score >= 5", OutputFields: []string{integration.Int64Field, integration.FloatVecField}},
	})
	s.Require().NoError(merr.CheckRPCCall(recovered, err))
	s.Equal(ids[0], recovered.MaterializedViewId)
	write(0, 10)
	flush(ids[0])
	flush(ids[1])
	assertRows(ids[0], 6)
	for _, sn := range c.GetAllStreamingNodes() {
		sn.Stop()
	}
	c.AddStreamingNode()
	write(10, 2)
	flush(ids[0])
	assertRows(ids[0], 8)
	assertRows(ids[1], 0)

	// Exercise all four membership transitions on existing source keys.
	for _, change := range []struct{ key, score int64 }{{10, 9}, {11, 2}, {1, 6}, {2, 1}} {
		upsert, err := c.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
			CollectionName: name, NumRows: 1, FieldsData: []*schemapb.FieldData{
				integration.NewInt64FieldDataWithStart(integration.Int64Field, 1, change.key),
				integration.NewFloatVectorFieldData(integration.FloatVecField, 1, 4),
				integration.NewInt64FieldDataWithStart("score", 1, change.score),
			},
		})
		s.Require().NoError(merr.CheckRPCCall(upsert, err))
	}
	deleted, err := c.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: integration.Int64Field + " in [11]"})
	s.Require().NoError(merr.CheckRPCCall(deleted, err))
	flush(ids[0])
	assertRows(ids[0], 10)
	s.Require().Eventually(func() bool {
		fs, err := mixCoord.GetFlushedSegments(ctx, &datapb.GetFlushedSegmentsRequest{CollectionID: ids[0], PartitionID: -1})
		if merr.CheckRPCCall(fs, err) != nil || len(fs.Segments) == 0 {
			return false
		}
		si, err := mixCoord.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{SegmentIDs: fs.Segments})
		if merr.CheckRPCCall(si, err) != nil {
			return false
		}
		var rows int64
		for _, seg := range si.Infos {
			if seg.GetLevel() == datapb.SegmentLevel_L0 && seg.InsertChannel == channel(ids[0]) {
				for _, f := range seg.Deltalogs {
					for _, b := range f.Binlogs {
						rows += b.EntriesNum
					}
				}
			}
		}
		return rows == 5
	}, time.Minute, 200*time.Millisecond)
	for range 2 {
		dropped, err := c.MilvusClient.DropMaterializedView(ctx, &milvuspb.DropMaterializedViewRequest{MaterializedViewName: targetNames[0]})
		s.Require().NoError(merr.CheckRPCCall(dropped, err))
	}
	write(20, 1)
	flush(ids[1])
	assertRows(ids[1], 0)
	dropped, err := c.MilvusClient.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(dropped, err))
	exists, err := c.MilvusClient.HasCollection(ctx, &milvuspb.HasCollectionRequest{CollectionName: targetNames[1]})
	s.Require().NoError(merr.CheckRPCCall(exists, err))
	s.False(exists.Value)
}

// LoadPartitions carries IDs resolved at Proxy before QueryCoord takes the DDL
// lock. Recreating the same partition name must not revive an old ID.
func (s *WriteSuite) TestDropInheritedLoadedPartition() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client := s.Cluster.MilvusClient
	source := "partition_" + funcutil.GenRandomStr()
	target := source + "_mv"
	schema, err := proto.Marshal(integration.ConstructSchema(source, 4, false))
	s.Require().NoError(err)
	s.Require().NoError(merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{CollectionName: source, Schema: schema, ShardsNum: 1})))
	defer client.DropCollection(ctx, &milvuspb.DropCollectionRequest{CollectionName: source})
	const name = "victim"
	part := &milvuspb.CreatePartitionRequest{CollectionName: source, PartitionName: name}
	s.Require().NoError(merr.CheckRPCCall(client.CreatePartition(ctx, part)))
	mv, err := client.CreateMaterializedView(ctx, &milvuspb.CreateMaterializedViewRequest{
		MaterializedViewName: target,
		Query: &milvuspb.MaterializedViewQuery{
			CollectionName: source, OutputFields: []string{integration.Int64Field, integration.FloatVecField},
		},
	})
	s.Require().NoError(merr.CheckRPCCall(mv, err))
	targetPartitionID := func() int64 {
		parts, err := client.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: target})
		s.Require().NoError(merr.CheckRPCCall(parts, err))
		i := slices.Index(parts.PartitionNames, name)
		s.Require().NotEqual(-1, i)
		return parts.PartitionIDs[i]
	}
	oldID := targetPartitionID()
	index := &milvuspb.CreateIndexRequest{
		CollectionName: target, FieldName: integration.FloatVecField,
		ExtraParams: integration.ConstructIndexParam(4, integration.IndexFaissIDMap, metric.L2),
	}
	s.Require().NoError(merr.CheckRPCCall(client.CreateIndex(ctx, index)))
	load := &milvuspb.LoadPartitionsRequest{CollectionName: target, PartitionNames: []string{name}}
	s.Require().NoError(merr.CheckRPCCall(client.LoadPartitions(ctx, load)))
	drop := &milvuspb.DropPartitionRequest{CollectionName: source, PartitionName: name}
	s.Require().ErrorContains(merr.CheckRPCCall(client.DropPartition(ctx, drop)), target+"."+name)
	s.Require().Equal(oldID, targetPartitionID())
	s.Require().NoError(merr.CheckRPCCall(client.ReleasePartitions(ctx, &milvuspb.ReleasePartitionsRequest{CollectionName: target, PartitionNames: []string{name}})))
	s.Require().NoError(merr.CheckRPCCall(client.DropPartition(ctx, drop)))
	s.Require().NoError(merr.CheckRPCCall(client.CreatePartition(ctx, part)))
	s.Require().NotEqual(oldID, targetPartitionID())
	stale := &querypb.LoadPartitionsRequest{CollectionID: mv.MaterializedViewId, PartitionIDs: []int64{oldID}}
	s.Require().ErrorIs(merr.CheckRPCCall(s.Cluster.MixCoordClient.LoadPartitions(ctx, stale)), merr.ErrPartitionNotFound)
	s.Require().NoError(merr.CheckRPCCall(client.LoadPartitions(ctx, load)))
}
