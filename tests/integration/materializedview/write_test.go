package materializedview

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	mv "github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration"
	"github.com/milvus-io/milvus/tests/integration/cluster/process"
)

type WriteSuite struct{ integration.MiniClusterSuite }

func TestMaterializedViewWrites(t *testing.T) { suite.Run(t, new(WriteSuite)) }

// DDL enters at the WAL boundary of the write workstream. User inserts go
// through Proxy; assertions read the actual DataCoord output after target Flush.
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
	parts, err := c.MilvusClient.ShowPartitions(ctx, &milvuspb.ShowPartitionsRequest{CollectionName: name})
	s.Require().NoError(merr.CheckRPCCall(parts, err))
	s.Require().Len(parts.PartitionIDs, 1)
	vc := desc.VirtualChannelNames[0]
	write := func(start int64, n int) {
		result, err := c.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, NumRows: uint32(n), FieldsData: []*schemapb.FieldData{integration.NewInt64FieldDataWithStart(integration.Int64Field, n, start), integration.NewFloatVectorFieldData(integration.FloatVecField, n, 4), integration.NewInt64FieldDataWithStart("score", n, start)}})
		s.Require().NoError(merr.CheckRPCCall(result, err))
	}
	write(100, 1) // A matching row before the create boundary.
	ids, err := c.MixCoordClient.AllocID(ctx, &rootcoordpb.AllocIDRequest{Count: 4})
	s.Require().NoError(merr.CheckRPCCall(ids, err))
	channel := func(targetID int64) string {
		p, _, n, err := funcutil.ParseVChannel(vc)
		s.Require().NoError(err)
		return funcutil.GetVirtualChannel(p, targetID, n)
	}
	appendWAL := func(msg message.MutableMessage) *types.AppendResult {
		var ch *streamingpb.PChannelMeta
		s.Require().Eventually(func() bool {
			res, err := c.EtcdCli.Get(ctx, c.RootPath()+"/meta/streamingcoord-meta/pchannel/", clientv3.WithPrefix())
			if err != nil {
				return false
			}
			for _, kv := range res.Kvs {
				var p streamingpb.PChannelMeta
				if proto.Unmarshal(kv.Value, &p) == nil && p.GetChannel().GetName() == funcutil.ToPhysicalChannel(vc) && p.State == streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED {
					ch = &p
					return true
				}
			}
			return false
		}, time.Minute, 100*time.Millisecond)
		conn, err := process.DailGRPClient(ctx, ch.Node.Address, c.RootPath(), ch.Node.ServerId)
		s.Require().NoError(err)
		defer conn.Close()
		prod, err := producer.CreateProducer(ctx, &producer.ProducerOptions{Assignment: &types.PChannelInfoAssigned{Channel: types.NewPChannelInfoFromProto(ch.Channel), Node: types.StreamingNodeInfo{ServerID: ch.Node.ServerId, Address: ch.Node.Address}}}, streamingpb.NewStreamingNodeHandlerServiceClient(conn))
		s.Require().NoError(err)
		defer prod.Close()
		result, err := prod.Append(ctx, msg)
		s.Require().NoError(err)
		return result
	}
	for i, expr := range []string{"score >= 5", "score < 0"} {
		id := ids.ID + int64(i*2)
		partition := id + 1
		target := proto.CloneOf(desc.Schema)
		target.Fields = slices.DeleteFunc(target.Fields, func(f *schemapb.FieldSchema) bool { return f.Name == "score" })
		target.Name = name + string(rune('A'+i))
		info := &etcdpb.MaterializedViewInfo{Schema: target, QueryDefinition: &mv.QueryDefinition{Filter: expr, OutputFields: []string{integration.Int64Field, integration.FloatVecField}}, Meta: &etcdpb.MaterializedViewMeta{MaterializedViewId: id, MaterializedViewName: target.Name, DbId: desc.DbId, Partitions: []*etcdpb.PartitionInfo{{PartitionID: partition, PartitionName: "_default"}}, SourceBinding: &mv.SourceBinding{SourceCollectionId: desc.CollectionID, SourceFieldIds: map[string]int64{}}, Partitioning: &mv.MaterializedViewPartitioning{Strategy: &mv.MaterializedViewPartitioning_InheritSource{InheritSource: &mv.InheritedPartitions{Pairs: []*mv.InheritedPartitionPair{{SourcePartitionId: parts.PartitionIDs[0], TargetPartitionId: partition}}}}}}}
		for _, f := range desc.Schema.Fields {
			info.Meta.SourceBinding.SourceFieldIds[f.Name] = f.FieldID
		}
		appendWAL(message.NewCreateMaterializedViewMessageBuilderV1().WithVChannel(vc).WithHeader(&message.CreateMaterializedViewMessageHeader{DbId: desc.DbId, MaterializedViewId: id}).WithBody(&message.CreateMaterializedViewMessageBody{MaterializedViewInfo: info}).MustBuildMutable())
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
	assertRows := func(id int64, n int64) {
		s.Require().Eventually(func() bool {
			fs, err := c.MixCoordClient.GetFlushedSegments(ctx, &datapb.GetFlushedSegmentsRequest{CollectionID: id, PartitionID: id + 1})
			if merr.CheckRPCCall(fs, err) != nil {
				return false
			}
			if len(fs.Segments) == 0 {
				return n == 0
			}
			si, err := c.MixCoordClient.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{SegmentIDs: fs.Segments})
			if merr.CheckRPCCall(si, err) != nil {
				return false
			}
			var count int64
			for _, seg := range si.Infos {
				if seg.InsertChannel != channel(id) || seg.PartitionID != id+1 {
					return false
				}
				if seg.GetLevel() != datapb.SegmentLevel_L0 {
					count += seg.NumOfRows
				}
			}
			return count == n
		}, time.Minute, 200*time.Millisecond)
	}
	write(0, 10)
	flush(ids.ID)
	flush(ids.ID + 2)
	assertRows(ids.ID, 5)
	for _, sn := range c.GetAllStreamingNodes() {
		sn.Stop()
	}
	c.AddStreamingNode()
	write(10, 2)
	flush(ids.ID)
	assertRows(ids.ID, 7)
	assertRows(ids.ID+2, 0)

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
	flush(ids.ID)
	assertRows(ids.ID, 9)
	s.Require().Eventually(func() bool {
		fs, err := c.MixCoordClient.GetFlushedSegments(ctx, &datapb.GetFlushedSegmentsRequest{CollectionID: ids.ID, PartitionID: -1})
		if merr.CheckRPCCall(fs, err) != nil || len(fs.Segments) == 0 {
			return false
		}
		si, err := c.MixCoordClient.GetSegmentInfo(ctx, &datapb.GetSegmentInfoRequest{SegmentIDs: fs.Segments})
		if merr.CheckRPCCall(si, err) != nil {
			return false
		}
		var rows int64
		for _, seg := range si.Infos {
			if seg.GetLevel() == datapb.SegmentLevel_L0 && seg.InsertChannel == channel(ids.ID) {
				for _, f := range seg.Deltalogs {
					for _, b := range f.Binlogs {
						rows += b.EntriesNum
					}
				}
			}
		}
		return rows == 5
	}, time.Minute, 200*time.Millisecond)
	appendWAL(message.NewDropMaterializedViewMessageBuilderV1().WithVChannel(vc).
		WithHeader(&message.DropMaterializedViewMessageHeader{MaterializedViewId: ids.ID, DbId: desc.DbId}).
		WithBody(&message.DropMaterializedViewMessageBody{}).MustBuildMutable())
	write(20, 1)
	flush(ids.ID + 2)
	assertRows(ids.ID+2, 0)
}
