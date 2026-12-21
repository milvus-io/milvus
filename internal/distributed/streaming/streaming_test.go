package streaming_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/adaptor"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/options"
	pulsar2 "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/pulsar"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var vChannels = []string{
	"by-dev-rootcoord-dml_4",
	"by-dev-rootcoord-dml_5",
}

var collectionName = "test"

func TestMain(m *testing.M) {
	paramtable.Init()
	m.Run()
}

func TestResolvePChannelInfo(t *testing.T) {
	previous := streaming.WAL()
	t.Cleanup(func() { streaming.SetWALForTest(previous) })

	t.Run("supported", func(t *testing.T) {
		streaming.SetupNoopWALForTest()
		info, err := streaming.ResolvePChannelInfo(context.Background(), vChannels[0])
		if err != nil {
			t.Fatalf("resolve pchannel info: %v", err)
		}
		if info.Name != funcutil.ToPhysicalChannel(vChannels[0]) || info.Term != 1 {
			t.Fatalf("unexpected pchannel info: %+v", info)
		}
	})

	t.Run("unsupported", func(t *testing.T) {
		streaming.SetWALForTest(&struct{ streaming.WALAccesser }{})
		_, err := streaming.ResolvePChannelInfo(context.Background(), vChannels[0])
		if err == nil {
			t.Fatal("expected unsupported resolver error")
		}
	})
}

func TestWaitForPChannelInfoSupport(t *testing.T) {
	previous := streaming.WAL()
	t.Cleanup(func() { streaming.SetWALForTest(previous) })
	streaming.SetWALForTest(&struct{ streaming.WALAccesser }{})
	if _, err := streaming.WaitForPChannelInfo(t.Context(), nil, nil); err != nil {
		t.Fatalf("no channels should require no discovery: %v", err)
	}
	if _, err := streaming.WaitForPChannelInfo(t.Context(), vChannels, nil); err == nil {
		t.Fatal("expected unsupported waiter error")
	}

	streaming.SetupNoopWALForTest()
	infos, err := streaming.WaitForPChannelInfo(t.Context(), vChannels, nil)
	if err != nil || len(infos) != len(vChannels) || infos[vChannels[0]].Term != 1 {
		t.Fatalf("unexpected writer assignments: %v, %v", infos, err)
	}
}

func TestReplicate(t *testing.T) {
	t.Skip("cat not running without streaming service at background")

	streaming.Init()
	defer streaming.Release()

	pchannels1 := make([]string, 0, len(vChannels))
	pchannels2 := make([]string, 0, len(vChannels))
	for idx := 0; idx < 16; idx++ {
		pchannels1 = append(pchannels1, fmt.Sprintf("primary-rootcoord-dml_%d", idx))
		pchannels2 = append(pchannels2, fmt.Sprintf("by-dev-rootcoord-dml_%d", idx))
	}

	ctx := context.Background()
	err := streaming.WAL().Replicate().UpdateReplicateConfiguration(ctx, &milvuspb.UpdateReplicateConfigurationRequest{
		ReplicateConfiguration: &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{
					ClusterId: "primary",
					ConnectionParam: &commonpb.ConnectionParam{
						Uri:   "localhost:19530",
						Token: "test-token",
					},
					Pchannels: pchannels1,
				},
				{
					ClusterId: "by-dev",
					ConnectionParam: &commonpb.ConnectionParam{
						Uri:   "localhost:19531",
						Token: "test-token",
					},
					Pchannels: pchannels2,
				},
			},
			CrossClusterTopology: []*commonpb.CrossClusterTopology{
				{
					SourceClusterId: "primary",
					TargetClusterId: "by-dev",
				},
			},
		},
	})
	if err != nil {
		panic(err)
	}
}

func TestReplicateCreateCollection(t *testing.T) {
	t.Skip("cat not running without streaming service at background")
	streaming.Init()
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "ID", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "Vector", DataType: schemapb.DataType_FloatVector},
		},
	}
	schemaBytes, err := proto.Marshal(schema)
	if err != nil {
		panic(err)
	}

	msg := message.NewCreateCollectionMessageBuilderV1().
		WithHeader(&message.CreateCollectionMessageHeader{
			CollectionId: 1,
			PartitionIds: []int64{2},
		}).
		WithBody(&msgpb.CreateCollectionRequest{
			CollectionID:   1,
			CollectionName: collectionName,
			PartitionName:  "partition",
			PhysicalChannelNames: []string{
				"primary-rootcoord-dml_0",
				"primary-rootcoord-dml_1",
			},
			VirtualChannelNames: []string{
				"primary-rootcoord-dml_0_1v0",
				"primary-rootcoord-dml_1_1v1",
			},
			Schema: schemaBytes,
		}).
		WithBroadcast([]string{"primary-rootcoord-dml_0_1v0", "primary-rootcoord-dml_1_1v1"}).
		MustBuildBroadcast()
	msgs := msg.WithBroadcastID(100).SplitIntoMutableMessage()
	for _, msg := range msgs {
		immutableMsg := msg.WithLastConfirmedUseMessageID().WithTimeTick(1).IntoImmutableMessage(pulsar2.NewPulsarID(
			pulsar.NewMessageID(1, 2, 3, 4),
		))
		_, err := streaming.WAL().Replicate().Append(context.Background(), message.MustNewReplicateMessage("primary", immutableMsg.IntoImmutableMessageProto()))
		if err != nil {
			panic(err)
		}
	}
}

func TestStreamingProduce(t *testing.T) {
	t.Skip("cat not running without streaming service at background")
	streaming.Init()
	defer streaming.Release()

	for _, vChannel := range vChannels {
		msg, _ := message.NewCreateCollectionMessageBuilderV1().
			WithHeader(&message.CreateCollectionMessageHeader{
				CollectionId: 1,
				PartitionIds: []int64{1, 2, 3},
			}).
			WithBody(&msgpb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgType:   commonpb.MsgType_CreateCollection,
					Timestamp: 1,
				},
				CollectionID:   1,
				CollectionName: collectionName,
			}).
			WithVChannel(vChannel).
			BuildMutable()
		resp, err := streaming.WAL().RawAppend(context.Background(), msg)
		t.Logf("CreateCollection: %+v\t%+v\n", resp, err)
	}

	for i := 0; i < 500; i++ {
		time.Sleep(time.Millisecond * 1)
		msg, _ := message.NewInsertMessageBuilderV1().
			WithHeader(&message.InsertMessageHeader{
				CollectionId: 1,
			}).
			WithBody(&msgpb.InsertRequest{
				CollectionID: 1,
			}).
			WithVChannel(vChannels[0]).
			BuildMutable()
		resp, err := streaming.WAL().RawAppend(context.Background(), msg)
		t.Logf("Insert: %+v\t%+v\n", resp, err)
	}

	for i := 0; i < 500; i++ {
		time.Sleep(time.Millisecond * 1)
		msgs := make([]message.MutableMessage, 0)
		for j := 0; j < 5; j++ {
			msg, _ := message.NewInsertMessageBuilderV1().
				WithHeader(&message.InsertMessageHeader{
					CollectionId: 1,
				}).
				WithBody(&msgpb.InsertRequest{
					CollectionID: 1,
				}).
				WithVChannel(vChannels[0]).
				BuildMutable()
			msgs = append(msgs, msg)
		}
		err := streaming.WAL().AppendMessages(context.Background(), msgs...).UnwrapFirstError()
		if err != nil {
			t.Errorf("txn failed: %v", err)
		}
	}

	for _, vChannel := range vChannels {
		msg, _ := message.NewDropCollectionMessageBuilderV1().
			WithHeader(&message.DropCollectionMessageHeader{
				CollectionId: 1,
			}).
			WithBody(&msgpb.DropCollectionRequest{
				CollectionID: 1,
			}).
			WithVChannel(vChannel).
			BuildMutable()
		resp, err := streaming.WAL().RawAppend(context.Background(), msg)
		t.Logf("DropCollection: %+v\t%+v\n", resp, err)
	}
}

func TestStreamingConsume(t *testing.T) {
	t.Skip("cat not running without streaming service at background")
	streaming.Init()
	defer streaming.Release()
	ch := make(adaptor.ChanMessageHandler, 10)
	s := streaming.WAL().Read(context.Background(), streaming.ReadOption{
		VChannel:       vChannels[0],
		DeliverPolicy:  options.DeliverPolicyAll(),
		MessageHandler: ch,
	})
	defer func() {
		s.Close()
	}()

	idx := 0
	for {
		time.Sleep(10 * time.Millisecond)
		select {
		case msg := <-ch:
			t.Logf("msgID=%+v, msgType=%+v, tt=%d, lca=%+v, body=%s, idx=%d\n",
				msg.MessageID(),
				msg.MessageType(),
				msg.TimeTick(),
				msg.LastConfirmedMessageID(),
				string(msg.Payload()),
				idx,
			)
		case <-time.After(10 * time.Second):
			return
		}
		idx++
	}
}
