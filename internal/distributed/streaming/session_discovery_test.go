package streaming

import (
	"context"
	"fmt"
	"net"
	"path"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	streamingcatalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type schemaEndpoint struct {
	streamingpb.UnimplementedStreamingNodeHandlerServiceServer
	name string
}

func (s *schemaEndpoint) GetCollectionSchema(_ context.Context, req *streamingpb.StreamingNodeGetCollectionSchemaRequest) (*streamingpb.StreamingNodeGetCollectionSchemaResponse, error) {
	return &streamingpb.StreamingNodeGetCollectionSchemaResponse{
		Schema: &schemapb.CollectionSchema{Name: s.name, Description: req.GetPchannel().String()},
	}, nil
}

func TestWALSessionDiscoveryWithoutCoordinator(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cli, _ := kvfactory.GetEtcdAndPath()
	namespace := fmt.Sprintf("wal-session-test-%d", time.Now().UnixNano())
	key := &paramtable.Get().EtcdCfg.RootPath
	old := key.SwapTempValue(namespace)
	defer key.SwapTempValue(old)
	root := paramtable.Get().EtcdCfg.MetaRootPath.GetValue()
	t.Cleanup(func() { _, _ = cli.Delete(context.Background(), root+"/", clientv3.WithPrefix()) })
	store := etcdkv.NewEtcdKV(cli, root)
	require.NoError(t, streamingcatalog.NewCataLog(store).SaveCChannel(ctx, &streamingpb.CChannelMeta{Pchannel: "p"}))
	startNode := func(name string, term int64) *sessionutil.Session {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer()
		streamingpb.RegisterStreamingNodeHandlerServiceServer(server, &schemaEndpoint{name: name})
		go server.Serve(listener)
		t.Cleanup(server.Stop)
		node := sessionutil.NewSessionWithEtcd(ctx, root, cli, sessionutil.WithResueNodeID(false))
		require.NoError(t, node.Init(typeutil.StreamingNodeRole, listener.Addr().String(), false))
		node.WAL = &sessionutil.WALRoutes{}
		require.NoError(t, node.Register())
		t.Cleanup(node.Stop)
		require.NoError(t, node.PublishWALRoutes(ctx, map[string]int64{"p": term}))
		return node
	}

	oldOwner := startNode("first", 7)
	defer mockey.Mock(kvfactory.GetEtcdAndPath).Return(cli, root).Build().UnPatch()
	w := newWALAccesser(cli)
	defer w.Close()
	call := func(name string, term int64) {
		resp, err := w.handlerClient.GetCollectionSchema(ctx, &streamingpb.StreamingNodeGetCollectionSchemaRequest{
			Vchannel: "p_1v0", Selector: &streamingpb.StreamingNodeGetCollectionSchemaRequest_CurrentWrite{CurrentWrite: true},
		})
		require.NoError(t, err)
		require.Equal(t, name, resp.Schema.Name)
		require.Equal(t, (&streamingpb.PChannelInfo{Name: "p", Term: term}).String(), resp.Schema.Description)
	}
	// Bound the wait even if ControlChannel regresses to the old discovery stream.
	control := make(chan string, 1)
	go func() { control <- w.ControlChannel() }()
	select {
	case name := <-control:
		require.Equal(t, "p_vcchan", name)
	case <-ctx.Done():
		t.Fatal("catalog binding did not resolve")
	}
	call("first", 7)
	oldOwner.Stop() // Revokes the lease, including all its advertised routes.
	require.Eventually(t, func() bool { _, err := w.ResolvePChannelInfo(ctx, "p_1v0"); return err != nil }, 3*time.Second, 10*time.Millisecond)
	require.Error(t, oldOwner.PublishWALRoutes(ctx, map[string]int64{"p": 7}))
	newOwner := startNode("second", 8)
	call("second", 8)
	// Both local writers may race. Stopping must remain visible and the
	// registration must retain its lease.
	reports := make(chan error, 1)
	go func() { reports <- newOwner.PublishWALRoutes(ctx, map[string]int64{"p": 8}) }()
	require.NoError(t, newOwner.GoingStop())
	require.NoError(t, <-reports)
	require.NoError(t, newOwner.PublishWALRoutes(ctx, map[string]int64{"p": 9}))
	keyPath := fmt.Sprintf("%s/%s-%d", path.Join(root, sessionutil.DefaultServiceRoot), typeutil.StreamingNodeRole, newOwner.ServerID)
	entry, err := cli.Get(ctx, keyPath)
	require.NoError(t, err)
	var record sessionutil.SessionRaw
	require.NoError(t, json.Unmarshal(entry.Kvs[0].Value, &record))
	require.True(t, record.Stopping)
	require.Equal(t, int64(*newOwner.LeaseID), entry.Kvs[0].Lease)
	require.Eventually(t, func() bool { _, err := w.ResolvePChannelInfo(ctx, "p_1v0"); return err != nil }, 3*time.Second, 10*time.Millisecond)
	coord, err := cli.Get(ctx, path.Join(root, sessionutil.DefaultServiceRoot, typeutil.MixCoordRole))
	require.NoError(t, err)
	require.Zero(t, coord.Count)
}
