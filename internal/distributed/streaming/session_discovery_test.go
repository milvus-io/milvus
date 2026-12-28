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
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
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
	stopLoader := cchannel.Register(ctx, store)
	defer stopLoader()
	require.NoError(t, streamingcatalog.NewCataLog(store).SaveCChannel(ctx, &streamingpb.CChannelMeta{Pchannel: "p"}))
	publish := func(s *sessionutil.Session, term int64) error {
		return s.SetWALAdvertisement(ctx, "p", &streamingpb.WALAdvertisement{Pchannel: "p", WalReplicaId: s.ServerID, WriterTerm: &term})
	}
	startNode := func(name string, term int64) *sessionutil.Session {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer()
		streamingpb.RegisterStreamingNodeHandlerServiceServer(server, &schemaEndpoint{name: name})
		go server.Serve(listener)
		t.Cleanup(server.Stop)
		node := sessionutil.NewSessionWithEtcd(ctx, root, cli, sessionutil.WithResueNodeID(false))
		require.NoError(t, node.Init(typeutil.StreamingNodeRole, listener.Addr().String(), false))
		require.NoError(t, node.Register())
		t.Cleanup(node.Stop)
		require.NoError(t, publish(node, term))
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
	control, err := cchannel.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "p_vcchan", control)
	call("first", 7)
	oldOwner.Stop() // Revokes the lease, including all its advertised routes.
	require.Eventually(t, func() bool { _, err := w.ResolvePChannelInfo(ctx, "p_1v0"); return err != nil }, 3*time.Second, 10*time.Millisecond)
	require.Error(t, publish(oldOwner, 7))
	// A partial upsert must wait through the gap, but respect its deadline.
	short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	_, err = w.WaitForPChannelInfo(short, []string{"p"}, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	waiting, ready := make(chan struct{}, 1), make(chan error, 1)
	go func() {
		infos, err := w.WaitForPChannelInfo(ctx, []string{"p"}, func(ctx context.Context, wait func(context.Context) error) error {
			select {
			case waiting <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			return wait(ctx)
		})
		if err == nil && infos["p"].Term != 8 {
			err = fmt.Errorf("expected term 8 after handoff, got %d", infos["p"].Term)
		}
		ready <- err
	}()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	newOwner := startNode("second", 8)
	require.NoError(t, <-ready)
	call("second", 8)
	// Both local writers may race. Stopping must remain visible and the
	// registration must retain its lease.
	reports := make(chan error, 1)
	go func() { reports <- publish(newOwner, 8) }()
	require.NoError(t, newOwner.GoingStop())
	require.NoError(t, <-reports)
	require.NoError(t, publish(newOwner, 8))
	keyPath := fmt.Sprintf("%s/%s-%d", path.Join(root, sessionutil.DefaultServiceRoot), typeutil.StreamingNodeRole, newOwner.ServerID)
	entry, err := cli.Get(ctx, keyPath)
	require.NoError(t, err)
	var record sessionutil.SessionRaw
	require.NoError(t, json.Unmarshal(entry.Kvs[0].Value, &record))
	require.True(t, record.Stopping)
	require.Equal(t, int64(*newOwner.LeaseID), entry.Kvs[0].Lease)
	call("second", 8)
	require.NoError(t, newOwner.SetWALAdvertisement(ctx, "p", nil))
	require.Eventually(t, func() bool { _, err := w.ResolvePChannelInfo(ctx, "p_1v0"); return err != nil }, 3*time.Second, 10*time.Millisecond)
	coord, err := cli.Get(ctx, path.Join(root, sessionutil.DefaultServiceRoot, typeutil.MixCoordRole))
	require.NoError(t, err)
	require.Zero(t, coord.Count)
}
