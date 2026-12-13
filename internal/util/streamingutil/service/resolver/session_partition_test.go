package resolver

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/discoverer"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func TestSessionResolverRecoversFromPartition(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var configs []*embed.Config
	var peers []string
	for i := range 3 {
		cfg := embed.NewConfig()
		cfg.Name = fmt.Sprintf("member%d", i)
		cfg.Dir = t.TempDir()
		cfg.LogLevel = "error"
		cfg.ListenPeerUrls = []url.URL{{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", funcutil.GetAvailablePort())}}
		cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
		cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
		cfg.AdvertiseClientUrls = cfg.ListenClientUrls
		configs = append(configs, cfg)
		peers = append(peers, cfg.InitialClusterFromName(cfg.Name))
	}
	var members []*embed.Etcd
	var endpoints []string
	for _, cfg := range configs {
		cfg.InitialCluster = strings.Join(peers, ",")
		member, err := embed.StartEtcd(cfg)
		require.NoError(t, err)
		t.Cleanup(member.Close)
		members = append(members, member)
		endpoints = append(endpoints, member.Clients[0].Addr().String())
	}
	for _, member := range members {
		select {
		case <-member.Server.ReadyNotify():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	newClient := func(endpoints []string) *clientv3.Client {
		t.Helper()
		c, err := clientv3.New(clientv3.Config{Endpoints: endpoints})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	// Establish the watch on member 0 before making the majority available for retries.
	reader := newClient(endpoints[:1])
	writer := newClient(endpoints[1:])
	b := NewSessionBuilder(reader, discoverer.OptSDPrefix("sn/"), discoverer.OptSDVersionRange(">=3.0.0"))
	defer b.Close()
	state, err := b.Resolver().GetLatestState(ctx)
	require.NoError(t, err)
	require.Empty(t, state.Sessions())
	record := func(id, term int64) string {
		return fmt.Sprintf(`{"ServerID":%d,"Version":"3.0.0","Address":"localhost:1234","WALReplicas":[{"pchannel":"p","wal_replica_id":%d,"writer_term":%d}]}`, id, id, term)
	}
	expectOwner := func(id, term int64) {
		t.Helper()
		require.Eventually(t, func() bool {
			state, err := b.Resolver().GetLatestState(ctx)
			sessions := state.Sessions()
			return err == nil && len(sessions) == 1 && sessions[id] != nil && sessions[id].WALReplicas[0].GetWriterTerm() == term
		}, 15*time.Second, 20*time.Millisecond)
	}
	_, err = writer.Put(ctx, "sn/1", record(1, 7))
	require.NoError(t, err)
	expectOwner(1, 7)
	reader.SetEndpoints(endpoints...)

	isolated := members[0].Server
	for _, other := range members[1:] {
		isolated.CutPeer(other.Server.MemberID())
		other.Server.CutPeer(isolated.MemberID())
		defer isolated.MendPeer(other.Server.MemberID())
		defer other.Server.MendPeer(isolated.MemberID())
	}
	require.Eventually(t, func() bool { return isolated.Lead() == 0 }, 10*time.Second, 20*time.Millisecond)
	// The client port still serves serializable reads while its watch cannot see the handoff.
	stale, err := newClient(endpoints[:1]).Get(ctx, "sn/1", clientv3.WithSerializable())
	require.NoError(t, err)
	require.Len(t, stale.Kvs, 1)
	_, err = writer.Txn(ctx).Then(clientv3.OpDelete("sn/1"), clientv3.OpPut("sn/2", record(2, 8))).Commit()
	require.NoError(t, err)
	expectOwner(2, 8)
}
