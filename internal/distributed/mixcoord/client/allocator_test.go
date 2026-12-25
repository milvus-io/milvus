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

package grpcmixcoordclient

import (
	"context"
	"net"
	"net/url"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/interceptor"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type allocationEndpoint struct {
	rootcoordpb.UnimplementedRootCoordServer
	attempts   atomic.Int32
	failedPeer chan string
}

func (e *allocationEndpoint) AllocID(_ context.Context, req *rootcoordpb.AllocIDRequest) (*rootcoordpb.AllocIDResponse, error) {
	return &rootcoordpb.AllocIDResponse{Status: merr.Success(), ID: req.GetBase().GetTargetID()}, nil
}

func (e *allocationEndpoint) AllocTimestamp(_ context.Context, req *rootcoordpb.AllocTimestampRequest) (*rootcoordpb.AllocTimestampResponse, error) {
	return &rootcoordpb.AllocTimestampResponse{Status: merr.Success(), Timestamp: uint64(req.GetBase().GetTargetID())}, nil
}

func (e *allocationEndpoint) ListDatabases(ctx context.Context, _ *milvuspb.ListDatabasesRequest) (*milvuspb.ListDatabasesResponse, error) {
	p, _ := peer.FromContext(ctx)
	switch e.attempts.Add(1) {
	case 1:
		e.failedPeer <- p.Addr.String()
		return nil, grpcclient.ErrMixCoordRecovering
	case 2:
		e.failedPeer <- p.Addr.String()
		return nil, status.Error(codes.Unavailable, "MixCoord is recovering")
	}
	return &milvuspb.ListDatabasesResponse{Status: merr.Success(), DbNames: []string{p.Addr.String()}}, nil
}

func TestAllocatorConnectionIsolationAndFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.ListenPeerUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	server, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	defer server.Close()
	select {
	case <-server.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	kv := v3client.New(server.Server)
	defer kv.Close()
	sess := sessionutil.NewSessionWithEtcd(ctx, t.Name(), kv)
	client, err := newClient(ctx, sess)
	require.NoError(t, err)
	defer client.Close()

	key := path.Join(t.Name(), sessionutil.DefaultServiceRoot, typeutil.MixCoordRole)
	req := &rootcoordpb.AllocIDRequest{Base: &commonpb.MsgBase{}, Count: 1}
	var previous *grpc.Server
	for _, id := range []int64{1, 2, 3} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		s := grpc.NewServer(grpc.UnaryInterceptor(interceptor.ServerIDValidationUnaryServerInterceptor(func() int64 { return id })))
		endpoint := &allocationEndpoint{failedPeer: make(chan string, 2)}
		rootcoordpb.RegisterRootCoordServer(s, endpoint)
		go s.Serve(ln)
		t.Cleanup(s.Stop)

		raw, err := json.Marshal(sessionutil.SessionRaw{ServerID: id, Address: ln.Addr().String()})
		require.NoError(t, err)
		_, err = kv.Put(ctx, key, string(raw))
		require.NoError(t, err)
		if previous != nil {
			previous.Stop()
		}
		previous = s

		var before, after peer.Peer
		r, err := client.AllocID(ctx, req, grpc.Peer(&before))
		require.NoError(t, err)
		require.Equal(t, id, r.ID)
		require.Zero(t, req.Base.TargetID)

		// Only the marked response keeps the ordinary connection. An unmarked
		// Unavailable with identical text must reset it. Neither affects allocations.
		dbs, err := client.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
		require.NoError(t, err)
		require.Len(t, endpoint.failedPeer, 2)
		failed := <-endpoint.failedPeer
		require.Equal(t, failed, <-endpoint.failedPeer)
		require.NotEqual(t, failed, dbs.DbNames[0])
		require.NotEqual(t, failed, before.LocalAddr.String())
		require.NotEqual(t, dbs.DbNames[0], before.LocalAddr.String())

		ts, err := client.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{Base: &commonpb.MsgBase{}, Count: 1}, grpc.Peer(&after))
		require.NoError(t, err)
		require.EqualValues(t, id, ts.Timestamp)
		require.Equal(t, before.LocalAddr, after.LocalAddr)
	}
}
