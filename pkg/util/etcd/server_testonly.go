// Copyright 2026 LF AI & Data foundation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build test

package etcd

import (
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

// StartTestServer returns the live endpoints of a private, ready etcd member.
// Use the network listener so interceptors and watches run over real gRPC.
func StartTestServer(t testing.TB) []string {
	t.Helper()
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg.ListenPeerUrls = cfg.ListenClientUrls
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	server, err := startEmbeddedEtcd(cfg, 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(server.Close)
	return GetEmbedEtcdEndpoints(server)
}

// NewTestClient starts a private etcd member and closes the client before the server.
func NewTestClient(t testing.TB) *clientv3.Client {
	t.Helper()
	client, err := GetRemoteEtcdClient(StartTestServer(t))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	return client
}
