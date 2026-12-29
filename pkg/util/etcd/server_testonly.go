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
	"testing"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/pkg/v3/util/etcd/internal/etcdtest"
)

// StartTestServer starts a private single-member etcd. Use only the bound
// client endpoint so the OS can allocate both ports without a bind race.
func StartTestServer(t testing.TB) []string {
	t.Helper()
	cfg := etcdtest.NewConfig(t.TempDir(), 0, 0)
	server, err := startEmbeddedEtcd(cfg, etcdtest.ReadyTimeout)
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
