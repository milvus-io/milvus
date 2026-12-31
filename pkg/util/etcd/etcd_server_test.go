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

package etcd

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
	"go.etcd.io/etcd/server/v3/storage/datadir"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/util/etcd/internal/etcdtest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestStartEmbeddedEtcdReady(t *testing.T) {
	cfg := etcdtest.NewConfig(t.TempDir(), 0, 0)
	e, err := startEmbeddedEtcd(cfg, etcdtest.ReadyTimeout)
	require.NoError(t, err)
	t.Cleanup(e.Close)
	select {
	case <-e.Server.ReadyNotify():
	default:
		t.Fatal("embedded etcd returned before becoming ready")
	}

	// Exercise the in-process client used by Standalone, which bypasses
	// the readiness wait in etcd's network serving path.
	client := v3client.New(e.Server)
	t.Cleanup(func() { client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.Put(ctx, "session/id", "1")
	require.NoError(t, err)
	resp, err := client.Get(ctx, "session/id")
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, "1", string(resp.Kvs[0].Value))
}

// etcd 3.5, embedded by Milvus 2.6 and 3.0, records its member attributes in the
// WAL as a v2 request on every start. A newer embedded etcd replays that entry
// after an upgrade and must not panic on it.
func TestStartEmbeddedEtcdReplaysV2Request(t *testing.T) {
	cfg := etcdtest.NewConfig(t.TempDir(), 0, 0)
	e, err := startEmbeddedEtcd(cfg, etcdtest.ReadyTimeout)
	require.NoError(t, err)
	client := v3client.New(e.Server)
	_, err = client.Put(t.Context(), "key", "value")
	require.NoError(t, err)
	memberID := e.Server.MemberID()
	client.Close()
	e.Close()

	var request []byte
	request = protowire.AppendVarint(protowire.AppendTag(request, 1, protowire.VarintType), 1)
	for field, value := range []string{
		"PUT",
		fmt.Sprintf("/0/members/%s/attributes", memberID),
		`{"name":"default","clientURLs":["http://0.0.0.0:2379"]}`,
	} {
		request = protowire.AppendTag(request, protowire.Number(field+2), protowire.BytesType)
		request = protowire.AppendString(request, value)
	}

	walDir := datadir.ToWALDir(cfg.Dir)
	snapshots, err := wal.ValidSnapshotEntries(cfg.GetLogger(), walDir)
	require.NoError(t, err)
	require.NotEmpty(t, snapshots)
	w, err := wal.Open(cfg.GetLogger(), walDir, snapshots[len(snapshots)-1])
	require.NoError(t, err)
	_, state, entries, err := w.ReadAll()
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	// Reuse the last entry, which is the Put above, to carry the v2 request.
	entry := entries[len(entries)-1]
	entry.Index = proto.Uint64(entry.GetIndex() + 1)
	entry.Data = request
	state.Commit = entry.Index
	require.NoError(t, w.Save(state, entries[len(entries)-1:]))
	require.NoError(t, w.Close())

	restarted, err := startEmbeddedEtcd(cfg, etcdtest.ReadyTimeout)
	require.NoError(t, err)
	t.Cleanup(restarted.Close)
	client = v3client.New(restarted.Server)
	t.Cleanup(func() { client.Close() })
	resp, err := client.Get(t.Context(), "key")
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, "value", string(resp.Kvs[0].Value))
}

func TestStartEmbeddedEtcdTimeout(t *testing.T) {
	// Use concrete ports to verify that both listeners can be rebound after timeout.
	cfg := etcdtest.NewConfig(t.TempDir(), freePort(t), freePort(t))
	// Only start one member of a two-member cluster: without a quorum,
	// it cannot publish its member information and become ready.
	cfg.InitialCluster += fmt.Sprintf(",missing=http://127.0.0.1:%d", freePort(t))
	e, err := startEmbeddedEtcd(cfg, 100*time.Millisecond)
	if e != nil {
		t.Cleanup(e.Close)
	}
	require.ErrorContains(t, err, "did not become ready")
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Nil(t, e)

	// A failed startup must release both listeners before returning.
	for _, endpoint := range []url.URL{cfg.ListenClientUrls[0], cfg.ListenPeerUrls[0]} {
		listener, err := net.Listen("tcp", endpoint.Host)
		require.NoError(t, err)
		require.NoError(t, listener.Close())
	}

	// Reopening the same data directory also checks that the WAL and
	// backend locks were released by the timeout cleanup.
	restarted, err := embed.StartEtcd(cfg)
	require.NoError(t, err)
	restarted.Server.Stop()
	restarted.Close()
}

func TestStartEmbeddedEtcdInvalidConfig(t *testing.T) {
	cfg := etcdtest.NewConfig(t.TempDir(), 0, 0)
	cfg.InitialCluster = "other=http://127.0.0.1:2380"
	e, err := startEmbeddedEtcd(cfg, etcdtest.ReadyTimeout)
	if e != nil {
		t.Cleanup(e.Close)
	}
	require.Error(t, err)
	require.Nil(t, e)
}

func TestInitEtcdServerInvalidConfig(t *testing.T) {
	const childEnv = "MILVUS_TEST_ETCD_INIT_FAILURE"
	if os.Getenv(childEnv) != "1" {
		// Isolate the singleton from TestEtcd without resetting sync.Once.
		executable, err := os.Executable()
		require.NoError(t, err)
		// #nosec G204 -- Re-execute this test binary with fixed arguments to isolate sync.Once.
		cmd := exec.Command(executable, "-test.run=^TestInitEtcdServerInvalidConfig$", "-test.v")
		cmd.Env = append(os.Environ(), childEnv+"=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}

	dir := t.TempDir()
	configPath := filepath.Join(dir, "missing.yaml")
	err := InitEtcdServer(true, configPath, dir, "stdout", "error")
	require.Error(t, err)
	require.False(t, HasServer())
	for i := 0; i < 2; i++ {
		nextErr := InitEtcdServer(true, configPath, dir, "stdout", "error")
		require.ErrorIs(t, nextErr, err)
		require.False(t, HasServer())
	}
}
