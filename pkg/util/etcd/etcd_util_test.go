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

package etcd

import (
	"context"
	"fmt"
	"net"
	"os"
	"path"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestStartupErrorCategory(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{context.DeadlineExceeded, "DeadlineExceeded"},
		{context.Canceled, "Canceled"},
		{status.Error(codes.DeadlineExceeded, "private endpoint"), "DeadlineExceeded"},
		{status.Error(codes.Unknown, context.DeadlineExceeded.Error()), "DeadlineExceeded"},
		{rpctypes.ErrAuthFailed, "AuthenticationFailed"},
		{rpctypes.ErrPermissionDenied, "PermissionDenied"},
		{&os.PathError{Op: "open", Path: "private certificate path", Err: os.ErrNotExist}, "FileNotFound"},
		{os.ErrPermission, "FilePermissionDenied"},
		{merr.WrapErrParameterInvalidMsg("private transport setting"), "InvalidConfiguration"},
		{errors.New("private details"), "Unknown"},
	} {
		require.Equal(t, tc.want, StartupErrorCategory(errors.Wrap(tc.err, "private context")))
	}
}

func TestRetryAtStartup(t *testing.T) {
	for _, tt := range []struct {
		name    string
		err     error
		retries bool
	}{
		{"dial timeout", errors.Wrap(context.DeadlineExceeded, "dial"), true},
		{"RPC timeout", status.Error(codes.DeadlineExceeded, "request timeout"), true},
		{"etcd 3.5 unknown deadline", status.Error(codes.Unknown, context.DeadlineExceeded.Error()), true},
		{"unmapped unknown error", status.Error(codes.Unknown, "other server error"), false},
		{"leader election", rpctypes.ErrNoLeader, true},
		{"authentication rejected", rpctypes.ErrAuthFailed, false},
		{"permission denied", rpctypes.ErrPermissionDenied, false},
		{"local TLS configuration", os.ErrNotExist, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			err := RetryAtStartup(t.Context(), func() error {
				calls++
				if calls == 1 {
					return tt.err
				}
				return nil
			})
			if tt.retries {
				require.NoError(t, err)
				require.Equal(t, 2, calls)
			} else {
				require.ErrorIs(t, err, tt.err)
				require.Equal(t, 1, calls)
			}
		})
	}
	t.Run("shutdown during backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		attempted := make(chan struct{}, 1)
		done := make(chan error, 1)
		go func() {
			done <- RetryAtStartup(ctx, func() error {
				select {
				case attempted <- struct{}{}:
				default:
				}
				return rpctypes.ErrNoLeader
			})
		}()
		<-attempted
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("startup retry did not stop")
		}
	})
}

func TestIsRequestTimeout(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"context deadline exceeded", context.DeadlineExceeded, true},
		{"wrapped context deadline exceeded", errors.Wrap(context.DeadlineExceeded, "get sessions failed"), true},
		{"grpc deadline exceeded", status.Error(codes.DeadlineExceeded, "request timeout"), true},
		{"merr wrapped grpc deadline exceeded", merr.Wrapf(status.Error(codes.DeadlineExceeded, "request timeout"), "proxy manager failed to watch proxy"), true},
		{"etcd 3.5 unknown deadline", status.Error(codes.Unknown, context.DeadlineExceeded.Error()), true},
		{"merr wrapped etcd 3.5 unknown deadline", merr.Wrapf(status.Error(codes.Unknown, context.DeadlineExceeded.Error()), "proxy manager failed to watch proxy"), true},
		{"grpc unknown other message", status.Error(codes.Unknown, "other server error"), false},
		{"grpc unknown prefixed deadline message", status.Error(codes.Unknown, "wrapped: context deadline exceeded"), false},
		{"plain non-grpc deadline message", errors.New(context.DeadlineExceeded.Error()), false},
		{"merr non-grpc deadline message", merr.WrapErrServiceInternal(context.DeadlineExceeded.Error()), false},
		{"context canceled", context.Canceled, false},
		{"permission denied", rpctypes.ErrPermissionDenied, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, IsRequestTimeout(c.err))
		})
	}
}

func TestIsRetriableWatchErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"compacted", rpctypes.ErrCompacted, true},
		{"leader changed", rpctypes.ErrLeaderChanged, true},
		{"wrapped leader changed", errors.Wrap(rpctypes.ErrLeaderChanged, "get sessions failed"), true},
		// Every transient server error can cancel a watch when the
		// authentication that precedes a new watch stream fails.
		{"no leader", rpctypes.ErrNoLeader, true},
		{"server stopped", rpctypes.ErrStopped, true},
		{"timeout", rpctypes.ErrTimeout, true},
		{"timeout due to leader fail", rpctypes.ErrTimeoutDueToLeaderFail, true},
		{"not capable", rpctypes.ErrNotCapable, false},
		{"unhealthy", rpctypes.ErrUnhealthy, true},
		{"too many requests", rpctypes.ErrTooManyRequests, true},
		{"database space exceeded", rpctypes.ErrNoSpace, false},
		{"invalid auth token", rpctypes.ErrInvalidAuthToken, true},
		{"user empty", rpctypes.ErrUserEmpty, true},
		{"auth old revision", rpctypes.ErrAuthOldRevision, true},
		// A raw gRPC Unauthenticated that was not mapped back to an etcd
		// sentinel is deliberately NOT retriable: we match sentinels only.
		{"unmapped raw grpc unauthenticated", status.Error(codes.Unauthenticated, "some unmapped error"), false},
		{"wrapped invalid auth token", errors.Wrap(rpctypes.ErrInvalidAuthToken, "watch failed"), true},
		{"permission denied", rpctypes.ErrPermissionDenied, false},
		{"auth failed", rpctypes.ErrAuthFailed, false},
		{"corrupt cluster", rpctypes.ErrCorrupt, false},
		{"context canceled", context.Canceled, false},
		{"context deadline exceeded", context.DeadlineExceeded, false},
		{"grpc deadline exceeded", status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error()), true},
		{"etcd 3.5 unknown deadline", status.Error(codes.Unknown, context.DeadlineExceeded.Error()), true},
		{"grpc unknown other message", status.Error(codes.Unknown, "other server error"), false},
		{"plain non-grpc deadline message", errors.New(context.DeadlineExceeded.Error()), false},
		{"lease not found", rpctypes.ErrLeaseNotFound, false},
		{"generic error", errors.New("some other error"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, IsRetriableWatchErr(c.err))
		})
	}
}

func TestIsRetriableEtcdErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"leader changed", rpctypes.ErrLeaderChanged, true},
		{"no leader", rpctypes.ErrNoLeader, true},
		{"not leader", rpctypes.ErrNotLeader, true},
		{"not capable", rpctypes.ErrNotCapable, false},
		{"timeout", rpctypes.ErrTimeout, true},
		{"timeout due to leader fail", rpctypes.ErrTimeoutDueToLeaderFail, true},
		{"timeout due to connection lost", rpctypes.ErrTimeoutDueToConnectionLost, true},
		{"timeout wait applied index", rpctypes.ErrTimeoutWaitAppliedIndex, true},
		{"unhealthy", rpctypes.ErrUnhealthy, true},
		{"server stopped", rpctypes.ErrStopped, true},
		{"too many requests", rpctypes.ErrTooManyRequests, true},
		{"not supported for learner", rpctypes.ErrGRPCNotSupportedForLearner, false},
		{"cluster version unavailable", rpctypes.ErrClusterVersionUnavailable, false},
		{"raw grpc leader changed", rpctypes.ErrGRPCLeaderChanged, true},
		{"wrapped server stopped", errors.Wrap(rpctypes.ErrStopped, "txn failed"), true},
		{"database space exceeded", rpctypes.ErrNoSpace, false},
		{"raw grpc unauthenticated", status.Error(codes.Unauthenticated, "some unmapped error"), false},
		{"raw grpc unavailable", status.Error(codes.Unavailable, "connection refused"), true},
		{"wrapped leader changed", errors.Wrap(rpctypes.ErrLeaderChanged, "get key failed"), true},
		{"permission denied", rpctypes.ErrPermissionDenied, false},
		{"corrupt cluster", rpctypes.ErrCorrupt, false},
		{"context canceled", context.Canceled, false},
		{"context deadline exceeded", context.DeadlineExceeded, false},
		{"etcd 3.5 unknown deadline", status.Error(codes.Unknown, context.DeadlineExceeded.Error()), false},
		{"generic error", errors.New("some other error"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, IsRetriableEtcdErr(c.err))
		})
	}
}

// freePort grabs a random unused TCP port. There's a small TOCTOU window
// between Close and the subsequent bind, but for unit tests it's acceptable.
func freePort(t *testing.T) int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func TestEtcd(t *testing.T) {
	// Use random free ports so the embedded etcd does not collide with any
	// already-running etcd on the dev machine (e.g. docker-compose etcd
	// holding 2379/2380).
	clientPort, peerPort := freePort(t), freePort(t)
	dataDir, err := os.MkdirTemp("", "test-etcd-*")
	require.NoError(t, err)
	defer os.RemoveAll(dataDir)
	cfgFile, err := os.CreateTemp("", "test-etcd-*.yaml")
	require.NoError(t, err)
	defer os.Remove(cfgFile.Name())
	_, err = fmt.Fprintf(cfgFile, `name: default
data-dir: %s
listen-client-urls: http://127.0.0.1:%d
advertise-client-urls: http://127.0.0.1:%d
listen-peer-urls: http://127.0.0.1:%d
initial-advertise-peer-urls: http://127.0.0.1:%d
initial-cluster: default=http://127.0.0.1:%d
initial-cluster-state: new
`, dataDir, clientPort, clientPort, peerPort, peerPort, peerPort)
	require.NoError(t, err)
	require.NoError(t, cfgFile.Close())

	err = InitEtcdServer(true, cfgFile.Name(), dataDir, "stdout", "info")
	require.NoError(t, err)
	defer StopEtcdServer()
	select {
	case <-etcdServer.Server.ReadyNotify():
	default:
		t.Fatal("InitEtcdServer returned before embedded etcd was ready")
	}

	etcdCli, err := GetEtcdClient(true, false, []string{}, "", "", "", "")
	require.NoError(t, err)
	defer etcdCli.Close()

	key := path.Join("test", "test")
	_, err = etcdCli.Put(context.TODO(), key, "value")
	assert.NoError(t, err)

	resp, err := etcdCli.Get(context.TODO(), key)
	assert.NoError(t, err)
	assert.False(t, resp.Count < 1)
	assert.Equal(t, string(resp.Kvs[0].Value), "value")

	_, err = GetEtcdClient(false, true, []string{},
		"../../../configs/cert/client.pem",
		"../../../configs/cert/client.key",
		"../../../configs/cert/ca.pem",
		"some not right word")
	assert.Error(t, err)

	_, err = GetEtcdClient(false, true, []string{},
		"../../../configs/cert/client.pem",
		"../../../configs/cert/client.key",
		"wrong/file",
		"1.2")
	assert.Error(t, err)

	_, err = GetEtcdClient(false, true, []string{},
		"wrong/file",
		"../../../configs/cert/client.key",
		"../../../configs/cert/ca.pem",
		"1.2")
	assert.Error(t, err)
}

func Test_buildKvGroup(t *testing.T) {
	t.Run("length not equal", func(t *testing.T) {
		keys := []string{"k1", "k2"}
		values := []string{"v1"}
		_, err := buildKvGroup(keys, values)
		assert.Error(t, err)
	})

	t.Run("duplicate", func(t *testing.T) {
		keys := []string{"k1", "k1"}
		values := []string{"v1", "v2"}
		_, err := buildKvGroup(keys, values)
		assert.Error(t, err)
	})

	t.Run("normal case", func(t *testing.T) {
		keys := []string{"k1", "k2"}
		values := []string{"v1", "v2"}
		kvs, err := buildKvGroup(keys, values)
		assert.NoError(t, err)
		for i, k := range keys {
			v, ok := kvs[k]
			assert.True(t, ok)
			assert.Equal(t, values[i], v)
		}
	})
}

func Test_SaveByBatch(t *testing.T) {
	t.Run("empty kvs", func(t *testing.T) {
		kvs := map[string]string{}

		group := 0
		count := 0
		saveFn := func(partialKvs map[string]string) error {
			group++
			count += len(partialKvs)
			return nil
		}

		limit := 2
		err := SaveByBatchWithLimit(kvs, limit, saveFn)
		assert.NoError(t, err)
		assert.Equal(t, 0, group)
		assert.Equal(t, 0, count)
	})

	t.Run("normal case", func(t *testing.T) {
		kvs := map[string]string{
			"k1": "v1",
			"k2": "v2",
			"k3": "v3",
		}

		group := 0
		count := 0
		saveFn := func(partialKvs map[string]string) error {
			group++
			count += len(partialKvs)
			return nil
		}

		limit := 2
		err := SaveByBatchWithLimit(kvs, limit, saveFn)
		assert.NoError(t, err)
		assert.Equal(t, 2, group)
		assert.Equal(t, 3, count)
	})

	t.Run("multi save failed", func(t *testing.T) {
		saveFn := func(partialKvs map[string]string) error {
			return errors.New("mock")
		}
		kvs := map[string]string{
			"k1": "v1",
			"k2": "v2",
			"k3": "v3",
		}
		limit := 2
		err := SaveByBatchWithLimit(kvs, limit, saveFn)
		assert.Error(t, err)
	})
}

func Test_RemoveByBatch(t *testing.T) {
	t.Run("empty kvs case", func(t *testing.T) {
		var kvs []string

		group := 0
		count := 0
		removeFn := func(partialKvs []string) error {
			group++
			count += len(partialKvs)
			return nil
		}

		limit := 2
		err := RemoveByBatchWithLimit(kvs, limit, removeFn)
		assert.NoError(t, err)
		assert.Equal(t, 0, group)
		assert.Equal(t, 0, count)
	})

	t.Run("normal case", func(t *testing.T) {
		kvs := []string{"k1", "k2", "k3", "k4", "k5"}

		group := 0
		count := 0
		removeFn := func(partialKvs []string) error {
			group++
			count += len(partialKvs)
			return nil
		}

		limit := 2
		err := RemoveByBatchWithLimit(kvs, limit, removeFn)
		assert.NoError(t, err)
		assert.Equal(t, 3, group)
		assert.Equal(t, 5, count)
	})

	t.Run("multi remove failed", func(t *testing.T) {
		removeFn := func(partialKvs []string) error {
			return errors.New("mock")
		}
		kvs := []string{"k1", "k2", "k3", "k4", "k5"}
		limit := 2
		err := RemoveByBatchWithLimit(kvs, limit, removeFn)
		assert.Error(t, err)
	})
}

func Test_min(t *testing.T) {
	type args struct {
		a int
		b int
	}
	tests := []struct {
		name string
		args args
		want int
	}{
		{
			args: args{a: 1, b: 2},
			want: 1,
		},
		{
			args: args{a: 4, b: 3},
			want: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := min(tt.args.a, tt.args.b); got != tt.want {
				t.Errorf("min() = %v, want %v", got, tt.want)
			}
		})
	}
}
